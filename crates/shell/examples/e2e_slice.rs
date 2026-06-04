use std::env;
use std::error::Error;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use core::derive_effects::derive_effects;
use core::event::{decode_event, Event};
use core::ids::{
    CellId, CorrelationId, Epoch, ExecutorId, LogicalPortId, SchemaVersion, Seq, Turn,
};
use core::message::Intent;
use core::port::{AllowedResponder, OpenPortMeta};
use rusqlite::{params, Connection};
use shell::dispatch::{Dispatch, RouteOutcome};
use shell::executor_stub::StubExecutor;
use shell::outbox;
use shell::recovery::recover;
use shell::runner::{OutboxRunner, RunSummary};
use shell::store;
use shell::writer::Writer;

type DynError = Box<dyn Error>;

const SCHEMA: u32 = 1;
const TAG_TURN_STARTED: u8 = 1;
const TAG_PORT_OPENED: u8 = 4;
const RESPONDER_EXECUTOR: u8 = 2;
const SCHEMA_ECHO: u8 = 1;
const TIMEOUT_NONE: u8 = 0;

fn main() -> Result<(), DynError> {
    let db_path = parse_db_path(env::args_os())?;
    reset_demo_files(&db_path)?;
    let lock_path = db_path.with_extension("lock");

    println!("db: {}", db_path.display());
    let writer = Writer::start(&db_path, &lock_path)?;

    let seed_conn = shell::db::open(&db_path)?;
    let intent = seed_open_port_and_intent(&seed_conn)?;
    println!(
        "seed: TurnStarted + PortOpened({}, executor=exec) -> intent {} pending",
        correlation().as_str(),
        intent.intent_id.as_str()
    );
    println!(
        "rows after seed: events={}, pending_outbox={}",
        event_count(&seed_conn)?,
        pending_count(&seed_conn)?
    );
    println!(
        "folded after seed: {:?}",
        store::load_cell(&seed_conn, &cell())?
    );
    drop(seed_conn);

    let first_runner = runner(&writer, &db_path)?;
    let run = first_runner.run_once()?;
    let verify = shell::db::open(&db_path)?;
    let folded = store::load_cell(&verify, &cell())?;
    println!(
        "runner: scanned={} delivered={} quarantined={}",
        run.scanned, run.delivered, run.quarantined
    );
    println!(
        "after runner: events={}, terminals={}, outbox_status={}, folded={folded:?}",
        event_count(&verify)?,
        terminal_count(&verify)?,
        outbox_status(&verify, &intent)?
    );
    ensure(
        run.scanned == 1 && run.delivered == 1 && run.quarantined == 0,
        "runner did not deliver exactly one intent",
    )?;
    ensure(
        event_count(&verify)? == 3,
        "terminal result was not appended once",
    )?;
    ensure(terminal_count(&verify)? == 1, "terminal count is not one")?;
    drop(verify);

    let recovery_conn = shell::db::open(&db_path)?;
    let recovered = recover(&recovery_conn, &runner(&writer, &db_path)?)?;
    let post_recovery = store::load_cell(&recovery_conn, &cell())?;
    println!(
        "recovery: cells={} reconciled_terminal={} redriven={:?}",
        recovered.cells.len(),
        recovered.reconciled_terminal,
        recovered.redriven
    );
    println!("folded after recovery: {post_recovery:?}");
    ensure(
        recovered.cells.get(&cell()) == Some(&post_recovery),
        "recovery snapshot did not match folded state",
    )?;
    drop(recovery_conn);

    let duplicate_cmd =
        StubExecutor::new(ExecutorId::from_static("exec")).execute(&cell(), &intent, &open_meta());
    let duplicate = dispatch(&writer, &db_path)?.submit(duplicate_cmd)?;
    let duplicate_conn = shell::db::open(&db_path)?;
    ensure(
        matches!(duplicate, RouteOutcome::Duplicate { .. }),
        "duplicate command was not replayed",
    )?;
    ensure(
        event_count(&duplicate_conn)? == 3,
        "duplicate command appended an event",
    )?;
    println!(
        "duplicate submit: {:?}, events still {}",
        duplicate,
        event_count(&duplicate_conn)?
    );

    set_outbox_status(&duplicate_conn, &intent, "pending")?;
    let before_redrive = event_count(&duplicate_conn)?;
    drop(duplicate_conn);
    let redrive_conn = shell::db::open(&db_path)?;
    let redrive = recover(&redrive_conn, &runner(&writer, &db_path)?)?;
    let after_redrive = event_count(&redrive_conn)?;
    ensure(
        redrive.reconciled_terminal == 1,
        "pending terminal row was not reconciled",
    )?;
    ensure(
        redrive.redriven == RunSummary::default(),
        "terminal pending row reached runner",
    )?;
    ensure(
        before_redrive == after_redrive,
        "restart redelivery appended an event",
    )?;
    println!(
        "duplicate safety: pending terminal reconciled, events {before_redrive}->{after_redrive}, status={}",
        outbox_status(&redrive_conn, &intent)?
    );
    println!(
        "final rows: events={} inbox={} outbox_pending={} outbox_delivered={} outbox_quarantined={}",
        event_count(&redrive_conn)?,
        inbox_count(&redrive_conn)?,
        pending_count(&redrive_conn)?,
        outbox_status_count(&redrive_conn, "delivered")?,
        outbox_status_count(&redrive_conn, "quarantined")?
    );

    Ok(())
}

fn parse_db_path(mut args: impl Iterator<Item = OsString>) -> Result<PathBuf, DynError> {
    let _program = args.next();
    let Some(path) = args.next() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: cargo run -p shell --example e2e_slice -- <db_path>",
        )
        .into());
    };
    if args.next().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: cargo run -p shell --example e2e_slice -- <db_path>",
        )
        .into());
    }
    Ok(PathBuf::from(path))
}

fn ensure(condition: bool, message: &str) -> Result<(), DynError> {
    if condition {
        Ok(())
    } else {
        Err(io::Error::other(message).into())
    }
}

fn reset_demo_files(db_path: &Path) -> Result<(), DynError> {
    remove_if_present(db_path)?;
    remove_if_present(&PathBuf::from(format!("{}-wal", db_path.display())))?;
    remove_if_present(&PathBuf::from(format!("{}-shm", db_path.display())))?;
    remove_if_present(&db_path.with_extension("lock"))?;
    Ok(())
}

fn remove_if_present(path: &Path) -> Result<(), DynError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

fn runner(writer: &Writer, db_path: &Path) -> Result<OutboxRunner, DynError> {
    let conn = shell::db::open(db_path)?;
    let reader = shell::db::open(db_path)?;
    let dispatch = Dispatch::new(writer, reader)?;
    let executor = StubExecutor::new(ExecutorId::from_static("exec"));
    Ok(OutboxRunner::new(conn, dispatch, executor))
}

fn dispatch(writer: &Writer, db_path: &Path) -> Result<Dispatch, DynError> {
    Ok(Dispatch::new(writer, shell::db::open(db_path)?)?)
}

fn put_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_u64(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_str(buf: &mut Vec<u8>, value: &str) -> Result<(), DynError> {
    put_u64(buf, u64::try_from(value.len())?);
    buf.extend_from_slice(value.as_bytes());
    Ok(())
}

fn turn_started_bytes(turn: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    put_u32(&mut bytes, SCHEMA);
    bytes.push(TAG_TURN_STARTED);
    put_u64(&mut bytes, turn);
    bytes
}

fn port_opened_bytes(correlation_id: &str) -> Result<Vec<u8>, DynError> {
    let mut bytes = Vec::new();
    put_u32(&mut bytes, SCHEMA);
    bytes.push(TAG_PORT_OPENED);
    put_str(&mut bytes, correlation_id)?;
    put_str(&mut bytes, "lp")?;
    bytes.push(RESPONDER_EXECUTOR);
    put_str(&mut bytes, "exec")?;
    bytes.push(SCHEMA_ECHO);
    bytes.push(TIMEOUT_NONE);
    put_u64(&mut bytes, 1);
    put_u64(&mut bytes, 0);
    put_str(&mut bytes, "port-idem")?;
    Ok(bytes)
}

fn decode_seed_event(payload: &[u8]) -> Result<Event, DynError> {
    Ok(decode_event(SchemaVersion::new(SCHEMA), payload)?)
}

fn cell() -> CellId {
    CellId::from_static("cell-1")
}

fn correlation() -> CorrelationId {
    CorrelationId::from_static("c1")
}

fn open_meta() -> OpenPortMeta {
    OpenPortMeta {
        logical_port_id: LogicalPortId::from_static("lp"),
        allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("exec")),
        epoch: Epoch::ZERO,
        parent_turn: Turn::new(1),
    }
}

fn seed_event(
    conn: &Connection,
    cell_id: &CellId,
    seq: i64,
    payload: &[u8],
) -> Result<(), DynError> {
    conn.execute(
        "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
        params![cell_id.as_str(), seq, i64::from(SCHEMA), payload],
    )?;
    Ok(())
}

fn seed_open_port_and_intent(conn: &Connection) -> Result<Intent, DynError> {
    let cell_id = cell();
    seed_event(conn, &cell_id, 1, &turn_started_bytes(1))?;
    let opened_payload = port_opened_bytes(correlation().as_str())?;
    seed_event(conn, &cell_id, 2, &opened_payload)?;
    let opened = decode_seed_event(&opened_payload)?;
    let intents = derive_effects(&cell_id, &[(Seq::new(2), opened)]);
    ensure(
        intents.len() == 1,
        "open executor port did not derive one intent",
    )?;
    let intent = intents[0].clone();
    outbox::enqueue(conn, std::slice::from_ref(&intent))?;
    Ok(intent)
}

fn event_count(conn: &Connection) -> Result<i64, DynError> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM event_log WHERE cell_id = ?1",
        params![cell().as_str()],
        |row| row.get(0),
    )?)
}

fn inbox_count(conn: &Connection) -> Result<i64, DynError> {
    Ok(conn.query_row("SELECT COUNT(*) FROM inbox", [], |row| row.get(0))?)
}

fn pending_count(conn: &Connection) -> Result<i64, DynError> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM outbox WHERE status = 'pending'",
        [],
        |row| row.get(0),
    )?)
}

fn outbox_status_count(conn: &Connection, status: &str) -> Result<i64, DynError> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM outbox WHERE status = ?1",
        params![status],
        |row| row.get(0),
    )?)
}

fn outbox_status(conn: &Connection, intent: &Intent) -> Result<String, DynError> {
    Ok(conn.query_row(
        "SELECT status FROM outbox WHERE intent_id = ?1",
        params![intent.intent_id.as_str()],
        |row| row.get(0),
    )?)
}

fn all_events(conn: &Connection) -> Result<Vec<Event>, DynError> {
    let mut stmt = conn.prepare(
        "SELECT schema_version, payload FROM event_log WHERE cell_id = ?1 ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map(params![cell().as_str()], |row| {
        let raw_schema: i64 = row.get(0)?;
        let schema = SchemaVersion::new(
            u32::try_from(raw_schema)
                .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, raw_schema))?,
        );
        let payload: Vec<u8> = row.get(1)?;
        decode_event(schema, &payload).map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(1, rusqlite::types::Type::Blob, Box::new(err))
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn terminal_count(conn: &Connection) -> Result<usize, DynError> {
    let corr = correlation();
    Ok(all_events(conn)?
        .into_iter()
        .filter(|event| event.correlation_id() == Some(&corr) && event.is_terminal())
        .count())
}

fn set_outbox_status(conn: &Connection, intent: &Intent, status: &str) -> Result<(), DynError> {
    conn.execute(
        "UPDATE outbox SET status = ?1 WHERE intent_id = ?2",
        params![status, intent.intent_id.as_str()],
    )?;
    Ok(())
}
