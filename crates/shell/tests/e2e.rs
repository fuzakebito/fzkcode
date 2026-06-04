use core::derive_effects::derive_effects;
use core::event::{decode_event, Event};
use core::ids::{
    CellId, CorrelationId, Epoch, ExecutorId, LogicalPortId, SchemaVersion, Seq, Turn,
};
use core::message::Intent;
use core::port::{AllowedResponder, OpenPortMeta};
use core::state::State;
use rusqlite::{params, Connection};
use shell::dispatch::{Dispatch, RouteOutcome};
use shell::executor_stub::StubExecutor;
use shell::outbox;
use shell::recovery::recover;
use shell::runner::{OutboxRunner, RunSummary};
use shell::store;
use shell::writer::Writer;
use tempfile::tempdir;

const SCHEMA: u32 = 1;
const TAG_TURN_STARTED: u8 = 1;
const TAG_PORT_OPENED: u8 = 4;
const RESPONDER_EXECUTOR: u8 = 2;
const SCHEMA_ECHO: u8 = 1;
const TIMEOUT_NONE: u8 = 0;

fn put_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_u64(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_str(buf: &mut Vec<u8>, value: &str) {
    put_u64(buf, u64::try_from(value.len()).unwrap());
    buf.extend_from_slice(value.as_bytes());
}

fn turn_started_bytes(turn: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    put_u32(&mut bytes, SCHEMA);
    bytes.push(TAG_TURN_STARTED);
    put_u64(&mut bytes, turn);
    bytes
}

fn port_opened_bytes(correlation_id: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    put_u32(&mut bytes, SCHEMA);
    bytes.push(TAG_PORT_OPENED);
    put_str(&mut bytes, correlation_id);
    put_str(&mut bytes, "lp");
    bytes.push(RESPONDER_EXECUTOR);
    put_str(&mut bytes, "exec");
    bytes.push(SCHEMA_ECHO);
    bytes.push(TIMEOUT_NONE);
    put_u64(&mut bytes, 1);
    put_u64(&mut bytes, 0);
    put_str(&mut bytes, "port-idem");
    bytes
}

fn decode_seed_event(payload: &[u8]) -> Event {
    decode_event(SchemaVersion::new(SCHEMA), payload).unwrap()
}

struct Harness {
    _dir: tempfile::TempDir,
    db_path: std::path::PathBuf,
    lock_path: std::path::PathBuf,
    writer: Option<Writer>,
}

impl Harness {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("fzk.db");
        let lock_path = dir.path().join("fzk.lock");
        let writer = Writer::start(&db_path, &lock_path).unwrap();
        Self {
            _dir: dir,
            db_path,
            lock_path,
            writer: Some(writer),
        }
    }

    fn conn(&self) -> Connection {
        shell::db::open(&self.db_path).unwrap()
    }

    fn writer(&self) -> &Writer {
        self.writer.as_ref().unwrap()
    }

    fn runner(&self) -> OutboxRunner {
        let conn = self.conn();
        let reader = self.conn();
        let dispatch = Dispatch::new(self.writer(), reader).unwrap();
        let executor = StubExecutor::new(ExecutorId::from_static("exec"));
        OutboxRunner::new(conn, dispatch, executor)
    }

    fn dispatch(&self) -> Dispatch {
        Dispatch::new(self.writer(), self.conn()).unwrap()
    }

    fn restart_writer(&mut self) {
        let writer = self.writer.take().unwrap();
        drop(writer);
        self.writer = Some(Writer::start(&self.db_path, &self.lock_path).unwrap());
    }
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

fn seed_event(conn: &Connection, cell_id: &CellId, seq: i64, payload: &[u8]) {
    conn.execute(
        "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
        params![cell_id.as_str(), seq, i64::from(SCHEMA), payload],
    )
    .unwrap();
}

fn seed_open_port_and_intent(conn: &Connection) -> Intent {
    let cell_id = cell();
    seed_event(conn, &cell_id, 1, &turn_started_bytes(1));
    let opened_payload = port_opened_bytes(correlation().as_str());
    seed_event(conn, &cell_id, 2, &opened_payload);

    let opened = decode_seed_event(&opened_payload);
    let intents = derive_effects(&cell_id, &[(Seq::new(2), opened)]);
    assert_eq!(intents.len(), 1, "open executor port derives one intent");
    let intent = intents[0].clone();
    outbox::enqueue(conn, std::slice::from_ref(&intent)).unwrap();
    intent
}

fn pending_count(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM outbox WHERE status = 'pending'",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

fn outbox_status_count(conn: &Connection, status: &str) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM outbox WHERE status = ?1",
        params![status],
        |row| row.get(0),
    )
    .unwrap()
}

fn outbox_status(conn: &Connection, intent: &Intent) -> String {
    conn.query_row(
        "SELECT status FROM outbox WHERE intent_id = ?1",
        params![intent.intent_id.as_str()],
        |row| row.get(0),
    )
    .unwrap()
}

fn event_count(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM event_log WHERE cell_id = ?1",
        params![cell().as_str()],
        |row| row.get(0),
    )
    .unwrap()
}

fn inbox_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM inbox", [], |row| row.get(0))
        .unwrap()
}

fn inbox_count_for_cmd(conn: &Connection, cmd_id: &str) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM inbox WHERE cmd_id = ?1",
        params![cmd_id],
        |row| row.get(0),
    )
    .unwrap()
}

fn all_events(conn: &Connection) -> Vec<Event> {
    let mut stmt = conn
        .prepare(
            "SELECT schema_version, payload FROM event_log WHERE cell_id = ?1 ORDER BY seq ASC",
        )
        .unwrap();
    let rows = stmt
        .query_map(params![cell().as_str()], |row| {
            let raw_schema: i64 = row.get(0)?;
            let schema = SchemaVersion::new(u32::try_from(raw_schema).unwrap());
            let payload: Vec<u8> = row.get(1)?;
            Ok(decode_event(schema, &payload).unwrap())
        })
        .unwrap();
    rows.collect::<Result<Vec<_>, _>>().unwrap()
}

fn terminal_count(conn: &Connection) -> usize {
    let corr = correlation();
    all_events(conn)
        .into_iter()
        .filter(|event| event.correlation_id() == Some(&corr) && event.is_terminal())
        .count()
}

fn set_outbox_status(conn: &Connection, intent: &Intent, status: &str) {
    conn.execute(
        "UPDATE outbox SET status = ?1 WHERE intent_id = ?2",
        params![status, intent.intent_id.as_str()],
    )
    .unwrap();
}

#[test]
fn vertical_slice_open_intent_result_terminal_advance_recover() {
    let harness = Harness::new();
    let seed = harness.conn();
    let intent = seed_open_port_and_intent(&seed);

    assert_eq!(
        event_count(&seed),
        2,
        "seeded open-port prefix is committed"
    );
    assert_eq!(pending_count(&seed), 1, "derived intent starts pending");
    assert_eq!(outbox_status(&seed, &intent), "pending");
    assert!(matches!(
        store::load_cell(&seed, &cell()).unwrap(),
        State::AwaitingPorts { .. }
    ));
    drop(seed);

    let summary = harness.runner().run_once().unwrap();
    assert_eq!(
        summary,
        RunSummary {
            scanned: 1,
            delivered: 1,
            quarantined: 0,
        }
    );

    let verify = harness.conn();
    assert_eq!(event_count(&verify), 3, "runner result appended one event");
    assert_eq!(
        terminal_count(&verify),
        1,
        "one terminal for the correlation"
    );
    assert_eq!(outbox_status(&verify, &intent), "delivered");
    assert_eq!(outbox_status_count(&verify, "pending"), 0);
    assert_eq!(outbox_status_count(&verify, "delivered"), 1);
    assert_eq!(outbox_status_count(&verify, "quarantined"), 0);
    assert_eq!(
        inbox_count(&verify),
        1,
        "executor result command recorded once"
    );

    let folded = store::load_cell(&verify, &cell()).unwrap();
    assert_eq!(
        folded,
        State::Generating {
            turn: Turn::new(1),
            output_emitted: false,
        }
    );
    drop(verify);

    let recovery_conn = harness.conn();
    let world = recover(&recovery_conn, &harness.runner()).unwrap();
    assert_eq!(world.cells.get(&cell()), Some(&folded));
    assert_eq!(world.reconciled_terminal, 0);
    assert_eq!(world.redriven, RunSummary::default());
    assert_eq!(store::load_cell(&recovery_conn, &cell()).unwrap(), folded);
}

#[test]
fn duplicate_safety() {
    let mut harness = Harness::new();
    let seed = harness.conn();
    let intent = seed_open_port_and_intent(&seed);
    drop(seed);

    let first = harness.runner().run_once().unwrap();
    assert_eq!(
        first,
        RunSummary {
            scanned: 1,
            delivered: 1,
            quarantined: 0,
        }
    );

    let before_duplicate = harness.conn();
    let event_count_after_first = event_count(&before_duplicate);
    let terminal_count_after_first = terminal_count(&before_duplicate);
    assert_eq!(event_count_after_first, 3);
    assert_eq!(terminal_count_after_first, 1);
    drop(before_duplicate);

    let result_cmd =
        StubExecutor::new(ExecutorId::from_static("exec")).execute(&cell(), &intent, &open_meta());
    let result_cmd_id = result_cmd.cmd_id.as_str().to_owned();
    let duplicate = harness.dispatch().submit(result_cmd).unwrap();
    assert!(matches!(duplicate, RouteOutcome::Duplicate { .. }));

    let after_duplicate = harness.conn();
    assert_eq!(event_count(&after_duplicate), event_count_after_first);
    assert_eq!(terminal_count(&after_duplicate), terminal_count_after_first);
    assert_eq!(inbox_count_for_cmd(&after_duplicate, &result_cmd_id), 1);
    assert_eq!(inbox_count(&after_duplicate), 1);
    set_outbox_status(&after_duplicate, &intent, "pending");
    assert_eq!(outbox_status(&after_duplicate, &intent), "pending");
    drop(after_duplicate);

    harness.restart_writer();
    let recovery_conn = harness.conn();
    let recovered = recover(&recovery_conn, &harness.runner()).unwrap();
    assert_eq!(recovered.reconciled_terminal, 1);
    assert_eq!(recovered.redriven, RunSummary::default());
    assert_eq!(event_count(&recovery_conn), event_count_after_first);
    assert_eq!(terminal_count(&recovery_conn), terminal_count_after_first);
    assert_eq!(outbox_status(&recovery_conn, &intent), "delivered");

    let second_pass = harness.runner().run_once().unwrap();
    assert_eq!(second_pass, RunSummary::default());
    let final_conn = harness.conn();
    assert_eq!(event_count(&final_conn), event_count_after_first);
    assert_eq!(terminal_count(&final_conn), terminal_count_after_first);
}
