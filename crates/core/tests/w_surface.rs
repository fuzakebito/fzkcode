use core::decide::decide;
use core::decision::Decision;
use core::event::{decode_event, encode_event, Event, EVENT_SCHEMA_VERSION};
use core::ids::{CellId, CmdId, Turn};
use core::message::{Command, CommandPayload};
use core::state::State;

fn start_turn_command() -> Command {
    Command {
        cmd_id: CmdId::from_static("cmd-w-surface-start"),
        cell_id: CellId::from_static("cell-w-surface"),
        correlation_id: None,
        payload: CommandPayload::StartTurn,
        observed_revision: None,
        target_epoch: None,
        parent_turn: None,
        allowed_responder_claim: None,
    }
}

#[test]
fn w_surface_read_replay_paths_do_not_require_public_batch_construction() {
    let decision = decide(&State::initial(), &start_turn_command());
    let Decision::Commit(batch) = decision else {
        panic!("start turn must commit one decided batch");
    };

    assert_eq!(batch.len(), 1);
    assert!(!batch.is_empty());

    let decided_events: &[Event] = batch.events();
    let decided_event = &decided_events[0];
    assert_eq!(decided_event.turn(), Some(Turn::new(1)));

    let encoded = encode_event(decided_event);
    let decoded = decode_event(EVENT_SCHEMA_VERSION, &encoded).expect("committed bytes decode");
    assert_eq!(&decoded, decided_event);
    assert_eq!(decoded.schema_version(), EVENT_SCHEMA_VERSION);
    assert_eq!(decoded.turn(), Some(Turn::new(1)));
    assert_eq!(encode_event(&decoded), encoded);

    let replay_events = [decoded];
    assert_eq!(replay_events.len(), decided_events.len());
}
