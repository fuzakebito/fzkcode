use core::event::{decode_event, DecidedBatch, EVENT_SCHEMA_VERSION};

fn main() {
    let bytes = [0, 0, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0, 1];
    let decoded = decode_event(EVENT_SCHEMA_VERSION, &bytes).expect("committed event decodes");

    let _forged = DecidedBatch(vec![decoded]);
}
