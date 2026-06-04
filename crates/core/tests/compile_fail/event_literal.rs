use core::event::{Event, EVENT_SCHEMA_VERSION};
use core::ids::{CorrelationId, Epoch, ExecutorId, IdempotencyKey, LogicalPortId, Turn};
use core::port::{AllowedResponder, PortOpened, ResponseSchema, TimeoutPolicy};

fn main() {
    let opened = PortOpened {
        correlation_id: CorrelationId::from_static("corr"),
        logical_port_id: LogicalPortId::from_static("logical"),
        allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("exec")),
        response_schema: ResponseSchema::Echo,
        timeout_policy: TimeoutPolicy::None,
        parent_turn: Turn::new(1),
        epoch: Epoch::new(0),
        idempotency_key: IdempotencyKey::from_static("idem"),
    };

    let _forged = Event::PortOpened {
        schema_version: EVENT_SCHEMA_VERSION,
        opened,
    };
}
