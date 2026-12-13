use std::sync::Mutex;

use reddb_server::runtime::control_events::{
    ControlEvent, ControlEventCtx, ControlEventError, ControlEventLedger, EventId,
};

#[derive(Default)]
pub struct CapturingLedger {
    pub events: Mutex<Vec<(String, ControlEvent)>>,
}

impl ControlEventLedger for CapturingLedger {
    fn emit(
        &self,
        ctx: &ControlEventCtx<'_>,
        event: ControlEvent,
    ) -> Result<EventId, ControlEventError> {
        self.events
            .lock()
            .expect("events lock")
            .push((ctx.actor.kind_str().to_string(), event));
        Ok(EventId("captured".to_string()))
    }
}

pub struct FailingLedger;

impl ControlEventLedger for FailingLedger {
    fn emit(
        &self,
        _ctx: &ControlEventCtx<'_>,
        _event: ControlEvent,
    ) -> Result<EventId, ControlEventError> {
        Err(ControlEventError::Persistence("ledger down".to_string()))
    }
}
