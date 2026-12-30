use super::*;
use crate::runtime::probabilistic_store::ProbabilisticStore;

impl RedDBRuntime {
    pub(crate) fn vcs_initial_probabilistic_state(
        &self,
        _name: &str,
    ) -> RedDBResult<Option<UnifiedEntity>> {
        Ok(None)
    }

    pub(super) fn probabilistic_view(&self, _names: &[&str]) -> RedDBResult<ProbabilisticStore> {
        Ok(ProbabilisticStore::new())
    }

    pub(super) fn execute_versioned_probabilistic(
        &self,
        _raw_query: &str,
        _cmd: &ProbabilisticCommand,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        Ok(None)
    }
}
