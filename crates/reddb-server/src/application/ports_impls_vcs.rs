use super::*;

use crate::application::vcs::{
    AsOfSpec, Author, CheckoutInput, Commit, CommitHash, Conflict, CreateBranchInput,
    CreateCommitInput, CreateTagInput, Diff, DiffInput, LogInput, MergeInput, MergeOutcome, Ref,
    ResetInput, Status, StatusInput,
};
use crate::json::Value as JsonValue;
use crate::storage::transaction::snapshot::Xid;

impl RuntimeVcsPort for RedDBRuntime {
    delegate_runtime_methods! {
        fn vcs_commit(&self, input: CreateCommitInput) -> RedDBResult<Commit>;
        fn vcs_branch_create(&self, input: CreateBranchInput) -> RedDBResult<Ref>;
        fn vcs_branch_delete(&self, name: &str) -> RedDBResult<()>;
        fn vcs_tag_create(&self, input: CreateTagInput) -> RedDBResult<Ref>;
        fn vcs_tag_delete(&self, name: &str) -> RedDBResult<()>;
        fn vcs_list_refs(&self, prefix: Option<&str>) -> RedDBResult<Vec<Ref>>;
        fn vcs_checkout(&self, input: CheckoutInput) -> RedDBResult<Ref>;
        fn vcs_merge(&self, input: MergeInput) -> RedDBResult<MergeOutcome>;
        fn vcs_cherry_pick(&self, connection_id: u64, commit: &str, author: Author) -> RedDBResult<MergeOutcome>;
        fn vcs_revert(&self, connection_id: u64, commit: &str, author: Author) -> RedDBResult<Commit>;
        fn vcs_reset(&self, input: ResetInput) -> RedDBResult<()>;
        fn vcs_log(&self, input: LogInput) -> RedDBResult<Vec<Commit>>;
        fn vcs_diff(&self, input: DiffInput) -> RedDBResult<Diff>;
        fn vcs_status(&self, input: StatusInput) -> RedDBResult<Status>;
        fn vcs_lca(&self, a: &str, b: &str) -> RedDBResult<Option<CommitHash>>;
        fn vcs_conflicts_list(&self, merge_state_id: &str) -> RedDBResult<Vec<Conflict>>;
        fn vcs_conflict_resolve(&self, conflict_id: &str, resolved: JsonValue) -> RedDBResult<()>;
        fn vcs_resolve_as_of(&self, spec: AsOfSpec) -> RedDBResult<Xid>;
        fn vcs_resolve_commitish(&self, spec: &str) -> RedDBResult<CommitHash>;
        fn vcs_set_versioned(&self, collection: &str, enabled: bool) -> RedDBResult<()>;
        fn vcs_list_versioned(&self) -> RedDBResult<Vec<String>>;
        fn vcs_is_versioned(&self, collection: &str) -> RedDBResult<bool>;
    }
}
