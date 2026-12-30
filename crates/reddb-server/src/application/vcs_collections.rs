pub const COMMITS: &str = "red.vcs.commits";

pub const REFS: &str = "red.vcs.refs";

pub const WORKSETS: &str = "red.vcs.worksets";

pub const CLOSURE: &str = "red.vcs.closure";

pub const CONFLICTS: &str = "red.vcs.conflicts";

pub const MERGE_STATE: &str = "red.vcs.merge_state";

pub const REMOTES: &str = "red.vcs.remotes";

pub const SETTINGS: &str = "red.vcs.settings";

pub const ALL: &[&str] = &[
    COMMITS,
    REFS,
    WORKSETS,
    CLOSURE,
    CONFLICTS,
    MERGE_STATE,
    REMOTES,
    SETTINGS,
];

pub const DEFAULT_BRANCH_REF: &str = "refs/heads/main";

pub const BRANCH_REF_PREFIX: &str = "refs/heads/";

pub const TAG_REF_PREFIX: &str = "refs/tags/";

pub const HEAD_ID_PREFIX: &str = "HEAD:";

pub const CONFIG_NAMESPACE: &str = "vcs";
