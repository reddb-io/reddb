pub(crate) mod cgroup_cpu;
pub(crate) mod cgroup_memory;
pub mod env_secret;
pub mod file_mode;
pub mod hardware_envelope;
pub mod hardware_governor;
pub mod hex;
pub mod json;
pub mod oom_rescue;
pub mod time;

pub(crate) use env_secret::{
    check_protecting_switches, check_secret_files, empty_admin_token_setting, guarding_secret,
    ignored_variable_warnings, secret_from_env,
};
pub use env_secret::{conflicting_secret_env, env_with_file_fallback};
pub use hardware_envelope::{
    apply_background_thread_priority, AutoTuningPlan, CpuQuotaSource, HardwareEnvelope,
    MorselExecutionPlan, StorageHardwareProbe, StorageTier, HTAP_DEFAULT_MORSEL_ROWS,
    HTAP_MAX_MORSEL_ROWS, HTAP_MAX_PARALLEL_WORKERS, HTAP_MIN_PARALLEL_ROWS,
};
pub use hardware_governor::{
    BottleneckHint, HardwareGovernor, HardwareGovernorPosture, HardwareGovernorSnapshot,
    HardwareGreedMode,
};
pub use hex::{to_hex, to_hex_prefix};
pub use oom_rescue::{
    check_current_statement_not_condemned, condemn_current_statement, global_oom_rescue,
    install_statement_condemnation, is_current_statement_condemned, OomRescue, OomRescueSnapshot,
    StatementCondemnationGuard, StatementCondemnationToken,
};
pub use time::{now_unix_millis, now_unix_nanos, now_unix_secs};

/// Stack for a background thread that runs checkpoints, backups or queries, or
/// that applies the records of a primary.
/// They can need more than Rust's 2 MiB default, and an overflow aborts the
/// server.
pub(crate) const BACKGROUND_THREAD_STACK_BYTES: usize = 8 * 1024 * 1024;

/// The server of an address, for an error text. The rest can be a
/// secret, as in a signed address, and an error text goes to the server log.
pub(crate) fn server_of_address(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#', '\\']).next().unwrap_or_default();
    authority.rsplit('@').next().unwrap_or_default()
}

/// Whether `text` contains `word`, in any mix of ASCII upper and lower case.
/// Statements can hold thousands of rows, so this jumps from one possible
/// first letter to the next instead of comparing at every byte.
pub(crate) fn contains_ascii_ci(text: &[u8], word: &[u8]) -> bool {
    let Some((first, rest)) = word.split_first() else {
        return true;
    };
    memchr::memchr2_iter(first.to_ascii_lowercase(), first.to_ascii_uppercase(), text).any(|at| {
        text[at + 1..]
            .get(..rest.len())
            .is_some_and(|part| part.eq_ignore_ascii_case(rest))
    })
}

#[cfg(test)]
mod tests {
    use super::{contains_ascii_ci, server_of_address};

    #[test]
    fn only_the_server_of_an_address_is_named() {
        for address in [
            "https://images.example:8443/a.png?signature=made-up",
            "https://user:made-up@images.example:8443/a.png",
            "https://images.example:8443?made-up",
            "https://images.example:8443#made-up@other",
            "images.example:8443/made-up",
        ] {
            assert_eq!(
                server_of_address(address),
                "images.example:8443",
                "{address}"
            );
        }
    }

    #[test]
    fn contains_ascii_ci_finds_the_same_words_as_a_plain_search() {
        // Every text of up to five of these characters, so every position,
        // partial match and end of the text occurs.
        let letters = ['a', 'S', 's', 'K', 'k', ' ', 'é'];
        let mut texts = vec![String::new()];
        let mut from = 0;
        for _ in 0..5 {
            let to = texts.len();
            for at in from..to {
                for letter in letters {
                    texts.push(format!("{}{letter}", texts[at]));
                }
            }
            from = to;
        }
        for word in ["", "a", "ask ", "ASK", "sKs", "ss", "ask a"] {
            for text in &texts {
                let plain = text
                    .to_ascii_lowercase()
                    .contains(&word.to_ascii_lowercase());
                let found = contains_ascii_ci(text.as_bytes(), word.as_bytes());
                assert_eq!(found, plain, "{word:?} in {text:?}");
            }
        }
    }
}
