//! Accounts and access rights are saved in the vault. With login on and no
//! vault they exist only in memory, so every place that accepts a change to
//! them says that it won't survive a restart.

use super::AuthStore;
use crate::json::{Map, Value as JsonValue};

const UNSAVED_ACCOUNTS_WARNING: &str = "the vault is off, so users, passwords, roles, API keys and access rights are kept only in memory and are lost when the server stops; to save them, start the server on a database file with --vault (or REDDB_VAULT=true) and REDDB_VAULT_PASSPHRASE";

/// The warning to show when login is on and `store` can't save accounts.
///
/// A vault that still waits for its first administrator counts as saved: it is
/// written together with that administrator.
pub(crate) fn unsaved_accounts_warning(store: &AuthStore) -> Option<&'static str> {
    let has_vault = store.is_vault_backed() || store.bootstrap_requires_certificate_delivery();
    (store.is_enabled() && !has_vault).then_some(UNSAVED_ACCOUNTS_WARNING)
}

/// Like [`unsaved_accounts_warning`], for a change that was just accepted. It
/// also writes the log, because not every protocol can show the warning.
pub(crate) fn unsaved_change_warning(store: &AuthStore) -> Option<&'static str> {
    let warning = unsaved_accounts_warning(store)?;
    tracing::warn!("an account or access right was changed, but {warning}");
    Some(warning)
}

/// Add the warning to the JSON answer of a change that was just accepted.
pub(crate) fn add_unsaved_change_warning(store: &AuthStore, answer: &mut Map<String, JsonValue>) {
    if let Some(warning) = unsaved_change_warning(store) {
        answer.insert("warning".into(), JsonValue::String(warning.into()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::AuthConfig;
    use crate::storage::engine::pager::{Pager, PagerConfig};
    use std::sync::Arc;

    fn config(enabled: bool) -> AuthConfig {
        AuthConfig {
            enabled,
            ..AuthConfig::default()
        }
    }

    #[test]
    fn warns_only_when_login_is_on_and_there_is_no_vault() {
        assert!(unsaved_accounts_warning(&AuthStore::new(config(false))).is_none());
        assert!(unsaved_accounts_warning(&AuthStore::new(config(true))).is_some());

        let directory = tempfile::tempdir().expect("directory");
        let open = |name: &str| {
            Arc::new(
                Pager::open(directory.path().join(name), PagerConfig::default()).expect("pager"),
            )
        };
        let sealed = AuthStore::with_vault_passphrase(config(true), open("sealed.rdb"), "phrase")
            .expect("vault");
        assert!(sealed.is_vault_backed());
        assert!(unsaved_accounts_warning(&sealed).is_none());

        let waiting = AuthStore::with_vault(config(true), open("waiting.rdb"))
            .expect("vault without a first administrator");
        assert!(!waiting.is_vault_backed());
        assert!(unsaved_accounts_warning(&waiting).is_none());
    }
}
