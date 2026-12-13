//! `red bootstrap` — headless first-admin bootstrap for containers.
//!
//! Opens (or creates) the database file at `--path`, prepares the encrypted
//! vault, runs `AuthStore::bootstrap` once, and prints the freshly-issued
//! unseal certificate. Exits non-zero on any failure.

use std::io::{BufRead, Write};
use std::path::PathBuf;

use crate::auth::store::AuthStore;
use crate::auth::AuthConfig;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::encoding::json_escape;

/// Parsed args for `red bootstrap`.
pub struct BootstrapArgs {
    pub path: PathBuf,
    pub vault: bool,
    pub username: String,
    /// Provided by `--password`. None when `--password-stdin` will supply it.
    pub password: Option<String>,
    pub password_stdin: bool,
    pub print_certificate: bool,
    pub json: bool,
}

/// Outcome rendered by [`run`] on success.
#[derive(Debug)]
pub struct BootstrapOutcome {
    pub username: String,
    pub api_key: String,
    pub certificate: String,
}

/// Execute the bootstrap subcommand.
pub fn run(args: BootstrapArgs) -> Result<BootstrapOutcome, String> {
    if !args.vault {
        return Err(
            "bootstrap requires --vault (admin credentials must be sealed in the encrypted vault)"
                .to_string(),
        );
    }
    if args.username.trim().is_empty() {
        return Err(
            "username is required (use --username, or set REDDB_USERNAME / REDDB_USERNAME_FILE)"
                .to_string(),
        );
    }
    let password = resolve_password(&args)?;
    if password.is_empty() {
        return Err("password is required (use --password-stdin or REDDB_PASSWORD_FILE)".into());
    }

    // Vault bootstrap needs a paged store, so opt into operational-directory layout.
    let opts = RedDBOptions::persistent(&args.path)
        .with_storage_profile(crate::storage::StorageProfileSelection {
            deploy_profile: crate::storage::DeployProfile::Embedded,
            packaging: crate::storage::StoragePackaging::OperationalDirectory,
            replica_count: 0,
            managed_backup: false,
            wal_retention: false,
        })
        .map_err(|err| format!("storage profile: {err}"))?;
    let runtime = RedDBRuntime::with_options(opts).map_err(|err| format!("open db: {err}"))?;
    let pager = runtime
        .db()
        .store()
        .pager()
        .cloned()
        .ok_or_else(|| "vault requires a paged database (persistent mode)".to_string())?;

    let config = AuthConfig {
        vault_enabled: true,
        ..AuthConfig::default()
    };
    let store = AuthStore::with_vault(config, pager).map_err(|err| format!("open vault: {err}"))?;
    if !store.needs_bootstrap() {
        let _ = runtime.checkpoint();
        return Err("already bootstrapped — bootstrap is one-shot and irreversible".into());
    }

    let result = store
        .bootstrap(&args.username, &password)
        .map_err(|err| format!("bootstrap: {err}"))?;

    crate::service_cli::install_allow_all_policy(&store)?;
    store
        .attach_policy(
            crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform(
                result.user.username.clone(),
            )),
            crate::service_cli::FIRST_ADMIN_ALLOW_ALL_POLICY,
        )
        .map_err(|err| format!("attach bootstrap policy: {err}"))?;
    store
        .persist_to_vault_result()
        .map_err(|err| format!("persist bootstrap policy: {err}"))?;

    let certificate = result.certificate.clone().unwrap_or_default();
    let api_key = result.api_key.key.clone();
    // Vault::save() already flushed the reserved vault pages; skip checkpoint().
    drop(store);
    drop(runtime);

    Ok(BootstrapOutcome {
        username: result.user.username,
        api_key,
        certificate,
    })
}

/// Resolve password from `--password-stdin`, `--password`, or `REDDB_PASSWORD` / `_FILE`.
fn resolve_password(args: &BootstrapArgs) -> Result<String, String> {
    if args.password_stdin {
        let mut buf = String::new();
        std::io::stdin()
            .lock()
            .read_line(&mut buf)
            .map_err(|err| format!("read password from stdin: {err}"))?;
        return Ok(buf.trim_end_matches(['\n', '\r']).to_string());
    }
    if let Some(p) = args.password.as_ref() {
        let _ = writeln!(
            std::io::stderr(),
            "warning: --password leaks credentials to /proc/<pid>/cmdline; prefer --password-stdin or REDDB_PASSWORD_FILE"
        );
        return Ok(p.clone());
    }
    Ok(crate::utils::env_with_file_fallback("REDDB_PASSWORD").unwrap_or_default())
}

/// Render the outcome to stdout, honouring the requested format.
pub fn render_success(outcome: &BootstrapOutcome, args: &BootstrapArgs) {
    if args.json {
        println!(
            "{{\"username\":\"{}\",\"token\":\"{}\",\"certificate\":\"{}\"}}",
            json_escape(&outcome.username),
            json_escape(&outcome.api_key),
            json_escape(&outcome.certificate),
        );
    } else if args.print_certificate {
        println!("{}", outcome.certificate);
    } else if outcome.certificate.is_empty() {
        eprintln!(
            "[reddb] bootstrapped admin user `{}` using the configured vault passphrase",
            outcome.username
        );
    } else {
        eprintln!(
            "[reddb] bootstrapped admin user `{}` — SAVE THIS CERTIFICATE (only way to unseal):",
            outcome.username
        );
        println!("{}", outcome.certificate);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, OnceLock};

    fn env_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    fn base_args(vault: bool, password: Option<&str>) -> BootstrapArgs {
        BootstrapArgs {
            path: PathBuf::from("/tmp/reddb-bootstrap-test.rdb"),
            vault,
            username: "admin".into(),
            password: password.map(str::to_string),
            password_stdin: false,
            print_certificate: false,
            json: false,
        }
    }

    #[test]
    fn vault_flag_required_and_json_escape() {
        let err = run(base_args(false, Some("hunter2"))).expect_err("requires --vault");
        assert!(err.contains("--vault"), "got: {err}");
        assert_eq!(json_escape("a\"b"), "a\\\"b");
        assert_eq!(json_escape("a\\b"), "a\\\\b");
        assert_eq!(json_escape("x\n"), "x\\n");
        assert_eq!(json_escape("\t"), "\\t");
    }

    #[test]
    fn resolve_password_reads_file_env() {
        let _guard = env_lock().lock().expect("env lock");
        let old = std::env::var_os("REDDB_PASSWORD");
        let old_file = std::env::var_os("REDDB_PASSWORD_FILE");
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("password");
        std::fs::write(&path, "from-file\n").expect("write password");
        unsafe {
            std::env::remove_var("REDDB_PASSWORD");
            std::env::set_var("REDDB_PASSWORD_FILE", &path);
        }
        assert_eq!(
            resolve_password(&base_args(true, None)).expect("resolve"),
            "from-file"
        );
        unsafe {
            match old {
                Some(v) => std::env::set_var("REDDB_PASSWORD", v),
                None => std::env::remove_var("REDDB_PASSWORD"),
            }
            match old_file {
                Some(v) => std::env::set_var("REDDB_PASSWORD_FILE", v),
                None => std::env::remove_var("REDDB_PASSWORD_FILE"),
            }
        }
    }
}
