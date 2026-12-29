use std::io::{BufRead, Write};
use std::path::PathBuf;

use crate::auth::store::AuthStore;
use crate::auth::AuthConfig;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::encoding::json_escape;

pub struct BootstrapArgs {
    pub path: PathBuf,
    pub vault: bool,
    pub username: String,
    pub password: Option<String>,
    pub password_stdin: bool,
    pub print_certificate: bool,
    pub json: bool,
}

#[derive(Debug)]
pub struct BootstrapOutcome {
    pub username: String,
    pub api_key: String,
    pub certificate: String,
}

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

    drop(store);
    drop(runtime);

    Ok(BootstrapOutcome {
        username: result.user.username,
        api_key,
        certificate,
    })
}

fn resolve_password(args: &BootstrapArgs) -> Result<String, String> {
    if args.password_stdin {
        let mut buf = String::new();
        let stdin = std::io::stdin();
        stdin
            .lock()
            .read_line(&mut buf)
            .map_err(|err| format!("read password from stdin: {err}"))?;
        let trimmed = buf.trim_end_matches(['\n', '\r']).to_string();
        return Ok(trimmed);
    }
    if let Some(p) = args.password.as_ref() {
        let _ = writeln!(
            std::io::stderr(),
            "warning: --password leaks credentials to /proc/<pid>/cmdline; prefer --password-stdin or REDDB_PASSWORD_FILE"
        );
        return Ok(p.clone());
    }
    if let Some(env_pwd) = crate::utils::env_with_file_fallback("REDDB_PASSWORD") {
        return Ok(env_pwd);
    }
    Ok(String::new())
}

pub fn render_success(outcome: &BootstrapOutcome, args: &BootstrapArgs) {
    if args.json {
        println!(
            "{{\"username\":\"{}\",\"token\":\"{}\",\"certificate\":\"{}\"}}",
            json_escape(&outcome.username),
            json_escape(&outcome.api_key),
            json_escape(&outcome.certificate),
        );
        return;
    }
    if args.print_certificate {
        println!("{}", outcome.certificate);
        return;
    }
    if outcome.certificate.is_empty() {
        eprintln!(
            "[reddb] bootstrapped admin user `{}` using the configured vault passphrase",
            outcome.username
        );
        return;
    }
    eprintln!(
        "[reddb] bootstrapped admin user `{}` — SAVE THIS CERTIFICATE (only way to unseal):",
        outcome.username
    );
    println!("{}", outcome.certificate);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, OnceLock};

    fn env_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    fn restore_env_var(name: &str, value: Option<std::ffi::OsString>) {
        unsafe {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }

    #[test]
    fn vault_flag_required() {
        let args = BootstrapArgs {
            path: PathBuf::from("/tmp/reddb-bootstrap-test.rdb"),
            vault: false,
            username: "admin".into(),
            password: Some("hunter2".into()),
            password_stdin: false,
            print_certificate: false,
            json: false,
        };
        let err = run(args).unwrap_err();
        assert!(err.contains("--vault"), "got: {err}");
    }

    #[test]
    fn resolve_password_reads_file_env() {
        let _guard = env_lock().lock().unwrap();
        let old = std::env::var_os("REDDB_PASSWORD");
        let old_file = std::env::var_os("REDDB_PASSWORD_FILE");
        let dir =
            std::env::temp_dir().join(format!("reddb-bootstrap-password-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("password");
        std::fs::write(&path, "from-file\n").unwrap();
        unsafe {
            std::env::remove_var("REDDB_PASSWORD");
            std::env::set_var("REDDB_PASSWORD_FILE", &path);
        }
        let args = BootstrapArgs {
            path: PathBuf::from("/tmp/reddb-bootstrap-test.rdb"),
            vault: true,
            username: "admin".into(),
            password: None,
            password_stdin: false,
            print_certificate: false,
            json: false,
        };

        assert_eq!(resolve_password(&args).unwrap(), "from-file");

        restore_env_var("REDDB_PASSWORD", old);
        restore_env_var("REDDB_PASSWORD_FILE", old_file);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn json_escape_handles_control_chars() {
        assert_eq!(json_escape("a\"b"), "a\\\"b");
        assert_eq!(json_escape("a\\b"), "a\\\\b");
        assert_eq!(json_escape("x\n"), "x\\n");
        assert_eq!(json_escape("\t"), "\\t");
    }
}
