//! Env-var-with-`_FILE`-companion helper (PLAN.md Phase 6.4).
//!
//! Centralises the pattern that ~5 modules independently reinvented:
//!   1. Read `VAR`. If non-empty/non-whitespace, return it.
//!   2. Otherwise read `VAR_FILE`. If set, treat its value as a path
//!      to a file containing the secret.
//!   3. `read_to_string` the file, trim trailing `\n`/`\r` (kubectl
//!      create secret + echo > file both append a newline), and
//!      return the contents if non-empty.
//!   4. On read failure, log a warning and return `None`. A server doesn't
//!      get that far: [`check_secret_files`] stops it at the start.

use std::ffi::OsString;

/// Read `name` from the env. If unset/empty, fall back to
/// `<name>_FILE`. Returns `None` when neither produces a usable
/// value. Trims trailing whitespace from file contents.
pub fn env_with_file_fallback(name: &str) -> Option<String> {
    secret_from_env(name).unwrap_or_else(|problem| {
        tracing::warn!(target: "reddb::secrets", "{problem}");
        None
    })
}

/// The value of the setting `name`. One that isn't text is an error: it is not
/// the same as no setting. The error doesn't show the value.
fn text_setting(name: &str, value: Option<OsString>) -> Result<Option<String>, String> {
    let text = value
        .map(OsString::into_string)
        .transpose()
        .map_err(|_| format!("{name} is set, but it isn't valid UTF-8 text"))?;
    Ok(text.filter(|text| !text.trim().is_empty()))
}

fn secret_file_path(name: &str) -> Result<Option<String>, String> {
    let name = format!("{name}_FILE");
    let path = text_setting(&name, std::env::var_os(&name))?;
    Ok(path.map(|path| path.trim().to_string()))
}

fn read_secret_file(name: &str, path: &str) -> Result<String, String> {
    let contents = std::fs::read_to_string(path)
        .map_err(|error| format!("{name}_FILE is set, but '{path}' can't be read: {error}"))?;
    let value = contents.trim_end_matches(['\n', '\r']);
    if value.trim().is_empty() {
        return Err(format!("{name}_FILE is set, but '{path}' is empty"));
    }
    Ok(value.to_string())
}

/// Like [`env_with_file_fallback`], but a file that can't be read is an error.
pub(crate) fn secret_from_env(name: &str) -> Result<Option<String>, String> {
    if let Some(value) = text_setting(name, std::env::var_os(name))? {
        return Ok(Some(value));
    }
    secret_file_path(name)?
        .map(|path| read_secret_file(name, &path))
        .transpose()
}

/// Like [`env_with_file_fallback`], for a secret without which something is
/// open to everybody. While its file can't be read, the last value from that
/// file stays valid. Before the first one, the answer is a value that nobody
/// knows.
pub(crate) fn guarding_secret(name: &'static str) -> Option<String> {
    static LAST: parking_lot::Mutex<std::collections::BTreeMap<&str, (String, String)>> =
        parking_lot::Mutex::new(std::collections::BTreeMap::new());
    match secret_from_env(name) {
        Ok(None) => None,
        Ok(Some(value)) => {
            if let Ok(Some(path)) = secret_file_path(name) {
                LAST.lock().insert(name, (path, value.clone()));
            }
            Some(value)
        }
        Err(problem) => {
            tracing::warn!(target: "reddb::secrets", "{problem}; the last value stays valid");
            let path = secret_file_path(name).ok().flatten();
            let last = LAST.lock();
            match last.get(name) {
                Some((from, value)) if Some(from) == path.as_ref() => Some(value.clone()),
                _ => Some(super::to_hex(&crate::auth::store::random_bytes(32))),
            }
        }
    }
}

/// Variables that earlier versions of the documentation named, but that the
/// server never read, with what to use instead. A server that was meant to be a
/// replica started alone, with an empty database, and accepted writes.
const NEVER_READ: &[(&str, &str)] = &[
    ("RED_REPLICATION_MODE", "REDDB_NODE_ROLE"),
    ("RED_PRIMARY_ADDR", "REDDB_PRIMARY_ADDR"),
    (
        "RED_PRIMARY_COMMIT_ACK_N",
        "RED_PRIMARY_COMMIT_POLICY=ack_n=<number>",
    ),
    (
        "RED_PRIMARY_COMMIT_DEADLINE_MS",
        "RED_REPLICATION_ACK_TIMEOUT_MS",
    ),
    ("RED_DATA_DIR", "REDDB_DATA_PATH"),
    ("RED_HTTP_BIND_ADDR", "REDDB_HTTP_BIND_ADDR"),
    ("RED_GRPC_BIND_ADDR", "REDDB_GRPC_BIND_ADDR"),
    ("RED_LOG_DIR", "--log-dir"),
    ("RED_LOG_LEVEL", "RUST_LOG"),
    ("RED_LOG_FORMAT", "--log-format"),
    ("RED_LOG_ROTATION_KEEP_DAYS", "--log-keep-days"),
];

/// One warning for each variable that is set, but never read.
pub(crate) fn ignored_variable_warnings() -> Vec<String> {
    NEVER_READ
        .iter()
        .filter(|(name, _)| std::env::var_os(name).is_some())
        .map(|(name, instead)| format!("{name} is set, but it has no effect; use {instead}"))
        .collect()
}

/// `RED_ADMIN_TOKEN` or its `_FILE` setting, when it is set without a value and
/// there is no token.
pub(crate) fn empty_admin_token_setting() -> Option<&'static str> {
    if secret_from_env("RED_ADMIN_TOKEN") != Ok(None) {
        return None;
    }
    ["RED_ADMIN_TOKEN", "RED_ADMIN_TOKEN_FILE"]
        .into_iter()
        .find(|name| std::env::var_os(name).is_some())
}

const ON: &[&str] = &["true", "1", "yes", "on"];
const OFF: &[&str] = &["false", "0", "no", "off"];

/// Switches that protect the data, with the values that turn them on and off.
/// Any other value would leave the protection off without an error.
const PROTECTING_SWITCHES: &[(&str, &[&str], &[&str])] = &[
    ("REDDB_AUTH", ON, OFF),
    ("REDDB_REQUIRE_AUTH", ON, OFF),
    ("REDDB_VAULT", ON, OFF),
    ("REDDB_COMPLIANCE_MODE", ON, OFF),
    ("RED_READONLY", ON, OFF),
    ("REDDB_READONLY", ON, OFF),
    // "on" never turned this one on.
    ("RED_LEASE_REQUIRED", &["true", "1", "yes"], OFF),
    (
        crate::auth::login_guard::ENV_SOURCE_BAN,
        &["true", "1", "on"],
        &["false", "0", "off"],
    ),
    (
        crate::auth::login_guard::ENV_ACCOUNT_DELAY,
        &["auto", "true", "1", "on"],
        &["false", "0", "off"],
    ),
];

/// Refuse a start when a switch that protects the data has a value that isn't
/// understood. The error doesn't show the value.
pub(crate) fn check_protecting_switches() -> Result<(), String> {
    check_protecting_switches_of(secret_from_env)
}

fn check_protecting_switches_of(
    setting: impl Fn(&str) -> Result<Option<String>, String>,
) -> Result<(), String> {
    for (name, on, off) in PROTECTING_SWITCHES {
        let Some(value) = setting(name)? else {
            continue;
        };
        let value = value.trim().to_ascii_lowercase();
        if !on.iter().chain(*off).any(|accepted| *accepted == value) {
            return Err(format!(
                "{name} has a value that isn't accepted; use {} to turn it on or {} to turn it off",
                on.join(", "),
                off.join(", ")
            ));
        }
    }
    // Any other value would mean that there is no limit.
    const LIMIT: &str = "RED_MAX_QPS_PER_CALLER";
    let limit = setting(LIMIT)?.map(|limit| limit.trim().parse::<f64>());
    if limit.is_some_and(|limit| !limit.is_ok_and(|limit| limit.is_finite() && limit >= 0.0)) {
        return Err(format!(
            "{LIMIT} has a value that isn't accepted; use a number of requests per second, or 0 for no limit"
        ));
    }
    Ok(())
}

/// Settings that only the first start uses. Their files may be gone later.
const FIRST_START_ENV: &[&str] = &[
    "REDDB_USERNAME",
    "REDDB_PASSWORD",
    "REDDB_CLOUD_HEAD_ADMIN",
    "REDDB_CLOUD_HEAD_ADMIN_PASSWORD",
    "REDDB_CUSTOMER_ADMIN",
    "REDDB_CUSTOMER_ADMIN_PASSWORD",
    "REDDB_BOOTSTRAP_MANIFEST",
    "REDDB_BOOTSTRAP_CERT_OUT",
    "REDDB_BOOTSTRAP_TOKEN",
];

/// Refuse a start when a `RED…` setting isn't text, or a `RED…_FILE` setting
/// names a file that can't be read or is empty: the server would run as if the
/// setting wasn't there.
/// `first_start` checks the settings of the first start instead of the others.
pub(crate) fn check_secret_files(first_start: bool) -> Result<(), String> {
    check_secret_files_of(std::env::vars_os(), first_start)
}

fn check_secret_files_of(
    variables: impl Iterator<Item = (OsString, OsString)>,
    first_start: bool,
) -> Result<(), String> {
    for (variable, value) in variables {
        let Some(variable) = variable.to_str() else {
            continue;
        };
        let name = variable.strip_suffix("_FILE").unwrap_or(variable);
        // The configuration file is optional.
        let ours = ["RED_", "REDDB_", "REDBLUE_"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
            && name != "REDDB_CONFIG";
        if !ours || FIRST_START_ENV.contains(&name) != first_start {
            continue;
        }
        let Some(value) = text_setting(variable, Some(value))? else {
            continue;
        };
        if name == variable {
            continue;
        }
        let path = value.trim();
        // The first start can be the one that writes the certificate. A vault
        // that exists doesn't open without it.
        if name == "REDDB_CERTIFICATE" && !std::path::Path::new(path).exists() {
            continue;
        }
        read_secret_file(name, path)?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::Mutex;

    // The env namespace is process-global, so serialise the tests
    // that mutate it; otherwise running in parallel would create
    // false negatives.
    fn env_lock() -> &'static Mutex<()> {
        static LOCK: std::sync::OnceLock<Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    #[test]
    fn returns_inline_when_set() {
        let _g = env_lock().lock();
        unsafe {
            std::env::set_var("REDDB_TEST_INLINE", "value-from-env");
            std::env::remove_var("REDDB_TEST_INLINE_FILE");
        }
        assert_eq!(
            env_with_file_fallback("REDDB_TEST_INLINE"),
            Some("value-from-env".to_string())
        );
        unsafe {
            std::env::remove_var("REDDB_TEST_INLINE");
        }
    }

    #[test]
    fn falls_back_to_file_when_inline_empty() {
        let _g = env_lock().lock();
        let dir =
            std::env::temp_dir().join(format!("reddb-env-secret-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("token");
        std::fs::write(&path, "value-from-file\n").unwrap();
        unsafe {
            std::env::remove_var("REDDB_TEST_FALLBACK");
            std::env::set_var("REDDB_TEST_FALLBACK_FILE", &path);
        }
        assert_eq!(
            env_with_file_fallback("REDDB_TEST_FALLBACK"),
            Some("value-from-file".to_string()) // trailing \n trimmed
        );
        unsafe {
            std::env::remove_var("REDDB_TEST_FALLBACK_FILE");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn inline_wins_over_file() {
        let _g = env_lock().lock();
        let dir = std::env::temp_dir().join(format!("reddb-env-precedence-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("token");
        std::fs::write(&path, "from-file").unwrap();
        unsafe {
            std::env::set_var("REDDB_TEST_PRIORITY", "from-env");
            std::env::set_var("REDDB_TEST_PRIORITY_FILE", &path);
        }
        assert_eq!(
            env_with_file_fallback("REDDB_TEST_PRIORITY"),
            Some("from-env".to_string())
        );
        unsafe {
            std::env::remove_var("REDDB_TEST_PRIORITY");
            std::env::remove_var("REDDB_TEST_PRIORITY_FILE");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn returns_none_when_neither_set() {
        let _g = env_lock().lock();
        unsafe {
            std::env::remove_var("REDDB_TEST_NONE");
            std::env::remove_var("REDDB_TEST_NONE_FILE");
        }
        assert_eq!(env_with_file_fallback("REDDB_TEST_NONE"), None);
    }

    #[test]
    fn read_failure_returns_none() {
        let _g = env_lock().lock();
        // No name of ours: a server that another test starts would refuse it.
        unsafe {
            std::env::remove_var("SECRET_TEST_BAD");
            std::env::set_var("SECRET_TEST_BAD_FILE", "/nonexistent/path/zzz");
        }
        assert_eq!(env_with_file_fallback("SECRET_TEST_BAD"), None);
        assert!(secret_from_env("SECRET_TEST_BAD")
            .expect_err("strict")
            .contains("SECRET_TEST_BAD_FILE is set, but '/nonexistent/path/zzz' can't be read"));
        unsafe {
            std::env::remove_var("SECRET_TEST_BAD_FILE");
        }
        assert_eq!(secret_from_env("SECRET_TEST_BAD"), Ok(None));
    }

    /// "hidden" and something that isn't text.
    pub(crate) fn not_text() -> OsString {
        #[cfg(unix)]
        return std::os::unix::ffi::OsStringExt::from_vec(b"hidden\xe9".to_vec());
        #[cfg(windows)]
        {
            let mut units: Vec<u16> = "hidden".encode_utf16().collect();
            units.push(0xd800);
            std::os::windows::ffi::OsStringExt::from_wide(&units)
        }
    }

    #[test]
    fn a_protecting_switch_accepts_only_values_it_understands() {
        for (name, on, off) in PROTECTING_SWITCHES {
            let check = |value: Option<&str>| {
                check_protecting_switches_of(|asked| {
                    Ok(value.filter(|_| asked == *name).map(str::to_string))
                })
            };
            assert_eq!(check(None), Ok(()), "{name}");
            for value in on.iter().chain(*off) {
                assert_eq!(check(Some(*value)), Ok(()), "{name}={value}");
                let shouted = format!(" {} ", value.to_ascii_uppercase());
                assert_eq!(check(Some(&shouted)), Ok(()), "{name}={shouted}");
            }
            for value in ["ture", "enabled", "2", "\"true\""] {
                let error = check(Some(value)).expect_err(name);
                assert!(error.starts_with(name), "{error}");
                assert!(error.contains(&on.join(", ")), "{error}");
                assert!(error.contains(&off.join(", ")), "{error}");
                assert!(!error.contains(value) || value == "2", "{error}");
            }
        }
        let limit = |value: &str| {
            check_protecting_switches_of(|name| {
                Ok((name == "RED_MAX_QPS_PER_CALLER").then(|| value.to_string()))
            })
        };
        for value in ["0", "100", " 0.5 "] {
            assert_eq!(limit(value), Ok(()), "{value}");
        }
        for value in ["100/s", "-1", "inf", "NaN"] {
            let error = limit(value).expect_err(value);
            assert!(error.starts_with("RED_MAX_QPS_PER_CALLER has"), "{error}");
        }
        let unreadable = |_: &str| Err("can't be read".to_string());
        check_protecting_switches_of(unreadable).expect_err("unreadable");
    }

    #[test]
    fn a_secret_file_must_be_readable_at_the_start() {
        let directory = tempfile::tempdir().expect("directory");
        let write = |name: &str, text: &str| {
            let path = directory.path().join(name);
            std::fs::write(&path, text).expect(name);
            path.into_os_string()
        };
        let (good, empty, blank) = (
            write("good", "secret\n"),
            write("empty", ""),
            write("blank", " \n"),
        );
        let missing = directory.path().join("missing").into_os_string();
        let folder = directory.path().as_os_str().to_os_string();
        let check = |name: &str, path: &OsString, first_start: bool| {
            check_secret_files_of(
                [
                    (OsString::from("PATH"), missing.clone()),
                    (OsString::from("OTHER_TOKEN_FILE"), missing.clone()),
                    (OsString::from("RED_ADMIN_TOKEN_FILE"), OsString::from(" ")),
                    (OsString::from(name), path.clone()),
                ]
                .into_iter(),
                first_start,
            )
        };
        for name in [
            "RED_ADMIN_TOKEN_FILE",
            "REDDB_VAULT_PASSPHRASE_FILE",
            "RED_ENCRYPTION_KEY_FILE",
            "REDDB_REQUIRE_AUTH_FILE",
            "RED_S3_SECRET_KEY_FILE",
            "REDDB_HTTP_TLS_KEY_FILE",
        ] {
            assert_eq!(check(name, &good, false), Ok(()), "{name}");
            for bad in [&empty, &blank, &missing, &folder] {
                let error = check(name, bad, false).expect_err(name);
                assert!(error.contains(name), "{error}");
                assert!(!error.contains("secret"), "{error}");
            }
            assert_eq!(check(name, &missing, true), Ok(()), "{name}");
        }
        for name in ["REDDB_PASSWORD_FILE", "REDDB_BOOTSTRAP_TOKEN_FILE"] {
            assert_eq!(check(name, &missing, false), Ok(()), "{name}");
            assert_eq!(check(name, &good, true), Ok(()), "{name}");
            check(name, &missing, true).expect_err(name);
            check(name, &empty, true).expect_err(name);
        }
        let certificate = "REDDB_CERTIFICATE_FILE";
        assert_eq!(check(certificate, &missing, false), Ok(()));
        check(certificate, &empty, false).expect_err("empty");
        assert_eq!(check("REDDB_CONFIG_FILE", &missing, false), Ok(()));

        // Neither the value nor the path may be something else than text.
        for name in ["RED_ADMIN_TOKEN", "RED_ADMIN_TOKEN_FILE", "REDDB_ANY"] {
            let error = check(name, &not_text(), false).expect_err(name);
            assert!(error.starts_with(&format!("{name} is set, but")), "{error}");
            assert!(!error.contains("hidden"), "{error}");
        }
        check("REDDB_PASSWORD", &not_text(), true).expect_err("first start");
        assert_eq!(check("REDDB_PASSWORD", &not_text(), false), Ok(()));
        assert_eq!(check("OTHER", &not_text(), false), Ok(()));
        assert_eq!(check("REDDB_ANY", &OsString::new(), false), Ok(()));
    }
}

/// The secret inputs the server accepts either inline or via a `_FILE`
/// companion. Giving both is a misconfiguration to refuse at boot, not a
/// precedence to resolve silently.
pub const FILE_BACKED_SECRET_ENV: &[&str] = &[
    "REDDB_CERTIFICATE",
    "REDDB_VAULT_PASSPHRASE",
    "REDDB_USERNAME",
    "REDDB_PASSWORD",
    "REDDB_ROOT_TOKEN",
    "RED_ADMIN_TOKEN",
];

/// The first secret that is set both inline and through its `_FILE`
/// companion, if any.
pub fn conflicting_secret_env() -> Option<&'static str> {
    FILE_BACKED_SECRET_ENV.iter().copied().find(|name| {
        let inline = std::env::var(name)
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false);
        let file = std::env::var(format!("{name}_FILE"))
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false);
        inline && file
    })
}
