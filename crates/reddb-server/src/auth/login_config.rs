//! Login-protection settings: one catalog for the environment and
//! `red.config`.
//!
//! Every knob of the login rate limit ([`super::login_rate_limit`]), the
//! failed-login guard ([`super::login_guard`]) and the session lifetime has a
//! `red.config` key (`auth.login.*`, `auth.session_ttl_secs`) and an
//! environment variable. Precedence is **environment > `red.config` >
//! default**, and the environment is a per-key **lock**: a key set in the
//! environment takes that value whatever `red.config` says, so a platform
//! can pin a setting that a database admin cannot change with
//! `SET CONFIG`. It is not a floor: the environment value wins even when
//! `red.config` asks for stricter protection. A key set in the environment
//! to an invalid value stays locked (at its default, never at the
//! `red.config` value), logs an error and is reported as `env-invalid`.
//!
//! A `red.config` value is validated against the same bounds when it is
//! written ([`validate`]), so an invalid value is refused at `SET CONFIG`
//! time instead of being ignored later. [`resolve`] runs only when the
//! configuration changes (boot, `SET CONFIG`, the HTTP config API); the
//! login path reads the resulting in-memory snapshot and never touches
//! storage.

use reddb_types::Value;

use super::login_guard::{IpCidr, LoginGuardConfig};
use super::login_rate_limit::LoginRateLimitConfig;

/// Where an effective value came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingSource {
    Env,
    /// Set in the environment to an invalid value: locked at the default.
    EnvInvalid,
    Config,
    Default,
}

impl SettingSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Env => "env",
            Self::EnvInvalid => "env-invalid",
            Self::Config => "config",
            Self::Default => "default",
        }
    }
}

/// Longest accepted duration: a year (366 days).
pub const MAX_DURATION_SECS: u64 = 366 * 24 * 3600;
pub const SESSION_TTL_KEY: &str = "auth.session_ttl_secs";
pub const ENV_SESSION_TTL_SECS: &str = "REDDB_AUTH_SESSION_TTL_SECS";
/// Session lifetime bounds: one minute to 30 days.
pub const SESSION_TTL_MIN_SECS: u64 = 60;
pub const SESSION_TTL_MAX_SECS: u64 = 30 * 24 * 3600;

/// How a value is parsed and bounded.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Kind {
    /// Unsigned integer within `min..=max`.
    Count { min: u64, max: u64 },
    /// Non-negative finite rate (tokens per second); `0` disables.
    Rate,
    /// Positive finite multiplier.
    Factor,
    /// Whole seconds within `min..=max`.
    Secs { min: u64, max: u64 },
    /// Whole milliseconds up to a year.
    Millis,
    /// `on` / `off` (or `true` / `false`, `1` / `0`).
    Switch,
    /// `auto`, `on` or `off`.
    DelayMode,
    /// Comma- or space-separated IPv4/IPv6 networks.
    Cidrs,
}

/// One login-protection setting.
#[derive(Debug, Clone, Copy)]
pub struct Setting {
    /// Canonical `red.config` key.
    pub key: &'static str,
    /// Environment variable that overrides it.
    pub env: &'static str,
    pub kind: Kind,
    /// Default, as it is displayed.
    pub default: &'static str,
}

const fn count(max: u64) -> Kind {
    Kind::Count { min: 0, max }
}

const SECS: Kind = Kind::Secs {
    min: 0,
    max: MAX_DURATION_SECS,
};

use super::login_guard as g;
use super::login_rate_limit as r;

/// Every setting. The defaults mirror the constants of the two modules; a
/// test checks that resolving them yields the built-in defaults.
pub const SETTINGS: &[Setting] = &[
    Setting {
        key: "auth.login.principal.burst",
        env: r::ENV_PRINCIPAL_BURST,
        kind: count(1_000_000),
        default: "10",
    },
    Setting {
        key: "auth.login.principal.refill_per_sec",
        env: r::ENV_PRINCIPAL_REFILL_PER_SEC,
        kind: Kind::Rate,
        default: "1",
    },
    Setting {
        key: "auth.login.source.burst",
        env: r::ENV_SOURCE_BURST,
        kind: count(1_000_000),
        default: "0",
    },
    Setting {
        key: "auth.login.source.refill_per_sec",
        env: r::ENV_SOURCE_REFILL_PER_SEC,
        kind: Kind::Rate,
        default: "2",
    },
    Setting {
        key: "auth.login.scram.burst",
        env: r::ENV_SCRAM_BURST,
        kind: count(1_000_000),
        default: "100",
    },
    Setting {
        key: "auth.login.scram.refill_per_sec",
        env: r::ENV_SCRAM_REFILL_PER_SEC,
        kind: Kind::Rate,
        default: "1",
    },
    Setting {
        key: "auth.login.max_keys",
        env: r::ENV_MAX_TRACKED_KEYS,
        kind: Kind::Count {
            min: 1,
            max: 10_000_000,
        },
        default: "10000",
    },
    Setting {
        key: "auth.login.ban.source",
        env: g::ENV_SOURCE_BAN,
        kind: Kind::Switch,
        default: "off",
    },
    Setting {
        key: "auth.login.ban.max_retry",
        env: g::ENV_SOURCE_MAX_RETRY,
        kind: count(1_000),
        default: "5",
    },
    Setting {
        key: "auth.login.ban.find_time_secs",
        env: g::ENV_SOURCE_FIND_TIME_SECS,
        kind: SECS,
        default: "600",
    },
    Setting {
        key: "auth.login.ban.ban_time_secs",
        env: g::ENV_SOURCE_BAN_TIME_SECS,
        kind: SECS,
        default: "600",
    },
    Setting {
        key: "auth.login.ban.factor",
        env: g::ENV_SOURCE_BAN_FACTOR,
        kind: Kind::Factor,
        default: "1",
    },
    Setting {
        key: "auth.login.ban.max_time_secs",
        env: g::ENV_SOURCE_MAX_TIME_SECS,
        kind: SECS,
        default: "86400",
    },
    Setting {
        key: "auth.login.ban.recidive.max_bans",
        env: g::ENV_RECIDIVE_MAX_BANS,
        kind: count(64),
        default: "5",
    },
    Setting {
        key: "auth.login.ban.recidive.find_time_secs",
        env: g::ENV_RECIDIVE_FIND_TIME_SECS,
        kind: SECS,
        default: "86400",
    },
    Setting {
        key: "auth.login.ban.recidive.ban_time_secs",
        env: g::ENV_RECIDIVE_BAN_TIME_SECS,
        kind: SECS,
        default: "",
    },
    Setting {
        key: "auth.login.ban.ignore_cidrs",
        env: g::ENV_IGNORE_CIDRS,
        kind: Kind::Cidrs,
        default: g::DEFAULT_IGNORE_CIDRS,
    },
    Setting {
        key: "auth.login.account_delay.mode",
        env: g::ENV_ACCOUNT_DELAY,
        kind: Kind::DelayMode,
        default: "auto",
    },
    Setting {
        key: "auth.login.account_delay.threshold",
        env: g::ENV_ACCOUNT_DELAY_THRESHOLD,
        kind: count(1_000_000),
        default: "5",
    },
    Setting {
        key: "auth.login.account_delay.min_ms",
        env: g::ENV_ACCOUNT_MIN_DELAY_MS,
        kind: Kind::Millis,
        default: "1000",
    },
    Setting {
        key: "auth.login.account_delay.max_ms",
        env: g::ENV_ACCOUNT_MAX_DELAY_MS,
        kind: Kind::Millis,
        default: "30000",
    },
    Setting {
        key: "auth.login.account_delay.failure_reset_secs",
        env: g::ENV_ACCOUNT_FAILURE_RESET_SECS,
        kind: SECS,
        default: "900",
    },
    Setting {
        key: "auth.login.account_delay.all_sources_threshold",
        env: g::ENV_ALL_SOURCES_THRESHOLD,
        kind: count(1_000_000),
        default: "50",
    },
    Setting {
        key: "auth.login.known_source_ttl_secs",
        env: g::ENV_KNOWN_SOURCE_TTL_SECS,
        kind: SECS,
        default: "2592000",
    },
    Setting {
        key: "auth.login.account_lock.failures",
        env: g::ENV_ACCOUNT_LOCK_FAILURES,
        kind: count(1_000_000),
        default: "0",
    },
    Setting {
        key: "auth.login.account_lock.secs",
        env: g::ENV_ACCOUNT_LOCK_SECS,
        kind: SECS,
        default: "900",
    },
    Setting {
        key: "auth.login.guard.max_keys",
        env: g::ENV_MAX_TRACKED_KEYS,
        kind: Kind::Count {
            min: 1,
            max: 10_000_000,
        },
        default: "10000",
    },
    Setting {
        key: SESSION_TTL_KEY,
        env: ENV_SESSION_TTL_SECS,
        kind: Kind::Secs {
            min: SESSION_TTL_MIN_SECS,
            max: SESSION_TTL_MAX_SECS,
        },
        default: "3600",
    },
];

/// The setting stored under `key`, if it is a login-protection key.
pub fn setting(key: &str) -> Option<&'static Setting> {
    SETTINGS
        .iter()
        .find(|setting| setting.key.eq_ignore_ascii_case(key))
}

/// Whether writing `key` (a key or a subtree prefix) can change a setting.
pub fn touches_settings(key: &str) -> bool {
    let key = key.trim_matches('.');
    key.is_empty()
        || SETTINGS.iter().any(|setting| {
            setting.key == key
                || setting
                    .key
                    .strip_prefix(key)
                    .is_some_and(|rest| rest.starts_with('.'))
        })
}

/// The text of a scalar config value, or `None` for anything else.
pub(crate) fn value_text(value: &Value) -> Option<String> {
    match value {
        Value::Text(text) => Some(text.trim().to_string()),
        Value::Integer(n) => Some(n.to_string()),
        Value::UnsignedInteger(n) => Some(n.to_string()),
        Value::Float(n) => Some(n.to_string()),
        Value::Boolean(b) => Some(if *b { "on" } else { "off" }.to_string()),
        _ => None,
    }
}

impl Setting {
    /// Check `text` against this setting's kind and bounds.
    pub fn check(&self, text: &str) -> Result<(), String> {
        let text = text.trim();
        let fail = |expected: String| {
            Err(format!(
                "invalid value `{text}` for `{}`: expected {expected}",
                self.key
            ))
        };
        match self.kind {
            Kind::Count { min, max } => match text.parse::<u64>() {
                Ok(n) if (min..=max).contains(&n) => Ok(()),
                _ => fail(format!("an integer from {min} to {max}")),
            },
            Kind::Rate => match text.parse::<f64>() {
                Ok(f) if f.is_finite() && (0.0..=1e9).contains(&f) => Ok(()),
                _ => fail("a rate from 0 to 1000000000 per second".to_string()),
            },
            Kind::Factor => match text.parse::<f64>() {
                Ok(f) if f.is_finite() && f > 0.0 && f <= 1e6 => Ok(()),
                _ => fail("a number above 0 and at most 1000000".to_string()),
            },
            Kind::Secs { min, max } => match text.parse::<u64>() {
                Ok(n) if (min..=max).contains(&n) => Ok(()),
                _ => fail(format!("whole seconds from {min} to {max}")),
            },
            Kind::Millis => match text.parse::<u64>() {
                Ok(n) if n <= MAX_DURATION_SECS * 1000 => Ok(()),
                _ => fail(format!(
                    "whole milliseconds from 0 to {}",
                    MAX_DURATION_SECS * 1000
                )),
            },
            Kind::Switch => match text.to_ascii_lowercase().as_str() {
                "on" | "off" | "true" | "false" | "1" | "0" => Ok(()),
                _ => fail("`on` or `off`".to_string()),
            },
            Kind::DelayMode => match text.to_ascii_lowercase().as_str() {
                "auto" | "on" | "off" | "true" | "false" | "1" | "0" => Ok(()),
                _ => fail("`auto`, `on` or `off`".to_string()),
            },
            Kind::Cidrs => {
                let bad = text
                    .split(|c: char| c == ',' || c.is_whitespace())
                    .filter(|item| !item.is_empty())
                    .find(|item| IpCidr::parse(item).is_none());
                match bad {
                    Some(item) => fail(format!("IP networks; `{item}` is not one")),
                    None => Ok(()),
                }
            }
        }
    }
}

/// Settings that look as if they turned the login on. Only an option of the
/// server does that.
pub(crate) const WITHOUT_EFFECT: [&str; 2] = ["auth.enabled", "auth.require_auth"];

/// Whether `value` of the setting `key` asks for a login.
pub(crate) fn asks_for_login(key: &str, value: &str) -> bool {
    WITHOUT_EFFECT
        .iter()
        .any(|setting| setting.eq_ignore_ascii_case(key))
        && !["", "false", "off", "no", "0", "null"]
            .iter()
            .any(|off| off.eq_ignore_ascii_case(value.trim()))
}

/// Validate a `red.config` write. `Ok(())` for keys that are neither
/// login-protection settings nor one of [`WITHOUT_EFFECT`].
pub fn validate(key: &str, value: &Value) -> Result<(), String> {
    if value_text(value).is_some_and(|text| asks_for_login(key, &text)) {
        return Err(format!(
            "`{key}` can't require a login; start the server with `--require-auth` (with a vault: `--vault --require-auth`)"
        ));
    }
    let Some(setting) = setting(key) else {
        return Ok(());
    };
    match value_text(value) {
        Some(text) => setting.check(&text),
        None => Err(format!(
            "invalid value for `{key}`: expected a number, a string or a boolean"
        )),
    }
}

/// One setting's effective value and where it came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Effective {
    pub key: &'static str,
    pub value: String,
    pub source: SettingSource,
}

/// The configuration every component runs with, plus the per-setting view.
#[derive(Debug, Clone)]
pub struct Resolved {
    pub limiter: LoginRateLimitConfig,
    pub guard: LoginGuardConfig,
    pub session_ttl_secs: u64,
    pub effective: Vec<Effective>,
}

/// Combine the environment, `red.config` and the defaults. A value that
/// fails validation is skipped: an invalid environment variable logs an
/// error and locks the key at its default (the operator meant to pin it, so
/// `red.config` must not take over), and a `red.config` value written
/// before a bound existed falls back to the default with a warning.
pub fn resolve(
    env: impl Fn(&str) -> Option<String>,
    config: impl Fn(&str) -> Option<Value>,
    default_session_ttl_secs: u64,
) -> Resolved {
    let mut chosen: Vec<(&'static str, String)> = Vec::with_capacity(SETTINGS.len());
    let mut effective = Vec::with_capacity(SETTINGS.len());
    for setting in SETTINGS {
        let raw_env = env(setting.env).map(|text| text.trim().to_string());
        let env_invalid = raw_env
            .as_deref()
            .is_some_and(|text| setting.check(text).is_err());
        if let (true, Some(text)) = (env_invalid, raw_env.as_deref()) {
            let error = setting.check(text).unwrap_err();
            tracing::error!(
                target: "reddb::security",
                key = setting.key,
                env = setting.env,
                %error,
                "invalid login protection environment variable: the key stays locked at its default"
            );
        }
        let from_env = raw_env.filter(|_| !env_invalid);
        let from_config = || {
            config(setting.key)
                .and_then(|value| value_text(&value))
                .filter(|text| valid_or_warn(setting, text, "red.config"))
        };
        let (value, source) = match from_env {
            Some(text) => (text, SettingSource::Env),
            None if env_invalid => {
                let default = if setting.key == SESSION_TTL_KEY {
                    default_session_ttl_secs.to_string()
                } else {
                    setting.default.to_string()
                };
                effective.push(Effective {
                    key: setting.key,
                    value: default,
                    source: SettingSource::EnvInvalid,
                });
                continue;
            }
            None => match from_config() {
                Some(text) => (text, SettingSource::Config),
                None => {
                    let default = if setting.key == SESSION_TTL_KEY {
                        default_session_ttl_secs.to_string()
                    } else {
                        setting.default.to_string()
                    };
                    effective.push(Effective {
                        key: setting.key,
                        value: default,
                        source: SettingSource::Default,
                    });
                    continue;
                }
            },
        };
        chosen.push((setting.env, value.clone()));
        effective.push(Effective {
            key: setting.key,
            value,
            source,
        });
    }
    let lookup = |name: &str| {
        chosen
            .iter()
            .find(|(env, _)| *env == name)
            .map(|(_, value)| value.clone())
    };
    let session_ttl_secs = lookup(ENV_SESSION_TTL_SECS)
        .and_then(|text| text.parse::<u64>().ok())
        .unwrap_or(default_session_ttl_secs);
    Resolved {
        limiter: LoginRateLimitConfig::from_lookup(lookup),
        guard: LoginGuardConfig::from_lookup(lookup),
        session_ttl_secs,
        effective,
    }
}

fn valid_or_warn(setting: &Setting, text: &str, origin: &str) -> bool {
    match setting.check(text) {
        Ok(()) => true,
        Err(error) => {
            tracing::warn!(
                target: "reddb::security",
                key = setting.key,
                origin,
                %error,
                "ignoring invalid login protection setting"
            );
            false
        }
    }
}

/// Resolve from the process environment alone (no `red.config` yet).
pub fn resolve_from_env(default_session_ttl_secs: u64) -> Resolved {
    resolve(
        |name| std::env::var(name).ok(),
        |_| None,
        default_session_ttl_secs,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::time::Duration;

    fn resolve_with(env: &[(&str, &str)], config: &[(&str, Value)]) -> Resolved {
        let env: HashMap<String, String> = env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let config: HashMap<String, Value> = config
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        resolve(
            |name| env.get(name).cloned(),
            |key| config.get(key).cloned(),
            3600,
        )
    }

    fn source(resolved: &Resolved, key: &str) -> (String, SettingSource) {
        let effective = resolved
            .effective
            .iter()
            .find(|e| e.key == key)
            .expect("setting listed");
        (effective.value.clone(), effective.source)
    }

    #[test]
    fn a_setting_cannot_ask_for_a_login() {
        for key in ["auth.enabled", "auth.require_auth", "AUTH.Require_Auth"] {
            for value in [
                Value::Boolean(true),
                Value::Integer(1),
                Value::text("true"),
                Value::text("on"),
                Value::text("ture"),
            ] {
                let error = validate(key, &value).expect_err(key);
                assert!(error.contains("--require-auth"), "{error}");
            }
            for value in [
                Value::Boolean(false),
                Value::Integer(0),
                Value::text(" Off "),
                Value::Null,
            ] {
                assert_eq!(validate(key, &value), Ok(()), "{key} {value:?}");
            }
        }
        assert_eq!(validate("auth.other", &Value::Boolean(true)), Ok(()));
    }

    #[test]
    fn defaults_match_the_built_in_configuration() {
        let resolved = resolve_with(&[], &[]);
        assert_eq!(resolved.limiter, LoginRateLimitConfig::default());
        assert_eq!(resolved.guard, LoginGuardConfig::default());
        assert_eq!(resolved.session_ttl_secs, 3600);
        assert_eq!(resolved.effective.len(), SETTINGS.len());
        assert!(resolved
            .effective
            .iter()
            .all(|e| e.source == SettingSource::Default));
        // Every non-empty displayed default passes its own validation.
        for setting in SETTINGS.iter().filter(|s| !s.default.is_empty()) {
            setting.check(setting.default).expect(setting.key);
        }
    }

    #[test]
    fn environment_wins_over_config_which_wins_over_default() {
        let resolved = resolve_with(
            &[(r::ENV_PRINCIPAL_BURST, "3")],
            &[
                ("auth.login.principal.burst", Value::Integer(50)),
                ("auth.login.ban.max_retry", Value::Integer(7)),
                ("auth.login.ban.source", Value::Boolean(true)),
                (SESSION_TTL_KEY, Value::Integer(120)),
            ],
        );
        assert_eq!(resolved.limiter.principal.burst, 3);
        assert_eq!(
            source(&resolved, "auth.login.principal.burst"),
            ("3".to_string(), SettingSource::Env)
        );
        assert_eq!(resolved.guard.source.max_retry, 7);
        assert!(resolved.guard.source.enabled);
        assert_eq!(
            source(&resolved, "auth.login.ban.max_retry"),
            ("7".to_string(), SettingSource::Config)
        );
        assert_eq!(resolved.session_ttl_secs, 120);
        assert_eq!(
            source(&resolved, "auth.login.ban.find_time_secs"),
            ("600".to_string(), SettingSource::Default)
        );
    }

    #[test]
    fn the_environment_locks_a_key_against_config_writes() {
        // A platform enforces bans; a database admin tries to turn them off.
        let resolved = resolve_with(
            &[(g::ENV_SOURCE_BAN, "on"), (g::ENV_SOURCE_MAX_RETRY, "5")],
            &[
                ("auth.login.ban.source", Value::text("off")),
                ("auth.login.ban.max_retry", Value::Integer(1000)),
            ],
        );
        assert!(resolved.guard.source.is_enabled());
        assert_eq!(resolved.guard.source.max_retry, 5);
    }

    #[test]
    fn an_invalid_env_value_keeps_the_key_locked_and_is_reported() {
        let resolved = resolve_with(
            &[(r::ENV_PRINCIPAL_BURST, "lots")],
            &[
                ("auth.login.principal.burst", Value::Integer(4)),
                ("auth.login.ban.max_retry", Value::Integer(-1)),
            ],
        );
        // The operator meant to pin the key: red.config must not take over.
        assert_eq!(
            resolved.limiter.principal.burst,
            r::DEFAULT_PRINCIPAL_BURST,
            "bad env -> locked at the default, not the config value"
        );
        assert_eq!(
            source(&resolved, "auth.login.principal.burst"),
            ("10".to_string(), SettingSource::EnvInvalid)
        );
        assert_eq!(
            resolved.guard.source.max_retry,
            g::DEFAULT_SOURCE_MAX_RETRY,
            "bad config -> default"
        );
    }

    #[test]
    fn validation_enforces_kinds_and_bounds() {
        let ok = |key: &str, value: Value| validate(key, &value).expect(key);
        let bad = |key: &str, value: Value| {
            let error = validate(key, &value).expect_err(key);
            assert!(
                error
                    .to_ascii_lowercase()
                    .contains(&key.to_ascii_lowercase()),
                "{error}"
            );
        };
        ok("auth.login.principal.burst", Value::Integer(0));
        bad("auth.login.principal.burst", Value::Integer(-1));
        bad("auth.login.principal.burst", Value::text("ten"));
        ok("auth.login.principal.refill_per_sec", Value::Float(0.5));
        bad(
            "auth.login.principal.refill_per_sec",
            Value::Float(f64::NAN),
        );
        bad("auth.login.ban.max_retry", Value::Integer(1_001));
        ok(
            "auth.login.ban.ban_time_secs",
            Value::Integer(MAX_DURATION_SECS as i64),
        );
        bad(
            "auth.login.ban.ban_time_secs",
            Value::Integer(MAX_DURATION_SECS as i64 + 1),
        );
        bad("auth.login.ban.factor", Value::Integer(0));
        ok("auth.login.ban.source", Value::Boolean(true));
        bad("auth.login.ban.source", Value::text("maybe"));
        ok("auth.login.account_delay.mode", Value::text("auto"));
        bad("auth.login.account_delay.mode", Value::text("sometimes"));
        ok(
            "auth.login.ban.ignore_cidrs",
            Value::text("10.0.0.0/8, ::1/128"),
        );
        bad(
            "auth.login.ban.ignore_cidrs",
            Value::text("10.0.0.0/8, nope"),
        );
        ok(SESSION_TTL_KEY, Value::Integer(60));
        bad(SESSION_TTL_KEY, Value::Integer(59));
        bad(SESSION_TTL_KEY, Value::Integer(30 * 24 * 3600 + 1));
        bad("auth.login.max_keys", Value::Integer(0));
        bad("auth.login.principal.burst", Value::Null);
        // Key case does not dodge the bounds.
        bad("AUTH.LOGIN.PRINCIPAL.BURST", Value::text("x"));
        // Keys outside the catalog are not ours to judge.
        ok("durability.mode", Value::text("anything"));
    }

    #[test]
    fn subtree_writes_are_recognised() {
        assert!(touches_settings("auth.login.ban.max_retry"));
        assert!(touches_settings("auth.login"));
        assert!(touches_settings("auth"));
        assert!(touches_settings(""));
        assert!(touches_settings(SESSION_TTL_KEY));
        assert!(!touches_settings("auth.login.ban.max"));
        assert!(!touches_settings("durability"));
    }

    #[test]
    fn config_values_reach_every_component() {
        let resolved = resolve_with(
            &[],
            &[
                ("auth.login.scram.burst", Value::Integer(7)),
                ("auth.login.account_delay.mode", Value::text("on")),
                ("auth.login.account_delay.max_ms", Value::Integer(5_000)),
                (
                    "auth.login.ban.recidive.ban_time_secs",
                    Value::Integer(3600),
                ),
                ("auth.login.ban.ignore_cidrs", Value::text("10.0.0.0/8")),
            ],
        );
        assert_eq!(resolved.limiter.scram.burst, 7);
        assert_eq!(resolved.guard.account.delay_mode, g::AccountDelayMode::On);
        assert_eq!(resolved.guard.account.max_delay, Duration::from_secs(5));
        assert_eq!(
            resolved.guard.source.recidive_ban_time,
            Some(Duration::from_secs(3600))
        );
        assert_eq!(resolved.guard.source.ignore.len(), 1);
    }
}
