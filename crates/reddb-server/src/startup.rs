use serde::Deserialize;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StartupMode {
    #[default]
    Adaptive,
    Eager,
    Lazy,
}

impl StartupMode {
    pub(crate) fn prepare(self, needed: impl FnOnce() -> bool) -> bool {
        match self {
            Self::Eager => true,
            Self::Adaptive => needed(),
            Self::Lazy => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct StartupOverrides {
    pub graph: Option<StartupMode>,
    pub vector: Option<StartupMode>,
    pub ai: Option<StartupMode>,
    pub analytics: Option<StartupMode>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct StartupPolicy {
    pub policy: StartupMode,
    pub overrides: StartupOverrides,
}

impl StartupPolicy {
    pub fn materialized_views(self) -> StartupMode {
        self.overrides.analytics.unwrap_or(self.policy)
    }

    pub fn resolve(path: &str, selected: Option<&str>) -> Result<Self, String> {
        let mut policy = match std::fs::read_to_string(path) {
            Ok(file) => Self::from_config(&file).map_err(|e| format!("{path}: {e}"))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Self::default(),
            Err(error) => return Err(format!("read startup configuration {path}: {error}")),
        };
        if let Some(raw) = selected {
            policy.policy = match raw.trim() {
                "adaptive" => StartupMode::Adaptive,
                "eager" => StartupMode::Eager,
                "lazy" => StartupMode::Lazy,
                _ => return Err("startup policy must be adaptive, eager or lazy".into()),
            };
        }
        Ok(policy)
    }

    fn from_config(file: &str) -> Result<Self, String> {
        let Ok(mut root) = serde_json::from_str::<serde_json::Value>(file) else {
            return Ok(Self::default());
        };
        match root.get_mut("startup") {
            None => Ok(Self::default()),
            Some(startup) => serde_json::from_value(startup.take())
                .map_err(|error| format!("invalid startup configuration: {error}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_policy_precedence_and_defaults() {
        let temp = tempfile::tempdir().expect("temporary configuration directory");
        let path = temp.path().join("config.json");
        let path = path.to_str().expect("UTF-8 path");
        assert_eq!(
            StartupPolicy::resolve(path, None).expect("no file"),
            StartupPolicy::default()
        );
        std::fs::write(path, r#"{"logging":{},"startup":{"policy":"lazy","overrides":{"analytics":"eager","vector":"adaptive"}}}"#).expect("write config");
        let file = StartupPolicy::resolve(path, None).expect("parse file");
        assert_eq!(file.policy, StartupMode::Lazy);
        let selected = StartupPolicy::resolve(path, Some("adaptive")).expect("override default");
        assert_eq!(selected.policy, StartupMode::Adaptive);
        assert_eq!(selected.materialized_views(), StartupMode::Eager);
        assert_eq!(selected.overrides.vector, Some(StartupMode::Adaptive));
        assert!(StartupPolicy::resolve(path, Some("sometimes")).is_err());
    }

    #[test]
    fn startup_policy_rejects_unknown_modules_and_mistyped_values() {
        for file in [
            r#"{"startup":{"overrides":{"wal":"lazy"}}}"#,
            r#"{"startup":{"overrides":{"graph":false}}}"#,
            r#"{"startup":{"policy":"fast"}}"#,
            r#"{"startup":{"pollicy":"eager"}}"#,
        ] {
            assert!(StartupPolicy::from_config(file).is_err(), "{file}");
        }
    }
}
