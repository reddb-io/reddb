/// RedDB CLI argument parser.
///
/// Schema-driven CLI with tokenizer, router, help generation, and shell
/// completion. Self-contained -- no external dependencies on config or
/// storage layers.
pub mod bootstrap;
pub mod bootstrap_manifest;
pub mod commands;
pub mod complete;
pub mod error;
pub mod help;
pub mod rest;
pub mod router;
pub mod schema;
pub mod token;
pub mod types;

use std::collections::HashMap;

/// Output format for CLI results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputFormat {
    /// Human-readable colorized output (default)
    #[default]
    Human,
    /// JSON output for automation/scripting
    Json,
    /// YAML output for configuration
    Yaml,
}

impl OutputFormat {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "human" | "h" | "text" => Some(Self::Human),
            "json" | "j" => Some(Self::Json),
            "yaml" | "yml" | "y" => Some(Self::Yaml),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Human => "human",
            Self::Json => "json",
            Self::Yaml => "yaml",
        }
    }
}

/// CLI execution context after parsing.
#[derive(Debug, Clone, Default)]
pub struct CliContext {
    pub raw: Vec<String>,
    pub domain: Option<String>,
    pub resource: Option<String>,
    pub verb: Option<String>,
    pub target: Option<String>,
    pub args: Vec<String>,
    pub flags: HashMap<String, String>,
}

impl CliContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_flag(&self, key: &str) -> Option<String> {
        self.flags.get(key).cloned()
    }

    pub fn has_flag(&self, key: &str) -> bool {
        self.flags.contains_key(key)
    }

    pub fn get_flag_or(&self, key: &str, default: &str) -> String {
        self.get_flag(key).unwrap_or_else(|| default.to_string())
    }

    pub fn domain_only(&self) -> Option<&str> {
        self.domain.as_deref()
    }

    pub fn wants_json(&self) -> bool {
        self.has_flag("json") || self.has_flag("j")
    }

    pub fn wants_machine_output(&self) -> bool {
        self.get_output_format() != OutputFormat::Human
    }

    pub fn get_output_format(&self) -> OutputFormat {
        if self.wants_json() {
            return OutputFormat::Json;
        }
        ["output", "o", "format"]
            .into_iter()
            .find_map(|k| self.get_flag(k))
            .and_then(|s| OutputFormat::from_str(&s))
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx_with_flags(pairs: &[(&str, &str)]) -> CliContext {
        let mut ctx = CliContext::new();
        for (k, v) in pairs {
            ctx.flags.insert((*k).into(), (*v).into());
        }
        ctx
    }

    #[test]
    fn cli_context_defaults_and_accessors() {
        let def = CliContext::default();
        assert!(def.raw.is_empty() && def.args.is_empty() && def.flags.is_empty());
        assert!(
            def.domain.is_none()
                && def.resource.is_none()
                && def.verb.is_none()
                && def.target.is_none()
        );

        let new_ctx = CliContext::new();
        assert!(new_ctx.raw.is_empty() && new_ctx.domain_only().is_none());
        let dbg = format!("{new_ctx:?}");
        assert!(dbg.contains("CliContext") && dbg.contains("raw") && dbg.contains("domain"));

        let ctx = ctx_with_flags(&[("path", "/data"), ("bind", "0.0.0.0:6380")]);
        assert_eq!(ctx.get_flag("path").as_deref(), Some("/data"));
        assert_eq!(ctx.get_flag("bind").as_deref(), Some("0.0.0.0:6380"));
        assert_eq!(ctx.get_flag("nonexistent"), None);
        assert_eq!(ctx.get_flag_or("path", "/default"), "/data");
        assert_eq!(ctx.get_flag_or("missing", "0.0.0.0:6380"), "0.0.0.0:6380");

        let flags_ctx = ctx_with_flags(&[("verbose", "true"), ("quiet", "")]);
        assert!(
            flags_ctx.has_flag("verbose")
                && flags_ctx.has_flag("quiet")
                && !flags_ctx.has_flag("nonexistent")
        );
    }

    #[test]
    fn cli_context_full_command_args_and_clone() {
        let mut ctx = ctx_with_flags(&[("path", "/data"), ("bind", "0.0.0.0:6380")]);
        ctx.raw = ["server", "--path", "/data", "--bind", "0.0.0.0:6380"]
            .map(str::to_string)
            .to_vec();
        ctx.domain = Some("server".into());
        ctx.args = ["arg1", "arg2", "arg3"].map(str::to_string).to_vec();

        assert_eq!(ctx.domain_only(), Some("server"));
        assert_eq!(ctx.get_flag("path").as_deref(), Some("/data"));
        assert_eq!(ctx.get_flag_or("bind", "localhost:6380"), "0.0.0.0:6380");
        assert!(ctx.has_flag("path") && !ctx.has_flag("verbose"));
        assert_eq!(ctx.args, ["arg1", "arg2", "arg3"]);

        let cloned = ctx.clone();
        assert_eq!(cloned.domain, ctx.domain);
        assert_eq!(cloned.get_flag("bind"), ctx.get_flag("bind"));
    }

    #[test]
    fn output_format_resolution_and_conversions() {
        assert_eq!(
            CliContext::new().get_output_format(),
            OutputFormat::default()
        );

        for (flags, expected, machine) in [
            (&[("output", "json")][..], OutputFormat::Json, true),
            (&[("o", "json")][..], OutputFormat::Json, true),
            (&[("format", "json")][..], OutputFormat::Json, true),
            (&[("json", "true")][..], OutputFormat::Json, true),
            (&[("j", "true")][..], OutputFormat::Json, true),
            (&[("output", "yaml")][..], OutputFormat::Yaml, true),
            (
                &[("output", "json"), ("o", "text"), ("format", "csv")][..],
                OutputFormat::Json,
                true,
            ),
        ] {
            let ctx = ctx_with_flags(flags);
            assert_eq!(ctx.get_output_format(), expected, "flags={flags:?}");
            assert_eq!(ctx.wants_machine_output(), machine, "flags={flags:?}");
        }
        assert!(ctx_with_flags(&[("j", "true")]).wants_json());

        for (raw, expected) in [
            ("json", Some(OutputFormat::Json)),
            ("JSON", Some(OutputFormat::Json)),
            ("yaml", Some(OutputFormat::Yaml)),
            ("yml", Some(OutputFormat::Yaml)),
            ("human", Some(OutputFormat::Human)),
            ("text", Some(OutputFormat::Human)),
            ("xml", None),
        ] {
            assert_eq!(OutputFormat::from_str(raw), expected, "raw={raw}");
        }
        assert_eq!(OutputFormat::Human.as_str(), "human");
        assert_eq!(OutputFormat::Json.as_str(), "json");
        assert_eq!(OutputFormat::Yaml.as_str(), "yaml");
    }
}
