use std::collections::HashMap;

/// Value type for flag schema
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueType {
    Bool,
    String,
    Integer,
    Float,
    Count, // -vvv => 3
}

/// Parsed flag value
#[derive(Debug, Clone, PartialEq)]
pub enum FlagValue {
    Bool(bool),
    Str(String),
    Int(i64),
    Float(f64),
    Count(u32),
}

impl FlagValue {
    pub fn as_str_value(&self) -> String {
        match self {
            Self::Bool(b) => b.to_string(),
            Self::Str(s) => s.clone(),
            Self::Int(n) => n.to_string(),
            Self::Float(f) => f.to_string(),
            Self::Count(n) => n.to_string(),
        }
    }

    pub fn is_truthy(&self) -> bool {
        match self {
            Self::Bool(b) => *b,
            Self::Str(s) => !s.is_empty(),
            Self::Int(n) => *n != 0,
            Self::Float(f) => *f != 0.0,
            Self::Count(n) => *n > 0,
        }
    }
}

impl std::fmt::Display for FlagValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str_value())
    }
}

/// Schema for a single flag/option
#[derive(Debug, Clone)]
pub struct FlagSchema {
    pub long: String,
    pub short: Option<char>,
    pub description: String,
    pub value_type: ValueType,
    pub expects_value: bool,
    pub default: Option<String>,
    pub choices: Option<Vec<String>>,
    pub required: bool,
    pub hidden: bool,
}

impl FlagSchema {
    pub fn new(long: &str) -> Self {
        Self {
            long: long.to_string(),
            short: None,
            description: String::new(),
            value_type: ValueType::String,
            expects_value: true,
            default: None,
            choices: None,
            required: false,
            hidden: false,
        }
    }

    pub fn boolean(long: &str) -> Self {
        Self {
            value_type: ValueType::Bool,
            expects_value: false,
            ..Self::new(long)
        }
    }

    pub fn with_short(mut self, short: char) -> Self {
        self.short = Some(short);
        self
    }

    pub fn with_description(mut self, desc: &str) -> Self {
        self.description = desc.to_string();
        self
    }

    pub fn with_default(mut self, default: &str) -> Self {
        self.default = Some(default.to_string());
        self
    }

    pub fn with_choices(mut self, choices: &[&str]) -> Self {
        self.choices = Some(choices.iter().map(|s| (*s).to_string()).collect());
        self
    }

    pub fn required(mut self) -> Self {
        self.required = true;
        self
    }

    pub fn hidden(mut self) -> Self {
        self.hidden = true;
        self
    }
}

/// Resolved command path
#[derive(Debug, Clone, Default)]
pub struct CommandPath {
    pub domain: String,
    pub resource: Option<String>,
    pub verb: Option<String>,
}

impl CommandPath {
    pub fn is_complete(&self) -> bool {
        self.resource.is_some() && self.verb.is_some()
    }

    pub fn canonical(&self) -> String {
        let mut parts = vec![self.domain.as_str()];
        if let Some(r) = self.resource.as_deref() {
            parts.push(r);
        }
        if let Some(v) = self.verb.as_deref() {
            parts.push(v);
        }
        parts.join("/")
    }
}

/// Result of parsing a complete command line
#[derive(Debug, Clone, Default)]
pub struct ParsedCommand {
    pub path: CommandPath,
    pub target: Option<String>,
    pub positional_args: Vec<String>,
    pub flags: HashMap<String, FlagValue>,
    pub raw: Vec<String>,
}

impl ParsedCommand {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_flag(&self, name: &str) -> Option<&str> {
        match self.flags.get(name)? {
            FlagValue::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn has_flag(&self, name: &str) -> bool {
        self.flags.get(name).is_some_and(FlagValue::is_truthy)
    }
}

/// Global flags that apply to all RedDB commands
pub fn global_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::boolean("json")
            .with_short('j')
            .with_description("Force JSON output"),
        FlagSchema::boolean("help")
            .with_short('h')
            .with_description("Show help"),
        FlagSchema::boolean("version").with_description("Show version"),
        FlagSchema::new("output")
            .with_short('o')
            .with_description("Output format")
            .with_choices(&["text", "json", "yaml"]),
        FlagSchema::boolean("no-color").with_description("Disable colors"),
        FlagSchema::boolean("verbose")
            .with_short('v')
            .with_description("Verbose output"),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flag_schema_and_global_flags() {
        let flag = FlagSchema::new("output")
            .with_short('o')
            .with_description("Output format")
            .with_default("text")
            .with_choices(&["text", "json"])
            .required();
        assert_eq!(flag.long, "output");
        assert_eq!(flag.short, Some('o'));
        assert_eq!(flag.description, "Output format");
        assert_eq!(flag.default.as_deref(), Some("text"));
        assert_eq!(flag.choices, Some(vec!["text".into(), "json".into()]));
        assert!(flag.required && flag.expects_value && flag.value_type == ValueType::String);

        let bool_flag = FlagSchema::boolean("verbose").hidden();
        assert!(bool_flag.value_type == ValueType::Bool && !bool_flag.expects_value && bool_flag.hidden);

        let globals = global_flags();
        assert!(globals.len() >= 6);
        let names: Vec<&str> = globals.iter().map(|f| f.long.as_str()).collect();
        for expected in ["json", "help", "version", "output", "no-color", "verbose"] {
            assert!(names.contains(&expected), "missing global flag {expected}");
        }
        let output = globals.iter().find(|f| f.long == "output").expect("output");
        assert!(output.expects_value && output.choices.is_some());
        let help = globals.iter().find(|f| f.long == "help").expect("help");
        assert_eq!(help.short, Some('h'));
        assert!(!help.expects_value);
    }

    #[test]
    fn flag_value_conversions_and_truthiness() {
        for (val, expected_str, truthy) in [
            (FlagValue::Bool(true), "true", true),
            (FlagValue::Bool(false), "false", false),
            (FlagValue::Str("hello".into()), "hello", true),
            (FlagValue::Str(String::new()), "", false),
            (FlagValue::Int(42), "42", true),
            (FlagValue::Int(0), "0", false),
            (FlagValue::Float(2.5), "2.5", true),
            (FlagValue::Float(0.0), "0", false),
            (FlagValue::Count(3), "3", true),
            (FlagValue::Count(0), "0", false),
        ] {
            assert_eq!(val.as_str_value(), expected_str);
            assert_eq!(val.is_truthy(), truthy);
        }
    }

    #[test]
    fn command_path_and_parsed_command_helpers() {
        for (domain, resource, verb, canonical, complete) in [
            ("server", Some("grpc"), Some("start"), "server/grpc/start", true),
            ("query", Some("sql"), None, "query/sql", false),
            ("health", None, None, "health", false),
        ] {
            let path = CommandPath {
                domain: domain.into(),
                resource: resource.map(str::to_string),
                verb: verb.map(str::to_string),
            };
            assert_eq!(path.canonical(), canonical);
            assert_eq!(path.is_complete(), complete);
        }

        let mut cmd = ParsedCommand::new();
        cmd.flags.insert("output".into(), FlagValue::Str("json".into()));
        cmd.flags.insert("verbose".into(), FlagValue::Bool(true));
        cmd.flags.insert("quiet".into(), FlagValue::Bool(false));
        cmd.flags.insert("count".into(), FlagValue::Count(3));
        assert_eq!(cmd.get_flag("output"), Some("json"));
        assert_eq!(cmd.get_flag("verbose"), None);
        assert_eq!(cmd.get_flag("missing"), None);
        assert!(cmd.has_flag("verbose") && cmd.has_flag("count"));
        assert!(!cmd.has_flag("quiet") && !cmd.has_flag("missing"));
    }
}
