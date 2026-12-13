/// CLI parse error with context for helpful messages.
///
/// Self-contained ANSI color constants -- no external terminal dependency.
use std::fmt::Write;

use reddb_types::encoding::json_escape;

mod ansi {
    pub const BOLD: &str = "\x1b[1m";
    pub const RESET: &str = "\x1b[0m";
    pub const CYAN: &str = "\x1b[36m";
    pub const YELLOW: &str = "\x1b[33m";
    pub const GREEN: &str = "\x1b[32m";
}

#[derive(Debug, Clone)]
pub enum ParseError {
    /// Unknown flag not in schema
    UnknownFlag {
        flag: String,
        suggestions: Vec<String>,
    },
    /// Flag expects a value but none provided
    MissingFlagValue { flag: String, expected_type: String },
    /// Flag value doesn't match expected type
    InvalidValue {
        flag: String,
        value: String,
        expected_type: String,
        reason: String,
    },
    /// Flag value not in allowed choices
    InvalidChoice {
        flag: String,
        value: String,
        allowed: Vec<String>,
    },
    /// Required flag not provided
    MissingRequired { flag: String },
    /// Unknown command (domain/resource/verb not found)
    UnknownCommand {
        tokens: Vec<String>,
        suggestions: Vec<String>,
    },
    /// Domain found but missing resource
    MissingResource {
        domain: String,
        available: Vec<String>,
    },
    /// Domain+resource found but missing verb
    MissingVerb {
        domain: String,
        resource: String,
        available: Vec<String>,
    },
    /// Help was requested (not really an error)
    HelpRequested { text: String },
    /// Version was requested (not really an error)
    VersionRequested { text: String },
    /// Generic error with message
    Other(String),
}

fn append_list(out: &mut String, heading: &str, items: &[String], prefix: &str) {
    if items.is_empty() {
        return;
    }
    let _ = writeln!(out, "\n  {}{heading}{}", ansi::YELLOW, ansi::RESET);
    for item in items {
        let _ = writeln!(out, "    {}{prefix}{item}{}", ansi::GREEN, ansi::RESET);
    }
}

fn json_str_array(items: &[String]) -> String {
    items
        .iter()
        .map(|s| format!("\"{}\"", json_escape(s)))
        .collect::<Vec<_>>()
        .join(",")
}

impl ParseError {
    /// Format as human-readable error message with colors
    pub fn format_human(&self) -> String {
        let (b, r, c, y) = (ansi::BOLD, ansi::RESET, ansi::CYAN, ansi::YELLOW);
        match self {
            Self::UnknownFlag { flag, suggestions } => {
                let mut out = format!("{b}error:{r} unknown flag '{c}{flag}{r}'\n");
                append_list(&mut out, "Did you mean:", suggestions, "");
                out
            }
            Self::MissingFlagValue { flag, expected_type } => {
                format!("{b}error:{r} flag '{c}{flag}{r}' requires a value of type {y}{expected_type}{r}\n")
            }
            Self::InvalidValue { flag, value, expected_type, reason } => format!(
                "{b}error:{r} invalid value '{c}{value}{r}' for {c}{flag}{r}\n\n  Expected {y}{expected_type}{r}: {reason}\n"
            ),
            Self::InvalidChoice { flag, value, allowed } => format!(
                "{b}error:{r} invalid value '{c}{value}{r}' for {c}{flag}{r}\n\n  {y}Allowed values:{r} {}\n",
                allowed.join(", ")
            ),
            Self::MissingRequired { flag } => {
                format!("{b}error:{r} missing required flag '{c}{flag}{r}'\n")
            }
            Self::UnknownCommand { tokens, suggestions } => {
                let mut out = format!("{b}error:{r} unknown command '{c}{}{r}'\n", tokens.join(" "));
                append_list(&mut out, "Did you mean:", suggestions, "red ");
                out
            }
            Self::MissingResource { domain, available } => {
                let mut out = format!("{b}error:{r} missing resource for '{c}{domain}{r}'\n");
                append_list(&mut out, "Available resources:", available, "");
                out
            }
            Self::MissingVerb { domain, resource, available } => {
                let mut out = format!("{b}error:{r} missing verb for '{c}{domain} {resource}{r}'\n");
                append_list(&mut out, "Available verbs:", available, "");
                out
            }
            Self::HelpRequested { text } | Self::VersionRequested { text } => text.clone(),
            Self::Other(msg) => format!("{b}error:{r} {msg}\n"),
        }
    }

    /// Format as JSON error object
    pub fn format_json(&self) -> String {
        match self {
            Self::UnknownFlag { flag, suggestions } => format!(
                "{{\"error\":\"unknown_flag\",\"flag\":\"{}\",\"suggestions\":[{}]}}",
                json_escape(flag),
                json_str_array(suggestions),
            ),
            Self::MissingFlagValue { flag, expected_type } => format!(
                "{{\"error\":\"missing_flag_value\",\"flag\":\"{}\",\"expected_type\":\"{}\"}}",
                json_escape(flag),
                json_escape(expected_type),
            ),
            Self::InvalidValue { flag, value, expected_type, reason } => format!(
                "{{\"error\":\"invalid_value\",\"flag\":\"{}\",\"value\":\"{}\",\"expected_type\":\"{}\",\"reason\":\"{}\"}}",
                json_escape(flag),
                json_escape(value),
                json_escape(expected_type),
                json_escape(reason),
            ),
            Self::InvalidChoice { flag, value, allowed } => format!(
                "{{\"error\":\"invalid_choice\",\"flag\":\"{}\",\"value\":\"{}\",\"allowed\":[{}]}}",
                json_escape(flag),
                json_escape(value),
                json_str_array(allowed),
            ),
            Self::MissingRequired { flag } => {
                format!("{{\"error\":\"missing_required\",\"flag\":\"{}\"}}", json_escape(flag))
            }
            Self::UnknownCommand { tokens, suggestions } => format!(
                "{{\"error\":\"unknown_command\",\"tokens\":[{}],\"suggestions\":[{}]}}",
                json_str_array(tokens),
                json_str_array(suggestions),
            ),
            Self::MissingResource { domain, available } => format!(
                "{{\"error\":\"missing_resource\",\"domain\":\"{}\",\"available\":[{}]}}",
                json_escape(domain),
                json_str_array(available),
            ),
            Self::MissingVerb { domain, resource, available } => format!(
                "{{\"error\":\"missing_verb\",\"domain\":\"{}\",\"resource\":\"{}\",\"available\":[{}]}}",
                json_escape(domain),
                json_escape(resource),
                json_str_array(available),
            ),
            Self::HelpRequested { text } => {
                format!("{{\"type\":\"help\",\"text\":\"{}\"}}", json_escape(text))
            }
            Self::VersionRequested { text } => {
                format!("{{\"type\":\"version\",\"text\":\"{}\"}}", json_escape(text))
            }
            Self::Other(msg) => format!("{{\"error\":\"other\",\"message\":\"{}\"}}", json_escape(msg)),
        }
    }

    /// Is this a "not really an error" variant (help/version)?
    pub fn is_info(&self) -> bool {
        matches!(
            self,
            Self::HelpRequested { .. } | Self::VersionRequested { .. }
        )
    }
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.format_human())
    }
}

impl std::error::Error for ParseError {}

/// Levenshtein distance for suggestion generation.
pub fn levenshtein(a: &str, b: &str) -> usize {
    strsim::levenshtein(a, b)
}

/// Generate suggestions for a mistyped string from candidates.
/// Returns up to `max_results` candidates sorted by ascending distance.
pub fn suggest(input: &str, candidates: &[&str], max_results: usize) -> Vec<String> {
    let threshold = 3.max(input.len() / 2);
    let mut scored: Vec<(usize, &str)> = candidates
        .iter()
        .map(|&c| (levenshtein(input, c), c))
        .filter(|(d, _)| *d <= threshold)
        .collect();
    scored.sort_by_key(|(d, _)| *d);
    scored
        .into_iter()
        .take(max_results)
        .map(|(_, c)| c.to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levenshtein_and_suggest_behavior() {
        for (a, b, dist) in [
            ("hello", "hello", 0),
            ("cat", "hat", 1),
            ("ab", "ba", 2),
            ("", "abc", 3),
            ("xyz", "", 3),
            ("", "", 0),
        ] {
            assert_eq!(levenshtein(a, b), dist, "({a:?}, {b:?})");
        }

        let candidates = &["json", "yaml", "text"];
        let results = suggest("jsno", candidates, 3);
        assert_eq!(results.first().map(String::as_str), Some("json"));
        assert!(suggest("zzzzzzzzz", candidates, 3).is_empty());
        assert!(suggest("sca", &["scan", "span", "stan", "plan", "swan"], 2).len() <= 2);
    }

    #[test]
    fn format_human_display_is_info_and_json() {
        let unknown_flag = ParseError::UnknownFlag {
            flag: "--jsno".into(),
            suggestions: vec!["--json".into()],
        };
        let human = unknown_flag.format_human();
        assert!(
            human.contains("unknown flag") && human.contains("--jsno") && human.contains("--json")
        );
        let json = unknown_flag.format_json();
        assert!(
            json.contains("\"error\":\"unknown_flag\"")
                && json.contains("\"flag\":\"--jsno\"")
                && json.contains("\"--json\"")
        );

        let unknown_cmd = ParseError::UnknownCommand {
            tokens: vec!["serv".into(), "start".into()],
            suggestions: vec!["server".into()],
        };
        let cmd_msg = unknown_cmd.format_human();
        assert!(
            cmd_msg.contains("unknown command")
                && cmd_msg.contains("serv start")
                && cmd_msg.contains("server")
        );

        let bad_choice = ParseError::InvalidChoice {
            flag: "--output".into(),
            value: "xml".into(),
            allowed: vec!["text".into(), "json".into(), "yaml".into()],
        };
        let choice_msg = bad_choice.format_human();
        for needle in ["invalid value", "xml", "--output", "text", "json", "yaml"] {
            assert!(choice_msg.contains(needle), "missing {needle}");
        }

        assert!(ParseError::HelpRequested {
            text: "usage: red ...".into()
        }
        .is_info());
        assert!(ParseError::VersionRequested {
            text: "red 0.1.0".into()
        }
        .is_info());
        assert!(!ParseError::Other("something went wrong".into()).is_info());
        assert!(!ParseError::MissingRequired {
            flag: "--target".into()
        }
        .is_info());

        let boom = ParseError::Other("boom".into());
        assert_eq!(format!("{boom}"), boom.format_human());

        let escaped = ParseError::Other("line1\nline2\t\"quoted\"".into()).format_json();
        assert!(
            escaped.contains("\\n")
                && escaped.contains("\\t")
                && escaped.contains("\\\"quoted\\\"")
        );
    }
}
