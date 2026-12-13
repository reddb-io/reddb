/// Schema-driven flag parser.
///
/// Given a list of `FlagSchema` descriptors and a token stream from the
/// lexer, validates flags, coerces values to the declared types, applies
/// defaults, and collects all errors so they can be reported at once.
use std::collections::HashMap;

use super::error::{suggest, ParseError};
use super::token::Token;
use super::types::{FlagSchema, FlagValue, ValueType};

/// Result of parsing tokens against a flag schema.
pub struct SchemaResult {
    pub flags: HashMap<String, FlagValue>,
    pub positionals: Vec<String>,
    pub errors: Vec<ParseError>,
}

/// Schema-driven flag parser.
pub struct SchemaParser {
    flags: Vec<FlagSchema>,
}

impl SchemaParser {
    pub fn new(flags: Vec<FlagSchema>) -> Self {
        Self { flags }
    }

    /// Parse tokens against the schema.
    pub fn parse(&self, tokens: &[Token]) -> SchemaResult {
        let mut long_map: HashMap<&str, &FlagSchema> = HashMap::new();
        let mut short_map: HashMap<char, &FlagSchema> = HashMap::new();
        let mut flags: HashMap<String, FlagValue> = HashMap::new();

        for schema in &self.flags {
            long_map.insert(&schema.long, schema);
            if let Some(ch) = schema.short {
                short_map.insert(ch, schema);
            }
            if let Some(ref default) = schema.default {
                if let Ok(val) = coerce_value(default, schema.value_type) {
                    flags.insert(schema.long.clone(), val);
                }
            }
        }
        let all_longs: Vec<&str> = self.flags.iter().map(|f| f.long.as_str()).collect();

        let mut positionals: Vec<String> = Vec::new();
        let mut errors: Vec<ParseError> = Vec::new();
        let mut i = 0;

        while i < tokens.len() {
            match &tokens[i] {
                Token::LongFlag { name, value } => {
                    // Handle --no-<name> boolean negation ONLY when no explicit
                    // `no-<name>` flag (e.g. `--no-auth`) is declared in the schema.
                    if !long_map.contains_key(name.as_str()) {
                        if let Some(base) = name.strip_prefix("no-") {
                            if long_map
                                .get(base)
                                .is_some_and(|s| s.value_type == ValueType::Bool)
                            {
                                flags.insert(base.to_string(), FlagValue::Bool(false));
                                i += 1;
                                continue;
                            }
                        }
                    }
                    match long_map.get(name.as_str()) {
                        None => errors.push(ParseError::UnknownFlag {
                            flag: format!("--{name}"),
                            suggestions: suggest(name, &all_longs, 3)
                                .into_iter()
                                .map(|s| format!("--{s}"))
                                .collect(),
                        }),
                        Some(schema) => self.process_flag(
                            schema,
                            value,
                            tokens,
                            &mut i,
                            &mut flags,
                            &mut errors,
                        ),
                    }
                    i += 1;
                }

                Token::ShortFlag { name, value } => {
                    match short_map.get(name) {
                        None => errors.push(ParseError::UnknownFlag {
                            flag: format!("-{name}"),
                            suggestions: vec![],
                        }),
                        Some(schema) => self.process_flag(
                            schema,
                            value,
                            tokens,
                            &mut i,
                            &mut flags,
                            &mut errors,
                        ),
                    }
                    i += 1;
                }

                Token::ShortCluster(chars) => {
                    let last_idx = chars.len().saturating_sub(1);
                    for (ci, &ch) in chars.iter().enumerate() {
                        let flag_display = format!("-{ch}");
                        let Some(schema) = short_map.get(&ch) else {
                            errors.push(ParseError::UnknownFlag {
                                flag: flag_display,
                                suggestions: vec![],
                            });
                            continue;
                        };
                        if !schema.expects_value {
                            store_flag(&mut flags, schema, FlagValue::Bool(true));
                        } else if ci < last_idx {
                            errors.push(ParseError::InvalidValue {
                                flag: flag_display,
                                value: String::new(),
                                expected_type: format_type(schema.value_type),
                                reason: "flag requires a value and cannot appear in a cluster"
                                    .to_string(),
                            });
                        } else {
                            consume_positional_value(
                                schema,
                                &flag_display,
                                tokens,
                                &mut i,
                                &mut flags,
                                &mut errors,
                            );
                        }
                    }
                    i += 1;
                }

                Token::Positional(s) => {
                    positionals.push(s.clone());
                    i += 1;
                }

                Token::EndOfOptions => {
                    i += 1;
                    while i < tokens.len() {
                        positionals.push(token_as_raw_positional(&tokens[i]));
                        i += 1;
                    }
                }
            }
        }

        // Post-parse validation: required flags and allowed choices.
        for schema in &self.flags {
            let val = flags.get(&schema.long);
            if schema.required && val.is_none() {
                errors.push(ParseError::MissingRequired {
                    flag: format!("--{}", schema.long),
                });
            }
            if let (Some(choices), Some(val)) = (&schema.choices, val) {
                let s = val.as_str_value();
                if !choices.contains(&s) {
                    errors.push(ParseError::InvalidChoice {
                        flag: format!("--{}", schema.long),
                        value: s,
                        allowed: choices.clone(),
                    });
                }
            }
        }

        SchemaResult {
            flags,
            positionals,
            errors,
        }
    }

    fn process_flag(
        &self,
        schema: &FlagSchema,
        value: &Option<String>,
        tokens: &[Token],
        i: &mut usize,
        flags: &mut HashMap<String, FlagValue>,
        errors: &mut Vec<ParseError>,
    ) {
        let flag_display = match schema.short {
            Some(ch) if schema.long.is_empty() => format!("-{ch}"),
            _ => format!("--{}", schema.long),
        };
        if schema.expects_value {
            match value {
                Some(raw) => coerce_and_store(schema, &flag_display, raw, flags, errors),
                None => consume_positional_value(schema, &flag_display, tokens, i, flags, errors),
            }
        } else if let Some(inline_value) = value {
            errors.push(ParseError::InvalidValue {
                flag: flag_display,
                value: inline_value.clone(),
                expected_type: "bool".to_string(),
                reason: "boolean flags do not accept a value".to_string(),
            });
        } else {
            store_flag(flags, schema, FlagValue::Bool(true));
        }
    }
}

fn coerce_and_store(
    schema: &FlagSchema,
    flag_display: &str,
    raw: &str,
    flags: &mut HashMap<String, FlagValue>,
    errors: &mut Vec<ParseError>,
) {
    match coerce_value(raw, schema.value_type) {
        Ok(fv) => store_flag(flags, schema, fv),
        Err(reason) => errors.push(ParseError::InvalidValue {
            flag: flag_display.to_string(),
            value: raw.to_string(),
            expected_type: format_type(schema.value_type),
            reason,
        }),
    }
}

fn consume_positional_value(
    schema: &FlagSchema,
    flag_display: &str,
    tokens: &[Token],
    i: &mut usize,
    flags: &mut HashMap<String, FlagValue>,
    errors: &mut Vec<ParseError>,
) {
    if let Some(Token::Positional(val)) = tokens.get(*i + 1) {
        coerce_and_store(schema, flag_display, val, flags, errors);
        *i += 1;
    } else {
        errors.push(ParseError::MissingFlagValue {
            flag: flag_display.to_string(),
            expected_type: format_type(schema.value_type),
        });
    }
}

fn token_as_raw_positional(token: &Token) -> String {
    match token {
        Token::Positional(s) => s.clone(),
        Token::LongFlag { name, value } => match value {
            Some(v) => format!("--{name}={v}"),
            None => format!("--{name}"),
        },
        Token::ShortFlag { name, value } => match value {
            Some(v) => format!("-{name}={v}"),
            None => format!("-{name}"),
        },
        Token::ShortCluster(chars) => format!("-{}", chars.iter().collect::<String>()),
        Token::EndOfOptions => "--".to_string(),
    }
}

fn store_flag(flags: &mut HashMap<String, FlagValue>, schema: &FlagSchema, value: FlagValue) {
    if schema.value_type == ValueType::Count {
        let current = match flags.get(&schema.long) {
            Some(FlagValue::Count(n)) => *n,
            _ => 0,
        };
        flags.insert(schema.long.clone(), FlagValue::Count(current + 1));
    } else {
        flags.insert(schema.long.clone(), value);
    }
}

fn coerce_value(raw: &str, value_type: ValueType) -> Result<FlagValue, String> {
    match value_type {
        ValueType::String => Ok(FlagValue::Str(raw.to_string())),
        ValueType::Bool => match raw.to_lowercase().as_str() {
            "true" | "yes" | "1" | "on" => Ok(FlagValue::Bool(true)),
            "false" | "no" | "0" | "off" => Ok(FlagValue::Bool(false)),
            _ => Err(format!("expected boolean, got '{raw}'")),
        },
        ValueType::Integer => raw
            .parse::<i64>()
            .map(FlagValue::Int)
            .map_err(|_| format!("expected integer, got '{raw}'")),
        ValueType::Float => raw
            .parse::<f64>()
            .map(FlagValue::Float)
            .map_err(|_| format!("expected number, got '{raw}'")),
        ValueType::Count => Ok(FlagValue::Count(1)),
    }
}

fn format_type(vt: ValueType) -> String {
    match vt {
        ValueType::String => "string",
        ValueType::Bool => "bool",
        ValueType::Integer => "integer",
        ValueType::Float => "float",
        ValueType::Count => "count",
    }
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::token::tokenize;

    fn parse(schemas: Vec<FlagSchema>, argv: &[&str]) -> SchemaResult {
        let raw: Vec<String> = argv.iter().map(|a| (*a).to_string()).collect();
        SchemaParser::new(schemas).parse(&tokenize(&raw))
    }

    #[test]
    fn parse_valid_flags_clusters_negation_defaults_and_positionals() {
        let r = parse(
            vec![FlagSchema::boolean("verbose").with_short('v')],
            &["--verbose"],
        );
        assert!(r.errors.is_empty() && r.flags.get("verbose") == Some(&FlagValue::Bool(true)));

        let r = parse(
            vec![FlagSchema::boolean("verbose").with_short('v')],
            &["-v"],
        );
        assert!(r.errors.is_empty() && r.flags.get("verbose") == Some(&FlagValue::Bool(true)));

        let r = parse(
            vec![FlagSchema::boolean("verbose").with_short('v')],
            &["--no-verbose"],
        );
        assert!(r.errors.is_empty() && r.flags.get("verbose") == Some(&FlagValue::Bool(false)));

        for argv in [&["--output", "json"][..], &["--output=json"][..]] {
            let r = parse(vec![FlagSchema::new("output").with_short('o')], argv);
            assert!(r.errors.is_empty() && r.positionals.is_empty());
            assert_eq!(r.flags.get("output"), Some(&FlagValue::Str("json".into())));
        }

        let r = parse(
            vec![
                FlagSchema::boolean("verbose").with_short('v'),
                FlagSchema::boolean("all").with_short('a'),
                FlagSchema::boolean("force").with_short('f'),
            ],
            &["-vaf"],
        );
        assert!(r.errors.is_empty());
        for k in ["verbose", "all", "force"] {
            assert_eq!(r.flags.get(k), Some(&FlagValue::Bool(true)));
        }

        let r = parse(
            vec![
                FlagSchema::boolean("verbose").with_short('v'),
                FlagSchema::new("output").with_short('o'),
            ],
            &["-vo", "json"],
        );
        assert!(r.errors.is_empty() && r.positionals.is_empty());
        assert_eq!(r.flags.get("verbose"), Some(&FlagValue::Bool(true)));
        assert_eq!(r.flags.get("output"), Some(&FlagValue::Str("json".into())));

        let r = parse(
            vec![
                FlagSchema::new("output").with_default("text"),
                FlagSchema::boolean("verbose"),
            ],
            &[],
        );
        assert!(r.errors.is_empty() && !r.flags.contains_key("verbose"));
        assert_eq!(r.flags.get("output"), Some(&FlagValue::Str("text".into())));

        let r = parse(
            vec![FlagSchema::boolean("verbose").with_short('v')],
            &["-v", "--", "--not-a-flag", "target"],
        );
        assert!(r.errors.is_empty() && r.flags.get("verbose") == Some(&FlagValue::Bool(true)));
        assert_eq!(r.positionals, vec!["--not-a-flag", "target"]);

        let r = parse(
            vec![FlagSchema::boolean("verbose").with_short('v')],
            &["server", "192.168.1.1", "-v", "extra"],
        );
        assert!(r.errors.is_empty() && r.flags.get("verbose") == Some(&FlagValue::Bool(true)));
        assert_eq!(r.positionals, vec!["server", "192.168.1.1", "extra"]);
    }

    #[test]
    fn parse_errors_and_explicit_no_prefix_precedence() {
        let r = parse(
            vec![FlagSchema::boolean("verbose"), FlagSchema::new("output")],
            &["--verbos"],
        );
        assert_eq!(r.errors.len(), 1);
        match &r.errors[0] {
            ParseError::UnknownFlag { flag, suggestions } => {
                assert_eq!(flag, "--verbos");
                assert!(suggestions.contains(&"--verbose".to_string()));
            }
            other => panic!("expected UnknownFlag, got {other:?}"),
        }

        let r = parse(vec![FlagSchema::new("output")], &["--output"]);
        assert!(
            matches!(&r.errors[..], [ParseError::MissingFlagValue { flag, .. }] if flag == "--output")
        );

        let mut int_flag = FlagSchema::new("threads");
        int_flag.value_type = ValueType::Integer;
        let r = parse(vec![int_flag], &["--threads=abc"]);
        assert!(
            matches!(&r.errors[..], [ParseError::InvalidValue { flag, value, .. }] if flag == "--threads" && value == "abc")
        );

        let r = parse(
            vec![FlagSchema::new("output").with_choices(&["text", "json", "yaml"])],
            &["--output=xml"],
        );
        assert!(
            matches!(&r.errors[..], [ParseError::InvalidChoice { flag, value, .. }] if flag == "--output" && value == "xml")
        );

        let r = parse(vec![FlagSchema::new("target").required()], &[]);
        assert!(
            matches!(&r.errors[..], [ParseError::MissingRequired { flag }] if flag == "--target")
        );

        let r = parse(
            vec![
                FlagSchema::boolean("auth"),
                FlagSchema::boolean("no-auth"),
                FlagSchema::boolean("verbose"),
            ],
            &["--no-auth", "--no-verbose"],
        );
        assert!(r.errors.is_empty(), "errors: {:?}", r.errors);
        assert_eq!(r.flags.get("no-auth"), Some(&FlagValue::Bool(true)));
        assert_eq!(r.flags.get("verbose"), Some(&FlagValue::Bool(false)));
    }

    #[test]
    fn parse_mixed_realistic_command() {
        let r = parse(
            vec![
                FlagSchema::new("path").with_short('p'),
                FlagSchema::new("bind").with_short('b'),
                FlagSchema::new("role").with_short('r'),
                FlagSchema::boolean("verbose").with_short('v'),
                FlagSchema::new("output")
                    .with_short('o')
                    .with_choices(&["text", "json", "yaml"]),
                FlagSchema::boolean("no-color"),
            ],
            &[
                "server",
                "--path",
                "/data",
                "--bind",
                "0.0.0.0:6380",
                "--role",
                "primary",
                "-vo",
                "json",
                "--no-color",
            ],
        );
        assert!(r.errors.is_empty(), "errors: {:?}", r.errors);
        assert_eq!(r.positionals, vec!["server"]);
        assert_eq!(r.flags.get("path"), Some(&FlagValue::Str("/data".into())));
        assert_eq!(
            r.flags.get("bind"),
            Some(&FlagValue::Str("0.0.0.0:6380".into()))
        );
        assert_eq!(r.flags.get("role"), Some(&FlagValue::Str("primary".into())));
        assert_eq!(r.flags.get("verbose"), Some(&FlagValue::Bool(true)));
        assert_eq!(r.flags.get("output"), Some(&FlagValue::Str("json".into())));
        assert_eq!(r.flags.get("no-color"), Some(&FlagValue::Bool(true)));
    }
}
