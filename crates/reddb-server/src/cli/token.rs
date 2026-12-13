/// Pure lexer that tokenizes raw CLI arguments into typed tokens.
///
/// No schema knowledge -- just lexical classification. The tokenizer
/// distinguishes positionals, long flags, short flags, short clusters,
/// and the end-of-options separator (`--`).

#[derive(Debug, Clone, PartialEq)]
pub enum Token {
    /// Bare positional value (no leading dash)
    Positional(String),
    /// Long flag: --flag (no value) or --flag=value
    LongFlag { name: String, value: Option<String> },
    /// Short flag: -f (no value) or -f=value
    ShortFlag { name: char, value: Option<String> },
    /// Short cluster: -abc (multiple short flags combined)
    ShortCluster(Vec<char>),
    /// End-of-options separator: --
    EndOfOptions,
}

/// Tokenize a slice of CLI arguments into a vector of typed tokens.
///
/// Rules:
/// 1. `--` alone emits `EndOfOptions`; everything after becomes `Positional`.
/// 2. `--name` or `--name=val` emits `LongFlag`.
/// 3. `-x` emits `ShortFlag`; `-x=val` emits `ShortFlag` with value;
///    `-abc` (len > 2, no `=`) emits `ShortCluster`.
/// 4. `-` alone or `-42` (dash + digit) emits `Positional`.
/// 5. Everything else emits `Positional`.
pub fn tokenize(args: &[String]) -> Vec<Token> {
    let mut tokens = Vec::with_capacity(args.len());
    let mut past_eoo = false;

    for arg in args {
        if past_eoo {
            tokens.push(Token::Positional(arg.clone()));
            continue;
        }
        if arg == "--" {
            tokens.push(Token::EndOfOptions);
            past_eoo = true;
            continue;
        }
        if let Some(rest) = arg.strip_prefix("--") {
            let (name, value) = match rest.split_once('=') {
                Some((n, v)) => (n, Some(v.to_string())),
                None => (rest, None),
            };
            tokens.push(Token::LongFlag {
                name: name.to_string(),
                value,
            });
            continue;
        }
        if arg.starts_with('-') && arg.len() > 1 {
            let chars: Vec<char> = arg.chars().collect();
            if chars[1].is_ascii_digit() {
                tokens.push(Token::Positional(arg.clone()));
            } else if arg.len() == 2 {
                tokens.push(Token::ShortFlag {
                    name: chars[1],
                    value: None,
                });
            } else if let Some((_, val)) = arg.split_once('=') {
                tokens.push(Token::ShortFlag {
                    name: chars[1],
                    value: Some(val.to_string()),
                });
            } else {
                tokens.push(Token::ShortCluster(chars[1..].to_vec()));
            }
            continue;
        }
        tokens.push(Token::Positional(arg.clone()));
    }

    tokens
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|a| (*a).to_string()).collect()
    }
    fn pos(v: &str) -> Token {
        Token::Positional(v.to_string())
    }
    fn lf(name: &str, value: Option<&str>) -> Token {
        Token::LongFlag {
            name: name.to_string(),
            value: value.map(str::to_string),
        }
    }
    fn sf(name: char, value: Option<&str>) -> Token {
        Token::ShortFlag {
            name,
            value: value.map(str::to_string),
        }
    }

    #[test]
    fn tokenize_single_and_eoo_cases() {
        let cases: &[(&[&str], Vec<Token>)] = &[
            (&[], vec![]),
            (&[""], vec![pos("")]),
            (&["-"], vec![pos("-")]),
            (&["example.com"], vec![pos("example.com")]),
            (&["-42"], vec![pos("-42")]),
            (&["-3.14"], vec![pos("-3.14")]),
            (&["--verbose"], vec![lf("verbose", None)]),
            (&["--output=json"], vec![lf("output", Some("json"))]),
            (&["--output="], vec![lf("output", Some(""))]),
            (
                &["--config=key=value"],
                vec![lf("config", Some("key=value"))],
            ),
            (&["--=value"], vec![lf("", Some("value"))]),
            (&["-v"], vec![sf('v', None)]),
            (&["-o=json"], vec![sf('o', Some("json"))]),
            (&["-o="], vec![sf('o', Some(""))]),
            (&["-vvv"], vec![Token::ShortCluster(vec!['v', 'v', 'v'])]),
            (&["-abc"], vec![Token::ShortCluster(vec!['a', 'b', 'c'])]),
            (&["--"], vec![Token::EndOfOptions]),
            (
                &["--", "--verbose"],
                vec![Token::EndOfOptions, pos("--verbose")],
            ),
            (
                &["--", "-v", "--flag=val", "pos"],
                vec![
                    Token::EndOfOptions,
                    pos("-v"),
                    pos("--flag=val"),
                    pos("pos"),
                ],
            ),
        ];
        for (input, expected) in cases {
            assert_eq!(tokenize(&args(input)), *expected, "input={input:?}");
        }
    }

    #[test]
    fn tokenize_mixed_and_realistic_commands() {
        assert_eq!(
            tokenize(&args(&[
                "server",
                "--path",
                "/data",
                "--bind",
                "0.0.0.0:6380",
                "-v"
            ])),
            vec![
                pos("server"),
                lf("path", None),
                pos("/data"),
                lf("bind", None),
                pos("0.0.0.0:6380"),
                sf('v', None),
            ]
        );
        assert_eq!(
            tokenize(&args(&[
                "--output=json",
                "-v",
                "--",
                "--not-a-flag",
                "target"
            ])),
            vec![
                lf("output", Some("json")),
                sf('v', None),
                Token::EndOfOptions,
                pos("--not-a-flag"),
                pos("target"),
            ]
        );
        assert_eq!(
            tokenize(&args(&[
                "server",
                "--path",
                "/data",
                "--bind=0.0.0.0:6380",
                "--role",
                "primary",
                "-v"
            ])),
            vec![
                pos("server"),
                lf("path", None),
                pos("/data"),
                lf("bind", Some("0.0.0.0:6380")),
                lf("role", None),
                pos("primary"),
                sf('v', None),
            ]
        );
    }
}
