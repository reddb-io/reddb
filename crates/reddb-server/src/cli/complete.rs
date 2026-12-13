/// Shell completion generation for the RedDB CLI.
///
/// Generates static completion scripts for bash, zsh, and fish shells,
/// plus a dynamic `complete_partial` function for runtime tab-completion.
use std::fmt::Write;

/// Supported shell targets for completion script generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shell {
    Bash,
    Zsh,
    Fish,
}

/// Generate a full completion script for the given shell.
pub fn generate_completion_script(
    shell: Shell,
    domains: &[(String, Vec<String>)],
    global_flags: &[(&str, Option<char>)],
) -> String {
    match shell {
        Shell::Bash => generate_bash(domains, global_flags),
        Shell::Zsh => generate_zsh(domains, global_flags),
        Shell::Fish => generate_fish(domains, global_flags),
    }
}

/// Complete partial input tokens at runtime.
pub fn complete_partial(
    tokens: &[&str],
    domains: &[(String, Vec<(String, Vec<String>)>)],
) -> Vec<String> {
    match tokens {
        [] => domains.iter().map(|(n, _)| n.clone()).collect(),
        [prefix] => domains
            .iter()
            .filter(|(n, _)| n.starts_with(prefix))
            .map(|(n, _)| n.clone())
            .collect(),
        [domain, prefix] => domains
            .iter()
            .find(|(n, _)| n == domain)
            .map(|(_, res)| {
                res.iter()
                    .filter(|(r, _)| r.starts_with(prefix))
                    .map(|(r, _)| r.clone())
                    .collect()
            })
            .unwrap_or_default(),
        [domain, resource, prefix] => domains
            .iter()
            .find(|(n, _)| n == domain)
            .and_then(|(_, res)| res.iter().find(|(r, _)| r == resource))
            .map(|(_, verbs)| {
                verbs
                    .iter()
                    .filter(|v| v.starts_with(prefix))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default(),
        _ => {
            let last = *tokens.last().unwrap_or(&"");
            if let Some(prefix) = last.strip_prefix("--") {
                ["help", "json", "output", "verbose", "no-color", "version"]
                    .iter()
                    .filter(|f| f.starts_with(prefix))
                    .map(|f| format!("--{f}"))
                    .collect()
            } else if last == "-" {
                ["-h", "-j", "-o", "-v"].map(str::to_string).to_vec()
            } else {
                Vec::new()
            }
        }
    }
}

fn generate_bash(
    domains: &[(String, Vec<String>)],
    global_flags: &[(&str, Option<char>)],
) -> String {
    let domain_word_list = domains
        .iter()
        .map(|(n, _)| n.as_str())
        .collect::<Vec<_>>()
        .join(" ");
    let flag_word_list = global_flags
        .iter()
        .map(|(long, short)| match short {
            Some(ch) => format!("--{long} -{ch}"),
            None => format!("--{long}"),
        })
        .collect::<Vec<_>>()
        .join(" ");

    format!(
        r#"_red_completions() {{
    local cur prev words cword
    _init_completion || return

    # Global flags at any position
    if [[ "$cur" == -* ]]; then
        COMPREPLY=($(compgen -W "{flag_word_list}" -- "$cur"))
        return
    fi

    case $cword in
        1)
            COMPREPLY=($(compgen -W "{domain_word_list} help version" -- "$cur"))
            ;;
        *)
            # Delegate deeper completions to the binary when available
            if command -v red &>/dev/null; then
                local completions
                completions=$(red --complete "${{words[@]:1}}" 2>/dev/null)
                if [[ -n "$completions" ]]; then
                    COMPREPLY=($(compgen -W "$completions" -- "$cur"))
                fi
            fi
            ;;
    esac
}}
complete -F _red_completions red
"#
    )
}

fn generate_zsh(
    domains: &[(String, Vec<String>)],
    global_flags: &[(&str, Option<char>)],
) -> String {
    let mut flags_block = String::new();
    for (long, short) in global_flags {
        match short {
            Some(ch) => {
                let _ = writeln!(
                    flags_block,
                    "        '(-{ch} --{long})'{{-{ch},--{long}}}'[{long}]'"
                );
            }
            None => {
                let _ = writeln!(flags_block, "        '--{long}[{long}]'");
            }
        }
    }
    let mut commands_block = String::new();
    for (name, _) in domains {
        let _ = writeln!(commands_block, "                '{name}'");
    }
    format!(
        r#"#compdef red

_red() {{
    local -a global_flags
    global_flags=(
{flags_block}    )

    _arguments -C \
        $global_flags \
        '1:command:->command' \
        '*::arg:->args'

    case $state in
        command)
            local -a commands
            commands=(
{commands_block}                'help'
                'version'
            )
            _describe 'command' commands
            ;;
        args)
            # Delegate to binary for deeper completions
            if (( $+commands[red] )); then
                local completions
                completions=(${{(f)"$(red --complete ${{words[2,-1]}} 2>/dev/null)"}})
                _describe 'subcommand' completions
            fi
            ;;
    esac
}}

_red
"#
    )
}

fn generate_fish(
    domains: &[(String, Vec<String>)],
    global_flags: &[(&str, Option<char>)],
) -> String {
    let mut out = String::from("# Fish completions for red (reddb)\n\n");
    for (long, short) in global_flags {
        match short {
            Some(ch) => {
                let _ = writeln!(out, "complete -c red -s {ch} -l {long} -d '{long}'");
            }
            None => {
                let _ = writeln!(out, "complete -c red -l {long} -d '{long}'");
            }
        }
    }
    out.push_str("\n# Command completions\n");
    for (name, _) in domains {
        let _ = writeln!(
            out,
            "complete -c red -n '__fish_use_subcommand' -a {name} -d '{name}'"
        );
    }
    out.push_str(
        "complete -c red -n '__fish_use_subcommand' -a help -d 'Show help'\n\
         complete -c red -n '__fish_use_subcommand' -a version -d 'Show version'\n\n\
         # Delegate deeper completions to the binary\n\
         complete -c red -n 'not __fish_use_subcommand' -a '(red --complete (commandline -cop) 2>/dev/null)'\n",
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_domains() -> Vec<(String, Vec<String>)> {
        vec![
            ("server".into(), vec![]),
            ("query".into(), vec!["q".into()]),
            ("health".into(), vec![]),
        ]
    }

    fn sample_global_flags() -> Vec<(&'static str, Option<char>)> {
        vec![
            ("help", Some('h')),
            ("json", Some('j')),
            ("output", Some('o')),
            ("verbose", Some('v')),
            ("no-color", None),
        ]
    }

    fn sample_domain_tree() -> Vec<(String, Vec<(String, Vec<String>)>)> {
        vec![
            (
                "server".into(),
                vec![("grpc".into(), vec!["start".into(), "stop".into()])],
            ),
            (
                "query".into(),
                vec![
                    ("sql".into(), vec!["execute".into(), "explain".into()]),
                    ("graph".into(), vec!["traverse".into()]),
                ],
            ),
            (
                "health".into(),
                vec![("check".into(), vec!["status".into(), "ping".into()])],
            ),
        ]
    }

    #[test]
    fn complete_partial_covers_domains_resources_verbs_flags_and_unknown() {
        let tree = sample_domain_tree();
        let all_domains = complete_partial(&[], &tree);
        assert_eq!(all_domains.len(), 3);
        for d in ["server", "query", "health"] {
            assert!(all_domains.contains(&d.to_string()));
        }
        assert_eq!(complete_partial(&["s"], &tree), vec!["server"]);

        let res = complete_partial(&["query", ""], &tree);
        assert!(res.contains(&"sql".to_string()) && res.contains(&"graph".to_string()));
        assert_eq!(complete_partial(&["query", "s"], &tree), vec!["sql"]);

        let verbs = complete_partial(&["server", "grpc", ""], &tree);
        assert!(verbs.contains(&"start".to_string()) && verbs.contains(&"stop".to_string()));
        assert_eq!(
            complete_partial(&["server", "grpc", "sta"], &tree),
            vec!["start"]
        );

        let flags = complete_partial(&["server", "grpc", "start", "--"], &tree);
        for f in ["--help", "--json", "--verbose"] {
            assert!(flags.contains(&f.to_string()));
        }
        assert!(complete_partial(&["unknown", ""], &tree).is_empty());
    }

    #[test]
    fn completion_scripts_emit_expected_shell_hooks() {
        let cases: &[(Shell, &[&str])] = &[
            (
                Shell::Bash,
                &[
                    "_red_completions()",
                    "complete -F _red_completions red",
                    "server",
                    "query",
                    "health",
                    "--help",
                    "-h",
                    "help version",
                ],
            ),
            (
                Shell::Zsh,
                &[
                    "#compdef red",
                    "_red()",
                    "_arguments",
                    "server",
                    "query",
                    "health",
                    "--help",
                ],
            ),
            (
                Shell::Fish,
                &[
                    "complete -c red",
                    "-s h -l help",
                    "__fish_use_subcommand",
                    "server",
                    "query",
                ],
            ),
        ];
        for (shell, expected) in cases {
            let script =
                generate_completion_script(*shell, &sample_domains(), &sample_global_flags());
            for needle in *expected {
                assert!(script.contains(needle), "{shell:?} missing {needle:?}");
            }
        }
    }
}
