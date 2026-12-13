/// Help text generation for the RedDB CLI.
///
/// Consolidates all help formatting into a single module with functions
/// that accept structured data and produce consistent, well-aligned help
/// output strings.
use std::fmt::Write;

use super::commands::{Flag, Route};

/// Minimum column width for the flag/verb label column.
const LABEL_WIDTH: usize = 20;

const GLOBAL_HELP_FLAGS: &[(&str, &str)] = &[
    ("-h, --help", "Show help"),
    ("-j, --json", "Force JSON output"),
    ("-o, --output FORMAT", "Output format [text|json|yaml]"),
    ("-v, --verbose", "Verbose output"),
    ("    --no-color", "Disable colors"),
    ("    --version", "Show version"),
];

/// Global help: list all domains with descriptions.
pub fn format_global_help(domains: &[(String, String, Vec<String>)]) -> String {
    let mut out = String::from(
        "reddb -- unified multi-model database engine\n\n\
         Usage: red <command> [args] [flags]\n\n\
         Commands:\n",
    );
    for (name, description, aliases) in domains {
        let alias_text = if aliases.is_empty() {
            String::new()
        } else {
            format!(" [{}]", aliases.join(", "))
        };
        let _ = writeln!(out, "  {name:<14} {description}{alias_text}");
    }
    out.push_str("\nGlobal flags:\n");
    for (label, desc) in GLOBAL_HELP_FLAGS {
        let _ = writeln!(out, "  {label:<20} {desc}");
    }
    out.push_str("\nRun 'red <command> help' for more information\n");
    out
}

/// Domain help: list resources and their verbs for a domain.
pub fn format_domain_help(domain: &str, resources: &[(String, String, Vec<Route>)]) -> String {
    let mut out = format!("red {domain} -- {}\n\nResources:\n", domain_label(domain));
    for (name, description, routes) in resources {
        let _ = writeln!(out, "  {name:<14} {description}");
        for route in routes {
            let _ = writeln!(out, "    {:<12} {}", route.verb, route.summary);
        }
    }
    let _ = writeln!(
        out,
        "\nRun 'red {domain} <resource> help' for more information"
    );
    out
}

/// Resource/command help: list verbs with flags for a specific resource.
pub fn format_command_help(
    domain: &str,
    resource: &str,
    routes: &[Route],
    flags: &[Flag],
) -> String {
    let mut out = format!("red {domain} {resource} -- {resource}\n\n");
    if !routes.is_empty() {
        out.push_str("Verbs:\n");
        for route in routes {
            let _ = writeln!(out, "  {:<14} {}", route.verb, route.summary);
        }
        out.push('\n');
    }
    append_flag_section(&mut out, "Flags:", &merge_with_global_flags(flags));
    if !routes.is_empty() {
        out.push_str("Examples:\n");
        let mut any_usage = false;
        for route in routes {
            if !route.usage.is_empty() {
                let _ = writeln!(out, "  {}", route.usage);
                any_usage = true;
            }
        }
        if any_usage {
            out.push('\n');
        }
    }
    out
}

/// Route help: detailed help for a single verb.
pub fn format_route_help(domain: &str, resource: &str, route: &Route, flags: &[Flag]) -> String {
    let mut out = format!(
        "red {domain} {resource} {} -- {}\n\nUsage: red {domain} {resource} {} <target>",
        route.verb, route.summary, route.verb
    );
    for flag in flags {
        if let Some(ref arg_name) = flag.arg {
            let token = match flag.short {
                Some(ch) => format!("-{ch}"),
                None => format!("--{}", flag.long),
            };
            let _ = write!(out, " [{token}  {}]", arg_name.to_uppercase());
        }
    }
    out.push_str("\n\n");
    append_flag_section(&mut out, "Flags:", flags);
    append_flag_section(&mut out, "Global flags:", &global_flag_list());
    out
}

fn append_flag_section(out: &mut String, heading: &str, flags: &[Flag]) {
    if flags.is_empty() {
        return;
    }
    let _ = writeln!(out, "{heading}");
    for flag in flags {
        out.push_str(&format_flag(flag));
        out.push('\n');
    }
    out.push('\n');
}

/// Format a single flag line for help display.
fn format_flag(flag: &Flag) -> String {
    let short_part = match flag.short {
        Some(ch) => format!("-{ch}, "),
        None => "    ".to_string(),
    };
    let arg_part = match flag.arg {
        Some(ref name) => format!(" {}", name.to_uppercase()),
        None => String::new(),
    };
    let label = format!("{short_part}--{}{arg_part}", flag.long);
    let padding = if label.len() < LABEL_WIDTH {
        LABEL_WIDTH - label.len()
    } else {
        2
    };
    let default_text = match flag.default {
        Some(ref d) => format!(" (default: {d})"),
        None => String::new(),
    };
    format!(
        "  {label}{}{}{default_text}",
        " ".repeat(padding),
        flag.description
    )
}

fn domain_label(domain: &str) -> &str {
    match domain {
        "server" => "Start the database server/router",
        "query" => "Execute queries",
        "insert" => "Insert entities",
        "get" => "Retrieve entities",
        "delete" => "Delete entities",
        "health" => "Health check",
        "status" => "Replication status",
        "version" => "Version information",
        "data" => "Data operations",
        "index" => "Index management",
        "graph" => "Graph operations",
        "replica" => "Start as read replica",
        _ => domain,
    }
}

fn merge_with_global_flags(command_flags: &[Flag]) -> Vec<Flag> {
    let mut result = command_flags.to_vec();
    for gf in global_flag_list() {
        if !command_flags.iter().any(|f| f.long == gf.long) {
            result.push(gf);
        }
    }
    result
}

fn global_flag_list() -> Vec<Flag> {
    vec![
        Flag::new("help", "Show help").with_short('h'),
        Flag::new("json", "Force JSON output").with_short('j'),
        Flag::new("output", "Output format")
            .with_short('o')
            .with_arg("FORMAT"),
        Flag::new("verbose", "Verbose output").with_short('v'),
        Flag::new("no-color", "Disable colors"),
        Flag::new("version", "Show version"),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_contains_all(haystack: &str, needles: &[&str]) {
        for needle in needles {
            assert!(
                haystack.contains(needle),
                "missing {needle:?} in:\n{haystack}"
            );
        }
    }

    #[test]
    fn format_global_and_domain_help_sections() {
        let domains = vec![
            ("server".into(), "Start database server".into(), vec![]),
            ("query".into(), "Execute queries".into(), vec!["q".into()]),
        ];
        assert_contains_all(
            &format_global_help(&domains),
            &[
                "reddb",
                "Usage: red <command>",
                "Commands:",
                "server",
                "Start database server",
                "[q]",
                "query",
                "Global flags:",
                "-h, --help",
                "-j, --json",
                "Run 'red <command> help'",
            ],
        );
        assert_contains_all(&format_global_help(&[]), &["Commands:", "Global flags:"]);

        let resources = vec![(
            "collection".into(),
            "Collection operations".into(),
            vec![Route {
                verb: "list",
                summary: "List all collections",
                usage: "red data collection list",
            }],
        )];
        assert_contains_all(
            &format_domain_help("data", &resources),
            &[
                "red data",
                "Resources:",
                "collection",
                "Collection operations",
                "list",
                "List all collections",
                "Run 'red data <resource> help'",
            ],
        );
    }

    #[test]
    fn format_command_and_route_help_sections() {
        let route = Route {
            verb: "list",
            summary: "List all collections",
            usage: "red data collection list --output json",
        };
        let flags = vec![Flag::new("format", "Output format")
            .with_short('f')
            .with_arg("FORMAT")];

        assert_contains_all(
            &format_command_help("data", "collection", std::slice::from_ref(&route), &flags),
            &[
                "red data collection",
                "Verbs:",
                "list",
                "Flags:",
                "-f, --format FORMAT",
                "Output format",
                "Examples:",
                "red data collection list --output json",
            ],
        );
        assert_contains_all(
            &format_route_help("data", "collection", &route, &flags),
            &[
                "red data collection list -- List all collections",
                "Usage: red data collection list <target>",
                "Flags:",
                "-f, --format FORMAT",
                "Global flags:",
                "-h, --help",
            ],
        );
        let start_routes = [Route {
            verb: "start",
            summary: "Start the server",
            usage: "red serve start",
        }];
        assert_contains_all(
            &format_command_help("server", "grpc", &start_routes, &[]),
            &["Verbs:", "start", "Flags:", "--help"],
        );
    }

    #[test]
    fn format_flag_variants() {
        let with_arg = format_flag(
            &Flag::new("type", "Record type")
                .with_short('t')
                .with_arg("TYPE"),
        );
        assert_contains_all(&with_arg, &["-t, --type TYPE", "Record type"]);

        let boolean = format_flag(&Flag::new("verbose", "Enable verbose output"));
        assert!(boolean.starts_with("      --verbose"));
        assert!(boolean.contains("Enable verbose output") && !boolean.contains("VERBOSE"));

        let with_def = format_flag(
            &Flag::new("format", "Output format")
                .with_short('f')
                .with_arg("FORMAT")
                .with_default("text"),
        );
        assert_contains_all(
            &with_def,
            &["-f, --format FORMAT", "Output format", "(default: text)"],
        );

        let long_only = format_flag(&Flag::new("no-color", "Disable colors"));
        assert_contains_all(&long_only, &["    --no-color", "Disable colors"]);
    }
}
