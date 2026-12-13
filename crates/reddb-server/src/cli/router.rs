/// Command router: resolves domain/resource/verb from positional tokens.
///
/// Builds a RouteTree from registry data and resolves a token stream into
/// one of several outcomes: fully resolved command, global command,
/// partial match, or unknown with suggestions.
use std::collections::{HashMap, HashSet};

use super::error::suggest;
use super::token::Token;
use super::types::CommandPath;

const GLOBAL_COMMANDS: &[&str] = &["help", "version", "commands"];

/// Result of route resolution.
#[derive(Debug)]
pub enum RouteResolution {
    /// Fully resolved: domain + resource + verb.
    Resolved {
        path: CommandPath,
        remaining_tokens: Vec<Token>,
    },
    /// Global command: help, version, commands.
    GlobalCommand {
        name: String,
        remaining_tokens: Vec<Token>,
    },
    /// Partial: only domain found (no resource given).
    PartialDomain {
        domain: String,
        remaining_tokens: Vec<Token>,
    },
    /// Partial: domain + resource found but no verb.
    PartialResource {
        domain: String,
        resource: String,
        remaining_tokens: Vec<Token>,
    },
    /// Nothing matched.
    Unknown {
        tokens: Vec<String>,
        suggestions: Vec<String>,
    },
}

#[derive(Default)]
struct ResourceEntry {
    verbs: HashSet<String>,
    verb_aliases: HashMap<String, String>,
}

#[derive(Default)]
struct DomainEntry {
    resources: HashMap<String, ResourceEntry>,
    aliases: HashMap<String, String>,
}

/// Domain/resource/verb tree built from Command trait implementations.
pub struct RouteTree {
    domains: HashMap<String, DomainEntry>,
    aliases: HashMap<String, String>,
}

fn sorted_keys<'a>(iter: impl Iterator<Item = &'a String>) -> Vec<&'a str> {
    let mut names: Vec<&str> = iter.map(String::as_str).collect();
    names.sort();
    names
}

fn resolve_key<T>(
    entries: &HashMap<String, T>,
    aliases: &HashMap<String, String>,
    token: &str,
) -> Option<String> {
    if entries.contains_key(token) {
        Some(token.to_string())
    } else {
        aliases.get(token).cloned()
    }
}

impl RouteTree {
    /// Build from command registry data.
    pub fn build(
        domains: &[(String, Vec<String>)],
        resources: &[(String, String, Vec<String>)],
        verbs: &[(String, String, String, Vec<String>)],
    ) -> Self {
        let mut tree_domains: HashMap<String, DomainEntry> = HashMap::new();
        let mut tree_aliases: HashMap<String, String> = HashMap::new();

        for (name, aliases) in domains {
            for alias in aliases {
                tree_aliases.insert(alias.clone(), name.clone());
            }
            tree_domains.entry(name.clone()).or_default();
        }
        for (domain, resource, aliases) in resources {
            let domain_entry = tree_domains.entry(domain.clone()).or_default();
            for alias in aliases {
                domain_entry.aliases.insert(alias.clone(), resource.clone());
            }
            domain_entry.resources.entry(resource.clone()).or_default();
        }
        for (domain, resource, verb, aliases) in verbs {
            let res_entry = tree_domains
                .entry(domain.clone())
                .or_default()
                .resources
                .entry(resource.clone())
                .or_default();
            res_entry.verbs.insert(verb.clone());
            for alias in aliases {
                res_entry.verb_aliases.insert(alias.clone(), verb.clone());
            }
        }

        Self {
            domains: tree_domains,
            aliases: tree_aliases,
        }
    }

    /// Resolve tokens into a route.
    pub fn resolve(&self, tokens: &[Token]) -> RouteResolution {
        let mut positionals: Vec<&str> = Vec::new();
        let mut first_non_pos_idx = tokens.len();

        for (i, token) in tokens.iter().enumerate() {
            match token {
                Token::Positional(val) => positionals.push(val.as_str()),
                _ => {
                    first_non_pos_idx = i;
                    break;
                }
            }
        }

        let build_remaining = |consumed: usize| -> Vec<Token> {
            let start = consumed.min(positionals.len());
            let mut remaining: Vec<Token> = positionals[start..]
                .iter()
                .map(|p| Token::Positional((*p).to_string()))
                .collect();
            remaining.extend_from_slice(&tokens[first_non_pos_idx..]);
            remaining
        };

        if positionals.is_empty() {
            return RouteResolution::Unknown {
                tokens: vec![],
                suggestions: self.domain_names(),
            };
        }

        let first = positionals[0];
        if GLOBAL_COMMANDS.contains(&first) {
            return RouteResolution::GlobalCommand {
                name: first.to_string(),
                remaining_tokens: build_remaining(1),
            };
        }

        let Some(domain) = resolve_key(&self.domains, &self.aliases, first) else {
            let candidates = self.domain_names();
            let candidate_refs: Vec<&str> = candidates.iter().map(String::as_str).collect();
            return RouteResolution::Unknown {
                tokens: positionals.iter().map(|s| (*s).to_string()).collect(),
                suggestions: suggest(first, &candidate_refs, 3),
            };
        };
        let domain_entry = self.domains.get(&domain).expect("domain just resolved");

        if positionals.len() == 1 {
            return RouteResolution::PartialDomain {
                domain,
                remaining_tokens: build_remaining(1),
            };
        }

        let Some(resource) = resolve_key(
            &domain_entry.resources,
            &domain_entry.aliases,
            positionals[1],
        ) else {
            if positionals.len() >= 3 {
                if let Some(res) = self.try_compat_swap(
                    &domain,
                    domain_entry,
                    positionals[1],
                    positionals[2],
                    &build_remaining(3),
                ) {
                    return res;
                }
            }
            return RouteResolution::PartialDomain {
                domain,
                remaining_tokens: build_remaining(1),
            };
        };

        if positionals.len() == 2 {
            return RouteResolution::PartialResource {
                domain,
                resource,
                remaining_tokens: build_remaining(2),
            };
        }

        let third = positionals[2];
        let resource_entry = domain_entry
            .resources
            .get(&resource)
            .expect("resource just resolved");
        let resolved_verb = if resource_entry.verbs.contains(third) {
            Some(third.to_string())
        } else {
            resource_entry.verb_aliases.get(third).cloned()
        };
        if let Some(verb) = resolved_verb {
            return RouteResolution::Resolved {
                path: CommandPath {
                    domain,
                    resource: Some(resource),
                    verb: Some(verb),
                },
                remaining_tokens: build_remaining(3),
            };
        }

        if let Some(res) = self.try_compat_swap(
            &domain,
            domain_entry,
            positionals[1],
            positionals[2],
            &build_remaining(3),
        ) {
            return res;
        }

        RouteResolution::PartialResource {
            domain,
            resource,
            remaining_tokens: build_remaining(2),
        }
    }

    pub fn domains(&self) -> Vec<&str> {
        sorted_keys(self.domains.keys())
    }

    pub fn resources(&self, domain: &str) -> Vec<&str> {
        self.domains
            .get(domain)
            .map(|entry| sorted_keys(entry.resources.keys()))
            .unwrap_or_default()
    }

    pub fn verbs(&self, domain: &str, resource: &str) -> Vec<&str> {
        self.domains
            .get(domain)
            .and_then(|d| d.resources.get(resource))
            .map(|r| sorted_keys(r.verbs.iter()))
            .unwrap_or_default()
    }

    fn domain_names(&self) -> Vec<String> {
        self.domains().into_iter().map(str::to_string).collect()
    }

    fn try_compat_swap(
        &self,
        domain: &str,
        domain_entry: &DomainEntry,
        first_token: &str,
        second_token: &str,
        remaining: &[Token],
    ) -> Option<RouteResolution> {
        let swapped_resource =
            resolve_key(&domain_entry.resources, &domain_entry.aliases, second_token)?;
        let resource_entry = domain_entry.resources.get(&swapped_resource)?;
        let swapped_verb = if resource_entry.verbs.contains(first_token) {
            first_token.to_string()
        } else {
            resource_entry.verb_aliases.get(first_token)?.clone()
        };
        Some(RouteResolution::Resolved {
            path: CommandPath {
                domain: domain.to_string(),
                resource: Some(swapped_resource),
                verb: Some(swapped_verb),
            },
            remaining_tokens: remaining.to_vec(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::token::Token;

    fn vecs(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    fn test_tree() -> RouteTree {
        let domains = vec![
            ("data".into(), vec![]),
            ("server".into(), vecs(&["s", "srv"])),
            ("index".into(), vec![]),
            ("graph".into(), vecs(&["g"])),
        ];
        let resources = vec![
            ("data".into(), "collection".into(), vecs(&["col"])),
            ("server".into(), "grpc".into(), vecs(&["rpc"])),
            ("server".into(), "http".into(), vec![]),
            ("index".into(), "vector".into(), vec![]),
            ("graph".into(), "node".into(), vecs(&["n"])),
        ];
        let verbs = vec![
            ("data".into(), "collection".into(), "list".into(), vec![]),
            ("data".into(), "collection".into(), "create".into(), vec![]),
            ("server".into(), "grpc".into(), "start".into(), vecs(&["s"])),
            ("server".into(), "http".into(), "start".into(), vec![]),
            ("index".into(), "vector".into(), "build".into(), vec![]),
            ("graph".into(), "node".into(), "query".into(), vecs(&["q"])),
            ("graph".into(), "node".into(), "traverse".into(), vec![]),
        ];
        RouteTree::build(&domains, &resources, &verbs)
    }

    fn pos(s: &str) -> Token {
        Token::Positional(s.to_string())
    }

    #[test]
    fn resolve_full_alias_compat_and_remaining_tokens() {
        let tree = test_tree();
        for (input, exp_d, exp_r, exp_v) in [
            (
                vec![pos("data"), pos("collection"), pos("list")],
                "data",
                "collection",
                "list",
            ),
            (
                vec![pos("s"), pos("grpc"), pos("s")],
                "server",
                "grpc",
                "start",
            ),
            (
                vec![pos("data"), pos("list"), pos("collection")],
                "data",
                "collection",
                "list",
            ),
        ] {
            match tree.resolve(&input) {
                RouteResolution::Resolved {
                    path,
                    remaining_tokens,
                } => {
                    assert_eq!(path.domain, exp_d);
                    assert_eq!(path.resource.as_deref(), Some(exp_r));
                    assert_eq!(path.verb.as_deref(), Some(exp_v));
                    assert!(remaining_tokens.is_empty());
                }
                other => panic!("expected Resolved, got {other:?}"),
            }
        }

        let tokens = vec![
            pos("server"),
            pos("grpc"),
            pos("start"),
            pos("--path"),
            Token::LongFlag {
                name: "bind".into(),
                value: None,
            },
            pos("0.0.0.0:6380"),
        ];
        match tree.resolve(&tokens) {
            RouteResolution::Resolved {
                path,
                remaining_tokens,
            } => {
                assert_eq!(
                    (
                        path.domain.as_str(),
                        path.resource.as_deref(),
                        path.verb.as_deref()
                    ),
                    ("server", Some("grpc"), Some("start"))
                );
                assert_eq!(remaining_tokens.len(), 3);
                assert_eq!(remaining_tokens[0], pos("--path"));
            }
            other => panic!("expected Resolved, got {other:?}"),
        }
    }

    #[test]
    fn resolve_globals_partials_unknown_and_listings() {
        let tree = test_tree();
        for cmd in ["help", "version"] {
            match tree.resolve(&[pos(cmd)]) {
                RouteResolution::GlobalCommand {
                    name,
                    remaining_tokens,
                } => {
                    assert_eq!(name, cmd);
                    assert!(remaining_tokens.is_empty());
                }
                other => panic!("expected GlobalCommand({cmd}), got {other:?}"),
            }
        }

        match tree.resolve(&[pos("data")]) {
            RouteResolution::PartialDomain {
                domain,
                remaining_tokens,
            } => {
                assert_eq!(domain, "data");
                assert!(remaining_tokens.is_empty());
            }
            other => panic!("expected PartialDomain, got {other:?}"),
        }
        match tree.resolve(&[pos("data"), pos("collection")]) {
            RouteResolution::PartialResource {
                domain,
                resource,
                remaining_tokens,
            } => {
                assert_eq!((domain.as_str(), resource.as_str()), ("data", "collection"));
                assert!(remaining_tokens.is_empty());
            }
            other => panic!("expected PartialResource, got {other:?}"),
        }
        match tree.resolve(&[pos("daat"), pos("collection"), pos("list")]) {
            RouteResolution::Unknown {
                tokens,
                suggestions,
            } => {
                assert_eq!(tokens, vec!["daat", "collection", "list"]);
                assert!(suggestions.contains(&"data".to_string()));
            }
            other => panic!("expected Unknown, got {other:?}"),
        }

        assert_eq!(tree.domains(), vec!["data", "graph", "index", "server"]);
        assert_eq!(tree.resources("server"), vec!["grpc", "http"]);
        assert_eq!(tree.verbs("data", "collection"), vec!["create", "list"]);
        assert!(tree.resources("fake").is_empty());
        assert!(tree.verbs("fake", "foo").is_empty());
    }
}
