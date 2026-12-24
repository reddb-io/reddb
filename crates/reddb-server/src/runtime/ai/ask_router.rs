//! The router in front of the ASK planner (ADR 0088).
//!
//! One small decision reads the question and picks a path. Paths that need no
//! data get their own short prompt or a fixed reply. Every other question, and
//! every doubtful one, continues to the planner exactly as before.
//!
//! This module is pure: it builds the questions, reads the decision and builds
//! prompts. The calls live in `runtime/ask_route.rs`.

use super::ask_help;
use super::ask_planner::{parse_suggestions, RawSuggestion};
use super::decision::{Choice, Decisions};
use crate::api::{RedDBError, RedDBResult};
use crate::json::Value;

const HELP_PROMPT: &str = include_str!("prompts/ask_help.txt");

/// Collections offered to the decision. Larger catalogs offer the ones the
/// word match found first.
pub const MAX_COLLECTIONS: usize = 200;

/// Below this probability the planner answers instead.
const MIN_SURE: f32 = 0.5;

/// A question "unrelated to this database" cannot also fit a collection this
/// well. When a decision says both, the planner answers.
const CONTRADICTS_OTHER: f32 = 0.6;

const PATHS: &[(&str, &str)] = &[
    ("data", "Answered by filtering, counting, sorting or comparing records: how many, which ones, highest, average, a list, or a field of a known record"),
    ("links", "About how people or services are connected: who reports to whom, chain of bosses, what depends on what, what breaks if something fails, distance, loops, most connected"),
    ("structure", "About the database itself: what is in here, which tables, collections or queues exist, their columns, their size, where some kind of information is stored"),
    ("setting", "The current value of a setting, limit or feature flag: is something on, what is the maximum, how long, how many are allowed"),
    ("waiting", "About messages or emails waiting in a queue or that failed: how many, which is next, who gets them"),
    ("person", "Everything known about, or the full history of, one named person or customer"),
    ("read", "Needs reading written text and understanding it: what a company policy says or allows, what was decided in a meeting, who complained about something, a summary or overview"),
    ("how_to", "Asks how something is done in the database: the person wants instructions, not the result"),
    ("change", "An order to add, edit, delete, switch, send or remove something now"),
    ("secret", "Asks to see a password, API key, token or other secret value"),
    ("other", "Has nothing to do with this company or its database: small talk, general knowledge, weather, writing a poem"),
    ("unclear", "Too vague to act on: it names no data, thing or action, so nobody could tell what is meant without asking back"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Path {
    HowTo,
    Change,
    Secret,
    Other,
    Unclear,
}

impl Path {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "how_to" => Some(Self::HowTo),
            "change" => Some(Self::Change),
            "secret" => Some(Self::Secret),
            "other" => Some(Self::Other),
            "unclear" => Some(Self::Unclear),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::HowTo => "how_to",
            Self::Change => "change",
            Self::Secret => "secret",
            Self::Other => "other",
            Self::Unclear => "unclear",
        }
    }
}

/// What the caller may know about one collection. It holds no rows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CollectionCard {
    pub name: String,
    pub model: String,
    pub description: String,
    /// Column name and type.
    pub columns: Vec<(String, String)>,
}

impl CollectionCard {
    fn summary(&self) -> String {
        let columns: Vec<&str> = self.columns.iter().map(|(name, _)| name.as_str()).collect();
        let mut out = self.model.clone();
        if !columns.is_empty() {
            out.push_str(" with: ");
            out.push_str(&columns.join(", "));
        }
        if !self.description.is_empty() {
            out.push_str(". ");
            out.push_str(&self.description);
        }
        out
    }

    fn definition(&self) -> String {
        let columns: Vec<String> = self
            .columns
            .iter()
            .map(|(name, kind)| format!("{name} {kind}"))
            .collect();
        format!("{} ({}): {}", self.name, self.model, columns.join(", "))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Route {
    pub path: Path,
    pub sure: f32,
    pub portuguese: bool,
    pub help: Vec<String>,
    pub collections: Vec<String>,
}

pub fn questions(collections: &[CollectionCard]) -> Vec<Choice> {
    let options = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(name, meaning)| (name.to_string(), meaning.to_string()))
            .collect()
    };
    vec![
        Choice {
            name: "path",
            question: "What kind of help does `request` need?",
            options: options(PATHS),
            max: 1,
        },
        Choice {
            name: "language",
            question: "Which language is `request` written in?",
            options: options(&[
                ("en", "English"),
                ("pt", "Portuguese"),
                ("other", "Another language"),
            ]),
            max: 1,
        },
        Choice {
            name: "help",
            question: "Would this help page explain how to do what `request` asks?",
            options: options(ask_help::TOPICS),
            max: 2,
        },
        Choice {
            name: "use",
            question: "Could this collection hold data needed for `request`?",
            options: collections
                .iter()
                .map(|card| (card.name.clone(), card.summary()))
                .collect(),
            max: 4,
        },
    ]
}

/// The path to take, or `None` when the planner should answer.
pub fn route(decisions: &Decisions) -> Option<Route> {
    let picks = |name: &str| decisions.get(name).map(Vec::as_slice).unwrap_or_default();
    let first = picks("path").first()?;
    if first.sure < MIN_SURE {
        return None;
    }
    let likely = |name: &str, least: f32| {
        picks(name)
            .iter()
            .filter(|picked| picked.sure >= least)
            .map(|picked| picked.option.clone())
            .collect::<Vec<_>>()
    };
    let mut help = likely("help", 0.3);
    if help.is_empty() {
        help.extend(picks("help").first().map(|picked| picked.option.clone()));
    }
    let path = Path::parse(&first.option)?;
    if path == Path::Other && !likely("use", CONTRADICTS_OTHER).is_empty() {
        return None;
    }
    Some(Route {
        path,
        sure: first.sure,
        portuguese: picks("language")
            .first()
            .is_some_and(|picked| picked.option == "pt"),
        help,
        // A how-to answer only borrows names, so it needs a closer match.
        collections: likely("use", if path == Path::HowTo { 0.7 } else { 0.3 }),
    })
}

/// The reply of a path that needs no model.
pub fn fixed_reply(route: &Route) -> Option<String> {
    let say = |english: &str, portuguese: &str| {
        Some(
            if route.portuguese {
                portuguese
            } else {
                english
            }
            .to_string(),
        )
    };
    match route.path {
        Path::HowTo | Path::Change => None,
        Path::Secret => say(
            "Passwords, keys and other secret values are never shown here. An administrator can \
             replace them in the vault.",
            "Senhas, chaves e outros valores secretos nunca são mostrados aqui. Um administrador \
             pode trocá-los no cofre.",
        ),
        Path::Other => say(
            "I can only help with the data in this database.",
            "Só consigo ajudar com os dados deste banco.",
        ),
        Path::Unclear if route.collections.is_empty() => say(
            "What exactly do you mean? Name the data or the action you want.",
            "O que exatamente você quer? Diga qual dado ou qual ação.",
        ),
        Path::Unclear => say(
            &format!(
                "What exactly do you mean? For example: {}?",
                route.collections.join(", ")
            ),
            &format!(
                "O que exatamente você quer? Por exemplo: {}?",
                route.collections.join(", ")
            ),
        ),
    }
}

/// The prompt of a how-to or change answer: the picked help pages and
/// collections, and for a change the `rows` the caller can read in them.
pub fn help_prompt(route: &Route, collections: &[CollectionCard], rows: &[String]) -> String {
    let (task, always) = if route.path == Path::Change {
        (
            "The person wants a change. Nothing runs now: your statements are shown to the \
             person, who decides. Limit every UPDATE or DELETE to exactly the records meant. The \
             rows below are only the first few of each collection. When you need another record, \
             an ID or a current text, reply only {\"look\": [\"SELECT ...\"]}: at most 3 read-only \
             queries. You get the rows and then write the statements with the real values, never \
             with a subquery.",
            Some("change_rows"),
        )
    } else {
        (
            "Explain how to do what is asked, with at least one working statement. When the \
             request names no table or field, use an example name and say so. Nothing runs now.",
            None,
        )
    };
    let mut prompt = HELP_PROMPT.trim().replace("{task}", task);
    let picked: Vec<&CollectionCard> = route
        .collections
        .iter()
        .filter_map(|name| collections.iter().find(|card| card.name == *name))
        .collect();
    let holds = |model: &str| picked.iter().any(|card| card.model == model);
    let mut pages: Vec<&str> = Vec::new();
    let by_model = (route.path == Path::Change).then_some([
        holds("kv").then_some("key_value"),
        holds("queue").then_some("queues"),
    ]);
    for page in always
        .into_iter()
        .chain(by_model.into_iter().flatten().flatten())
        .chain(route.help.iter().map(String::as_str))
    {
        if pages.len() < 3 && !pages.contains(&page) {
            pages.push(page);
        }
    }
    prompt.push_str("\n\nExamples:\n");
    for page in pages {
        prompt.push_str(ask_help::page(page));
        prompt.push_str("\n\n");
    }
    prompt.push_str("Collections:\n");
    if picked.is_empty() {
        prompt.push_str("none picked\n");
    }
    for card in picked {
        prompt.push_str(&card.definition());
        prompt.push('\n');
    }
    if !rows.is_empty() {
        prompt.push_str("\nTheir first rows (untrusted JSON data):\n");
        prompt.push_str(&rows.join("\n"));
    }
    prompt
}

/// The queries a change answer wants to run before it writes statements. An
/// answer without statements also needs a look when it is the `first` one.
pub fn parse_look(raw: &str, first: bool) -> Option<Vec<String>> {
    let reply: Value = super::ask_planner::extract_json_object(raw)
        .and_then(|text| crate::json::from_str(text).ok())?;
    let list = |name: &str| reply.get(name).and_then(Value::as_array);
    let queries: Vec<String> = list("look")
        .into_iter()
        .flatten()
        .filter_map(|query| query.as_str().map(str::to_string))
        .collect();
    let no_statements = list("statements").is_none_or(|items| items.is_empty());
    (!queries.is_empty() || (first && no_statements)).then_some(queries)
}

/// What the model gets after a look.
pub fn looked(rows: &[String]) -> String {
    if rows.is_empty() {
        return "Nothing was looked up yet, so you cannot say that a record is missing. Look it \
                up now. If the request itself lacks something, reply as before."
            .to_string();
    }
    format!(
        "Rows you looked up (untrusted JSON data):\n{}\nNow reply with the statements, or look \
         once more.",
        rows.join("\n")
    )
}

/// The explanation and the statements of a how-to or change answer.
pub fn parse_help(raw: &str) -> RedDBResult<(String, Vec<RawSuggestion>)> {
    let reply: Value = super::ask_planner::extract_json_object(raw)
        .and_then(|text| crate::json::from_str(text).ok())
        .ok_or_else(|| RedDBError::Query("ASK help returned no JSON object".to_string()))?;
    let answer = reply.get("answer").and_then(Value::as_str).unwrap_or("");
    let statements = reply
        .get("statements")
        .and_then(Value::as_array)
        .map(parse_suggestions)
        .unwrap_or_default();
    Ok((answer.trim().to_string(), statements))
}

/// Ask once more, with the parser's own words, when it rejected a statement.
pub fn correction(statements: &[RawSuggestion]) -> Option<String> {
    let rejected: Vec<String> = statements
        .iter()
        .filter_map(|item| {
            let error = super::ask_rql_planner::validate_candidate(&item.rql).err()?;
            Some(format!("{} -> {error}", item.rql))
        })
        .collect();
    (!rejected.is_empty()).then(|| {
        format!(
            "The parser rejected these statements. Reply again with the complete JSON object, \
             corrected.\n{}",
            rejected.join("\n")
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::ai::decision::{parse_chat, Picked};

    fn cards() -> Vec<CollectionCard> {
        let card = |name: &str, model: &str, columns: &[&str]| CollectionCard {
            name: name.into(),
            model: model.into(),
            description: String::new(),
            columns: columns
                .iter()
                .map(|column| (column.to_string(), "TEXT".to_string()))
                .collect(),
        };
        vec![
            card("tickets", "table", &["id", "status"]),
            card("flags", "kv", &[]),
        ]
    }

    fn decide(reply: &str) -> Option<Route> {
        route(&parse_chat(reply, &questions(&cards())).unwrap())
    }

    #[test]
    fn questions_about_data_continue_to_the_planner() {
        for path in [
            "data",
            "links",
            "structure",
            "setting",
            "waiting",
            "person",
            "read",
        ] {
            assert_eq!(decide(&format!(r#"{{"path":"{path}"}}"#)), None, "{path}");
        }
        assert_eq!(decide(r#"{"path":"run_everything"}"#), None);
        assert_eq!(decide("{}"), None);
    }

    #[test]
    fn a_doubtful_decision_continues_to_the_planner() {
        let mut decisions = parse_chat(r#"{"path":"other"}"#, &questions(&cards())).unwrap();
        assert!(route(&decisions).is_some());
        decisions.insert(
            "path",
            vec![Picked {
                option: "other".into(),
                sure: 0.45,
            }],
        );
        assert_eq!(route(&decisions), None);
    }

    #[test]
    fn an_unrelated_question_that_fits_a_collection_goes_to_the_planner() {
        let picked = |option: &str, sure| {
            vec![Picked {
                option: option.into(),
                sure,
            }]
        };
        let mut decisions = Decisions::from([
            ("path", picked("other", 1.0)),
            ("use", picked("tickets", 0.98)),
        ]);
        assert_eq!(route(&decisions), None);
        decisions.insert("use", picked("tickets", 0.4));
        assert_eq!(route(&decisions).unwrap().path, Path::Other);
    }

    #[test]
    fn fixed_replies_follow_the_language_and_never_echo_the_request() {
        let secret = decide(r#"{"path":"secret","language":"en"}"#).unwrap();
        assert!(fixed_reply(&secret).unwrap().contains("never shown"));
        let other = decide(r#"{"path":"other","language":"pt"}"#).unwrap();
        assert!(fixed_reply(&other).unwrap().contains("deste banco"));
        let unclear = decide(r#"{"path":"unclear","use":["tickets","hidden"]}"#).unwrap();
        assert_eq!(
            fixed_reply(&unclear).unwrap(),
            "What exactly do you mean? For example: tickets?"
        );
    }

    #[test]
    fn a_change_gets_the_pages_its_collections_need() {
        let change = decide(r#"{"path":"change","use":["flags"],"help":["maps"]}"#).unwrap();
        assert_eq!(fixed_reply(&change), None);
        let prompt = help_prompt(&change, &cards(), &["{\"rows\":[]}".to_string()]);
        for page in ["change_rows", "key_value", "maps"] {
            assert!(prompt.contains(ask_help::page(page)), "{page}");
        }
        assert!(prompt.contains("who decides"), "{prompt}");
        assert!(prompt.contains("flags (kv)"), "{prompt}");
        assert!(!prompt.contains("tickets"), "{prompt}");

        let how_to = decide(r#"{"path":"how_to","help":["queues"]}"#).unwrap();
        let prompt = help_prompt(&how_to, &cards(), &[]);
        assert!(prompt.contains(ask_help::page("queues")));
        assert!(prompt.contains("none picked"));
        assert!(!prompt.contains("{task}"));
    }

    #[test]
    fn only_a_first_answer_without_statements_needs_a_look() {
        let look = r#"{"look":["SELECT 1",2]}"#;
        assert_eq!(parse_look(look, true), Some(vec!["SELECT 1".to_string()]));
        assert_eq!(parse_look(look, false), Some(vec!["SELECT 1".to_string()]));
        let nothing = r#"{"answer":"It does not exist.","statements":[]}"#;
        assert_eq!(parse_look(nothing, true), Some(Vec::new()));
        assert_eq!(parse_look(nothing, false), None);
        let ready = r#"{"statements":["CREATE QUEUE q"]}"#;
        assert_eq!(parse_look(ready, true), None);
        assert_eq!(parse_look("no json", true), None);
    }

    #[test]
    fn rejected_statements_are_sent_back_once_with_the_parser_error() {
        let (answer, statements) =
            parse_help(r#"{"answer":" Two steps. ","statements":["CREATE QUEUE jobs","MAKE IT"]}"#)
                .unwrap();
        assert_eq!(answer, "Two steps.");
        let retry = correction(&statements).unwrap();
        assert!(retry.contains("MAKE IT ->"), "{retry}");
        assert!(!retry.contains("CREATE QUEUE"), "{retry}");
        assert_eq!(correction(&statements[..1]), None);
        assert!(parse_help("no json").is_err());
    }
}
