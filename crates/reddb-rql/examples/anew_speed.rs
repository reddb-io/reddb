//! Temporary: the time of two ways to look at the words of a statement.
use reddb_rql::known_functions::may_answer_anew;
use std::hint::black_box;
use std::time::Instant;

fn query_reads_changing_state(sql: &str) -> bool {
    const NAMES: &[&[u8]] = &[
        b"current_date",
        b"current_time",
        b"semantic_cache_",
        b"hypertable_",
        b"ts_adaptive_",
    ];
    const CALLS: &[&[u8]] = &[
        b"now",
        b"random",
        b"uuidv7",
        b"uuid_v7",
        b"gen_random_uuid",
        b"kv",
        b"ml_classify",
        b"ml_predict_proba",
        b"model_register",
        b"model_drop",
        b"list_models",
        b"show_models",
        b"list_hypertables",
        b"show_hypertables",
    ];
    let is_word = |byte: &u8| byte.is_ascii_alphanumeric() || *byte == b'_';
    let mut rest = sql.as_bytes();
    // One pass over the words, because every cache hit runs this.
    while let Some(start) = rest.iter().position(is_word) {
        let from_word = &rest[start..];
        let end = from_word.iter().position(|byte| !is_word(byte));
        let (word, after) = from_word.split_at(end.unwrap_or(from_word.len()));
        rest = after;
        let begins_with = |name: &&[u8]| {
            word.len() >= name.len() && word[..name.len()].eq_ignore_ascii_case(name)
        };
        // A space, also one that is not ASCII, or a comment can stand before
        // the parenthesis.
        if NAMES.iter().any(begins_with)
            || (CALLS.iter().any(|name| word.eq_ignore_ascii_case(name))
                && matches!(
                    after.trim_ascii_start().first(),
                    Some(b'(' | b'/' | b'-' | 0x0b | 0x80..)
                ))
        {
            return true;
        }
    }
    false
}

fn nanos(run: impl Fn(&str) -> bool, sql: &str) -> f64 {
    let rounds = 20_000_000 / sql.len();
    let start = Instant::now();
    for _ in 0..rounds {
        assert!(!black_box(run(black_box(sql))));
    }
    start.elapsed().as_nanos() as f64 / rounds as f64
}

fn main() {
    let mut long = String::from("SELECT id, name FROM orders WHERE status = 'open'");
    let mut n = 0;
    while long.len() < 2_000 {
        n += 1;
        long.push_str(&format!(
            " AND (region_{n} = $1 OR upper(city_{n}) LIKE 'a%')"
        ));
    }
    for (name, sql) in [
        (
            "key",
            "SELECT id, name, balance FROM accounts WHERE id = $1",
        ),
        (
            "aggregates",
            "SELECT region, COUNT(*), SUM(amount), AVG(amount), MIN(amount), MAX(amount) \
             FROM orders WHERE created_at >= $1 GROUP BY region ORDER BY region",
        ),
        ("long", long.as_str()),
    ] {
        let (mut old, mut new) = (Vec::new(), Vec::new());
        // One after the other, so that both see the same machine.
        for _ in 0..41 {
            old.push(nanos(query_reads_changing_state, sql));
            new.push(nanos(may_answer_anew, sql));
        }
        old.sort_by(f64::total_cmp);
        new.sort_by(f64::total_cmp);
        println!(
            "RESULT {name} chars={} old={:.0}ns new={:.0}ns ratio={:.2} best old={:.0} new={:.0}",
            sql.len(),
            old[20],
            new[20],
            new[20] / old[20],
            old[0],
            new[0]
        );
    }
}
