//! `VECTOR SEARCH v SIMILAR TO $1` finds the same vectors as the same search
//! with its values in the text (B-766).
use reddb_server::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use reddb_server::storage::query::UnifiedRecord;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

// As in a downstream crate, name every public field from v1.62.24. An
// additional required field would prevent this code from compiling.
#[test]
fn a_vector_query_literal_does_not_need_parameter_state() {
    use reddb_rql::ast::{VectorQuery, VectorSearchMode, VectorSource};
    let search = VectorQuery {
        mode: VectorSearchMode::Exact,
        alias: None,
        collection: "v".into(),
        query_vector: VectorSource::Literal(vec![1.0]),
        k: 10,
        filter: None,
        metric: None,
        include_vectors: false,
        include_metadata: true,
        threshold: None,
    };
    let expected = VectorQuery::new("v", VectorSource::Literal(vec![1.0]));
    assert_eq!(format!("{search:?}"), format!("{expected:?}"));
}

struct Random(u64);

impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }

    fn vector(&mut self) -> Vec<f32> {
        (0..8)
            .map(|_| self.below(2001) as f32 / 1000.0 - 1.0)
            .collect()
    }
}

fn text(vector: &[f32]) -> String {
    let numbers: Vec<String> = vector.iter().map(|n| format!("{n}")).collect();
    format!("[{}]", numbers.join(", "))
}

fn open(path: &std::path::Path) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("open");
    runtime
        .execute_query("CREATE VECTOR v DIM 8 METRIC cosine")
        .unwrap();
    let mut random = Random(0x9E37_79B9_7F4A_7C15);
    for i in 0..300 {
        let vector = text(&random.vector());
        runtime
            .execute_query(&format!(
                "INSERT INTO v VECTOR (embedding, content, metadata) VALUES \
                 ({vector}, 'c{i}', '{{\"kind\":\"k{}\",\"n\":{},\"score\":{}.5,\"live\":{}}}')",
                i % 7,
                i % 40,
                i % 9,
                i % 2 == 0
            ))
            .unwrap();
    }
    runtime
}

fn found(result: reddb_server::runtime::RuntimeQueryResult) -> Vec<String> {
    found_records(&result.result.records)
}

fn found_records(records: &[UnifiedRecord]) -> Vec<String> {
    records
        .iter()
        .map(|record| format!("{:?} {:?}", record.get("content"), record.get("score")))
        .collect()
}

#[test]
fn a_search_with_parameters_finds_the_same_vectors() {
    let folder = tempfile::tempdir().unwrap();
    let runtime = open(&folder.path().join("data.rdb"));
    let mut random = Random(77);
    let mut with_results = 0;
    for _ in 0..400 {
        let vector = random.vector();
        let kind = format!("k{}", random.below(8));
        let (n, m) = (random.below(45) as i64, random.below(45) as i64);
        let score = random.below(20) as f64 / 2.0;
        let limit = 1 + random.below(12) as i64;
        let mode = ["", " MODE EXACT", " MODE APPROXIMATE"][random.below(3) as usize];
        // The numbers of the parameters follow the list of values below.
        let (condition, written) = [
            (String::new(), String::new()),
            (" WHERE kind = $3".into(), format!(" WHERE kind = '{kind}'")),
            (
                " WHERE kind <> $3 AND n < $4".into(),
                format!(" WHERE kind <> '{kind}' AND n < {n}"),
            ),
            (
                " WHERE (n IN ($4, 3, $5) OR score >= $6) AND kind CONTAINS $3".into(),
                format!(
                    " WHERE (n IN ({n}, 3, {m}) OR score >= {score:?}) AND kind CONTAINS '{kind}'"
                ),
            ),
            (
                " WHERE score = $6 OR live = $7 AND n NOT IN ($4, $5)".into(),
                format!(" WHERE score = {score:?} OR live = true AND n NOT IN ({n}, {m})"),
            ),
        ][random.below(5) as usize]
            .clone();
        let values = [
            Value::Vector(vector.clone()),
            Value::Integer(limit),
            Value::text(kind),
            Value::Integer(n),
            Value::Integer(m),
            Value::Float(score),
            Value::Boolean(true),
        ];
        // Give only the values that this search uses, numbered from 1.
        let mut sql = format!("VECTOR SEARCH v SIMILAR TO $1{condition}{mode} LIMIT $2");
        let mut params = Vec::new();
        for (i, value) in values.iter().enumerate() {
            let name = format!("${}", i + 1);
            if sql.contains(&name) {
                params.push(value.clone());
                sql = sql.replace(&name, &format!("#{}", params.len()));
            }
        }
        let sql = sql.replace('#', "$");
        let same = format!(
            "VECTOR SEARCH v SIMILAR TO {}{written}{mode} LIMIT {limit}",
            text(&vector)
        );
        let expected = found(runtime.execute_query(&same).expect(&same));
        let got = found(
            runtime
                .execute_query_with_params(&sql, &params)
                .expect(&sql),
        );
        assert_eq!(got, expected, "{sql} against {same}");
        with_results += usize::from(!got.is_empty());
    }
    assert!(
        with_results > 250,
        "too many searches without a result: {with_results}"
    );
}

#[test]
fn an_answer_belongs_to_its_values() {
    let folder = tempfile::tempdir().unwrap();
    let runtime = open(&folder.path().join("data.rdb"));
    let mut random = Random(5);
    let sql = "VECTOR SEARCH v SIMILAR TO $1 LIMIT 1";
    let mut seen = std::collections::BTreeSet::new();
    let searches: Vec<Vec<f32>> = (0..20).map(|_| random.vector()).collect();
    let registry = PreparedRegistry::new();
    let prepared = registry.prepare(&runtime, sql).expect(sql);
    for _ in 0..3 {
        for vector in &searches {
            let params = [Value::Vector(vector.clone())];
            let got = found(runtime.execute_query_with_params(sql, &params).unwrap());
            let same = format!("VECTOR SEARCH v SIMILAR TO {} LIMIT 1", text(vector));
            assert_eq!(got, found(runtime.execute_query(&same).unwrap()));
            let values = vec![ParamValue::Vector(vector.clone())];
            let again = QueryRequestExecutor::new(&runtime, &registry)
                .execute(QueryRequest::prepared(prepared.id, values))
                .expect(sql);
            assert_eq!(again.result.records.len(), 1);
            assert_eq!(found_records(&again.result.records), got);
            seen.extend(got);
        }
    }
    assert!(
        seen.len() > 10,
        "the same text must not give the same answer: {seen:?}"
    );
}

#[test]
fn wrong_or_missing_values_are_refused() {
    let folder = tempfile::tempdir().unwrap();
    let runtime = open(&folder.path().join("data.rdb"));
    let search = "VECTOR SEARCH v SIMILAR TO $1";
    for (sql, params, message) in [
        (
            search,
            vec![Value::Vector(vec![1.0; 7])],
            "expected 8, got 7",
        ),
        (search, vec![Value::Vector(Vec::new())], "expected 8, got 0"),
        (search, vec![Value::Null], "must be a vector (got null)"),
        (
            search,
            vec![Value::text("near")],
            "must be a vector (got text)",
        ),
        (search, vec![], "expects 1, got 0"),
    ] {
        let error = runtime
            .execute_query_with_params(sql, &params)
            .expect_err(sql)
            .to_string();
        assert!(error.contains(message), "{sql} {params:?}: {error}");
    }
    // JSON clients can write a count as `2.0`.
    let two = "VECTOR SEARCH v SIMILAR TO [1, 0, 0, 0, 0, 0, 0, 0] LIMIT $1";
    let found = runtime
        .execute_query_with_params(two, &[Value::Float(2.0)])
        .expect(two);
    assert_eq!(found.result.records.len(), 2);
    // Without values the places are empty, and must not find every vector.
    for sql in [
        search,
        "VECTOR SEARCH v SIMILAR TO [1, 0, 0, 0, 0, 0, 0, 0] WHERE kind <> $1",
        "VECTOR SEARCH v SIMILAR TO [1, 0, 0, 0, 0, 0, 0, 0] LIMIT $1",
    ] {
        let error = runtime.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains("expects 1, got 0"), "{sql}: {error}");
    }
}
