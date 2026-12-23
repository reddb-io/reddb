use reddb_server::{auth::store::AuthStore, RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use serde_json::json;
use std::{
    collections::hash_map::DefaultHasher,
    env,
    hash::{Hash, Hasher},
    path::Path,
    sync::Arc,
};

fn open(profile: &str, path: &Path) -> RedDBRuntime {
    let opts = RedDBOptions::persistent(path);
    let opts = match profile {
        "embedded" => opts,
        "paged" => opts
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .unwrap(),
        _ => panic!("unknown profile {profile}"),
    };
    RedDBRuntime::with_options(opts).expect("open audit database")
}

fn values(db: &RedDBRuntime) -> Vec<Value> {
    db.execute_query("SELECT v FROM items")
        .expect("scan audit table")
        .result
        .records
        .into_iter()
        .map(|r| r.get("v").expect("stored column").clone())
        .collect()
}

#[path = "native_type_disk_audit/vector.rs"]
mod vector;
use vector::vector_inputs;

fn main() {
    let args: Vec<_> = env::args().skip(1).collect();
    let [action, profile, kind, arm, sample, count, filename, extra @ ..] = args.as_slice() else {
        panic!(
            "write|verify PROFILE TYPE native|text|phc SAMPLE ROWS DATABASE [VECTOR_CARDINALITY]"
        );
    };
    assert!(extra.is_empty() || (extra.len() == 1 && kind == "VECTOR"));
    let cardinality = extra
        .first()
        .map(|s| s.parse::<usize>().expect("vector cardinality"));
    let path = Path::new(filename);
    let n: usize = count.parse().expect("row count");
    assert!(n > 0);
    if action == "write" {
        assert!(!path.exists());
    } else {
        assert!(path.is_file());
    }
    let db = open(profile, path);
    if action == "write" {
        let decl = if arm != "native" {
            "TEXT".into()
        } else {
            match kind.as_str() {
                "ENUM" => "ENUM('pending','running')".into(),
                "VECTOR" => format!(
                    "VECTOR({})",
                    serde_json::from_str::<Vec<f32>>(sample).unwrap().len()
                ),
                k => k.to_string(),
            }
        };
        db.execute_query(&format!("CREATE TABLE items (v {decl})"))
            .expect("declare column");
        if arm == "native" && kind == "SECRET" {
            let auth = Arc::new(AuthStore::new(Default::default()));
            auth.ensure_vault_secret_key();
            db.set_auth_store(auth);
        }
        let mut inputs = Vec::new();
        let quoted = format!("'{}'", sample.replace('\'', "''"));
        let expression = match (arm.as_str(), kind.as_str()) {
            ("native" | "text", "VECTOR") if cardinality.is_some() => {
                inputs = vector_inputs(sample, arm, n, cardinality.expect("cardinality supplied"));
                String::new()
            }
            ("phc", "PASSWORD") => {
                // Use the very same salted hashes produced by the native writer.
                let source = open(
                    profile,
                    &path
                        .parent()
                        .unwrap()
                        .parent()
                        .unwrap()
                        .join("native/data.rdb"),
                );
                inputs = values(&source)
                    .into_iter()
                    .map(|v| match v {
                        Value::Password(s) if s.starts_with("$argon2id$") => Value::text(s),
                        _ => panic!("expected a persisted Argon2id hash"),
                    })
                    .collect();
                assert_eq!(inputs.len(), n);
                String::new()
            }
            ("native", "PASSWORD") => format!("PASSWORD({quoted})"),
            ("native", "VECTOR") => {
                inputs = vec![Value::Vector(serde_json::from_str(sample).unwrap()); n];
                String::new()
            }
            ("native", "ARRAY") => {
                let items: Vec<i64> = serde_json::from_str(sample).unwrap();
                inputs = vec![Value::Array(items.into_iter().map(Value::Integer).collect()); n];
                String::new()
            }
            ("native", "JSON") => sample.clone(),
            ("native" | "text", _) => quoted,
            _ => panic!("unknown arm {arm}"),
        };
        for start in (0..n).step_by(256) {
            let end = n.min(start + 256);
            let rows = (0..end - start)
                .map(|offset| {
                    if inputs.is_empty() {
                        format!("({expression})")
                    } else {
                        format!("(${})", offset + 1)
                    }
                })
                .collect::<Vec<_>>()
                .join(",");
            db.execute_query_with_params(
                &format!("INSERT INTO items (v) VALUES {rows}"),
                if inputs.is_empty() {
                    &[]
                } else {
                    &inputs[start..end]
                },
            )
            .expect("insert audit batch");
        }
        db.checkpoint().expect("checkpoint");
    } else {
        assert_eq!(action, "verify");
    }
    let items = values(&db);
    assert_eq!(items.len(), n);
    let ty = items[0].data_type();
    assert!(items.iter().all(|v| !v.is_null() && v.data_type() == ty));
    if arm == "text" && cardinality.is_none() {
        assert!(items.iter().all(|v| v.as_text() == Some(sample)));
    }
    let mut bytes: Vec<_> = items.iter().map(Value::to_bytes).collect();
    bytes.sort_unstable();
    let mut digest = DefaultHasher::new();
    bytes.hash(&mut digest);
    let distinct = 1 + bytes.windows(2).filter(|p| p[0] != p[1]).count();
    if let Some(count) = cardinality {
        assert_eq!(distinct, count);
    }
    if arm == "native" && matches!(kind.as_str(), "PASSWORD" | "SECRET") {
        assert_eq!(distinct, n);
    }
    let ty = format!("{ty:?}");
    let fingerprint = format!("{:016x}", digest.finish());
    println!(
        "{}",
        json!({"rows":n,"type":ty,"fingerprint":fingerprint,"distinct":distinct,"portable_field_bytes":bytes.iter().map(Vec::len).sum::<usize>()})
    );
}
