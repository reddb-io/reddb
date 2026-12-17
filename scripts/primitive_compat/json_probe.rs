//! One hex-encoded input per line, so raw controls and malformed UTF-8 survive transport.
use primitive_compat::{hexadecimal, serde_json, utils::json::parse_json};
use std::io::{self, BufRead, Write};

#[allow(dead_code)]
#[path = "../../crates/reddb-wire/src/query_with_params.rs"]
mod wire;

fn main() -> io::Result<()> {
    let redwire = std::env::args().nth(1).as_deref() == Some("--redwire");
    let mut out = io::BufWriter::new(io::stdout().lock());
    for line in io::stdin().lock().lines() {
        let input = hexadecimal::decode(line?).expect("invalid test input framing");
        if redwire {
            let (sql, params) = wire::decode_query_with_params(&input).unwrap();
            assert_eq!(sql, "SELECT $1");
            let [wire::ParamValue::Json(bytes)] = params.as_slice() else {
                panic!("expected one JSON parameter");
            };
            out.write_all(&serde_json::canonicalize_v1(bytes).unwrap())?;
            out.write_all(b"\n")?;
            continue;
        }
        let legacy = std::str::from_utf8(&input)
            .ok()
            .and_then(|s| parse_json(s).ok())
            .map(|value| value.to_string());
        let api = serde_json::from_slice::<serde_json::Value>(&input)
            .ok()
            .map(|value| serde_json::to_string(&value).expect("serialize parsed JSON"));
        assert_eq!(legacy, api, "different bytes for {input:?}");
        if let Some(json) = &api {
            assert_eq!(
                serde_json::canonicalize_v1(json.as_bytes()).unwrap(),
                json.as_bytes()
            );
        }
        // Empty fields signal rejection. Even the empty JSON string encodes to two bytes.
        writeln!(
            out,
            "{}\t{}",
            legacy.unwrap_or_default(),
            api.unwrap_or_default()
        )?;
    }
    out.flush()
}
