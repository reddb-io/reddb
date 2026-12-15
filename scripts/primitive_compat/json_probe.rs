//! One hex-encoded input per line, so raw controls and malformed UTF-8 survive transport.
use primitive_compat::{hexadecimal, serde_json, utils::json::parse_json};
use std::io::{self, BufRead, Write};

fn main() -> io::Result<()> {
    let mut out = io::BufWriter::new(io::stdout().lock());
    for line in io::stdin().lock().lines() {
        let input = hexadecimal::decode(line?).expect("invalid test input framing");
        let legacy = std::str::from_utf8(&input)
            .ok()
            .and_then(|s| parse_json(s).ok())
            .map(|value| value.to_string());
        let api = serde_json::from_slice::<serde_json::Value>(&input)
            .ok()
            .map(|value| serde_json::to_string(&value).expect("serialize parsed JSON"));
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
