use std::io::{self, Write};

use crate::json::{Map, Value as JsonValue};

pub fn build_result_message(id: Option<&JsonValue>, result: JsonValue) -> String {
    crate::json!({
        "id": id.cloned().unwrap_or(JsonValue::Null),
        "jsonrpc": JsonValue::String("2.0".into()),
        "result": result,
    })
    .to_string_compact()
}

pub fn build_error_message(id: Option<&JsonValue>, code: i64, message: &str) -> String {
    let error =
        crate::json_map!({ "code": JsonValue::Integer(code), "message": message.to_string() });

    crate::json!({
        "error": JsonValue::Object(error),
        "id": id.cloned().unwrap_or(JsonValue::Null),
        "jsonrpc": JsonValue::String("2.0".into()),
    })
    .to_string_compact()
}

pub fn build_notification(method: &str, params: JsonValue) -> String {
    crate::json!({
        "jsonrpc": JsonValue::String("2.0".into()),
        "method": method.to_string(),
        "params": params,
    })
    .to_string_compact()
}

pub fn write_message(writer: &mut impl Write, message: &str) -> io::Result<()> {
    writer.write_all(message.as_bytes())?;
    writer.write_all(b"\n")?;
    writer.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_one_json_rpc_message_per_line() {
        let mut output = Vec::new();
        write_message(&mut output, &build_result_message(None, JsonValue::Null)).unwrap();
        assert_eq!(
            String::from_utf8(output).unwrap(),
            "{\"id\":null,\"jsonrpc\":\"2.0\",\"result\":null}\n"
        );
    }
}
