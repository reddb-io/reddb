"""show.py text: clients see the text of an internal error.  show.py slow: and no read is answered on the network thread, as before the disk was left to others."""
import sys
def change(path, old, new):
    text = open(path).read(); assert text.count(old) == 1, old; open(path, "w").write(text.replace(old, new))
if sys.argv[1] == "text":
    change("crates/reddb-server/src/api.rs", """RedDBError::Internal(_) => "internal error; see the server log".to_string(),""", """RedDBError::Internal(text) => format!("SHOWN {text}"),""")
else:
    change("crates/reddb-server/src/wire/redwire/session.rs", """) -> Option<QueryResponse> {
    match frame.kind {
        MessageKind::Query => {
            let sql = std::str::from_utf8(&frame.payload).ok()?;""", """) -> Option<QueryResponse> {
    if frame.correlation_id > 0 {
        return None;
    }
    match frame.kind {
        MessageKind::Query => {
            let sql = std::str::from_utf8(&frame.payload).ok()?;""")
