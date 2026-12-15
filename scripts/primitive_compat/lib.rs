//! Use the actual sources without compiling the rest of the database.
//! Build without cfg(test) so this checks the same paths that ship.
#[path = "../../crates/reddb-types/src/encoding/base64.rs"]
pub mod b64;
#[path = "../../crates/reddb-types/src/encoding/hex.rs"]
pub mod hexadecimal;
#[path = "../../crates/reddb-types/src/numeric.rs"]
pub mod numeric;
#[path = "../../crates/reddb-types/src/text.rs"]
pub mod text;

#[path = "../../crates/reddb-types/src/serde_json.rs"]
pub mod serde_json;
#[path = "../../crates/reddb-types/src/utils/mod.rs"]
pub mod utils;
