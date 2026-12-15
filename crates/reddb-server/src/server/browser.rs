//! Only the local collection handlers are linked into the embedded browser engine.
use crate::{json::Value as JsonValue, RedDBRuntime};
use reddb_types::Value;
use std::collections::BTreeMap;

mod header_escape_guard;
mod path_segment;
mod response;
mod rest;
use path_segment::percent_decode_path_segment;
use response::{json_error, json_response, HttpResponse};
pub(crate) use rest::request;
