#![doc = "Protocol authority for connection-string parser, audit-safe sanitizers, RedWire frame layout and codec, handshake payloads, topology payloads, and replication wire contracts."]
#![allow(clippy::unwrap_used)]
#![allow(clippy::cast_possible_truncation)]

#[allow(unused_macros)]
macro_rules! bail_if {
    ($cond:expr, $err:expr $(,)?) => {
        if $cond {
            return Err($err);
        }
    };
}
pub(crate) use bail_if;

pub mod auth;
#[cfg(feature = "url-parse")]
pub mod conn_string;
pub mod edge_sync;
pub mod grpc_address;
pub mod jsonrpc;
#[cfg(feature = "url-parse")]
pub mod knowledge;
pub mod legacy;
pub mod moved;
pub mod postgres;
pub mod query_with_params;
pub mod redwire;
pub mod replication;
pub mod routing;
pub mod sanitizer;
pub mod sql_routing;
pub mod sync;
pub mod topology;

#[cfg(feature = "url-parse")]
pub use conn_string::{
    is_embedded_connection_uri, parse, parse_with_auth, parse_with_limits, ConnStringLimits,
    ConnectionAuth, ConnectionScheme, ConnectionSpec, ConnectionTarget, ParseError, ParseErrorKind,
    DEFAULT_PORT_GRPC, DEFAULT_PORT_GRPCS, DEFAULT_PORT_RED, DEFAULT_PORT_WS, DEFAULT_PORT_WSS,
    SUPPORTED_SCHEMES,
};
pub use grpc_address::{grpc_endpoint, grpc_max_message_bytes};
#[cfg(feature = "url-parse")]
pub use knowledge::*;
pub use moved::{
    build_moved_redirect_frame, decode_moved_redirect, encode_moved_redirect, MovedRedirect,
    MovedRedirectError, MOVED_CODE,
};
pub use redwire::{BuildError, FrameBuilder};
pub use sanitizer::{audit_safe_log_field, Boundary, EscapeError, EscapedFor, Tainted};
#[cfg(feature = "url-parse")]
pub use sanitizer::{ConnStringSanitizer, ParsedConnString, TaintedRef, TaintedTarget};
pub use topology::{
    decode_topology, encode_topology, Endpoint, ReplicaInfo, Topology, TopologyError,
    MAX_KNOWN_TOPOLOGY_VERSION, TOPOLOGY_HEADER_SIZE, TOPOLOGY_WIRE_VERSION_V1,
};
