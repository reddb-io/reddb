pub(crate) mod adaptive_buf;
pub(crate) mod admission;
pub mod listener;
pub mod postgres;
pub mod protocol;
pub(crate) mod query_direct;
pub(crate) mod read_ahead;
pub mod redwire;
pub mod tls;

#[cfg(test)]
mod closed_client_tests;

pub use postgres::{start_pg_wire_listener, start_pg_wire_listener_on, PgWireConfig};
#[cfg(unix)]
pub use redwire::start_redwire_unix_listener;
pub use redwire::{
    start_redwire_listener, start_redwire_listener_on, start_redwire_tls_listener,
    start_redwire_tls_listener_on, RedWireConfig, REDWIRE_MAGIC,
};
pub use tls::WireTlsConfig;
