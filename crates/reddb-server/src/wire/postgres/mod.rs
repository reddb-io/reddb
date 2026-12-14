//! PostgreSQL wire protocol compatibility layer (Phase 3.1 PG parity).
//!
//! Exposes a minimal subset of the PG v3 protocol so `psql`, JDBC drivers
//! (pgjdbc), node-postgres, pgAdmin, DBeaver, and friends can connect to
//! RedDB as if it were PostgreSQL.
//!
//! # Scope (Phase 3.1)
//!
//! * Startup negotiation for versions 3.0 and 3.2.
//! * Loopback trust, password, SCRAM-SHA-256 and SCRAM-SHA-256-PLUS authentication.
//! * Simple query protocol (`Q` frames): parse → execute → stream rows.
//! * Extended query protocol (`Parse` / `Bind` / `Describe` / `Execute` /
//!   `Close` / `Sync`), including prepared statements, portals,
//!   `ParameterDescription`, and row-limited `Execute` with
//!   `PortalSuspended`.
//! * Minimal row description using a small OID mapping table.
//! * ReadyForQuery + Command­Complete + ErrorResponse framing.
//! * TLS: `SSLRequest` is answered with `'S'` and the connection is
//!   upgraded via a rustls handshake when the listener carries TLS
//!   material, sharing the native wire's cert/key config
//!   (`PgWireConfig::tls`). Without TLS material `SSLRequest` is declined
//!   with `'N'` and the client continues in plaintext. A cleartext
//!   password is only challenged over an encrypted link or a loopback bind
//!   (see `authenticate_startup`).
//!
//! * Simple-query CSV COPY, forward SQL cursors, and autocommit notifications.
//!
//! Not in this phase (future 3.1.x):
//! * GSSAPI encryption.
//! * Function-call protocol.
//! * Extended-query COPY and COPY formats other than CSV.
//! * Transactional NOTIFY / LISTEN.

pub mod protocol;
pub mod server;
pub mod types;

mod arrays;
mod catalog_views;
mod copy_csv;
mod parameters;
mod replication;
mod returning;
mod scram;
mod session;
mod sql_session;

pub(crate) use catalog_views::pg_type_oid;
pub use protocol::{BackendMessage, FrontendMessage, PgWireError};
pub use server::{start_pg_wire_listener, start_pg_wire_listener_on, PgWireConfig};
pub use types::{value_to_pg_wire_bytes, PgOid};

#[cfg(test)]
mod release_tests;
