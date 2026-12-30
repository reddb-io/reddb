pub mod auth;
pub mod input_stream;
pub mod listener;
pub mod output_stream;
pub(crate) mod queue_stream;
pub mod queue_wait;
pub mod session;
pub(crate) mod stream_binary;

#[cfg(unix)]
pub use listener::start_redwire_unix_listener;
pub use listener::{
    start_redwire_listener, start_redwire_listener_on, start_redwire_tls_listener,
    start_redwire_tls_listener_on, RedWireConfig,
};

pub use reddb_wire::redwire::{
    decode_frame, encode_frame, validate_minor_version, validate_startup_magic, BuildError, Flags,
    Frame, FrameBuilder, FrameError, MessageKind, DEFAULT_REDWIRE_PORT, FRAME_HEADER_SIZE,
    MAX_FRAME_SIZE, MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
