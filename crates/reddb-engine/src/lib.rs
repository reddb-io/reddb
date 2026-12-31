#![allow(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]
#![allow(
    clippy::type_complexity,
    clippy::should_implement_trait,
    clippy::new_without_default
)]

#[allow(unused_macros)]
macro_rules! bail_if {
    ($cond:expr, $err:expr $(,)?) => {
        if $cond {
            return Err($err);
        }
    };
}
pub(crate) use bail_if;

#[doc(hidden)]
pub mod catalog;
mod clock;
#[doc(hidden)]
pub mod execution;
#[doc(hidden)]
pub mod geo;
pub mod hlc;
pub mod query;
pub mod storage;
#[cfg(feature = "full")]
pub mod transaction;
pub use reddb_types::{json, serde_json};
