#![allow(clippy::unwrap_used)]

pub mod aes_gcm;
pub mod key;
pub mod os_random;
pub mod page_envelope;
pub mod vault;

pub mod params {
    pub const KEY_SIZE: usize = 32;
    pub const NONCE_SIZE: usize = 12;
    pub const TAG_SIZE: usize = 16;
    pub const PAGE_ENVELOPE_OVERHEAD: usize = NONCE_SIZE + TAG_SIZE;
    pub const AEAD_ALGORITHM: &str = "AES-256-GCM";
}

pub use key::parse_key;
pub use page_envelope::{decrypt_page, encrypt_page, PageEnvelopeError};
pub use params::{AEAD_ALGORITHM, KEY_SIZE, NONCE_SIZE, PAGE_ENVELOPE_OVERHEAD, TAG_SIZE};
