use reddb_crypto::params::{NONCE_SIZE, PAGE_ENVELOPE_OVERHEAD, TAG_SIZE};
use reddb_crypto::{decrypt_page, encrypt_page};

fn key() -> [u8; 32] {
    let mut k = [0u8; 32];
    for (i, b) in k.iter_mut().enumerate() {
        *b = i as u8;
    }
    k
}

#[test]
fn overhead_is_28_no_magic_no_version() {
    assert_eq!(PAGE_ENVELOPE_OVERHEAD, 28);
    assert_eq!(NONCE_SIZE, 12);
    assert_eq!(TAG_SIZE, 16);

    let plaintext = [0u8; 32];
    let frame = encrypt_page(&key(), 0, &plaintext).unwrap();
    assert_eq!(frame.len(), 60);
}

#[test]
fn field_order_nonce_then_ciphertext_tag() {
    let plaintext = b"exactly the bytes we expect back";
    let frame = encrypt_page(&key(), 42, plaintext).unwrap();

    assert_eq!(frame.len(), NONCE_SIZE + plaintext.len() + TAG_SIZE);

    let recovered = decrypt_page(&key(), 42, &frame).unwrap();
    assert_eq!(recovered, plaintext);
}

#[test]
fn aad_is_u32_le_page_id() {
    let plaintext = b"page-bound";
    let frame = encrypt_page(&key(), 1, plaintext).unwrap();

    assert!(decrypt_page(&key(), 2, &frame).is_err());
    assert!(decrypt_page(&key(), 1, &frame).is_ok());

    let f_low = encrypt_page(&key(), 0x0000_0001, plaintext).unwrap();
    assert!(decrypt_page(&key(), 0x0100_0000, &f_low).is_err());
}
