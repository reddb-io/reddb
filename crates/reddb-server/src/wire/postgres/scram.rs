use super::protocol::{read_frame, write_frame, BackendMessage, FrontendMessage, PgWireError};
use super::server::PgAuthContext;
use crate::auth::{
    scram::{self, ScramVerifier},
    AuthStore, UserId,
};
use crate::crypto::{const_time::constant_time_eq, os_random};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::sync::{Arc, OnceLock};
use tokio::io::{AsyncRead, AsyncWrite};

/// RFC 5929 tls-server-end-point uses the leaf certificate's signature hash.
/// Only advertise PLUS when the binding for the actual certificate is known.
pub(super) fn certificate_binding(der: &[u8]) -> Option<Vec<u8>> {
    use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};
    use x509_parser::{parse_x509_certificate, signature_algorithm::SignatureAlgorithm};
    let (_, cert) = parse_x509_certificate(der).ok()?;
    let mut oid = cert.signature_algorithm.algorithm.to_id_string();
    if oid == "1.2.840.113549.1.1.10" {
        let SignatureAlgorithm::RSASSA_PSS(params) =
            SignatureAlgorithm::try_from(&cert.signature_algorithm).ok()?
        else {
            return None;
        };
        oid = params.hash_algorithm_oid().to_id_string();
    }
    match oid.as_str() {
        // SHA-1 and MD5 signatures use SHA-256 for channel binding.
        "1.2.840.113549.1.1.4"
        | "1.2.840.113549.1.1.5"
        | "1.3.14.3.2.26"
        | "1.2.840.10045.4.1"
        | "2.16.840.1.101.3.4.2.1"
        | "1.2.840.113549.1.1.11"
        | "1.2.840.10045.4.3.2" => Some(Sha256::digest(der).to_vec()),
        "1.2.840.113549.1.1.12" | "1.2.840.10045.4.3.3" | "2.16.840.1.101.3.4.2.2" => {
            Some(Sha384::digest(der).to_vec())
        }
        "1.2.840.113549.1.1.13" | "1.2.840.10045.4.3.4" | "2.16.840.1.101.3.4.2.3" => {
            Some(Sha512::digest(der).to_vec())
        }
        "1.2.840.113549.1.1.14" | "1.2.840.10045.4.3.1" | "2.16.840.1.101.3.4.2.4" => {
            Some(Sha224::digest(der).to_vec())
        }
        _ => None,
    }
}

fn random_secret() -> Result<[u8; 32], String> {
    let mut bytes = [0u8; 32];
    os_random::fill_bytes(&mut bytes)?;
    Ok(bytes)
}

// Use a consistent salt for unknown accounts during this server lifetime.
fn dummy_verifier(id: &UserId) -> Result<ScramVerifier, PgWireError> {
    static SECRET: OnceLock<Result<[u8; 32], String>> = OnceLock::new();
    let secret = SECRET
        .get_or_init(random_secret)
        .as_ref()
        .map_err(|e| PgWireError::Io(std::io::Error::other(e.clone())))?;
    let salt = scram::hmac_sha256(
        secret,
        format!("{}\0{}", id.tenant.as_deref().unwrap_or(""), id.username).as_bytes(),
    );
    Ok(ScramVerifier {
        salt: salt[..16].to_vec(),
        iter: scram::DEFAULT_ITER,
        stored_key: [0; 32],
        server_key: [0; 32],
    })
}

async fn response<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Option<Vec<u8>>, PgWireError> {
    let frame = crate::wire::admission::with_handshake_deadline(read_frame(stream)).await??;
    match frame {
        FrontendMessage::PasswordMessage(data) if data.len() <= 8192 => Ok(Some(data)),
        _ => Ok(None),
    }
}

async fn proof<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    verifier: &ScramVerifier,
    binding: Option<&[u8]>,
) -> Result<Option<String>, PgWireError> {
    write_frame(
        stream,
        &BackendMessage::AuthenticationSasl {
            channel_binding: binding.is_some(),
        },
    )
    .await?;
    let Some(initial) = response(stream).await? else {
        return Ok(None);
    };
    let Some(end) = initial.iter().position(|&b| b == 0) else {
        return Ok(None);
    };
    let plus = match &initial[..end] {
        b"SCRAM-SHA-256" => false,
        b"SCRAM-SHA-256-PLUS" if binding.is_some() => true,
        _ => return Ok(None),
    };
    let Some(length) = initial.get(end + 1..end + 5) else {
        return Ok(None);
    };
    let length = i32::from_be_bytes(length.try_into().expect("four length bytes"));
    let first = &initial[end + 5..];
    let deferred;
    let first = if length == -1 && first.is_empty() {
        write_frame(
            stream,
            &BackendMessage::AuthenticationSaslContinue(String::new()),
        )
        .await?;
        let Some(bytes) = response(stream).await? else {
            return Ok(None);
        };
        deferred = bytes;
        deferred.as_slice()
    } else if usize::try_from(length).ok() == Some(first.len()) {
        first
    } else {
        return Ok(None);
    };
    let Ok(first) = std::str::from_utf8(first) else {
        return Ok(None);
    };
    let Some((flag, bare)) = first.split_once(",,") else {
        return Ok(None);
    };
    match flag {
        "n" if !plus => (),
        "y" if !plus && binding.is_none() => (),
        "p=tls-server-end-point" if plus => (),
        _ => return Ok(None),
    }
    let mut attrs = bare.split(',');
    if !attrs.next().is_some_and(|v| v.starts_with("n=")) {
        return Ok(None);
    }
    let Some(client_nonce) = attrs.next().and_then(|v| v.strip_prefix("r=")) else {
        return Ok(None);
    };
    if client_nonce.is_empty() || !client_nonce.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Ok(None);
    }
    let random = random_secret().map_err(|e| PgWireError::Io(std::io::Error::other(e)))?;
    let nonce = format!("{client_nonce}{}", STANDARD.encode(random));
    let challenge = format!(
        "r={nonce},s={},i={}",
        STANDARD.encode(&verifier.salt),
        verifier.iter
    );
    write_frame(
        stream,
        &BackendMessage::AuthenticationSaslContinue(challenge.clone()),
    )
    .await?;
    let Some(final_bytes) = response(stream).await? else {
        return Ok(None);
    };
    let Ok(final_message) = std::str::from_utf8(&final_bytes) else {
        return Ok(None);
    };
    let Some((without_proof, encoded)) = final_message.rsplit_once(",p=") else {
        return Ok(None);
    };
    let mut attrs = without_proof.split(',');
    let Some(channel) = attrs
        .next()
        .and_then(|v| v.strip_prefix("c="))
        .and_then(|s| STANDARD.decode(s).ok())
    else {
        return Ok(None);
    };
    let mut expected = format!("{flag},,").into_bytes();
    if plus {
        expected.extend_from_slice(binding.expect("PLUS requires TLS binding"));
    }
    if !constant_time_eq(&channel, &expected)
        || attrs.next().and_then(|v| v.strip_prefix("r=")) != Some(nonce.as_str())
    {
        return Ok(None);
    }
    let Ok(proof) = STANDARD.decode(encoded) else {
        return Ok(None);
    };
    let transcript = scram::auth_message(bare, &challenge, without_proof);
    if !scram::verify_client_proof(verifier, &transcript, &proof) {
        return Ok(None);
    }
    Ok(Some(format!(
        "v={}",
        STANDARD.encode(scram::server_signature(&verifier.server_key, &transcript))
    )))
}

pub(super) async fn authenticate<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    store: &Arc<AuthStore>,
    id: UserId,
    binding: Option<&[u8]>,
    source: Option<std::net::IpAddr>,
) -> Result<Option<PgAuthContext>, PgWireError> {
    let stored = store.lookup_scram_verifier(&id);
    let dummy = dummy_verifier(&id)?;
    let signature = proof(stream, stored.as_ref().unwrap_or(&dummy), binding).await?;
    let proven = signature.as_ref().and(stored.as_ref());
    let finished = store.finish_pg_scram(&id, proven);
    store.record_login_outcome(id.tenant.as_deref(), &id.username, source, &finished);
    let Ok((role, lease)) = finished else {
        super::server::send_error(stream, "28P01", "password authentication failed").await?;
        return Ok(None);
    };
    write_frame(
        stream,
        &BackendMessage::AuthenticationSaslFinal(signature.expect("verified proof")),
    )
    .await?;
    Ok(Some(PgAuthContext {
        username: id.username,
        role,
        tenant: id.tenant,
        _lease: lease,
    }))
}
