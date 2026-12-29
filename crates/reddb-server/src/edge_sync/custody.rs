//! Ed25519 custody receipt signing and eviction trust policy (ADR 0089).
//!
//! Cloud receivers and explicitly allowlisted redundant gateways sign
//! [`CustodyReceiptPayload::canonical_signing_bytes`] with Ed25519. Devices
//! verify receipts through [`CustodyTrustPolicy::verify_for_eviction`] before
//! persisting a receipt floor or reclaiming local [`reddb_file::edge_journal::EdgeJournal`]
//! segments.
//!
//! Security invariants:
//! - Cloud custody is the default (`allow_gateway_custody == false`).
//! - Redundant-gateway custody requires explicit opt-in, a key in the
//!   gateway-tier allowlist, AND `durable_replica_count >= 2`.
//! - Cloud keys and gateway keys live in separate allowlists so neither tier
//!   can forge receipts for the other.
//! - Forwarding mesh peers hold no trusted key and can never authorize
//!   eviction.

use std::collections::BTreeMap;
use std::fmt;

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use reddb_wire::edge_sync::{
    CustodyReceipt, CustodyReceiptPayload, CustodyTier, EdgeSyncError, StreamIdentity,
    EDGE_ID_LEN_MAX, EDGE_SYNC_PROTOCOL_VERSION,
};

/// Exact raw byte length of an Ed25519 signature.
pub const ED25519_SIGNATURE_BYTES: usize = 64;

const _: () = {
    assert!(ED25519_SIGNATURE_BYTES == 64);
};

/// Errors produced while constructing custody authorities, signing receipts,
/// or verifying receipts against a device's eviction trust policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeCustodyError {
    Wire(EdgeSyncError),
    StreamMismatch {
        expected: StreamIdentity,
        received: StreamIdentity,
    },
    StaleGeneration {
        expected: u64,
        received: u64,
    },
    TierNotAuthorizedForEviction {
        custody_tier: CustodyTier,
    },
    UntrustedKey {
        custody_tier: CustodyTier,
        key_id: String,
    },
    MalformedSignature {
        size_bytes: usize,
    },
    InvalidSignature {
        key_id: String,
    },
}

impl fmt::Display for EdgeCustodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wire(err) => write!(f, "edge custody wire validation error: {err}"),
            Self::StreamMismatch { expected, received } => write!(
                f,
                "custody receipt stream mismatch: expected {}/{}/{}, got {}/{}/{}",
                expected.tenant,
                expected.device,
                expected.stream,
                received.tenant,
                received.device,
                received.stream
            ),
            Self::StaleGeneration { expected, received } => write!(
                f,
                "custody receipt generation {received} does not match expected generation \
                 {expected}"
            ),
            Self::TierNotAuthorizedForEviction { custody_tier } => write!(
                f,
                "custody tier {custody_tier:?} is not authorized for local eviction under \
                 current trust policy"
            ),
            Self::UntrustedKey {
                custody_tier,
                key_id,
            } => write!(
                f,
                "untrusted key `{key_id}` for custody tier {custody_tier:?}"
            ),
            Self::MalformedSignature { size_bytes } => write!(
                f,
                "malformed Ed25519 custody signature length {size_bytes} (expected \
                 {ED25519_SIGNATURE_BYTES})"
            ),
            Self::InvalidSignature { key_id } => write!(
                f,
                "Ed25519 signature verification failed for custody key `{key_id}`"
            ),
        }
    }
}

impl std::error::Error for EdgeCustodyError {}

impl From<EdgeSyncError> for EdgeCustodyError {
    fn from(err: EdgeSyncError) -> Self {
        Self::Wire(err)
    }
}

/// Validate a non-empty bounded edge identifier without control characters.
pub(crate) fn validate_edge_identifier(
    field: &'static str,
    value: &str,
) -> Result<(), EdgeSyncError> {
    if value.is_empty() {
        return Err(EdgeSyncError::InvalidIdentifier {
            field,
            reason: "must not be empty",
        });
    }
    if value.len() > EDGE_ID_LEN_MAX {
        return Err(EdgeSyncError::InvalidIdentifier {
            field,
            reason: "exceeds max length",
        });
    }
    if value.chars().any(char::is_control) {
        return Err(EdgeSyncError::InvalidIdentifier {
            field,
            reason: "must not contain control characters",
        });
    }
    Ok(())
}

/// Ed25519 signing authority held by a cloud receiver or redundant gateway.
pub struct CustodyAuthority {
    authority_id: String,
    key_id: String,
    custody_tier: CustodyTier,
    signing_key: SigningKey,
}

impl fmt::Debug for CustodyAuthority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CustodyAuthority")
            .field("authority_id", &self.authority_id)
            .field("key_id", &self.key_id)
            .field("custody_tier", &self.custody_tier)
            .field("verifying_key", &self.signing_key.verifying_key())
            .finish()
    }
}

impl CustodyAuthority {
    /// Construct a validated [`CustodyAuthority`] from an Ed25519 [`SigningKey`].
    pub fn new(
        authority_id: impl Into<String>,
        key_id: impl Into<String>,
        custody_tier: CustodyTier,
        signing_key: SigningKey,
    ) -> Result<Self, EdgeCustodyError> {
        let authority_id = authority_id.into();
        let key_id = key_id.into();
        validate_edge_identifier("authority_id", &authority_id)?;
        validate_edge_identifier("key_id", &key_id)?;
        Ok(Self {
            authority_id,
            key_id,
            custody_tier,
            signing_key,
        })
    }

    /// Construct a validated [`CustodyAuthority`] from a 32-byte Ed25519 seed.
    pub fn from_seed(
        authority_id: impl Into<String>,
        key_id: impl Into<String>,
        custody_tier: CustodyTier,
        seed: [u8; 32],
    ) -> Result<Self, EdgeCustodyError> {
        Self::new(
            authority_id,
            key_id,
            custody_tier,
            SigningKey::from_bytes(&seed),
        )
    }

    /// Return the configured authority identifier.
    pub fn authority_id(&self) -> &str {
        &self.authority_id
    }

    /// Return the configured signing key identifier.
    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    /// Return the custody tier of receipts minted by this authority.
    pub const fn custody_tier(&self) -> CustodyTier {
        self.custody_tier
    }

    /// Return the Ed25519 public verifying key corresponding to this authority.
    pub fn verifying_key(&self) -> VerifyingKey {
        self.signing_key.verifying_key()
    }

    /// Build, validate, and Ed25519-sign a [`CustodyReceipt`].
    ///
    /// Enforces `durable_replica_count >= 2` for [`CustodyTier::RedundantGateway`]
    /// and `durable_replica_count >= 1` for [`CustodyTier::Cloud`].
    pub fn sign_receipt(
        &self,
        stream: StreamIdentity,
        contiguous_seq: u64,
        durable_replica_count: u16,
        issued_at_ms: u64,
    ) -> Result<CustodyReceipt, EdgeCustodyError> {
        let payload = CustodyReceiptPayload {
            protocol_version: EDGE_SYNC_PROTOCOL_VERSION,
            custody_tier: self.custody_tier,
            authority_id: self.authority_id.clone(),
            key_id: self.key_id.clone(),
            stream,
            contiguous_seq,
            durable_replica_count,
            issued_at_ms,
        };
        let signing_bytes = payload.canonical_signing_bytes()?;
        assert!(
            payload.durable_replica_count >= payload.custody_tier.min_durable_replica_count(),
            "invariant: validated custody receipt satisfies tier replica minimum"
        );
        let signature = self.signing_key.sign(&signing_bytes).to_bytes().to_vec();
        assert_eq!(
            signature.len(),
            ED25519_SIGNATURE_BYTES,
            "invariant: Ed25519 signature is exactly 64 bytes"
        );
        let receipt = CustodyReceipt::new(payload, signature)?;
        Ok(receipt)
    }
}

/// Trust policy used by devices (and gateways draining to cloud) to decide
/// whether a [`CustodyReceipt`] cryptographically and structurally authorizes
/// local journal reclamation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CustodyTrustPolicy {
    cloud_keys: BTreeMap<String, VerifyingKey>,
    gateway_keys: BTreeMap<String, VerifyingKey>,
    allow_gateway_custody: bool,
}

impl CustodyTrustPolicy {
    /// Create an empty trust policy with `allow_gateway_custody = false`
    /// (ADR 0089 default: cloud custody required unless gateway custody is
    /// explicitly enabled).
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a trusted cloud Ed25519 verifying key under `key_id`.
    pub fn add_cloud_key(
        &mut self,
        key_id: impl Into<String>,
        verifying_key: VerifyingKey,
    ) -> Result<(), EdgeCustodyError> {
        let key_id = key_id.into();
        validate_edge_identifier("key_id", &key_id)?;
        self.cloud_keys.insert(key_id, verifying_key);
        Ok(())
    }

    /// Builder-style helper to add a trusted cloud Ed25519 verifying key.
    pub fn with_cloud_key(
        mut self,
        key_id: impl Into<String>,
        verifying_key: VerifyingKey,
    ) -> Result<Self, EdgeCustodyError> {
        self.add_cloud_key(key_id, verifying_key)?;
        Ok(self)
    }

    /// Register an allowlisted redundant-gateway Ed25519 verifying key under
    /// `key_id`.
    pub fn add_gateway_key(
        &mut self,
        key_id: impl Into<String>,
        verifying_key: VerifyingKey,
    ) -> Result<(), EdgeCustodyError> {
        let key_id = key_id.into();
        validate_edge_identifier("key_id", &key_id)?;
        self.gateway_keys.insert(key_id, verifying_key);
        Ok(())
    }

    /// Builder-style helper to add an allowlisted redundant-gateway Ed25519
    /// verifying key.
    pub fn with_gateway_key(
        mut self,
        key_id: impl Into<String>,
        verifying_key: VerifyingKey,
    ) -> Result<Self, EdgeCustodyError> {
        self.add_gateway_key(key_id, verifying_key)?;
        Ok(self)
    }

    /// Explicitly enable or disable redundant-gateway custody authorization.
    pub fn set_allow_gateway_custody(&mut self, allow: bool) {
        self.allow_gateway_custody = allow;
    }

    /// Builder-style helper to configure redundant-gateway custody opt-in.
    pub fn with_allow_gateway_custody(mut self, allow: bool) -> Self {
        self.allow_gateway_custody = allow;
        self
    }

    /// Return whether redundant-gateway receipts are currently authorized to
    /// trigger local journal eviction.
    pub const fn allow_gateway_custody(&self) -> bool {
        self.allow_gateway_custody
    }

    /// Verify that `receipt` is valid, matches `expected_stream` (including
    /// tenant, device, stream, and generation), satisfies eviction policy and
    /// tier replica counts, and carries a valid Ed25519 signature from an
    /// allowlisted key for its exact [`CustodyTier`].
    pub fn verify_for_eviction(
        &self,
        receipt: &CustodyReceipt,
        expected_stream: &StreamIdentity,
    ) -> Result<(), EdgeCustodyError> {
        expected_stream.validate()?;
        receipt.validate()?;

        let actual_stream = &receipt.payload.stream;
        if actual_stream.tenant != expected_stream.tenant
            || actual_stream.device != expected_stream.device
            || actual_stream.stream != expected_stream.stream
        {
            return Err(EdgeCustodyError::StreamMismatch {
                expected: expected_stream.clone(),
                received: actual_stream.clone(),
            });
        }
        if actual_stream.generation != expected_stream.generation {
            return Err(EdgeCustodyError::StaleGeneration {
                expected: expected_stream.generation,
                received: actual_stream.generation,
            });
        }
        assert_eq!(
            actual_stream, expected_stream,
            "invariant: verified stream identity matches expected stream exactly"
        );

        let tier = receipt.payload.custody_tier;
        if !tier.authorizes_eviction(self.allow_gateway_custody) {
            return Err(EdgeCustodyError::TierNotAuthorizedForEviction { custody_tier: tier });
        }

        let min_required = tier.min_durable_replica_count();
        if receipt.payload.durable_replica_count < min_required {
            return Err(EdgeCustodyError::Wire(EdgeSyncError::InvalidReplicaCount {
                custody_tier: tier,
                durable_replica_count: receipt.payload.durable_replica_count,
                min_required,
            }));
        }

        let allowlist = match tier {
            CustodyTier::Cloud => &self.cloud_keys,
            CustodyTier::RedundantGateway => &self.gateway_keys,
        };
        let verifying_key = allowlist.get(&receipt.payload.key_id).ok_or_else(|| {
            EdgeCustodyError::UntrustedKey {
                custody_tier: tier,
                key_id: receipt.payload.key_id.clone(),
            }
        })?;

        let sig_bytes: [u8; ED25519_SIGNATURE_BYTES] =
            receipt.signature.as_slice().try_into().map_err(|_| {
                EdgeCustodyError::MalformedSignature {
                    size_bytes: receipt.signature.len(),
                }
            })?;
        let signature = Signature::from_bytes(&sig_bytes);
        let signing_bytes = receipt.payload.canonical_signing_bytes()?;
        verifying_key
            .verify(&signing_bytes, &signature)
            .map_err(|_| EdgeCustodyError::InvalidSignature {
                key_id: receipt.payload.key_id.clone(),
            })?;
        Ok(())
    }
}
