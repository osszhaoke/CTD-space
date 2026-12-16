//! Optional Ed25519 local cryptographic signing and verification for `evidence_chain` entries.
//!
//! Secret signing seeds are zeroized in memory on drop (`ed25519-dalek` `zeroize` feature)
//! and redacted in `Debug` output.

use std::fmt;

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};

use crate::error::LedgerError;
use crate::natural_key::Sha256Digest;

/// Domain-separation prefix prepended to every `entry_hash` before Ed25519 signing/verification
/// so signatures cannot be replayed across unrelated protocols.
pub const EVIDENCE_SIGNATURE_DOMAIN: &[u8] = b"ctds.evidence-chain.v1:";

/// Trait for signing 32-byte `evidence_chain` entry digests.
pub trait EvidenceSigner: Send + Sync {
    /// Returns the 32-byte Ed25519 verifying (public) key corresponding to this signer.
    fn public_key_bytes(&self) -> [u8; 32];

    /// Signs `entry_hash` under [`EVIDENCE_SIGNATURE_DOMAIN`], returning a 64-byte Ed25519 signature.
    ///
    /// # Errors
    /// Returns [`LedgerError::InvalidSignature`] if the underlying hardware/software keystore fails.
    fn sign_digest(&self, entry_hash: &Sha256Digest) -> Result<[u8; 64], LedgerError>;
}

/// In-memory Ed25519 signer constructed from a 32-byte secret key seed (zeroized on drop).
pub struct Ed25519MemorySigner {
    signing_key: SigningKey,
}

impl Ed25519MemorySigner {
    /// Constructs a deterministic Ed25519 signer from a 32-byte secret seed.
    #[must_use]
    pub fn from_seed_bytes(seed: &[u8; 32]) -> Self {
        Self {
            signing_key: SigningKey::from_bytes(seed),
        }
    }
}

impl fmt::Debug for Ed25519MemorySigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ed25519MemorySigner")
            .field("public_key_hex", &hex::encode(self.public_key_bytes()))
            .field("secret_key", &"[REDACTED]")
            .finish()
    }
}

impl EvidenceSigner for Ed25519MemorySigner {
    fn public_key_bytes(&self) -> [u8; 32] {
        self.signing_key.verifying_key().to_bytes()
    }

    fn sign_digest(&self, entry_hash: &Sha256Digest) -> Result<[u8; 64], LedgerError> {
        let msg = build_domain_separated_message(entry_hash);
        let sig: Signature = self.signing_key.sign(&msg);
        Ok(sig.to_bytes())
    }
}

/// Verifies a 64-byte Ed25519 `signature` over `entry_hash` under [`EVIDENCE_SIGNATURE_DOMAIN`].
///
/// # Errors
/// Returns [`LedgerError::InvalidSignature`] if `public_key` is not a valid curve point or the
/// signature fails verification.
pub fn verify_ed25519_digest(
    public_key: &[u8; 32],
    entry_hash: &Sha256Digest,
    signature: &[u8; 64],
    seq: u64,
) -> Result<(), LedgerError> {
    let vk = VerifyingKey::from_bytes(public_key).map_err(|_| LedgerError::InvalidSignature {
        seq,
        reason: "invalid Ed25519 public key bytes",
    })?;
    let sig = Signature::from_bytes(signature);
    let msg = build_domain_separated_message(entry_hash);
    vk.verify(&msg, &sig)
        .map_err(|_| LedgerError::InvalidSignature {
            seq,
            reason: "Ed25519 signature verification rejected",
        })
}

fn build_domain_separated_message(entry_hash: &Sha256Digest) -> [u8; 55] {
    // 23 bytes prefix ("ctds.evidence-chain.v1:") + 32 bytes SHA-256 digest = 55 bytes stack array (zero heap alloc).
    let mut out = [0u8; 55];
    for (dst, src) in out.iter_mut().zip(
        EVIDENCE_SIGNATURE_DOMAIN
            .iter()
            .chain(entry_hash.as_bytes().iter()),
    ) {
        *dst = *src;
    }
    out
}
