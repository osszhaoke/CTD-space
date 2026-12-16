//! Hash-chained immutable evidence ledger (`evidence_chain`) and batch root hashing.
//!
//! Each ingestion attempt produces one [`EvidenceChainEntry`] linking `prev_entry_hash`
//! (`[0u8; 32]` at `seq = 1`), the sanitized payload's JCS SHA-256 digest, and the deterministic
//! `observations_root_hash` computed over all observations sorted by `(metric_id, event_id)`.

use ctds_types::{
    AttemptId, DataProvenance, IngestionAttemptRecord, ObservationRecord, SourceId, UtcTimestamp,
};
use serde::Serialize;

use crate::error::LedgerError;
use crate::jcs::canonicalize_jcs;
use crate::natural_key::Sha256Digest;
use crate::signer::{verify_ed25519_digest, EvidenceSigner};

/// Canonical JCS preimage view of a single [`ObservationRecord`] used in `observations_root_hash`.
#[derive(Serialize)]
struct CanonicalObservationPreimage<'a> {
    data_provenance: &'static str,
    event_id: &'a str,
    gateway_received_at: String,
    mapping_version: &'a str,
    metric_id: &'static str,
    provider_observed_at: Option<String>,
    revision: u32,
    room_id: &'a str,
    source_event_identity: Option<&'a str>,
    source_id: &'a str,
    time_basis: &'static str,
    unit: &'a str,
    value: Option<f64>,
    value_status: &'static str,
}

/// Canonical JCS preimage hashed to produce [`EvidenceChainEntry::entry_hash`].
#[derive(Serialize)]
struct CanonicalChainEntryPreimage<'a> {
    attempt_id: &'a str,
    observations_root_hash: String,
    outcome: &'a str,
    payload_jcs_hash: Option<String>,
    prev_entry_hash: String,
    provenance: &'static str,
    recorded_at: String,
    schema: &'static str,
    seq: u64,
    source_id: &'a str,
}

/// Schema tag embedded inside every `evidence_chain` entry preimage.
pub const EVIDENCE_CHAIN_SCHEMA: &str = "ctds.evidence-chain/0.2.0";

/// Computes a deterministic SHA-256 root hash over a batch of [`ObservationRecord`] items.
///
/// Input order does **not** affect the result: observations are sorted lexicographically by
/// `(metric_id.wire_id(), event_id.as_str())` and serialized via RFC 8785 JCS before hashing.
///
/// # Errors
/// Returns [`LedgerError`] only if JCS serialization encounters an unrepresentable number
/// (impossible for [`ctds_types::FiniteF64`]).
pub fn compute_observations_root_hash(
    observations: &[ObservationRecord],
) -> Result<Sha256Digest, LedgerError> {
    let mut refs: Vec<&ObservationRecord> = observations.iter().collect();
    refs.sort_by(|a, b| {
        (a.metric_id.wire_id(), a.event_id.as_str())
            .cmp(&(b.metric_id.wire_id(), b.event_id.as_str()))
    });

    let preimages: Vec<CanonicalObservationPreimage<'_>> = refs
        .into_iter()
        .map(|obs| {
            let (value_status, value) = obs.reading.to_sql_parts();
            CanonicalObservationPreimage {
                data_provenance: obs.data_provenance.as_sql_str(),
                event_id: obs.event_id.as_str(),
                gateway_received_at: obs.time.gateway_received_at().to_rfc3339_millis_z(),
                mapping_version: &obs.mapping_version,
                metric_id: obs.metric_id.wire_id(),
                provider_observed_at: obs
                    .time
                    .provider_observed_at()
                    .map(UtcTimestamp::to_rfc3339_millis_z),
                revision: obs.revision,
                room_id: obs.room_id.as_str(),
                source_event_identity: obs.source_event_identity.as_deref(),
                source_id: obs.source_id.as_str(),
                time_basis: obs.time.time_basis().as_sql_str(),
                unit: &obs.unit,
                value,
                value_status,
            }
        })
        .collect();

    let jcs_bytes = canonicalize_jcs(&preimages)?;
    Ok(Sha256Digest::hash_bytes(&jcs_bytes))
}

/// Single immutable node in the `evidence_chain` append-only ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceChainEntry {
    /// Strictly sequential 1-based ledger index (`1, 2, 3, ...`).
    pub seq: u64,
    /// `entry_hash` of `seq - 1` (`Sha256Digest::GENESIS` for `seq == 1`).
    pub prev_entry_hash: Sha256Digest,
    /// Linked `ingestion_attempt.attempt_id`.
    pub attempt_id: AttemptId,
    /// Emitting `source_id`.
    pub source_id: SourceId,
    /// Data provenance (`Live`, `Replay`, `Synthetic`).
    pub provenance: DataProvenance,
    /// Ledger recording timestamp in UTC.
    pub recorded_at: UtcTimestamp,
    /// Attempt outcome code (`"OK"`, `"MQTT_OK"`, `"NO_CONNECTION"`, etc.).
    pub outcome: String,
    /// Optional RFC 8785 JCS SHA-256 digest of the sanitized raw payload.
    pub payload_jcs_hash: Option<Sha256Digest>,
    /// Deterministic JCS SHA-256 root digest of the batch's `ObservationRecord` set.
    pub observations_root_hash: Sha256Digest,
    /// Canonical JCS SHA-256 digest of this entry's header fields.
    pub entry_hash: Sha256Digest,
    /// Optional 64-byte Ed25519 signature over `entry_hash`.
    pub ed25519_signature: Option<[u8; 64]>,
}

impl EvidenceChainEntry {
    /// Builds and hashes a new `EvidenceChainEntry` chaining off `(prev_seq, prev_entry_hash)`.
    ///
    /// Pass `(0, Sha256Digest::GENESIS)` when creating the genesis entry (`seq = 1`).
    ///
    /// # Errors
    /// Returns [`LedgerError`] if `prev_seq == 0` with a non-genesis `prev_entry_hash`, on `u64`
    /// overflow, or if optional signing fails.
    pub fn build_next(
        prev_seq: u64,
        prev_entry_hash: Sha256Digest,
        attempt: &IngestionAttemptRecord,
        observations: &[ObservationRecord],
        payload_jcs_hash: Option<Sha256Digest>,
        recorded_at: UtcTimestamp,
        signer: Option<&dyn EvidenceSigner>,
    ) -> Result<Self, LedgerError> {
        if prev_seq == 0 && prev_entry_hash != Sha256Digest::GENESIS {
            return Err(LedgerError::BrokenHashChain {
                seq: 1,
                expected: Sha256Digest::GENESIS.to_hex(),
                actual: prev_entry_hash.to_hex(),
            });
        }
        let seq = prev_seq
            .checked_add(1)
            .ok_or(LedgerError::SequenceDiscontinuity {
                expected: u64::MAX,
                actual: prev_seq,
            })?;
        let obs_root = compute_observations_root_hash(observations)?;
        let entry_hash = compute_entry_hash(
            seq,
            &prev_entry_hash,
            &attempt.attempt_id,
            &attempt.source_id,
            attempt.data_provenance,
            recorded_at,
            &attempt.outcome,
            payload_jcs_hash.as_ref(),
            &obs_root,
        )?;
        let ed25519_signature = match signer {
            Some(s) => Some(s.sign_digest(&entry_hash)?),
            None => None,
        };
        Ok(Self {
            seq,
            prev_entry_hash,
            attempt_id: attempt.attempt_id.clone(),
            source_id: attempt.source_id.clone(),
            provenance: attempt.data_provenance,
            recorded_at,
            outcome: attempt.outcome.clone(),
            payload_jcs_hash,
            observations_root_hash: obs_root,
            entry_hash,
            ed25519_signature,
        })
    }

    /// Recomputes `entry_hash` from this entry's fields using RFC 8785 JCS + SHA-256.
    ///
    /// # Errors
    /// Returns [`LedgerError`] if canonicalization fails.
    pub fn recompute_hash(&self) -> Result<Sha256Digest, LedgerError> {
        compute_entry_hash(
            self.seq,
            &self.prev_entry_hash,
            &self.attempt_id,
            &self.source_id,
            self.provenance,
            self.recorded_at,
            &self.outcome,
            self.payload_jcs_hash.as_ref(),
            &self.observations_root_hash,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn compute_entry_hash(
    seq: u64,
    prev_entry_hash: &Sha256Digest,
    attempt_id: &AttemptId,
    source_id: &SourceId,
    provenance: DataProvenance,
    recorded_at: UtcTimestamp,
    outcome: &str,
    payload_jcs_hash: Option<&Sha256Digest>,
    observations_root_hash: &Sha256Digest,
) -> Result<Sha256Digest, LedgerError> {
    let preimage = CanonicalChainEntryPreimage {
        attempt_id: attempt_id.as_str(),
        observations_root_hash: observations_root_hash.to_hex(),
        outcome,
        payload_jcs_hash: payload_jcs_hash.copied().map(Sha256Digest::to_hex),
        prev_entry_hash: prev_entry_hash.to_hex(),
        provenance: provenance.as_sql_str(),
        recorded_at: recorded_at.to_rfc3339_millis_z(),
        schema: EVIDENCE_CHAIN_SCHEMA,
        seq,
        source_id: source_id.as_str(),
    };
    let jcs_bytes = canonicalize_jcs(&preimage)?;
    Ok(Sha256Digest::hash_bytes(&jcs_bytes))
}

/// Verifies an ordered slice of [`EvidenceChainEntry`] records from genesis (`seq = 1`) upward.
///
/// Checks:
/// 1. Contiguous sequence numbering `1, 2, ..., N`;
/// 2. `prev_entry_hash == GENESIS` at `seq = 1` and `prev_entry_hash == entries[i-1].entry_hash` thereafter;
/// 3. Exact JCS + SHA-256 `entry_hash` match on every entry;
/// 4. If `required_verifying_key` is `Some(pk)`, every entry must carry a valid Ed25519 signature under `pk`.
///
/// # Errors
/// Returns [`LedgerError::SequenceDiscontinuity`], [`LedgerError::BrokenHashChain`],
/// [`LedgerError::EntryHashMismatch`], or [`LedgerError::InvalidSignature`] on the first violation.
pub fn verify_evidence_chain(
    entries: &[EvidenceChainEntry],
    required_verifying_key: Option<&[u8; 32]>,
) -> Result<(), LedgerError> {
    let mut expected_seq: u64 = 1;
    let mut expected_prev = Sha256Digest::GENESIS;

    for entry in entries {
        if entry.seq != expected_seq {
            return Err(LedgerError::SequenceDiscontinuity {
                expected: expected_seq,
                actual: entry.seq,
            });
        }
        if entry.prev_entry_hash != expected_prev {
            return Err(LedgerError::BrokenHashChain {
                seq: entry.seq,
                expected: expected_prev.to_hex(),
                actual: entry.prev_entry_hash.to_hex(),
            });
        }
        let recomputed = entry.recompute_hash()?;
        if recomputed != entry.entry_hash {
            return Err(LedgerError::EntryHashMismatch {
                seq: entry.seq,
                expected: entry.entry_hash.to_hex(),
                recomputed: recomputed.to_hex(),
            });
        }
        if let Some(pk) = required_verifying_key {
            let Some(ref sig) = entry.ed25519_signature else {
                return Err(LedgerError::InvalidSignature {
                    seq: entry.seq,
                    reason: "entry is unsigned while verifying key is required",
                });
            };
            verify_ed25519_digest(pk, &entry.entry_hash, sig, entry.seq)?;
        }
        expected_prev = entry.entry_hash;
        expected_seq = expected_seq
            .checked_add(1)
            .ok_or(LedgerError::SequenceDiscontinuity {
                expected: u64::MAX,
                actual: entry.seq,
            })?;
    }
    Ok(())
}
