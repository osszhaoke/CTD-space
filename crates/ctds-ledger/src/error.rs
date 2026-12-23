//! Error hierarchy for `ctds-ledger` (strict JSON, RFC 8785 JCS, natural keys, and evidence chain).

use thiserror::Error;

/// Error returned by strict JSON decoding, RFC 8785 canonicalization, or evidence-chain verification.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LedgerError {
    /// Underlying Tier 0 domain primitive invariant error.
    #[error(transparent)]
    Types(#[from] ctds_types::TypesError),

    /// Raw JSON byte length exceeded the caller-supplied maximum bound.
    #[error("payload size {actual} bytes exceeds maximum {limit} bytes")]
    PayloadTooLarge {
        /// Actual byte count.
        actual: usize,
        /// Permitted byte limit.
        limit: usize,
    },

    /// JSON object contained a duplicate property key at the same nesting level.
    #[error("duplicate JSON object key `{key}` rejected")]
    DuplicateJsonKey {
        /// Duplicated object key name.
        key: String,
    },

    /// JSON nesting depth exceeded the safety ceiling.
    #[error("JSON nesting depth exceeded maximum limit ({max_depth})")]
    NestingTooDeep {
        /// Configured recursion limit.
        max_depth: usize,
    },

    /// Malformed UTF-8, invalid JSON syntax, or trailing tokens.
    #[error("invalid JSON payload: {0}")]
    InvalidJson(String),

    /// JSON number could not be represented as a finite IEEE-754 double (`NaN` / `±Infinity` / overflow).
    #[error("non-finite or out-of-range IEEE-754 JSON number rejected by RFC 8785 JCS")]
    NonFiniteNumber,

    /// SHA-256 digest hex or natural-key scope hash failed validation.
    #[error("invalid digest or scope hash: {reason}")]
    InvalidDigest {
        /// Structural reason for digest rejection.
        reason: &'static str,
    },

    /// Evidence chain sequence numbers were non-contiguous or did not start at 1.
    #[error("evidence chain sequence discontinuity: expected seq {expected}, found {actual}")]
    SequenceDiscontinuity {
        /// Expected 1-based monotonic sequence index.
        expected: u64,
        /// Actual sequence index encountered.
        actual: u64,
    },

    /// `prev_entry_hash` did not match the preceding entry's `entry_hash` (or genesis zero anchor).
    #[error("evidence chain broken at seq {seq}: expected prev {expected}, found {actual}")]
    BrokenHashChain {
        /// 1-based sequence index where linkage broke.
        seq: u64,
        /// Expected 64-hex `prev_entry_hash`.
        expected: String,
        /// Actual 64-hex `prev_entry_hash`.
        actual: String,
    },

    /// Recomputed JCS + SHA-256 `entry_hash` did not match the stored `entry_hash`.
    #[error(
        "evidence entry hash mismatch at seq {seq}: expected {expected}, recomputed {recomputed}"
    )]
    EntryHashMismatch {
        /// 1-based sequence index where tampering was detected.
        seq: u64,
        /// Stored 64-hex `entry_hash`.
        expected: String,
        /// Recomputed 64-hex `entry_hash`.
        recomputed: String,
    },

    /// Ed25519 signature was missing when required or failed cryptographic verification.
    #[error("Ed25519 signature verification failed at seq {seq}: {reason}")]
    InvalidSignature {
        /// 1-based sequence index (`0` for standalone digest verification).
        seq: u64,
        /// Static verification failure reason.
        reason: &'static str,
    },

    /// Cross-table audit detected tampering or deletion between `evidence_chain` and `ingestion_attempt` / `observation`.
    #[error("ledger cross-table integrity violation at seq {seq}: {reason}")]
    CrossTableMismatch {
        /// 1-based sequence index where persisted table rows diverged from the hash chain.
        seq: u64,
        /// Detailed explanation of the missing or mutated row.
        reason: String,
    },
}
