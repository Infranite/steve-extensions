//! Persistent 1,024-entry SHA-256 inbound WebSocket redelivery deduplicator (ported from the
//! `dsh-plugin-lark` project, `src/inbound-dedup.ts`, Apache-2.0), deterministic Feishu `uuid`
//! generator (ported from `botmux` `dedupeUuid`), and per-account transient rate-limit pacer /
//! breaker (`botmux` `api-gate.ts`).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use steve_channel_api::{ChannelError, ChannelErrorCode, ErrorDetail, ErrorScope, RetryDirective};

use crate::store;

/// Bounded FIFO window matching `dsh-plugin-lark`'s `INBOUND_DEDUP_LIMIT`.
pub const INBOUND_DEDUP_LIMIT: usize = 1_024;

/// Maximum URL-safe Feishu `uuid` length enforced by Feishu `im/v1/messages`.
pub const MAX_FEISHU_UUID_LEN: usize = 50;

/// Consecutive transient rate-limit / upstream failures before tripping the per-account breaker.
pub const PACER_BREAKER_THRESHOLD: u32 = 5;

/// Circuit-breaker open cooldown duration (`30s`, matching `botmux` `api-gate.ts`).
pub const PACER_BREAKER_COOLDOWN: Duration = Duration::from_secs(30);

/// Domain separator preventing cross-feature SHA-256 receipt collisions.
const RECEIPT_HASH_DOMAIN: &str = "steve-openlark/inbound-receipt/v1";

#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedInboundDedup {
    /// Hex SHA-256 receipt key -> monotonic completion sequence.
    receipts: HashMap<String, u64>,
    next_seq: u64,
}

/// Bounded persistent + in-flight inbound event deduplicator surviving process restarts.
pub struct InboundDedupStore {
    path: PathBuf,
    max_entries: usize,
    data: PersistedInboundDedup,
    inflight: HashSet<String>,
}

impl InboundDedupStore {
    pub fn open(data_dir: &Path) -> Self {
        Self::open_with_limit(data_dir, INBOUND_DEDUP_LIMIT)
    }

    pub fn open_with_limit(data_dir: &Path, max_entries: usize) -> Self {
        let path = data_dir.join("inbound-dedup-v2.json");
        let mut data: PersistedInboundDedup = store::read_json(&path).unwrap_or_default();
        let limit = max_entries.clamp(1, INBOUND_DEDUP_LIMIT);
        trim_to_limit(&mut data.receipts, limit);
        Self { path, max_entries: limit, data, inflight: HashSet::new() }
    }

    /// Computes a domain-separated 64-char hex SHA-256 receipt key.
    pub fn receipt_key(namespace: &str, key: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(RECEIPT_HASH_DOMAIN.as_bytes());
        hasher.update(b"\0");
        hasher.update(namespace.len().to_string().as_bytes());
        hasher.update(b":");
        hasher.update(namespace.as_bytes());
        hasher.update(key.len().to_string().as_bytes());
        hasher.update(b":");
        hasher.update(key.as_bytes());
        hex::encode(hasher.finalize())
    }

    /// Returns `true` if `key` is already completed or currently in-flight; otherwise marks it
    /// in-flight and returns `false`.
    pub fn begin_or_is_duplicate(&mut self, namespace: &str, key: &str) -> bool {
        if key.trim().is_empty() {
            return false;
        }
        let hashed = Self::receipt_key(namespace, key);
        if self.data.receipts.contains_key(&hashed) || self.inflight.contains(&hashed) {
            return true;
        }
        self.inflight.insert(hashed);
        false
    }

    /// Commits a receipt to the bounded FIFO window (trimming oldest BEFORE inserting the new
    /// entry so the on-disk window never exceeds `max_entries`).
    pub fn complete(&mut self, namespace: &str, key: &str) {
        if key.trim().is_empty() {
            return;
        }
        let hashed = Self::receipt_key(namespace, key);
        self.inflight.remove(&hashed);
        if self.data.receipts.contains_key(&hashed) {
            return;
        }
        trim_to_limit(&mut self.data.receipts, self.max_entries.saturating_sub(1));
        self.data.next_seq = self.data.next_seq.saturating_add(1);
        self.data.receipts.insert(hashed, self.data.next_seq);
        if let Err(err) = store::write_json(&self.path, &self.data) {
            tracing::warn!("failed to persist inbound dedup receipts: {err}");
        }
    }

    /// Clears an in-flight marker if processing failed before durable delivery to Hub.
    pub fn abort(&mut self, namespace: &str, key: &str) {
        if key.trim().is_empty() {
            return;
        }
        let hashed = Self::receipt_key(namespace, key);
        self.inflight.remove(&hashed);
    }

    pub fn len(&self) -> usize {
        self.data.receipts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.receipts.is_empty()
    }
}

fn trim_to_limit(receipts: &mut HashMap<String, u64>, limit: usize) {
    if receipts.len() <= limit {
        return;
    }
    let mut entries: Vec<(String, u64)> = receipts.iter().map(|(k, &v)| (k.clone(), v)).collect();
    entries.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    let drop_count = receipts.len().saturating_sub(limit);
    for (k, _) in entries.into_iter().take(drop_count) {
        receipts.remove(&k);
    }
}

/// Maximum `idempotency_key` length enforced by `openlark-protocol::im::IDEMPOTENCY_KEY_MAX`.
pub const MAX_GATEWAY_IDEMPOTENCY_KEY_LEN: usize = 64;

/// Deterministically normalizes any `channel.v2` `idempotency_key` into a valid
/// `openlark-protocol` `idempotency_key` (`1..=64` printable ASCII graphic characters).
pub fn gateway_idempotency_key(idempotency_key: &str) -> String {
    let trimmed = idempotency_key.trim();
    if !trimmed.is_empty()
        && trimmed.len() <= MAX_GATEWAY_IDEMPOTENCY_KEY_LEN
        && trimmed.bytes().all(|b| b.is_ascii_graphic())
    {
        return trimmed.to_string();
    }
    let mut hasher = Sha256::new();
    hasher.update(b"steve-openlark/gateway-idem/v1:");
    hasher.update(trimmed.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("st-{}", &digest[..40])
}

/// Deterministically derives a Feishu-safe `uuid` (`<= 50` URL-safe ASCII chars) from any
/// `channel.v2` `idempotency_key` (ported from `botmux` `dedupeUuid`).
pub fn feishu_dedupe_uuid(idempotency_key: &str) -> String {
    let trimmed = idempotency_key.trim();
    if !trimmed.is_empty()
        && trimmed.len() <= MAX_FEISHU_UUID_LEN
        && trimmed.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return trimmed.to_string();
    }
    let mut hasher = Sha256::new();
    hasher.update(b"steve-openlark/feishu-uuid/v1:");
    hasher.update(trimmed.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("st-{}", &digest[..40])
}

/// Per-account transient failure & rate-limit circuit breaker (`botmux` `api-gate.ts`).
///
/// Single transient errors (including a single `429 RateLimited`) are surfaced faithfully to the
/// Hub so its outbox/scheduler can honor `RetryDirective::AfterMs` without blocking unrelated
/// calls. Only sustained storms (`PACER_BREAKER_THRESHOLD` consecutive transient/rate-limit
/// failures with no intervening success) open the 30s account-wide circuit breaker.
#[derive(Debug, Default)]
pub struct AccountPacer {
    consecutive_transient_failures: u32,
    open_until: Option<Instant>,
}

impl AccountPacer {
    /// Checks whether outbound writes are currently gated by an open account circuit breaker.
    pub fn check_ready(&mut self, now: Instant) -> Result<(), ChannelError> {
        if let Some(until) = self.open_until {
            if now < until {
                let remaining = until.saturating_duration_since(now).as_millis() as u64;
                return Err(ChannelError::rate_limited(Some(remaining.max(1))));
            }
            self.open_until = None;
            self.consecutive_transient_failures = 0;
        }
        Ok(())
    }

    /// Resets transient failure counter after a successful upstream write.
    pub fn record_success(&mut self) {
        self.consecutive_transient_failures = 0;
        self.open_until = None;
    }

    /// Records a write error, tripping the 30s breaker (or longer if upstream specified a larger
    /// `Retry-After`) after [`PACER_BREAKER_THRESHOLD`] consecutive transient failures.
    pub fn record_error(&mut self, err: &ChannelError, now: Instant) {
        if matches!(
            err.code,
            ChannelErrorCode::RateLimited | ChannelErrorCode::UpstreamUnavailable | ChannelErrorCode::NetworkTimeout
        ) && err.scope != ErrorScope::TargetSpace
            && err.retry != RetryDirective::Never
        {
            self.consecutive_transient_failures = self.consecutive_transient_failures.saturating_add(1);
            if self.consecutive_transient_failures >= PACER_BREAKER_THRESHOLD {
                let retry_after = match err.detail {
                    ErrorDetail::RateLimited { retry_after_ms: Some(ms) } if ms > 0 => Duration::from_millis(ms),
                    _ => Duration::ZERO,
                };
                self.open_until = Some(now + PACER_BREAKER_COOLDOWN.max(retry_after));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbound_dedup_persists_bounded_fifo_window_across_restarts() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut store = InboundDedupStore::open_with_limit(dir.path(), 3);
            for i in 1..=4 {
                let k = format!("chat_1\0msg_{i}");
                assert!(!store.begin_or_is_duplicate("msg", &k));
                assert!(store.begin_or_is_duplicate("msg", &k), "in-flight duplicate must be suppressed");
                store.complete("msg", &k);
            }
            assert_eq!(store.len(), 3);
        }

        // Reopen from disk: oldest (`msg_1`) evicted, recent 3 (`msg_2..=4`) still deduplicated!
        let mut reopened = InboundDedupStore::open_with_limit(dir.path(), 3);
        assert_eq!(reopened.len(), 3);
        assert!(!reopened.begin_or_is_duplicate("msg", "chat_1\0msg_1"));
        assert!(reopened.begin_or_is_duplicate("msg", "chat_1\0msg_2"));
        assert!(reopened.begin_or_is_duplicate("msg", "chat_1\0msg_4"));
    }

    #[test]
    fn feishu_uuid_stays_url_safe_and_bounded() {
        assert_eq!(feishu_dedupe_uuid("idem-abc_123"), "idem-abc_123");
        let long = feishu_dedupe_uuid(&format!("space:1/turn:2:{}", "x".repeat(80)));
        assert!(long.len() <= MAX_FEISHU_UUID_LEN);
        assert!(long.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'));
        assert_eq!(long, feishu_dedupe_uuid(&format!("space:1/turn:2:{}", "x".repeat(80))));
    }

    #[test]
    fn account_pacer_trips_after_five_transient_errors_and_recovers() {
        let mut pacer = AccountPacer::default();
        let t0 = Instant::now();
        let err = ChannelError::rate_limited(Some(100));
        for _ in 0..(PACER_BREAKER_THRESHOLD - 1) {
            pacer.record_error(&err, t0);
            assert!(pacer.check_ready(t0).is_ok(), "single transient errors must not block unrelated calls");
        }
        pacer.record_error(&err, t0);
        assert!(pacer.check_ready(t0 + Duration::from_secs(1)).is_err());
        assert!(pacer.check_ready(t0 + PACER_BREAKER_COOLDOWN + Duration::from_millis(1)).is_ok());
    }
}
