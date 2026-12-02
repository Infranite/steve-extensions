//! 48-hour persistent write idempotency ledger and plugin-echo attribution index.
//!
//! Guarantees:
//! - Retrying any outbound write (`send`, `edit`, `delete`, `reaction`) with the same
//!   `idempotency_key` and identical canonical payload hash replays the stored receipt without
//!   re-invoking the gateway.
//! - Reusing an `idempotency_key` with a different operation or payload hash fails deterministically
//!   with [`ChannelErrorCode::IdempotencyConflict`].
//! - Records every plugin-sent message ID -> `idempotency_key` (plus short-lived in-flight
//!   correlation) so inbound gateway echoes are attributed as `ActorOrigin::SelfViaPlugin` rather
//!   than `ActorOrigin::SelfManual`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use steve_channel_api::{
    ChannelError, EditReceipt, IdempotencyKey, MessageReceipt, ReactionReceipt, TimestampMs, TurnHandle, TurnReceipt,
};

use crate::store;

/// Idempotency ledger retention window (48 hours, exceeding the 24h `channel.v2` minimum).
pub const IDEM_RETENTION_MS: i64 = 48 * 3_600_000;

/// Maximum retained entries in the idempotency ledger to bound memory and disk size.
const MAX_IDEM_ENTRIES: usize = 8_192;

/// Maximum retained message-ID echo correlation entries.
const MAX_ECHO_ENTRIES: usize = 8_192;

/// Cached outcome stored under one `(op, idempotency_key)` entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StoredReceipt {
    Send(MessageReceipt),
    Edit(EditReceipt),
    Delete,
    Reaction(Option<ReactionReceipt>),
    TurnOpen(TurnHandle),
    TurnClose(TurnReceipt),
    Prompt(MessageReceipt),
    Settle(EditReceipt),
    Notify(MessageReceipt),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct IdemEntry {
    op: String,
    payload_hash: String,
    recorded_at_ms: i64,
    receipt: StoredReceipt,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EchoEntry {
    idempotency_key: IdempotencyKey,
    recorded_at_ms: i64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedLedger {
    entries: HashMap<String, IdemEntry>,
    sent_messages: HashMap<String, EchoEntry>,
}

/// Outcome of probing the idempotency ledger before performing a write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdemCheck {
    Fresh,
    Replay(StoredReceipt),
}

/// Thread-safe (under external mutex) durable idempotency & echo attribution store.
pub struct IdemStore {
    path: PathBuf,
    ledger: PersistedLedger,
    /// In-flight `(space_id, plain_fallback_hash) -> Vec<IdempotencyKey>` to handle gateway echo
    /// notifications that arrive milliseconds before the `messages.send` RPC reply returns.
    inflight_sends: HashMap<(String, String), Vec<IdempotencyKey>>,
}

impl IdemStore {
    pub fn open(data_dir: &Path) -> Self {
        let path = data_dir.join("idempotency-v2.json");
        let mut ledger: PersistedLedger = store::read_json(&path).unwrap_or_default();
        prune_ledger(&mut ledger, TimestampMs::now_utc().as_i64());
        Self { path, ledger, inflight_sends: HashMap::new() }
    }

    /// Computes a deterministic SHA-256 hex digest of a canonical JSON payload.
    pub fn hash_payload<T: Serialize>(op: &str, payload: &T) -> String {
        let mut h = Sha256::new();
        h.update(op.as_bytes());
        h.update(b":");
        if let Ok(bytes) = serde_json::to_vec(payload) {
            h.update(&bytes);
        }
        hex::encode(h.finalize())
    }

    /// Checks whether `key` was already used. Returns `Replay` on identical `(op, payload_hash)`,
    /// `Err(IdempotencyConflict)` on mismatch, or `Fresh` when unseen/expired.
    pub fn check(&mut self, key: &IdempotencyKey, op: &str, payload_hash: &str) -> Result<IdemCheck, ChannelError> {
        let now = TimestampMs::now_utc().as_i64();
        prune_ledger(&mut self.ledger, now);
        let Some(entry) = self.ledger.entries.get(key.as_str()) else {
            return Ok(IdemCheck::Fresh);
        };
        if entry.op == op && entry.payload_hash == payload_hash {
            Ok(IdemCheck::Replay(entry.receipt.clone()))
        } else {
            Err(ChannelError::idempotency_conflict())
        }
    }

    /// Persists a completed write receipt and updates echo correlation when applicable.
    pub fn record(&mut self, key: &IdempotencyKey, op: &str, payload_hash: String, receipt: StoredReceipt) {
        let now = TimestampMs::now_utc().as_i64();
        prune_ledger(&mut self.ledger, now);
        if let StoredReceipt::Send(ref r) = receipt {
            if let Some(src) = &r.locator.source_id {
                self.ledger
                    .sent_messages
                    .insert(src.as_str().to_string(), EchoEntry { idempotency_key: key.clone(), recorded_at_ms: now });
            }
            if let Some(plat) = &r.locator.platform_id {
                self.ledger
                    .sent_messages
                    .insert(plat.as_str().to_string(), EchoEntry { idempotency_key: key.clone(), recorded_at_ms: now });
            }
        }
        self.ledger.entries.insert(
            key.as_str().to_string(),
            IdemEntry { op: op.to_string(), payload_hash, recorded_at_ms: now, receipt },
        );
        prune_ledger(&mut self.ledger, now);
        if let Err(e) = store::write_json(&self.path, &self.ledger) {
            tracing::warn!("failed to persist idempotency ledger: {e}");
        }
    }

    /// Registers an in-flight outbound send before the gateway RPC completes.
    pub fn begin_inflight_send(&mut self, space_id: &str, plain_fallback: &str, key: IdempotencyKey) {
        let sig = (space_id.to_string(), Self::hash_payload("echo", &plain_fallback));
        self.inflight_sends.entry(sig).or_default().push(key);
    }

    /// Removes an in-flight marker once the send finishes (whether Ok or Err).
    pub fn end_inflight_send(&mut self, space_id: &str, plain_fallback: &str, key: &IdempotencyKey) {
        let sig = (space_id.to_string(), Self::hash_payload("echo", &plain_fallback));
        if let Some(list) = self.inflight_sends.get_mut(&sig) {
            if let Some(pos) = list.iter().position(|k| k == key) {
                list.remove(pos);
            }
            if list.is_empty() {
                self.inflight_sends.remove(&sig);
            }
        }
    }

    /// Looks up whether a message ID (or currently in-flight matching send) was initiated by this
    /// plugin, returning its `IdempotencyKey` for `ActorOrigin::SelfViaPlugin` attribution.
    pub fn lookup_plugin_echo(
        &mut self,
        source_id: &str,
        platform_id: Option<&str>,
        space_id: &str,
        plain_fallback: &str,
    ) -> Option<IdempotencyKey> {
        let now = TimestampMs::now_utc().as_i64();
        if let Some(e) = self.ledger.sent_messages.get(source_id)
            && now.saturating_sub(e.recorded_at_ms) <= IDEM_RETENTION_MS
        {
            return Some(e.idempotency_key.clone());
        }
        if let Some(pid) = platform_id
            && let Some(e) = self.ledger.sent_messages.get(pid)
            && now.saturating_sub(e.recorded_at_ms) <= IDEM_RETENTION_MS
        {
            return Some(e.idempotency_key.clone());
        }
        let sig = (space_id.to_string(), Self::hash_payload("echo", &plain_fallback));
        if let Some(list) = self.inflight_sends.get(&sig)
            && let Some(key) = list.first().cloned()
        {
            // Bind this source_id immediately so subsequent lookups succeed directly.
            self.ledger
                .sent_messages
                .insert(source_id.to_string(), EchoEntry { idempotency_key: key.clone(), recorded_at_ms: now });
            return Some(key);
        }
        None
    }
}

fn prune_ledger(ledger: &mut PersistedLedger, now_ms: i64) {
    ledger.entries.retain(|_, e| now_ms.saturating_sub(e.recorded_at_ms) <= IDEM_RETENTION_MS);
    ledger.sent_messages.retain(|_, e| now_ms.saturating_sub(e.recorded_at_ms) <= IDEM_RETENTION_MS);

    if ledger.entries.len() > MAX_IDEM_ENTRIES {
        let mut by_age: Vec<(String, i64)> =
            ledger.entries.iter().map(|(k, v)| (k.clone(), v.recorded_at_ms)).collect();
        by_age.sort_by_key(|(_, ts)| *ts);
        let drop_count = ledger.entries.len() - MAX_IDEM_ENTRIES;
        for (k, _) in by_age.into_iter().take(drop_count) {
            ledger.entries.remove(&k);
        }
    }
    if ledger.sent_messages.len() > MAX_ECHO_ENTRIES {
        let mut by_age: Vec<(String, i64)> =
            ledger.sent_messages.iter().map(|(k, v)| (k.clone(), v.recorded_at_ms)).collect();
        by_age.sort_by_key(|(_, ts)| *ts);
        let drop_count = ledger.sent_messages.len() - MAX_ECHO_ENTRIES;
        for (k, _) in by_age.into_iter().take(drop_count) {
            ledger.sent_messages.remove(&k);
        }
    }
}

#[cfg(test)]
mod tests {
    use steve_channel_api::{ChannelErrorCode, MessageLocator, TimestampMs};

    use super::*;

    #[test]
    fn replays_identical_payload_detects_conflict_and_persists_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let key = IdempotencyKey::from("k-1");
        let hash1 = IdemStore::hash_payload("send", &"hello");
        let hash2 = IdemStore::hash_payload("send", &"different");
        let receipt = StoredReceipt::Send(MessageReceipt {
            locator: MessageLocator::from_source("c1", "m1"),
            thread_id: None,
            sent_at: TimestampMs::new(1_700_000_000_000),
            native_url: None,
            degradations: Vec::new(),
        });

        {
            let mut st = IdemStore::open(dir.path());
            assert_eq!(st.check(&key, "send", &hash1).unwrap(), IdemCheck::Fresh);
            st.record(&key, "send", hash1.clone(), receipt.clone());
            assert_eq!(st.check(&key, "send", &hash1).unwrap(), IdemCheck::Replay(receipt.clone()));
            assert_eq!(st.check(&key, "send", &hash2).unwrap_err().code, ChannelErrorCode::IdempotencyConflict);
            assert_eq!(st.lookup_plugin_echo("m1", None, "c1", "hello"), Some(key.clone()));
        }

        // Reopen from disk and confirm persistence.
        let mut reopened = IdemStore::open(dir.path());
        assert_eq!(reopened.check(&key, "send", &hash1).unwrap(), IdemCheck::Replay(receipt));
        assert_eq!(reopened.lookup_plugin_echo("m1", None, "c1", "hello"), Some(key));
    }
}
