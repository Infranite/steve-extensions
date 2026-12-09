//! Bounded persistent mapping between Feishu gateway numeric chat IDs and shared open chat IDs (`oc_...`).
//!
//! Only verified `(internal_id -> oc_...)` pairs for non-DM spaces are written to `chats.json`
//! (`openlark-v0.2.0` wire/storage compatibility). 1:1 direct messages (`kind == "p2p"`) and groups
//! whose `oc_` ID is temporarily unavailable stay in bounded in-memory TTL caches so a missing `oc`
//! is never permanently pinned to a numeric ID on disk.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use steve_channel_api::is_valid_opaque_id;

use crate::gateway::wire::Chat;
use crate::map;
use crate::store;

/// Persisted mapping filename in `STEVE_PLUGIN_DATA` (`openlark-v0.2.0` compatibility).
pub const CHAT_MAP_FILE: &str = "chats.json";

/// Maximum persisted `internal_id -> oc_...` entries retained in memory and `chats.json`.
pub const CHAT_MAP_MAX_ENTRIES: usize = 8_192;

/// In-memory cache TTL for 1:1 direct-message chats (`kind == "p2p"`), matching `SPACE_CACHE_TTL`.
pub const DIRECT_CACHE_TTL: Duration = Duration::from_secs(15 * 60);

/// In-memory retry TTL when a non-DM chat temporarily lacks `oc_` (matches `openlark-gateway` 60 s miss cache).
pub const OC_MISS_RETRY_TTL: Duration = Duration::from_secs(60);

/// Maximum entries in each transient in-memory cache (`direct_chats`, `oc_misses`, `fetch_timeouts`).
pub const TRANSIENT_MEM_CACHE_MAX_ENTRIES: usize = 2_048;

/// In-memory cooldown after a realtime `chats.get` exceeds the feeder budget so subsequent events
/// in the same chat fall back immediately instead of stalling sequentially behind gateway timeouts.
pub const SPACE_TIMEOUT_RETRY_TTL: Duration = Duration::from_secs(30);

/// Hard upper bound on concurrent in-flight background `chats.get` warming tasks.
pub const BG_CHAT_FETCH_INFLIGHT_MAX: usize = 256;

/// Result of looking up an internal gateway chat ID's external `RemoteSpaceId`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InternalLookup {
    Hit(String),
    NeedsFetch,
}

/// Point-in-time counters for [`ChatMapStore`] cache hits, misses, and disk persistence.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ChatMapMetricsSnapshot {
    pub hits_oc: u64,
    pub hits_direct: u64,
    pub hits_oc_miss: u64,
    pub misses: u64,
    pub reverse_hits: u64,
    pub reverse_misses: u64,
    pub persisted_entries: u64,
    pub saves_ok: u64,
    pub saves_err: u64,
}

#[derive(Default)]
struct ChatMapMetrics {
    hits_oc: AtomicU64,
    hits_direct: AtomicU64,
    hits_oc_miss: AtomicU64,
    misses: AtomicU64,
    reverse_hits: AtomicU64,
    reverse_misses: AtomicU64,
    persisted_entries: AtomicU64,
    saves_ok: AtomicU64,
    saves_err: AtomicU64,
}

#[derive(Default)]
struct ChatMapState {
    /// Verified non-DM `internal_id -> oc_...` mappings (the only map persisted to `chats.json`).
    internal_to_oc: HashMap<String, String>,
    insertion_order: VecDeque<String>,
    /// In-memory reverse index `oc_... -> internal_id`.
    oc_to_internal: HashMap<String, String>,
    /// In-memory `p2p` chat cache (`internal_id -> recorded_at`). Never persisted.
    direct_chats: HashMap<String, Instant>,
    /// In-memory negative cache (`internal_id -> recorded_at`) for groups temporarily missing `oc`. Never persisted.
    oc_misses: HashMap<String, Instant>,
    /// In-memory cooldown (`internal_id -> recorded_at`) after `chats.get` timed out on the realtime path. Never persisted.
    fetch_timeouts: HashMap<String, Instant>,
}

/// Thread-safe, bounded store for `gateway_chat_id <-> oc_...` translation and persistence.
pub struct ChatMapStore {
    path: PathBuf,
    direct_ttl: Duration,
    oc_miss_ttl: Duration,
    state: Mutex<ChatMapState>,
    io_lock: tokio::sync::Mutex<()>,
    metrics: ChatMapMetrics,
}

impl ChatMapStore {
    /// Opens (or initializes) `chats.json` in `data_dir` using default production TTLs.
    pub fn open(data_dir: &Path) -> Self {
        Self::open_with_ttls(data_dir, DIRECT_CACHE_TTL, OC_MISS_RETRY_TTL)
    }

    /// Opens (or initializes) `chats.json` with explicit TTLs for `p2p` and retryable `oc` misses.
    pub fn open_with_ttls(data_dir: &Path, direct_ttl: Duration, oc_miss_ttl: Duration) -> Self {
        let path = data_dir.join(CHAT_MAP_FILE);
        let mut state = ChatMapState::default();
        if let Some(raw) = store::read_json::<HashMap<String, String>>(&path) {
            let mut entries: Vec<(String, String)> = raw
                .into_iter()
                .filter(|(internal, oc)| {
                    is_valid_opaque_id(internal)
                        && !internal.starts_with(map::OPEN_CHAT_ID_PREFIX)
                        && map::is_open_chat_id(oc)
                })
                .collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            for (internal, oc) in entries {
                insert_bijection(&mut state, internal, oc);
            }
        }
        let persisted = state.internal_to_oc.len() as u64;
        let metrics = ChatMapMetrics::default();
        metrics.persisted_entries.store(persisted, Ordering::Relaxed);
        Self { path, direct_ttl, oc_miss_ttl, state: Mutex::new(state), io_lock: tokio::sync::Mutex::new(()), metrics }
    }

    /// Configured negative-cache retry window when a non-DM chat lacks an `oc_` ID.
    pub fn oc_miss_retry_ttl(&self) -> Duration {
        self.oc_miss_ttl
    }

    /// Returns a point-in-time snapshot of cache and persistence counters.
    pub fn metrics_snapshot(&self) -> ChatMapMetricsSnapshot {
        ChatMapMetricsSnapshot {
            hits_oc: self.metrics.hits_oc.load(Ordering::Relaxed),
            hits_direct: self.metrics.hits_direct.load(Ordering::Relaxed),
            hits_oc_miss: self.metrics.hits_oc_miss.load(Ordering::Relaxed),
            misses: self.metrics.misses.load(Ordering::Relaxed),
            reverse_hits: self.metrics.reverse_hits.load(Ordering::Relaxed),
            reverse_misses: self.metrics.reverse_misses.load(Ordering::Relaxed),
            persisted_entries: self.metrics.persisted_entries.load(Ordering::Relaxed),
            saves_ok: self.metrics.saves_ok.load(Ordering::Relaxed),
            saves_err: self.metrics.saves_err.load(Ordering::Relaxed),
        }
    }

    /// Remaining `chats.get` timeout cooldown for `internal_id`, if currently active.
    pub fn fetch_timeout_remaining(&self, internal_id: &str, now: Instant) -> Option<Duration> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let &recorded_at = st.fetch_timeouts.get(internal_id)?;
        let elapsed = now.saturating_duration_since(recorded_at);
        if elapsed < SPACE_TIMEOUT_RETRY_TTL {
            return Some(SPACE_TIMEOUT_RETRY_TTL - elapsed);
        }
        st.fetch_timeouts.remove(internal_id);
        None
    }

    /// Returns `true` if `internal_id` is in the short-lived `chats.get` timeout cooldown.
    pub fn is_fetch_timed_out(&self, internal_id: &str, now: Instant) -> bool {
        self.fetch_timeout_remaining(internal_id, now).is_some()
    }

    /// Records a realtime `chats.get` timeout cooldown (purely in-memory, bounded).
    pub fn record_fetch_timeout(&self, internal_id: &str, now: Instant) {
        if !is_valid_opaque_id(internal_id) {
            return;
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        insert_transient(&mut st.fetch_timeouts, internal_id.to_string(), now, SPACE_TIMEOUT_RETRY_TTL);
    }

    /// Looks up the external `RemoteSpaceId` for an internal gateway chat ID.
    pub fn lookup_external(&self, internal_id: &str, now: Instant) -> InternalLookup {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(oc) = st.internal_to_oc.get(internal_id) {
            self.metrics.hits_oc.fetch_add(1, Ordering::Relaxed);
            return InternalLookup::Hit(oc.clone());
        }
        if let Some(&recorded_at) = st.direct_chats.get(internal_id) {
            if now.saturating_duration_since(recorded_at) < self.direct_ttl {
                self.metrics.hits_direct.fetch_add(1, Ordering::Relaxed);
                return InternalLookup::Hit(internal_id.to_string());
            }
            st.direct_chats.remove(internal_id);
        }
        if let Some(&recorded_at) = st.oc_misses.get(internal_id) {
            if now.saturating_duration_since(recorded_at) < self.oc_miss_ttl {
                self.metrics.hits_oc_miss.fetch_add(1, Ordering::Relaxed);
                return InternalLookup::Hit(internal_id.to_string());
            }
            st.oc_misses.remove(internal_id);
        }
        self.metrics.misses.fetch_add(1, Ordering::Relaxed);
        InternalLookup::NeedsFetch
    }

    /// Looks up a verified non-DM `oc_...` mapping without consulting `direct_chats` or `oc_misses`.
    pub fn lookup_verified_oc(&self, internal_id: &str) -> Option<String> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).internal_to_oc.get(internal_id).cloned()
    }

    /// Returns `true` when `internal_id` is cached as a 1:1 direct-message chat (`kind == "p2p"`)
    /// within `direct_ttl`, evicting an expired entry if present.
    pub fn is_direct_chat_cached(&self, internal_id: &str, now: Instant) -> bool {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&recorded_at) = st.direct_chats.get(internal_id) else {
            return false;
        };
        if now.saturating_duration_since(recorded_at) < self.direct_ttl {
            return true;
        }
        st.direct_chats.remove(internal_id);
        false
    }

    /// Looks up the internal gateway chat ID for a verified `oc_...` open chat ID.
    pub fn lookup_internal(&self, oc_id: &str) -> Option<String> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(internal) = st.oc_to_internal.get(oc_id) {
            self.metrics.reverse_hits.fetch_add(1, Ordering::Relaxed);
            Some(internal.clone())
        } else {
            self.metrics.reverse_misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    /// Records metadata from a gateway [`Chat`], returning `(canonical_external_id, persisted_map_changed)`.
    pub fn record_chat(&self, chat: &Chat, now: Instant) -> (String, bool) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let res = self.record_chat_locked(&mut st, chat, now);
        self.metrics.persisted_entries.store(st.internal_to_oc.len() as u64, Ordering::Relaxed);
        res
    }

    /// Records a batch of [`Chat`] entries under one lock acquisition for `chats.list` pages.
    pub fn record_chats(&self, chats: &[Chat], now: Instant) -> (Vec<String>, bool) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut ids = Vec::with_capacity(chats.len());
        let mut any_changed = false;
        for chat in chats {
            let (id, changed) = self.record_chat_locked(&mut st, chat, now);
            ids.push(id);
            any_changed |= changed;
        }
        self.metrics.persisted_entries.store(st.internal_to_oc.len() as u64, Ordering::Relaxed);
        (ids, any_changed)
    }

    fn record_chat_locked(&self, st: &mut ChatMapState, chat: &Chat, now: Instant) -> (String, bool) {
        if !is_valid_opaque_id(&chat.id) || chat.id.starts_with(map::OPEN_CHAT_ID_PREFIX) {
            return (map::canonical_space_id(chat).to_string(), false);
        }
        st.fetch_timeouts.remove(&chat.id);

        if map::is_direct_chat(chat) {
            let changed = remove_forward_mapping(st, &chat.id);
            st.oc_misses.remove(&chat.id);
            insert_transient(&mut st.direct_chats, chat.id.clone(), now, self.direct_ttl);
            return (chat.id.clone(), changed);
        }

        st.direct_chats.remove(&chat.id);
        if let Some(oc) = map::shared_open_chat_id(chat) {
            st.oc_misses.remove(&chat.id);
            if st.internal_to_oc.get(&chat.id).map(String::as_str) == Some(oc) {
                st.oc_to_internal.insert(oc.to_string(), chat.id.clone());
                return (oc.to_string(), false);
            }
            insert_bijection(st, chat.id.clone(), oc.to_string());
            return (oc.to_string(), true);
        }

        // Keep an already verified `internal -> oc_` mapping if a metadata refresh omits `oc`.
        if let Some(existing_oc) = st.internal_to_oc.get(&chat.id) {
            st.oc_misses.remove(&chat.id);
            return (existing_oc.clone(), false);
        }

        insert_transient(&mut st.oc_misses, chat.id.clone(), now, self.oc_miss_ttl);
        tracing::debug!(
            kind = %chat.kind,
            ttl_secs = self.oc_miss_ttl.as_secs(),
            "non-DM chat temporarily lacks valid oc_ id; keeping retryable gateway id in memory only"
        );
        (chat.id.clone(), false)
    }

    /// Atomically persists the verified `internal -> oc_...` mapping to `chats.json`.
    pub async fn persist(&self) {
        let _io = self.io_lock.lock().await;
        // Read the latest snapshot after acquiring `io_lock` so concurrent writers cannot overwrite newer updates.
        let snapshot = self.state.lock().unwrap_or_else(|e| e.into_inner()).internal_to_oc.clone();
        let entry_count = snapshot.len();
        let path = self.path.clone();
        let started = Instant::now();
        match tokio::task::spawn_blocking(move || {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            store::write_json(&path, &snapshot)
        })
        .await
        {
            Ok(Ok(())) => {
                self.metrics.saves_ok.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    entries = entry_count,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "persisted verified chat id map"
                );
            }
            Ok(Err(e)) => {
                self.metrics.saves_err.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(error = %e, "failed to persist chats.json");
            }
            Err(e) => {
                self.metrics.saves_err.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(error = %e, "chats.json persistence task panicked");
            }
        }
    }
}

fn remove_forward_mapping(st: &mut ChatMapState, internal_id: &str) -> bool {
    let Some(old_oc) = st.internal_to_oc.remove(internal_id) else {
        return false;
    };
    if st.oc_to_internal.get(&old_oc).map(String::as_str) == Some(internal_id) {
        st.oc_to_internal.remove(&old_oc);
    }
    true
}

fn insert_bijection(st: &mut ChatMapState, internal: String, oc: String) {
    let had_internal = st.internal_to_oc.contains_key(&internal);
    if let Some(old_oc) = st.internal_to_oc.get(&internal).cloned()
        && st.oc_to_internal.get(&old_oc).map(String::as_str) == Some(internal.as_str())
    {
        st.oc_to_internal.remove(&old_oc);
    }
    if let Some(prev_internal) = st.oc_to_internal.insert(oc.clone(), internal.clone())
        && prev_internal != internal
    {
        st.internal_to_oc.remove(&prev_internal);
    }
    if !had_internal {
        while st.internal_to_oc.len() >= CHAT_MAP_MAX_ENTRIES {
            let Some(oldest) = st.insertion_order.pop_front() else {
                break;
            };
            if remove_forward_mapping(st, &oldest) {
                break;
            }
        }
        st.insertion_order.push_back(internal.clone());
    }
    st.internal_to_oc.insert(internal, oc);
}

fn insert_transient(map: &mut HashMap<String, Instant>, key: String, now: Instant, ttl: Duration) {
    if map.len() >= TRANSIENT_MEM_CACHE_MAX_ENTRIES && !map.contains_key(&key) {
        map.retain(|_, &mut recorded| now.saturating_duration_since(recorded) < ttl);
        if map.len() >= TRANSIENT_MEM_CACHE_MAX_ENTRIES
            && let Some(oldest_key) = map.iter().min_by_key(|(_, ts)| *ts).map(|(k, _)| k.clone())
        {
            map.remove(&oldest_key);
        }
    }
    map.insert(key, now);
}

#[cfg(test)]
mod tests {
    use super::*;

    const GRP_INT: &str = "7312345678901234567";
    const GRP_OC: &str = "oc_a1b2c3d4e5f60718293a4b5c6d7e8f90";
    const TOP_INT: &str = "7323456789012345678";
    const TOP_OC: &str = "oc_0f1e2d3c4b5a69788796a5b4c3d2e1f0";
    const DM_INT: &str = "7334567890123456789";

    #[tokio::test]
    async fn persists_only_verified_oc_mappings_and_ignores_legacy_numeric_entries_on_reload() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(CHAT_MAP_FILE);
        // Simulate a stale/legacy `chats.json` containing numeric-to-numeric and invalid entries.
        let seeded: HashMap<String, String> = HashMap::from([
            (GRP_INT.to_string(), GRP_INT.to_string()),
            ("7399999999999999999".to_string(), "oc_bad-dash".to_string()),
            (TOP_INT.to_string(), TOP_OC.to_string()),
        ]);
        store::write_json(&path, &seeded).unwrap();

        let store = ChatMapStore::open(dir.path());
        let now = Instant::now();
        assert_eq!(store.lookup_external(GRP_INT, now), InternalLookup::NeedsFetch);
        assert_eq!(store.lookup_external("7399999999999999999", now), InternalLookup::NeedsFetch);
        assert_eq!(store.lookup_external(TOP_INT, now), InternalLookup::Hit(TOP_OC.to_string()));
        assert_eq!(store.lookup_internal(TOP_OC).as_deref(), Some(TOP_INT));

        let group_chat =
            Chat { id: GRP_INT.into(), oc: Some(GRP_OC.into()), kind: "group".into(), ..Default::default() };
        let (ext, changed) = store.record_chat(&group_chat, now);
        assert_eq!(ext, GRP_OC);
        assert!(changed);
        store.persist().await;

        let on_disk: HashMap<String, String> = store::read_json(&path).unwrap();
        assert_eq!(on_disk.get(GRP_INT).map(String::as_str), Some(GRP_OC));
        assert_eq!(on_disk.get(TOP_INT).map(String::as_str), Some(TOP_OC));
        assert_eq!(on_disk.len(), 2);

        let snap = store.metrics_snapshot();
        assert_eq!(snap.persisted_entries, 2);
        assert_eq!(snap.saves_ok, 1);
    }

    #[tokio::test]
    async fn missing_oc_is_never_persisted_and_retries_after_ttl() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChatMapStore::open_with_ttls(dir.path(), Duration::from_secs(60), Duration::from_millis(50));
        let t0 = Instant::now();

        let missing_oc = Chat { id: GRP_INT.into(), oc: None, kind: "group".into(), ..Default::default() };
        let (ext, changed) = store.record_chat(&missing_oc, t0);
        assert_eq!(ext, GRP_INT);
        assert!(!changed, "missing oc MUST NOT mark persisted map dirty");
        assert!(!dir.path().join(CHAT_MAP_FILE).exists());

        // Inside TTL, in-memory hit avoids repeated calls.
        assert_eq!(store.lookup_external(GRP_INT, t0 + Duration::from_millis(10)), InternalLookup::Hit(GRP_INT.into()));
        // After TTL expires, next lookup forces re-fetch so gateway updates promote to `oc_`.
        assert_eq!(store.lookup_external(GRP_INT, t0 + Duration::from_millis(60)), InternalLookup::NeedsFetch);

        let promoted = Chat { id: GRP_INT.into(), oc: Some(GRP_OC.into()), kind: "group".into(), ..Default::default() };
        let (ext2, changed2) = store.record_chat(&promoted, t0 + Duration::from_millis(60));
        assert_eq!(ext2, GRP_OC);
        assert!(changed2);
        store.persist().await;

        // Subsequent transient `oc: None` refresh MUST NOT downgrade a verified `oc_` mapping.
        let (ext3, changed3) = store.record_chat(&missing_oc, t0 + Duration::from_millis(70));
        assert_eq!(ext3, GRP_OC);
        assert!(!changed3);
    }

    #[test]
    fn direct_chat_keeps_numeric_id_and_self_heals_stale_persisted_entry() {
        let dir = tempfile::tempdir().unwrap();
        let stale: HashMap<String, String> = HashMap::from([(DM_INT.to_string(), GRP_OC.to_string())]);
        store::write_json(&dir.path().join(CHAT_MAP_FILE), &stale).unwrap();

        let store = ChatMapStore::open(dir.path());
        let now = Instant::now();
        let dm = Chat { id: DM_INT.into(), oc: Some(GRP_OC.into()), kind: "p2p".into(), ..Default::default() };
        let (ext, changed) = store.record_chat(&dm, now);
        assert_eq!(ext, DM_INT);
        assert!(changed, "stale chats.json entry for a p2p chat must be removed");
        assert_eq!(store.lookup_internal(GRP_OC), None);
        assert_eq!(store.lookup_external(DM_INT, now), InternalLookup::Hit(DM_INT.into()));
    }

    #[test]
    fn fetch_timeout_cooldown_expires_and_clears_on_record_chat_without_persisting() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChatMapStore::open(dir.path());
        let t0 = Instant::now();

        assert!(!store.is_fetch_timed_out(GRP_INT, t0));
        store.record_fetch_timeout(GRP_INT, t0);
        assert!(store.is_fetch_timed_out(GRP_INT, t0 + Duration::from_secs(5)));
        assert!(!dir.path().join(CHAT_MAP_FILE).exists());

        // `record_chat` clears timeout immediately even before TTL elapses.
        let chat = Chat { id: GRP_INT.into(), oc: Some(GRP_OC.into()), kind: "group".into(), ..Default::default() };
        let (ext, changed) = store.record_chat(&chat, t0 + Duration::from_secs(6));
        assert_eq!(ext, GRP_OC);
        assert!(changed);
        assert!(!store.is_fetch_timed_out(GRP_INT, t0 + Duration::from_secs(6)));

        // Expiry removes the cooldown automatically.
        store.record_fetch_timeout(TOP_INT, t0);
        assert!(store.is_fetch_timed_out(TOP_INT, t0 + SPACE_TIMEOUT_RETRY_TTL - Duration::from_millis(1)));
        assert!(!store.is_fetch_timed_out(TOP_INT, t0 + SPACE_TIMEOUT_RETRY_TTL));
    }

    #[test]
    fn fetch_timeout_remaining_tracks_original_expiry_and_clears_on_expiration() {
        let dir = tempfile::tempdir().unwrap();
        let store = ChatMapStore::open(dir.path());
        let t0 = Instant::now();

        assert_eq!(store.fetch_timeout_remaining(GRP_INT, t0), None);
        store.record_fetch_timeout(GRP_INT, t0);
        assert_eq!(store.fetch_timeout_remaining(GRP_INT, t0), Some(SPACE_TIMEOUT_RETRY_TTL));
        assert_eq!(
            store.fetch_timeout_remaining(GRP_INT, t0 + Duration::from_secs(20)),
            Some(SPACE_TIMEOUT_RETRY_TTL - Duration::from_secs(20))
        );
        assert_eq!(
            store.fetch_timeout_remaining(GRP_INT, t0 + SPACE_TIMEOUT_RETRY_TTL - Duration::from_secs(1)),
            Some(Duration::from_secs(1))
        );
        assert_eq!(store.fetch_timeout_remaining(GRP_INT, t0 + SPACE_TIMEOUT_RETRY_TTL), None);
        assert!(!store.is_fetch_timed_out(GRP_INT, t0 + Duration::from_secs(1)));
    }
}
