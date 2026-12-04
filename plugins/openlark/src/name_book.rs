//! Plugin-local persistent bounded LRU display-name roster (`name-book.json`, mode `0600`)
//! backing Tier 3 of the `channel.v2` four-tier sender name fallback chain (`protocol.rs` §3.5).
//!
//! Enforces:
//! - Hard capacity cap at [`NAME_BOOK_MAX_ENTRIES`] (5,000) with LRU eviction.
//! - Monotonic confidence merge using [`NameResolutionSource::priority_rank`] so lower-tier
//!   fallbacks (`CachedRoster`, `MentionWindow`, `MessageInline`) never overwrite authoritative
//!   `Directory` or `MemberScan` names.
//! - Debounced disk persistence ([`NAME_BOOK_TOUCH_DEBOUNCE_SECS`]) for pure last-seen touches
//!   while flushing immediately when new or upgraded display names are learned.
//! - Bounded per-space lazy member-scan pagination state capped at [`MEMBER_SCAN_TOTAL_PAGES_CAP`].

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use steve_channel_api::{
    MEMBER_SCAN_TOTAL_PAGES_CAP, NAME_BOOK_MAX_ENTRIES, NAME_BOOK_TOUCH_DEBOUNCE_SECS, NameResolutionSource,
};

use crate::store;

/// Filename inside `STEVE_PLUGIN_DATA` storing the bounded display-name cache.
pub const NAME_BOOK_FILE: &str = "name-book.json";

/// In-memory negative-cache TTL for senders that could not be resolved or timed out (prevents retry storms on DM bots).
pub const DEFAULT_SENDER_MISS_TTL: Duration = Duration::from_secs(5 * 60);

/// Hard upper bound on in-memory negative-cache entries in [`NameBook`].
pub const SENDER_MISS_CACHE_MAX_ENTRIES: usize = 2_048;

/// Hard upper bound on tracked in-flight background sender-name lookups.
pub const BG_NAME_INFLIGHT_MAX: usize = 256;

/// Maximum concurrent background sender-name lookup tasks.
pub const BG_NAME_CONCURRENCY_MAX: usize = 4;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct NameEntry {
    name: String,
    source: NameResolutionSource,
    touched_secs: u64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct NameBookDisk {
    version: u32,
    entries: HashMap<String, NameEntry>,
}

/// Resumable per-space state for Tier 4a lazy member pagination.
#[derive(Debug, Default, Clone)]
pub struct MemberScanProgress {
    pub next_cursor: Option<String>,
    pub pages_fetched: u32,
    pub exhausted: bool,
}

/// Bounded persistent name roster + Tier 4a scan progress tracker + pure-memory negative/inflight caches.
pub struct NameBook {
    path: PathBuf,
    entries: HashMap<String, NameEntry>,
    last_flush_secs: u64,
    dirty: bool,
    member_scans: HashMap<String, MemberScanProgress>,
    miss_ttl: Duration,
    negative_cache: HashMap<String, Instant>,
    bg_inflight: HashSet<String>,
}

impl NameBook {
    /// Opens (or initializes) `name-book.json` inside `data_dir` with [`DEFAULT_SENDER_MISS_TTL`].
    pub fn open(data_dir: &Path) -> Self {
        Self::open_with_miss_ttl(data_dir, DEFAULT_SENDER_MISS_TTL)
    }

    /// Opens (or initializes) `name-book.json` inside `data_dir` with an explicit negative-cache TTL.
    pub fn open_with_miss_ttl(data_dir: &Path, miss_ttl: Duration) -> Self {
        let path = data_dir.join(NAME_BOOK_FILE);
        let mut entries = store::read_json::<NameBookDisk>(&path).map(|d| d.entries).unwrap_or_default();
        if entries.len() > NAME_BOOK_MAX_ENTRIES {
            evict_lru(&mut entries, NAME_BOOK_MAX_ENTRIES);
        }
        Self {
            path,
            entries,
            last_flush_secs: now_secs(),
            dirty: false,
            member_scans: HashMap::new(),
            miss_ttl,
            negative_cache: HashMap::new(),
            bg_inflight: HashSet::new(),
        }
    }

    /// Looks up a cached display name (Tier 3 `CachedRoster`), updating its LRU timestamp.
    pub fn lookup(&mut self, principal_id: &str) -> Option<String> {
        let now = now_secs();
        let entry = self.entries.get_mut(principal_id)?;
        if now.saturating_sub(entry.touched_secs) >= NAME_BOOK_TOUCH_DEBOUNCE_SECS {
            entry.touched_secs = now;
            self.dirty = true;
        }
        let name = entry.name.clone();
        self.maybe_flush(now, false);
        Some(name)
    }

    /// Records a resolved display name using monotonic priority precedence
    /// (`Directory > MemberScan > MessageInline > MentionWindow > CachedRoster > Unresolved`).
    ///
    /// Returns `true` if the stored name or confidence rank changed.
    pub fn record(&mut self, principal_id: &str, display_name: &str, source: NameResolutionSource) -> bool {
        let id = principal_id.trim();
        let name = display_name.trim();
        if id.is_empty() || name.is_empty() || source == NameResolutionSource::Unresolved {
            return false;
        }
        self.negative_cache.remove(id);
        let now = now_secs();
        let mut changed = false;
        match self.entries.get_mut(id) {
            Some(existing) => {
                if source.priority_rank() >= existing.source.priority_rank() {
                    if existing.name != name || existing.source != source {
                        existing.name = name.to_string();
                        existing.source = source;
                        changed = true;
                    }
                    if now.saturating_sub(existing.touched_secs) >= NAME_BOOK_TOUCH_DEBOUNCE_SECS || changed {
                        existing.touched_secs = now;
                        self.dirty = true;
                    }
                } else if now.saturating_sub(existing.touched_secs) >= NAME_BOOK_TOUCH_DEBOUNCE_SECS {
                    existing.touched_secs = now;
                    self.dirty = true;
                }
            }
            None => {
                self.entries.insert(id.to_string(), NameEntry { name: name.to_string(), source, touched_secs: now });
                if self.entries.len() > NAME_BOOK_MAX_ENTRIES {
                    evict_lru(&mut self.entries, NAME_BOOK_MAX_ENTRIES);
                }
                self.dirty = true;
                changed = true;
            }
        }
        self.maybe_flush(now, changed);
        changed
    }

    /// Returns `true` if `principal_id` is currently suppressed by the pure-memory negative cache.
    pub fn is_negatively_cached(&mut self, principal_id: &str, now: Instant) -> bool {
        let id = principal_id.trim();
        let Some(&recorded_at) = self.negative_cache.get(id) else {
            return false;
        };
        if now.saturating_duration_since(recorded_at) < self.miss_ttl {
            return true;
        }
        self.negative_cache.remove(id);
        false
    }

    /// Records a transient lookup failure/timeout so subsequent realtime messages skip repeating expensive scans.
    pub fn record_miss(&mut self, principal_id: &str, now: Instant) {
        let id = principal_id.trim();
        if id.is_empty() || id == "unknown" || self.entries.contains_key(id) {
            return;
        }
        if self.negative_cache.len() >= SENDER_MISS_CACHE_MAX_ENTRIES && !self.negative_cache.contains_key(id) {
            let miss_ttl = self.miss_ttl;
            self.negative_cache.retain(|_, &mut at| now.saturating_duration_since(at) < miss_ttl);
            if self.negative_cache.len() >= SENDER_MISS_CACHE_MAX_ENTRIES
                && let Some(oldest_key) = self
                    .negative_cache
                    .iter()
                    .min_by(|(ka, ta), (kb, tb)| ta.cmp(tb).then_with(|| ka.cmp(kb)))
                    .map(|(k, _)| k.clone())
            {
                self.negative_cache.remove(&oldest_key);
            }
        }
        self.negative_cache.insert(id.to_string(), now);
    }

    /// Returns `true` if a background sender-name lookup for `principal_id` is already queued or running.
    pub fn is_bg_lookup_inflight(&self, principal_id: &str) -> bool {
        self.bg_inflight.contains(principal_id.trim())
    }

    /// Attempts to reserve a background lookup slot for `principal_id`, enforcing capacity and single-flight dedup.
    pub fn try_begin_bg_lookup(&mut self, principal_id: &str) -> bool {
        let id = principal_id.trim();
        if id.is_empty()
            || id == "unknown"
            || self.bg_inflight.contains(id)
            || self.bg_inflight.len() >= BG_NAME_INFLIGHT_MAX
        {
            return false;
        }
        self.bg_inflight.insert(id.to_string());
        true
    }

    /// Releases the background lookup slot for `principal_id`.
    pub fn finish_bg_lookup(&mut self, principal_id: &str) {
        self.bg_inflight.remove(principal_id.trim());
    }

    /// Returns current Tier 4a scan progress for `space_id`.
    pub fn member_scan_progress(&self, space_id: &str) -> MemberScanProgress {
        self.member_scans.get(space_id).cloned().unwrap_or_default()
    }

    /// Updates Tier 4a scan progress after fetching one page of members for `space_id`.
    pub fn record_member_scan_page(&mut self, space_id: &str, next_cursor: Option<String>, complete: bool) {
        let prog = self.member_scans.entry(space_id.to_string()).or_default();
        prog.pages_fetched = prog.pages_fetched.saturating_add(1);
        prog.exhausted = complete || next_cursor.is_none() || prog.pages_fetched >= MEMBER_SCAN_TOTAL_PAGES_CAP;
        prog.next_cursor = if prog.exhausted { None } else { next_cursor };
    }

    /// Forces an atomic `0600` write to disk if any state is dirty.
    pub fn flush(&mut self) {
        self.maybe_flush(now_secs(), true);
    }

    fn maybe_flush(&mut self, now: u64, force: bool) {
        if !self.dirty {
            return;
        }
        if !force && now.saturating_sub(self.last_flush_secs) < NAME_BOOK_TOUCH_DEBOUNCE_SECS {
            return;
        }
        let disk = NameBookDisk { version: 1, entries: self.entries.clone() };
        if let Err(e) = store::write_json(&self.path, &disk) {
            tracing::warn!("could not persist {}: {e}", self.path.display());
            return;
        }
        self.last_flush_secs = now;
        self.dirty = false;
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }
}

fn evict_lru(entries: &mut HashMap<String, NameEntry>, max_entries: usize) {
    if entries.len() <= max_entries {
        return;
    }
    let overflow = entries.len() - max_entries;
    let mut ordered: Vec<(String, u64, u8)> =
        entries.iter().map(|(k, v)| (k.clone(), v.touched_secs, v.source.priority_rank())).collect();
    // Evict oldest first; tie-break by lower confidence rank, then lexical ID for determinism.
    ordered.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)).then_with(|| a.0.cmp(&b.0)));
    for (key, _, _) in ordered.into_iter().take(overflow) {
        entries.remove(&key);
    }
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monotonic_priority_never_downgrades_directory_name_and_persists() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut book = NameBook::open(dir.path());
            assert!(book.record("u_1", "Inline Name", NameResolutionSource::MessageInline));
            assert_eq!(book.lookup("u_1").as_deref(), Some("Inline Name"));

            // Higher rank (Directory) upgrades existing name.
            assert!(book.record("u_1", "Ada Lovelace", NameResolutionSource::Directory));
            assert_eq!(book.lookup("u_1").as_deref(), Some("Ada Lovelace"));

            // Lower rank (MentionWindow / MessageInline / CachedRoster) MUST NOT overwrite Directory.
            assert!(!book.record("u_1", "Stale Nick", NameResolutionSource::MessageInline));
            assert!(!book.record("u_1", "Mention Nick", NameResolutionSource::MentionWindow));
            assert!(!book.record("u_1", "Old Cache", NameResolutionSource::CachedRoster));
            assert_eq!(book.lookup("u_1").as_deref(), Some("Ada Lovelace"));
        }

        // Reopen from disk verifies persistence and 0600 mode.
        let mut reopened = NameBook::open(dir.path());
        assert_eq!(reopened.lookup("u_1").as_deref(), Some("Ada Lovelace"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.path().join(NAME_BOOK_FILE)).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn evict_lru_enforces_hard_cap_deterministically() {
        let mut entries = HashMap::new();
        entries.insert(
            "u_old".into(),
            NameEntry { name: "Old".into(), source: NameResolutionSource::CachedRoster, touched_secs: 10 },
        );
        entries.insert(
            "u_mid".into(),
            NameEntry { name: "Mid".into(), source: NameResolutionSource::MessageInline, touched_secs: 20 },
        );
        entries.insert(
            "u_new".into(),
            NameEntry { name: "New".into(), source: NameResolutionSource::Directory, touched_secs: 30 },
        );
        evict_lru(&mut entries, 2);
        assert_eq!(entries.len(), 2);
        assert!(!entries.contains_key("u_old"));
        assert!(entries.contains_key("u_mid"));
        assert!(entries.contains_key("u_new"));
    }

    #[test]
    fn member_scan_progress_caps_at_total_pages() {
        let dir = tempfile::tempdir().unwrap();
        let mut book = NameBook::open(dir.path());
        for i in 0..MEMBER_SCAN_TOTAL_PAGES_CAP {
            book.record_member_scan_page("chat_1", Some(format!("cur_{i}")), false);
        }
        let prog = book.member_scan_progress("chat_1");
        assert!(prog.exhausted);
        assert!(prog.next_cursor.is_none());
        assert_eq!(prog.pages_fetched, MEMBER_SCAN_TOTAL_PAGES_CAP);
        assert_eq!(book.len(), 0);
    }

    #[test]
    fn negative_cache_respects_ttl_and_clears_on_record() {
        let dir = tempfile::tempdir().unwrap();
        let ttl = Duration::from_millis(80);
        let mut book = NameBook::open_with_miss_ttl(dir.path(), ttl);
        let t0 = Instant::now();

        book.record_miss("u_bot", t0);
        assert!(book.is_negatively_cached("u_bot", t0 + Duration::from_millis(20)));
        assert!(!book.is_negatively_cached("u_bot", t0 + Duration::from_millis(100)));

        // A positive observation immediately clears the negative miss without waiting for TTL.
        book.record_miss("u_bot", t0 + Duration::from_millis(110));
        assert!(book.is_negatively_cached("u_bot", t0 + Duration::from_millis(120)));
        assert!(book.record("u_bot", "Alert Bot", NameResolutionSource::MessageInline));
        assert!(!book.is_negatively_cached("u_bot", t0 + Duration::from_millis(120)));

        // Positive entries ignore `record_miss`.
        book.record_miss("u_bot", t0 + Duration::from_millis(130));
        assert!(!book.is_negatively_cached("u_bot", t0 + Duration::from_millis(130)));

        // Restarting re-opens clean in-memory negative cache.
        let mut reopened = NameBook::open_with_miss_ttl(dir.path(), ttl);
        assert!(!reopened.is_negatively_cached("u_miss_only", t0));
        reopened.record_miss("unknown", t0);
        assert!(!reopened.is_negatively_cached("unknown", t0));
    }

    #[test]
    fn negative_cache_enforces_hard_cap_deterministically() {
        let dir = tempfile::tempdir().unwrap();
        let mut book = NameBook::open_with_miss_ttl(dir.path(), Duration::from_secs(300));
        let t0 = Instant::now();

        for i in 0..=SENDER_MISS_CACHE_MAX_ENTRIES {
            book.record_miss(&format!("u_{i:04}"), t0 + Duration::from_micros(i as u64));
        }
        assert_eq!(book.negative_cache.len(), SENDER_MISS_CACHE_MAX_ENTRIES);
        assert!(!book.is_negatively_cached("u_0000", t0 + Duration::from_secs(1)));
        assert!(
            book.is_negatively_cached(&format!("u_{SENDER_MISS_CACHE_MAX_ENTRIES:04}"), t0 + Duration::from_secs(1))
        );
    }

    #[test]
    fn bg_inflight_deduplicates_and_caps() {
        let dir = tempfile::tempdir().unwrap();
        let mut book = NameBook::open(dir.path());

        assert!(book.try_begin_bg_lookup("u_1"));
        assert!(book.is_bg_lookup_inflight("u_1"));
        assert!(!book.try_begin_bg_lookup("u_1"));
        assert!(!book.try_begin_bg_lookup(""));
        assert!(!book.try_begin_bg_lookup("unknown"));

        book.finish_bg_lookup("u_1");
        assert!(!book.is_bg_lookup_inflight("u_1"));

        for i in 0..BG_NAME_INFLIGHT_MAX {
            assert!(book.try_begin_bg_lookup(&format!("bg_{i}")));
        }
        assert!(!book.try_begin_bg_lookup("bg_overflow"));
        book.finish_bg_lookup("bg_0");
        assert!(book.try_begin_bg_lookup("bg_overflow"));
    }
}
