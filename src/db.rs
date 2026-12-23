use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

use crate::proto::{
    BanRecord, BanUserRequest, ChannelRef, TimeoutRecord, TimeoutUserRequest, User,
    UserAchievement, UserBadge, UserEquipped, UserUnlock, UserUnlockGrant,
};

#[derive(Debug, Clone, Default)]
pub struct GrantRewardsOutcome {
    pub newly_granted_achievements: Vec<String>,
    pub newly_granted_unlocks: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct AchievementState {
    pub achievements: Vec<UserAchievement>,
    pub unlocks: Vec<UserUnlock>,
    pub equipped: Vec<UserEquipped>,
}

pub const SCHEMA_VERSION: i32 = 8;

/// The presentation palette a new user's `head_background_color` is drawn from,
/// picked deterministically by a hash of their uuid7.
const COLOR_PALETTE: [&str; 16] = [
    "#7c3aed", "#2563eb", "#0891b2", "#059669", "#65a30d", "#ca8a04", "#ea580c", "#dc2626",
    "#db2777", "#9333ea", "#4f46e5", "#0d9488", "#16a34a", "#b45309", "#c2410c", "#be123c",
];

/// The message animations a new user may be assigned. `none` is deliberately
/// excluded from random assignment (a user can still be set to it later).
const ANIMATIONS: [&str; 6] = [
    "drift",
    "slide-left",
    "slide-right",
    "slide-up",
    "fade",
    "pop",
];

/// FNV-1a (32-bit) over the given bytes. Small and dependency-free; the project
/// caps hashes/int maths at 32-bit.
fn fnv1a(bytes: &[u8]) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for &b in bytes {
        hash ^= b as u32;
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

/// A deterministic palette color for a new user, derived from their uuid7.
fn default_head_background_color(uuid7: &str) -> String {
    let idx = fnv1a(uuid7.as_bytes()) as usize % COLOR_PALETTE.len();
    COLOR_PALETTE[idx].to_string()
}

/// A deterministic animation for a new user, derived from their uuid7. Uses a
/// differently-seeded hash over the reversed bytes so the animation does not
/// correlate with the color.
fn default_message_animation(uuid7: &str) -> String {
    let mut hash: u32 = 0x811c_9dc5 ^ 0x9e37_79b9;
    for &b in uuid7.as_bytes().iter().rev() {
        hash ^= b as u32;
        hash = hash.wrapping_mul(0x0100_0193);
    }
    let idx = hash as usize % ANIMATIONS.len();
    ANIMATIONS[idx].to_string()
}

fn normalize_lookup_handle(handle: &str) -> String {
    handle
        .trim()
        .trim_start_matches('@')
        .trim()
        .to_lowercase()
}

/// History of merit/demerit events (giver → recipient), the source of the
/// 24h demerit cooldown. All user rating data lives here — centralized and
/// searchable (see PLANNING/ROADMAP command-system work).
const CREATE_RATING_HISTORY: &str = "
CREATE TABLE IF NOT EXISTS rating_history (
    uuid7 TEXT PRIMARY KEY,
    giver_uuid7 TEXT NOT NULL,
    recipient_uuid7 TEXT NOT NULL,
    kind TEXT NOT NULL,
    platform TEXT NOT NULL DEFAULT '',
    handle TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rating_history_giver ON rating_history(giver_uuid7, recipient_uuid7, kind, created_at);
CREATE INDEX IF NOT EXISTS idx_rating_history_recipient ON rating_history(recipient_uuid7, kind, created_at);
";

const CREATE_USERS: &str = "
CREATE TABLE IF NOT EXISTS users (
    uuid7 TEXT PRIMARY KEY,
    schema_version INTEGER NOT NULL DEFAULT 1,
    username TEXT NOT NULL,
    is_sponsor INTEGER NOT NULL DEFAULT 0,
    is_moderator INTEGER NOT NULL DEFAULT 0,
    is_admin INTEGER NOT NULL DEFAULT 0,
    is_owner INTEGER NOT NULL DEFAULT 0,
    score INTEGER NOT NULL DEFAULT 0,
    merits INTEGER NOT NULL DEFAULT 0,
    demerits INTEGER NOT NULL DEFAULT 0,
    flags TEXT NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    total_score INTEGER NOT NULL DEFAULT 0,
    messages_sent INTEGER NOT NULL DEFAULT 0,
    head_background_color TEXT NOT NULL DEFAULT '',
    message_animation TEXT NOT NULL DEFAULT '',
    avatar_url TEXT NOT NULL DEFAULT '',
    accent_color TEXT NOT NULL DEFAULT '',
    donation_total_ppp_micros INTEGER NOT NULL DEFAULT 0,
    streams_attended INTEGER NOT NULL DEFAULT 0,
    achievement_count INTEGER NOT NULL DEFAULT 0,
    badge_count INTEGER NOT NULL DEFAULT 0
)";

const CREATE_CHANNELS: &str = "
CREATE TABLE IF NOT EXISTS user_channels (
    user_uuid7 TEXT NOT NULL,
    platform TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    handle TEXT,
    PRIMARY KEY (user_uuid7, platform, channel_id)
)";

const CREATE_USER_VALUES: &str = "
CREATE TABLE IF NOT EXISTS user_values (
    user_uuid7 TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (user_uuid7, key)
)";

const CREATE_ACHIEVEMENTS: &str = "
CREATE TABLE IF NOT EXISTS user_achievements (
    user_uuid7 TEXT NOT NULL,
    achievement_id TEXT NOT NULL,
    awarded_at INTEGER NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (user_uuid7, achievement_id)
);
CREATE TABLE IF NOT EXISTS user_unlocks (
    user_uuid7 TEXT NOT NULL,
    unlock_id TEXT NOT NULL,
    unlocked_at INTEGER NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    slot TEXT NOT NULL DEFAULT '',
    name TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (user_uuid7, unlock_id)
);
CREATE TABLE IF NOT EXISTS user_equipped (
    user_uuid7 TEXT NOT NULL,
    slot TEXT NOT NULL,
    unlock_id TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (user_uuid7, slot)
);
CREATE TABLE IF NOT EXISTS user_stream_attendance (
    user_uuid7 TEXT NOT NULL,
    stream_uuid7 TEXT NOT NULL,
    first_seen_at INTEGER NOT NULL,
    PRIMARY KEY (user_uuid7, stream_uuid7)
);
CREATE INDEX IF NOT EXISTS idx_user_stream_attendance_user ON user_stream_attendance(user_uuid7);
";

/// Bans and timeouts: the canonical per-user moderation store. `issuer_uuid7`
/// is NOT NULL (the acting moderator, or the broadcaster/owner for a native ban
/// whose platform omits the actor). A ban is active while `unbanned_at IS NULL`;
/// a timeout is active while `removed_at IS NULL` (expiry is a read-time check).
/// The `(issuer_uuid7, ...)` indexes back the "undo everything a given moderator
/// issued since a date" audit. NOTE: turso/Limbo rejects partial indexes, so the
/// active-set reads use a plain `WHERE ... IS NULL` filter over the full
/// per-user index instead.
///
/// Run via `execute_batch`: `execute` parses ONLY the first statement, so the
/// per-table CREATE + CREATE INDEX must all be in one batch.
const CREATE_BANS_AND_TIMEOUTS: &str = "
CREATE TABLE IF NOT EXISTS user_bans (
    ban_id TEXT PRIMARY KEY,
    user_uuid7 TEXT NOT NULL,
    timeline_event_id TEXT,
    banned_at INTEGER NOT NULL,
    issuer_uuid7 TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    platform TEXT NOT NULL DEFAULT '',
    channel_id TEXT NOT NULL DEFAULT '',
    handle TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT 'internal',
    correlation_id TEXT,
    appeals TEXT NOT NULL DEFAULT '[]',
    unbanned_at INTEGER,
    unbanned_by_uuid7 TEXT
);
CREATE INDEX IF NOT EXISTS idx_user_bans_user ON user_bans(user_uuid7);
CREATE INDEX IF NOT EXISTS idx_user_bans_issuer ON user_bans(issuer_uuid7, banned_at);
CREATE TABLE IF NOT EXISTS user_timeouts (
    timeout_id TEXT PRIMARY KEY,
    user_uuid7 TEXT NOT NULL,
    timeline_event_id TEXT,
    issued_at INTEGER NOT NULL,
    issuer_uuid7 TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    platform TEXT NOT NULL DEFAULT '',
    channel_id TEXT NOT NULL DEFAULT '',
    handle TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT 'internal',
    correlation_id TEXT,
    duration_secs INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    removed_at INTEGER,
    removed_by_uuid7 TEXT
);
CREATE INDEX IF NOT EXISTS idx_user_timeouts_user ON user_timeouts(user_uuid7);
CREATE INDEX IF NOT EXISTS idx_user_timeouts_issuer ON user_timeouts(issuer_uuid7, issued_at);
";

#[derive(Debug, Clone)]
pub struct UserDatabase {
    local: Arc<Mutex<Option<turso::Connection>>>,
    path: Arc<Mutex<Option<PathBuf>>>,
    /// The rank formula's tunable parameters, loaded from this db's own
    /// config.json (the db is self-contained and never reads another module's
    /// config). Re-read live on a ticker so tuning applies without a restart.
    rank_config: Arc<std::sync::Mutex<RankConfig>>,
    /// Serializes multi-statement transactions. Every clone of this service
    /// shares ONE underlying turso connection, so two concurrent `BEGIN`s
    /// would nest (and the second would fail) rather than serialize. Holding
    /// this lock across a transaction makes the check-then-write critical
    /// sections (demerit cooldown, user delete) atomic under concurrency.
    write_lock: Arc<Mutex<()>>,
}

/// The rank formula's tunable parameters. Lives in the user database's own
/// `config.json`; a streamer edits them there (via the TUI's user-db config
/// editor) and the db re-reads the file on a short ticker.
///
/// The rank is a 0-1 float (numbers for logic; tier NAMES are a display
/// concern derived from the root `rank_chart.json`). Formula:
///
/// ```text
/// reputation =
///     (decayed_merits × w_comm)
///   + (total_score / score_divisor)
///   + min(messages_sent / msg_ref, 1.0) × w_act
///   - (decayed_demerits × rep_base)
///   - (demerits / max(messages_sent, 1)) × rep_density_w
/// offset = ln((1 - neutral_rank) / neutral_rank)
/// rank = 1 / (1 + e^(-(steepness × reputation - offset)))   // sigmoid → [0, 1]
/// ```
///
/// A user with neutral (~0) reputation therefore maps to `neutral_rank`
/// instead of 0.5. The default `neutral_rank = 0.3` leaves more upward room
/// (new users land on the copper tier). `neutral_rank = 0.5` reproduces the
/// old offset-0 curve.
///
/// All values are 32-bit (the project caps ints/floats at 32-bit; epoch
/// timestamps are the documented exception and stay 64-bit).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct RankConfig {
    /// Age (in days) at which each decay weight kicks in. Must be sorted
    /// ascending and match `decay_weights` length. Events are de-emphasised
    /// only mildly (account age matters much less than it used to).
    pub decay_boundaries_days: Vec<u32>,
    /// The weight applied to events in each age bucket. `decay_weights[0]` for
    /// events younger than `decay_boundaries_days[0]`, etc.
    pub decay_weights: Vec<f32>,
    /// Weight per decayed merit.
    pub w_comm: f32,
    /// Divisor for the lifetime-score term: `total_score / score_divisor`.
    pub score_divisor: f32,
    /// Reference message count at which the activity bonus saturates.
    pub msg_ref: f32,
    /// Weight of the (capped) activity bonus.
    pub w_act: f32,
    /// Base penalty per decayed demerit.
    pub rep_base: f32,
    /// Harsh lever: multiplies `demerits / max(messages_sent, 1)` so a
    /// low-activity user with many demerits is pushed hard toward 0.
    pub rep_density_w: f32,
    /// Sigmoid steepness; larger = more separation around `neutral_rank`.
    pub steepness: f32,
    /// Rank a user with ~0 reputation starts at (clamped 0.01..=0.99). The
    /// sigmoid is shifted so `reputation = 0` maps here instead of 0.5.
    pub neutral_rank: f32,
}

impl Default for RankConfig {
    fn default() -> Self {
        Self {
            // Events de-emphasised only mildly with age (0-1y → 1.0, 1-2y →
            // 0.95, 2-3y → 0.9, 3-4y → 0.8, 4y+ → 0.8). Account age matters
            // much less than the old 1.0/0.5/0.25/0 curve.
            decay_boundaries_days: vec![365, 730, 1095, 1460],
            decay_weights: vec![1.0, 0.95, 0.9, 0.8],
            w_comm: 0.1,
            score_divisor: 20_000.0,
            msg_ref: 10_000.0,
            w_act: 2.0,
            rep_base: 1.0,
            rep_density_w: 5.0,
            steepness: 0.17,
            // New/neutral users start at 0.3 (copper tier) for more upward room.
            neutral_rank: 0.3,
        }
    }
}

impl RankConfig {
    /// The decay weight for an event `age_days` old.
    pub fn weight_for_age(&self, age_days: u32) -> f32 {
        for (i, boundary) in self.decay_boundaries_days.iter().enumerate() {
            if age_days < *boundary {
                return self.decay_weights.get(i).copied().unwrap_or(0.8);
            }
        }
        // Older than the last boundary → the final (mild) weight, never 0:
        // old standing should still count, just less.
        self.decay_weights.last().copied().unwrap_or(0.8)
    }

    /// Load from `config.json` in the given directory, or defaults if absent.
    pub fn load(dir: &std::path::Path) -> Self {
        let path = dir.join("config.json");
        let mut cfg = std::fs::read_to_string(&path)
            .ok()
            .and_then(|data| serde_json::from_str::<RankConfig>(&data).ok())
            .unwrap_or_default();
        // A streamer edits this file by hand; a 0 or non-finite divisor would
        // make every user's rank NaN/inf. Clamp on load, never trust the file.
        cfg.sanitize();
        cfg
    }

    /// Replace any value that would poison the rank math with the safe default.
    ///
    /// `score_divisor` and `msg_ref` are divisors and must be finite and
    /// strictly positive; the decay/weight/steepness terms must be finite.
    /// `steepness` may be 0 (flat `neutral_rank`) but a negative or non-finite
    /// value would invert or destroy the sigmoid, so it falls back to the
    /// default. `neutral_rank` is clamped to 0.01..=0.99 (non-finite falls
    /// back to the default) so the offset logarithm stays finite.
    /// Non-finite decay weights fall back to the template's mildest weight.
    pub fn sanitize(&mut self) {
        let d = RankConfig::default();
        fn positive(v: f32, fallback: f32) -> f32 {
            if v.is_finite() && v > 0.0 {
                v
            } else {
                fallback
            }
        }
        fn finite(v: f32, fallback: f32) -> f32 {
            if v.is_finite() {
                v
            } else {
                fallback
            }
        }
        self.score_divisor = positive(self.score_divisor, d.score_divisor);
        self.msg_ref = positive(self.msg_ref, d.msg_ref);
        self.steepness = if self.steepness.is_finite() && self.steepness >= 0.0 {
            self.steepness
        } else {
            d.steepness
        };
        self.w_comm = finite(self.w_comm, d.w_comm);
        self.w_act = finite(self.w_act, d.w_act);
        self.rep_base = finite(self.rep_base, d.rep_base);
        self.rep_density_w = finite(self.rep_density_w, d.rep_density_w);
        // Keep neutral_rank strictly inside (0, 1) so ln((1-n)/n) is finite;
        // non-finite values fall back to the default 0.3.
        self.neutral_rank = if self.neutral_rank.is_finite() {
            self.neutral_rank.clamp(0.01, 0.99)
        } else {
            d.neutral_rank
        };
        for w in &mut self.decay_weights {
            if !w.is_finite() {
                *w = d.decay_weights.last().copied().unwrap_or(0.8);
            }
        }
    }
}

/// Result of a rating (merit/demerit) attempt.
pub struct RatingOutcome {
    pub applied: bool,
    pub message: String,
}

impl UserDatabase {
    pub fn new() -> Self {
        Self {
            local: Arc::new(Mutex::new(None)),
            path: Arc::new(Mutex::new(None)),
            rank_config: Arc::new(std::sync::Mutex::new(RankConfig::default())),
            write_lock: Arc::new(Mutex::new(())),
        }
    }

    /// Load (or create-with-defaults) this db's own config.json and cache it.
    /// Returns the config dir. `config.json` is this db's single source of
    /// truth for its tunable numbers — it never reads another module's config.
    pub fn load_config(&self, dir: &PathBuf) -> Result<RankConfig, Box<dyn std::error::Error>> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join("config.json");
        if !path.exists() {
            // Create with defaults so every value is present and editable.
            let cfg = RankConfig::default();
            std::fs::write(&path, serde_json::to_string_pretty(&cfg)?)?;
        }
        let cfg = RankConfig::load(dir);
        *self.rank_config.lock().unwrap() = cfg.clone();
        Ok(cfg)
    }

    /// Re-read config.json from disk (the TUI may have edited it). Called on a
    /// short ticker so decay tuning applies live without a restart.
    pub fn reload_config(&self, dir: &std::path::Path) {
        let cfg = RankConfig::load(dir);
        *self.rank_config.lock().unwrap() = cfg;
    }

    /// The currently-loaded rank config.
    pub async fn rank_config(&self) -> RankConfig {
        self.rank_config.lock().unwrap().clone()
    }

    pub async fn initialize(&self, path: &PathBuf) -> Result<(), Box<dyn std::error::Error>> {
        let db = turso::Builder::new_local(path.to_string_lossy().as_ref())
            .build()
            .await?;
        let conn = db.connect()?;

        conn.execute(CREATE_USERS, ()).await?;
        conn.execute(CREATE_CHANNELS, ()).await?;
        conn.execute(CREATE_USER_VALUES, ()).await?;
        // `execute` parses ONLY the first statement, so the two CREATE INDEX
        // statements in this string used to be silently dropped. `execute_batch`
        // parses and runs every statement, so the table and both indexes exist.
        conn.execute_batch(CREATE_RATING_HISTORY).await?;
        // Bans/timeouts: tables + indexes in one batch (same multi-statement
        // reason as rating_history).
        conn.execute_batch(CREATE_BANS_AND_TIMEOUTS).await?;
        conn.execute_batch(CREATE_ACHIEVEMENTS).await?;

        // Migration to schema v2: add `total_score` + `messages_sent`. On an
        // existing v1 database the columns are absent, so `CREATE TABLE IF NOT
        // EXISTS` above won't add them. ALTER TABLE ADD COLUMN is idempotent
        // only across runs that never had the column; the column-exists check
        // keeps a repeat start (or a fresh DB that already has them) from
        // erroring. `total_score` is backfilled to the current `score` so a
        // user's lifetime-earned baseline is where their net stood at the
        // migration (future spending never reduces it).
        let cols = self.column_names(&conn).await?;
        // Migration to schema v5: the old merit/demerit column and history-kind
        // names are renamed. Add/copy the new counters on legacy databases (the
        // old columns are left in place because SQLite cannot reliably drop
        // them) and rewrite any legacy history rows to the new kind values.
        for (old_col, new_col) in [
            ("commendations", "merits"),
            ("reprimands", "demerits"),
        ] {
            if cols.contains(&old_col.to_string()) && !cols.contains(&new_col.to_string()) {
                conn.execute(
                    &format!("ALTER TABLE users ADD COLUMN {new_col} INTEGER NOT NULL DEFAULT 0"),
                    (),
                )
                .await?;
                conn.execute(
                    &format!("UPDATE users SET {new_col} = {old_col}"),
                    (),
                )
                .await?;
            }
        }
        conn.execute(
            "UPDATE rating_history SET kind = 'merit' WHERE kind = 'commend'",
            (),
        )
        .await?;
        conn.execute(
            "UPDATE rating_history SET kind = 'demerit' WHERE kind = 'reprimand'",
            (),
        )
        .await?;
        if !cols.contains(&"total_score".to_string()) {
            conn.execute(
                "ALTER TABLE users ADD COLUMN total_score INTEGER NOT NULL DEFAULT 0",
                (),
            )
            .await?;
            conn.execute("UPDATE users SET total_score = score", ())
                .await?;
        }
        if !cols.contains(&"messages_sent".to_string()) {
            conn.execute(
                "ALTER TABLE users ADD COLUMN messages_sent INTEGER NOT NULL DEFAULT 0",
                (),
            )
            .await?;
        }

        // Migration to schema v4: per-user presentation metadata. Add each
        // column if an older db lacks it, then backfill rows that predate the
        // defaults (a deterministic color + non-`none` animation from uuid7;
        // avatar stays empty).
        for col in [
            "head_background_color",
            "message_animation",
            "avatar_url",
        ] {
            if !cols.contains(&col.to_string()) {
                conn.execute(
                    &format!("ALTER TABLE users ADD COLUMN {col} TEXT NOT NULL DEFAULT ''"),
                    (),
                )
                .await?;
            }
        }
        // Migration to schema v6: optional user accent color.
        if !cols.contains(&"accent_color".to_string()) {
            conn.execute(
                "ALTER TABLE users ADD COLUMN accent_color TEXT NOT NULL DEFAULT ''",
                (),
            )
            .await?;
        }
        // Migration to schema v7: achievement/donation/attendance counters.
        if !cols.contains(&"donation_total_ppp_micros".to_string()) {
            conn.execute(
                "ALTER TABLE users ADD COLUMN donation_total_ppp_micros INTEGER NOT NULL DEFAULT 0",
                (),
            )
            .await?;
        }
        if !cols.contains(&"streams_attended".to_string()) {
            conn.execute(
                "ALTER TABLE users ADD COLUMN streams_attended INTEGER NOT NULL DEFAULT 0",
                (),
            )
            .await?;
        }
        // Migration to schema v8: achievement/badge counts on users and
        // slot/name metadata on unlocks. Backfill counts from the source tables
        // when the user counter columns are first added.
        let added_achievement_count = !cols.contains(&"achievement_count".to_string());
        if added_achievement_count {
            conn.execute(
                "ALTER TABLE users ADD COLUMN achievement_count INTEGER NOT NULL DEFAULT 0",
                (),
            )
            .await?;
        }
        if !cols.contains(&"badge_count".to_string()) {
            conn.execute(
                "ALTER TABLE users ADD COLUMN badge_count INTEGER NOT NULL DEFAULT 0",
                (),
            )
            .await?;
        }
        let unlock_cols = self.table_column_names(&conn, "user_unlocks").await?;
        if !unlock_cols.contains(&"slot".to_string()) {
            conn.execute(
                "ALTER TABLE user_unlocks ADD COLUMN slot TEXT NOT NULL DEFAULT ''",
                (),
            )
            .await?;
        }
        if !unlock_cols.contains(&"name".to_string()) {
            conn.execute(
                "ALTER TABLE user_unlocks ADD COLUMN name TEXT NOT NULL DEFAULT ''",
                (),
            )
            .await?;
        }
        if added_achievement_count {
            let mut user_rows = conn.query("SELECT uuid7 FROM users", ()).await?;
            let mut user_ids = Vec::new();
            while let Some(row) = user_rows.next().await? {
                user_ids.push(row.get::<String>(0)?);
            }
            for user_id in user_ids {
                let mut count_rows = conn
                    .query(
                        "SELECT COUNT(*) FROM user_achievements WHERE user_uuid7 = ?1",
                        turso::params![user_id.clone()],
                    )
                    .await?;
                let achievement_count: i64 = match count_rows.next().await? {
                    Some(row) => row.get(0)?,
                    None => 0,
                };
                let mut count_rows = conn
                    .query(
                        "SELECT COUNT(*) FROM user_unlocks WHERE user_uuid7 = ?1 AND slot = 'badge'",
                        turso::params![user_id.clone()],
                    )
                    .await?;
                let badge_count: i64 = match count_rows.next().await? {
                    Some(row) => row.get(0)?,
                    None => 0,
                };
                conn.execute(
                    "UPDATE users SET achievement_count = ?1, badge_count = ?2 WHERE uuid7 = ?3",
                    turso::params![achievement_count, badge_count, user_id],
                )
                .await?;
            }
        }
        let pending: Vec<String> = {
            let mut rows = conn
                .query(
                    "SELECT uuid7 FROM users WHERE head_background_color = '' OR message_animation = ''",
                    (),
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(row.get::<String>(0)?);
            }
            out
        };
        for uuid7 in pending {
            conn.execute(
                "UPDATE users SET head_background_color=?1, message_animation=?2 WHERE uuid7=?3",
                turso::params![
                    default_head_background_color(&uuid7),
                    default_message_animation(&uuid7),
                    uuid7,
                ],
            )
            .await?;
        }

        {
            let mut local = self.local.lock().await;
            *local = Some(conn);
        }
        {
            let mut p = self.path.lock().await;
            *p = Some(path.clone());
        }

        println!("[UserDB] Initialized at {:?}", path);
        Ok(())
    }

    fn now_ms() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }

    async fn conn(&self) -> Result<turso::Connection, Box<dyn std::error::Error>> {
        let guard = self.local.lock().await;
        guard
            .as_ref()
            .cloned()
            .ok_or("User database not initialized".into())
    }

    /// Column names of the `users` table (for idempotent migrations).
    async fn column_names(
        &self,
        conn: &turso::Connection,
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        self.table_column_names(conn, "users").await
    }

    async fn table_column_names(
        &self,
        conn: &turso::Connection,
        table: &str,
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let mut rows = conn
            .query(&format!("PRAGMA table_info({table})"), ())
            .await?;
        let mut names = Vec::new();
        while let Some(row) = rows.next().await? {
            let name: String = row.get(1).unwrap_or_default();
            names.push(name);
        }
        Ok(names)
    }

    /// Create a consistent snapshot of the DB at `path` by checkpointing the WAL
    /// (best-effort) and copying the main file while the connection lock is held
    /// (new queries are briefly serialized behind the copy, but the snapshot can
    /// never be a torn/stale mix), then atomically renaming into place over any
    /// existing backup. The last good backup is never deleted.
    pub async fn backup_to(&self, path: &std::path::Path) -> Result<(), String> {
        let src = self
            .path
            .lock()
            .await
            .clone()
            .ok_or("User database has no path")?;
        // The default backup lives in the home directory, whose parent may not
        // exist yet (0o700 on unix — the snapshot holds user data).
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ =
                        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
                }
            }
        }
        let tmp = format!("{}.tmp", path.to_string_lossy());
        // Hold the connection lock across checkpoint + copy: without it a
        // concurrent writer (or the driver's own checkpoint) can modify the
        // main file mid-copy and produce a torn backup that then replaces the
        // last good one.
        let guard = self.local.lock().await;
        let conn = guard
            .as_ref()
            .cloned()
            .ok_or("User database not initialized")?;
        // If a WAL is present, merge it into the main file so the copy is not
        // stale. Best-effort: a checkpoint failure still yields a usable (if
        // possibly slightly stale) backup rather than none at all.
        let wal_path = format!("{}-wal", src.to_string_lossy());
        if std::path::Path::new(&wal_path).exists() {
            if let Ok(mut stmt) = conn.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await {
                // PRAGMA returns a result row — drain it so the driver doesn't error.
                while let Ok(Some(_)) = stmt.next().await {}
            }
        }
        let _ = std::fs::remove_file(&tmp);
        tokio::fs::copy(&src, &tmp)
            .await
            .map_err(|e| e.to_string())?;
        // Keep the snapshot owner-only (it holds user data).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
        }
        // rename atomically replaces any existing backup on POSIX; the last good
        // backup must never be removed before the new one is in place.
        tokio::fs::rename(&tmp, path)
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    // ── Core operations ────────────────────────────────────

    pub async fn add_user(
        &self,
        username: &str,
        channel: Option<&ChannelRef>,
    ) -> Result<User, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let now = Self::now_ms();
        let uuid7 = uuid::Uuid::now_v7().to_string();
        let head_background_color = default_head_background_color(&uuid7);
        let message_animation = default_message_animation(&uuid7);

        conn.execute(
            "INSERT INTO users (uuid7, schema_version, username, flags, created_at, updated_at, head_background_color, message_animation, avatar_url)
             VALUES (?1, ?2, ?3, '{}', ?4, ?4, ?5, ?6, '')",
            turso::params![
                uuid7.clone(),
                SCHEMA_VERSION,
                username,
                now,
                head_background_color,
                message_animation,
            ],
        )
        .await?;

        if let Some(ch) = channel {
            // Turso/Limbo does not support INSERT OR IGNORE / ON CONFLICT.
            let exists = self
                .channel_exists(&uuid7, &ch.platform, &ch.channel_id)
                .await?;
            if !exists {
                conn.execute(
                    "INSERT INTO user_channels (user_uuid7, platform, channel_id, handle)
                     VALUES (?1, ?2, ?3, ?4)",
                    turso::params![
                        uuid7.clone(),
                        ch.platform.clone(),
                        ch.channel_id.clone(),
                        ch.handle.clone()
                    ],
                )
                .await?;
            }
        }

        self.get_user_by_uuid(&uuid7)
            .await?
            .ok_or("Failed to create user".into())
    }

    /// Find a user by (platform, channel_id) or handle. Returns existing user if found.
    pub async fn find_user_by_channel(
        &self,
        platform: &str,
        channel_id: &str,
        handle: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let target_handle = normalize_lookup_handle(handle);

        let mut rows = conn
            .query(
                "SELECT user_uuid7, channel_id, handle FROM user_channels WHERE platform = ?1",
                turso::params![platform],
            )
            .await?;
        let mut handle_match: Option<String> = None;
        while let Some(row) = rows.next().await? {
            let uuid7: String = row.get(0)?;
            let row_channel_id: String = row.get(1)?;
            if row_channel_id.eq_ignore_ascii_case(channel_id) {
                return self.get_user_by_uuid(&uuid7).await;
            }
            if handle_match.is_none() && !target_handle.is_empty() {
                let row_handle: Option<String> = row.get(2).unwrap_or_default();
                if row_handle
                    .map(|h| normalize_lookup_handle(&h) == target_handle)
                    .unwrap_or(false)
                {
                    handle_match = Some(uuid7);
                }
            }
        }
        if let Some(uuid7) = handle_match {
            return self.get_user_by_uuid(&uuid7).await;
        }

        if !target_handle.is_empty() {
            let mut rows = conn
                .query("SELECT uuid7, username FROM users", ())
                .await?;
            while let Some(row) = rows.next().await? {
                let uuid7: String = row.get(0)?;
                let username: String = row.get(1)?;
                if normalize_lookup_handle(&username) == target_handle {
                    return self.get_user_by_uuid(&uuid7).await;
                }
            }
        }

        Ok(None)
    }

    pub async fn get_user_by_uuid(
        &self,
        uuid7: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;

        let mut rows = conn.query(
            "SELECT uuid7, username, is_sponsor, is_moderator, is_admin, is_owner, score, merits, demerits, flags, created_at, updated_at, total_score, messages_sent, head_background_color, message_animation, avatar_url, accent_color, donation_total_ppp_micros, streams_attended, achievement_count, badge_count
             FROM users WHERE uuid7 = ?1",
            turso::params![uuid7],
        ).await?;

        if let Some(row) = rows.next().await? {
            let user_uuid: String = row.get(0)?;
            let username: String = row.get(1)?;
            let is_sponsor: i64 = row.get(2)?;
            let is_moderator: i64 = row.get(3)?;
            let is_admin: i64 = row.get(4)?;
            let is_owner: i64 = row.get(5)?;
            let score: i64 = row.get(6)?;
            let merits: i64 = row.get(7)?;
            let demerits: i64 = row.get(8)?;
            let flags: String = row.get(9)?;
            let created_at: i64 = row.get(10)?;
            let updated_at: i64 = row.get(11)?;
            let total_score: i64 = row.get(12)?;
            let messages_sent: i64 = row.get(13)?;
            let head_background_color: String = row.get(14)?;
            let message_animation: String = row.get(15)?;
            let avatar_url: String = row.get(16)?;
            let accent_color: String = row.get(17)?;
            let donation_total_ppp_micros: i64 = row.get(18)?;
            let streams_attended: i64 = row.get(19)?;
            let achievement_count: i64 = row.get(20)?;
            let badge_count: i64 = row.get(21)?;

            let channels = self.get_channels(&user_uuid).await?;
            let mut badge_rows = conn
                .query(
                    "SELECT e.slot, e.unlock_id, u.name \
                     FROM user_equipped e \
                     LEFT JOIN user_unlocks u \
                       ON u.user_uuid7 = e.user_uuid7 AND u.unlock_id = e.unlock_id \
                     WHERE e.user_uuid7 = ?1 AND e.slot LIKE 'badge_%' AND e.unlock_id != '' \
                     ORDER BY e.slot ASC",
                    turso::params![user_uuid.clone()],
                )
                .await?;
            let mut badge_shelf = Vec::new();
            while let Some(row) = badge_rows.next().await? {
                let slot: String = row.get(0)?;
                let unlock_id: String = row.get(1)?;
                let name: Option<String> = row.get(2)?;
                badge_shelf.push(UserBadge {
                    slot,
                    unlock_id,
                    name: name.unwrap_or_default(),
                });
            }
            let rank = self
                .compute_rank(
                    &user_uuid,
                    score as i32,
                    total_score as i32,
                    merits as i32,
                    demerits as i32,
                    messages_sent as i32,
                    created_at,
                )
                .await;

            Ok(Some(User {
                uuid7: user_uuid,
                username,
                is_sponsor: is_sponsor != 0,
                is_moderator: is_moderator != 0,
                is_admin: is_admin != 0,
                is_owner: is_owner != 0,
                score: score as i32,
                merits: merits as i32,
                demerits: demerits as i32,
                channels,
                flags,
                created_at,
                updated_at,
                total_score: total_score as i32,
                messages_sent: messages_sent as i32,
                rank,
                head_background_color,
                message_animation,
                avatar_url,
                accent_color,
                donation_total_ppp_micros,
                streams_attended: streams_attended as i32,
                achievement_count: achievement_count as i32,
                badge_count: badge_count as i32,
                badge_shelf,
            }))
        } else {
            Ok(None)
        }
    }

    async fn get_channels(
        &self,
        uuid7: &str,
    ) -> Result<Vec<ChannelRef>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn
            .query(
                "SELECT platform, channel_id, handle FROM user_channels WHERE user_uuid7 = ?1",
                turso::params![uuid7],
            )
            .await?;

        let mut channels = Vec::new();
        while let Some(row) = rows.next().await? {
            let platform: String = row.get(0)?;
            let channel_id: String = row.get(1)?;
            let handle: Option<String> = row.get(2)?;
            channels.push(ChannelRef {
                platform,
                channel_id,
                handle: handle.unwrap_or_default(),
            });
        }
        Ok(channels)
    }

    async fn channel_exists(
        &self,
        uuid7: &str,
        platform: &str,
        channel_id: &str,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn.query(
            "SELECT 1 FROM user_channels WHERE user_uuid7 = ?1 AND platform = ?2 AND channel_id = ?3",
            turso::params![uuid7, platform, channel_id],
        ).await?;
        Ok(rows.next().await?.is_some())
    }

    /// Delete a user and EVERY row that references them, atomically.
    ///
    /// Deletes the user's channels, their key-value entries and their rating
    /// history (both as recipient and as giver, so no orphaned history row
    /// survives pointing at a uuid that no longer exists). Wrapped in an
    /// IMMEDIATE transaction under `write_lock` so a partial failure can never
    /// leave the user deleted but their rows behind (or vice versa).
    pub async fn delete_user(&self, uuid7: &str) -> Result<bool, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let mut conn = self.conn().await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;

        let result = async {
            tx.execute(
                "DELETE FROM user_channels WHERE user_uuid7 = ?1",
                turso::params![uuid7],
            )
            .await?;
            tx.execute(
                "DELETE FROM user_values WHERE user_uuid7 = ?1",
                turso::params![uuid7],
            )
            .await?;
            tx.execute(
                "DELETE FROM rating_history WHERE recipient_uuid7 = ?1 OR giver_uuid7 = ?1",
                turso::params![uuid7],
            )
            .await?;
            tx.execute(
                "DELETE FROM user_achievements WHERE user_uuid7 = ?1",
                turso::params![uuid7],
            )
            .await?;
            tx.execute(
                "DELETE FROM user_unlocks WHERE user_uuid7 = ?1",
                turso::params![uuid7],
            )
            .await?;
            tx.execute(
                "DELETE FROM user_equipped WHERE user_uuid7 = ?1",
                turso::params![uuid7],
            )
            .await?;
            tx.execute(
                "DELETE FROM user_stream_attendance WHERE user_uuid7 = ?1",
                turso::params![uuid7],
            )
            .await?;
            let changed = tx
                .execute("DELETE FROM users WHERE uuid7 = ?1", turso::params![uuid7])
                .await?;
            Ok::<u64, turso::Error>(changed)
        }
        .await;

        match result {
            Ok(changed) => {
                tx.commit().await?;
                Ok(changed > 0)
            }
            Err(e) => {
                // Roll back explicitly: the Transaction panics if dropped
                // without finishing, and a half-applied delete is the exact
                // corruption this function exists to prevent.
                let _ = tx.rollback().await;
                Err(Box::new(e))
            }
        }
    }

    /// Merge the `secondary` account into `primary`, atomically.
    ///
    /// Everything the secondary owns is reassigned to the primary: channels
    /// (deduped on the `(user_uuid7, platform, channel_id)` primary key),
    /// key-value entries (the primary's existing value wins on a key
    /// collision), all rating history (as giver AND as recipient), and the
    /// score/counter totals (summed). Optionally the primary's username is
    /// overwritten and the secondary's roles copied over. The secondary row is
    /// then deleted. Runs inside one IMMEDIATE transaction under `write_lock`,
    /// so a failure can never leave a half-merged account behind.
    ///
    /// Takes plain strings/bools (no proto type) so it can be wired to a proto
    /// handler later without depending on the compiled proto revision.
    #[allow(dead_code)]
    pub async fn merge_users(
        &self,
        primary_uuid7: &str,
        secondary_uuid7: &str,
        username: Option<&str>,
        roles_from_secondary: bool,
    ) -> Result<(), String> {
        if primary_uuid7 == secondary_uuid7 {
            return Err("cannot merge a user into itself".to_string());
        }
        let _guard = self.write_lock.lock().await;
        let mut conn = self.conn().await.map_err(|e| e.to_string())?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .map_err(|e| e.to_string())?;

        let result: Result<(), String> = async {
            // 1. Load both users (both must exist).
            let mut rows = tx
                .query(
                    "SELECT username, is_sponsor, is_moderator, is_admin, is_owner \
                     FROM users WHERE uuid7 = ?1",
                    turso::params![primary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let Some(row) = rows.next().await.map_err(|e| e.to_string())? else {
                return Err("primary user not found".to_string());
            };
            let primary_username: String = row.get(0).map_err(|e| e.to_string())?;
            let p_sponsor: i64 = row.get(1).map_err(|e| e.to_string())?;
            let p_mod: i64 = row.get(2).map_err(|e| e.to_string())?;
            let p_admin: i64 = row.get(3).map_err(|e| e.to_string())?;
            let p_owner: i64 = row.get(4).map_err(|e| e.to_string())?;

            let mut rows = tx
                .query(
                    "SELECT is_sponsor, is_moderator, is_admin, is_owner, score, \
                     total_score, merits, demerits, messages_sent, donation_total_ppp_micros \
                     FROM users WHERE uuid7 = ?1",
                    turso::params![secondary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let Some(row) = rows.next().await.map_err(|e| e.to_string())? else {
                return Err("secondary user not found".to_string());
            };
            let s_sponsor: i64 = row.get(0).map_err(|e| e.to_string())?;
            let s_mod: i64 = row.get(1).map_err(|e| e.to_string())?;
            let s_admin: i64 = row.get(2).map_err(|e| e.to_string())?;
            let s_owner: i64 = row.get(3).map_err(|e| e.to_string())?;
            let s_score: i64 = row.get(4).map_err(|e| e.to_string())?;
            let s_total: i64 = row.get(5).map_err(|e| e.to_string())?;
            let s_merit: i64 = row.get(6).map_err(|e| e.to_string())?;
            let s_demerit: i64 = row.get(7).map_err(|e| e.to_string())?;
            let s_msg: i64 = row.get(8).map_err(|e| e.to_string())?;
            let s_donation: i64 = row.get(9).map_err(|e| e.to_string())?;

            // 2. Move channels. turso rejects INSERT OR IGNORE / ON CONFLICT, so
            //    skip any (platform, channel_id) the primary already has before
            //    inserting (the PK is (user_uuid7, platform, channel_id)).
            let mut rows = tx
                .query(
                    "SELECT platform, channel_id, handle FROM user_channels WHERE user_uuid7 = ?1",
                    turso::params![secondary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let mut channels: Vec<(String, String, String)> = Vec::new();
            while let Some(row) = rows.next().await.map_err(|e| e.to_string())? {
                let handle: Option<String> = row.get(2).map_err(|e| e.to_string())?;
                channels.push((
                    row.get(0).map_err(|e| e.to_string())?,
                    row.get(1).map_err(|e| e.to_string())?,
                    handle.unwrap_or_default(),
                ));
            }
            for (platform, channel_id, handle) in channels {
                let mut existing = tx
                    .query(
                        "SELECT 1 FROM user_channels \
                         WHERE user_uuid7 = ?1 AND platform = ?2 AND channel_id = ?3",
                        turso::params![primary_uuid7, platform.clone(), channel_id.clone()],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if existing.next().await.map_err(|e| e.to_string())?.is_none() {
                    tx.execute(
                        "INSERT INTO user_channels (user_uuid7, platform, channel_id, handle) \
                         VALUES (?1, ?2, ?3, ?4)",
                        turso::params![primary_uuid7, platform, channel_id, handle],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                }
            }
            tx.execute(
                "DELETE FROM user_channels WHERE user_uuid7 = ?1",
                turso::params![secondary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;

            // 3. Move user_values; the primary's value wins on a key collision.
            let mut rows = tx
                .query(
                    "SELECT key, value, updated_at FROM user_values WHERE user_uuid7 = ?1",
                    turso::params![secondary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let mut values: Vec<(String, String, i64)> = Vec::new();
            while let Some(row) = rows.next().await.map_err(|e| e.to_string())? {
                values.push((
                    row.get(0).map_err(|e| e.to_string())?,
                    row.get(1).map_err(|e| e.to_string())?,
                    row.get(2).map_err(|e| e.to_string())?,
                ));
            }
            for (key, value, updated_at) in values {
                let mut existing = tx
                    .query(
                        "SELECT 1 FROM user_values WHERE user_uuid7 = ?1 AND key = ?2",
                        turso::params![primary_uuid7, key.clone()],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if existing.next().await.map_err(|e| e.to_string())?.is_none() {
                    tx.execute(
                        "INSERT INTO user_values (user_uuid7, key, value, updated_at) \
                         VALUES (?1, ?2, ?3, ?4)",
                        turso::params![primary_uuid7, key, value, updated_at],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                }
            }
            tx.execute(
                "DELETE FROM user_values WHERE user_uuid7 = ?1",
                turso::params![secondary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;

            // 4. Reassign rating history in both directions.
            tx.execute(
                "UPDATE rating_history SET recipient_uuid7 = ?1 WHERE recipient_uuid7 = ?2",
                turso::params![primary_uuid7, secondary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;
            tx.execute(
                "UPDATE rating_history SET giver_uuid7 = ?1 WHERE giver_uuid7 = ?2",
                turso::params![primary_uuid7, secondary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;

            // 4b. Union achievements: primary's timestamp/source win on collision.
            let mut rows = tx
                .query(
                    "SELECT achievement_id, awarded_at, source FROM user_achievements WHERE user_uuid7 = ?1",
                    turso::params![secondary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let mut achievements: Vec<(String, i64, String)> = Vec::new();
            while let Some(row) = rows.next().await.map_err(|e| e.to_string())? {
                achievements.push((
                    row.get(0).map_err(|e| e.to_string())?,
                    row.get(1).map_err(|e| e.to_string())?,
                    row.get(2).map_err(|e| e.to_string())?,
                ));
            }
            for (achievement_id, awarded_at, source) in achievements {
                let mut existing = tx
                    .query(
                        "SELECT 1 FROM user_achievements WHERE user_uuid7 = ?1 AND achievement_id = ?2",
                        turso::params![primary_uuid7, achievement_id.clone()],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if existing.next().await.map_err(|e| e.to_string())?.is_none() {
                    tx.execute(
                        "INSERT INTO user_achievements (user_uuid7, achievement_id, awarded_at, source) \
                         VALUES (?1, ?2, ?3, ?4)",
                        turso::params![primary_uuid7, achievement_id, awarded_at, source],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                }
            }
            tx.execute(
                "DELETE FROM user_achievements WHERE user_uuid7 = ?1",
                turso::params![secondary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;

            // 4c. Union unlocks: primary's timestamp/source win on collision;
            //     secondary fills in missing slot/name metadata on the collision.
            let mut rows = tx
                .query(
                    "SELECT unlock_id, unlocked_at, source, slot, name FROM user_unlocks WHERE user_uuid7 = ?1",
                    turso::params![secondary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let mut unlocks: Vec<(String, i64, String, String, String)> = Vec::new();
            while let Some(row) = rows.next().await.map_err(|e| e.to_string())? {
                unlocks.push((
                    row.get(0).map_err(|e| e.to_string())?,
                    row.get(1).map_err(|e| e.to_string())?,
                    row.get(2).map_err(|e| e.to_string())?,
                    row.get(3).map_err(|e| e.to_string())?,
                    row.get(4).map_err(|e| e.to_string())?,
                ));
            }
            for (unlock_id, unlocked_at, source, slot, name) in unlocks {
                let mut existing = tx
                    .query(
                        "SELECT 1 FROM user_unlocks WHERE user_uuid7 = ?1 AND unlock_id = ?2",
                        turso::params![primary_uuid7, unlock_id.clone()],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if existing.next().await.map_err(|e| e.to_string())?.is_none() {
                    tx.execute(
                        "INSERT INTO user_unlocks (user_uuid7, unlock_id, unlocked_at, source, slot, name) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                        turso::params![primary_uuid7, unlock_id, unlocked_at, source, slot, name],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                } else {
                    tx.execute(
                        "UPDATE user_unlocks SET \
                         slot = CASE WHEN slot = '' THEN ?3 ELSE slot END, \
                         name = CASE WHEN name = '' THEN ?4 ELSE name END \
                         WHERE user_uuid7 = ?1 AND unlock_id = ?2",
                        turso::params![primary_uuid7, unlock_id, slot, name],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                }
            }
            tx.execute(
                "DELETE FROM user_unlocks WHERE user_uuid7 = ?1",
                turso::params![secondary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;

            // 4d. Equipped: primary wins per-slot conflict; move the rest.
            let mut rows = tx
                .query(
                    "SELECT slot, unlock_id, updated_at FROM user_equipped WHERE user_uuid7 = ?1",
                    turso::params![secondary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let mut equipped: Vec<(String, String, i64)> = Vec::new();
            while let Some(row) = rows.next().await.map_err(|e| e.to_string())? {
                equipped.push((
                    row.get(0).map_err(|e| e.to_string())?,
                    row.get(1).map_err(|e| e.to_string())?,
                    row.get(2).map_err(|e| e.to_string())?,
                ));
            }
            for (slot, unlock_id, updated_at) in equipped {
                let mut existing = tx
                    .query(
                        "SELECT 1 FROM user_equipped WHERE user_uuid7 = ?1 AND slot = ?2",
                        turso::params![primary_uuid7, slot.clone()],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if existing.next().await.map_err(|e| e.to_string())?.is_none() {
                    tx.execute(
                        "INSERT INTO user_equipped (user_uuid7, slot, unlock_id, updated_at) \
                         VALUES (?1, ?2, ?3, ?4)",
                        turso::params![primary_uuid7, slot, unlock_id, updated_at],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                }
            }
            tx.execute(
                "DELETE FROM user_equipped WHERE user_uuid7 = ?1",
                turso::params![secondary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;

            // 4e. Attendance: union deduped on (user_uuid7, stream_uuid7).
            let mut rows = tx
                .query(
                    "SELECT stream_uuid7, first_seen_at FROM user_stream_attendance WHERE user_uuid7 = ?1",
                    turso::params![secondary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let mut attendance: Vec<(String, i64)> = Vec::new();
            while let Some(row) = rows.next().await.map_err(|e| e.to_string())? {
                attendance.push((
                    row.get(0).map_err(|e| e.to_string())?,
                    row.get(1).map_err(|e| e.to_string())?,
                ));
            }
            for (stream_uuid7, first_seen_at) in attendance {
                let mut existing = tx
                    .query(
                        "SELECT 1 FROM user_stream_attendance WHERE user_uuid7 = ?1 AND stream_uuid7 = ?2",
                        turso::params![primary_uuid7, stream_uuid7.clone()],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if existing.next().await.map_err(|e| e.to_string())?.is_none() {
                    tx.execute(
                        "INSERT INTO user_stream_attendance (user_uuid7, stream_uuid7, first_seen_at) \
                         VALUES (?1, ?2, ?3)",
                        turso::params![primary_uuid7, stream_uuid7, first_seen_at],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                }
            }
            tx.execute(
                "DELETE FROM user_stream_attendance WHERE user_uuid7 = ?1",
                turso::params![secondary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;

            // 5-7. Sum counters, optionally rename and copy roles, in one write.
            // streams_attended is recomputed from the deduped attendance rows to
            // avoid double-counting shared streams; donation totals sum.""
            let final_username = match username {
                Some(u) if !u.is_empty() => u.to_string(),
                _ => primary_username,
            };
            let (sponsor, moderator, admin, owner) = if roles_from_secondary {
                (s_sponsor, s_mod, s_admin, s_owner)
            } else {
                (p_sponsor, p_mod, p_admin, p_owner)
            };
            let mut count_rows = tx
                .query(
                    "SELECT COUNT(*) FROM user_stream_attendance WHERE user_uuid7 = ?1",
                    turso::params![primary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let streams_attended: i64 = match count_rows.next().await.map_err(|e| e.to_string())? {
                Some(row) => row.get(0).map_err(|e| e.to_string())?,
                None => 0,
            };
            tx.execute(
                "UPDATE users SET username = ?1, is_sponsor = ?2, is_moderator = ?3, \
                 is_admin = ?4, is_owner = ?5, score = score + ?6, \
                 total_score = total_score + ?7, merits = merits + ?8, \
                 demerits = demerits + ?9, messages_sent = messages_sent + ?10, \
                 donation_total_ppp_micros = donation_total_ppp_micros + ?11, \
                 streams_attended = ?12, updated_at = ?13 WHERE uuid7 = ?14",
                turso::params![
                    final_username,
                    sponsor,
                    moderator,
                    admin,
                    owner,
                    s_score,
                    s_total,
                    s_merit,
                    s_demerit,
                    s_msg,
                    s_donation,
                    streams_attended,
                    Self::now_ms(),
                    primary_uuid7,
                ],
            )
            .await
            .map_err(|e| e.to_string())?;

            // Recompute derived achievement/badge counters from the merged tables.
            let mut count_rows = tx
                .query(
                    "SELECT COUNT(*) FROM user_achievements WHERE user_uuid7 = ?1",
                    turso::params![primary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let achievement_count: i64 = match count_rows.next().await.map_err(|e| e.to_string())? {
                Some(row) => row.get(0).map_err(|e| e.to_string())?,
                None => 0,
            };
            let mut count_rows = tx
                .query(
                    "SELECT COUNT(*) FROM user_unlocks WHERE user_uuid7 = ?1 AND slot = 'badge'",
                    turso::params![primary_uuid7],
                )
                .await
                .map_err(|e| e.to_string())?;
            let badge_count: i64 = match count_rows.next().await.map_err(|e| e.to_string())? {
                Some(row) => row.get(0).map_err(|e| e.to_string())?,
                None => 0,
            };
            tx.execute(
                "UPDATE users SET achievement_count = ?1, badge_count = ?2 WHERE uuid7 = ?3",
                turso::params![achievement_count, badge_count, primary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;

            // 8. Drop the now-empty secondary row.
            tx.execute(
                "DELETE FROM users WHERE uuid7 = ?1",
                turso::params![secondary_uuid7],
            )
            .await
            .map_err(|e| e.to_string())?;

            Ok(())
        }
        .await;

        match result {
            Ok(()) => {
                tx.commit().await.map_err(|e| e.to_string())?;
                Ok(())
            }
            Err(e) => {
                let _ = tx.rollback().await;
                Err(e)
            }
        }
    }

    pub async fn adjust_score(
        &self,
        uuid7: &str,
        delta: i32,
        is_merit: bool,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };

        if is_merit {
            // A merit earns score: it bumps the spendable score, the
            // lifetime total, and the merits counter.
            user.score = user.score.saturating_add(delta);
            user.total_score = user.total_score.saturating_add(delta);
            user.merits = user.merits.saturating_add(1);
        } else {
            // A demerit is a slap on the wrist: it records the demerit
            // counter and the history event (which feeds the user's rank) but
            // NEVER touches score or total_score.
            user.demerits = user.demerits.saturating_add(1);
        }
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;

        self.get_user_by_uuid(uuid7).await
    }

    /// Score-only adjustment: changes `score` by `delta` WITHOUT incrementing the
    /// `merits`/`demerits` counters (which track human ratings) and
    /// WITHOUT the 24h rating cooldown. Used by the automated scorer so real
    /// configured deltas apply without corrupting the rating counters.
    pub async fn adjust_score_only(
        &self,
        uuid7: &str,
        delta: i32,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };

        // Positive deltas are EARNED — they bump both the spendable score and
        // the lifetime total. Negative deltas (penalties) only reduce the
        // spendable balance; the lifetime total records what was earned, never
        // what was spent or penalized.
        user.score = user.score.saturating_add(delta);
        if delta >= 0 {
            user.total_score = user.total_score.saturating_add(delta);
        }
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;

        self.get_user_by_uuid(uuid7).await
    }

    /// Increment a user's `messages_sent` counter by 1 (the engine calls this
    /// on every chat message it ingests for that user). A rank factor.
    pub async fn increment_messages_sent(
        &self,
        uuid7: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        user.messages_sent = user.messages_sent.saturating_add(1);
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;

        self.get_user_by_uuid(uuid7).await
    }

    /// Charge a module's price: deduct `amount` from the user's CURRENT score,
    /// but only if they have at least that much (guarded — score never goes
    /// negative). The lifetime `total_score` is untouched. Returns the updated
    /// user on success, or `None` when the user is missing or lacks the funds.
    ///
    /// The check-then-write happens under the shared `write_lock` (via the
    /// read-modify-write `persist_user`), which is what closes the double-spend
    /// window: all score mutations serialize on that lock, so the balance read
    /// cannot be raced by a concurrent deduct.
    pub async fn deduct_score(
        &self,
        uuid7: &str,
        amount: i32,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        if amount <= 0 {
            return self.get_user_by_uuid(uuid7).await;
        }
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        if user.score < amount {
            return Ok(None);
        }
        user.score -= amount;
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;

        self.get_user_by_uuid(uuid7).await
    }

    /// The user's rank on the 0-1 scale.
    ///
    /// ```text
    /// reputation =
    ///     (decayed_merits × w_comm)
    ///   + (total_score / score_divisor)
    ///   + min(messages_sent / msg_ref, 1.0) × w_act
    ///   - (decayed_demerits × rep_base)
    ///   - (demerits / max(messages_sent, 1)) × rep_density_w
    /// rank = 1 / (1 + e^(-steepness × reputation))
    /// ```
    ///
    /// Merits, lifetime score and message activity drive the rank UP;
    /// demerits drive it down, and the density term
    /// (`demerits / max(messages_sent, 1)`) is the harsh lever — a
    /// low-activity user with many demerits is crushed toward 0, while a
    /// high-activity user with a few demerits is barely touched. Account age
    /// is de-emphasised (decay weights are near-flat and never reach 0). The
    /// 0-1 number is for logic; tier NAMES are a display concern derived from
    /// the root `rank_chart.json`.
    #[allow(clippy::too_many_arguments)]
    pub async fn compute_rank(
        &self,
        uuid7: &str,
        _score: i32,
        total_score: i32,
        _merits: i32,
        demerits: i32,
        messages_sent: i32,
        _created_at: i64,
    ) -> f32 {
        let mut cfg = self.rank_config().await;
        // Defense in depth: `RankConfig::load` already sanitizes, but the
        // formula must never emit NaN/inf even if an unsanitized config
        // reached it (0 divisor, non-finite weight, etc.).
        cfg.sanitize();
        let now = Self::now_ms();
        let age_days = |ts: i64| -> u32 {
            let ms = now.saturating_sub(ts).max(0);
            (ms / 86_400_000) as u32
        };

        // Decayed event counts from rating_history. `.ok()` drops the non-Send
        // error type immediately so this future stays Send (the connection
        // itself is Send).
        let mut merit_weighted = 0.0_f32;
        let mut demerit_weighted = 0.0_f32;
        let conn = self.conn().await.ok();
        if let Some(conn) = conn {
            if let Ok(mut rows) = conn
                .query(
                    "SELECT kind, created_at FROM rating_history WHERE recipient_uuid7 = ?1",
                    turso::params![uuid7],
                )
                .await
            {
                while let Ok(Some(row)) = rows.next().await {
                    let kind: String = row.get(0).unwrap_or_default();
                    let ts: i64 = row.get(1).unwrap_or(0);
                    let w = cfg.weight_for_age(age_days(ts));
                    match kind.as_str() {
                        "merit" => merit_weighted += w,
                        "demerit" => demerit_weighted += w,
                        _ => {}
                    }
                }
            }
        }

        // Reputation (can be negative). Account age is NOT a divisor here —
        // standing comes from what the user has earned, not how old they are.
        let messages = messages_sent.max(1) as f32;
        let reputation = (merit_weighted * cfg.w_comm)
            + (total_score as f32 / cfg.score_divisor)
            + ((messages / cfg.msg_ref).min(1.0) * cfg.w_act)
            - (demerit_weighted * cfg.rep_base)
            - ((demerits as f32 / messages) * cfg.rep_density_w);

        // Sigmoid shifted by `offset = ln((1 - neutral_rank) / neutral_rank)`
        // so reputation 0 maps to `neutral_rank` (default 0.3) instead of 0.5:
        // deep negative reputation → ~0; strong positive → ~1.
        let neutral = cfg.neutral_rank.clamp(0.01, 0.99);
        let offset = ((1.0 - neutral) / neutral).ln();
        let e = reputation * cfg.steepness - offset;
        if e >= 0.0 {
            1.0 / (1.0 + (-e).exp())
        } else {
            // Numerically stable for large negative arguments.
            let ex = e.exp();
            ex / (1.0 + ex)
        }
    }

    /// A user's rating history: every merit/demerit event with giver, date
    /// and reason. Returns EVERYTHING on record (the caller decides how much to
    /// show); only the rank calculation restricts itself to the decay window.
    pub async fn get_rating_history(
        &self,
        recipient_uuid7: &str,
        kind_filter: &str,
        limit: i32,
        offset: i32,
    ) -> Result<Vec<crate::proto::RatingHistoryEntry>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let limit = if limit <= 0 { 100 } else { limit };
        let offset = if offset < 0 { 0 } else { offset };

        let sql = if kind_filter.is_empty() {
            "SELECT uuid7, giver_uuid7, kind, platform, handle, reason, created_at
             FROM rating_history WHERE recipient_uuid7 = ?1
             ORDER BY created_at DESC LIMIT ?2 OFFSET ?3"
        } else {
            "SELECT uuid7, giver_uuid7, kind, platform, handle, reason, created_at
             FROM rating_history WHERE recipient_uuid7 = ?1 AND kind = ?4
             ORDER BY created_at DESC LIMIT ?2 OFFSET ?3"
        };
        let mut rows = conn
            .query(
                sql,
                turso::params![recipient_uuid7, limit, offset, kind_filter],
            )
            .await?;

        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            out.push(crate::proto::RatingHistoryEntry {
                uuid7: row.get(0).unwrap_or_default(),
                giver_uuid7: row.get(1).unwrap_or_default(),
                kind: row.get(2).unwrap_or_default(),
                platform: row.get(3).unwrap_or_default(),
                handle: row.get(4).unwrap_or_default(),
                reason: row.get(5).unwrap_or_default(),
                created_at: row.get(6).unwrap_or_default(),
            });
        }
        Ok(out)
    }

    /// Merit or demerit a user. For a DEMERIT the 24h cooldown is
    /// enforced atomically: the history row is inserted only when no demerit
    /// from the same giver to this recipient exists within the last 24 hours.
    /// The check and the insert run inside one IMMEDIATE transaction, and
    /// `write_lock` serializes transactions (every clone of this service shares
    /// one underlying connection, so without the lock two `BEGIN`s would nest
    /// rather than serialize). Concurrent demerits therefore cannot both
    /// pass the check. Merits are unlimited.
    pub async fn rate_user(
        &self,
        giver_uuid7: &str,
        recipient_uuid7: &str,
        is_merit: bool,
        platform: &str,
        handle: &str,
        reason: &str,
    ) -> Result<RatingOutcome, Box<dyn std::error::Error>> {
        let now = Self::now_ms();
        let kind = if is_merit {
            "merit"
        } else {
            "demerit"
        };
        let id = uuid::Uuid::now_v7().to_string();

        if is_merit {
            let conn = self.conn().await?;
            conn.execute(
                "INSERT INTO rating_history (uuid7, giver_uuid7, recipient_uuid7, kind, platform, handle, reason, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                turso::params![id, giver_uuid7, recipient_uuid7, kind, platform, handle, reason, now],
            )
            .await?;
        } else {
            // 24h cooldown, check+insert atomic under one transaction.
            let _guard = self.write_lock.lock().await;
            let mut conn = self.conn().await?;
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await?;

            let result = async {
                let mut rows = tx
                    .query(
                        "SELECT 1 FROM rating_history
                         WHERE giver_uuid7 = ?1 AND recipient_uuid7 = ?2 AND kind = 'demerit'
                           AND created_at > ?3 LIMIT 1",
                        turso::params![giver_uuid7, recipient_uuid7, now - 86400000],
                    )
                    .await?;
                if rows.next().await?.is_some() {
                    return Ok::<bool, turso::Error>(false);
                }
                tx.execute(
                    "INSERT INTO rating_history (uuid7, giver_uuid7, recipient_uuid7, kind, platform, handle, reason, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    turso::params![id, giver_uuid7, recipient_uuid7, kind, platform, handle, reason, now],
                )
                .await?;
                Ok(true)
            }
            .await;

            match result {
                Ok(true) => tx.commit().await?,
                Ok(false) => {
                    tx.rollback().await?;
                    return Ok(RatingOutcome {
                        applied: false,
                        message: format!(
                            "demerit cooldown: you already demerited {} within the last 24 hours",
                            handle
                        ),
                    });
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    return Err(Box::new(e));
                }
            }
        }

        self.adjust_score(recipient_uuid7, 1, is_merit)
            .await?;
        Ok(RatingOutcome {
            applied: true,
            message: format!("{} applied", kind),
        })
    }

    pub async fn add_channel(
        &self,
        uuid7: &str,
        channel: Option<&ChannelRef>,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let Some(channel) = channel else {
            return self.get_user_by_uuid(uuid7).await;
        };
        let conn = self.conn().await?;
        let exists = self
            .channel_exists(uuid7, &channel.platform, &channel.channel_id)
            .await?;
        if !exists {
            conn.execute(
                "INSERT INTO user_channels (user_uuid7, platform, channel_id, handle)
                 VALUES (?1, ?2, ?3, ?4)",
                turso::params![
                    uuid7,
                    channel.platform.clone(),
                    channel.channel_id.clone(),
                    channel.handle.clone()
                ],
            )
            .await?;
        }
        self.get_user_by_uuid(uuid7).await
    }

    pub async fn remove_channel(
        &self,
        uuid7: &str,
        platform: &str,
        channel_id: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        conn.execute(
            "DELETE FROM user_channels WHERE user_uuid7 = ?1 AND platform = ?2 AND channel_id = ?3",
            turso::params![uuid7, platform, channel_id],
        )
        .await?;
        self.get_user_by_uuid(uuid7).await
    }

    /// Change a user's display username. Used by the TUI's rename action via
    /// the reserved WriteUserValue bridge (no proto op yet).
    pub async fn set_username(
        &self,
        uuid7: &str,
        username: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let username = username.trim();
        if username.is_empty() {
            return Ok(None);
        }
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        user.username = username.to_string();
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;
        self.get_user_by_uuid(uuid7).await
    }

    pub async fn set_avatar(
        &self,
        uuid7: &str,
        avatar_url: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let avatar_url = avatar_url.trim();
        if avatar_url.is_empty() {
            return Ok(None);
        }
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        if user.avatar_url == avatar_url {
            return Ok(Some(user));
        }
        user.avatar_url = avatar_url.to_string();
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;
        self.get_user_by_uuid(uuid7).await
    }

    pub async fn set_accent_color(
        &self,
        uuid7: &str,
        accent_color: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let accent_color = accent_color.trim();
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        if user.accent_color == accent_color {
            return Ok(Some(user));
        }
        user.accent_color = accent_color.to_string();
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;
        self.get_user_by_uuid(uuid7).await
    }

    /// Set the user's primary/user-info colour (`head_background_color`). Empty
    /// clears it back to the theme/default fallback.
    pub async fn set_head_background_color(
        &self,
        uuid7: &str,
        head_background_color: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let head_background_color = head_background_color.trim();
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        if user.head_background_color == head_background_color {
            return Ok(Some(user));
        }
        user.head_background_color = head_background_color.to_string();
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;
        self.get_user_by_uuid(uuid7).await
    }

    pub async fn update_flags(
        &self,
        uuid7: &str,
        flags: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        user.flags = flags.to_string();
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;
        self.get_user_by_uuid(uuid7).await
    }

    /// Parse a user's `flags` JSON text into an object map, tolerating malformed
    /// or non-object values (they become an empty map).
    fn flags_object(flags: &str) -> serde_json::Map<String, serde_json::Value> {
        match serde_json::from_str::<serde_json::Value>(flags) {
            Ok(serde_json::Value::Object(map)) => map,
            _ => serde_json::Map::new(),
        }
    }

    /// Set the per-user global block. Stores a `"blocked"` key inside the
    /// `flags` JSON text column as `{"reason", "at" (epoch ms), "by"}` where
    /// `by_json` is the acting moderator as JSON (kept structured when it
    /// parses, otherwise stored as a plain string). Returns the updated user, or
    /// `None` when the user does not exist.
    pub async fn set_block(
        &self,
        uuid7: &str,
        reason: &str,
        by_json: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let Some(user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        let mut flags = Self::flags_object(&user.flags);
        let by = serde_json::from_str::<serde_json::Value>(by_json)
            .unwrap_or_else(|_| serde_json::Value::String(by_json.to_string()));
        flags.insert(
            "blocked".to_string(),
            serde_json::json!({
                "reason": reason,
                "at": Self::now_ms(),
                "by": by,
            }),
        );
        self.write_flags(uuid7, &serde_json::Value::Object(flags).to_string())
            .await
    }

    /// Clear the per-user global block by removing the `"blocked"` key from the
    /// `flags` JSON text column. Returns the updated user, or `None` when the
    /// user does not exist.
    pub async fn clear_block(
        &self,
        uuid7: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let Some(user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        let mut flags = Self::flags_object(&user.flags);
        flags.remove("blocked");
        self.write_flags(uuid7, &serde_json::Value::Object(flags).to_string())
            .await
    }

    /// Persist a full replacement `flags` blob for a user. Uses the read-modify-
    /// write DELETE + INSERT discipline the RP module documents: turso 0.1.0's
    /// `UPDATE` can silently fail to commit, so the row is deleted and re-inserted
    /// with every column (all derived from the row we just read). Serialized by
    /// the shared `write_lock` like the other multi-statement mutations.
    async fn write_flags(
        &self,
        uuid7: &str,
        flags: &str,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let Some(user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        let conn = self.conn().await?;
        conn.execute("DELETE FROM users WHERE uuid7 = ?1", turso::params![uuid7])
            .await?;
        conn.execute(
            "INSERT INTO users (uuid7, schema_version, username, is_sponsor, is_moderator, is_admin, is_owner, score, merits, demerits, flags, created_at, updated_at, total_score, messages_sent, head_background_color, message_animation, avatar_url, accent_color, donation_total_ppp_micros, streams_attended, achievement_count, badge_count)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23)",
            turso::params![
                user.uuid7,
                SCHEMA_VERSION as i64,
                user.username,
                user.is_sponsor as i64,
                user.is_moderator as i64,
                user.is_admin as i64,
                user.is_owner as i64,
                user.score as i64,
                user.merits as i64,
                user.demerits as i64,
                flags,
                user.created_at,
                Self::now_ms(),
                user.total_score as i64,
                user.messages_sent as i64,
                user.head_background_color,
                user.message_animation,
                user.avatar_url,
                user.accent_color,
                user.donation_total_ppp_micros,
                user.streams_attended as i64,
                user.achievement_count as i64,
                user.badge_count as i64,
            ],
        )
        .await?;
        self.get_user_by_uuid(uuid7).await
    }

    /// Persist a full `users` row via DELETE + INSERT — the turso 0.1.x-safe
    /// alternative to `UPDATE`, which can silently fail to commit (see
    /// [`write_flags`]; the RP module hit the same bug). The caller holds
    /// `write_lock`, has already read the row into `user`, mutated it in memory
    /// and set `updated_at`. Returns nothing; callers re-read for the canonical
    /// record (rank is recomputed on read).
    async fn persist_user(&self, user: &User) -> Result<(), Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        conn.execute(
            "DELETE FROM users WHERE uuid7 = ?1",
            turso::params![user.uuid7.clone()],
        )
        .await?;
        conn.execute(
            "INSERT INTO users (uuid7, schema_version, username, is_sponsor, is_moderator, is_admin, is_owner, score, merits, demerits, flags, created_at, updated_at, total_score, messages_sent, head_background_color, message_animation, avatar_url, accent_color, donation_total_ppp_micros, streams_attended, achievement_count, badge_count)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23)",
            turso::params![
                user.uuid7.clone(),
                SCHEMA_VERSION as i64,
                user.username.clone(),
                user.is_sponsor as i64,
                user.is_moderator as i64,
                user.is_admin as i64,
                user.is_owner as i64,
                user.score as i64,
                user.merits as i64,
                user.demerits as i64,
                user.flags.clone(),
                user.created_at,
                user.updated_at,
                user.total_score as i64,
                user.messages_sent as i64,
                user.head_background_color.clone(),
                user.message_animation.clone(),
                user.avatar_url.clone(),
                user.accent_color.clone(),
                user.donation_total_ppp_micros,
                user.streams_attended as i64,
                user.achievement_count as i64,
                user.badge_count as i64,
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn set_roles(
        &self,
        uuid7: &str,
        is_sponsor: bool,
        is_moderator: bool,
        is_admin: bool,
        is_owner: bool,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        user.is_sponsor = is_sponsor;
        user.is_moderator = is_moderator;
        user.is_admin = is_admin;
        user.is_owner = is_owner;
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;
        self.get_user_by_uuid(uuid7).await
    }

    // ── User value control (key-value per user) ─────────────

    pub async fn write_user_value(
        &self,
        uuid7: &str,
        key: &str,
        value: &str,
    ) -> Result<Option<String>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        // Ensure the user exists first.
        if self.get_user_by_uuid(uuid7).await?.is_none() {
            return Ok(None);
        }
        // Upsert without ON CONFLICT (unsupported in turso/Limbo).
        let exists = {
            let mut rows = conn
                .query(
                    "SELECT 1 FROM user_values WHERE user_uuid7 = ?1 AND key = ?2",
                    turso::params![uuid7, key],
                )
                .await?;
            rows.next().await?.is_some()
        };
        if exists {
            conn.execute(
                "UPDATE user_values SET value = ?3, updated_at = ?4 WHERE user_uuid7 = ?1 AND key = ?2",
                turso::params![uuid7, key, value, Self::now_ms()],
            ).await?;
        } else {
            conn.execute(
                "INSERT INTO user_values (user_uuid7, key, value, updated_at) VALUES (?1, ?2, ?3, ?4)",
                turso::params![uuid7, key, value, Self::now_ms()],
            ).await?;
        }
        Ok(Some(value.to_string()))
    }

    pub async fn read_user_value(
        &self,
        uuid7: &str,
        key: &str,
    ) -> Result<Option<String>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn
            .query(
                "SELECT value FROM user_values WHERE user_uuid7 = ?1 AND key = ?2",
                turso::params![uuid7, key],
            )
            .await?;
        if let Some(row) = rows.next().await? {
            Ok(Some(row.get::<String>(0)?))
        } else {
            Ok(None)
        }
    }

    pub async fn delete_user_value(
        &self,
        uuid7: &str,
        key: &str,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let changed = conn
            .execute(
                "DELETE FROM user_values WHERE user_uuid7 = ?1 AND key = ?2",
                turso::params![uuid7, key],
            )
            .await?;
        Ok(changed > 0)
    }

    pub async fn list_user_values(
        &self,
        uuid7: &str,
    ) -> Result<Vec<(String, String)>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn
            .query(
                "SELECT key, value FROM user_values WHERE user_uuid7 = ?1 ORDER BY key",
                turso::params![uuid7],
            )
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let key: String = row.get(0)?;
            let value: String = row.get(1)?;
            out.push((key, value));
        }
        Ok(out)
    }

    /// Deep-merge a JSON patch into the user's `"user_config"` value.
    ///
    /// Objects merge recursively, `null` deletes a key, arrays/scalars replace.
    /// Empty module objects are pruned and keys are canonically sorted so the
    /// stored JSON is deterministic. Serialized under `write_lock` so two
    /// modules patching the same user cannot lose each other's updates.
    pub async fn update_user_config(
        &self,
        uuid7: &str,
        patch_json: &str,
    ) -> Result<Option<String>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        if self.get_user_by_uuid(uuid7).await?.is_none() {
            return Ok(None);
        }

        let existing = self
            .read_user_value(uuid7, "user_config")
            .await?
            .unwrap_or_else(|| "{}".to_string());
        let mut merged = match serde_json::from_str::<serde_json::Value>(&existing) {
            Ok(serde_json::Value::Object(map)) => map,
            Ok(_) => return Err("stored user_config is not a JSON object".into()),
            Err(e) => return Err(format!("invalid stored user_config: {}", e).into()),
        };

        let patch = match serde_json::from_str::<serde_json::Value>(patch_json) {
            Ok(serde_json::Value::Object(map)) => map,
            Ok(_) => return Err("user_config patch must be a JSON object".into()),
            Err(e) => return Err(format!("invalid user_config patch: {}", e).into()),
        };

        merge_config_object(&mut merged, &patch);
        prune_empty_config_objects(&mut merged);
        let canonical = canonicalize_config_value(&serde_json::Value::Object(merged));
        let serialized = serde_json::to_string(&canonical)?;
        self.write_user_value(uuid7, "user_config", &serialized)
            .await?;
        Ok(Some(serialized))
    }

    // ── Bans & timeouts ───────────────────────────────────

    /// The documented 250-char ceiling for a ban/timeout reason.
    const REASON_MAX_CHARS: usize = 250;

    fn truncate_reason(reason: &str) -> String {
        reason.chars().take(Self::REASON_MAX_CHARS).collect()
    }

    /// Ban a user. Returns the created [`BanRecord`], or `None` when the user
    /// does not exist. Serialized by `write_lock` so the check-then-insert is
    /// atomic under concurrency.
    pub async fn ban_user(
        &self,
        req: &BanUserRequest,
    ) -> Result<Option<BanRecord>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        if self.get_user_by_uuid(&req.user_uuid7).await?.is_none() {
            return Ok(None);
        }
        let conn = self.conn().await?;
        let ban_id = uuid::Uuid::now_v7().to_string();
        let now = Self::now_ms();
        let reason = Self::truncate_reason(&req.reason);
        let source = if req.source.is_empty() {
            "internal"
        } else {
            &req.source
        };
        conn.execute(
            "INSERT INTO user_bans (ban_id, user_uuid7, timeline_event_id, banned_at, issuer_uuid7, reason, platform, channel_id, handle, source, correlation_id, appeals, unbanned_at, unbanned_by_uuid7)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, '[]', NULL, NULL)",
            turso::params![
                ban_id.clone(),
                req.user_uuid7.clone(),
                req.timeline_event_id.clone(),
                now,
                req.issuer_uuid7.clone(),
                reason,
                req.platform.clone(),
                req.channel_id.clone(),
                req.handle.clone(),
                source,
                req.correlation_id.clone(),
            ],
        )
        .await?;
        self.get_ban_record(&ban_id).await
    }

    /// Lift a ban (or every active ban for the user when `ban_id` is empty).
    /// Returns the number of bans lifted.
    pub async fn unban_user(
        &self,
        user_uuid7: &str,
        issuer_uuid7: &str,
        ban_id: &str,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        if self.get_user_by_uuid(user_uuid7).await?.is_none() {
            return Ok(0);
        }
        let conn = self.conn().await?;
        let now = Self::now_ms();
        let changed = if ban_id.is_empty() {
            conn.execute(
                "UPDATE user_bans SET unbanned_at = ?3, unbanned_by_uuid7 = ?4 WHERE user_uuid7 = ?1 AND unbanned_at IS NULL",
                turso::params![user_uuid7, now, issuer_uuid7],
            )
            .await?
        } else {
            conn.execute(
                "UPDATE user_bans SET unbanned_at = ?3, unbanned_by_uuid7 = ?4 WHERE ban_id = ?1 AND user_uuid7 = ?2 AND unbanned_at IS NULL",
                turso::params![ban_id, user_uuid7, now, issuer_uuid7],
            )
            .await?
        };
        Ok(changed as usize)
    }

    /// Append an appeal to a ban (empty `ban_id` = the user's most recent active
    /// ban). Returns the updated record, or `None` when there is no matching ban.
    pub async fn appeal_ban(
        &self,
        user_uuid7: &str,
        ban_id: &str,
        text: &str,
    ) -> Result<Option<BanRecord>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let conn = self.conn().await?;
        // Resolve the target ban: explicit id, else the most recent active ban.
        let resolved_id = if ban_id.is_empty() {
            let mut rows = conn
                .query(
                    "SELECT ban_id FROM user_bans WHERE user_uuid7 = ?1 AND unbanned_at IS NULL ORDER BY banned_at DESC LIMIT 1",
                    turso::params![user_uuid7],
                )
                .await?;
            match rows.next().await? {
                Some(row) => row.get::<String>(0)?,
                None => return Ok(None),
            }
        } else {
            let mut rows = conn
                .query(
                    "SELECT ban_id FROM user_bans WHERE ban_id = ?1 AND user_uuid7 = ?2",
                    turso::params![ban_id, user_uuid7],
                )
                .await?;
            match rows.next().await? {
                Some(row) => row.get::<String>(0)?,
                None => return Ok(None),
            }
        };

        let mut rows = conn
            .query(
                "SELECT appeals FROM user_bans WHERE ban_id = ?1",
                turso::params![resolved_id.clone()],
            )
            .await?;
        let current = match rows.next().await? {
            Some(row) => row.get::<String>(0)?,
            None => return Ok(None),
        };
        let mut appeals: Vec<String> = serde_json::from_str(&current).unwrap_or_default();
        appeals.push(text.to_string());
        let updated = serde_json::to_string(&appeals).unwrap_or_else(|_| "[]".to_string());
        conn.execute(
            "UPDATE user_bans SET appeals = ?2 WHERE ban_id = ?1",
            turso::params![resolved_id.clone(), updated],
        )
        .await?;
        self.get_ban_record(&resolved_id).await
    }

    /// The uuid7 of every currently-banned user (an active ban = `unbanned_at
    /// IS NULL`), backed by the partial "active" index. Distinct by definition
    /// (one row per ban; we project the user once).
    pub async fn list_banned_users(&self) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn
            .query(
                "SELECT DISTINCT user_uuid7 FROM user_bans WHERE unbanned_at IS NULL",
                (),
            )
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            out.push(row.get::<String>(0)?);
        }
        Ok(out)
    }

    /// Every active ban a given moderator issued on/after `since_ms` — the audit
    /// behind "undo everything this mod did since a date". Backed by the
    /// `(issuer_uuid7, banned_at)` index.
    pub async fn active_bans_by_issuer_since(
        &self,
        issuer_uuid7: &str,
        since_ms: i64,
    ) -> Result<Vec<BanRecord>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn
            .query(
                "SELECT ban_id FROM user_bans WHERE issuer_uuid7 = ?1 AND banned_at >= ?2 AND unbanned_at IS NULL ORDER BY banned_at",
                turso::params![issuer_uuid7, since_ms],
            )
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let id: String = row.get(0)?;
            if let Some(rec) = self.get_ban_record(&id).await? {
                out.push(rec);
            }
        }
        Ok(out)
    }

    /// Timeout a user. Returns the created [`TimeoutRecord`], or `None` when the
    /// user does not exist.
    pub async fn timeout_user(
        &self,
        req: &TimeoutUserRequest,
    ) -> Result<Option<TimeoutRecord>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        if self.get_user_by_uuid(&req.user_uuid7).await?.is_none() {
            return Ok(None);
        }
        let conn = self.conn().await?;
        let timeout_id = uuid::Uuid::now_v7().to_string();
        let now = Self::now_ms();
        let duration_secs = req.duration_secs.max(1);
        let expires_at = now + (duration_secs as i64) * 1000;
        let reason = Self::truncate_reason(&req.reason);
        let source = if req.source.is_empty() {
            "internal"
        } else {
            &req.source
        };
        conn.execute(
            "INSERT INTO user_timeouts (timeout_id, user_uuid7, timeline_event_id, issued_at, issuer_uuid7, reason, platform, channel_id, handle, source, correlation_id, duration_secs, expires_at, removed_at, removed_by_uuid7)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, NULL, NULL)",
            turso::params![
                timeout_id.clone(),
                req.user_uuid7.clone(),
                req.timeline_event_id.clone(),
                now,
                req.issuer_uuid7.clone(),
                reason,
                req.platform.clone(),
                req.channel_id.clone(),
                req.handle.clone(),
                source,
                req.correlation_id.clone(),
                duration_secs as i64,
                expires_at,
            ],
        )
        .await?;
        self.get_timeout_record(&timeout_id).await
    }

    /// Remove a timeout early (empty `timeout_id` = every active timeout for the
    /// user). Returns the number removed.
    pub async fn remove_timeout(
        &self,
        user_uuid7: &str,
        issuer_uuid7: &str,
        timeout_id: &str,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        if self.get_user_by_uuid(user_uuid7).await?.is_none() {
            return Ok(0);
        }
        let conn = self.conn().await?;
        let now = Self::now_ms();
        let changed = if timeout_id.is_empty() {
            conn.execute(
                "UPDATE user_timeouts SET removed_at = ?3, removed_by_uuid7 = ?4 WHERE user_uuid7 = ?1 AND removed_at IS NULL",
                turso::params![user_uuid7, now, issuer_uuid7],
            )
            .await?
        } else {
            conn.execute(
                "UPDATE user_timeouts SET removed_at = ?3, removed_by_uuid7 = ?4 WHERE timeout_id = ?1 AND user_uuid7 = ?2 AND removed_at IS NULL",
                turso::params![timeout_id, user_uuid7, now, issuer_uuid7],
            )
            .await?
        };
        Ok(changed as usize)
    }

    /// The uuid7 of every user with an active (not removed, not yet expired)
    /// timeout.
    #[allow(dead_code)]
    pub async fn list_timeouts(&self) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let now = Self::now_ms();
        let mut rows = conn
            .query(
                "SELECT DISTINCT user_uuid7 FROM user_timeouts WHERE removed_at IS NULL AND expires_at > ?1",
                turso::params![now],
            )
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            out.push(row.get::<String>(0)?);
        }
        Ok(out)
    }

    /// Every active (not removed, not yet expired) timeout record, oldest first.
    pub async fn list_active_timeouts(
        &self,
    ) -> Result<Vec<TimeoutRecord>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let now = Self::now_ms();
        let mut rows = conn
            .query(
                "SELECT timeout_id FROM user_timeouts WHERE removed_at IS NULL AND expires_at > ?1 ORDER BY issued_at",
                turso::params![now],
            )
            .await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push(row.get::<String>(0)?);
        }
        let mut out = Vec::new();
        for id in ids {
            if let Some(rec) = self.get_timeout_record(&id).await? {
                out.push(rec);
            }
        }
        Ok(out)
    }

    /// Every ban (active or lifted) recorded against a user, oldest first.
    pub async fn list_bans_for_user(
        &self,
        user_uuid7: &str,
    ) -> Result<Vec<BanRecord>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn
            .query(
                "SELECT ban_id FROM user_bans WHERE user_uuid7 = ?1 ORDER BY banned_at",
                turso::params![user_uuid7],
            )
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let id: String = row.get(0)?;
            if let Some(rec) = self.get_ban_record(&id).await? {
                out.push(rec);
            }
        }
        Ok(out)
    }

    /// Every timeout recorded against a user, oldest first.
    pub async fn list_timeouts_for_user(
        &self,
        user_uuid7: &str,
    ) -> Result<Vec<TimeoutRecord>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn
            .query(
                "SELECT timeout_id FROM user_timeouts WHERE user_uuid7 = ?1 ORDER BY issued_at",
                turso::params![user_uuid7],
            )
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let id: String = row.get(0)?;
            if let Some(rec) = self.get_timeout_record(&id).await? {
                out.push(rec);
            }
        }
        Ok(out)
    }

    /// Read a single ban row into a [`BanRecord`] (`unbanned_at` NULL → 0).
    async fn get_ban_record(
        &self,
        ban_id: &str,
    ) -> Result<Option<BanRecord>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn
            .query(
                "SELECT ban_id, user_uuid7, timeline_event_id, banned_at, issuer_uuid7, reason, platform, channel_id, handle, source, correlation_id, appeals, unbanned_at, unbanned_by_uuid7
                 FROM user_bans WHERE ban_id = ?1",
                turso::params![ban_id],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let appeals: String = row.get(11)?;
        let appeals = serde_json::from_str(&appeals).unwrap_or_default();
        Ok(Some(BanRecord {
            ban_id: row.get(0)?,
            user_uuid7: row.get(1)?,
            timeline_event_id: row.get::<Option<String>>(2)?.unwrap_or_default(),
            banned_at: row.get(3)?,
            issuer_uuid7: row.get(4)?,
            reason: row.get(5)?,
            platform: row.get(6)?,
            channel_id: row.get(7)?,
            handle: row.get(8)?,
            source: row.get(9)?,
            correlation_id: row.get::<Option<String>>(10)?.unwrap_or_default(),
            appeals,
            unbanned_at: row.get::<Option<i64>>(12)?.unwrap_or(0),
            unbanned_by_uuid7: row.get::<Option<String>>(13)?.unwrap_or_default(),
        }))
    }

    /// Read a single timeout row into a [`TimeoutRecord`] (`removed_at` NULL → 0).
    async fn get_timeout_record(
        &self,
        timeout_id: &str,
    ) -> Result<Option<TimeoutRecord>, Box<dyn std::error::Error>> {
        let conn = self.conn().await?;
        let mut rows = conn
            .query(
                "SELECT timeout_id, user_uuid7, timeline_event_id, issued_at, issuer_uuid7, reason, platform, channel_id, handle, source, correlation_id, duration_secs, expires_at, removed_at, removed_by_uuid7
                 FROM user_timeouts WHERE timeout_id = ?1",
                turso::params![timeout_id],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        Ok(Some(TimeoutRecord {
            timeout_id: row.get(0)?,
            user_uuid7: row.get(1)?,
            timeline_event_id: row.get::<Option<String>>(2)?.unwrap_or_default(),
            issued_at: row.get(3)?,
            issuer_uuid7: row.get(4)?,
            reason: row.get(5)?,
            platform: row.get(6)?,
            channel_id: row.get(7)?,
            handle: row.get(8)?,
            source: row.get(9)?,
            correlation_id: row.get::<Option<String>>(10)?.unwrap_or_default(),
            duration_secs: row.get::<i64>(11)? as i32,
            expires_at: row.get(12)?,
            removed_at: row.get::<Option<i64>>(13)?.unwrap_or(0),
            removed_by_uuid7: row.get::<Option<String>>(14)?.unwrap_or_default(),
        }))
    }

    // ── Achievements, unlocks, stats ─────────────────────

    pub async fn grant_rewards(
        &self,
        uuid7: &str,
        achievement_ids: &[String],
        unlock_ids: &[String],
        unlock_grants: &[UserUnlockGrant],
        source: &str,
    ) -> Result<GrantRewardsOutcome, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let mut conn = self.conn().await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;

        let result: Result<GrantRewardsOutcome, Box<dyn std::error::Error + Send + Sync>> =
            async {
                {
                    let mut user = tx
                        .query(
                            "SELECT 1 FROM users WHERE uuid7 = ?1",
                            turso::params![uuid7],
                        )
                        .await?;
                    if user.next().await?.is_none() {
                        return Err("user not found".into());
                    }
                }
                let now = Self::now_ms();
                let mut outcome = GrantRewardsOutcome::default();
                for achievement_id in achievement_ids {
                    let mut existing = tx
                        .query(
                            "SELECT 1 FROM user_achievements WHERE user_uuid7 = ?1 AND achievement_id = ?2",
                            turso::params![uuid7, achievement_id.clone()],
                        )
                        .await?;
                    if existing.next().await?.is_none() {
                        tx.execute(
                            "INSERT INTO user_achievements (user_uuid7, achievement_id, awarded_at, source) \
                             VALUES (?1, ?2, ?3, ?4)",
                            turso::params![uuid7, achievement_id.clone(), now, source],
                        )
                        .await?;
                        outcome.newly_granted_achievements.push(achievement_id.clone());
                    }
                }
                for grant in unlock_grants {
                    let mut existing = tx
                        .query(
                            "SELECT 1 FROM user_unlocks WHERE user_uuid7 = ?1 AND unlock_id = ?2",
                            turso::params![uuid7, grant.unlock_id.clone()],
                        )
                        .await?;
                    if existing.next().await?.is_none() {
                        tx.execute(
                            "INSERT INTO user_unlocks (user_uuid7, unlock_id, unlocked_at, source, slot, name) \
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                            turso::params![
                                uuid7,
                                grant.unlock_id.clone(),
                                now,
                                source,
                                grant.slot.clone(),
                                grant.name.clone(),
                            ],
                        )
                        .await?;
                        outcome
                            .newly_granted_unlocks
                            .push(grant.unlock_id.clone());
                    }
                }
                for unlock_id in unlock_ids {
                    let mut existing = tx
                        .query(
                            "SELECT 1 FROM user_unlocks WHERE user_uuid7 = ?1 AND unlock_id = ?2",
                            turso::params![uuid7, unlock_id.clone()],
                        )
                        .await?;
                    if existing.next().await?.is_none() {
                        tx.execute(
                            "INSERT INTO user_unlocks (user_uuid7, unlock_id, unlocked_at, source, slot, name) \
                             VALUES (?1, ?2, ?3, ?4, '', '')",
                            turso::params![uuid7, unlock_id.clone(), now, source],
                        )
                        .await?;
                        outcome.newly_granted_unlocks.push(unlock_id.clone());
                    }
                }
                let mut count_rows = tx
                    .query(
                        "SELECT COUNT(*) FROM user_achievements WHERE user_uuid7 = ?1",
                        turso::params![uuid7],
                    )
                    .await?;
                let achievement_count: i64 = match count_rows.next().await? {
                    Some(row) => row.get(0)?,
                    None => 0,
                };
                let mut count_rows = tx
                    .query(
                        "SELECT COUNT(*) FROM user_unlocks WHERE user_uuid7 = ?1 AND slot = 'badge'",
                        turso::params![uuid7],
                    )
                    .await?;
                let badge_count: i64 = match count_rows.next().await? {
                    Some(row) => row.get(0)?,
                    None => 0,
                };
                tx.execute(
                    "UPDATE users SET achievement_count = ?1, badge_count = ?2 WHERE uuid7 = ?3",
                    turso::params![achievement_count, badge_count, uuid7],
                )
                .await?;
                Ok(outcome)
            }
            .await;

        match result {
            Ok(outcome) => {
                tx.commit().await?;
                Ok(outcome)
            }
            Err(e) => {
                let _ = tx.rollback().await;
                Err(e)
            }
        }
    }

    pub async fn record_donation_ppp(
        &self,
        uuid7: &str,
        ppp_micros: i64,
    ) -> Result<Option<User>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        let delta = ppp_micros.max(0);
        user.donation_total_ppp_micros = user.donation_total_ppp_micros.saturating_add(delta);
        user.updated_at = Self::now_ms();
        self.persist_user(&user).await?;
        self.get_user_by_uuid(uuid7).await
    }

    pub async fn record_stream_attendance(
        &self,
        uuid7: &str,
        stream_uuid7: &str,
    ) -> Result<Option<(User, bool)>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        let Some(mut user) = self.get_user_by_uuid(uuid7).await? else {
            return Ok(None);
        };
        let conn = self.conn().await?;
        let mut existing = conn
            .query(
                "SELECT 1 FROM user_stream_attendance WHERE user_uuid7 = ?1 AND stream_uuid7 = ?2",
                turso::params![uuid7, stream_uuid7],
            )
            .await?;
        let already = existing.next().await?.is_some();
        if !already {
            let now = Self::now_ms();
            conn.execute(
                "INSERT INTO user_stream_attendance (user_uuid7, stream_uuid7, first_seen_at) \
                 VALUES (?1, ?2, ?3)",
                turso::params![uuid7, stream_uuid7, now],
            )
            .await?;
            user.streams_attended = user.streams_attended.saturating_add(1);
            user.updated_at = now;
            self.persist_user(&user).await?;
        }
        let updated = self
            .get_user_by_uuid(uuid7)
            .await?
            .ok_or("user not found")?;
        Ok(Some((updated, !already)))
    }

    pub async fn set_equipped(
        &self,
        uuid7: &str,
        slot: &str,
        unlock_id: &str,
    ) -> Result<Option<AchievementState>, Box<dyn std::error::Error>> {
        let _guard = self.write_lock.lock().await;
        if self.get_user_by_uuid(uuid7).await?.is_none() {
            return Ok(None);
        }
        let mut conn = self.conn().await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        let result: Result<(), turso::Error> = async {
            tx.execute(
                "DELETE FROM user_equipped WHERE user_uuid7 = ?1 AND slot = ?2",
                turso::params![uuid7, slot],
            )
            .await?;
            tx.execute(
                "INSERT INTO user_equipped (user_uuid7, slot, unlock_id, updated_at) \
                 VALUES (?1, ?2, ?3, ?4)",
                turso::params![uuid7, slot, unlock_id, Self::now_ms()],
            )
            .await?;
            Ok(())
        }
        .await;
        match result {
            Ok(()) => tx.commit().await?,
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(Box::new(e));
            }
        }
        self.get_achievement_state(uuid7).await
    }

    pub async fn get_achievement_state(
        &self,
        uuid7: &str,
    ) -> Result<Option<AchievementState>, Box<dyn std::error::Error>> {
        if self.get_user_by_uuid(uuid7).await?.is_none() {
            return Ok(None);
        }
        let conn = self.conn().await?;
        let mut state = AchievementState::default();

        let mut rows = conn
            .query(
                "SELECT achievement_id, awarded_at, source FROM user_achievements \
                 WHERE user_uuid7 = ?1 ORDER BY awarded_at ASC, achievement_id ASC",
                turso::params![uuid7],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            state.achievements.push(UserAchievement {
                achievement_id: row.get(0)?,
                awarded_at: row.get(1)?,
                source: row.get(2)?,
            });
        }

        let mut rows = conn
            .query(
                "SELECT unlock_id, unlocked_at, source, slot, name FROM user_unlocks \
                 WHERE user_uuid7 = ?1 ORDER BY unlocked_at ASC, unlock_id ASC",
                turso::params![uuid7],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            state.unlocks.push(UserUnlock {
                unlock_id: row.get(0)?,
                unlocked_at: row.get(1)?,
                source: row.get(2)?,
                slot: row.get(3)?,
                name: row.get(4)?,
            });
        }

        let mut rows = conn
            .query(
                "SELECT slot, unlock_id, updated_at FROM user_equipped \
                 WHERE user_uuid7 = ?1 ORDER BY slot ASC",
                turso::params![uuid7],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            state.equipped.push(UserEquipped {
                slot: row.get(0)?,
                unlock_id: row.get(1)?,
                updated_at: row.get(2)?,
            });
        }

        Ok(Some(state))
    }

    pub async fn list_users(
        &self,
        platform: &str,
        limit: i32,
        offset: i32,
    ) -> Result<Vec<User>, Box<dyn std::error::Error>> {        let conn = self.conn().await?;
        let limit = if limit <= 0 { 100 } else { limit };
        let offset = if offset < 0 { 0 } else { offset };

        let mut users = Vec::new();
        if platform.is_empty() {
            let mut rows = conn
                .query(
                    "SELECT uuid7 FROM users ORDER BY score DESC LIMIT ?1 OFFSET ?2",
                    turso::params![limit, offset],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let uuid7: String = row.get(0)?;
                if let Some(user) = self.get_user_by_uuid(&uuid7).await? {
                    users.push(user);
                }
            }
        } else {
            let mut rows = conn
                .query(
                    "SELECT DISTINCT uc.user_uuid7 FROM user_channels uc
                 WHERE uc.platform = ?1 ORDER BY uc.user_uuid7 LIMIT ?2 OFFSET ?3",
                    turso::params![platform, limit, offset],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let uuid7: String = row.get(0)?;
                if let Some(user) = self.get_user_by_uuid(&uuid7).await? {
                    users.push(user);
                }
            }
        }

        Ok(users)
    }
}
fn merge_config_object(
    base: &mut serde_json::Map<String, serde_json::Value>,
    patch: &serde_json::Map<String, serde_json::Value>,
) {
    for (key, patch_value) in patch {
        if patch_value.is_null() {
            base.remove(key);
            continue;
        }
        if let serde_json::Value::Object(patch_obj) = patch_value {
            if let Some(serde_json::Value::Object(base_obj)) = base.get_mut(key) {
                merge_config_object(base_obj, patch_obj);
                continue;
            }
        }
        base.insert(key.clone(), patch_value.clone());
    }
}

fn prune_empty_config_objects(map: &mut serde_json::Map<String, serde_json::Value>) {
    let keys: Vec<String> = map.keys().cloned().collect();
    for key in keys {
        let remove = match map.get_mut(&key) {
            Some(serde_json::Value::Object(child)) => {
                prune_empty_config_objects(child);
                child.is_empty()
            }
            _ => false,
        };
        if remove {
            map.remove(&key);
        }
    }
}

fn canonicalize_config_value(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = serde_json::Map::new();
            for key in keys {
                if let Some(child) = map.get(key) {
                    out.insert(key.clone(), canonicalize_config_value(child));
                }
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(items) => serde_json::Value::Array(
            items.iter().map(canonicalize_config_value).collect(),
        ),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn temp_db() -> UserDatabase {
        let dir = std::env::temp_dir().join(format!("cok_udb_test_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = UserDatabase::new();
        db.initialize(&dir.join("t.db")).await.unwrap();
        db
    }

    async fn add(db: &UserDatabase, username: &str, channel_id: &str) -> String {
        let chan = ChannelRef {
            platform: "test".into(),
            channel_id: channel_id.into(),
            handle: username.into(),
        };
        db.add_user(username, Some(&chan)).await.unwrap().uuid7
    }

    #[tokio::test]
    async fn find_user_by_channel_case_insensitive_and_username_fallback() {
        let db = temp_db().await;
        let chan = ChannelRef {
            platform: "discord".into(),
            channel_id: "chan-1".into(),
            handle: "friz_isdum".into(),
        };
        let frizeq = db.add_user("@Friezeq", Some(&chan)).await.unwrap().uuid7;

        let by_id = db
            .find_user_by_channel("discord", "CHAN-1", "nope")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(by_id.uuid7, frizeq);

        let by_handle = db
            .find_user_by_channel("discord", "missing", "FRIZ_ISDUM")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(by_handle.uuid7, frizeq);

        let by_handle_at = db
            .find_user_by_channel("discord", "missing", "@Friz_Isdum")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(by_handle_at.uuid7, frizeq);

        let by_username = db
            .find_user_by_channel("discord", "missing", "@friezeq")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(by_username.uuid7, frizeq);

        let by_username_no_at = db
            .find_user_by_channel("discord", "missing", "friezeq")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(by_username_no_at.uuid7, frizeq);

        assert!(db
            .find_user_by_channel("twitch", "missing", "friz_isdum")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn find_user_by_channel_ignores_other_platform_channels() {
        let db = temp_db().await;
        let twitch_chan = ChannelRef {
            platform: "twitch".into(),
            channel_id: "t1".into(),
            handle: "shared".into(),
        };
        db.add_user("twitch_user", Some(&twitch_chan))
            .await
            .unwrap();
        let discord_chan = ChannelRef {
            platform: "discord".into(),
            channel_id: "d1".into(),
            handle: "other".into(),
        };
        let discord_user = db
            .add_user("@Shared", Some(&discord_chan))
            .await
            .unwrap()
            .uuid7;

        let found = db
            .find_user_by_channel("discord", "missing", "shared")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.uuid7, discord_user);
    }

    #[tokio::test]
    async fn demerit_cooldown_blocks_second_within_24h() {
        let db = temp_db().await;
        let giver = add(&db, "giver", "cg").await;
        let target = add(&db, "target", "ct").await;

        let first = db
            .rate_user(&giver, &target, false, "test", "target", "rude")
            .await
            .unwrap();
        assert!(first.applied, "first demerit should apply");

        // Second demerit from the same giver -> denied by the 24h cooldown.
        let second = db
            .rate_user(&giver, &target, false, "test", "target", "still rude")
            .await
            .unwrap();
        assert!(
            !second.applied,
            "second demerit within 24h must be denied"
        );
        assert!(second.message.contains("24 hours"));

        // A DIFFERENT giver may still demerit the same target (recipient unlimited).
        let giver2 = add(&db, "giver2", "cg2").await;
        let other = db
            .rate_user(&giver2, &target, false, "test", "target", "also rude")
            .await
            .unwrap();
        assert!(
            other.applied,
            "a different giver may demerit the same recipient"
        );

        // Merit is unlimited (same giver, same target, no cooldown).
        let merit = db
            .rate_user(&giver, &target, true, "test", "target", "nice")
            .await
            .unwrap();
        assert!(merit.applied, "merit should always apply");
        let merit2 = db
            .rate_user(&giver, &target, true, "test", "target", "nice again")
            .await
            .unwrap();
        assert!(merit2.applied, "merit is unlimited");

        // Counters reflect it: 2 demerits (no score change) + 2 merits (each
        // +1 score AND +1 total_score).
        let t = db.get_user_by_uuid(&target).await.unwrap().unwrap();
        assert_eq!(
            t.score, 2,
            "demerits must not reduce score; 2 merits earn +2"
        );
        assert_eq!(t.total_score, 2, "merits also bump lifetime total");
        assert_eq!(t.demerits, 2);
        assert_eq!(t.merits, 2);
    }

    #[tokio::test]
    async fn migration_adds_total_score_and_backfills_from_score() {
        // Simulate a v1 database (no total_score/messages_sent columns) and
        // verify initialize() migrates it: the columns appear and total_score
        // is backfilled from the existing score.
        let dir = std::env::temp_dir().join(format!("cok_udb_mig_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");

        {
            let db = UserDatabase::new();
            db.initialize(&path).await.unwrap();
            let chan = ChannelRef {
                platform: "test".into(),
                channel_id: "c1".into(),
                handle: "u".into(),
            };
            let u = db.add_user("u", Some(&chan)).await.unwrap();
            // Give the user some score via the pre-migration path (adjust_score_only).
            db.adjust_score_only(&u.uuid7, 42).await.unwrap();
            assert_eq!(
                db.get_user_by_uuid(&u.uuid7).await.unwrap().unwrap().score,
                42
            );
        }

        // "Downgrade" to v1: drop the new columns the way a v1 schema would
        // have them (create a fresh v1 table) — actually simpler: build a v1
        // table directly and insert a row, then let initialize() migrate.
        {
            let raw = turso::Builder::new_local(path.to_string_lossy().as_ref())
                .build()
                .await
                .unwrap();
            let conn = raw.connect().unwrap();
            conn.execute("DROP TABLE users", ()).await.unwrap();
            conn.execute(
                "CREATE TABLE users (
                    uuid7 TEXT PRIMARY KEY, schema_version INTEGER NOT NULL DEFAULT 1,
                    username TEXT NOT NULL, is_sponsor INTEGER NOT NULL DEFAULT 0,
                    is_moderator INTEGER NOT NULL DEFAULT 0, is_admin INTEGER NOT NULL DEFAULT 0,
                    is_owner INTEGER NOT NULL DEFAULT 0, score INTEGER NOT NULL DEFAULT 0,
                    merits INTEGER NOT NULL DEFAULT 0, demerits INTEGER NOT NULL DEFAULT 0,
                    flags TEXT NOT NULL DEFAULT '{}', created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
                )",
                (),
            ).await.unwrap();
            conn.execute(
                "INSERT INTO users (uuid7, schema_version, username, score, created_at, updated_at)
                 VALUES ('u1', 1, 'legacy', 77, 1, 1)",
                turso::params![],
            )
            .await
            .unwrap();
        }

        let db = UserDatabase::new();
        db.initialize(&path).await.unwrap();
        let u = db.get_user_by_uuid("u1").await.unwrap().unwrap();
        assert_eq!(
            u.total_score, 77,
            "total_score backfilled from existing score"
        );
        assert_eq!(u.messages_sent, 0);
        assert_eq!(u.donation_total_ppp_micros, 0);
        assert_eq!(u.streams_attended, 0);
        assert_eq!(u.achievement_count, 0);
        assert_eq!(u.badge_count, 0);
        assert_eq!(u.score, 77);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn deduct_score_is_guarded_and_never_touches_total() {
        let db = temp_db().await;
        let uid = add(&db, "u", "c").await;
        db.adjust_score_only(&uid, 10).await.unwrap();

        // Over-draw is refused (score stays 10).
        let over = db.deduct_score(&uid, 20).await.unwrap();
        assert!(over.is_none(), "insufficient funds must be refused");
        let u = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        assert_eq!(u.score, 10);

        // A within-balance deduct succeeds and does not touch total_score.
        let ok = db.deduct_score(&uid, 3).await.unwrap().unwrap();
        assert_eq!(ok.score, 7);
        assert_eq!(ok.total_score, 10, "spending never reduces lifetime total");
    }

    #[tokio::test]
    async fn demerits_do_not_reduce_score_but_feed_rank() {
        let db = temp_db().await;
        let giver = add(&db, "giver", "cg").await;
        let target = add(&db, "target", "ct").await;

        // A demerit: counter + history event, NO score change.
        db.rate_user(&giver, &target, false, "test", "target", "spoilers")
            .await
            .unwrap();
        let t = db.get_user_by_uuid(&target).await.unwrap().unwrap();
        assert_eq!(t.demerits, 1);
        assert_eq!(t.score, 0, "demerit must not reduce score");

        // A merit: score + total + history.
        db.rate_user(&giver, &target, true, "test", "target", "nice")
            .await
            .unwrap();
        let t = db.get_user_by_uuid(&target).await.unwrap().unwrap();
        assert_eq!(t.merits, 1);
        assert_eq!(t.score, 1);
        assert_eq!(t.total_score, 1);

        // Rank on the 0-1 scale. The merit (+1, weight 1.0) and demerit
        // (−1, weight 1.0) cancel in the base terms, but the density lever
        // (demerits / max(messages_sent,1) × rep_density_w) pushes a
        // zero-message user who got demerited below neutral 0.3.
        assert!(
            (0.0..1.0).contains(&t.rank),
            "rank must be in [0,1], got {}",
            t.rank
        );
        assert!(
            t.rank < 0.3,
            "low-activity demerited user should sit below neutral 0.3, got {}",
            t.rank
        );
    }

    #[tokio::test]
    async fn increment_messages_sent_counts_chat_messages() {
        let db = temp_db().await;
        let uid = add(&db, "u", "c").await;
        db.increment_messages_sent(&uid).await.unwrap();
        db.increment_messages_sent(&uid).await.unwrap();
        let u = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        assert_eq!(u.messages_sent, 2);
    }

    #[tokio::test]
    async fn get_rating_history_returns_everything_with_reason() {
        let db = temp_db().await;
        let giver = add(&db, "giver", "cg").await;
        let target = add(&db, "target", "ct").await;
        db.rate_user(&giver, &target, false, "test", "target", "spoilers")
            .await
            .unwrap();
        db.rate_user(&giver, &target, true, "test", "target", "good")
            .await
            .unwrap();

        let history = db.get_rating_history(&target, "", 100, 0).await.unwrap();
        assert_eq!(history.len(), 2, "history returns everything, no pruning");
        let reasons: Vec<String> = history.iter().map(|e| e.reason.clone()).collect();
        assert!(reasons.contains(&"spoilers".to_string()));
        assert!(reasons.contains(&"good".to_string()));
        // Every entry carries its giver + date.
        for e in &history {
            assert_eq!(e.giver_uuid7, giver);
            assert!(e.created_at > 0);
        }
    }

    #[tokio::test]
    async fn rating_history_indexes_are_created() {
        let db = temp_db().await;
        let conn = db.conn().await.unwrap();
        let mut rows = conn
            .query(
                "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'rating_history'",
                (),
            )
            .await
            .unwrap();
        let mut names = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            names.push(row.get::<String>(0).unwrap());
        }
        assert!(
            names.contains(&"idx_rating_history_giver".to_string()),
            "giver index missing; found {names:?}"
        );
        assert!(
            names.contains(&"idx_rating_history_recipient".to_string()),
            "recipient index missing; found {names:?}"
        );
    }

    #[tokio::test]
    async fn delete_user_removes_all_referencing_rows_transactionally() {
        let db = temp_db().await;
        let a = add(&db, "a", "ca").await;
        let b = add(&db, "b", "cb").await;
        let c = add(&db, "c", "cc").await;
        let d = add(&db, "d", "cd").await;

        // A is referenced in BOTH directions (giver and recipient).
        db.rate_user(&a, &b, true, "test", "b", "nice")
            .await
            .unwrap();
        db.rate_user(&b, &a, false, "test", "a", "rude")
            .await
            .unwrap();
        // An unrelated pair whose history must survive the delete.
        db.rate_user(&c, &d, true, "test", "d", "nice")
            .await
            .unwrap();
        db.write_user_value(&a, "theme", "dark").await.unwrap();
        assert!(db.read_user_value(&a, "theme").await.unwrap().is_some());

        assert!(
            db.delete_user(&a).await.unwrap(),
            "delete reports true for a real user"
        );
        assert!(db.get_user_by_uuid(&a).await.unwrap().is_none());

        let conn = db.conn().await.unwrap();
        for (table, sql) in [
            (
                "user_channels",
                "SELECT COUNT(*) FROM user_channels WHERE user_uuid7 = ?1",
            ),
            (
                "user_values",
                "SELECT COUNT(*) FROM user_values WHERE user_uuid7 = ?1",
            ),
        ] {
            let mut rows = conn.query(sql, turso::params![a.clone()]).await.unwrap();
            let n: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
            assert_eq!(n, 0, "{table} rows for the deleted user must be gone");
        }

        // Both history rows referencing A are gone; the C->D row survives.
        let mut rows = conn
            .query("SELECT giver_uuid7 FROM rating_history", ())
            .await
            .unwrap();
        let mut givers = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            givers.push(row.get::<String>(0).unwrap());
        }
        assert_eq!(givers, vec![c], "only the unrelated history row may remain");
    }

    #[tokio::test]
    async fn merge_users_reassigns_everything_and_sums_counters() {
        let db = temp_db().await;
        let primary = add(&db, "primary", "cp").await;
        let secondary = add(&db, "secondary", "cs").await;
        let other = add(&db, "other", "co").await;

        // A channel both accounts share (must survive exactly once) plus one
        // only the secondary has (must move over).
        let shared = ChannelRef {
            platform: "test".into(),
            channel_id: "shared".into(),
            handle: "shared".into(),
        };
        db.add_channel(&primary, Some(&shared)).await.unwrap();
        db.add_channel(&secondary, Some(&shared)).await.unwrap();
        let secondary_only = ChannelRef {
            platform: "test".into(),
            channel_id: "cs2".into(),
            handle: "secondary2".into(),
        };
        db.add_channel(&secondary, Some(&secondary_only))
            .await
            .unwrap();

        // user_values: one colliding key (primary wins) + one secondary-only.
        db.write_user_value(&primary, "shared", "primary-wins")
            .await
            .unwrap();
        db.write_user_value(&primary, "primary_only", "p")
            .await
            .unwrap();
        db.write_user_value(&secondary, "shared", "secondary-loses")
            .await
            .unwrap();
        db.write_user_value(&secondary, "secondary_only", "s")
            .await
            .unwrap();

        // rating_history: the secondary as recipient AND as giver.
        db.rate_user(&other, &secondary, true, "test", "secondary", "nice")
            .await
            .unwrap();
        db.rate_user(&secondary, &other, true, "test", "other", "nice")
            .await
            .unwrap();
        db.rate_user(&other, &secondary, false, "test", "secondary", "rude")
            .await
            .unwrap();

        // Distinct counters, all via the public API.
        db.adjust_score_only(&primary, 10).await.unwrap();
        db.adjust_score_only(&secondary, 5).await.unwrap();
        db.increment_messages_sent(&primary).await.unwrap();
        db.increment_messages_sent(&secondary).await.unwrap();
        db.increment_messages_sent(&secondary).await.unwrap();
        db.set_roles(&secondary, true, true, false, false)
            .await
            .unwrap();
        db.set_roles(&primary, false, false, false, false)
            .await
            .unwrap();

        let before_p = db.get_user_by_uuid(&primary).await.unwrap().unwrap();
        let before_s = db.get_user_by_uuid(&secondary).await.unwrap().unwrap();

        db.merge_users(&primary, &secondary, Some("merged"), true)
            .await
            .unwrap();

        let after = db.get_user_by_uuid(&primary).await.unwrap().unwrap();
        assert_eq!(after.score, before_p.score + before_s.score);
        assert_eq!(
            after.total_score,
            before_p.total_score + before_s.total_score
        );
        assert_eq!(
            after.merits,
            before_p.merits + before_s.merits
        );
        assert_eq!(after.demerits, before_p.demerits + before_s.demerits);
        assert_eq!(
            after.messages_sent,
            before_p.messages_sent + before_s.messages_sent
        );
        assert_eq!(after.username, "merged");
        assert!(
            after.is_sponsor && after.is_moderator,
            "roles copied from secondary"
        );
        assert!(!after.is_admin && !after.is_owner);

        // Channels: the union, deduped on (platform, channel_id).
        let mut channel_ids: Vec<String> = after
            .channels
            .iter()
            .map(|c| c.channel_id.clone())
            .collect();
        channel_ids.sort();
        assert_eq!(
            channel_ids,
            vec![
                "cp".to_string(),
                "cs".to_string(),
                "cs2".to_string(),
                "shared".to_string()
            ]
        );

        // Values: primary wins the collision, secondary-only moves over.
        assert_eq!(
            db.read_user_value(&primary, "shared")
                .await
                .unwrap()
                .unwrap(),
            "primary-wins"
        );
        assert_eq!(
            db.read_user_value(&primary, "primary_only")
                .await
                .unwrap()
                .unwrap(),
            "p"
        );
        assert_eq!(
            db.read_user_value(&primary, "secondary_only")
                .await
                .unwrap()
                .unwrap(),
            "s"
        );
        assert!(db.list_user_values(&secondary).await.unwrap().is_empty());

        // ALL rating_history rows now point at the primary; none at secondary.
        let conn = db.conn().await.unwrap();
        let mut rows = conn
            .query(
                "SELECT giver_uuid7, recipient_uuid7 FROM rating_history",
                (),
            )
            .await
            .unwrap();
        let mut total = 0;
        while let Some(row) = rows.next().await.unwrap() {
            let giver: String = row.get(0).unwrap();
            let recipient: String = row.get(1).unwrap();
            assert_ne!(giver, secondary, "a history row still names the secondary");
            assert_ne!(
                recipient, secondary,
                "a history row still names the secondary"
            );
            total += 1;
        }
        assert_eq!(total, 3, "all three history rows must survive the merge");

        // The secondary row is gone.
        assert!(db.get_user_by_uuid(&secondary).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn merge_users_errors_on_self_or_missing() {
        let db = temp_db().await;
        let a = add(&db, "a", "ca").await;
        let b = add(&db, "b", "cb").await;

        assert!(db.merge_users(&a, &a, None, false).await.is_err());
        assert!(db.merge_users("missing", &b, None, false).await.is_err());
        assert!(db.merge_users(&a, "missing", None, false).await.is_err());

        // A failed merge must leave both real users untouched.
        assert!(db.get_user_by_uuid(&a).await.unwrap().is_some());
        assert!(db.get_user_by_uuid(&b).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn deduct_score_fails_when_guarded_update_matches_no_rows() {
        let db = temp_db().await;
        let uid = add(&db, "u", "c").await;
        db.adjust_score_only(&uid, 5).await.unwrap();

        // Exact balance succeeds (and the row-count path returns the user).
        let ok = db.deduct_score(&uid, 5).await.unwrap().unwrap();
        assert_eq!(ok.score, 0);

        // Score is now 0, so the guarded UPDATE changes 0 rows. This is the
        // path a stale pre-read would have reported as success; it must fail.
        assert!(db.deduct_score(&uid, 1).await.unwrap().is_none());
        assert_eq!(db.get_user_by_uuid(&uid).await.unwrap().unwrap().score, 0);

        // A missing user also changes 0 rows -> None.
        assert!(db.deduct_score("no-such-uuid", 1).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn concurrent_demerits_apply_at_most_once() {
        let db = std::sync::Arc::new(temp_db().await);
        let giver = add(&db, "giver", "cg").await;
        let target = add(&db, "target", "ct").await;

        let mut handles = Vec::new();
        for _ in 0..8 {
            let db = db.clone();
            let giver = giver.clone();
            let target = target.clone();
            handles.push(tokio::spawn(async move {
                db.rate_user(&giver, &target, false, "test", "target", "spam")
                    .await
                    .unwrap()
                    .applied
            }));
        }
        let mut applied = 0;
        for h in handles {
            if h.await.unwrap() {
                applied += 1;
            }
        }
        assert_eq!(applied, 1, "exactly one concurrent demerit may apply");

        let t = db.get_user_by_uuid(&target).await.unwrap().unwrap();
        assert_eq!(t.demerits, 1);
        let history = db
            .get_rating_history(&target, "demerit", 100, 0)
            .await
            .unwrap();
        assert_eq!(history.len(), 1, "only one demerit history row may exist");
    }

    #[test]
    fn rank_config_sanitize_replaces_poison_values() {
        let mut cfg = RankConfig {
            score_divisor: 0.0,
            msg_ref: -1.0,
            steepness: f32::NAN,
            w_comm: f32::INFINITY,
            w_act: f32::NEG_INFINITY,
            rep_base: f32::NAN,
            rep_density_w: f32::INFINITY,
            decay_weights: vec![f32::NAN, 0.5],
            neutral_rank: f32::NAN,
            ..Default::default()
        };
        cfg.sanitize();

        let d = RankConfig::default();
        assert_eq!(cfg.score_divisor, d.score_divisor);
        assert_eq!(cfg.msg_ref, d.msg_ref);
        assert_eq!(cfg.steepness, d.steepness);
        assert_eq!(cfg.w_comm, d.w_comm);
        assert_eq!(cfg.w_act, d.w_act);
        assert_eq!(cfg.rep_base, d.rep_base);
        assert_eq!(cfg.rep_density_w, d.rep_density_w);
        assert_eq!(cfg.neutral_rank, d.neutral_rank);
        assert!(cfg.decay_weights.iter().all(|w| w.is_finite()));
        assert_eq!(cfg.decay_weights[1], 0.5, "finite weights are preserved");
    }

    #[tokio::test]
    async fn compute_rank_stays_finite_with_a_zero_divisor_config() {
        let dir = std::env::temp_dir().join(format!("cok_udb_cfg_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        // A hostile config: both divisors are 0, which would be inf/NaN.
        std::fs::write(
            dir.join("config.json"),
            r#"{"score_divisor": 0.0, "msg_ref": 0.0, "w_comm": 1.0}"#,
        )
        .unwrap();

        let db = UserDatabase::new();
        db.reload_config(&dir);
        let rank = db.compute_rank("u", 0, 12345, 3, 2, 7, 0).await;
        assert!(rank.is_finite(), "rank must be finite, got {rank}");
        assert!(
            (0.0..=1.0).contains(&rank),
            "rank must be in [0,1], got {rank}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Rank with no rating history (synthetic total_score + messages only).
    async fn synthetic_rank(db: &UserDatabase, total_score: i32, messages_sent: i32) -> f32 {
        db.compute_rank("synthetic", 0, total_score, 0, 0, messages_sent, 0)
            .await
    }

    #[tokio::test]
    async fn rank_economy_hits_tier_targets() {
        let db = temp_db().await;

        // A brand-new user (0 messages, 0 score) sits at neutral 0.3.
        let fresh = synthetic_rank(&db, 0, 0).await;
        assert!(
            (fresh - 0.3).abs() < 0.01,
            "0 msgs should be neutral ~0.3, got {fresh}"
        );

        // Established-user target under the 10x economy (score_divisor 20000,
        // msg_ref 10000, steepness 0.17) with the neutral_rank=0.3 offset:
        // 200k pts + 10k msgs ≈ 0.77 (Tony ~174k pts + 6.5k msgs ≈ 0.73).
        let established = synthetic_rank(&db, 200_000, 10_000).await;
        assert!(
            (0.75..=0.79).contains(&established),
            "200k pts/10k msgs should be ~0.77 (0.75-0.79), got {established}"
        );

        // Upper target: 450k pts + 10k msgs ≈ 0.965.
        let top = synthetic_rank(&db, 450_000, 10_000).await;
        assert!(
            (0.95..=0.98).contains(&top),
            "450k pts/10k msgs should be ~0.965 (0.95-0.98), got {top}"
        );

        // Strong positive reputation approaches 1, deep negative approaches 0.
        let huge = synthetic_rank(&db, 10_000_000, 10_000).await;
        assert!(huge > 0.99, "strong positive should be near 1, got {huge}");
        let penalized = db
            .compute_rank("penalized", 0, 0, 0, 50, 1, 0)
            .await;
        assert!(
            penalized < 0.01,
            "deep negative reputation should be near 0, got {penalized}"
        );
    }

    #[tokio::test]
    async fn neutral_rank_config_shifts_baseline_and_reloads() {
        let dir = std::env::temp_dir().join(format!("cok_udb_neutral_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("config.json"),
            r#"{"neutral_rank": 0.5}"#,
        )
        .unwrap();

        let db = UserDatabase::new();
        db.reload_config(&dir);
        let old_curve = synthetic_rank(&db, 0, 0).await;
        assert!(
            (old_curve - 0.5).abs() < 0.01,
            "neutral_rank 0.5 reproduces old ~0.5 baseline, got {old_curve}"
        );

        // Hot reload picks up a changed neutral_rank.
        std::fs::write(dir.join("config.json"), r#"{"neutral_rank": 0.3}"#).unwrap();
        db.reload_config(&dir);
        let new_curve = synthetic_rank(&db, 0, 0).await;
        assert!(
            (new_curve - 0.3).abs() < 0.01,
            "reload should pick up neutral_rank 0.3, got {new_curve}"
        );

        // Out-of-range values are clamped; non-finite falls back to default.
        let mut cfg = RankConfig {
            neutral_rank: 0.0,
            ..Default::default()
        };
        cfg.sanitize();
        assert_eq!(cfg.neutral_rank, 0.01);
        cfg.neutral_rank = 5.0;
        cfg.sanitize();
        assert_eq!(cfg.neutral_rank, 0.99);

        // A config file missing the key backfills/uses the 0.3 default.
        std::fs::write(dir.join("config.json"), r#"{"steepness": 0.11}"#).unwrap();
        let loaded = RankConfig::load(&dir);
        assert_eq!(loaded.neutral_rank, 0.3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn activity_bonus_is_no_longer_capped_at_100_messages() {
        let db = temp_db().await;

        // With msg_ref=10000, 10 000 msgs must earn a strictly larger activity
        // bonus than 1 000 msgs.
        let at_1000 = synthetic_rank(&db, 0, 1_000).await;
        let at_10000 = synthetic_rank(&db, 0, 10_000).await;
        assert!(
            at_10000 > at_1000,
            "10000 msgs should outrank 1000 msgs, got {at_10000} vs {at_1000}"
        );
        assert!(
            at_10000 - at_1000 > 0.005,
            "the 1000 → 10000 msg step should be a meaningful gain, got {at_10000} - {at_1000}"
        );

        // It still saturates at msg_ref (10000): 10000 and 50000 msgs are equal.
        let at_50000 = synthetic_rank(&db, 0, 50_000).await;
        assert!(
            (at_50000 - at_10000).abs() < 1e-6,
            "activity must saturate at msg_ref=10000, got {at_50000} vs {at_10000}"
        );
    }

    /// Pins the turso 0.1.5 UPDATE-vs-read-modify-write question this feature
    /// depends on: can a plain `update_flags` UPDATE be observed by a later
    /// read on the same connection? If this ever starts failing the block
    /// feature's DELETE+INSERT fallback is the reason.
    #[tokio::test]
    async fn update_flags_persists_across_reads() {
        let db = temp_db().await;
        let uid = add(&db, "flaguser", "cf").await;

        db.update_flags(&uid, r#"{"theme":"dark"}"#).await.unwrap();
        let reread = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        let flags: serde_json::Value = serde_json::from_str(&reread.flags).unwrap();
        assert_eq!(
            flags["theme"], "dark",
            "turso UPDATE must persist the flags column"
        );
    }

    #[tokio::test]
    async fn add_user_assigns_presentation_defaults() {
        let db = temp_db().await;
        let u = db.add_user("styled", None).await.unwrap();
        assert!(
            COLOR_PALETTE.contains(&u.head_background_color.as_str()),
            "color must come from the palette, got {}",
            u.head_background_color
        );
        assert!(
            ANIMATIONS.contains(&u.message_animation.as_str()),
            "animation must be a non-`none` preset, got {}",
            u.message_animation
        );
        assert!(u.avatar_url.is_empty(), "avatar defaults to empty");
    }

    #[test]
    fn presentation_hash_is_deterministic_and_spreads() {
        let uuid = "0190a3c4-1111-7222-8333-444455556666";
        // Same uuid7 -> same values every time.
        assert_eq!(
            default_head_background_color(uuid),
            default_head_background_color(uuid)
        );
        assert_eq!(
            default_message_animation(uuid),
            default_message_animation(uuid)
        );

        // Different uuids should spread across the palettes, not collapse.
        let colors: std::collections::HashSet<String> = (0..32)
            .map(|i| default_head_background_color(&format!("user-{i}")))
            .collect();
        assert!(colors.len() > 1, "color hash should spread across the palette");
        let anims: std::collections::HashSet<String> = (0..32)
            .map(|i| default_message_animation(&format!("user-{i}")))
            .collect();
        assert!(anims.len() > 1, "animation hash should spread across presets");
    }

    #[tokio::test]
    async fn presentation_fields_survive_flag_writes() {
        let db = temp_db().await;
        let uid = add(&db, "styled", "cs").await;
        let before = db.get_user_by_uuid(&uid).await.unwrap().unwrap();

        // update_flags uses persist_user (DELETE+INSERT); the fields must stay.
        db.update_flags(&uid, r#"{"theme":"dark"}"#).await.unwrap();
        let after = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        assert_eq!(after.head_background_color, before.head_background_color);
        assert_eq!(after.message_animation, before.message_animation);
        assert_eq!(after.avatar_url, before.avatar_url);

        // write_flags (the block path) must preserve them too.
        db.write_flags(&uid, r#"{"blocked":true}"#).await.unwrap();
        let after = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        assert_eq!(after.head_background_color, before.head_background_color);
        assert_eq!(after.message_animation, before.message_animation);
        assert_eq!(after.avatar_url, before.avatar_url);
    }

    #[tokio::test]
    async fn set_username_persists_and_rejects_empty_names() {
        let db = temp_db().await;
        let uid = add(&db, "oldname", "rn").await;

        let user = db.set_username(&uid, "  newname  ").await.unwrap().unwrap();
        assert_eq!(user.username, "newname");
        let reread = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        assert_eq!(reread.username, "newname");
        assert!(
            db.set_username(&uid, "   ").await.unwrap().is_none(),
            "empty rename must not touch the row"
        );
        assert_eq!(
            db.get_user_by_uuid(&uid).await.unwrap().unwrap().username,
            "newname"
        );
    }

    #[tokio::test]
    async fn set_block_merges_flags_and_clear_block_removes_the_key() {
        let db = temp_db().await;
        let uid = add(&db, "blockme", "cb").await;
        // An unrelated pre-existing flag must survive the block/unblock cycle.
        db.update_flags(&uid, r#"{"theme":"dark"}"#).await.unwrap();

        let by = r#"{"uuid7":"mod-1","platform":"twitch","handle":"mod"}"#;
        let blocked = db.set_block(&uid, "spam", by).await.unwrap().unwrap();
        let flags: serde_json::Value = serde_json::from_str(&blocked.flags).unwrap();
        assert_eq!(flags["theme"], "dark", "existing flags must be preserved");
        assert_eq!(flags["blocked"]["reason"], "spam");
        assert_eq!(flags["blocked"]["by"]["uuid7"], "mod-1");
        assert!(flags["blocked"]["at"].as_i64().unwrap() > 0);

        // Persisted across a fresh read (the DELETE+INSERT must commit).
        let reread = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        let flags: serde_json::Value = serde_json::from_str(&reread.flags).unwrap();
        assert_eq!(flags["blocked"]["reason"], "spam");
        assert_eq!(reread.username, "blockme", "row identity must survive");

        let cleared = db.clear_block(&uid).await.unwrap().unwrap();
        let flags: serde_json::Value = serde_json::from_str(&cleared.flags).unwrap();
        assert!(flags.get("blocked").is_none(), "clear must remove the key");
        assert_eq!(flags["theme"], "dark");

        // A missing user is reported as None, not an error.
        assert!(db.set_block("missing", "x", "{}").await.unwrap().is_none());
        assert!(db.clear_block("missing").await.unwrap().is_none());
    }

    /// Reproduces the "points gone after a restart" report: does a score UPDATE
    /// survive the connection being dropped and the DB reopened (as a process
    /// restart would)?
    #[tokio::test]
    async fn score_persists_across_reopen() {
        let dir = std::env::temp_dir().join(format!("cok_udb_reopen_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");

        let uid;
        {
            let db = UserDatabase::new();
            db.initialize(&path).await.unwrap();
            let chan = ChannelRef {
                platform: "test".into(),
                channel_id: "c1".into(),
                handle: "u".into(),
            };
            let u = db.add_user("u", Some(&chan)).await.unwrap();
            uid = u.uuid7;
            // Positive delta: bumps score AND total_score.
            db.adjust_score_only(&uid, 42).await.unwrap();
            assert_eq!(
                db.get_user_by_uuid(&uid).await.unwrap().unwrap().score,
                42
            );
        } // <-- connection dropped here, simulating shutdown.

        {
            let db = UserDatabase::new();
            db.initialize(&path).await.unwrap();
            let reread = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
            assert_eq!(
                reread.score, 42,
                "score UPDATE must survive a reopen (turso UPDATE persistence)"
            );
            assert_eq!(reread.total_score, 42);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Bans & timeouts ───────────────────────────────────

    fn ban_req(user: &str, issuer: &str, reason: &str) -> BanUserRequest {        BanUserRequest {
            user_uuid7: user.to_string(),
            issuer_uuid7: issuer.to_string(),
            reason: reason.to_string(),
            platform: "twitch".to_string(),
            channel_id: "chan".to_string(),
            handle: "victim".to_string(),
            source: "internal".to_string(),
            timeline_event_id: "evt-1".to_string(),
            correlation_id: "corr-1".to_string(),
        }
    }

    fn timeout_req(user: &str, issuer: &str, duration_secs: i32) -> TimeoutUserRequest {
        TimeoutUserRequest {
            user_uuid7: user.to_string(),
            issuer_uuid7: issuer.to_string(),
            duration_secs,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn ban_then_unban_tracks_the_active_set() {
        let db = temp_db().await;
        let mod_id = add(&db, "mod", "cm").await;
        let victim = add(&db, "victim", "cv").await;
        assert!(db.list_banned_users().await.unwrap().is_empty());

        let rec = db.ban_user(&ban_req(&victim, &mod_id, "rude")).await.unwrap().unwrap();
        assert_eq!(rec.user_uuid7, victim);
        assert_eq!(rec.issuer_uuid7, mod_id);
        assert_eq!(rec.platform, "twitch");
        assert_eq!(rec.timeline_event_id, "evt-1");
        assert_eq!(rec.correlation_id, "corr-1");
        assert_eq!(rec.unbanned_at, 0, "a fresh ban is active");
        assert!(rec.banned_at > 0);

        assert_eq!(db.list_banned_users().await.unwrap(), vec![victim.clone()]);

        let lifted = db.unban_user(&victim, &mod_id, "").await.unwrap();
        assert_eq!(lifted, 1);
        assert!(db.list_banned_users().await.unwrap().is_empty());

        // Re-ban, then unban by a specific ban id.
        let second = db.ban_user(&ban_req(&victim, &mod_id, "again")).await.unwrap().unwrap();
        let lifted2 = db
            .unban_user(&victim, &mod_id, &second.ban_id)
            .await
            .unwrap();
        assert_eq!(lifted2, 1);
        assert!(db.list_banned_users().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn ban_reason_is_truncated_to_250_chars_and_missing_user_is_none() {
        let db = temp_db().await;
        let mod_id = add(&db, "mod", "cm").await;
        let victim = add(&db, "victim", "cv").await;

        let long = "x".repeat(500);
        let rec = db
            .ban_user(&ban_req(&victim, &mod_id, &long))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            rec.reason.chars().count(),
            UserDatabase::REASON_MAX_CHARS,
            "reason must be capped at 250 chars"
        );

        assert!(db.ban_user(&ban_req("missing", &mod_id, "x")).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn appeal_is_appended_to_the_most_recent_active_ban() {
        let db = temp_db().await;
        let mod_id = add(&db, "mod", "cm").await;
        let victim = add(&db, "victim", "cv").await;
        let ban = db.ban_user(&ban_req(&victim, &mod_id, "rude")).await.unwrap().unwrap();

        let rec = db.appeal_ban(&victim, "", "sorry please").await.unwrap().unwrap();
        assert_eq!(rec.ban_id, ban.ban_id);
        assert_eq!(rec.appeals, vec!["sorry please".to_string()]);

        // A second appeal stacks; an explicit ban id works too.
        let rec2 = db
            .appeal_ban(&victim, &ban.ban_id, "really sorry")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rec2.appeals.len(), 2);

        // A user with no active ban cannot appeal.
        assert!(db.appeal_ban(&mod_id, "", "nope").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn timeout_is_listed_and_removed_early() {
        let db = temp_db().await;
        let mod_id = add(&db, "mod", "cm").await;
        let victim = add(&db, "victim", "cv").await;

        let to = db.timeout_user(&timeout_req(&victim, &mod_id, 60)).await.unwrap().unwrap();
        assert_eq!(to.duration_secs, 60);
        assert!(to.expires_at > to.issued_at);
        assert_eq!(to.removed_at, 0, "a fresh timeout is active");

        assert_eq!(db.list_timeouts().await.unwrap(), vec![victim.clone()]);

        let removed = db.remove_timeout(&victim, &mod_id, "").await.unwrap();
        assert_eq!(removed, 1);
        assert!(db.list_timeouts().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn issuer_audit_returns_only_that_mods_active_bans_since_a_date() {
        let db = temp_db().await;
        let mod_a = add(&db, "moda", "ca").await;
        let mod_b = add(&db, "modb", "cb").await;
        let v1 = add(&db, "v1", "c1").await;
        let v2 = add(&db, "v2", "c2").await;

        let ban_a1 = db.ban_user(&ban_req(&v1, &mod_a, "a")).await.unwrap().unwrap();
        let ban_b = db.ban_user(&ban_req(&v2, &mod_b, "b")).await.unwrap().unwrap();

        // Only mod_a's active bans, since before the first ban was issued.
        let since = ban_a1.banned_at - 1;
        let mine = db.active_bans_by_issuer_since(&mod_a, since).await.unwrap();
        assert_eq!(mine.len(), 1);
        assert_eq!(mine[0].user_uuid7, v1);
        assert_eq!(mine[0].issuer_uuid7, mod_a);

        // mod_b's own active ban is in the window but attributed to mod_b only.
        let theirs = db.active_bans_by_issuer_since(&mod_b, since).await.unwrap();
        assert_eq!(theirs.len(), 1);
        assert_eq!(theirs[0].user_uuid7, v2);
        assert_eq!(theirs[0].issuer_uuid7, mod_b);

        // A cutoff after both bans returns nothing for mod_b.
        assert!(db
            .active_bans_by_issuer_since(&mod_b, ban_b.banned_at + 1)
            .await
            .unwrap()
            .is_empty());

        // Unbanning mod_a's ban removes it from the active audit.
        db.unban_user(&v1, &mod_a, "").await.unwrap();
        assert!(db.active_bans_by_issuer_since(&mod_a, since).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn grant_rewards_is_idempotent_and_requires_user() {
        let db = temp_db().await;
        let uid = add(&db, "u", "c").await;

        let first = db
            .grant_rewards(
                &uid,
                &["a1".into(), "a2".into()],
                &["u1".into()],
                &[],
                "src",
            )
            .await
            .unwrap();
        assert_eq!(first.newly_granted_achievements, vec!["a1", "a2"]);
        assert_eq!(first.newly_granted_unlocks, vec!["u1"]);

        let second = db
            .grant_rewards(
                &uid,
                &["a1".into(), "a3".into()],
                &["u1".into(), "u2".into()],
                &[],
                "src2",
            )
            .await
            .unwrap();
        assert_eq!(second.newly_granted_achievements, vec!["a3"]);
        assert_eq!(second.newly_granted_unlocks, vec!["u2"]);

        let state = db.get_achievement_state(&uid).await.unwrap().unwrap();
        assert_eq!(state.achievements.len(), 3);
        assert_eq!(state.unlocks.len(), 2);
        let a1 = state
            .achievements
            .iter()
            .find(|a| a.achievement_id == "a1")
            .unwrap();
        assert_eq!(a1.source, "src");

        assert!(db
            .grant_rewards("missing", &["a".into()], &[], &[], "s")
            .await
            .is_err());
        assert!(db.get_achievement_state("missing").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn donation_and_attendance_are_idempotent() {
        let db = temp_db().await;
        let uid = add(&db, "u", "c").await;

        let u = db.record_donation_ppp(&uid, 500).await.unwrap().unwrap();
        assert_eq!(u.donation_total_ppp_micros, 500);
        let u = db.record_donation_ppp(&uid, -200).await.unwrap().unwrap();
        assert_eq!(u.donation_total_ppp_micros, 500, "negative clamped to 0");
        let u = db.record_donation_ppp(&uid, 250).await.unwrap().unwrap();
        assert_eq!(u.donation_total_ppp_micros, 750);
        let u = db
            .record_donation_ppp(&uid, i64::MAX)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(u.donation_total_ppp_micros, i64::MAX, "saturating add");
        assert!(db
            .record_donation_ppp("missing", 10)
            .await
            .unwrap()
            .is_none());

        let (u, newly) = db
            .record_stream_attendance(&uid, "stream-1")
            .await
            .unwrap()
            .unwrap();
        assert!(newly);
        assert_eq!(u.streams_attended, 1);
        let (u, newly) = db
            .record_stream_attendance(&uid, "stream-1")
            .await
            .unwrap()
            .unwrap();
        assert!(!newly);
        assert_eq!(u.streams_attended, 1);
        let (u, newly) = db
            .record_stream_attendance(&uid, "stream-2")
            .await
            .unwrap()
            .unwrap();
        assert!(newly);
        assert_eq!(u.streams_attended, 2);
        assert!(db
            .record_stream_attendance("missing", "stream-1")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn set_equipped_sets_and_clears_to_blank() {
        let db = temp_db().await;
        let uid = add(&db, "u", "c").await;

        let state = db
            .set_equipped(&uid, "hat", "unlock-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.equipped.len(), 1);
        assert_eq!(state.equipped[0].slot, "hat");
        assert_eq!(state.equipped[0].unlock_id, "unlock-1");

        let state = db
            .set_equipped(&uid, "hat", "")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.equipped.len(), 1);
        assert_eq!(state.equipped[0].slot, "hat");
        assert_eq!(state.equipped[0].unlock_id, "");
        assert!(db
            .set_equipped("missing", "hat", "x")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn delete_user_removes_achievement_data() {
        let db = temp_db().await;
        let uid = add(&db, "u", "c").await;
        db.grant_rewards(
            &uid,
            &["a1".into()],
            &[],
            &[UserUnlockGrant {
                unlock_id: "u1".into(),
                slot: "badge".into(),
                name: "Badge".into(),
            }],
            "src",
        )
        .await
        .unwrap();
        db.set_equipped(&uid, "hat", "u1").await.unwrap();
        db.record_stream_attendance(&uid, "s1").await.unwrap();
        db.record_donation_ppp(&uid, 100).await.unwrap();
        let before = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        assert_eq!(before.achievement_count, 1);
        assert_eq!(before.badge_count, 1);

        assert!(db.delete_user(&uid).await.unwrap());
        assert!(db.get_user_by_uuid(&uid).await.unwrap().is_none());
        assert!(db.get_achievement_state(&uid).await.unwrap().is_none());

        let conn = db.conn().await.unwrap();
        for table in [
            "user_achievements",
            "user_unlocks",
            "user_equipped",
            "user_stream_attendance",
        ] {
            let mut rows = conn
                .query(
                    &format!("SELECT COUNT(*) FROM {table} WHERE user_uuid7 = ?1"),
                    turso::params![uid.clone()],
                )
                .await
                .unwrap();
            let n: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
            assert_eq!(n, 0, "{table} rows for the deleted user must be gone");
        }
    }

    #[tokio::test]
    async fn merge_users_unions_achievement_data_and_stats() {
        let db = temp_db().await;
        let primary = add(&db, "primary", "cp").await;
        let secondary = add(&db, "secondary", "cs").await;

        db.grant_rewards(
            &primary,
            &["a1".into()],
            &["u1".into()],
            &[],
            "primary",
        )
        .await
        .unwrap();
        db.grant_rewards(
            &secondary,
            &["a1".into(), "a2".into()],
            &[],
            &[
                UserUnlockGrant {
                    unlock_id: "u1".into(),
                    slot: "badge".into(),
                    name: "Secondary Badge".into(),
                },
                UserUnlockGrant {
                    unlock_id: "u2".into(),
                    slot: "badge".into(),
                    name: "Second Badge".into(),
                },
            ],
            "secondary",
        )
        .await
        .unwrap();
        db.set_equipped(&primary, "hat", "u1").await.unwrap();
        db.set_equipped(&secondary, "hat", "u2").await.unwrap();
        db.set_equipped(&secondary, "cape", "u2").await.unwrap();

        db.record_stream_attendance(&primary, "shared")
            .await
            .unwrap();
        db.record_stream_attendance(&primary, "p-only")
            .await
            .unwrap();
        db.record_stream_attendance(&secondary, "shared")
            .await
            .unwrap();
        db.record_stream_attendance(&secondary, "s-only")
            .await
            .unwrap();

        db.record_donation_ppp(&primary, 100).await.unwrap();
        db.record_donation_ppp(&secondary, 250).await.unwrap();

        db.merge_users(&primary, &secondary, None, false)
            .await
            .unwrap();

        let after = db.get_user_by_uuid(&primary).await.unwrap().unwrap();
        assert_eq!(after.donation_total_ppp_micros, 350);
        assert_eq!(after.streams_attended, 3, "deduped attendance count");
        assert_eq!(after.achievement_count, 2);
        assert_eq!(after.badge_count, 2);

        let state = db.get_achievement_state(&primary).await.unwrap().unwrap();
        let mut achievement_ids: Vec<_> = state
            .achievements
            .iter()
            .map(|a| a.achievement_id.clone())
            .collect();
        achievement_ids.sort();
        assert_eq!(achievement_ids, vec!["a1", "a2"]);
        let a1 = state
            .achievements
            .iter()
            .find(|a| a.achievement_id == "a1")
            .unwrap();
        assert_eq!(a1.source, "primary", "primary wins on achievement collision");

        let mut unlock_ids: Vec<_> = state.unlocks.iter().map(|u| u.unlock_id.clone()).collect();
        unlock_ids.sort();
        assert_eq!(unlock_ids, vec!["u1", "u2"]);
        let u1 = state
            .unlocks
            .iter()
            .find(|u| u.unlock_id == "u1")
            .unwrap();
        assert_eq!(u1.source, "primary", "primary wins on unlock collision");
        assert_eq!(u1.slot, "badge", "secondary fills missing unlock slot");
        assert_eq!(u1.name, "Secondary Badge", "secondary fills missing unlock name");
        let u2 = state
            .unlocks
            .iter()
            .find(|u| u.unlock_id == "u2")
            .unwrap();
        assert_eq!(u2.slot, "badge");
        assert_eq!(u2.name, "Second Badge");

        let mut equipped: Vec<_> = state
            .equipped
            .iter()
            .map(|e| (e.slot.clone(), e.unlock_id.clone()))
            .collect();
        equipped.sort();
        assert_eq!(
            equipped,
            vec![
                ("cape".to_string(), "u2".to_string()),
                ("hat".to_string(), "u1".to_string()),
            ],
            "primary wins equipped per-slot conflict; secondary-only moves over"
        );

        assert!(db.get_user_by_uuid(&secondary).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn grant_unlock_grants_store_metadata_and_update_counts() {
        let db = temp_db().await;
        let uid = add(&db, "u", "c").await;

        let outcome = db
            .grant_rewards(
                &uid,
                &["a1".into()],
                &["legacy".into()],
                &[
                    UserUnlockGrant {
                        unlock_id: "badge-b".into(),
                        slot: "badge".into(),
                        name: "Gold Badge".into(),
                    },
                    UserUnlockGrant {
                        unlock_id: "hat-h".into(),
                        slot: "hat".into(),
                        name: "Nice Hat".into(),
                    },
                ],
                "src",
            )
            .await
            .unwrap();
        assert_eq!(outcome.newly_granted_achievements, vec!["a1"]);
        assert_eq!(
            outcome.newly_granted_unlocks,
            vec!["badge-b", "hat-h", "legacy"]
        );

        let user = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        assert_eq!(user.achievement_count, 1);
        assert_eq!(user.badge_count, 1, "only slot=badge counts as a badge");

        let state = db.get_achievement_state(&uid).await.unwrap().unwrap();
        let badge = state
            .unlocks
            .iter()
            .find(|u| u.unlock_id == "badge-b")
            .unwrap();
        assert_eq!(badge.slot, "badge");
        assert_eq!(badge.name, "Gold Badge");
        let hat = state
            .unlocks
            .iter()
            .find(|u| u.unlock_id == "hat-h")
            .unwrap();
        assert_eq!(hat.slot, "hat");
        assert_eq!(hat.name, "Nice Hat");
        let legacy = state
            .unlocks
            .iter()
            .find(|u| u.unlock_id == "legacy")
            .unwrap();
        assert_eq!(legacy.slot, "");
        assert_eq!(legacy.name, "");

        let again = db
            .grant_rewards(
                &uid,
                &["a1".into()],
                &["legacy".into()],
                &[UserUnlockGrant {
                    unlock_id: "badge-b".into(),
                    slot: "badge".into(),
                    name: "Gold Badge".into(),
                }],
                "src2",
            )
            .await
            .unwrap();
        assert!(again.newly_granted_achievements.is_empty());
        assert!(again.newly_granted_unlocks.is_empty());
        let user = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        assert_eq!(user.achievement_count, 1);
        assert_eq!(user.badge_count, 1);
    }

    #[tokio::test]
    async fn badge_shelf_loads_equipped_badge_slots_with_names() {
        let db = temp_db().await;
        let uid = add(&db, "u", "c").await;

        let grants: Vec<UserUnlockGrant> = (1..=6)
            .map(|i| UserUnlockGrant {
                unlock_id: format!("b{i}"),
                slot: "badge".into(),
                name: format!("Badge {i}"),
            })
            .collect();
        db.grant_rewards(&uid, &[], &[], &grants, "src")
            .await
            .unwrap();
        for i in 1..=6 {
            db.set_equipped(&uid, &format!("badge_{i}"), &format!("b{i}"))
                .await
                .unwrap();
        }
        db.set_equipped(&uid, "hat", "b1").await.unwrap();

        let user = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        assert_eq!(user.badge_count, 6);
        let shelf: Vec<(String, String, String)> = user
            .badge_shelf
            .iter()
            .map(|b| (b.slot.clone(), b.unlock_id.clone(), b.name.clone()))
            .collect();
        assert_eq!(
            shelf,
            (1..=6)
                .map(|i| (format!("badge_{i}"), format!("b{i}"), format!("Badge {i}")))
                .collect::<Vec<_>>()
        );

        db.set_equipped(&uid, "badge_6", "unknown-unlock")
            .await
            .unwrap();
        let user = db.get_user_by_uuid(&uid).await.unwrap().unwrap();
        let last = user.badge_shelf.last().unwrap();
        assert_eq!(last.slot, "badge_6");
        assert_eq!(last.unlock_id, "unknown-unlock");
        assert_eq!(last.name, "", "missing unlock row falls back to empty name");
    }

    #[tokio::test]
    async fn migration_v7_backfills_counts_and_adds_unlock_metadata() {
        let dir = std::env::temp_dir().join(format!("cok_udb_mig7_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");

        {
            let db = UserDatabase::new();
            db.initialize(&path).await.unwrap();
        }
        {
            let raw = turso::Builder::new_local(path.to_string_lossy().as_ref())
                .build()
                .await
                .unwrap();
            let conn = raw.connect().unwrap();
            conn.execute("DROP TABLE users", ()).await.unwrap();
            conn.execute(
                "CREATE TABLE users (
                    uuid7 TEXT PRIMARY KEY, schema_version INTEGER NOT NULL DEFAULT 1,
                    username TEXT NOT NULL, is_sponsor INTEGER NOT NULL DEFAULT 0,
                    is_moderator INTEGER NOT NULL DEFAULT 0, is_admin INTEGER NOT NULL DEFAULT 0,
                    is_owner INTEGER NOT NULL DEFAULT 0, score INTEGER NOT NULL DEFAULT 0,
                    merits INTEGER NOT NULL DEFAULT 0, demerits INTEGER NOT NULL DEFAULT 0,
                    flags TEXT NOT NULL DEFAULT '{}', created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
                    total_score INTEGER NOT NULL DEFAULT 0, messages_sent INTEGER NOT NULL DEFAULT 0,
                    head_background_color TEXT NOT NULL DEFAULT '', message_animation TEXT NOT NULL DEFAULT '',
                    avatar_url TEXT NOT NULL DEFAULT '', accent_color TEXT NOT NULL DEFAULT '',
                    donation_total_ppp_micros INTEGER NOT NULL DEFAULT 0, streams_attended INTEGER NOT NULL DEFAULT 0
                )",
                (),
            )
            .await
            .unwrap();
            conn.execute(
                "INSERT INTO users (uuid7, schema_version, username, created_at, updated_at) \
                 VALUES ('u-old', 7, 'legacy', 1, 1)",
                (),
            )
            .await
            .unwrap();
            conn.execute("DROP TABLE user_unlocks", ()).await.unwrap();
            conn.execute(
                "CREATE TABLE user_unlocks (
                    user_uuid7 TEXT NOT NULL, unlock_id TEXT NOT NULL,
                    unlocked_at INTEGER NOT NULL, source TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY (user_uuid7, unlock_id)
                )",
                (),
            )
            .await
            .unwrap();
            conn.execute(
                "INSERT INTO user_unlocks (user_uuid7, unlock_id, unlocked_at, source) \
                 VALUES ('u-old', 'old-unlock', 10, 'legacy')",
                (),
            )
            .await
            .unwrap();
            conn.execute(
                "INSERT INTO user_achievements (user_uuid7, achievement_id, awarded_at, source) \
                 VALUES ('u-old', 'old-a1', 10, 'legacy')",
                (),
            )
            .await
            .unwrap();
            conn.execute(
                "INSERT INTO user_achievements (user_uuid7, achievement_id, awarded_at, source) \
                 VALUES ('u-old', 'old-a2', 11, 'legacy')",
                (),
            )
            .await
            .unwrap();
        }

        let db = UserDatabase::new();
        db.initialize(&path).await.unwrap();
        let u = db.get_user_by_uuid("u-old").await.unwrap().unwrap();
        assert_eq!(u.achievement_count, 2);
        assert_eq!(u.badge_count, 0, "v7 unlock rows have empty slot");
        let state = db.get_achievement_state("u-old").await.unwrap().unwrap();
        assert_eq!(state.unlocks.len(), 1);
        assert_eq!(state.unlocks[0].slot, "");
        assert_eq!(state.unlocks[0].name, "");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn update_user_config_deep_merges_and_canonicalizes() {
        let db = temp_db().await;
        let u = add(&db, "cfg", "ccfg").await;

        let first = db
            .update_user_config(
                &u,
                r#"{"mod_b":{"theme":"dark","nested":{"a":1,"b":2}},"mod_a":{"array":[1,2],"x":true}}"#,
            )
            .await
            .unwrap()
            .unwrap();
        // Keys are sorted recursively (mod_a before mod_b, nested a before b).
        assert_eq!(
            first,
            r#"{"mod_a":{"array":[1,2],"x":true},"mod_b":{"nested":{"a":1,"b":2},"theme":"dark"}}"#
        );

        // Deep merge keeps untouched siblings, replaces arrays/scalars, adds keys.
        let merged = db
            .update_user_config(
                &u,
                r#"{"mod_b":{"nested":{"b":9,"c":3},"theme":"light","new":true},"mod_a":{"array":[7]}}"#,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            merged,
            r#"{"mod_a":{"array":[7],"x":true},"mod_b":{"nested":{"a":1,"b":9,"c":3},"new":true,"theme":"light"}}"#
        );
        assert_eq!(
            db.read_user_value(&u, "user_config").await.unwrap().unwrap(),
            merged
        );
    }

    #[tokio::test]
    async fn update_user_config_null_deletes_and_prunes_empty_modules() {
        let db = temp_db().await;
        let u = add(&db, "cfgnull", "ccfgnull").await;
        db.update_user_config(
            &u,
            r#"{"alpha":{"keep":1,"drop":2},"beta":{"only":3},"gamma":{"nested":{"x":1}}}"#,
        )
        .await
        .unwrap();

        // Null deletes a nested key...
        let merged = db
            .update_user_config(
                &u,
                r#"{"alpha":{"drop":null},"gamma":{"nested":{"x":null}}}"#,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(merged, r#"{"alpha":{"keep":1},"beta":{"only":3}}"#);

        // ...and deleting the last key of a module prunes the module object.
        let merged = db
            .update_user_config(&u, r#"{"alpha":null,"beta":{"only":null}}"#)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(merged, "{}");
    }

    #[tokio::test]
    async fn update_user_config_rejects_missing_user_and_bad_patch() {
        let db = temp_db().await;
        assert!(
            db.update_user_config("missing", r#"{"m":{}}"#)
                .await
                .unwrap()
                .is_none(),
            "missing user yields Ok(None)"
        );

        let u = add(&db, "cfgbad", "ccfgbad").await;
        assert!(
            db.update_user_config(&u, "not json").await.is_err(),
            "malformed patch must be rejected"
        );
        assert!(
            db.update_user_config(&u, "[1,2]").await.is_err(),
            "non-object patch must be rejected"
        );
        assert!(
            db.read_user_value(&u, "user_config").await.unwrap().is_none(),
            "rejected patches must not write anything"
        );
    }

    #[tokio::test]
    async fn update_user_config_serializes_concurrent_patches_and_is_idempotent() {
        let db = temp_db().await;
        let u = add(&db, "cfgcon", "ccfgcon").await;

        let d1 = db.clone();
        let d2 = db.clone();
        let u1 = u.clone();
        let u2 = u.clone();
        let (r1, r2) = tokio::join!(
            d1.update_user_config(&u1, r#"{"mod_a":{"v":1}}"#),
            d2.update_user_config(&u2, r#"{"mod_b":{"v":2}}"#)
        );
        r1.unwrap().unwrap();
        r2.unwrap().unwrap();

        // Neither concurrent patch clobbered the other.
        let stored = db.read_user_value(&u, "user_config").await.unwrap().unwrap();
        assert_eq!(stored, r#"{"mod_a":{"v":1},"mod_b":{"v":2}}"#);

        // Re-applying the same patch is idempotent.
        let again = db
            .update_user_config(&u, r#"{"mod_a":{"v":1}}"#)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(again, stored);
    }
}
