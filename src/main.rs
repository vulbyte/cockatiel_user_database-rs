pub use cockatiel_proto::proto;

mod db;

use db::UserDatabase;
use futures_util::{SinkExt, StreamExt};
use prost::Message;
use proto::{user_db_request, User, UserDbRequest, UserDbResponse};
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::protocol::Message as WsMessage;

/// TEMPORARY account-merge bridge.
///
/// The external `cockatiel-proto` revision is unpublished, so there is no
/// `MergeUsers` op to call yet. Until there is, the engine tunnels a merge
/// request through the existing `WriteUserValue` op: it sends this reserved key
/// (NUL + `__cockatiel_merge__`, a key no user value will ever legitimately
/// use) with the merge arguments as JSON in the value. The `WriteUserValue`
/// handler below intercepts the key, performs the merge and never stores it.
///
/// MUST stay byte-identical to `MERGE_RESERVED_KEY` in the engine's
/// `src/queries.rs`.
const MERGE_RESERVED_KEY: &str = "\u{0}__cockatiel_merge__";

/// TEMPORARY global-block bridge.
///
/// There is no `BlockUser`/`UnblockUser` op in the pinned `cockatiel-proto`
/// revision, so the engine tunnels block/unblock through the existing
/// `WriteUserValue` op under these reserved keys (the same trick as
/// [`MERGE_RESERVED_KEY`]). A write under `BLOCK_RESERVED_KEY` sets the user's
/// `"blocked"` flag; `UNBLOCK_RESERVED_KEY` clears it. Neither key is ever
/// stored as a user value.
///
/// MUST stay byte-identical to the constants of the same name in the engine's
/// `src/user_db_client.rs`.
const BLOCK_RESERVED_KEY: &str = "\u{0}__cockatiel_block__";
const UNBLOCK_RESERVED_KEY: &str = "\u{0}__cockatiel_unblock__";

/// TEMPORARY username-rename bridge: no `SetUsername` op exists in the pinned
/// proto, so the engine writes the new name under this reserved key. The
/// WriteUserValue handler intercepts it and never stores it as a user value.
const SET_USERNAME_RESERVED_KEY: &str = "\u{0}__cockatiel_set_username__";

/// TEMPORARY avatar bridge: set a user's `avatar_url` through `WriteUserValue`.
const SET_AVATAR_RESERVED_KEY: &str = "\u{0}__cockatiel_set_avatar__";

/// TEMPORARY accent-color bridge: set a user's `accent_color` through `WriteUserValue`.
const SET_ACCENT_RESERVED_KEY: &str = "\u{0}__cockatiel_set_accent__";

/// TEMPORARY primary-color bridge: set a user's `head_background_color` through
/// `WriteUserValue`.
const SET_HEAD_BACKGROUND_RESERVED_KEY: &str = "\u{0}__cockatiel_set_head_background__";

/// Per-user module config write bridge: a `WriteUserValue` under this key
/// deep-merges the JSON patch in `value` into the user's `"user_config"` value.
/// MUST stay byte-identical to `USER_CONFIG_RESERVED_KEY` in the engine's
/// `src/user_db_client.rs` and `src/queries.rs`.
pub const USER_CONFIG_RESERVED_KEY: &str = "\u{0}__cockatiel_user_config__";

/// TEMPORARY bridge (see [`MERGE_RESERVED_KEY`]): run an account merge tunnelled
/// through a `WriteUserValue` request. Parses the merge JSON, treats an empty
/// JSON `primary_uuid7` as the request's own `uuid7` (fallback primary), calls
/// the atomic `db.merge_users`, and responds with the merged user. The reserved
/// key is NOT written as a user value.
async fn dispatch_merge_bridge(
    db: &Arc<UserDatabase>,
    wv: &proto::UserValueRequest,
) -> UserDbResponse {
    #[derive(serde::Deserialize)]
    struct MergeArgs {
        #[serde(default)]
        primary_uuid7: String,
        #[serde(default)]
        secondary_uuid7: String,
        #[serde(default)]
        username: String,
        #[serde(default)]
        roles_from_secondary: bool,
    }

    let args: MergeArgs = match serde_json::from_str(&wv.value) {
        Ok(a) => a,
        Err(e) => return fail("Merge failed", format!("invalid merge payload: {}", e)),
    };

    // An empty JSON primary falls back to the request's own uuid7.
    let primary = if args.primary_uuid7.is_empty() {
        wv.uuid7.clone()
    } else {
        args.primary_uuid7.clone()
    };
    if primary.is_empty() {
        return fail("Merge failed", "primary uuid7 is required");
    }
    if args.secondary_uuid7.is_empty() {
        return fail("Merge failed", "secondary uuid7 is required");
    }

    let username = if args.username.is_empty() {
        None
    } else {
        Some(args.username.as_str())
    };
    match db
        .merge_users(
            &primary,
            &args.secondary_uuid7,
            username,
            args.roles_from_secondary,
        )
        .await
    {
        Ok(()) => {
            let user = db.get_user_by_uuid(&primary).await.ok().flatten();
            ok(user, "Users merged".to_string())
        }
        Err(e) => fail("Merge failed", e),
    }
}

/// TEMPORARY bridge (see [`BLOCK_RESERVED_KEY`]): a `WriteUserValue` carrying
/// one of the block reserved keys sets or clears the user's global block
/// instead of storing a value. The block payload is JSON
/// `{ "reason": "...", "by": <actor> }`; `by` is passed through as JSON so the
/// stored `"blocked"` object keeps the actor's structure. The reserved key is
/// NOT written as a user value.
async fn dispatch_block_bridge(
    db: &Arc<UserDatabase>,
    key: &str,
    wv: &proto::UserValueRequest,
) -> UserDbResponse {
    if key == UNBLOCK_RESERVED_KEY {
        return match db.clear_block(&wv.uuid7).await {
            Ok(Some(user)) => ok(Some(user), "User unblocked".to_string()),
            Ok(None) => fail("Unblock failed", "User not found"),
            Err(e) => fail("Unblock failed", e.to_string()),
        };
    }

    #[derive(serde::Deserialize)]
    struct BlockArgs {
        #[serde(default)]
        reason: String,
        #[serde(default)]
        by: serde_json::Value,
    }
    let args: BlockArgs = match serde_json::from_str(&wv.value) {
        Ok(a) => a,
        Err(e) => return fail("Block failed", format!("invalid block payload: {}", e)),
    };
    let by_json = args.by.to_string();
    match db.set_block(&wv.uuid7, &args.reason, &by_json).await {
        Ok(Some(user)) => ok(Some(user), "User blocked".to_string()),
        Ok(None) => fail("Block failed", "User not found"),
        Err(e) => fail("Block failed", e.to_string()),
    }
}

/// Load a KEY=VALUE `.env` file into the process environment (real env wins).
fn load_env_file(path: &str) {
    let Ok(content) = std::fs::read_to_string(path) else {
        return;
    };
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            let key = key.trim().to_string();
            let value = value.trim().trim_matches('"').to_string();
            if key.is_empty() {
                continue;
            }
            if env::var(&key).is_err() {
                // Startup-only, values from a file we own.
                unsafe {
                    env::set_var(key, value);
                }
            }
        }
    }
}

/// Merge key=value pairs into a `.env` file (creating it if missing), owner-only.
fn write_env_file(path: &str, pairs: &[(&str, &str)]) {
    let mut lines: Vec<String> = std::fs::read_to_string(path)
        .map(|c| c.lines().map(|l| l.to_string()).collect())
        .unwrap_or_default();
    for (key, value) in pairs {
        let entry = format!("{}={}", key, value);
        let prefix = format!("{}=", key);
        if let Some(idx) = lines.iter().position(|l| l.trim().starts_with(&prefix)) {
            lines[idx] = entry;
        } else {
            lines.push(entry);
        }
    }
    let mut content = lines.join("\n");
    if !content.ends_with('\n') {
        content.push('\n');
    }
    if std::fs::write(path, content).is_ok() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
    }
}

/// The user's home directory (`$HOME` / `%USERPROFILE%`).
fn home_dir() -> Option<PathBuf> {
    let non_empty = |key: &str| env::var_os(key).filter(|v| !v.is_empty());
    non_empty("HOME")
        .or_else(|| non_empty("USERPROFILE"))
        .map(PathBuf::from)
}

/// The default backup file: `<home>/.cockatiel/backups/user_data_backup.db`,
/// OUTSIDE the working folder, so a deleted/moved folder cannot take the only
/// backup with it. Falls back to `./.cockatiel/backups` when home is unknown.
fn default_user_db_backup_path() -> PathBuf {
    home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".cockatiel")
        .join("backups")
        .join("user_data_backup.db")
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Secrets + settings follow the pattern: a `.env` file (next to the DB, in
    // the workdir) supplies them; real environment variables win.
    load_env_file(".env");

    // Config convention: settings are created with their default when missing
    // so every value is present and editable in place (real env vars win).
    write_env_file(
        ".env",
        &[
            ("USER_DB_PORT", "9736"),
            ("USER_DB_PATH", "user_data.db"),
            ("USER_DB_BIND", "127.0.0.1"),
        ],
    );

    let port: u16 = env::var("USER_DB_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(9736);
    let token = match env::var("USER_DB_TOKEN") {
        Ok(t) if !t.trim().is_empty() => t,
        _ => {
            // Standalone run with no token configured: mint one and persist it
            // so the operator (and the supervisor on next launch) can use it.
            let generated = uuid::Uuid::new_v4().to_string();
            write_env_file(".env", &[("USER_DB_TOKEN", &generated)]);
            eprintln!("[UserDB] No USER_DB_TOKEN configured — generated one and wrote it to .env");
            generated
        }
    };
    let db_path: PathBuf = env::var("USER_DB_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("user_data.db"));
    // The backup path: an explicit `USER_DB_BACKUP_PATH` (env or `.env`) wins;
    // otherwise default to the home directory, OUTSIDE the working folder, so a
    // deleted/moved folder cannot take the only backup with it.
    let backup_path: PathBuf = env::var("USER_DB_BACKUP_PATH")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(default_user_db_backup_path);

    let db = Arc::new(UserDatabase::new());
    if let Err(e) = db.initialize(&db_path).await {
        // Local DB unavailable — restore from the backup if one exists.
        if backup_path.exists() {
            eprintln!(
                "[UserDB] local DB unavailable — restoring from backup {}",
                backup_path.display()
            );
            let _ = std::fs::remove_file(format!("{}-wal", db_path.to_string_lossy()));
            let _ = std::fs::remove_file(format!("{}-shm", db_path.to_string_lossy()));
            let _ = std::fs::copy(&backup_path, &db_path);
            db.initialize(&db_path).await?;
        } else {
            return Err(e);
        }
    }

    // Periodic backup to the configured location (the backup dir is created by
    // `backup_to` on the first snapshot).
    {
        let db = Arc::clone(&db);
        let bp_task = backup_path.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
            loop {
                interval.tick().await;
                match db.backup_to(&bp_task).await {
                    Ok(()) => println!("[UserDB] backed up to {}", bp_task.display()),
                    Err(e) => eprintln!("[UserDB] backup failed: {}", e),
                }
            }
        });
        println!("[UserDB] Backup enabled at {}", backup_path.display());
    }

    let bind = env::var("USER_DB_BIND").unwrap_or_else(|_| "127.0.0.1".to_string());
    let listener = TcpListener::bind(format!("{}:{}", bind, port)).await?;
    println!(
        "[UserDB] Listening on {}:{} (engine-only access)",
        bind, port
    );

    // This db's own config.json is its single source of truth for tunable
    // numbers (the rank decay, score divisor, etc.) — it never reads another
    // module's config. Create with defaults if missing; re-read on a short
    // ticker so a streamer's edits apply live without a restart.
    let config_dir = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let _ = db.load_config(&config_dir)?;
    {
        let db = Arc::clone(&db);
        let dir = config_dir.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
            loop {
                interval.tick().await;
                db.reload_config(&dir);
            }
        });
    }

    loop {
        let (stream, addr) = listener.accept().await?;
        let db = Arc::clone(&db);
        let token = token.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, addr, db, token).await {
                eprintln!("[UserDB] Connection error from {}: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(
    stream: tokio::net::TcpStream,
    addr: SocketAddr,
    db: Arc<UserDatabase>,
    expected_token: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let ws = accept_async(stream).await?;
    let (mut write, mut read) = ws.split();

    while let Some(msg) = read.next().await {
        let Ok(WsMessage::Binary(data)) = msg else {
            continue;
        };

        eprintln!("[UserDB] received {} bytes from {}", data.len(), addr);

        let request = match UserDbRequest::decode(data.as_ref()) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("[UserDB] malformed request: {}", e);
                send_response(&mut write, fail("Malformed request", e.to_string())).await?;
                continue;
            }
        };

        // Auth check on every request.
        if request.auth_token != expected_token {
            send_response(&mut write, fail("Unauthorized", "Invalid auth token")).await?;
            continue;
        }

        let db2 = Arc::clone(&db);
        let req = request.clone();
        // Run each request in a contained task so a turso/Limbo "not yet
        // implemented" panic (unsupported SQL) returns an error response
        // instead of killing the whole connection.
        let handle = tokio::spawn(async move { dispatch(&db2, &req).await });
        let response = match handle.await {
            Ok(resp) => resp,
            Err(join) => {
                eprintln!("[UserDB] request panicked: {}", join);
                fail(
                    "Query panicked",
                    format!("a database operation panicked (unsupported SQL?): {}", join),
                )
            }
        };
        send_response(&mut write, response).await?;
    }

    let _ = addr;
    Ok(())
}

async fn dispatch(db: &Arc<UserDatabase>, request: &UserDbRequest) -> UserDbResponse {
    let Some(op) = &request.op else {
        return fail("Bad request", "No operation provided");
    };

    match op {
        user_db_request::Op::AddUser(add) => {
            let channel = add.channel.as_ref();
            // Handle "user exists already": find by channel first.
            if let Some(ch) = channel {
                if let Some(existing) = db
                    .find_user_by_channel(&ch.platform, &ch.channel_id, &ch.handle)
                    .await
                    .ok()
                    .flatten()
                {
                    return ok(
                        Some(existing),
                        "User already exists; returning existing".to_string(),
                    );
                }
            }
            match db.add_user(&add.username, channel).await {
                Ok(user) => ok(Some(user), "User added".to_string()),
                Err(e) => fail("Add user failed", e.to_string()),
            }
        }
        user_db_request::Op::DeleteUser(del) => {
            // Permission: only the user themselves, or owner/admin.
            let target = db.get_user_by_uuid(&del.uuid7).await.ok().flatten();
            if target.is_none() {
                return fail("Delete failed", "User not found");
            }
            let role = del.actor_role.to_lowercase();
            let is_self = del.actor_uuid7 == del.uuid7;
            let privileged = role == "owner" || role == "admin";
            if !is_self && !privileged {
                return fail(
                    "Permission denied",
                    "Only the user themselves or an owner/admin can delete a user",
                );
            }
            match db.delete_user(&del.uuid7).await {
                Ok(true) => ok(None, "User deleted".to_string()),
                Ok(false) => fail("Delete failed", "User not found"),
                Err(e) => fail("Delete failed", e.to_string()),
            }
        }
        user_db_request::Op::AddScore(s) => match db.adjust_score(&s.uuid7, s.delta, true).await {
            Ok(Some(user)) => ok(Some(user), "Score added".to_string()),
            Ok(None) => fail("Score add failed", "User not found"),
            Err(e) => fail("Score add failed", e.to_string()),
        },
        user_db_request::Op::RemoveScore(s) => {
            // NOTE: `RemoveScore` currently routes through `adjust_score(...,
            // is_merit = false)`, which only bumps the demerit counter
            // and does NOT change the score. Whether a "remove score" request
            // should actually subtract from the balance is an open design
            // question; the semantics are deliberately left as-is here.
            // `checked_neg` (not `-s.delta`) so `i32::MIN`, which has no positive
            // counterpart, is rejected instead of panicking/wrapping.
            let Some(delta) = s.delta.checked_neg() else {
                return fail(
                    "Score remove failed",
                    "delta overflow: i32::MIN cannot be negated",
                );
            };
            match db.adjust_score(&s.uuid7, delta, false).await {
                Ok(Some(user)) => ok(Some(user), "Score removed".to_string()),
                Ok(None) => fail("Score remove failed", "User not found"),
                Err(e) => fail("Score remove failed", e.to_string()),
            }
        }
        user_db_request::Op::AdjustScoreOnly(s) => {
            match db.adjust_score_only(&s.uuid7, s.delta).await {
                Ok(Some(user)) => ok(Some(user), "Score adjusted".to_string()),
                Ok(None) => fail("Score adjust failed", "User not found"),
                Err(e) => fail("Score adjust failed", e.to_string()),
            }
        }
        user_db_request::Op::RateUser(r) => {
            match db
                .rate_user(
                    &r.giver_uuid7,
                    &r.recipient_uuid7,
                    r.is_merit,
                    &r.platform,
                    &r.handle,
                    &r.reason,
                )
                .await
            {
                Ok(outcome) if outcome.applied => ok(None, outcome.message),
                Ok(outcome) => {
                    // Cooldown denial — not an internal error, but not applied.
                    let mut resp = ok(None, outcome.message.clone());
                    resp.success = false;
                    resp.error = outcome.message;
                    resp
                }
                Err(e) => fail("Rating failed", e.to_string()),
            }
        }
        user_db_request::Op::AddChannel(ac) => {
            match db.add_channel(&ac.uuid7, ac.channel.as_ref()).await {
                Ok(Some(user)) => ok(Some(user), "Channel added".to_string()),
                Ok(None) => fail("Add channel failed", "User not found"),
                Err(e) => fail("Add channel failed", e.to_string()),
            }
        }
        user_db_request::Op::RemoveChannel(rc) => {
            match db
                .remove_channel(&rc.uuid7, &rc.platform, &rc.channel_id)
                .await
            {
                Ok(Some(user)) => ok(Some(user), "Channel removed".to_string()),
                Ok(None) => fail("Remove channel failed", "User not found"),
                Err(e) => fail("Remove channel failed", e.to_string()),
            }
        }
        user_db_request::Op::GetUser(g) => {
            let user = if !g.uuid7.is_empty() {
                db.get_user_by_uuid(&g.uuid7).await.ok().flatten()
            } else {
                db.find_user_by_channel(&g.platform, &g.channel_id, &g.handle)
                    .await
                    .ok()
                    .flatten()
            };
            match user {
                Some(user) => ok(Some(user), "User found".to_string()),
                None => fail("Get user failed", "User not found"),
            }
        }
        user_db_request::Op::ListUsers(l) => {
            match db.list_users(&l.platform, l.limit, l.offset).await {
                Ok(users) => ok_many(users, "Users listed".to_string()),
                Err(e) => fail("List users failed", e.to_string()),
            }
        }
        user_db_request::Op::UpdateFlags(uf) => match db.update_flags(&uf.uuid7, &uf.flags).await {
            Ok(Some(user)) => ok(Some(user), "Flags updated".to_string()),
            Ok(None) => fail("Update flags failed", "User not found"),
            Err(e) => fail("Update flags failed", e.to_string()),
        },
        user_db_request::Op::SetRoles(sr) => {
            // Only owner/admin actors may change roles.
            let role = sr.actor_role.to_lowercase();
            if role != "owner" && role != "admin" {
                return fail("Permission denied", "Only owner/admin may change roles");
            }
            match db
                .set_roles(
                    &sr.uuid7,
                    sr.is_sponsor,
                    sr.is_moderator,
                    sr.is_admin,
                    sr.is_owner,
                )
                .await
            {
                Ok(Some(user)) => ok(Some(user), "Roles updated".to_string()),
                Ok(None) => fail("Set roles failed", "User not found"),
                Err(e) => fail("Set roles failed", e.to_string()),
            }
        }
        user_db_request::Op::ReadUserValue(rv) => {
            match db.read_user_value(&rv.uuid7, &rv.key).await {
                Ok(Some(value)) => ok_value(
                    proto::UserValueResult {
                        key: rv.key.clone(),
                        value,
                    },
                    "Value read".to_string(),
                ),
                Ok(None) => fail("Read value failed", "Value or user not found"),
                Err(e) => fail("Read value failed", e.to_string()),
            }
        }
        user_db_request::Op::WriteUserValue(wv) => {
            // TEMPORARY bridge: a reserved key means "merge accounts", not
            // "write a value" — see `MERGE_RESERVED_KEY`.
            if wv.key == MERGE_RESERVED_KEY {
                return dispatch_merge_bridge(db, wv).await;
            }
            // TEMPORARY bridge: the block reserved keys set/clear the global
            // block — see `dispatch_block_bridge`.
            if wv.key == BLOCK_RESERVED_KEY || wv.key == UNBLOCK_RESERVED_KEY {
                return dispatch_block_bridge(db, &wv.key, wv).await;
            }
            if wv.key == SET_USERNAME_RESERVED_KEY {
                return match db.set_username(&wv.uuid7, &wv.value).await {
                    Ok(Some(user)) => ok(Some(user), "Username updated".to_string()),
                    Ok(None) => fail("Rename failed", "User not found or empty username"),
                    Err(e) => fail("Rename failed", e.to_string()),
                };
            }
            if wv.key == SET_AVATAR_RESERVED_KEY {
                return match db.set_avatar(&wv.uuid7, &wv.value).await {
                    Ok(Some(user)) => ok(Some(user), "Avatar updated".to_string()),
                    Ok(None) => fail("Avatar failed", "User not found or empty avatar"),
                    Err(e) => fail("Avatar failed", e.to_string()),
                };
            }
            if wv.key == SET_ACCENT_RESERVED_KEY {
                return match db.set_accent_color(&wv.uuid7, &wv.value).await {
                    Ok(Some(user)) => ok(Some(user), "Accent color updated".to_string()),
                    Ok(None) => fail("Accent color failed", "User not found"),
                    Err(e) => fail("Accent color failed", e.to_string()),
                };
            }
            if wv.key == SET_HEAD_BACKGROUND_RESERVED_KEY {
                return match db.set_head_background_color(&wv.uuid7, &wv.value).await {
                    Ok(Some(user)) => ok(Some(user), "Primary color updated".to_string()),
                    Ok(None) => fail("Primary color failed", "User not found"),
                    Err(e) => fail("Primary color failed", e.to_string()),
                };
            }
            if wv.key == USER_CONFIG_RESERVED_KEY {
                return match db.update_user_config(&wv.uuid7, &wv.value).await {
                    Ok(Some(merged)) => ok_value(
                        proto::UserValueResult {
                            key: "user_config".to_string(),
                            value: merged,
                        },
                        "User config updated".to_string(),
                    ),
                    Ok(None) => fail("Update user config failed", "User not found"),
                    Err(e) => fail("Update user config failed", e.to_string()),
                };
            }
            match db.write_user_value(&wv.uuid7, &wv.key, &wv.value).await {
                Ok(Some(value)) => ok_value(
                    proto::UserValueResult {
                        key: wv.key.clone(),
                        value,
                    },
                    "Value written".to_string(),
                ),
                Ok(None) => fail("Write value failed", "User not found"),
                Err(e) => fail("Write value failed", e.to_string()),
            }
        }
        user_db_request::Op::DeleteUserValue(dv) => {
            match db.delete_user_value(&dv.uuid7, &dv.key).await {
                Ok(true) => ok(None, "Value deleted".to_string()),
                Ok(false) => fail("Delete value failed", "Value or user not found"),
                Err(e) => fail("Delete value failed", e.to_string()),
            }
        }
        user_db_request::Op::ListUserValues(lv) => match db.list_user_values(&lv.uuid7).await {
            Ok(entries) => {
                let results = entries
                    .into_iter()
                    .map(|(k, v)| proto::UserValueResult { key: k, value: v })
                    .collect();
                ok_values(results, "Values listed".to_string())
            }
            Err(e) => fail("List values failed", e.to_string()),
        },
        user_db_request::Op::DeductScore(d) => match db.deduct_score(&d.uuid7, d.amount).await {
            Ok(Some(user)) => ok(Some(user), "Score deducted".to_string()),
            Ok(None) => fail("Deduct failed", "User not found or insufficient score"),
            Err(e) => fail("Deduct failed", e.to_string()),
        },
        user_db_request::Op::GetRatingHistory(g) => {
            match db
                .get_rating_history(&g.uuid7, &g.kind, g.limit, g.offset)
                .await
            {
                Ok(entries) => ok_history(entries, "Rating history listed".to_string()),
                Err(e) => fail("Get rating history failed", e.to_string()),
            }
        }
        user_db_request::Op::SetRankConfig(_) => {
            // The db owns its config.json; this just asks it to re-read now.
            let dir = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            db.reload_config(&dir);
            ok(None, "Rank config refreshed".to_string())
        }
        user_db_request::Op::IncrementMessagesSent(m) => {
            match db.increment_messages_sent(&m.uuid7).await {
                Ok(Some(user)) => ok(Some(user), "Messages sent incremented".to_string()),
                Ok(None) => fail("Increment failed", "User not found"),
                Err(e) => fail("Increment failed", e.to_string()),
            }
        }
        user_db_request::Op::BanUser(b) => match db.ban_user(b).await {
            Ok(Some(record)) => ok_bans(vec![record], "User banned".to_string()),
            Ok(None) => fail("Ban failed", "User not found"),
            Err(e) => fail("Ban failed", e.to_string()),
        },
        user_db_request::Op::UnbanUser(u) => {
            match db.unban_user(&u.user_uuid7, &u.issuer_uuid7, &u.ban_id).await {
                Ok(_) => ok(None, "User unbanned".to_string()),
                Err(e) => fail("Unban failed", e.to_string()),
            }
        }
        user_db_request::Op::AppealBan(a) => match db.appeal_ban(&a.user_uuid7, &a.ban_id, &a.text).await {
            Ok(Some(record)) => ok_bans(vec![record], "Appeal filed".to_string()),
            Ok(None) => fail("Appeal failed", "No active ban to appeal"),
            Err(e) => fail("Appeal failed", e.to_string()),
        },
        user_db_request::Op::ListBannedUsers(_) => match db.list_banned_users().await {
            Ok(uuids) => ok_banned(uuids, "Banned users listed".to_string()),
            Err(e) => fail("List banned users failed", e.to_string()),
        },
        user_db_request::Op::ListBansByIssuer(r) => {
            match db
                .active_bans_by_issuer_since(&r.issuer_uuid7, r.since_ms)
                .await
            {
                Ok(records) => ok_bans(records, "Issuer bans listed".to_string()),
                Err(e) => fail("List issuer bans failed", e.to_string()),
            }
        }
        user_db_request::Op::ListUserBans(r) => match db.list_bans_for_user(&r.user_uuid7).await {
            Ok(records) => ok_bans(records, "User bans listed".to_string()),
            Err(e) => fail("List user bans failed", e.to_string()),
        },
        user_db_request::Op::ListUserTimeouts(r) => {
            match db.list_timeouts_for_user(&r.user_uuid7).await {
                Ok(records) => ok_timeouts(records, "User timeouts listed".to_string()),
                Err(e) => fail("List user timeouts failed", e.to_string()),
            }
        }
        user_db_request::Op::TimeoutUser(t) => match db.timeout_user(t).await {
            Ok(Some(record)) => ok_timeouts(vec![record], "User timed out".to_string()),
            Ok(None) => fail("Timeout failed", "User not found"),
            Err(e) => fail("Timeout failed", e.to_string()),
        },
        user_db_request::Op::RemoveTimeout(r) => {
            match db
                .remove_timeout(&r.user_uuid7, &r.issuer_uuid7, &r.timeout_id)
                .await
            {
                Ok(_) => ok(None, "Timeout removed".to_string()),
                Err(e) => fail("Remove timeout failed", e.to_string()),
            }
        }
        user_db_request::Op::ListTimeouts(_) => match db.list_active_timeouts().await {
            Ok(records) => ok_timeouts(records, "Timed-out users listed".to_string()),
            Err(e) => fail("List timeouts failed", e.to_string()),
        },
        user_db_request::Op::GrantRewards(g) => {
            match db
                .grant_rewards(
                    &g.uuid7,
                    &g.achievement_ids,
                    &g.unlock_ids,
                    &g.unlock_grants,
                    &g.source,
                )
                .await
            {
                Ok(outcome) => ok_rewards(outcome, "Rewards granted".to_string()),
                Err(e) => fail("Grant rewards failed", e.to_string()),
            }
        }
        user_db_request::Op::RecordDonation(r) => {
            match db.record_donation_ppp(&r.uuid7, r.ppp_micros).await {
                Ok(Some(user)) => ok(Some(user), "Donation recorded".to_string()),
                Ok(None) => fail("Record donation failed", "User not found"),
                Err(e) => fail("Record donation failed", e.to_string()),
            }
        }
        user_db_request::Op::RecordStreamAttendance(r) => {
            match db
                .record_stream_attendance(&r.uuid7, &r.stream_uuid7)
                .await
            {
                Ok(Some((user, newly_recorded))) => {
                    ok_attendance(user, newly_recorded, "Stream attendance recorded".to_string())
                }
                Ok(None) => fail("Record attendance failed", "User not found"),
                Err(e) => fail("Record attendance failed", e.to_string()),
            }
        }
        user_db_request::Op::SetEquipped(r) => {
            match db.set_equipped(&r.uuid7, &r.slot, &r.unlock_id).await {
                Ok(Some(state)) => ok_state(state, "Equipped updated".to_string()),
                Ok(None) => fail("Set equipped failed", "User not found"),
                Err(e) => fail("Set equipped failed", e.to_string()),
            }
        }
        user_db_request::Op::GetAchievementState(g) => {
            match db.get_achievement_state(&g.uuid7).await {
                Ok(Some(state)) => ok_state(state, "Achievement state".to_string()),
                Ok(None) => fail("Get achievement state failed", "User not found"),
                Err(e) => fail("Get achievement state failed", e.to_string()),
            }
        }
    }
}

fn ok(user: Option<User>, message: impl Into<String>) -> UserDbResponse {
    UserDbResponse {
        success: true,
        error: String::new(),
        user,
        users: Vec::new(),
        message: message.into(),
        value: None,
        values: Vec::new(),
        rating_history: Vec::new(),
        banned_user_uuids: Vec::new(),
        bans: Vec::new(),
        timeouts: Vec::new(),
        achievements: Vec::new(),
        unlocks: Vec::new(),
        equipped: Vec::new(),
        newly_granted_achievements: Vec::new(),
        newly_granted_unlocks: Vec::new(),
        newly_recorded: false,
    }
}

fn ok_many(users: Vec<User>, message: impl Into<String>) -> UserDbResponse {
    UserDbResponse {
        success: true,
        error: String::new(),
        user: None,
        users,
        message: message.into(),
        value: None,
        values: Vec::new(),
        rating_history: Vec::new(),
        banned_user_uuids: Vec::new(),
        bans: Vec::new(),
        timeouts: Vec::new(),
        achievements: Vec::new(),
        unlocks: Vec::new(),
        equipped: Vec::new(),
        newly_granted_achievements: Vec::new(),
        newly_granted_unlocks: Vec::new(),
        newly_recorded: false,
    }
}

fn ok_value(value: proto::UserValueResult, message: impl Into<String>) -> UserDbResponse {
    UserDbResponse {
        success: true,
        error: String::new(),
        user: None,
        users: Vec::new(),
        message: message.into(),
        value: Some(value),
        values: Vec::new(),
        rating_history: Vec::new(),
        banned_user_uuids: Vec::new(),
        bans: Vec::new(),
        timeouts: Vec::new(),
        achievements: Vec::new(),
        unlocks: Vec::new(),
        equipped: Vec::new(),
        newly_granted_achievements: Vec::new(),
        newly_granted_unlocks: Vec::new(),
        newly_recorded: false,
    }
}

fn ok_values(values: Vec<proto::UserValueResult>, message: impl Into<String>) -> UserDbResponse {
    UserDbResponse {
        success: true,
        error: String::new(),
        user: None,
        users: Vec::new(),
        message: message.into(),
        value: None,
        values,
        rating_history: Vec::new(),
        banned_user_uuids: Vec::new(),
        bans: Vec::new(),
        timeouts: Vec::new(),
        achievements: Vec::new(),
        unlocks: Vec::new(),
        equipped: Vec::new(),
        newly_granted_achievements: Vec::new(),
        newly_granted_unlocks: Vec::new(),
        newly_recorded: false,
    }
}

fn ok_history(
    entries: Vec<proto::RatingHistoryEntry>,
    message: impl Into<String>,
) -> UserDbResponse {
    UserDbResponse {
        success: true,
        error: String::new(),
        user: None,
        users: Vec::new(),
        message: message.into(),
        value: None,
        values: Vec::new(),
        rating_history: entries,
        banned_user_uuids: Vec::new(),
        bans: Vec::new(),
        timeouts: Vec::new(),
        achievements: Vec::new(),
        unlocks: Vec::new(),
        equipped: Vec::new(),
        newly_granted_achievements: Vec::new(),
        newly_granted_unlocks: Vec::new(),
        newly_recorded: false,
    }
}

fn ok_banned(uuids: Vec<String>, message: impl Into<String>) -> UserDbResponse {
    UserDbResponse {
        success: true,
        error: String::new(),
        user: None,
        users: Vec::new(),
        message: message.into(),
        value: None,
        values: Vec::new(),
        rating_history: Vec::new(),
        banned_user_uuids: uuids,
        bans: Vec::new(),
        timeouts: Vec::new(),
        achievements: Vec::new(),
        unlocks: Vec::new(),
        equipped: Vec::new(),
        newly_granted_achievements: Vec::new(),
        newly_granted_unlocks: Vec::new(),
        newly_recorded: false,
    }
}

fn ok_bans(bans: Vec<proto::BanRecord>, message: impl Into<String>) -> UserDbResponse {
    UserDbResponse {
        success: true,
        error: String::new(),
        user: None,
        users: Vec::new(),
        message: message.into(),
        value: None,
        values: Vec::new(),
        rating_history: Vec::new(),
        banned_user_uuids: Vec::new(),
        bans,
        timeouts: Vec::new(),
        achievements: Vec::new(),
        unlocks: Vec::new(),
        equipped: Vec::new(),
        newly_granted_achievements: Vec::new(),
        newly_granted_unlocks: Vec::new(),
        newly_recorded: false,
    }
}

fn ok_timeouts(timeouts: Vec<proto::TimeoutRecord>, message: impl Into<String>) -> UserDbResponse {
    UserDbResponse {
        success: true,
        error: String::new(),
        user: None,
        users: Vec::new(),
        message: message.into(),
        value: None,
        values: Vec::new(),
        rating_history: Vec::new(),
        banned_user_uuids: Vec::new(),
        bans: Vec::new(),
        timeouts,
        achievements: Vec::new(),
        unlocks: Vec::new(),
        equipped: Vec::new(),
        newly_granted_achievements: Vec::new(),
        newly_granted_unlocks: Vec::new(),
        newly_recorded: false,
    }
}

fn ok_rewards(outcome: db::GrantRewardsOutcome, message: impl Into<String>) -> UserDbResponse {
    let mut resp = ok(None, message);
    resp.newly_granted_achievements = outcome.newly_granted_achievements;
    resp.newly_granted_unlocks = outcome.newly_granted_unlocks;
    resp
}

fn ok_attendance(user: User, newly_recorded: bool, message: impl Into<String>) -> UserDbResponse {
    let mut resp = ok(Some(user), message);
    resp.newly_recorded = newly_recorded;
    resp
}

fn ok_state(state: db::AchievementState, message: impl Into<String>) -> UserDbResponse {
    let mut resp = ok(None, message);
    resp.achievements = state.achievements;
    resp.unlocks = state.unlocks;
    resp.equipped = state.equipped;
    resp
}

fn fail(error: impl Into<String>, detail: impl Into<String>) -> UserDbResponse {
    UserDbResponse {
        success: false,
        error: format!("{}: {}", error.into(), detail.into()),
        user: None,
        users: Vec::new(),
        message: String::new(),
        value: None,
        values: Vec::new(),
        rating_history: Vec::new(),
        banned_user_uuids: Vec::new(),
        bans: Vec::new(),
        timeouts: Vec::new(),
        achievements: Vec::new(),
        unlocks: Vec::new(),
        equipped: Vec::new(),
        newly_granted_achievements: Vec::new(),
        newly_granted_unlocks: Vec::new(),
        newly_recorded: false,
    }
}

async fn send_response(
    write: &mut (impl SinkExt<WsMessage, Error = tokio_tungstenite::tungstenite::Error> + Unpin),
    response: UserDbResponse,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut buf = Vec::new();
    response.encode(&mut buf)?;
    write.send(WsMessage::Binary(buf)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn remove_score_with_i32_min_is_rejected_not_panicking() {
        // Uninitialized DB is fine: the overflow guard runs before any query.
        let db = Arc::new(UserDatabase::new());
        let req = UserDbRequest {
            auth_token: "t".into(),
            op: Some(user_db_request::Op::RemoveScore(proto::ScoreRequest {
                uuid7: "nobody".into(),
                delta: i32::MIN,
                reason: String::new(),
            })),
        };
        let resp = dispatch(&db, &req).await;
        assert!(!resp.success, "i32::MIN must be rejected, not panic");
        assert!(resp.error.contains("overflow"), "error was: {}", resp.error);
    }

    #[test]
    fn default_backup_path_lives_under_home() {
        let p = default_user_db_backup_path();
        assert!(
            p.ends_with(".cockatiel/backups/user_data_backup.db"),
            "got {p:?}"
        );
    }

    /// TEMPORARY bridge (see `MERGE_RESERVED_KEY`): a WriteUserValue carrying the
    /// reserved key merges the two users instead of storing a value, while an
    /// ordinary key still writes normally.
    #[tokio::test]
    async fn merge_bridge_merges_and_normal_key_still_writes() {
        let dir = std::env::temp_dir().join(format!("cok_udb_main_test_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Arc::new(UserDatabase::new());
        db.initialize(&dir.join("t.db")).await.unwrap();

        let chan = |id: &str| proto::ChannelRef {
            platform: "test".into(),
            channel_id: id.into(),
            handle: id.into(),
        };
        let primary = db
            .add_user("primary", Some(&chan("cp")))
            .await
            .unwrap()
            .uuid7;
        let secondary = db
            .add_user("secondary", Some(&chan("cs")))
            .await
            .unwrap()
            .uuid7;

        let merge_req = UserDbRequest {
            auth_token: "t".into(),
            op: Some(user_db_request::Op::WriteUserValue(
                proto::UserValueRequest {
                    uuid7: primary.clone(),
                    key: MERGE_RESERVED_KEY.into(),
                    value: serde_json::json!({
                        "primary_uuid7": primary,
                        "secondary_uuid7": secondary,
                        "username": "merged",
                        "roles_from_secondary": false,
                    })
                    .to_string(),
                },
            )),
        };
        let resp = dispatch(&db, &merge_req).await;
        assert!(resp.success, "merge bridge must succeed: {}", resp.error);
        assert_eq!(
            resp.user.as_ref().map(|u| u.username.as_str()),
            Some("merged")
        );
        assert!(
            db.get_user_by_uuid(&secondary).await.unwrap().is_none(),
            "the secondary must be gone after the merge"
        );
        assert!(
            db.read_user_value(&primary, MERGE_RESERVED_KEY)
                .await
                .unwrap()
                .is_none(),
            "the reserved key must never be stored as a value"
        );

        // An ordinary key still writes through unchanged.
        let write_req = UserDbRequest {
            auth_token: "t".into(),
            op: Some(user_db_request::Op::WriteUserValue(
                proto::UserValueRequest {
                    uuid7: primary.clone(),
                    key: "theme".into(),
                    value: "dark".into(),
                },
            )),
        };
        let resp = dispatch(&db, &write_req).await;
        assert!(resp.success, "normal write must succeed: {}", resp.error);
        assert_eq!(
            db.read_user_value(&primary, "theme")
                .await
                .unwrap()
                .unwrap(),
            "dark"
        );
    }

    /// The global-block bridge: a `WriteUserValue` under the block reserved key
    /// sets the `"blocked"` flag, under the unblock key clears it, and neither
    /// reserved key is ever stored as a user value.
    #[tokio::test]
    async fn block_bridge_sets_and_clears_the_block_flag() {
        let dir =
            std::env::temp_dir().join(format!("cok_udb_block_test_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Arc::new(UserDatabase::new());
        db.initialize(&dir.join("t.db")).await.unwrap();

        let chan = proto::ChannelRef {
            platform: "test".into(),
            channel_id: "c1".into(),
            handle: "u".into(),
        };
        let uid = db.add_user("u", Some(&chan)).await.unwrap().uuid7;

        let block_req = UserDbRequest {
            auth_token: "t".into(),
            op: Some(user_db_request::Op::WriteUserValue(
                proto::UserValueRequest {
                    uuid7: uid.clone(),
                    key: BLOCK_RESERVED_KEY.into(),
                    value: serde_json::json!({
                        "reason": "spam",
                        "by": { "uuid7": "mod-1", "platform": "twitch", "handle": "mod" },
                    })
                    .to_string(),
                },
            )),
        };
        let resp = dispatch(&db, &block_req).await;
        assert!(resp.success, "block bridge must succeed: {}", resp.error);
        let flags: serde_json::Value =
            serde_json::from_str(&resp.user.as_ref().unwrap().flags).unwrap();
        assert_eq!(flags["blocked"]["reason"], "spam");
        assert_eq!(flags["blocked"]["by"]["uuid7"], "mod-1");
        assert!(
            db.read_user_value(&uid, BLOCK_RESERVED_KEY)
                .await
                .unwrap()
                .is_none(),
            "the block reserved key must never be stored as a value"
        );

        let unblock_req = UserDbRequest {
            auth_token: "t".into(),
            op: Some(user_db_request::Op::WriteUserValue(
                proto::UserValueRequest {
                    uuid7: uid.clone(),
                    key: UNBLOCK_RESERVED_KEY.into(),
                    value: String::new(),
                },
            )),
        };
        let resp = dispatch(&db, &unblock_req).await;
        assert!(resp.success, "unblock bridge must succeed: {}", resp.error);
        let flags: serde_json::Value =
            serde_json::from_str(&resp.user.as_ref().unwrap().flags).unwrap();
        assert!(flags.get("blocked").is_none(), "unblock must clear the key");
    }

    /// The per-user config bridge deep-merges through `WriteUserValue`, never
    /// stores the reserved key, and reports the merged config in the value.
    #[tokio::test]
    async fn user_config_bridge_merges_without_storing_reserved_key() {
        let dir = std::env::temp_dir().join(format!("cok_udb_cfg_test_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Arc::new(UserDatabase::new());
        db.initialize(&dir.join("t.db")).await.unwrap();

        let chan = proto::ChannelRef {
            platform: "test".into(),
            channel_id: "c1".into(),
            handle: "u".into(),
        };
        let uid = db.add_user("u", Some(&chan)).await.unwrap().uuid7;

        let req = |patch: &str| UserDbRequest {
            auth_token: "t".into(),
            op: Some(user_db_request::Op::WriteUserValue(
                proto::UserValueRequest {
                    uuid7: uid.clone(),
                    key: USER_CONFIG_RESERVED_KEY.into(),
                    value: patch.into(),
                },
            )),
        };
        let resp = dispatch(&db, &req(r#"{"mod_a":{"x":1}}"#)).await;
        assert!(resp.success, "config bridge must succeed: {}", resp.error);
        let value = resp.value.as_ref().expect("merged value returned");
        assert_eq!(value.key, "user_config");
        assert_eq!(value.value, r#"{"mod_a":{"x":1}}"#);

        let resp = dispatch(&db, &req(r#"{"mod_a":{"x":2,"y":3},"mod_b":{"z":true}}"#)).await;
        assert!(resp.success, "second merge must succeed: {}", resp.error);
        assert_eq!(
            resp.value.as_ref().unwrap().value,
            r#"{"mod_a":{"x":2,"y":3},"mod_b":{"z":true}}"#
        );
        assert!(
            db.read_user_value(&uid, USER_CONFIG_RESERVED_KEY)
                .await
                .unwrap()
                .is_none(),
            "reserved key must never be stored as a user value"
        );

        let missing = dispatch(
            &db,
            &UserDbRequest {
                auth_token: "t".into(),
                op: Some(user_db_request::Op::WriteUserValue(
                    proto::UserValueRequest {
                        uuid7: "missing".into(),
                        key: USER_CONFIG_RESERVED_KEY.into(),
                        value: r#"{"mod_a":{"x":1}}"#.into(),
                    },
                )),
            },
        )
        .await;
        assert!(!missing.success, "missing user must fail");
        let bad = dispatch(&db, &req("not json")).await;
        assert!(!bad.success, "malformed patch must fail");
    }
}
