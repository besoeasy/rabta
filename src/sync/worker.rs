use std::time::Duration;

use super::client::{SyncClient, SyncRequest};
use super::range::{RangeSummary, compute_range_summary, get_adaptive_ranges};
use crate::api::AppState;
use crate::sync::battery::{self, EVENT_COST, SYNC_BATTERY_MAX, SYNC_FLOOR};
use crate::types::{BlobHash, EventId};

/// Poll delay after `streak` consecutive sync failures to this peer:
/// 5s doubling to a 5-minute cap. Purely local retry politeness toward
/// a failing peer — admission and charging are the battery's job.
fn backoff_delay(streak: u32) -> Duration {
    Duration::from_secs((5u64 << streak.min(6)).min(300))
}

pub async fn run_peer_worker(
    state: AppState,
    peer_url: String,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    let client = SyncClient::new(state.identity.clone());
    let mut failure_streak: u32 = 0;
    let mut pending_push_ids: Vec<EventId> = Vec::new();
    let mut paused_logged = false;
    let mut suggested_windows: Vec<(i64, i64)> = Vec::new();

    tracing::info!(peer = %peer_url, "started sync worker for peer");

    'worker: loop {
        tokio::select! {
            _ = tokio::time::sleep(backoff_delay(failure_streak)) => {},
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    tracing::info!(peer = %peer_url, "sync worker shutting down");
                    break;
                }
            }
        }

        let now = crate::store::reaper::now();

        // 0. Auto-disable: while our battery is below the 75% sync floor, skip the pass.
        let regen = state.cfg.battery_regen_per_sec;
        let battery_now = state
            .db
            .write(move |c| battery::refill_battery(c, now, SYNC_BATTERY_MAX, regen))
            .await
            .ok();
        if let Some(b) = battery_now {
            if !b.sync_admitted() {
                if !paused_logged {
                    paused_logged = true;
                    tracing::info!(
                        peer = %peer_url,
                        battery = b.remaining,
                        floor = SYNC_FLOOR,
                        "battery below sync floor; outbound sync paused"
                    );
                }
                continue;
            }
            if paused_logged {
                paused_logged = false;
                tracing::info!(peer = %peer_url, "battery recovered; outbound sync resumed");
            }
        }

        // Ensure the peer status row exists (last_seen drives stale pruning).
        let peer_url_clone = peer_url.clone();
        let _ = state
            .db
            .write(move |c| {
                c.execute(
                    "INSERT INTO sync_peers (url, last_seen_at) VALUES (?1, ?2)
                     ON CONFLICT(url) DO UPDATE SET last_seen_at = excluded.last_seen_at",
                    rusqlite::params![peer_url_clone, now],
                )
            })
            .await;

        // 2. Fetch local root and range summaries, reusing the cached plan
        // while the committed event version, windows, and expiries hold.
        let (root, query_ranges) = state
            .db
            .read({
                let suggested_windows = suggested_windows.clone();
                let plans = state.plans.clone();
                move |c| {
                    // Read the version first: a change during the scan only
                    // makes the stored plan older than its key, so it misses.
                    let version = crate::store::events::committed_event_version(c).unwrap_or(0);
                    if let Some(plan) = plans.get(version, now, &suggested_windows) {
                        return (plan.root, plan.ranges);
                    }

                    let root =
                        compute_range_summary(c, now, 0, i64::MAX).unwrap_or(RangeSummary {
                            start: 0,
                            end: i64::MAX,
                            count: 0,
                            digest: "0000000000000000".into(),
                        });
                    let (windows, mut ranges): (Vec<(i64, i64)>, Vec<RangeSummary>) =
                        if suggested_windows.is_empty() {
                            // get_adaptive_ranges already built the summaries; keep
                            // them instead of recomputing each window.
                            let ranges = get_adaptive_ranges(c, now, 16)
                                .unwrap_or_else(|_| vec![root.clone()]);
                            let windows = ranges.iter().map(|s| (s.start, s.end)).collect();
                            (windows, ranges)
                        } else {
                            let windows = suggested_windows.clone();
                            let mut ranges = Vec::with_capacity(windows.len());
                            for (start, end) in windows.iter().take(32) {
                                if let Ok(s) = compute_range_summary(c, now, *start, *end) {
                                    ranges.push(s);
                                }
                            }
                            (windows, ranges)
                        };
                    if ranges.is_empty() {
                        ranges.push(root.clone());
                    }
                    let min_expires: i64 = c
                        .query_row(
                            "SELECT COALESCE(MIN(expires_at), ?1) FROM events WHERE expires_at > ?2",
                            rusqlite::params![i64::MAX, now],
                            |r| r.get(0),
                        )
                        .unwrap_or(i64::MAX);
                    plans.put(
                        version,
                        min_expires,
                        windows,
                        crate::sync::plan::ReconcilePlan {
                            root: root.clone(),
                            ranges: ranges.clone(),
                        },
                    );
                    (root, ranges)
                }
            })
            .await;

        // 3. Collect events to push
        let ids_to_push = std::mem::take(&mut pending_push_ids);
        let push_events = state
            .db
            .read(move |c| {
                let mut events = Vec::new();
                if !ids_to_push.is_empty()
                    && let Ok(evs) = super::range::fetch_events_by_ids(c, now, &ids_to_push)
                {
                    events.extend(evs);
                }

                // If fewer than 50 events queued, also push the most recent events
                if events.len() < 50 {
                    let limit = 50 - events.len();
                    if let Ok(recent) = super::range::fetch_recent_events(c, now, limit) {
                        for ev in recent {
                            if !events.contains(&ev) {
                                events.push(ev);
                            }
                        }
                    }
                }
                events
            })
            .await;

        let epoch_hex = state
            .db
            .read(|c| {
                let ep: Option<Vec<u8>> = c
                    .query_row("SELECT epoch FROM sync_meta WHERE id = 1", [], |r| r.get(0))
                    .ok();
                ep.map(hex::encode).unwrap_or_else(|| "0".repeat(32))
            })
            .await;

        let req = SyncRequest {
            epoch: epoch_hex,
            root,
            ranges: query_ranges,
            push_events,
            request_id: format!("req-{}", now),
        };

        // 4. Send sync request to peer (abortable at shutdown so the worker
        // drains promptly instead of riding out the client timeout).
        let send_result = tokio::select! {
            res = client.send_sync(&peer_url, &req, now) => Some(res),
            _ = shutdown_rx.changed() => None,
        };
        match send_result {
            None => break 'worker,
            Some(Ok(resp)) => {
                failure_streak = 0;
                let peer_battery_remaining = resp.battery.remaining;
                let peer_battery_max = resp.battery.max;

                // Ingest pulled events
                let events_to_ingest = resp.pull_events;
                let state_clone = state.clone();
                let peer_url_for_db = peer_url.clone();

                let (_, quota_stopped) = state
                    .db
                    .write(move |c| {
                        let battery_now = battery::refill_battery(c, now, SYNC_BATTERY_MAX, regen)?;
                        let mut quota_stopped = !battery_now.sync_admitted();
                        let mut newly_accepted = 0;

                        if !quota_stopped {
                            // Ingest inside one transaction with per-event
                            // battery reserve + pressure check (mirrors local
                            // ingest): rollback refunds the batch's charges,
                            // and dedup is recorded only after commit.
                            let tx = c.unchecked_transaction()?;
                            let mut stored_ids: Vec<EventId> = Vec::new();
                            for ev_val in events_to_ingest {
                                let Ok(bytes) = serde_json::to_vec(&ev_val) else {
                                    continue;
                                };
                                let Ok(parsed) =
                                    crate::store::events::parse_and_verify(&bytes, now)
                                else {
                                    continue;
                                };

                                if state_clone.dedup.is_duplicate(&parsed.id) {
                                    continue;
                                }

                                if battery::reserve_battery(
                                    &tx,
                                    EVENT_COST,
                                    now,
                                    SYNC_BATTERY_MAX,
                                    regen,
                                )
                                .is_err()
                                {
                                    quota_stopped = true;
                                    break;
                                }

                                let claims =
                                    crate::store::events::new_claim_bytes(&tx, &parsed.blobs)
                                        .unwrap_or(0);
                                if crate::store::reaper::event_pressure_check(
                                    &tx,
                                    &state_clone.cfg,
                                    parsed.size as u64 + claims.max(0) as u64,
                                )
                                .is_err()
                                {
                                    break;
                                }

                                match crate::store::events::insert_event(&tx, &parsed) {
                                    Ok(true) => {
                                        stored_ids.push(parsed.id);
                                        let _ = super::blob::enqueue_missing_blobs(
                                            &tx,
                                            &parsed.blobs,
                                            now,
                                        );
                                        newly_accepted += 1;
                                    }
                                    Ok(false) => {
                                        stored_ids.push(parsed.id);
                                    }
                                    Err(_) => {}
                                }
                            }
                            tx.commit()?;
                            for id in stored_ids {
                                state_clone.dedup.record(id);
                            }
                        }

                        let _ = c.execute(
                            "UPDATE sync_peers SET last_success_at = ?1 WHERE url = ?2",
                            rusqlite::params![now, peer_url_for_db],
                        );

                        let _ = c.execute(
                            "INSERT INTO peer_battery (url, remaining, max, updated_at)
                             VALUES (?1, ?2, ?3, ?4)
                             ON CONFLICT(url) DO UPDATE SET
                               remaining = excluded.remaining,
                               max = excluded.max,
                               updated_at = excluded.updated_at",
                            rusqlite::params![
                                peer_url_for_db,
                                peer_battery_remaining,
                                peer_battery_max,
                                now
                            ],
                        );

                        Ok::<(i32, bool), rusqlite::Error>((newly_accepted, quota_stopped))
                    })
                    .await
                    .unwrap_or((0, true));

                // Reconcile divergent small ranges: check what local events we have in those ranges that peer lacks
                let divergent_ranges = if !resp.divergent_ranges.is_empty() {
                    resp.divergent_ranges.clone()
                } else if !resp.known_ids.is_empty() {
                    vec![(0, i64::MAX)]
                } else {
                    Vec::new()
                };

                if !divergent_ranges.is_empty() {
                    let known_hex_set: std::collections::HashSet<String> =
                        resp.known_ids.iter().cloned().collect();
                    let missing_on_peer = state
                        .db
                        .read(move |c| {
                            let mut needed = Vec::new();
                            for (start, end) in divergent_ranges {
                                if let Ok(local_ids) =
                                    super::range::fetch_event_ids_in_range(c, now, start, end, 100)
                                {
                                    for id in local_ids {
                                        if !known_hex_set.contains(&id.to_hex()) {
                                            needed.push(id);
                                        }
                                    }
                                }
                            }
                            needed
                        })
                        .await;
                    for id in missing_on_peer {
                        if !pending_push_ids.contains(&id) {
                            pending_push_ids.push(id);
                        }
                    }
                }

                // Peer-suggested sub-ranges: keep only the window bounds; the next pass re-computes local summaries
                suggested_windows = resp.sub_ranges.iter().map(|s| (s.start, s.end)).collect();

                // Download pending blobs from peer
                let blob_hashes = resp.missing_blobs;
                if !quota_stopped {
                    let pending_blobs = state
                        .db
                        .read(move |c| {
                            super::blob::next_pending_blobs(c, 2, now).unwrap_or_default()
                        })
                        .await;

                    for item in pending_blobs {
                        let hash = item.hash;
                        let claimed = state
                            .db
                            .write(move |c| super::blob::mark_blob_downloading(c, &hash))
                            .await
                            .unwrap_or(false);
                        if !claimed {
                            // Another peer worker claimed this blob first.
                            continue;
                        }

                        let dl_res = tokio::select! {
                            res = super::blob::download_blob(
                                client.http(),
                                &peer_url,
                                &hash,
                                &state.cfg.data_dir,
                                state.cfg.max_single_blob,
                            ) => res,
                            _ = shutdown_rx.changed() => {
                                // Requeue instead of stranding the row in
                                // 'downloading' (boot reset is the backstop
                                // if the process exits before this lands).
                                let h = item.hash;
                                let _ = state
                                    .db
                                    .write(move |c| super::blob::mark_blob_failed(c, &h, now))
                                    .await;
                                break 'worker;
                            }
                        };

                        match dl_res {
                            Ok(tmp_path) => {
                                let size = tokio::fs::metadata(&tmp_path)
                                    .await
                                    .map(|m| m.len())
                                    .unwrap_or(0);
                                let staged =
                                    crate::store::blobs::Staged::new(item.hash, size, tmp_path);
                                match crate::store::blobs::install_staged(
                                    &state.db,
                                    &state.cfg,
                                    staged,
                                    battery::BLOB_COST,
                                )
                                .await
                                {
                                    Ok(crate::store::blobs::Install::Quota { .. }) => {
                                        let h = item.hash;
                                        let _ = state
                                            .db
                                            .write(move |c| {
                                                super::blob::mark_blob_failed(c, &h, now)
                                            })
                                            .await;
                                        break;
                                    }
                                    Ok(crate::store::blobs::Install::NotEncrypted) => {
                                        tracing::warn!(peer = %peer_url, hash = %item.hash, "peer served non-encrypted blob; refused");
                                        let h = item.hash;
                                        let _ = state
                                            .db
                                            .write(move |c| {
                                                super::blob::mark_blob_failed(c, &h, now)
                                            })
                                            .await;
                                    }
                                    Ok(_) => {
                                        let h = item.hash;
                                        let _ = state
                                            .db
                                            .write(move |c| super::blob::mark_blob_completed(c, &h))
                                            .await;
                                    }
                                    Err(e) => {
                                        tracing::warn!(peer = %peer_url, hash = %item.hash, error = %e, "install downloaded blob failed");
                                        let h = item.hash;
                                        let _ = state
                                            .db
                                            .write(move |c| {
                                                super::blob::mark_blob_failed(c, &h, now)
                                            })
                                            .await;
                                    }
                                }
                            }
                            Err(e) => {
                                tracing::warn!(peer = %peer_url, hash = %item.hash, error = %e, "blob download failed");
                                let h = item.hash;
                                let _ = state
                                    .db
                                    .write(move |c| super::blob::mark_blob_failed(c, &h, now))
                                    .await;
                            }
                        }
                    }
                }

                // Upload missing blobs to peer if we have them locally.
                // The peer is untrusted: only well-formed 64-hex hashes
                // are decoded and used; anything else is skipped, never
                // interpreted as a path.
                for missing_hex in blob_hashes.iter().take(2) {
                    let Ok(hash) = BlobHash::from_hex_lenient(missing_hex) else {
                        tracing::warn!(peer = %peer_url, hash = %missing_hex, "peer suggested a malformed blob hash; skipping");
                        continue;
                    };
                    let uploaded = tokio::select! {
                        res = super::blob::upload_blob(
                            client.http(),
                            &peer_url,
                            &hash,
                            &state.cfg.data_dir,
                        ) => res,
                        _ = shutdown_rx.changed() => break 'worker,
                    };
                    let _ = uploaded;
                }
            }
            Some(Err(e)) => {
                failure_streak = failure_streak.saturating_add(1);
                tracing::warn!(peer = %peer_url, error = %e, "sync call failed");
                let peer_url_err = peer_url.clone();
                let err_text: String = e.to_string().chars().take(300).collect();
                let _ = state
                    .db
                    .write(move |c| {
                        c.execute(
                            "INSERT INTO sync_peers (url, last_seen_at, last_error, last_error_at)
                             VALUES (?1, ?2, ?3, ?4)
                             ON CONFLICT(url) DO UPDATE SET
                               last_seen_at = excluded.last_seen_at,
                               last_error = excluded.last_error,
                               last_error_at = excluded.last_error_at",
                            rusqlite::params![peer_url_err, now, err_text, now],
                        )
                    })
                    .await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use sha2::{Digest, Sha256};
    use std::path::PathBuf;
    use tokio::net::TcpListener;

    fn temp_dir(tag: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("rabta-worker-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn make_test_event(
        key: &SigningKey,
        collection: &str,
        now: i64,
    ) -> (serde_json::Value, EventId) {
        let created_at = now - 10;
        let expires_at = now + 3600;
        let owner = format!("ed25519:{}", hex::encode(key.verifying_key().to_bytes()));
        let data = serde_json::json!({"msg": "replication test"});
        let canonical =
            crate::canon::digest_value(collection, created_at, expires_at, &owner, &[], &data, &[]);
        let digest: [u8; 32] = Sha256::digest(crate::canon::canonical_value(&canonical)).into();
        let sig = key.sign(&digest);
        let val = serde_json::json!({
            "collection": collection,
            "created_at": created_at,
            "data": data,
            "expires_at": expires_at,
            "labels": [],
            "blobs": [],
            "owner": owner,
            "id": hex::encode(digest),
            "sig": hex::encode(sig.to_bytes()),
        });
        (val, EventId::new(digest))
    }

    #[test]
    fn backoff_doubles_to_cap() {
        assert_eq!(backoff_delay(0), Duration::from_secs(5));
        assert_eq!(backoff_delay(1), Duration::from_secs(10));
        assert_eq!(backoff_delay(3), Duration::from_secs(40));
        assert_eq!(backoff_delay(6), Duration::from_secs(300));
        assert_eq!(backoff_delay(100), Duration::from_secs(300));
    }

    #[tokio::test]
    async fn test_two_nodes_sync_and_repull_deleted_event() {
        let dir_a = temp_dir("node-a");
        let dir_b = temp_dir("node-b");

        let cfg_a = crate::config::Config::test_cfg(&dir_a, 10_000_000);
        let identity_a = crate::identity::NodeIdentity::generate();
        let db_a = crate::db::Db::open(&dir_a);
        let access_a = crate::store::blobs::AccessTracker::spawn(db_a.clone());
        let state_a = crate::api::Node::new(cfg_a, db_a, identity_a, access_a.tracker);

        let cfg_b = crate::config::Config::test_cfg(&dir_b, 10_000_000);
        let identity_b = crate::identity::NodeIdentity::generate();
        let db_b = crate::db::Db::open(&dir_b);
        let access_b = crate::store::blobs::AccessTracker::spawn(db_b.clone());
        let state_b = crate::api::Node::new(cfg_b, db_b, identity_b, access_b.tracker);

        // Bind servers
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let url_a = format!("http://{}", addr_a);

        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_b.local_addr().unwrap();
        let url_b = format!("http://{}", addr_b);

        let app_a = crate::router(state_a.clone());
        let app_b = crate::router(state_b.clone());

        tokio::spawn(async move {
            axum::serve(listener_a, app_a).await.ok();
        });
        tokio::spawn(async move {
            axum::serve(listener_b, app_b).await.ok();
        });

        let (shutdown_tx, shutdown_rx_b) = tokio::sync::watch::channel(false);
        let (_shutdown_tx_a, shutdown_rx_a) = tokio::sync::watch::channel(false);

        // Run worker on Node B syncing from Node A
        let state_b_clone = state_b.clone();
        let url_a_clone = url_a.clone();
        tokio::spawn(async move {
            run_peer_worker(state_b_clone, url_a_clone, shutdown_rx_b).await;
        });

        // Run worker on Node A syncing from Node B
        let state_a_clone = state_a.clone();
        let url_b_clone = url_b.clone();
        tokio::spawn(async move {
            run_peer_worker(state_a_clone, url_b_clone, shutdown_rx_a).await;
        });

        let now = crate::store::reaper::now();
        let event_key = SigningKey::from_bytes(&[7u8; 32]);
        let (event_val, event_id) = make_test_event(&event_key, "chat", now);

        // 1. Insert event on Node A
        let bytes = serde_json::to_vec(&event_val).unwrap();
        let parsed = crate::store::events::parse_and_verify(&bytes, now).unwrap();
        state_a
            .db
            .write(move |c| crate::store::events::insert_event(c, &parsed))
            .await
            .unwrap();

        // 2. Wait for event to replicate from Node A to Node B
        let mut replicated = false;
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let exists = state_b
                .db
                .read(move |c| crate::store::events::event_exists(c, &event_id).unwrap_or(false))
                .await;
            if exists {
                replicated = true;
                break;
            }
        }
        assert!(replicated, "event should replicate from Node A to Node B");

        // 3. Delete event on Node A (simulating disk eviction / data loss on
        // Node A). Go through the store API so the committed version moves,
        // exactly as a real eviction would.
        let ev_id_copy = event_id;
        state_a
            .db
            .write(move |c| {
                let tx = c.unchecked_transaction()?;
                crate::store::events::delete_events(&tx, &[ev_id_copy])?;
                tx.commit()
            })
            .await
            .unwrap();

        let exists_on_a = state_a
            .db
            .read(move |c| crate::store::events::event_exists(c, &event_id).unwrap_or(false))
            .await;
        assert!(!exists_on_a, "event must be deleted from Node A");

        // 4. Wait for Node A to repull the missing event from Node B via range reconciliation!
        let mut repulled = false;
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let exists = state_a
                .db
                .read(move |c| crate::store::events::event_exists(c, &event_id).unwrap_or(false))
                .await;
            if exists {
                repulled = true;
                break;
            }
        }
        assert!(
            repulled,
            "Node A should automatically repull deleted event from Node B"
        );

        let _ = shutdown_tx.send(true);
        let _ = std::fs::remove_dir_all(&dir_a);
        let _ = std::fs::remove_dir_all(&dir_b);
    }

    /// Auto-disable: with the battery drained below the sync floor the
    /// worker must not pull, and must resume once the battery refills.
    #[tokio::test]
    async fn test_outbound_sync_pauses_below_sync_floor() {
        let dir_a = temp_dir("node-pa");
        let dir_b = temp_dir("node-pb");

        let cfg_a = crate::config::Config::test_cfg(&dir_a, 10_000_000);
        let identity_a = crate::identity::NodeIdentity::generate();
        let db_a = crate::db::Db::open(&dir_a);
        let access_a = crate::store::blobs::AccessTracker::spawn(db_a.clone());
        let state_a = crate::api::Node::new(cfg_a, db_a, identity_a, access_a.tracker);

        let cfg_b = crate::config::Config::test_cfg(&dir_b, 10_000_000);
        let identity_b = crate::identity::NodeIdentity::generate();
        let db_b = crate::db::Db::open(&dir_b);
        let access_b = crate::store::blobs::AccessTracker::spawn(db_b.clone());
        let state_b = crate::api::Node::new(cfg_b, db_b, identity_b, access_b.tracker);

        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let url_a = format!("http://{}", addr_a);
        let app_a = crate::router(state_a.clone());
        tokio::spawn(async move {
            axum::serve(listener_a, app_a).await.ok();
        });

        let (shutdown_tx, shutdown_rx_b) = tokio::sync::watch::channel(false);
        let state_b_clone = state_b.clone();
        let url_a_clone = url_a.clone();
        tokio::spawn(async move {
            run_peer_worker(state_b_clone, url_a_clone, shutdown_rx_b).await;
        });

        let now = crate::store::reaper::now();
        let event_key = SigningKey::from_bytes(&[13u8; 32]);
        let (event_val, event_id) = make_test_event(&event_key, "chat", now);

        let bytes = serde_json::to_vec(&event_val).unwrap();
        let parsed = crate::store::events::parse_and_verify(&bytes, now).unwrap();
        state_a
            .db
            .write(move |c| crate::store::events::insert_event(c, &parsed))
            .await
            .unwrap();

        // Drain node B's battery below the sync floor before its first pass.
        state_b
            .db
            .write(move |c| {
                c.execute(
                    "INSERT INTO sync_meta (id, epoch, battery, battery_at, tier, created_at)
                     VALUES (1, x'00000000000000000000000000000000', 400000, ?1, 1, ?1)
                     ON CONFLICT(id) DO UPDATE SET battery = 400000, battery_at = ?1, tier = 1",
                    [now],
                )
            })
            .await
            .unwrap();

        // First pass fires ~5 s in; while paused it must store nothing.
        tokio::time::sleep(Duration::from_secs(7)).await;
        let exists_paused = state_b
            .db
            .read(move |c| crate::store::events::event_exists(c, &event_id).unwrap_or(false))
            .await;
        assert!(
            !exists_paused,
            "worker must not pull while the battery is below the sync floor"
        );

        // Refill past floor; the next pass must pull the event.
        state_b
            .db
            .write(move |c| {
                c.execute(
                    "UPDATE sync_meta SET battery = 1000000, battery_at = 0 WHERE id = 1",
                    [],
                )
            })
            .await
            .unwrap();

        let mut pulled = false;
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let exists = state_b
                .db
                .read(move |c| crate::store::events::event_exists(c, &event_id).unwrap_or(false))
                .await;
            if exists {
                pulled = true;
                break;
            }
        }
        assert!(
            pulled,
            "worker must resume pulling once the battery recovers"
        );

        let _ = shutdown_tx.send(true);
        let _ = std::fs::remove_dir_all(&dir_a);
        let _ = std::fs::remove_dir_all(&dir_b);
    }
}
