# Rabta API

Protocol v1 · HTTP + JSON · no authentication. Base URL `http://<host>:3232`. Public routes live under `/api/v1`; `GET /` is the HTML status page (assets under `/ui/`), and `GET /metrics` serves Prometheus counters. `POST /sync/v1` is internal to peer replication — see [Peer sync](#peer-sync).

Quick start: [README](README.md).

## Conventions

| Topic | Rule |
| --- | --- |
| Bodies | JSON, except raw blob uploads. |
| Timestamps | Unix seconds, integers. |
| IDs | 64 lowercase hex. Event id = SHA-256 of the canonical envelope; blob hash = SHA-256 of the raw body. |
| Node id | 64 lowercase hex, sent as `X-Rabta-Node-Id` on every response. Identification only. |
| Hex input | Case-insensitive; responses are lowercase. |
| CORS | Permissive (`*`). |
| Auth | None. `owner` identifies the author; it does not restrict reads or writes. |

## Errors

Every failure returns `{"error": "…", "code": "…"}` — including unknown routes (`404 not_found`) and wrong methods on known paths (`405 method_not_allowed`). One exception: when `GET /api/v1/health` cannot probe the store it returns `500 {"status":"error"}` instead.

| Code | Status | Meaning |
| --- | --- | --- |
| `bad_json` | 400 | Malformed JSON, bad body shape, bad cursor, or unknown query parameter. |
| `bad_sig` | 401 | Missing/invalid `id`, `sig`, or `owner`; digest mismatch; signature failed. |
| `unauthorized` | 401 | Sync authentication failed (missing/invalid peer signature, timestamp, or nonce). Peer sync only. |
| `replay` | 409 | Sync nonce already seen. Peer sync only. |
| `bad_collection` | 400 | Invalid `collection` (see [Event envelope](#event-envelope)). |
| `bad_label` | 400 | Invalid label, or empty/duplicate label filter. |
| `bad_blobs` | 400 | `blobs` missing, malformed, duplicated, or over the reference limit (see [Limits](#limits)). |
| `bad_owner` | 400 | Invalid `owner` (see [Event envelope](#event-envelope)). |
| `ttl_range` | 400 | Timestamp or TTL outside the allowed window (see [Limits](#limits)). |
| `too_large` | 413 | Event, blob, or sync payload exceeds its size limit (see [Limits](#limits)). |
| `empty_body` | 400 | Empty blob upload. |
| `blob_not_encrypted` | 400 | Body is not a `RABTA1` container. Nothing was stored. |
| `bad_body` | 400 | Blob upload stream failed partway. |
| `at_watermark` | 507 | Storage watermark reached, or unclaimed blob cap exceeded. |
| `disk_full` | 507 | Free space below the safety floor. |
| `busy` | 429 | Upload slots or temp-file budget exhausted. |
| `battery_empty` | 429 | Battery below the floor for this write. `Retry-After` gives the wait. |
| `timeout` | 408 | Request body stalled past its deadline (see [Limits](#limits)). |
| `not_found` | 404 | Unknown, expired, or malformed resource id; or unknown route. |
| `method_not_allowed` | 405 | Known path, unsupported method. |
| `internal` | 500 | Storage or filesystem failure. |

## Event envelope

| Field | Type | Rules |
| --- | --- | --- |
| `collection` | string | `^[a-z0-9/_-]{1,32}$` |
| `created_at` | int | Unix seconds, not in the server's future. |
| `expires_at` | int | Unix seconds, in the future and at most 400 days after `created_at`; TTL window in [Limits](#limits). |
| `owner` | string | `ed25519:` + 64 hex. |
| `labels` | string[] | Each `^[A-Za-z0-9:_\.\-\+\/]{1,128}$`, at most the count in [Limits](#limits); order preserved. |
| `blobs` | string[] | Unique 64-hex hashes, at most the count in [Limits](#limits); `[]` for none; order preserved. |
| `data` | object | Opaque JSON. |
| `id` | string | 64 hex, must equal the digest. |
| `sig` | string | 128 hex, Ed25519 over the 32-byte digest. |

Unknown fields are ignored and not persisted. The stored envelope is the canonical object plus lowercase `id` and `sig`.

### Canonical form and signature

Digest input is exactly `{blobs, collection, created_at, data, expires_at, labels, owner}`:

- keys sorted lexicographically, recursively;
- compact separators `,` and `:`; UTF-8;
- arrays keep their order;
- `created_at` and `expires_at` are integers.

```text
digest = SHA-256(canonical_json(fields))     // 32 bytes
id     = lowercase_hex(digest)               // 64 chars
sig    = Ed25519_sign(owner_key, digest)     // 64 bytes
```

The signature is over the digest, not the JSON bytes. `owner` is lowercased before hashing. The node verifies: body cap → JSON shape → TTL window → digest → `id` → signature → insert.

**Floating point warning:** `1.0` serializes as `1` in JavaScript but may serialize as `1.0` elsewhere, changing the digest. Use integers and strings in `data`.

A complete signing example is in [Sign and publish](#sign-and-publish).

## Routes

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/` | HTML status dashboard. |
| `GET` | `/ui/{path}` | Status-page assets (embedded in the binary; used by `GET /`). |
| `GET` | `/api/v1` | JSON route index. |
| `GET` | `/api/v1/openapi.json` | OpenAPI 3.1 document (public routes only). |
| `GET` | `/openapi.json` | Same OpenAPI document (alias). |
| `GET` | `/metrics` | Prometheus text counters (operational; not in the OpenAPI document or route index). |
| `GET` | `/api/v1/health` | Liveness probe. |
| `GET` | `/api/v1/node` | Identity, telemetry, storage, peers. |
| `POST` | `/api/v1/events` | Publish a signed envelope. |
| `GET` | `/api/v1/events` | List live events. |
| `GET` | `/api/v1/events/count` | Count live events. |
| `GET` | `/api/v1/events/{id}` | Fetch one event. |
| `GET` | `/api/v1/events/{id}/size` | Envelope and attachment sizes. |
| `PUT` | `/api/v1/blobs` | Upload an encrypted blob. |
| `GET` | `/api/v1/blobs/{hash}` | Download a blob. |
| `HEAD` | `/api/v1/blobs/{hash}` | Blob metadata. |

### Events

`POST /api/v1/events` — one envelope (size limit in [Limits](#limits), battery price in [Battery](#battery)). `201` stored, `200` duplicate (idempotent); the body is `{"id": "…"}`.

`GET /api/v1/events` — list live, unexpired events.

| Parameter | Meaning |
| --- | --- |
| `collection` | Exact match. |
| `collection_glob` | `*` and `?` wildcard over `a-z 0-9 / _ -`, ≤ 64 chars; mutually exclusive with `collection`. |
| `labels` | Comma-separated; all must be present. |
| `owner` | `ed25519:<64 hex>`. |
| `limit` | Page size (range and default in [Limits](#limits)). |
| `cursor` | Opaque cursor from `next_cursor`. |
| `since` / `until` | Half-open `created_at` bounds. |
| `expires_since` / `expires_until` | Half-open `expires_at` bounds. |

```json
{"events": [ … ], "next_cursor": null}
```

The page size is `events` length; for the total matching count use `GET /api/v1/events/count`. Ordered `created_at DESC, id DESC`. `next_cursor` is set only when the page is full, so an exact multiple of `limit` ends with a full page whose cursor leads to an empty final page with `next_cursor: null`. The response carries `ETag: "v<version>-<qhash>-<min_exp>-<chash>"`; send `If-None-Match` to get `304` when nothing changed.

`GET /api/v1/events/count` — same filters, fresh count: `{"count": 42}`.

`GET /api/v1/events/{id}` — the stored canonical envelope (`Content-Type: application/json`, `X-Content-Type-Options: nosniff`). `ETag: "<id>"`; `If-None-Match` → `304`; unknown or expired → `404`.

`GET /api/v1/events/{id}/size` — `{"id", "envelope_size", "total_size"}`, where `total_size` adds the live blobs named in `blobs`.

### Blobs

`PUT /api/v1/blobs` — one encrypted container (single-blob limit in [Limits](#limits)):

```text
"RABTA1" | version=1 | salt(16) | ciphertext(min 25) | tag(16)     min 64 bytes
```

Anything else is `400 blob_not_encrypted`. `201` with `Location` for new bytes, `200` for a duplicate. Response: `{"hash", "size", "expires_at"}`; download at `/api/v1/blobs/{hash}` (the `Location` header carries the same path).

`GET /api/v1/blobs/{hash}` — `application/octet-stream`, `ETag`, `Cache-Control: public, max-age=3600`, `Accept-Ranges: bytes`, `X-Content-Type-Options: nosniff`, `Content-Length`. A single valid `Range: bytes=from-to` (`from` required, `to` optional and clamped to the end) → `206` with `Content-Range`; a malformed, unsatisfiable, suffix, or multi-range header is ignored and the full blob is served with `200`. `If-None-Match` → `304`.

`HEAD /api/v1/blobs/{hash}` — same headers, no body; `Range` is ignored and the full `Content-Length` is reported.

### Node and health

`GET /api/v1/health` — `{"status":"ok","node_id":"…","live_events":6,"live_blobs":3}`. When the store probe fails: `500 {"status":"error"}` (see Errors).

`GET /api/v1` — route index: `{"service","version","api_version","base_path","node_id","public_key","routes"}` where `routes` maps `"METHOD /api/v1/path"` to the operation's OpenAPI summary. Public API routes only — sync and metrics are not listed.

`GET /api/v1/node` — identity, `limits`, `storage`, `reaper`, `eviction`, `upload`, and `peers`. Read `storage` when a write is refused:

| Field | Meaning |
| --- | --- |
| `store_bytes` | Effective budget (admission line). |
| `target_bytes` | Eviction target: 95% of the budget. |
| `configured_bytes` | Budget before the free-disk clamp. |
| `clamped_to_free` | Whether the boot clamp changed it. |
| `free_bytes` | Free space on the data volume. |
| `policy_event_bytes` / `policy_blob_bytes` | Bytes protected by `POLICY`. |

Charged bytes are derived, not sent: `events.bytes + blobs.claimed_bytes` (unclaimed blob bytes are `blobs.bytes − blobs.claimed_bytes`). `eviction.candidates.largest_event` is the next pressure victim; its reclaimable bytes are `envelope_bytes + blob_bytes` (shared blobs excluded), and it ranks by that times `remaining_hours`, the time until expiry at snapshot time. `limits` reports `min_ttl_s` and `max_ttl_s` (see [Limits](#limits)).

## Storage and retention

- `STORAGE` is the admission budget; eviction stops at `storage.target_bytes`. Above 90% of free disk at boot, the budget is clamped.
- Charged bytes: live envelopes plus blobs claimed by a live event.
- An unclaimed blob expires 6 hours after upload. A claimed blob expires with the latest live event that references it. Reads and re-uploads never extend a deadline.
- Unclaimed blobs are capped (see [Limits](#limits)); the coldest (least recently read) go first.
- Under pressure, events go first, highest `reclaimable_bytes * remaining_hours` first, where `reclaimable_bytes` is the envelope plus blobs only that event claims and `remaining_hours` is the time left until `expires_at`. Ranking looks forward from now, not back at the original TTL, so near-expiry events are protected and fresh long-lived events go first. Then claimed blobs.
- `POLICY`-matching events and their blobs are exempt from pressure eviction but still expire at `expires_at`.

## Battery

Writes cost battery. `STORAGE` bounds capacity and TTL bounds time; evicted data is never refunded. Prices are exposed under `limits.battery` in `/api/v1/node`.

| Property | Value |
| --- | --- |
| Tank | 1,000,000 units |
| Regeneration | `REGEN` per second (random 1000–4000 if unset), lazy, capped at the tank |
| Event price | 1 unit |
| Blob price | 100 units |
| Sync request | 10 units + 25 per range evaluated + 1 per event served or pushed (flat; no per-peer multiplier) |
| Duplicates | Free |

| Tier | When | Effect |
| --- | --- | --- |
| `readwrite` | battery ≥ 750,000 | Everything is admitted. |
| `sync_disabled` | battery < 750,000 | Peer sync is refused in both directions; local writes and reads work. |
| `read_only` | battery ≤ 0 | Every write is refused with `429 battery_empty` + `Retry-After`. |

## Limits

| Limit | Value |
| --- | --- |
| Event envelope | 100,000 bytes |
| Event TTL | > 60 seconds and ≤ 400 days after `created_at`, in the future (compiled-in protocol cap: same in every build, no config, no `POLICY` bypass) |
| Labels per event | 10 |
| Blob references per event | 8 |
| Event list page | 1–100 (default 20) |
| Single blob | 0.1% of effective `STORAGE` |
| Sync payload | 2 MiB + 64 KiB framing |
| Unclaimed blobs | 10% of `STORAGE`, at most 100; coldest evicted first |
| Concurrent blob uploads | 8 |
| Upload stall timeout | 30 seconds between chunks, plus a size-scaled overall deadline |
| Publish body read | 15 seconds overall |
| Sync body read | 60 seconds |
| Reaper interval | 300 seconds |
| Policy rules | 16 |

## Configuration

Set variables in the environment or in `/data/config.env` as `KEY=VALUE` lines; the environment wins. `DATA` and `RUST_LOG` are environment-only. Invalid values refuse to boot.

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `3232` | HTTP port. |
| `DATA` | `/data` | Database and blob directory. |
| `STORAGE` | `20GB` | Byte budget for events plus claimed blobs. |
| `POLICY` | empty | JSON rules exempt from pressure eviction (grammar below). |
| `SYNC` | empty | Comma-separated base URLs of up to 4 peer nodes. |
| `REGEN` | random `1000`–`4000` | Battery units regenerated per second. |
| `BITCOIN` | empty | Optional donation address, display-only. |
| `RUST_LOG` | `info` | Log filter. |

`POLICY` shape (rule count in [Limits](#limits); 32 values per field, 256 bytes per pattern):

```json
{"rules": [
  {"owner": ["ed25519:..."], "collection": ["notes"], "labels": ["keep"]},
  {"collection": ["journal/*"], "not_collection": ["journal/tmp/*"]},
  {"not_owner": ["ed25519:..."]}
]}
```

Fields are optional: `owner`, `collection`, `labels` include, and `not_owner`, `not_collection`, `not_labels` exclude. An omitted or empty field is a no-op; in a positive field `*` matches anything, while in a negated field `*` is refused (it would exclude every record). Within a rule, fields are AND'ed (a negated field excludes anything matching any of its values) and values OR'ed; rules are OR'ed. `*` matches any characters; matching is case-sensitive.

Numeric bounds are also optional and AND with everything else: `min_size` / `max_size` compare envelope bytes, `older_than_days` / `newer_than_days` compare age from `created_at` (evaluated when the query runs), and `min_ttl_days` / `max_ttl_days` compare the original TTL (`expires_at - created_at`). Values are positive integers, bounded by the protocol limits (100,000 bytes; 400 days), and an inverted pair (`min > max`, or `newer_than_days > older_than_days`) refuses boot. `POLICY` only exempts already-stored events from pressure eviction; it never bypasses the 400-day TTL cap at ingest.

## Sign and publish

```js
import { createHash, generateKeyPairSync, sign } from 'node:crypto';

function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (value && typeof value === 'object') {
    return `{${Object.keys(value).sort()
      .map((k) => `${JSON.stringify(k)}:${canonical(value[k])}`)
      .join(',')}}`;
  }
  return JSON.stringify(value);
}

const { privateKey, publicKey } = generateKeyPairSync('ed25519');
const owner = `ed25519:${publicKey.export({ format: 'der', type: 'spki' }).subarray(-32).toString('hex')}`;
const now = Math.floor(Date.now() / 1000);

const fields = {
  blobs: [],
  collection: 'chat/room-42',
  created_at: now,
  expires_at: now + 24 * 60 * 60,
  owner,
  labels: ['team'],
  data: { ciphertext: '<client-encrypted payload>' },
};

const digest = createHash('sha256').update(canonical(fields)).digest();
const envelope = { ...fields, id: digest.toString('hex'), sig: sign(null, digest, privateKey).toString('hex') };

const response = await fetch('http://localhost:3232/api/v1/events', {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify(envelope),
});
console.log(await response.json());
```

## Encrypted blobs

The relay only validates container shape; any AEAD works. Reference scheme: AES-256-GCM with key and nonce derived from one per-blob secret via HKDF-SHA256 (`info = "rabta/blob/v1"`, 44 bytes → key 32 + nonce 12). Send the secret to recipients out-of-band.

```python
import os, json, urllib.request
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.hazmat.primitives import hashes

BASE = "http://localhost:3232"

def blob_key_material(secret: bytes, salt: bytes):
    km = HKDF(algorithm=hashes.SHA256(), length=44, salt=salt,
              info=b"rabta/blob/v1").derive(secret)
    return km[:32], km[32:]

def seal(plaintext: bytes, secret: bytes) -> bytes:
    salt = os.urandom(16)
    key, nonce = blob_key_material(secret, salt)
    return b"RABTA1" + bytes([1]) + salt + AESGCM(key).encrypt(nonce, plaintext, None)

secret = os.urandom(32)
container = seal(b"an image or video, encrypted before upload", secret)

req = urllib.request.Request(f"{BASE}/api/v1/blobs", data=container,
                             method="PUT", headers={"content-type": "application/octet-stream"})
blob = json.load(urllib.request.urlopen(req))
print(blob)  # {"hash": "...", "size": ..., "expires_at": ...}
```

## Peer sync

`POST /sync/v1` is internal node-to-node replication between Rabta nodes, authenticated with Ed25519 node signatures. It lives outside `/api/v1` and is absent from the public OpenAPI document; clients and agents should use events and blobs. It is not a general-purpose sync, backup, or tunnel API.

Upgrade note: the 400-day TTL cap is a compiled-in protocol limit in every build — there is no config or `POLICY` bypass, and no backward compatibility. Events whose `expires_at - created_at` exceeds 400 days are rejected with `ttl_range`, including on sync ingest, whether published locally or received from a peer running uncapped software. Upgrade every node before relying on replica agreement; long-lived events stored by uncapped builds are not grandfathered on ingest.

---

If a wire detail here disagrees with the code, `src/api/` is authoritative.
