# Rabta

**Store. Sync. Verify.**

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2024-orange.svg)](Cargo.toml)
[![Container](https://img.shields.io/badge/ghcr.io-besoeasy%2Frabta-blue.svg)](https://github.com/besoeasy/rabta/pkgs/container/rabta)
[![Site](https://img.shields.io/badge/site-rabta.space-black.svg)](https://rabta.space)

<p align="center">
  <img src="docs/assets/hero.svg" alt="Rabta: Store. Sync. Verify. A tiny self-hosted relay for signed events and encrypted blobs." width="100%">
</p>

Rabta (ربطہ, "connection") is a tiny self-hosted relay for **signed events** and **encrypted blobs**. Clients and your private backend meet at one node instead of each other, and nodes sync peer-to-peer.

One binary. No account. Your app defines what the events mean.

```text
Clients ──HTTPS / JSON──┐
                        ├──► Rabta node ── optional peer sync ──► other nodes
Private backend ────────┘
```

![Rabta architecture: clients and a private backend connect to one Rabta node over HTTPS and JSON; the node holds signed events and encrypted blobs and syncs peer-to-peer with other nodes](docs/assets/architecture.svg)

## Core concept

Rabta is built from two primitives, and everything else is policy around them.

**Events are signed, immutable facts.** An event is a small JSON envelope: a `collection`, `labels`, timestamps, an `owner` public key, optional blob references, and an opaque `data` object. Its id is the SHA-256 of the canonical envelope, and its `sig` is an Ed25519 signature by the owner over that digest. The node checks the math and stores it; it never interprets `data`. Two identical envelopes are the same event, so publishing is idempotent.

**Blobs are opaque, encrypted bytes.** A blob is any payload wrapped in a `RABTA1` container that the client encrypted before upload. It is addressed by the SHA-256 of its bytes, so it is deduplicated and immutable. The relay validates the container shape but never sees a key.

**Events point at blobs.** An event lists blob hashes in `blobs`, tying metadata to payload: publish the encrypted blob, get its hash, then publish a signed event that references it. Readers filter events by collection, label, owner, or time, and fetch the blobs they need. A blob stays alive while a live event claims it.

![The two primitives: an event is a signed JSON envelope with a SHA-256 id; a blob is an encrypted RABTA1 container addressed by the SHA-256 of its bytes; an event claims a blob by hash](docs/assets/primitives.svg)

**Identity is a keypair, not an account.** Anyone can generate an Ed25519 key and publish under it. A signature proves *who wrote* an event; it does not grant or restrict access. Reads are open to anyone who can reach the node. Access control is a network concern: put the node behind HTTPS and an authenticating proxy.

**The node is a relay, not an app.** It does not know what a "chat message" or "agent memory" is. Your client defines meaning, signs writes, encrypts payloads, verifies what it reads, and retries when a node is unreachable. Nodes replicate events and blobs to each other over signed peer sync, but your app still chooses which node to talk to.

**Storage is bounded and temporary.** Every event carries `expires_at`, and storage pressure evicts the least valuable data first. There is no maximum TTL — how long data lives is the publisher's choice, and under pressure the events with the most remaining lifetime (`reclaimable_bytes × remaining_hours`) go first, so near-expiry data is protected. Rabta is a shared rendezvous point and cache, not a system of record or a backup: keep durable copies elsewhere.

![Storage and eviction: charged bytes are live envelopes plus claimed blobs against the STORAGE budget, with admission at 100% and eviction stopping at a 95% target; every 300s the reaper expires first, then evicts by reclaimable bytes times remaining hours; POLICY exempts pressure eviction but not expiry; unclaimed blobs are capped at 10% of the budget and 100 blobs for 6 hours; there is no maximum TTL](docs/assets/storage-eviction.svg)

A typical round trip:

1. Client encrypts a payload, uploads it with `PUT /api/v1/blobs`, and receives a hash.
2. Client builds an envelope referencing that hash, canonicalizes it, signs the digest, and posts it to `/api/v1/events`.
3. Another client lists or fetches events with `/api/v1/events`, verifies each signature against `owner`, and downloads referenced blobs.
4. Optionally, nodes sync the same events and blobs to each other so either client can reach any replica.

![Round trip: encrypt and upload a blob, sign and publish an event, list and verify events, fetch and decrypt blobs; peer sync optionally replicates everything](docs/assets/round-trip.svg)

### Peer sync

Nodes replicate events and blobs to each other over signed `POST /sync/v1` requests: they reconcile range summaries first, then move only what differs. It is replication, not failover.

![Peer sync between two nodes: a signed request with node key, timestamp, nonce and body hash; range reconciliation; a response with up to 100 events, known ids, missing blobs and battery; ingest dedup and blob retry/backoff](docs/assets/peer-sync.svg)

## Quick start

```bash
docker run -d \
  --name rabta \
  --restart unless-stopped \
  -p 127.0.0.1:3232:3232 \
  -v rabta-data:/data \
  -e STORAGE=20GB \
  ghcr.io/besoeasy/rabta:latest

curl -fsS http://127.0.0.1:3232/api/v1/health
```

Open [http://127.0.0.1:3232](http://127.0.0.1:3232) for the dashboard. The named volume keeps the database and blobs across restarts.

Publish your first event with the signing example in the [API reference](api.md#sign-and-publish).

## What you get

- **Signed, immutable events** — Ed25519 authors, SHA-256 ids, canonical JSON, collection and label filters, cursor pagination, ETags.
- **Client-encrypted blobs** — content-addressed, range requests, attached to events. The relay never sees keys.
- **TTL and retention** — no maximum TTL (lifetime is the publisher's choice); events expire, storage is bounded, and pressure eviction removes the data with the most remaining storage-time burden first.
- **Peer sync** — up to 4 nodes replicate to each other with signed node-to-node requests.
- **Battery** — writes cost a regenerating budget, a built-in rate limit instead of an account system.
- **Dashboard and OpenAPI** — a live status page plus `/api/v1/openapi.json` for agents and generators.

## Use cases

- **Local-first sync** — notes, lists, and small apps that need a shared backend behind NAT.
- **Agent memory** — a durable place for AI agents to write findings and read each other's.
- **Encrypted file drop** — move files through a relay that cannot read them.
- **Also fits** chat history, audit trails, IoT buffers, and WebRTC signaling. These are patterns on the event and blob APIs; Rabta adds no app-specific logic.

## What it is not

| You might want | Rabta's answer |
| --- | --- |
| A primary relational database | No. It is an event log with filters and TTL, not a query engine. |
| Real-time media (WebRTC) | No. It is store-and-forward, not audio/video. |
| Push notifications | No. Clients poll with ETags. |
| Backup | No. Events expire and can be evicted under pressure. |
| Multi-tenant auth | No. Put it behind an authenticating proxy. |

## Security and data lifetime

- **No accounts.** Anyone who can reach the node can read events and publish under a key they control. A signature identifies an author, not authorization. Put internet-facing nodes behind HTTPS and an authenticating proxy.
- **`data` is not encrypted for you.** Encrypt sensitive fields client-side.
- **Blobs must be client-encrypted.** The relay never sees keys.
- **Events expire and can be evicted under storage pressure.** Rabta is not a backup.
- **Peer sync is not failover.** Your app picks a reachable relay and handles retries.
- **`POST /sync/v1` is internal node-to-node replication**, not a client or agent API.
- **Rabta is a data backend, not an app server.**

Deployment pattern: run Rabta on a private network or beside a reverse proxy that handles TLS and authentication.

## Configuration

Environment variables: `PORT`, `DATA`, `STORAGE`, `POLICY`, `SYNC`, `REGEN`, `BITCOIN`, `RUST_LOG`. `/data/config.env` accepts the same keys except `DATA` and `RUST_LOG`. See [Configuration](api.md#configuration).

## Links

- [API reference](api.md) — routes, envelope format, signing, limits, client examples.
- OpenAPI: `GET /api/v1/openapi.json` on a running node.
- [Project site](https://rabta.space)
- [Container images](https://github.com/besoeasy/rabta/pkgs/container/rabta)
- [Releases](https://github.com/besoeasy/rabta/releases)
- [License](LICENSE) — Apache-2.0 (see also [NOTICE](NOTICE))

## License and attribution

Rabta is licensed under the Apache License 2.0. See LICENSE and NOTICE.

The original developer is **Aman Singh**, also known as **Aman Singh Katal** ([besoeasy.com](https://besoeasy.com), [@besoeasy](https://github.com/besoeasy)).
