# Rabta

**Store. Sync. Verify.**

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2024-orange.svg)](Cargo.toml)
[![Container](https://img.shields.io/badge/ghcr.io-besoeasy%2Frabta-blue.svg)](https://github.com/besoeasy/rabta/pkgs/container/rabta)
[![Site](https://img.shields.io/badge/site-rabta.space-black.svg)](https://rabta.space)

Rabta (ربطہ, "connection") is a tiny self-hosted relay for **signed events** and **encrypted blobs**. Clients and your private backend meet at one node instead of each other, and nodes sync peer-to-peer.

One binary. No account. Your app defines what the events mean.

```text
Clients ──HTTPS / JSON──┐
                        ├──► Rabta node ── optional peer sync ──► other nodes
Private backend ────────┘
```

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
- **TTL and retention** — events expire, storage is bounded, and pressure eviction removes the least valuable data first.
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
