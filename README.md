# Rabta

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2024-orange.svg)](Cargo.toml)
[![Container](https://img.shields.io/badge/ghcr.io-besoeasy%2Frabta-blue.svg)](https://github.com/besoeasy/rabta/pkgs/container/rabta)
[![Site](https://img.shields.io/badge/site-rabta.space-black.svg)](https://rabta.space)

Rabta (ربطہ, "connection") is a dumb, self-hosted HTTP relay for **signed events** and **encrypted blobs**.

One binary. No accounts. No push. Your client defines what the data means, encrypts what should stay private, verifies what it reads, and polls for updates.

## How it works

Rabta has only two primitives:

- **Events** (`POST /api/v1/events`, `GET /api/v1/events`) — small signed JSON envelopes (max 100 KB) with a `collection`, `labels`, `owner` (Ed25519 public key), timestamps, optional blob hashes, and an opaque `data` object. `id` is the SHA-256 of the canonical JSON; `sig` is an Ed25519 signature over that digest. Identical envelopes are deduplicated.
- **Blobs** (`PUT /api/v1/blobs`, `GET /api/v1/blobs/{hash}`) — opaque bytes wrapped in a `RABTA1` client-encrypted container, addressed by SHA-256 (max 0.1% of `STORAGE`, e.g., ~20 MB on a 20 GB node). Supports byte-range requests and ETags.

Typical flow:

1. Encrypt a payload client-side and upload it with `PUT /api/v1/blobs` to get its hash.
2. Sign an event referencing that hash (optional) and publish it with `POST /api/v1/events`.
3. Other clients poll `/api/v1/events` (with ETags and filters), verify signatures against `owner`, and fetch any blobs they need.
4. Optionally, connect up to 4 nodes via `SYNC` to replicate events and blobs over internal Ed25519-signed `POST /sync/v1` requests.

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

Open [http://127.0.0.1:3232](http://127.0.0.1:3232) for the status dashboard, or see [Sign and publish](api.md#sign-and-publish) for a working example.

## Important rules

- **Open reads, no auth.** Anyone who can reach the node can read everything and publish under any key they generate. `owner` identifies the author; it does not restrict access. Put internet-facing nodes behind HTTPS and an auth proxy.
- **Encrypt client-side.** `data` in an event is stored as-is; blobs must be encrypted in a `RABTA1` container before upload.
- **Temporary and bounded.** Events require `expires_at` more than 60 seconds and up to 400 days after `created_at` (±60s clock-skew tolerance). Unclaimed blobs expire in 6 hours (capped at 10% of `STORAGE`, max 100); claimed blobs inherit the latest live referencing event's `expires_at`.
- **Pressure eviction.** Above `STORAGE` (clamped to 90% of free disk at boot), the reaper expires old records first, then evicts events by highest `reclaimable_bytes * remaining_hours` (protecting near-expiry data), then claimed blobs.
- **Node-wide battery.** Writes and sync draw from one shared 1,000,000-unit regenerating tank (`REGEN`/s; random 1,000–4,000 if unset). Below 750,000 sync pauses; at 0 writes return `429 battery_empty`. It is not a per-client quota.
- **Not a database, backup, push server, or failover.** It is a best-effort store-and-forward relay.

## Configuration

Set via environment variables or `/data/config.env` (`DATA` and `RUST_LOG` are environment-only): `PORT`, `DATA`, `STORAGE`, `SYNC`, `REGEN`, `BITCOIN`, `RUST_LOG`. See [Configuration](api.md#configuration).

## Links

- [API reference](api.md) — full routes, envelope format, limits, and client examples.
- OpenAPI 3.1: `GET /api/v1/openapi.json` · Metrics: `GET /metrics`
- [Project site](https://rabta.space) · [Container images](https://github.com/besoeasy/rabta/pkgs/container/rabta) · [Releases](https://github.com/besoeasy/rabta/releases)

## License

Apache-2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE). Original developer: **Aman Singh** ([besoeasy.com](https://besoeasy.com), [@besoeasy](https://github.com/besoeasy)).
