# Rabta

A data relay for local-first apps. Clients and your backend connect to a Rabta node instead of to each other, so the backend stays private behind a firewall or NAT.

Rabta stores signed, immutable events and client-encrypted blobs. Your app defines what the events mean.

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

Use cases: local-first app data, a private backend reachable through a relay, shared activity and collaboration records, agent and service coordination, and encrypted attachments. These are patterns on the event and blob APIs; Rabta adds no app-specific logic.

## Security and data lifetime

- **No accounts.** Anyone who can reach the node can read events and publish under a key they control. A signature identifies an author, not authorization. Put internet-facing nodes behind HTTPS and an authenticating proxy.
- **`data` is not encrypted for you.** Encrypt sensitive fields client-side.
- **Blobs must be client-encrypted.** The relay never sees keys.
- **Events expire and can be evicted under storage pressure.** Rabta is not a backup.
- **Peer sync is not failover.** Your app picks a reachable relay and handles retries.
- **`POST /sync/v1` is internal node-to-node replication**, not a client or agent API.
- **Rabta is a data backend, not an app server.**

## Links

- [API reference](api.md) — routes, envelope format, signing, limits, client examples.
- [Project site](https://rabta.space)
- [Container images](https://github.com/besoeasy/rabta/pkgs/container/rabta)
- [Releases](https://github.com/besoeasy/rabta/releases)
- [License](LICENSE) — Apache-2.0

## License and attribution

Rabta is licensed under the [Apache License, Version 2.0](LICENSE). When redistributing Rabta, preserve the copyright and author attribution notice. The original developer is **Aman Singh**, also known as **Aman Singh Kattal** ([besoeasy.com](https://besoeasy.com), [@besoeasy](https://github.com/besoeasy)).
