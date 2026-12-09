# HookFlow — 1.0.0-rc.5

Self-hosted webhook gateway and testing playground. Rust, Axum, Tokio and SQLite; embedded browser UI, single process.

**Release candidate. RC5 requires a fresh schema 9 database.** Existing databases are rejected; do not overwrite them.

## Quick start

```sh
cargo build --release --locked
cp hookflow.example.toml hookflow.toml
export HOOKFLOW_ADMIN_TOKEN="$(openssl rand -hex 32)"
export HOOKFLOW_PERSONAL_SECRET="$(openssl rand -hex 32)"
./target/release/hookflow hookflow.toml
```

Use a fresh database path for a new installation, and retain any previous database separately. Open http://127.0.0.1:8080 and enter the admin token. The sample destination expects a local receiver on port 9090.

## Features and guarantees

- Authenticated JSON ingress: GitHub, Stripe, Asaas and generic Bearer.
- Durable inbox, deduplication within retained history, revisioned routing, JSON Pointer filters and mapping, independently admitted, transactional fan-out.
- At-least-once delivery, retry/backoff, circuit breaker, pause/resume, DLQ, redelivery, immutable destination snapshots.
- Capacity-blocked events stay pending, retain their configuration revision and become eligible again after 30 seconds. Permanent mapping failures require manual reprocessing. Available destinations are admitted independently of saturated destinations; durable receipts prevent duplicate original fan-out even after a delivery is discarded. Partial reprocessing preserves the original configuration revision.
- Successful and unrouted events are eligible for retention cleanup. Dead deliveries and permanently failed events are retained by default; `failure_retention_days` opts in to bounded deletion of terminal failures.
- Maintenance runs approximately every minute, removes up to 500 eligible events and prunes up to 500 old operational audit records toward a target of 10,000. These are not hard physical disk limits.
- Playground: temporary capture URLs, 8 sessions, 30 captures/session, 64 KiB bodies, estimated 4 MiB stored data, 60 requests/min/session, one-hour TTL with active cleanup. Raw query and body may contain sensitive data; use synthetic data only.
- Egress policy, origin-bound secrets, IPv4 DNS pinning, no redirects or proxies. Keep administration private behind a trusted reverse proxy. TLS termination is external.

## Validation

```sh
cargo fmt --all -- --check
cargo check --all-targets --locked
cargo clippy --all-targets --locked -- -D warnings
cargo audit --deny warnings
cargo machete
bash tests/validate.sh
```

Install cargo-audit and cargo-machete separately. Python 3.11+ and Node.js are required for validation. CI targets Linux x86-64 and ARM64. RC4 must pass the pipeline before promotion; actual UniTV benchmarks and deployment remain pending.

## RC4 capacity accounting

Schema version 3 maintains global, source and destination quota counters using SQLite triggers in the same transaction as the originating records. Startup backfills the counters from existing RC3 data. JSON snapshots are charged by UTF-8 bytes; mapped payloads replace the original payload charge per destination, and retained completed deliveries remain charged. The counters are logical quotas, not a physical disk limit. The event body, revision and destination/payload snapshots are immutable.

`destination_pending_limits` and `destination_byte_limits` are optional TOML tables keyed by logical destination. Active quotas count pending and running deliveries only. Dead and completed deliveries remain charged to retained bytes. DLQ recovery requeues the same delivery, preserving its ID, payload and history; deliberate replay of a successful delivery creates a new record. Shared global quotas still apply to all destinations.

## Operational limitations

- `max_database_bytes` (256 MiB by default) is an admission threshold for live SQLite pages plus WAL + SHM, not a strict filesystem quota. Free-list pages can be reused after retention. In-flight and maintenance writes can exceed it; use an OS volume quota with sufficient headroom if a hard cap is required. WAL checkpointing runs periodically; deleting rows does not shrink the main SQLite file; for existing databases, physical compaction requires an offline maintenance window and sufficient free disk space. Dead deliveries and permanently failed events can exhaust quotas; operator intervention may still be required.
- Scheduler wakes on internal notifications and persisted retry/lease/inbox deadlines, with a bounded idle fallback of 30 seconds. HTTP handlers are limited by `max_http_concurrency` (16 by default) before body extraction; reverse-proxy connection limits and timeouts are still necessary.
- Scheduled backup rotation defaults to 14 copies (`HOOKFLOW_BACKUP_KEEP`); rotation follows validated backup creation. Bounded HTTP client reuse is implemented: up to 16 cached origins, 60-second TTL, two idle connections per host, 30-second idle timeout, fresh DNS validation on every attempt. Browser tests, alerting, hardware benchmarks and further reliability/performance refinements remain pending.
- Backup and restore scripts are in deploy/. Never restore over a live database or run two copies of pending deliveries unintentionally.
- Do not expose the administrative API or Playground publicly without access controls and request limits.

See [historical architecture and API notes](docs/legacy-reference.md) for the earlier design; current code and this README take precedence.


## RC5 self-service
Use Connections → Integration assistant, or configure permissions and credentials in Settings. The wizard atomically creates the origin permission, inbound credential, destination and route. Test events are admitted through the durable inbox; simulation is side-effect-free. Destination diagnostics use an unauthenticated HEAD request with the same DNS/IP policy as delivery. An HTTP response proves connectivity, not webhook acceptance.

Managed settings are sealed with AES-256-GCM using a random key in `<database>.vault-key` (0600). Keep a separate secure copy of this key: database backups alone cannot restore managed credentials. Never put the key beside off-device database backups unless separately protected. Restore the key as `<restored-database>.vault-key` before starting the service. Missing or altered key/ciphertext fails closed. This does not protect against compromise of the running process or host. URL-path tokens (such as native Discord and Telegram webhook URLs), event bodies and literal mappings are not vault credentials; avoid storing sensitive values in them.

Templates: generic HTTP, ntfy, GitHub, Stripe, Asaas, Discord, Telegram. External ingress still requires separately configured public HTTPS; administration must remain private. ntfy topics without authentication are public; use synthetic data.
