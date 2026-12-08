# HookFlow — 1.0.0-rc.3

Self-hosted webhook gateway and testing playground. Rust, Axum, Tokio and SQLite; embedded browser UI, single process.

**Release candidate, not production-ready. RC3 requires a new database path.** Older unversioned databases are rejected, not automatically deleted. Do not downgrade a database initialized by RC3.

## Quick start

```sh
cargo build --release --locked
cp hookflow.example.toml hookflow.toml
export HOOKFLOW_ADMIN_TOKEN="$(openssl rand -hex 32)"
export HOOKFLOW_PERSONAL_SECRET="$(openssl rand -hex 32)"
./target/release/hookflow hookflow.toml
```

Use a fresh database path in hookflow.toml. Open http://127.0.0.1:8080 and enter the admin token. The sample destination expects a local receiver on port 9090.

## Features and guarantees

- Authenticated JSON ingress: GitHub, Stripe, Asaas and generic Bearer.
- Durable inbox, deduplication within retained history, revisioned routing, JSON Pointer filters and mapping, transactional fan-out.
- At-least-once delivery, retry/backoff, circuit breaker, pause/resume, DLQ, redelivery, immutable destination snapshots.
- Capacity-blocked events stay pending, retain their configuration revision and become eligible again after 30 seconds. Permanent mapping failures require manual reprocessing. A blocked fan-out is atomic, not partially delivered.
- Successful and unrouted events are eligible for retention cleanup; dead deliveries and permanently failed events are not automatically discarded.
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

Install cargo-audit and cargo-machete separately. Python 3.11+ and Node.js are required for validation. CI targets Linux x86-64 and ARM64. RC3 must pass the pipeline before promotion; actual UniTV benchmarks and deployment remain pending.

## Operational limitations

- Logical payload quotas do not bound all SQLite/WAL bytes. Dead deliveries and permanently failed events can exhaust quotas; operator intervention is still required.
- Scheduler still polls SQLite; client reuse, global HTTP concurrency limits, UI browser tests, backup rotation and alerting remain pending.
- Backup and restore scripts are in deploy/. Never restore over a live database or run two copies of pending deliveries unintentionally.
- Do not expose the administrative API or Playground publicly without access controls and request limits.

See [historical architecture and API notes](docs/legacy-reference.md) for the earlier design; current code and this README take precedence.
