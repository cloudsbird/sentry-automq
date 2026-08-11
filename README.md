# sentry-automq

Self-hosted [Sentry](https://sentry.io) with the Kafka broker replaced by
[AutoMQ](https://www.automq.com/) — a Kafka-protocol-compatible broker that
stores stream data in S3-compatible object storage instead of local disk.

This is a minimal, compose-only variant of
[getsentry/self-hosted](https://github.com/getsentry/self-hosted). The full
Sentry stack (Sentry, Snuba, ClickHouse, PostgreSQL, relay, nginx,
symbolicator, taskbroker, …) runs exactly as upstream — only the `kafka`
service changes. It keeps the same service name, so every component talks to
`kafka:9092` unchanged.

```
based on: getsentry/self-hosted @ 07a0438 (2026-08-07)
changes:  kafka → automqinc/automq:1.7.2 + minio/mc (storage mode switch),
          volumes made non-external (no install script needed)
license:  see LICENSE.md (upstream self-hosted license)
```

## Why AutoMQ

The bundled Kafka keeps its data in a local volume with a 3-hour retention
just to avoid filling the disk. AutoMQ writes the same data to object storage;
local disk only holds a bounded WAL + block cache. Point it at external object
storage (Oracle Cloud Object Storage, AWS S3, …) and the message bus uses
essentially **zero** local disk.

> ClickHouse (event data, default 90-day retention) remains the largest local
> disk consumer. This swap addresses the message bus only.

## Quick start

Requires Docker Compose v2.24+ (for `depends_on.required`).

```bash
cp .env.example .env

# 1. start the backing services (builds sentry/clickhouse/cron images on first run)
docker compose up -d postgres redis kafka memcached pgbouncer clickhouse

# 2. create/migrate the database (first boot only, or after upgrades)
docker compose run --rm web upgrade

# 3. start everything
docker compose up -d --wait
```

Sentry is then at `http://<host>:9000` (`SENTRY_BIND` in `.env`). The first
run creates the admin user in step 2.

## Storage modes

Switched with `COMPOSE_PROFILES` in `.env`:

### 1. Bundled MinIO (default)

```env
COMPOSE_PROFILES=automq-minio
AUTOMQ_S3_ENDPOINT=
```

Starts `minio` + `mc` alongside the broker. `mc` is a one-shot that creates
the `automq-data` / `automq-ops` buckets — AutoMQ does **not** create buckets
and fails with `NoSuchBucketException` if they are missing. Stream data lands
in the `sentry-automq-minio` volume. Zero external dependencies, but disk
usage is roughly the same as the old Kafka volume.

### 2. External S3 (recommended for disk savings)

```env
COMPOSE_PROFILES=
AUTOMQ_S3_ENDPOINT=https://<namespace>.compat.objectstorage.<region>.oraclecloud.com
AUTOMQ_S3_REGION=ap-singapore-1
AUTOMQ_S3_ACCESS_KEY=<key>
AUTOMQ_S3_SECRET_KEY=<secret>
```

MinIO and `mc` are skipped. Create the two buckets in your object storage
console first:

* `automq-data` (or set `AUTOMQ_S3_DATA_BUCKET`)
* `automq-ops` (or set `AUTOMQ_S3_OPS_BUCKET`)

Oracle Cloud Object Storage: use the S3-compatible endpoint
(`...compat.objectstorage...`) with an S3 API key from your customer secret
key. The always-free tier (20 GB) is plenty for the message bus.

### feature-complete profile

To also enable vroom / uptime-checker (upstream's `feature-complete`):

```env
COMPOSE_PROFILES=feature-complete,automq-minio
```

## Cluster id

`.env.example` ships a valid default. Regenerate for a fresh cluster:

```bash
docker run --rm automqinc/automq:1.7.2 /bin/bash -c "/opt/automq/kafka/bin/kafka-storage.sh random-uuid"
```

## Operations

* Logs: `docker compose logs -f kafka` (broker), `docker compose logs -f web`
* Stop: `docker compose down`
* Full reset (wipes all data volumes): `docker compose down -v`
* MinIO console (MinIO mode): `http://<host>:9001` with `AUTOMQ_S3_ACCESS_KEY` /
  `AUTOMQ_S3_SECRET_KEY` from `.env`

## Upgrading

The stack tracks upstream's `nightly` images via the `*_IMAGE` vars in `.env`
— `docker compose pull` + re-run `docker compose run --rm web upgrade` picks up
Sentry releases. To track changes to the compose file itself, diff
`docker-compose.yml` against
[getsentry/self-hosted](https://github.com/getsentry/self-hosted) and carry
forward the kafka/minio/mc block.

## Verified

* AutoMQ 1.7.2 boots as a single-node KRaft broker with the exact override set
  in this compose and reports healthy.
* Kafka protocol end-to-end: topic create, produce, consume (`__consumer_offsets`
  present) — the same calls Snuba's consumers and Sentry's producers make.
* `docker compose config` validates the full stack in both storage modes.
