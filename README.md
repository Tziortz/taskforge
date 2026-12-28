# TaskForge

TaskForge is a production-oriented distributed task queue built with Python and PostgreSQL.

The project explores reliable background job processing, including atomic job claiming, worker ownership, leases, idempotency, retries, and failure recovery.

## Current implementation

- PostgreSQL-backed job schema
- JSONB task payloads
- Job priorities and scheduled availability
- Idempotency keys
- Atomic job claiming with `FOR UPDATE SKIP LOCKED`
- Worker lease ownership and lease tokens
- Lease generation numbers
- Docker Compose environment for PostgreSQL and Redis
- SQL database migrations

The database schema and claim operation have been manually exercised against PostgreSQL.

## Technology

- Python 3.11
- PostgreSQL 16
- Redis 7
- Docker Compose
- SQL

## Run the infrastructure

```bash
docker compose up -d
