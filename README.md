# TaskForge
[![CI](https://github.com/sindhoora-17/taskforge/actions/workflows/ci.yml/badge.svg)](https://github.com/sindhoora-17/taskforge/actions/workflows/ci.yml)

TaskForge is a distributed background job execution platform written in Go. It accepts jobs through an HTTP API, stores job state in PostgreSQL, publishes work through Redis Streams, and executes jobs across concurrent, horizontally scalable worker processes.

The platform implements retries, execution timeouts, crash recovery, dead-letter handling, transactional outbox delivery, atomic job claiming, and operational metrics.

> **Project status:** TaskForge v1 is operational end to end and ready for local deployment through Docker Compose.

## Features

### Job Management

- HTTP API for submitting and retrieving jobs
- UUID-based job identifiers
- PostgreSQL-backed job state
- Configurable maximum attempts
- Per-job execution timeouts
- Job lifecycle tracking: `queued`, `running`, `retrying`, `completed`, and `failed`
- Input validation and structured JSON errors

### Distributed Execution

- Redis Streams job queue
- Redis consumer-group processing
- Concurrent Go worker pools
- Horizontal worker scaling with Docker Compose
- Distribution across multiple worker processes
- Atomic PostgreSQL job claiming using compare-and-set updates
- Duplicate-execution protection for at-least-once queue delivery

### Reliability

- Automatic retries with exponential backoff
- PostgreSQL-backed durable scheduling for delayed retries (legacy Redis schedules are drained during upgrades)
- Persistent retry errors and next-attempt timestamps
- Worker heartbeats for long-running jobs
- Automatic recovery of stale messages after worker crashes
- Dead-letter stream for jobs that exhaust their attempts
- Dead-letter metadata including attempts, errors, and original message IDs
- Exponential worker backoff during Redis outages
- Automatic recovery when Redis becomes available again

### Transactional Outbox

- Atomic creation of jobs and outbox events in PostgreSQL
- Atomic persistence of retry and dead-letter delivery events
- Redis publication deduplication by stable outbox event ID
- Background outbox dispatcher
- PostgreSQL row locking with `FOR UPDATE SKIP LOCKED`
- Persistent exponential backoff for publishing failures
- Automatic delivery after Redis outage recovery
- API job acceptance without requiring Redis to be available

### Operations and Testing

- Health-check endpoint
- Database-backed operational metrics endpoint
- Versioned SQL migrations
- Unit tests for API handlers, executors, workers, retries, heartbeats, recovery, timeouts, and duplicate claiming
- End-to-end k6 load test
- Multi-stage Docker builds
- Docker Compose development environment

## Architecture

```mermaid
flowchart TD
    C[Client] --> A[HTTP API]
    A -->|Job and outbox transaction| P[(PostgreSQL)]
    P --> O[Outbox Dispatcher]
    O --> R[(Redis Streams)]
    R --> W[Concurrent Workers]
    W --> P
    W --> S[Retry Sorted Set]
    S --> R
    W --> D[Dead-letter Stream]
```

The API does not publish directly to Redis. It commits the job and an outbox event in one PostgreSQL transaction. The dispatcher later publishes that event to Redis and records successful delivery.

Workers consume messages through a Redis consumer group. Before execution, each worker atomically claims the corresponding PostgreSQL job. This prevents multiple workers from executing duplicate messages concurrently.

## Reliability Model

TaskForge uses **at-least-once message delivery** with duplicate-execution protection.

- PostgreSQL is the source of truth for job state.
- Redis Streams distributes work across consumers.
- Atomic compare-and-set updates allow only one worker to claim a job state.
- Heartbeats keep active long-running messages from being incorrectly reclaimed.
- Stale pending messages are claimed when a worker crashes.
- Failed jobs retry with exponential backoff.
- Exhausted jobs are moved to a dead-letter stream.
- The transactional outbox prevents jobs from being lost when Redis is unavailable.

Executors must respect Go context cancellation for execution timeouts to stop work cooperatively.

## API

### Health Check

```http
GET /health
```

Example response:

```json
{
  "service": "taskforge-api",
  "status": "healthy"
}
```

### Submit a Job

```http
POST /jobs
Content-Type: application/json
```

Example request:

```json
{
  "type": "generate_report",
  "payload": {
    "report_name": "monthly-sales"
  },
  "max_attempts": 3,
  "timeout_seconds": 30
}
```

`max_attempts` defaults to `3` and must be between `1` and `10`.

`timeout_seconds` defaults to `30` and must be between `1` and `3600`.

Example response:

```json
{
  "id": "f6cb76fe-7fcf-48fd-b2fe-7661a84503e0",
  "type": "generate_report",
  "payload": {
    "report_name": "monthly-sales"
  },
  "status": "queued",
  "attempts": 0,
  "max_attempts": 3,
  "timeout_seconds": 30,
  "created_at": "2026-09-03T03:54:39Z",
  "updated_at": "2026-09-03T03:54:39Z"
}
```

### Retrieve a Job

```http
GET /jobs/{id}
```

Example:

```bash
curl -H "Authorization: Bearer $TASKFORGE_API_KEY" http://localhost:8080/jobs/JOB_ID
```

### Operational Metrics

```http
GET /metrics
```

Example response:

```json
{
  "total": 1281,
  "queued": 1,
  "running": 0,
  "retrying": 0,
  "completed": 1277,
  "failed": 3,
  "pending_outbox": 0
}
```

Metrics are calculated from PostgreSQL and report the current persisted state of the platform.

## Demonstration Job Types

### `generate_report`

Generates a JSON report in the worker's output directory.

```json
{
  "type": "generate_report",
  "payload": {
    "report_name": "monthly-sales"
  }
}
```

### `flaky_task`

Simulates transient failures to demonstrate retry behavior.

```json
{
  "type": "flaky_task",
  "payload": {
    "failures_before_success": 2
  },
  "max_attempts": 3
}
```

### `slow_task`

Simulates long-running work and supports context cancellation.

```json
{
  "type": "slow_task",
  "payload": {
    "duration_ms": 10000
  },
  "max_attempts": 2,
  "timeout_seconds": 1
}
```

This example times out after one second, retries once, and then moves to the dead-letter stream.

## Run Locally

### Requirements

- Docker Desktop
- Docker Compose
- Go 1.27 or later, if running services outside Docker

### 1. Configure the environment

```bash
cp .env.example .env
```

### 2. Start PostgreSQL and Redis

```bash
docker compose up -d postgres redis
```

### 3. Apply migrations

For a new database, apply all migrations in order:

```bash
for migration in migrations/*.up.sql; do
  docker compose exec -T postgres psql \
    -v ON_ERROR_STOP=1 \
    -U taskforge \
    -d taskforge \
    < "$migration"
done
```

For an existing database, apply only migrations that have not already been applied.

### 4. Start the API and workers

```bash
docker compose up --build -d --scale worker=2
```

### 5. Verify the deployment

```bash
docker compose ps
curl http://localhost:8080/health
curl -H "Authorization: Bearer $TASKFORGE_API_KEY" http://localhost:8080/metrics
```

### 6. View worker activity

```bash
docker compose logs -f worker
```

### 7. Stop the deployment

```bash
docker compose down
```

Named PostgreSQL and Redis volumes are preserved by this command.

## Scale Workers

Start four worker processes:

```bash
docker compose up -d --scale worker=4
```

Each worker process runs a configurable concurrent consumer pool.

## Inspect Redis State

Check pending consumer-group messages:

```bash
docker compose exec redis redis-cli \
  XPENDING taskforge:jobs taskforge-workers
```

Inspect scheduled retries:

```bash
docker compose exec redis redis-cli \
  ZRANGE taskforge:retries 0 -1 WITHSCORES
```

Inspect the newest dead-lettered job:

```bash
docker compose exec redis redis-cli \
  XREVRANGE taskforge:dead-letter + - COUNT 1
```

## Run Tests

Run the complete test suite:

```bash
go test ./...
```

Display individual test results:

```bash
go test -v ./...
```

Run only worker tests:

```bash
go test -v ./internal/worker
```

## Load Testing

The k6 test submits jobs and polls their status until completion, measuring the full API-to-worker pipeline.

Run it without installing k6 locally:

```bash
docker run --rm -i \
  -e BASE_URL=http://host.docker.internal:8080 \
  grafana/k6 run - \
  < loadtest/jobs.js
```

### Local Benchmark

Configuration:

- 2 worker processes
- 4 concurrent consumers per worker
- 10 k6 virtual users
- 30-second test
- Local Docker Desktop environment

Results:

| Metric | Result |
|---|---:|
| Completed jobs | 1,246 |
| Completion throughput | 41.26 jobs/second |
| Average end-to-end completion | 241.97 ms |
| Median end-to-end completion | 219 ms |
| p90 end-to-end completion | 329 ms |
| p95 end-to-end completion | 336 ms |
| Maximum end-to-end completion | 532 ms |
| HTTP request failure rate | 0% |
| Successful checks | 100% |
| Pending Redis messages after test | 0 |

Results depend on the host machine and Docker resource allocation.

## Project Structure

```text
taskforge/
├── cmd/
│   ├── api/
│   └── worker/
├── internal/
│   ├── executor/
│   ├── job/
│   ├── outbox/
│   ├── queue/
│   ├── repository/
│   └── worker/
├── loadtest/
├── migrations/
├── Dockerfile
├── docker-compose.yml
└── README.md
```

## Technology Stack

- Go
- PostgreSQL
- Redis Streams
- pgx
- Docker
- Docker Compose
- k6

## Future Improvements

- Scheduled jobs
- Priority queues
- Job cancellation
- Prometheus metrics
- OpenTelemetry distributed tracing
- PostgreSQL and Redis integration-test containers
- Authentication and per-client quotas

[![CI](https://github.com/sindhoora-17/taskforge/actions/workflows/ci.yml/badge.svg)](https://github.com/sindhoora-17/taskforge/actions/workflows/ci.yml)
### Durable delivery upgrade

Migration 006 extends the outbox to include enqueue, retry and dead-letter events. New retry events are published directly to the job stream when their PostgreSQL due time arrives. Stop old API and worker processes before applying the migration and starting the updated binaries; mixed-version operation is not supported. Existing retrying jobs are backfilled, while historical failed jobs are not replayed automatically. The legacy Redis retry scheduler remains available to drain existing entries. Redis publication deduplication assumes the Redis data and its publication-marker hash are retained; it does not guarantee exactly-once executor side effects. Marker retention and recovery ownership hardening are follow-up work.


### Idempotent job submission

After applying migration 008, clients may send an optional `Idempotency-Key` header with POST /jobs. Use a unique key per logical submission (for example, a UUID). The key must contain 1–128 printable ASCII characters without spaces or commas.

- New submission: HTTP 202 with a Location header.
- Same key and equivalent type, JSON payload, max_attempts and timeout_seconds: HTTP 200 with the existing job's **current** state, Location and Idempotency-Replayed: true.
- Same key with different inputs: HTTP 409.
- No key: a new job is created for every accepted request.

Keys are global to the current single-tenant API and retained for the life of the job. PostgreSQL enforces uniqueness across API instances, and the initial outbox event is created in the same transaction as the job. Public deployment requires authentication and an appropriate tenant/key scope; do not treat idempotency keys as credentials.


### API security

Before starting the API, generate a local secret using `openssl rand -hex 32` and set TASKFORGE_API_KEY in the untracked .env file. Export it in your shell for the curl examples. The API refuses to start without a key of at least 32 characters. Never commit the secret or embed it in a public frontend bundle.

All routes except GET /health require Authorization: Bearer <key>. The API is single-tenant: anyone with the shared key has access to all jobs. Use HTTPS outside local development. TASKFORGE_ALLOWED_ORIGIN optionally permits one exact browser origin; an unset value denies cross-origin requests. Local Compose ports bind to loopback.

The per-process token buckets default to 120 reads and 10 writes per minute, with bursts up to those capacities; tune using TASKFORGE_READ_LIMIT and TASKFORGE_WRITE_LIMIT. They are shared across authenticated requests and reset on process restart. They are not distributed quotas or a complete denial-of-service defense. Request bodies are limited to 32 KiB and job payloads to 16 KiB. Supported types and payload fields are validated before persistence. Existing max_attempts (1–10) and timeout_seconds (1–3600) bounds remain. For public demo deployment, use a server-side proxy that keeps the key private and enforces additional visitor quotas and access restrictions.


### Health and shutdown

- GET /health/live: process liveness, no authentication required.
- GET /health/ready: PostgreSQL readiness, no authentication required; returns 503 while draining or when PostgreSQL is unavailable.
- GET /health: authenticated dependency status. Redis failure reports degraded (HTTP 200) while PostgreSQL remains available; database failure reports HTTP 503.
- Public probes share a separate per-process rate limiter.
- The API can start with Redis unavailable and continues accepting durable submissions into PostgreSQL. Redis delivery resumes through the dispatcher when connectivity returns.
- On SIGTERM or interrupt, the API allows up to 20 seconds for active HTTP requests, then cancels the dispatcher and waits up to another 5 seconds.
- Workers stop reading and reclaiming messages, maintain active heartbeats and allow up to 25 seconds for accepted work to finish. After that they cancel execution, allowing another 5 seconds before forced termination. Unfinished pending messages are recoverable; an interrupted attempt still counts against the execution budget.
- Compose provides 30-second API and 40-second worker stop grace periods. Dependency probes are connectivity checks, not guarantees that migrations or every downstream operation are working.


### Local observability (optional)

Run `docker compose --profile monitoring up -d --build` after configuring your local API key and applying migrations. Prometheus is available at http://localhost:9090 and Grafana at http://localhost:3000 (admin / local-dev-only by default; set GRAFANA_ADMIN_PASSWORD before first startup to override). Both ports bind to loopback. The TaskForge Operations dashboard is provisioned automatically.

API and worker processes expose Prometheus text metrics on a separate internal listener configured by TASKFORGE_METRICS_ADDR. Leave this variable unset outside local monitoring unless a trusted scraper can reach it; never expose this unauthenticated listener publicly. The existing authenticated JSON /metrics endpoint is unchanged. Prometheus discovers scaled workers via Docker DNS.

Metrics include HTTP request count/errors/latency, claimed execution attempts, completed/failed transitions, retry transitions, active execution capacity, outbox publication errors/age and PostgreSQL job-state counts. Queued jobs are a database backlog gauge, not Redis stream length. Outbox age includes scheduled retry delay. Counters reset on restart, histograms approximate percentiles, and idle series may be absent until first observation. The metrics registry uses the Prometheus text format without an additional Go dependency. No job IDs, API keys or payloads are exported.

Prometheus storage is limited to seven days or approximately 512 MB. The monitoring profile uses no cloud services. It is not a production alerting setup.


### System reliability and performance validation

The System reliability workflow builds a disposable Compose stack, applies every migration, generates an ephemeral API key, and runs real HTTP and container-level tests. It checks concurrent duplicate submissions, conflicting idempotency keys, API restart during Redis downtime, eventual delivery, retries, dead-letter publication, SIGKILL recovery and SIGTERM drain.

The workflow then runs the same fixed workload (200 report jobs, 10 virtual users, four execution slots plus one recovery slot per replica) with one and two worker replicas. It stores k6 JSON summaries and Compose diagnostics as GitHub Actions artifacts. The benchmark intentionally raises API rate limits in the isolated environment; do not copy those settings to a public deployment. Completion latency is submission-to-observed-completion, including polling delay. Throughput is measured from completed jobs, not simply accepted requests. Shared-iteration results compare the full API/dispatcher/worker system, not isolated executor capacity; scaling may be limited by the API or database.

To reproduce locally, use a disposable project name beginning taskforge-test-, distinct unused POSTGRES_PORT, REDIS_PORT and API_PORT values, a generated API key and a fresh database. Start postgres and redis with docker compose up -d --wait postgres redis, apply migrations in lexical order, and start api and worker with docker compose up -d --build api worker. Export BASE_URL matching API_PORT and set TASKFORGE_READ_LIMIT and TASKFORGE_WRITE_LIMIT to 10000 for this test environment. Run python3 scripts/system_test.py. **This script stops and kills containers and must not be pointed at an existing development or production stack.** Clean up only the disposable project with docker compose down -v.

Benchmark numbers previously recorded in this README are historical baseline measurements, not results for the updated architecture. New numbers must come from completed workflow artifacts; no improvement is assumed before measurement.


### TaskForge console (local development)

Apply migration 009 before starting the upgraded API and worker. The migration records actual future job status/attempt changes using a transactional PostgreSQL trigger. It does not fabricate historical events for older jobs. The authenticated GET /jobs endpoint accepts status, q, limit and cursor; GET /jobs/{id}/events returns recorded lifecycle transitions.

With the local API running on port 8080, enter frontend/, install dependencies with npm install, and launch npm run dev with TASKFORGE_API_KEY set in the server environment or frontend/.env.local. The loopback-only Vite proxy injects the secret server-side. Do not prefix the key with VITE_ or deploy the development proxy publicly. The production build needs an explicitly secured same-origin backend proxy, visitor quotas and access controls before public hosting.

The console includes overview, filtered job history, job details with recorded events, submission playground and dependency health. It uses real API data and five-second polling. No sample metrics are substituted on errors. Individual worker inventory, redrive and historical time-series charts are deferred; Grafana remains the detailed monitoring interface.

### Browser review

The Browser review workflow starts an isolated Compose stack and Chromium, submits real test jobs, captures five console pages at desktop/tablet/mobile sizes, checks page overflow and WCAG A/AA rules with axe, and exercises retry history, filtering and search. Screenshots and Playwright reports are retained as Actions artifacts for seven days. Automated accessibility checks do not replace manual review. For local testing, use a disposable backend with an exported TASKFORGE_API_KEY, install frontend dependencies and Chromium (`npx playwright install chromium`), then run `npm run test:e2e` in frontend/. The suite writes real test jobs; do not point it at production.


### Worker inventory and dead-letter operations

Apply migration 010 before upgrading the API and worker. Workers report process-level capacity, active execution count and heartbeat every five seconds through PostgreSQL. The dashboard shows recent processes (up to 200, last 24 hours), marks missing heartbeats offline after 15 seconds, and excludes offline, stopped and draining processes from online utilization. Capacity includes a recovery slot. These are sampled process-level metrics, not proof of Redis connectivity or individual job ownership. Older registry rows are not automatically deleted.

Authenticated GET /workers exposes the inventory. GET /dead-letter uses cursor pagination over terminal failed jobs, with delivery status from the durable outbox (pending, published or unrecorded for legacy failures). POST /jobs/{id}/redrive accepts only failed jobs and atomically creates a fresh queued job with identical input, timeout and maximum attempts, an original-job reference and an enqueue outbox event. Each source has at most one direct child; concurrent or repeated requests return that child. Replaying a failed replay creates the next link in the chain. The original failure and dead-letter stream record remain intact. Redrive does not guarantee successful execution and is restricted to the trusted local operator console until public demo security is implemented.

Browser review now captures seven pages across three viewport sizes and checks redrive behavior, including source preservation and duplicate request handling.


### Free hosted portfolio demo (deployment preparation)

Use a **new dedicated synthetic-data database and Redis instance**, never the local operator database. Apply migrations 001–011 before starting the hosted container. Set DATABASE_URL to a TLS-enabled PostgreSQL URL, REDIS_ADDR to the authenticated rediss:// URL, TASKFORGE_API_KEY to a generated secret, and PORT to the platform port. The default Docker command launches API and worker together with TASKFORGE_DEMO=true; local Compose continues to use explicit API/worker commands.

Hosted mode uses one normal consumer plus recovery, nonblocking Redis reads with up to 30-second idle backoff, 60-second recovery scans, five-second outbox dispatch and small database pools. Legacy retry promotion is disabled for the fresh hosted database. Use separate free services and monitor real usage; the polling and health checks can keep database compute active while the service is awake. Render sleep/cold starts can delay jobs and requests.

Public submissions require UUID idempotency keys, at most three attempts, a timeout at most 30 seconds, at most three simulated failures, slow jobs up to five seconds and a fixed synthetic report name. A durable lifetime cap of 500 new submissions prevents unlimited job growth; replay of an existing idempotency key does not consume the cap. Redrive is disabled in public mode. No automatic quota reset or deletion is configured. The cap is not a guarantee of free provider usage; do not enable paid overages.

For Vercel use frontend/ as the root and configure VITE_PUBLIC_DEMO=true, TASKFORGE_BACKEND_URL (fixed HTTPS origin), TASKFORGE_API_KEY (same secret as backend), TASKFORGE_PUBLIC_ORIGIN (exact public frontend HTTPS origin). Never prefix secrets with VITE_. The server function only forwards allowlisted routes and checks write origins. Shared demo data is public; no private payloads. The proxy is not per-visitor authentication and malicious clients can exhaust global quotas. Managed Redis Streams/Lua compatibility and live platform routing need verification before opening the public demo.
