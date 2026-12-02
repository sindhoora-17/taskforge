# TaskForge

A distributed background job execution system built in Go, with a React operations console. TaskForge accepts jobs over HTTP, persists their lifecycle in PostgreSQL and distributes execution through Redis Streams consumer groups.

**[Live demo](https://taskforge-bay.vercel.app/)** · **[System reliability tests](https://github.com/sindhoora-17/taskforge/actions/workflows/system.yml)** · **[Browser tests](https://github.com/sindhoora-17/taskforge/actions/workflows/browser.yml)**

[![Backend CI](https://github.com/sindhoora-17/taskforge/actions/workflows/ci.yml/badge.svg)](https://github.com/sindhoora-17/taskforge/actions/workflows/ci.yml)
[![Frontend](https://github.com/sindhoora-17/taskforge/actions/workflows/frontend.yml/badge.svg)](https://github.com/sindhoora-17/taskforge/actions/workflows/frontend.yml/badge.svg)

## Try the live demo

Open the [operations console](https://taskforge-bay.vercel.app/) and use the Playground to submit a report generation job, simulate transient failures or run a slow task. Follow the job's execution history, inspect worker heartbeats and explore terminal failures in Dead letters.

The console reads real persisted job state rather than mock data. The hosted environment runs on Vercel, Render, Neon and Upstash free tiers. Cold starts and adaptive polling can delay requests and execution. Use synthetic inputs only; this is a shared public demonstration, not a private workload service.

## Architecture

```mermaid
flowchart TD
    UI[React console] --> Proxy[Server-side API proxy]
    Proxy --> API[Go HTTP API]
    API -->|Atomic job and outbox insert| PG[(PostgreSQL)]
    PG --> Dispatcher[Outbox dispatcher]
    Dispatcher -->|Deduplicated publish| Redis[(Redis job stream)]
    Redis -->|Consumer group| W1[Worker process A]
    Redis -->|Consumer group| W2[Worker process B]
    W1 -->|Claim and fenced state transitions| PG
    W2 -->|Claim and fenced state transitions| PG
    W1 -. Heartbeats and acknowledgements .-> Redis
    W2 -. Heartbeats and acknowledgements .-> Redis
    Dispatcher --> DLQ[(Redis dead-letter stream)]
    API -->|Queries and operational metrics| PG
```

PostgreSQL owns job state and delivery intent. Redis distributes work, but is not the authoritative job database. The API and workers are independently runnable processes; the local Compose stack supports multiple worker replicas. The hosted demo combines one API and one worker process in a single Render container to stay within free-tier resource limits.

### Execution lifecycle

1. The API validates the request and atomically inserts a job and an enqueue outbox event.
2. A dispatcher selects due events with `FOR UPDATE SKIP LOCKED` and publishes them through a Redis Lua operation that deduplicates stable outbox event IDs.
3. A worker receives the stream message and atomically claims the job in PostgreSQL before invoking the executor.
4. The worker refreshes pending-message ownership while executing. Completion, retry and terminal failure updates are fenced by execution attempt; stale workers cannot overwrite a newer attempt.
5. On failure, retry state and its scheduled outbox event are committed together. The dispatcher publishes the retry when due. When the attempt budget is exhausted, terminal state and a dead-letter event are persisted together.
6. The worker acknowledges the consumed message after the durable transition. Recovery scans reclaim stale pending messages after crashes.

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running
    running --> completed
    running --> retrying
    retrying --> running
    running --> failed
    completed --> [*]
    failed --> [*]
```

## Reliability and design decisions

| Problem | Implementation |
| --- | --- |
| Redis unavailable during submission | Transactional outbox retains delivery intent in PostgreSQL; dispatcher retries publication. |
| Duplicate HTTP submissions | PostgreSQL unique idempotency key, atomic job creation and conflict detection. |
| Duplicate stream messages | Atomic job claiming, execution-message association and attempt fencing. |
| Worker crash or stale ownership | Redis pending-message recovery, ownership-checked heartbeats and bounded attempt budgets. |
| Transient executor errors | Exponential retry backoff with durable due times. |
| Permanent errors | Terminal failure state and durable dead-letter delivery; local operators can redrive as a new job. |
| Process termination | Bounded graceful drain; unfinished pending work remains recoverable. |
| Operational visibility | Persisted job events, worker registry, API health, outbox backlog and Prometheus metrics. |

**Delivery semantics:** TaskForge provides at-least-once delivery with duplicate-execution protection, not exactly-once executor side effects. A crash after an external effect but before completion is committed may cause that effect to be repeated. Executors should use idempotent side effects and respect Go context cancellation. Redis publication deduplication depends on retained stream and marker data.

### Operations console

| Page | Function |
| --- | --- |
| Overview | Job counts, completion rate, recent jobs and dependency health |
| Jobs | Status filtering, search, cursor pagination and persisted execution timelines |
| Playground | Real job submission with request preview and idempotency keys |
| Workers | Process heartbeats, execution capacity and active executions |
| Dead letters | Terminal errors, delivery state and local-only redrive |
| System health | Dependency connectivity and delivery backlog |

Local monitoring also includes a provisioned Grafana dashboard and Prometheus metrics for HTTP latency, execution attempts, retries, capacity and outbox delivery.

## Performance and validation

### Reproducible CI benchmark

Measured on December 2, 2026 in [system reliability run 46835578945](https://github.com/sindhoora-17/taskforge/actions/runs/46835578945), using Docker Compose on a GitHub Actions runner. Each configuration runs 200 report jobs with 10 k6 virtual users and four normal consumers plus a recovery slot per worker replica.

| Metric | 1 worker replica | 2 worker replicas |
| --- | ---: | ---: |
| Completed jobs | 200/200 | 200/200 |
| Completion throughput | 38.30 jobs/s | 45.04 jobs/s |
| Mean completion latency | 247.49 ms | 215.64 ms |
| Median completion latency | 210 ms | 204 ms |
| p95 completion latency | 308 ms | 408 ms |
| HTTP failure rate | 0% | 0% |

Two replicas increased observed throughput by approximately 17.6%, while p95 latency increased in this run. These are short, fixed-workload measurements of the full submission-to-observed-completion path, including polling, not isolated executor benchmarks or a production capacity guarantee. API limits were raised for the isolated test. The workflow saves machine-readable k6 summaries and diagnostics as artifacts.

### Hosted smoke tests

The initial cloud deployment was tested with actual submissions on December 2, 2026:

| Scenario | Observed outcome |
| --- | --- |
| Report generation | Completed on attempt 1; 17.15 s turnaround |
| Two simulated transient failures | Completed on attempt 3; 25.77 s turnaround |
| Exhausted attempt budget | Failed on attempt 1; dead-letter event published |
| Identical idempotency-key replay | HTTP 200, same job ID, no new job |
| Unauthenticated backend request | HTTP 401 |
| Public redrive attempt | HTTP 403 |

The hosted timings include deliberate resource-saving polling and are not comparable to the local CI benchmark. Browser acceptance was also manually checked for job navigation, filtering, history, worker monitoring, dead letters, health and submission.

### Automated tests

- **Backend CI:** Go unit tests and PostgreSQL/Redis integration tests.
- **System reliability:** concurrent duplicate submissions, conflicting idempotency keys, API restart during Redis downtime, eventual delivery, retry and dead-letter handling, worker SIGKILL recovery and SIGTERM drain.
- **Frontend:** TypeScript build, proxy allowlist tests and public-demo build.
- **Browser review:** Playwright against a disposable real backend, retry history, filtering, redrive behavior, responsive layouts and automated axe accessibility checks.

The browser workflow captures screenshots at desktop, tablet and mobile viewport sizes. Automated accessibility checks are not a full accessibility audit.

## Run locally

Requires Docker with Compose, OpenSSL and Node.js (22 recommended for the frontend). Go 1.27 is required only for running Go tooling outside Docker.

Clone the repository:

```bash
git clone https://github.com/sindhoora-17/taskforge.git
cd taskforge
cp .env.example .env
export TASKFORGE_API_KEY="$(openssl rand -hex 32)"
```

Keep the API key in this terminal or save it in the untracked `.env` file for later sessions. Never commit it.

Start the dependencies and apply migrations to a **fresh database**:

```bash
docker compose up -d --wait postgres redis
for migration in migrations/*.up.sql; do
  docker compose exec -T postgres psql \
    --single-transaction -v ON_ERROR_STOP=1 \
    -U taskforge -d taskforge < "$migration" || break
done
```

Verify that every migration succeeded before continuing. For an existing database, apply only outstanding migrations in order with the old API and workers stopped; the repository does not provide an automatic migration ledger.

Start the backend with two worker replicas:

```bash
docker compose up -d --build --scale worker=2 api worker
curl http://localhost:8080/health/live
curl -H "Authorization: Bearer $TASKFORGE_API_KEY" \
  http://localhost:8080/health
```

Start the console from the same shell:

```bash
cd frontend
npm install
npm run dev
```

Open the loopback URL printed by Vite (normally http://localhost:5173). Its development proxy injects the API key server-side. Keep it local; it is not the production proxy.

From the repository root, optionally enable monitoring:

```bash
docker compose --profile monitoring up -d
```

Prometheus: http://localhost:9090. Grafana: http://localhost:3000 (default local credentials `admin` / `local-dev-only`; override with `GRAFANA_ADMIN_PASSWORD` before first startup). Monitoring listeners are for trusted local networks only.

Stop the stack with `docker compose --profile monitoring down`. Named data volumes are preserved.

## API

All routes except the liveness and readiness probes require `Authorization: Bearer <key>`.

| Method | Endpoint | Purpose |
| --- | --- | --- |
| GET | `/health/live` | Process liveness |
| GET | `/health/ready` | Database readiness |
| GET | `/health` | Dependency health |
| POST | `/jobs` | Create job |
| GET | `/jobs` | List jobs; supports status, q, limit and cursor |
| GET | `/jobs/{id}` | Job state |
| GET | `/jobs/{id}/events` | Recorded execution history |
| GET | `/metrics` | Database-backed operational counts |
| GET | `/workers` | Worker inventory |
| GET | `/dead-letter` | Failed jobs and delivery status |
| POST | `/jobs/{id}/redrive` | Local operator replay |

Submit a job that succeeds after two transient failures:

```bash
curl -i -X POST http://localhost:8080/jobs \
  -H "Authorization: Bearer $TASKFORGE_API_KEY" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{"type":"flaky_task","payload":{"failures_before_success":2},"max_attempts":3,"timeout_seconds":30}'
```

A new submission returns HTTP 202 and a job ID. Reusing the same key with equivalent inputs returns HTTP 200 and the existing job's current state; different inputs return HTTP 409. Save the generated key if testing replay. Idempotency keys are optional locally, required in the hosted demo and are not authentication credentials.

Supported job types:

| Type | Payload example |
| --- | --- |
| `generate_report` | `{"report_name":"monthly-sales"}` |
| `flaky_task` | `{"failures_before_success":2}` |
| `slow_task` | `{"duration_ms":3000}` |

The report executor writes a JSON file in the worker output directory. The public console demonstrates execution state rather than providing durable file downloads. Timeouts rely on cooperative executor cancellation.

## Hosted deployment

| Service | Responsibility |
| --- | --- |
| Vercel | React build and allowlisted server-side API proxy |
| Render | Go API and worker in a Docker container |
| Neon | PostgreSQL job state, outbox and execution history |
| Upstash | TLS Redis Streams and consumer coordination |

Use dedicated synthetic-data services and apply migrations 001–011 to the hosted database before first startup.

Render configuration: `DATABASE_URL` (TLS-enabled PostgreSQL URL), `REDIS_ADDR` (authenticated `rediss://` URL), `TASKFORGE_API_KEY`, `TASKFORGE_DEMO=true`, `WORKER_CONCURRENCY=1`, `TASKFORGE_READ_LIMIT=120`, `TASKFORGE_WRITE_LIMIT=2`. The Docker launcher runs both processes. Configure the health probe at `/health/live`.

Vercel root directory: `frontend`. Set `VITE_PUBLIC_DEMO=true`, `TASKFORGE_BACKEND_URL` to the backend HTTPS origin, `TASKFORGE_PUBLIC_ORIGIN` to the exact frontend HTTPS origin and `TASKFORGE_API_KEY` to the same secret as Render. Never prefix the API key with `VITE_`. The proxy uses a fixed backend destination, route allowlist and write-origin validation.

### Limits and trade-offs

- Hosted mode uses adaptive worker polling (up to 30 seconds idle), five-second outbox dispatch, 60-second recovery scans and small database pools to reduce provider usage.
- Public submissions use UUID idempotency keys, at most three attempts, a maximum 30-second timeout and synthetic inputs. Slow tasks are limited to five seconds; redrive is disabled.
- A durable lifetime cap of 500 new jobs limits demo growth; idempotent replays do not consume the cap. There is no automatic reset.
- API rate limits are shared per process, not per visitor or globally distributed. Origin validation is not authentication. Shared demo data is public and visitors can exhaust the available quota.
- Free services may sleep, throttle or become unavailable. The submission cap does not guarantee zero provider cost; monitor usage and avoid enabling paid overages.
- Hosted execution has one worker process, not a multi-region or highly available deployment. Cloud crash recovery has not been exhaustively tested.
- Job history, worker registry and Redis deduplication markers have no automatic retention policy. Multi-tenant authorization, distributed quotas and durable external side-effect idempotency are outside the current scope.

## Repository layout

```text
cmd/                 API and worker entry points
internal/            Job model, repository, outbox, queue and execution logic
frontend/            React console and Vercel proxy
migrations/          Versioned PostgreSQL schema changes
monitoring/          Prometheus and Grafana configuration
loadtest/            k6 workload
scripts/             Hosted launcher and system failure-injection tests
.github/workflows/   Backend, frontend, reliability and browser CI
```

Run `go test ./...` from the root for Go tests. Run `npm run build` and `node --test tests/proxy.test.mjs` from `frontend/` for frontend checks. See the [system workflow](.github/workflows/system.yml) for the reproducible benchmark and failure-injection setup. Run destructive system and browser tests only against disposable local stacks, never against the public demo.

**Stack:** Go · PostgreSQL · Redis Streams · pgx · React · TypeScript · TanStack Query · Vite · Docker Compose · Prometheus · Grafana · k6 · Playwright · GitHub Actions
