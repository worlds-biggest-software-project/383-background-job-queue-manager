# Background Job Queue Manager — Phased Development Plan

> Project: 383-background-job-queue-manager · Created: 2026-05-30
> Purpose: Provide sufficient detail for Claude Code (Opus) to implement each phase end-to-end.

This plan synthesises `research.md`, `features.md`, `standards.md`, `README.md`, and the three data-model suggestions. The core data model adopts **Data Model Suggestion 1 (Entity-Centric Normalized Relational)** as the durable schema, augmented with a small set of materialised read models borrowed from Suggestion 3 to keep dashboard and DLQ-triage queries off the hot path. Suggestion 2's JSONB-on-job approach is rejected because the product's headline differentiators — retry analytics, per-worker failure rates, AI DLQ triage grouped by `error_class` — depend on indexed relational columns rather than JSONB array unpacking.

---

## Core Requirements (synthesised)

- **What it does:** A durable, observable background job queue. Producers enqueue jobs over an HTTP API or language SDK; a worker pool claims and executes them with configurable retries, exponential backoff with jitter, priority lanes, per-queue concurrency, rate limiting, cron scheduling, dead-letter capture, and DAG workflow composition. A web dashboard and CLI surface queue depth, throughput, failures, and DLQ inspection/replay.
- **Who uses it:** Backend engineers and platform teams running polyglot stacks who need reliable deferred work without the operational weight of Temporal or the language lock-in of Sidekiq/Celery/BullMQ.
- **Key differentiators:** (1) Unified pane of glass across Postgres-backed and Redis-backed queues; (2) polyglot SDKs (Node + Python first) sharing one queue; (3) first-class DLQ triage with AI-assisted root-cause grouping; (4) OpenTelemetry trace propagation across the enqueue/execute boundary; (5) a published OpenAPI 3.1 management API where none exists as a standard today.
- **Deployment model:** Self-hosted, Docker Compose first. A control-plane server (HTTP API + dashboard + scheduler + projector), a Postgres database, optional Redis, and external worker processes running an SDK.
- **Integration surface:** Postgres (default backend), Redis 6.2+/Valkey/Upstash (optional backend via Streams), OpenTelemetry Collector, Prometheus scrape endpoint, outbound webhooks (CloudEvents envelope), and an LLM provider for AI features.
- **Standards compliance:** OpenAPI 3.1 (management API), AsyncAPI 3.0 (worker channel contracts), JSON Schema 2020-12 (payload validation), W3C Trace Context + OTel messaging semconv (tracing), CloudEvents 1.0 (lifecycle webhooks), PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` and Redis Streams (consumption), OWASP ASVS L2 + RFC 7519 JWT / RFC 6749 client-credentials (API auth).

---

## Technology Decisions

| Concern | Choice | Rationale |
|---------|--------|-----------|
| Server language | TypeScript on Node.js 22 LTS | The queue-broker domain is I/O-bound, not CPU-bound; Node's event loop is a natural fit and matches the incumbent precedent (BullMQ, pg-boss). Sharing types between server, dashboard, and the first SDK eliminates a class of contract bugs. |
| Monorepo tooling | pnpm workspaces + Turborepo | Server, two SDKs, dashboard, CLI, and shared schema live in one repo; pnpm's content-addressed store and Turbo's task graph keep builds fast and packages independently versioned. |
| API framework | Fastify 5 | Highest-throughput mainstream Node framework; first-class JSON Schema validation (reused for job-payload validation), and `@fastify/swagger` emits the required OpenAPI 3.1 document directly from route schemas. |
| Validation / schema | TypeBox | Produces both TypeScript types and JSON Schema 2020-12 from one definition; the same schema validates HTTP bodies and registered job payloads. |
| Durable database | PostgreSQL 16 | The SKIP LOCKED consumption pattern (standards.md) gives at-least-once delivery with zero extra infrastructure; partitioning supports high-volume `jobs` and `audit_log`. This is the default and only required backend for MVP. |
| Optional hot-path backend | Redis 6.2+ (Streams) | For teams already running Redis who want lower-latency claiming; implemented behind a `Backend` interface so the rest of the system is backend-agnostic. Postgres remains the durable metadata/history store in `redis_postgres` mode. |
| DB access | Kysely (typed query builder) + `node-pg-migrate` | Kysely gives compile-time-checked SQL without an ORM's hidden N+1 traps; raw SKIP LOCKED queries are expressible. `node-pg-migrate` provides plain-SQL forward/backward migrations. |
| In-process scheduling | Node `setInterval` loops with Postgres advisory locks | The scheduler and projector run as singletons; `pg_advisory_lock` provides leader election so multiple control-plane replicas do not double-fire cron schedules (research.md scheduled-job-accuracy challenge). |
| Frontend | React 19 + Vite + TanStack Query + Tailwind + shadcn/ui | A dashboard SPA served by the control plane; TanStack Query handles polling of queue/DLQ/worker views; shadcn gives accessible primitives quickly. |
| First SDK | TypeScript (`@bjq/sdk`) | Shares types with the server; reference implementation of the worker protocol. |
| Second SDK | Python (`bjq` on PyPI, packaged with `uv`/hatch) | Proves polyglot claim; Python is the second-most-common worker language in this space (Celery's base). |
| Tracing | `@opentelemetry/sdk-node` | Emits W3C Trace Context and OTel messaging semconv spans across enqueue/execute; exports OTLP to a Collector. |
| Metrics | `prom-client` | Exposes a `/metrics` endpoint with queue depth, throughput, latency histograms, DLQ size. |
| AI features | Anthropic SDK via a provider abstraction | DLQ triage, anomaly detection, NL search; provider behind an interface so it is optional and swappable. |
| Auth | API keys (hashed, prefixed) + JWT for dashboard sessions | RFC 7519 JWTs for browser sessions; opaque hashed API keys for SDK/worker clients, matching the `users.api_key_hash`/`api_key_prefix` columns. |
| Testing | Vitest (unit + integration) + Playwright (dashboard e2e) + Testcontainers (real Postgres/Redis) | Vitest is fast and ESM-native; Testcontainers spins up disposable Postgres/Redis for integration tests; Playwright covers the dashboard. Python SDK uses pytest. |
| Lint / format / types | ESLint (flat config) + Prettier + `tsc --noEmit`; Ruff + mypy for Python | Standard ecosystem quality gates. |
| Containerisation | Docker + Docker Compose | `docker-compose.yml` brings up control plane, Postgres, Redis, OTel Collector, and a sample worker for one-command local runs. |
| CI | GitHub Actions | Matrix over Node + Python; runs lint, types, unit, integration (Testcontainers), and builds images. |

### Project Structure

```
background-job-queue-manager/
├── package.json                  # pnpm workspace root
├── pnpm-workspace.yaml
├── turbo.json
├── tsconfig.base.json
├── docker-compose.yml            # control-plane + postgres + redis + otel-collector + sample worker
├── Dockerfile                    # builds the control-plane image
├── .github/workflows/ci.yml
├── packages/
│   ├── shared/                   # @bjq/shared — types, TypeBox schemas, CloudEvents helpers, OTel attrs
│   │   ├── src/
│   │   │   ├── schemas/          # TypeBox: Job, Queue, Schedule, Workflow, Enqueue req/resp
│   │   │   ├── errors.ts         # typed error classes + error_class taxonomy
│   │   │   ├── backoff.ts        # retry delay computation (fixed/linear/exponential + jitter)
│   │   │   ├── cron.ts           # cron parse + next-run computation wrapper
│   │   │   └── cloudevents.ts
│   │   └── package.json
│   ├── server/                   # @bjq/server — control plane
│   │   ├── src/
│   │   │   ├── index.ts          # bootstrap: api + scheduler + projector + reaper
│   │   │   ├── config.ts         # env parsing + defaults
│   │   │   ├── db/
│   │   │   │   ├── pool.ts
│   │   │   │   ├── kysely.ts     # generated DB types
│   │   │   │   └── migrations/   # node-pg-migrate SQL files
│   │   │   ├── backends/
│   │   │   │   ├── backend.ts    # Backend interface
│   │   │   │   ├── postgres.ts   # SKIP LOCKED implementation
│   │   │   │   └── redis.ts      # Redis Streams implementation
│   │   │   ├── domain/
│   │   │   │   ├── jobs.ts       # enqueue, claim, complete, fail, replay, cancel
│   │   │   │   ├── queues.ts
│   │   │   │   ├── schedules.ts
│   │   │   │   ├── workflows.ts  # DAG topo-sort + step orchestration
│   │   │   │   └── workers.ts    # registration + heartbeat
│   │   │   ├── api/
│   │   │   │   ├── app.ts        # Fastify app + swagger (OpenAPI 3.1)
│   │   │   │   ├── auth.ts       # api-key + JWT plugins
│   │   │   │   └── routes/       # jobs, queues, schedules, workflows, workers, dlq, metrics-meta
│   │   │   ├── workers-engine/
│   │   │   │   ├── scheduler.ts  # cron fire loop (advisory-lock leader)
│   │   │   │   ├── projector.ts  # event -> read models
│   │   │   │   ├── retry-promoter.ts
│   │   │   │   └── reaper.ts     # lost-worker detection + job reclaim
│   │   │   ├── observability/
│   │   │   │   ├── tracing.ts
│   │   │   │   └── metrics.ts
│   │   │   ├── ai/
│   │   │   │   ├── provider.ts   # LLM provider interface
│   │   │   │   ├── dlq-triage.ts
│   │   │   │   └── nl-search.ts
│   │   │   └── webhooks/dispatcher.ts
│   │   ├── tests/
│   │   └── package.json
│   ├── sdk-node/                 # @bjq/sdk — TS producer + worker
│   ├── sdk-python/               # bjq — Python producer + worker
│   ├── cli/                      # @bjq/cli — queue introspection + replay
│   └── dashboard/                # React SPA
└── docs/
    ├── openapi.yaml              # generated, committed for reference
    ├── asyncapi.yaml             # worker channel contract
    └── architecture.md
```

The structure is grouped by concern (backends, domain, api, workers-engine, observability, ai) so every phase adds files without restructuring existing ones.

---

## Phase 1: Foundation — Monorepo, Schema, Shared Types

### Purpose
Establish the monorepo, the Postgres schema (Data Model Suggestion 1), shared TypeBox schemas, and the configuration layer. After this phase the database migrates cleanly, shared types compile, and core pure functions (backoff, cron) are unit-tested. Nothing executes jobs yet, but every later phase builds on these primitives.

### Tasks

#### 1.1 — Monorepo scaffold and tooling

**What:** A pnpm + Turborepo workspace with `shared`, `server`, `cli` packages stubbed, plus lint/format/type-check tasks.

**Design:**
- `pnpm-workspace.yaml` lists `packages/*`.
- `turbo.json` defines tasks `build`, `lint`, `typecheck`, `test` with `dependsOn: ["^build"]`.
- Root `tsconfig.base.json`: `target ES2023`, `module NodeNext`, `strict: true`, `noUncheckedIndexedAccess: true`.
- ESLint flat config + Prettier at root; each package extends.
- `config.ts` in server parses env via TypeBox:

```ts
interface ServerConfig {
  port: number;                 // PORT, default 3000
  databaseUrl: string;          // DATABASE_URL (required)
  storageBackend: 'postgres' | 'redis' | 'redis_postgres'; // default 'postgres'
  redisUrl?: string;            // REDIS_URL (required if backend uses redis)
  jwtSecret: string;            // JWT_SECRET (required)
  otelExporterOtlpEndpoint?: string;
  aiProvider?: 'anthropic' | 'none'; // default 'none'
  aiApiKey?: string;
  workerHeartbeatTimeoutMs: number;  // default 30000
  schedulerTickMs: number;           // default 1000
  projectorTickMs: number;           // default 1000
  logLevel: 'debug' | 'info' | 'warn' | 'error'; // default 'info'
}
```

Missing required env throws at boot with the offending variable name.

**Testing:**
- `Unit: parseConfig with all required env set → ServerConfig with correct defaults applied.`
- `Unit: parseConfig missing DATABASE_URL → throws Error containing "DATABASE_URL".`
- `Unit: parseConfig storageBackend='redis' without REDIS_URL → throws containing "REDIS_URL".`
- `Unit: parseConfig invalid storageBackend value → throws (TypeBox validation).`

#### 1.2 — Database schema and migrations

**What:** Migration files creating all 12 tables from Data Model Suggestion 1, plus the read-model tables adopted from Suggestion 3.

**Design:**
Implement, verbatim from `data-model-suggestion-1.md`, these tables with their indexes and CHECK constraints: `tenants`, `users`, `queues`, `jobs` (RANGE-partitioned on `created_at`), `job_attempts`, `schedules`, `workflows`, `workflow_steps`, `workflow_runs`, `workers`, `ai_suggestions`, `audit_log` (partitioned). Create an initial monthly partition for `jobs` and `audit_log` plus a `pg_partman`-style helper or a migration that pre-creates the next 3 months.

Add three materialised read-model tables (from Suggestion 3) maintained by the projector (Phase 7), so dashboard/DLQ reads never scan the hot `jobs` table:

```sql
CREATE TABLE rm_queue_dashboard (
    queue_id        UUID PRIMARY KEY REFERENCES queues(id) ON DELETE CASCADE,
    tenant_id       UUID NOT NULL,
    pending_count   BIGINT NOT NULL DEFAULT 0,
    active_count    BIGINT NOT NULL DEFAULT 0,
    completed_24h   BIGINT NOT NULL DEFAULT 0,
    failed_24h      BIGINT NOT NULL DEFAULT 0,
    dead_count      BIGINT NOT NULL DEFAULT 0,
    throughput_per_min NUMERIC(10,2) NOT NULL DEFAULT 0,
    avg_duration_ms INTEGER NOT NULL DEFAULT 0,
    p95_duration_ms INTEGER NOT NULL DEFAULT 0,
    oldest_pending_at TIMESTAMPTZ,
    active_workers  INTEGER NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE rm_dlq_triage (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL,
    queue_id        UUID NOT NULL,
    error_class     TEXT NOT NULL,
    job_count       INTEGER NOT NULL DEFAULT 0,
    first_seen      TIMESTAMPTZ NOT NULL,
    last_seen       TIMESTAMPTZ NOT NULL,
    sample_job_ids  UUID[] NOT NULL,
    ai_root_cause   JSONB,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (queue_id, error_class)
);

-- migration metadata; projector_checkpoints tracks projector progress
CREATE TABLE projection_checkpoints (
    projection_name TEXT PRIMARY KEY,
    last_updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Each migration file has `up` and `down`. Generate Kysely types from the live schema with `kysely-codegen` into `db/kysely.ts`.

**Testing:**
- `Integration (real Postgres via Testcontainers): run all migrations up → 15 tables exist; jobs and audit_log are partitioned (check pg_partitioned_table).`
- `Integration: run all migrations down → public schema empty.`
- `Integration: insert job with status not in CHECK list → constraint violation.`
- `Integration: insert two jobs with same (tenant_id, idempotency_key) where idempotency_key not null → unique-index violation.`
- `Unit: kysely-codegen output compiles under strict tsc.`

#### 1.3 — Shared schemas, error taxonomy, backoff and cron primitives

**What:** TypeBox schemas for the public API/SDK contract, the `error_class` taxonomy, retry-delay computation, and a cron next-run helper.

**Design:**

```ts
// backoff.ts
type BackoffStrategy = 'fixed' | 'linear' | 'exponential' | 'custom';
interface BackoffConfig {
  strategy: BackoffStrategy;
  baseDelayMs: number;     // retry_delay_ms
  maxDelayMs: number;      // retry_max_delay_ms
  jitter: boolean;         // retry_jitter
}
// attempt is 1-based (the attempt that just failed)
function computeRetryDelay(cfg: BackoffConfig, attempt: number): number;
// exponential: min(maxDelay, baseDelay * 2^(attempt-1)); jitter -> uniform [0, delay]
```

```ts
// cron.ts — wraps `cron-parser`
function nextRun(cronExpr: string, timezone: string, after: Date): Date;
function isValidCron(cronExpr: string): boolean;
```

`errors.ts` defines an `error_class` taxonomy used everywhere a failure is recorded: `TimeoutError`, `HandlerError`, `ValidationError`, `RateLimitedError`, `DependencyError`, `CancelledError`, `UnknownError`. Each carries `{ class, message, stack?, retryable: boolean }`.

TypeBox schemas in `schemas/`: `EnqueueRequest`, `JobResponse`, `QueueConfig`, `ScheduleDefinition`, `WorkflowDefinition`, `WorkerRegistration`. These compile to JSON Schema 2020-12 and are the single source of truth for both Fastify route validation and SDK types.

**Testing:**
- `Unit: computeRetryDelay exponential, base=1000, attempt=3, no jitter → 4000.`
- `Unit: computeRetryDelay clamps to maxDelayMs.`
- `Unit: computeRetryDelay jitter=true → result in [0, deterministic-delay] (seeded RNG).`
- `Unit: nextRun("0 8 * * *", "America/New_York", 2026-05-26T12:00Z) → 2026-05-27T12:00Z (08:00 EDT).`
- `Unit: isValidCron("not a cron") → false.`
- `Unit: EnqueueRequest schema rejects payload exceeding declared type; accepts valid payload.`

---

## Phase 2: Core Queue Engine (Postgres backend)

### Purpose
Build the heart of the product: enqueue, claim (SKIP LOCKED), execute-result recording, retry scheduling, and dead-lettering — all against Postgres, exercised through a thin in-process test harness (no HTTP yet). After this phase a job can travel the full lifecycle `pending → active → completed` or `pending → active → retrying → ... → dead`.

### Tasks

#### 2.1 — Backend interface and Postgres implementation

**What:** A `Backend` interface abstracting the consumption hot path, with a Postgres SKIP LOCKED implementation.

**Design:**

```ts
interface ClaimedJob {
  id: string; tenantId: string; queueId: string; jobType: string;
  payload: unknown; attemptCount: number; maxRetries: number;
  traceId?: string; traceParent?: string; deadlineAt?: Date;
}
interface Backend {
  enqueue(job: NewJob): Promise<{ id: string; deduplicated: boolean }>;
  claim(queueId: string, workerId: string, limit: number): Promise<ClaimedJob[]>;
  ack(jobId: string, result: unknown): Promise<void>;        // -> completed
  nack(jobId: string, error: JobError): Promise<NackOutcome>; // -> retrying | dead
  extendDeadline(jobId: string, ms: number): Promise<void>;
}
type NackOutcome = { status: 'retrying'; nextRetryAt: Date } | { status: 'dead' };
```

The Postgres `claim` uses the SKIP LOCKED query from Suggestion 1 (UPDATE … WHERE id = (SELECT … FOR UPDATE SKIP LOCKED)), wrapped to claim up to `limit` rows in one transaction, incrementing `attempt_count`, setting `status='active'`, `worker_id`, `started_at`, and inserting a `job_attempts` row with `status='running'`. `enqueue` honours `idempotency_key`: on conflict it returns the existing job id with `deduplicated: true`.

`nack` reads the queue's backoff config, computes `next_retry_at` via `computeRetryDelay`, and either sets `status='retrying'` (if `attempt_count < max_retries` and the error is retryable) or `status='dead'`. It always closes the open `job_attempts` row with duration, `error_class`, `error_message`, `error_stack`.

**Testing:**
- `Integration (real PG): enqueue then claim → returns 1 ClaimedJob, status active, attempt_count 1, job_attempts row running.`
- `Integration: two concurrent claim() calls on a queue with 1 pending job → exactly one gets it, other gets [] (proves SKIP LOCKED).`
- `Integration: enqueue same idempotency_key twice → second returns deduplicated:true, same id, one row only.`
- `Integration: ack → status completed, result stored, attempt row completed with duration_ms.`
- `Integration: nack retryable, attempt 1 of 3 → status retrying, next_retry_at ≈ now+backoff.`
- `Integration: nack on final attempt → status dead, attempt row failed.`
- `Integration: nack non-retryable error (ValidationError) → status dead even on attempt 1.`

#### 2.2 — Retry promoter and lost-worker reaper

**What:** Two background loops: one promotes `retrying` jobs whose `next_retry_at` has passed back to `pending`; one detects workers whose heartbeat is stale and reclaims their in-flight jobs.

**Design:**
- `retry-promoter.ts` runs every `schedulerTickMs`: `UPDATE jobs SET status='pending' WHERE status='retrying' AND next_retry_at <= now()` (the "Promote retrying jobs" query from Suggestion 1).
- `reaper.ts` runs every `workerHeartbeatTimeoutMs/2`: marks workers `lost` where `last_heartbeat < now() - timeout`; for their `active` jobs, closes the open attempt as `timed_out` and runs the same nack logic (retry or dead). Both loops acquire a `pg_advisory_lock` keyed per-loop so only one control-plane replica runs each.

```ts
async function reapLostWorkers(deps): Promise<{ workersLost: number; jobsReclaimed: number }>;
```

**Testing:**
- `Integration: job in retrying with next_retry_at in the past → after one promoter tick, status pending.`
- `Integration: job in retrying with future next_retry_at → unchanged after tick.`
- `Integration: worker with last_heartbeat older than timeout + one active job → reaper marks worker lost, job becomes retrying (or dead if exhausted), attempt closed timed_out.`
- `Integration: two reaper instances, advisory lock held by first → second's reap is a no-op (returns 0).`

#### 2.3 — Domain service: queue and job lifecycle API (in-process)

**What:** A `JobService` and `QueueService` exposing the operations the HTTP layer and SDKs will call, with audit logging.

**Design:**

```ts
class QueueService {
  create(tenantId: string, cfg: QueueConfig): Promise<Queue>;
  update(queueId: string, patch: Partial<QueueConfig>): Promise<Queue>;
  pause(queueId: string): Promise<void>;
  resume(queueId: string): Promise<void>;
  get(queueId: string): Promise<Queue>;
}
class JobService {
  enqueue(tenantId: string, req: EnqueueRequest): Promise<JobResponse>; // validates payload vs queue.payload_schema
  get(jobId: string): Promise<JobResponse>;
  cancel(jobId: string, by: Actor): Promise<void>;
  replay(jobId: string, by: Actor): Promise<JobResponse>;  // dead -> new pending job linked via metadata
}
```

`enqueue` validates the payload against `queue.payload_schema` (JSON Schema 2020-12) if present, rejecting with `ValidationError`. Every mutating call writes an `audit_log` row (`actor_type`, `action`, `entity_type`, `entity_id`, `diff`). `replay` clones a dead job into a fresh `pending` job and records `job.replayed` in audit + metadata link to the original.

**Testing:**
- `Unit (mocked backend): enqueue with payload violating queue.payload_schema → ValidationError, no enqueue called.`
- `Integration: enqueue valid → JobResponse pending; audit_log has one job.enqueued row.`
- `Integration: cancel a pending job → status cancelled; claim no longer returns it.`
- `Integration: replay a dead job → new pending job with metadata.replayed_from = original id.`
- `Integration: pause queue then claim → returns [] (paused queues not consumed).`

---

## Phase 3: HTTP Management API + Auth (OpenAPI 3.1)

### Purpose
Expose the domain services over a Fastify HTTP API with API-key/JWT auth and an auto-generated OpenAPI 3.1 spec. This is the polyglot entry point — any language can enqueue and inspect jobs over HTTP — and the contract the SDKs and dashboard consume. After this phase the product is usable headlessly via curl.

### Tasks

#### 3.1 — Fastify app, auth, and error handling

**What:** The Fastify application with API-key and JWT authentication, rate-limit guard, and a consistent error envelope.

**Design:**
- `auth.ts`: a preHandler that resolves either `Authorization: Bearer <jwt>` (dashboard) or `Authorization: ApiKey <key>` (SDK/worker). API keys are looked up by `api_key_prefix` then verified against `api_key_hash` (argon2id). Resolves `request.actor = { tenantId, userId, role, scopes }`. Scopes follow `queues:write`, `jobs:write`, `jobs:claim`, `dlq:replay`, etc. (OWASP ASVS L2 access control).
- Error envelope: `{ error: { class, message, requestId } }` with HTTP status mapped from `error_class` (ValidationError→400, auth→401/403, not found→404, RateLimitedError→429).
- `@fastify/swagger` + TypeBox schemas emit OpenAPI 3.1 at `/openapi.json`; committed to `docs/openapi.yaml` via a build script.

**Testing:**
- `Integration: request with no auth header → 401, no domain call.`
- `Integration: valid API key, scope jobs:write, POST enqueue → 201.`
- `Integration: valid API key lacking dlq:replay, POST replay → 403.`
- `Integration: ValidationError from domain → 400 with error.class="ValidationError".`
- `Unit: generated OpenAPI document validates against the OAS 3.1 meta-schema.`

#### 3.2 — Resource routes

**What:** REST routes for queues, jobs, schedules, workers, and DLQ, each mapping to a domain method (one table ≈ one resource, per Suggestion 1's design intent).

**Design:** Endpoints (all under `/v1`):

| Method | Path | Body / Query | Maps to |
|--------|------|--------------|---------|
| POST | `/queues` | QueueConfig | QueueService.create |
| PATCH | `/queues/{id}` | Partial<QueueConfig> | QueueService.update |
| POST | `/queues/{id}/pause` | — | pause |
| POST | `/queues/{id}/resume` | — | resume |
| GET | `/queues` | ?tag= | list |
| POST | `/jobs` | EnqueueRequest | JobService.enqueue |
| GET | `/jobs/{id}` | — | JobService.get |
| POST | `/jobs/{id}/cancel` | — | cancel |
| GET | `/jobs` | ?queue=&status=&jobType=&limit=&cursor= | list (cursor pagination on created_at,id) |
| POST | `/queues/{id}/claim` | {workerId,limit} | Backend.claim |
| POST | `/jobs/{id}/ack` | {result} | Backend.ack |
| POST | `/jobs/{id}/nack` | {error} | Backend.nack |
| POST | `/jobs/{id}/heartbeat` | {progressPct?} | extendDeadline |
| GET | `/dlq` | ?queue= | dead jobs grouped by error_class |
| POST | `/dlq/replay` | {jobIds[] \| queueId+errorClass} | bulk replay |
| POST | `/dlq/discard` | {jobIds[]} | bulk discard |

List endpoints use keyset pagination (`WHERE (created_at,id) < (cursor)`), never OFFSET.

**Testing:**
- `Integration (real PG, in-memory Fastify inject): POST /jobs → 201 with job id; GET /jobs/{id} → that job.`
- `Integration: claim/ack round trip over HTTP → job completed.`
- `Integration: GET /jobs?status=dead&queue=emails → only dead emails jobs.`
- `Integration: POST /dlq/replay {queueId, errorClass:"TimeoutError"} → all matching dead jobs become pending; response count correct.`
- `Integration: pagination — enqueue 25 jobs, GET ?limit=10 thrice → 25 distinct ids, no overlap.`

#### 3.3 — Webhook dispatcher (CloudEvents)

**What:** Outbound lifecycle webhooks delivered as CloudEvents 1.0 envelopes, HMAC-signed.

**Design:**
On `job.dead`, `job.completed` (opt-in), `workflow.completed`, etc., enqueue an internal delivery to `tenants.webhook_url`. Body is a CloudEvents 1.0 JSON envelope: `{ specversion:"1.0", id, source:"bjq/<tenant-slug>", type:"com.bjq.job.dead", time, datacontenttype:"application/json", data:{...} }`. Signed with `X-BJQ-Signature: sha256=<hmac(webhook_secret, body)>`. Deliveries themselves go through the job queue (a reserved `__webhooks` queue) so they inherit retry/backoff/DLQ for free.

**Testing:**
- `Integration (mock HTTP receiver): dead job with tenant webhook configured → receiver gets a valid CloudEvents envelope (required attrs present).`
- `Integration: receiver returns 500 → delivery job retries per the __webhooks queue config.`
- `Unit: HMAC signature matches recomputed signature over the raw body.`
- `Integration: tenant without webhook_url → no delivery job enqueued.`

---

## Phase 4: Scheduling (Cron) + Rate Limiting

### Purpose
Add the two table-stakes features that protect downstream systems and automate recurring work: cron-style scheduling with overlap policies and deduplication, and per-queue rate limiting enforced at claim time. After this phase the queue can drive periodic work and throttle bursts.

### Tasks

#### 4.1 — Scheduler loop

**What:** A leader-elected loop that fires due `schedules` into jobs, honouring `overlap_policy` and timezone.

**Design:**
- Every `schedulerTickMs`, under a dedicated advisory lock: `SELECT * FROM schedules WHERE is_active AND next_run_at <= now()` (the `idx_schedules_next_run` partial index). For each due schedule, evaluate `overlap_policy`:
  - `skip`: if the schedule's `last_job_id` is still `active`/`pending`, skip and record `schedule.skipped`.
  - `allow`: always enqueue.
  - `cancel_running`: cancel the prior job, then enqueue.
  - `buffer_one`: enqueue at most one queued instance.
- Enqueue a job with `idempotency_key = "<schedule_id>:<fireTime ISO>"` so a crash mid-tick cannot double-fire (at-most-once per fire time — addresses the scheduled-accuracy challenge). Update `last_run_at`, `last_job_id`, `run_count`, and recompute `next_run_at` via `nextRun(cron, timezone, firedAt)`.

**Testing:**
- `Integration: schedule due now, overlap=skip, no prior active job → one job enqueued, next_run_at advanced.`
- `Integration: schedule due, overlap=skip, prior job still active → no enqueue, schedule.skipped audited.`
- `Integration: two schedulers running, advisory lock held → schedule fires exactly once.`
- `Integration: simulate two ticks for the same fire time → idempotency_key dedups to one job.`
- `Unit: next_run_at computed in the schedule's timezone, not server local.`

#### 4.2 — Per-queue rate limiting

**What:** Token-bucket rate limiting enforced when workers claim jobs.

**Design:**
`rate_limit_per_second` + `rate_limit_window_ms` on the queue. Implement a Postgres-backed sliding-window counter (or Redis `INCR`+`EXPIRE` when Redis backend active). At claim time, the backend reduces the requested `limit` to the number of tokens available in the window; if zero, returns `[]` and the worker backs off. Counters keyed `(queue_id, window_start)`.

```ts
function availableTokens(queueId: string, requested: number, now: Date): Promise<number>;
```

**Testing:**
- `Integration: queue rate_limit 5/s, 20 pending jobs, single worker claiming limit=10 → first claim ≤5, remainder next window.`
- `Integration: rate_limit null → claim returns full requested batch.`
- `Unit: token math — window with 3 already consumed of 5, request 4 → returns 2.`
- `Integration (Redis backend): same behaviour using INCR/EXPIRE.`

---

## Phase 5: Node SDK (producer + worker)

### Purpose
Ship the reference SDK so developers can enqueue and process jobs in idiomatic TypeScript, with OTel trace propagation across the enqueue/execute boundary. This proves the worker protocol that the Python SDK (Phase 8) must also satisfy. After this phase a real Node app can offload work end-to-end.

### Tasks

#### 5.1 — Producer client

**What:** A typed client wrapping the HTTP API for enqueue, status, and cancel.

**Design:**

```ts
const client = new BjqClient({ baseUrl, apiKey });
await client.enqueue('emails', {
  jobType: 'email.send',
  payload: { to, subject },
  priority?: number,
  delayMs?: number,            // -> scheduled_at
  idempotencyKey?: string,
  deadlineMs?: number,
});
await client.getJob(id);
await client.cancelJob(id);
```

On enqueue, the client injects current W3C Trace Context (`traceparent`) into the request so `jobs.trace_parent` is populated (OTel messaging semconv, standards.md).

**Testing:**
- `Integration (mock server): enqueue → POST /jobs with correct body and traceparent header.`
- `Unit: delayMs maps to scheduled_at = now+delay.`
- `Integration: server 429 → client surfaces RateLimitedError.`

#### 5.2 — Worker runtime

**What:** A polling worker that registers, claims, executes user handlers concurrently up to a limit, heartbeats, and acks/nacks.

**Design:**

```ts
const worker = new BjqWorker({ baseUrl, apiKey, queues: ['emails'], concurrency: 10 });
worker.register('email.send', async (job) => { /* return result */ });
await worker.start();
```

Lifecycle: `POST /workers` to register (hostname, pid, sdk_language='node', sdk_version, queues, concurrency); then a claim loop respecting `concurrency` (claims up to `concurrency - inFlight`); each job runs in a child OTel span linked via `traceParent`; on success `ack`, on throw `nack` with mapped `error_class`; long jobs call `job.heartbeat()`; `SIGTERM` triggers graceful drain (status `draining`, finish in-flight, then `stopped`). A heartbeat timer updates `workers.last_heartbeat`.

**Testing:**
- `Integration (real PG + in-process server): worker processes a successful job → completed, result stored.`
- `Integration: handler throws TimeoutError → job retried then dead per queue config.`
- `Integration: concurrency=2, 5 jobs → never more than 2 in flight (assert via handler counter).`
- `Integration: SIGTERM during processing → in-flight job completes, no new claims, worker stopped.`
- `Integration: worker span has parent = enqueue span (trace_id matches).`

---

## Phase 6: Web Dashboard + CLI

### Purpose
Deliver the unified observability surface — the README's "single pane of glass" — covering queue depth, throughput, error rates, DLQ inspection/replay, and worker health, plus a CLI for the same operations. After this phase operators have full visibility and manual control without writing code.

### Tasks

#### 6.1 — Dashboard SPA

**What:** A React SPA served by the control plane showing queues, jobs, DLQ, schedules, and workers.

**Design:**
Views: **Queues** (list from `rm_queue_dashboard`: depth, throughput, p95, paused toggle), **Queue detail** (recent jobs, charts), **DLQ** (grouped by `error_class` from `rm_dlq_triage` with row-level inspect + single/bulk replay + discard), **Schedules** (list, next run, pause/resume), **Workers** (fleet health, status, active jobs). TanStack Query polls every 2–5s. Login via JWT issued by `POST /auth/login`. shadcn/ui components; charts via Recharts.

**Testing:**
- `Playwright e2e: log in → Queues view lists seeded queues with correct pending counts.`
- `Playwright e2e: DLQ view → select a failure group → click Replay → group count drops, jobs return to pending (verified via API).`
- `Playwright e2e: pause a queue from UI → queue shows paused, API confirms is_paused.`
- `Component: QueueTable renders empty state when no queues.`

#### 6.2 — CLI

**What:** A `bjq` CLI for queue introspection, job inspection, and DLQ replay.

**Design:**

```
bjq queues ls
bjq queue inspect <name>
bjq jobs ls --queue emails --status dead
bjq job get <id>
bjq dlq ls --queue emails
bjq dlq replay --queue emails --error-class TimeoutError
bjq dlq replay --job <id>
bjq worker ls
```

Reads config from `BJQ_URL`/`BJQ_API_KEY` or `~/.bjq/config.json`. Output as table (default) or `--json`. Built with `commander` + `cli-table3`.

**Testing:**
- `Integration (mock server): bjq queues ls → table with seeded queues; --json → valid JSON array.`
- `Integration: bjq dlq replay --queue emails --error-class TimeoutError → calls POST /dlq/replay, prints replayed count.`
- `Unit: missing BJQ_API_KEY → exits non-zero with a clear message.`

---

## Phase 7: Observability — Read-Model Projector, Metrics, Tracing

### Purpose
Make the system measurable and alertable: a projector that maintains the dashboard/DLQ read models, a Prometheus `/metrics` endpoint, and complete OTel trace propagation. This phase turns raw tables into operational signal and underpins the AI features in Phase 9.

### Tasks

#### 7.1 — Read-model projector

**What:** A leader-elected loop that recomputes `rm_queue_dashboard` and `rm_dlq_triage` from the `jobs`/`job_attempts`/`workers` tables.

**Design:**
Every `projectorTickMs`, under an advisory lock, recompute per queue: counts by status, completed/failed in trailing 24h, throughput per minute, avg/p95 duration (from `job_attempts.duration_ms`), oldest pending, active worker count; upsert into `rm_queue_dashboard`. For DLQ: run the "DLQ inspection with failure grouping" query from Suggestion 1, upsert `rm_dlq_triage` rows keyed `(queue_id, error_class)` with `job_count`, `first_seen`, `last_seen`, and up to 5 `sample_job_ids`. Record progress in `projection_checkpoints`.

**Testing:**
- `Integration: seed 100 completed + 5 dead jobs → after one projector tick, rm_queue_dashboard counts match; rm_dlq_triage groups by error_class.`
- `Integration: p95_duration_ms computed correctly against a known duration set.`
- `Integration: two projectors, advisory lock → only one writes per tick.`

#### 7.2 — Prometheus metrics and OpenTelemetry tracing

**What:** A `/metrics` endpoint and end-to-end span propagation.

**Design:**
`prom-client` gauges/counters/histograms: `bjq_queue_pending{queue}`, `bjq_jobs_processed_total{queue,status}`, `bjq_job_duration_seconds` (histogram), `bjq_dlq_size{queue}`, `bjq_workers_active{queue}`. Tracing via `@opentelemetry/sdk-node` exports to OTLP endpoint; spans follow messaging semconv: enqueue span `messaging.operation=publish`, worker span `messaging.operation=process`, with `messaging.system="bjq"`, `messaging.destination=<queue>`, `messaging.message.id=<job id>`. `traceparent` flows job → attempt span.

**Testing:**
- `Integration: scrape /metrics after processing jobs → exposition format includes bjq_jobs_processed_total with correct labels.`
- `Integration (in-memory OTLP exporter): enqueue+process → two spans, child links to parent via trace_id, semconv attributes present.`
- `Unit: histogram buckets cover sub-ms to minutes.`

---

## Phase 8: Python SDK + Polyglot Validation

### Purpose
Deliver the second SDK to prove the polyglot promise and validate that the HTTP/worker protocol is language-agnostic. After this phase a Python worker and a Node worker can share the same queue.

### Tasks

#### 8.1 — Python producer and worker

**What:** A `bjq` PyPI package mirroring the Node SDK's producer and worker semantics.

**Design:**

```python
client = BjqClient(base_url, api_key)
client.enqueue("emails", job_type="email.send", payload={...}, idempotency_key=...)

worker = BjqWorker(base_url, api_key, queues=["emails"], concurrency=10)

@worker.handler("email.send")
def send_email(job): ...

worker.start()
```

`sdk_language='python'` on registration. Uses `httpx` for HTTP, `opentelemetry-sdk` for trace propagation (extracts/injects `traceparent`), `asyncio` worker loop. Maps Python exceptions to the shared `error_class` taxonomy.

**Testing:**
- `pytest integration (against real server in Docker): python worker processes a job enqueued by the Node SDK → completed.`
- `pytest: handler raising TimeoutError → job retried then dead.`
- `pytest: traceparent extracted so worker span links to enqueue trace_id.`

#### 8.2 — Cross-SDK conformance suite + AsyncAPI contract

**What:** A shared conformance test run against both SDKs, and an AsyncAPI 3.0 document for the worker channel contract.

**Design:**
A language-neutral test matrix (enqueue→claim→ack, retry→dead, heartbeat, graceful drain, idempotency dedup) executed against both SDKs in CI. Publish `docs/asyncapi.yaml` describing each queue as a channel with publish/subscribe operations and the job message schema (JSON Schema 2020-12), so any third-party worker can be written to spec.

**Testing:**
- `CI: Node-enqueued job processed by Python worker and vice versa → both complete.`
- `Unit: asyncapi.yaml validates against the AsyncAPI 3.0 meta-schema.`
- `Integration: conformance matrix green for both SDKs.`

---

## Phase 9: DAG Workflows

### Purpose
Add the primary differentiating feature: DAG-style flow producers for chained, fan-out, and fan-in pipelines (BullMQ Flows / Celery Canvas / Temporal-lite) without a separate orchestration engine. After this phase users can compose multi-step pipelines with conditional steps.

### Tasks

#### 9.1 — Workflow definition and topological execution

**What:** Define workflows as DAGs (`workflows` + `workflow_steps`), start runs (`workflow_runs`), and orchestrate step jobs as their dependencies complete.

**Design:**
A workflow has steps with `depends_on: UUID[]`. On `POST /workflows/{id}/runs`, create a `workflow_run` (`step_states` JSONB seeded all-pending) and enqueue steps whose `depends_on` is empty. When a step's job completes, an orchestrator hook evaluates downstream steps: a step is enqueued when all its `depends_on` steps are `completed` and its `condition` (e.g. `{field:"parent.result.valid",operator:"eq",value:true}`) passes; otherwise it is `skipped`. `payload_template` is rendered with `{{input.*}}` and `{{<step>.result.*}}` substitutions. Run completes when all steps reach a terminal state; output aggregates terminal-step results. Application-layer topological sort detects cycles at definition time and rejects them.

```ts
class WorkflowService {
  define(tenantId: string, def: WorkflowDefinition): Promise<Workflow>; // rejects cyclic DAG
  startRun(workflowId: string, input: unknown, by: Actor): Promise<WorkflowRun>;
  onStepJobTerminal(jobId: string): Promise<void>; // advances the run
}
```

**Testing:**
- `Unit: define with a cycle (A→B→A) → rejected with cycle error.`
- `Integration: linear A→B→C → B enqueues only after A completes; C after B.`
- `Integration: fan-out A→[B,C] then fan-in [B,C]→D → D enqueues only after both B and C complete.`
- `Integration: conditional step with condition false → step skipped, downstream-of-skipped handled per policy.`
- `Integration: step job fails terminally → run status failed, remaining steps not enqueued.`
- `Integration: payload_template renders {{input.order_id}} and {{validate.result.x}} correctly.`

---

## Phase 10: AI-Native Features

### Purpose
Deliver the AI augmentation that incumbents lack: DLQ triage with root-cause grouping and remediation suggestions, anomaly detection on per-job-type failure rates, and natural-language job search. These features are optional (`aiProvider=none` disables them) and read from the read models built in Phase 7.

### Tasks

#### 10.1 — AI provider abstraction and DLQ triage

**What:** An LLM provider interface and a DLQ-triage service that groups dead jobs by root cause and proposes remediation, persisted to `ai_suggestions` and `rm_dlq_triage.ai_root_cause`.

**Design:**

```ts
interface AiProvider { complete(req: { system: string; user: string; jsonSchema?: object }): Promise<unknown>; }
```

For each `rm_dlq_triage` group exceeding a threshold, send the error_class, sample error messages, and payload summaries to the provider with a structured-output schema:

```
System: You are an SRE assistant triaging dead-lettered background jobs. Group failures
by likely root cause and propose one concrete remediation. Respond as JSON: {cause, confidence, recommendation, suggested_config_change?}.
User: Queue=<name>, error_class=<X>, samples=[{message, payload_summary}...], queue_config=<retry/rate-limit>.
```

Result is written to `ai_suggestions` (`suggestion_type='dlq_triage'`, `confidence`, `model_version`, `status='pending'`) and surfaced in the dashboard DLQ view with accept/reject. Accepting a `suggested_config_change` (e.g. lower rate limit) applies it via QueueService and audits it.

**Testing:**
- `Integration (mocked AiProvider): DLQ group of TimeoutErrors → ai_suggestions row with structured cause/recommendation; rm_dlq_triage.ai_root_cause populated.`
- `Integration: aiProvider=none → triage is a no-op, no rows written.`
- `Unit: provider returns malformed JSON → suggestion not persisted, error logged.`
- `Integration: accept a suggested rate-limit change → queue updated, audit_log records ai actor.`

#### 10.2 — Anomaly detection and natural-language search

**What:** Failure-rate anomaly detection per job_type and an NL→filter search over job history.

**Design:**
- **Anomaly detection:** a periodic job computes rolling failure-rate per `job_type` (z-score vs trailing baseline); when a job_type's failure rate exceeds baseline by a configurable sigma, write `ai_suggestions` (`anomaly_detection`) and optionally fire a webhook. Pure statistics; the LLM only writes the human-readable summary.
- **NL search:** `POST /search` takes a query like "failed email jobs for user X in the last hour"; the LLM translates it into a safe, parameterised filter (`{jobType, status, metadataMatch, timeRange}`) validated against an allow-list of fields, then executed via the existing `/jobs` list query. The LLM never emits raw SQL.

**Testing:**
- `Unit: failure-rate z-score over a synthetic series flags the injected spike, ignores noise.`
- `Integration (mocked provider): NL "failed email jobs in the last hour" → structured filter {jobType:"email.*",status:"failed",timeRange:1h}; executed query returns the right jobs.`
- `Integration: NL query attempting a disallowed field → rejected before query execution (no injection).`
- `Integration: anomaly above threshold → ai_suggestions row + webhook (if configured).`

---

## Phase 11: Redis Backend + Hardening

### Purpose
Deliver the optional Redis hot-path backend (the README's multi-backend promise) and finalise production hardening: backpressure, payload-size enforcement, retention/partition management, and security review against OWASP ASVS L2. After this phase the product is production-ready in both `postgres` and `redis_postgres` modes.

### Tasks

#### 11.1 — Redis Streams backend

**What:** Implement the `Backend` interface against Redis Streams with consumer groups; Postgres remains the durable history store in `redis_postgres` mode.

**Design:**
Per queue, a Redis Stream (`XADD` on enqueue, `XREADGROUP` to claim, `XACK` on complete, `XCLAIM` to reclaim stale pending entries via `XPENDING`) — the at-least-once model from standards.md. Delayed/scheduled jobs use a sorted set keyed by `scheduled_at` polled into the stream. Rate limiting via `INCR`+`EXPIRE`. On terminal states, mirror the job to Postgres `jobs`/`job_attempts` so dashboard, DLQ, analytics, and AI features work identically across backends.

**Testing:**
- `Integration (real Redis via Testcontainers): enqueue→claim→ack round trip; XACK removes from pending.`
- `Integration: worker dies mid-job → XCLAIM reclaims the pending entry after idle threshold.`
- `Integration: backend conformance suite (same cases as Postgres backend) passes against Redis.`
- `Integration: redis_postgres mode → terminal jobs appear in Postgres jobs table for the dashboard.`

#### 11.2 — Backpressure, limits, retention, and security hardening

**What:** Enforce backpressure and payload limits, prune old data per retention, and pass an ASVS L2 review.

**Design:**
- **Backpressure:** reject enqueue with 429 when a queue's pending count exceeds `backpressure.max_pending` (configurable `reject`/`block` action) — prevents unbounded growth (research.md).
- **Payload limit:** reject payloads over `queues.max_payload_bytes`.
- **Retention:** a daily job drops `jobs`/`audit_log` partitions older than `tenants.retention_days` and pre-creates upcoming partitions.
- **Security:** TLS-only broker/DB connections, argon2id API-key hashing, JSON-Schema input validation on every payload, structured logging that redacts payloads flagged sensitive, scope checks on every route. Run a dependency audit (`pnpm audit`) and `/security-review` over the diff.

**Testing:**
- `Integration: enqueue beyond max_pending with action=reject → 429, job not created.`
- `Integration: payload over max_payload_bytes → 400 ValidationError.`
- `Integration: retention job → partitions older than retention_days dropped; recent data intact.`
- `Integration: API key stored only as argon2id hash; raw key never persisted or logged.`
- `Security: ASVS L2 checklist items (access control per route, TLS enforced, input validation) verified.`

---

## Phase Summary & Dependencies

```
Phase 1: Foundation (schema, shared types)        ─── required by everything
    │
Phase 2: Core Queue Engine (Postgres)             ─── requires 1
    │
Phase 3: HTTP Management API + Auth               ─── requires 2
    │
    ├── Phase 4: Scheduling + Rate Limiting        ─── requires 3
    ├── Phase 5: Node SDK                          ─── requires 3  (parallel with 4)
    │       │
    │   Phase 6: Dashboard + CLI                   ─── requires 3 (+5 for CLI ergonomics)
    │
    └── Phase 7: Observability (projector/metrics/tracing) ─── requires 3 (parallel with 4–6)
            │
        Phase 8: Python SDK + Polyglot             ─── requires 5 (protocol) + 7 (tracing)
            │
        Phase 9: DAG Workflows                     ─── requires 3 (engine) ; benefits from 7
            │
        Phase 10: AI Features                      ─── requires 7 (read models) + 9 (workflow signals)
            │
        Phase 11: Redis Backend + Hardening        ─── requires 2 (Backend iface) ; conformance reuses 5/8
```

**Parallelism opportunities:**
- After Phase 3: Phases 4, 5, and 7 can be developed concurrently by separate contributors.
- Phase 6 (dashboard/CLI) can start once Phase 3 routes exist and proceeds alongside 4/5/7.
- Phase 11.1 (Redis backend) depends only on the Phase 2 `Backend` interface and can be built in parallel with Phases 6–10, then validated against the Phase 8 conformance suite.

---

## Definition of Done (per phase)

A phase is complete only when all of the following hold:

1. All tasks in the phase are implemented.
2. All unit and integration tests pass (`pnpm test`; `pytest` for the Python SDK).
3. Integration tests that require Postgres/Redis pass against Testcontainers in CI.
4. ESLint + Prettier pass with no errors; `tsc --noEmit` is clean (Ruff + mypy clean for Python).
5. `docker compose up` builds and starts the control plane, Postgres, Redis, and OTel Collector without error.
6. The phase's headline capability works end-to-end (demonstrated via an integration or Playwright test, or a documented curl/CLI sequence).
7. New configuration options are documented in `config.ts` defaults and the README env table.
8. New HTTP endpoints appear in the regenerated `docs/openapi.yaml`, which validates against the OAS 3.1 meta-schema.
9. New database changes ship as reversible `node-pg-migrate` migrations, and Kysely types are regenerated.
10. New worker-facing behaviour is reflected in `docs/asyncapi.yaml` (from Phase 8 onward).
```
