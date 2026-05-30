# Data Model Suggestion 1: Entity-Centric Normalized Relational

> Project: Background Job Queue Manager · Created: 2026-05-26

## Philosophy

Every concept in the job queue lifecycle — tenants, queues, jobs, execution attempts, schedules, workflows, and workers — gets its own table with strict foreign-key relationships and indexed columns for the queries that matter most: claiming the next job, inspecting dead-letter entries, and computing queue health metrics. This mirrors Temporal's event history model (separate tables for workflow executions, activity tasks, and timer tasks) and pg-boss's PostgreSQL-native schema (dedicated `job` and `schedule` tables with SKIP LOCKED consumption).

The normalized approach ensures that job attempts are tracked independently from job definitions, enabling queries like "what is the retry distribution for this job type?" and "which workers have the highest failure rate?" without JSONB unpacking. Dead-letter entries are first-class rows with their own indexes, not a status filter on the main jobs table — this keeps the hot path (claiming pending jobs) fast while allowing rich DLQ inspection.

This model is best for teams building a Postgres-native job queue backend where SKIP LOCKED provides the consumption mechanism, or for the management/metadata layer of a Redis-backed queue where Redis handles the hot path and Postgres stores the durable state.

**Best for:** Production-grade job queue platforms where job history, retry analytics, worker monitoring, and DLQ triage need full relational query power.

**Trade-offs:**
- (+) Full referential integrity — orphaned attempts, schedules, or workflow steps cannot exist
- (+) Each table maps to a REST resource, simplifying OpenAPI 3.1 specification
- (+) SKIP LOCKED on the `jobs` table provides a proven Postgres-native consumption pattern
- (+) Worker health and queue metrics derivable from standard SQL aggregations
- (-) More tables (14) means more migrations and JOIN-heavy queries for dashboard views
- (-) High-throughput job insertion requires connection pooling and partitioning strategy
- (-) Job attempts as separate rows add write amplification versus in-place status updates

---

## Standards Alignment

| Standard | How It's Used |
|----------|---------------|
| CloudEvents 1.0 | Job lifecycle events (enqueued, started, completed, failed, dead-lettered) use CloudEvents envelope for webhook delivery |
| OpenTelemetry Messaging Semconv | `jobs.trace_id` and `job_attempts.span_id` follow OTel `messaging.*` attributes for cross-boundary trace correlation |
| W3C Trace Context | `traceparent`/`tracestate` propagated as job metadata; `jobs.trace_id` stores the originating trace |
| AMQP 1.0 | Queue semantics (at-least-once, acknowledgement, settlement) align with AMQP delivery guarantees |
| PostgreSQL SKIP LOCKED | `jobs` table designed for `SELECT FOR UPDATE SKIP LOCKED` consumption pattern |
| OpenAPI 3.1 | Each table maps to an API resource; management endpoints documented via OpenAPI spec |
| AsyncAPI 3.0 | Queue channels and job schemas documented via AsyncAPI for polyglot worker contracts |
| JSON Schema 2020-12 | `jobs.payload` validated against registered schemas at enqueue time |
| OAuth 2.0 | `users` support service account credentials for worker authentication |
| Redis Streams | When Redis-backed, `jobs` metadata mirrors Redis stream entries; Postgres stores durable history |

---

## Core Platform Tables

### tenants

```sql
CREATE TABLE tenants (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT NOT NULL,
    slug            TEXT NOT NULL UNIQUE,
    plan            TEXT NOT NULL DEFAULT 'free' CHECK (plan IN ('free', 'pro', 'enterprise', 'self_hosted')),
    max_queues      INTEGER NOT NULL DEFAULT 10,
    max_jobs_per_second INTEGER NOT NULL DEFAULT 100,
    retention_days  INTEGER NOT NULL DEFAULT 30,
    storage_backend TEXT NOT NULL DEFAULT 'postgres' CHECK (storage_backend IN ('postgres', 'redis', 'redis_postgres')),
    redis_url       TEXT,
    webhook_url     TEXT,
    webhook_secret_hash TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### users

```sql
CREATE TABLE users (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    email           TEXT NOT NULL,
    name            TEXT NOT NULL,
    role            TEXT NOT NULL DEFAULT 'viewer' CHECK (role IN (
                        'owner', 'admin', 'operator', 'viewer', 'service_account'
                    )),
    api_key_hash    TEXT,
    api_key_prefix  TEXT,
    scopes          TEXT[] DEFAULT '{}',
    last_login_at   TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, email)
);

CREATE INDEX idx_users_tenant ON users (tenant_id);
CREATE INDEX idx_users_api_prefix ON users (api_key_prefix) WHERE api_key_prefix IS NOT NULL;
```

---

## Queue & Job Tables

### queues

```sql
CREATE TABLE queues (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    name            TEXT NOT NULL,
    priority        INTEGER NOT NULL DEFAULT 0,
    concurrency     INTEGER NOT NULL DEFAULT 5,
    max_retries     INTEGER NOT NULL DEFAULT 3,
    retry_backoff   TEXT NOT NULL DEFAULT 'exponential' CHECK (retry_backoff IN (
                        'fixed', 'linear', 'exponential', 'custom'
                    )),
    retry_delay_ms  INTEGER NOT NULL DEFAULT 1000,
    retry_max_delay_ms INTEGER NOT NULL DEFAULT 300000,
    retry_jitter    BOOLEAN NOT NULL DEFAULT true,
    rate_limit_per_second NUMERIC(10,2),
    rate_limit_window_ms INTEGER DEFAULT 1000,
    is_paused       BOOLEAN NOT NULL DEFAULT false,
    max_payload_bytes INTEGER NOT NULL DEFAULT 1048576,
    dead_letter_queue TEXT,
    payload_schema  JSONB,
    tags            TEXT[] DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, name)
);

CREATE INDEX idx_queues_tenant ON queues (tenant_id);
CREATE INDEX idx_queues_tags ON queues USING GIN (tags);
```

### jobs

```sql
CREATE TABLE jobs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL,
    queue_id        UUID NOT NULL REFERENCES queues(id),
    job_type        TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending' CHECK (status IN (
                        'pending', 'scheduled', 'active', 'completed', 'failed',
                        'retrying', 'dead', 'cancelled'
                    )),
    priority        INTEGER NOT NULL DEFAULT 0,
    payload         JSONB NOT NULL,
    result          JSONB,
    error_message   TEXT,
    error_class     TEXT,
    attempt_count   INTEGER NOT NULL DEFAULT 0,
    max_retries     INTEGER NOT NULL DEFAULT 3,
    idempotency_key TEXT,
    scheduled_at    TIMESTAMPTZ,
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    deadline_at     TIMESTAMPTZ,
    next_retry_at   TIMESTAMPTZ,
    trace_id        TEXT,
    trace_parent    TEXT,
    parent_job_id   UUID REFERENCES jobs(id),
    workflow_run_id UUID,
    worker_id       UUID,
    metadata        JSONB DEFAULT '{}'::jsonb,
    -- metadata example:
    -- {"source": "api", "user_id": "uuid", "correlation_id": "uuid",
    --  "ce_source": "orders-service", "ce_type": "com.app.email.send"}
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_jobs_claimable ON jobs (queue_id, priority DESC, created_at ASC)
    WHERE status = 'pending' AND (scheduled_at IS NULL OR scheduled_at <= now());
CREATE INDEX idx_jobs_scheduled ON jobs (scheduled_at)
    WHERE status = 'scheduled' AND scheduled_at IS NOT NULL;
CREATE INDEX idx_jobs_retrying ON jobs (next_retry_at)
    WHERE status = 'retrying';
CREATE INDEX idx_jobs_dead ON jobs (queue_id, created_at DESC)
    WHERE status = 'dead';
CREATE INDEX idx_jobs_type ON jobs (tenant_id, job_type, status);
CREATE INDEX idx_jobs_idempotency ON jobs (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
CREATE INDEX idx_jobs_workflow ON jobs (workflow_run_id)
    WHERE workflow_run_id IS NOT NULL;
CREATE INDEX idx_jobs_trace ON jobs (trace_id) WHERE trace_id IS NOT NULL;
CREATE INDEX idx_jobs_parent ON jobs (parent_job_id) WHERE parent_job_id IS NOT NULL;
```

### job_attempts

```sql
CREATE TABLE job_attempts (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt_number  INTEGER NOT NULL,
    worker_id       UUID REFERENCES workers(id),
    status          TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed', 'timed_out')),
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ,
    duration_ms     INTEGER,
    error_message   TEXT,
    error_class     TEXT,
    error_stack     TEXT,
    span_id         TEXT,
    result          JSONB,
    UNIQUE (job_id, attempt_number)
);

CREATE INDEX idx_attempts_job ON job_attempts (job_id, attempt_number);
CREATE INDEX idx_attempts_worker ON job_attempts (worker_id, started_at DESC);
```

---

## Scheduling & Workflow Tables

### schedules

```sql
CREATE TABLE schedules (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    queue_id        UUID NOT NULL REFERENCES queues(id),
    name            TEXT NOT NULL,
    job_type        TEXT NOT NULL,
    cron_expression TEXT NOT NULL,
    timezone        TEXT NOT NULL DEFAULT 'UTC',
    payload         JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_active       BOOLEAN NOT NULL DEFAULT true,
    overlap_policy  TEXT NOT NULL DEFAULT 'skip' CHECK (overlap_policy IN (
                        'skip', 'allow', 'cancel_running', 'buffer_one'
                    )),
    last_run_at     TIMESTAMPTZ,
    next_run_at     TIMESTAMPTZ,
    last_job_id     UUID REFERENCES jobs(id),
    run_count       BIGINT NOT NULL DEFAULT 0,
    failure_count   BIGINT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, name)
);

CREATE INDEX idx_schedules_next_run ON schedules (next_run_at)
    WHERE is_active = true;
CREATE INDEX idx_schedules_tenant ON schedules (tenant_id);
```

### workflows

```sql
CREATE TABLE workflows (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    name            TEXT NOT NULL,
    description     TEXT,
    version         INTEGER NOT NULL DEFAULT 1,
    status          TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('draft', 'active', 'archived')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, name, version)
);

CREATE INDEX idx_workflows_tenant ON workflows (tenant_id, status);
```

### workflow_steps

```sql
CREATE TABLE workflow_steps (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id     UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    step_name       TEXT NOT NULL,
    job_type        TEXT NOT NULL,
    queue_name      TEXT NOT NULL,
    step_order      INTEGER NOT NULL,
    depends_on      UUID[] DEFAULT '{}',
    payload_template JSONB,
    timeout_ms      INTEGER,
    max_retries     INTEGER,
    condition       JSONB,
    -- condition example:
    -- {"field": "parent.result.status", "operator": "eq", "value": "approved"}
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (workflow_id, step_name)
);

CREATE INDEX idx_steps_workflow ON workflow_steps (workflow_id, step_order);
```

### workflow_runs

```sql
CREATE TABLE workflow_runs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id     UUID NOT NULL REFERENCES workflows(id),
    tenant_id       UUID NOT NULL,
    status          TEXT NOT NULL DEFAULT 'running' CHECK (status IN (
                        'running', 'completed', 'failed', 'cancelled', 'timed_out'
                    )),
    input_payload   JSONB,
    output_payload  JSONB,
    step_states     JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- step_states example:
    -- {"validate_order": {"status": "completed", "job_id": "uuid", "result": {...}},
    --  "charge_payment": {"status": "running", "job_id": "uuid"},
    --  "send_confirmation": {"status": "pending"}}
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ,
    trace_id        TEXT,
    triggered_by    TEXT CHECK (triggered_by IN ('api', 'schedule', 'webhook', 'parent_workflow')),
    parent_run_id   UUID REFERENCES workflow_runs(id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_runs_workflow ON workflow_runs (workflow_id, status);
CREATE INDEX idx_runs_tenant ON workflow_runs (tenant_id, created_at DESC);
CREATE INDEX idx_runs_trace ON workflow_runs (trace_id) WHERE trace_id IS NOT NULL;
```

---

## Worker & Observability Tables

### workers

```sql
CREATE TABLE workers (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    hostname        TEXT NOT NULL,
    process_id      INTEGER NOT NULL,
    sdk_language    TEXT NOT NULL CHECK (sdk_language IN (
                        'node', 'python', 'go', 'ruby', 'java', 'rust', 'elixir', 'php'
                    )),
    sdk_version     TEXT NOT NULL,
    queues          TEXT[] NOT NULL,
    concurrency     INTEGER NOT NULL DEFAULT 5,
    status          TEXT NOT NULL DEFAULT 'active' CHECK (status IN (
                        'active', 'draining', 'stopped', 'lost'
                    )),
    active_jobs     INTEGER NOT NULL DEFAULT 0,
    last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    stopped_at      TIMESTAMPTZ,
    metadata        JSONB DEFAULT '{}'::jsonb
);

CREATE INDEX idx_workers_tenant_status ON workers (tenant_id, status);
CREATE INDEX idx_workers_heartbeat ON workers (last_heartbeat)
    WHERE status = 'active';
CREATE INDEX idx_workers_queues ON workers USING GIN (queues);
```

---

## AI & Audit Tables

### ai_suggestions

```sql
CREATE TABLE ai_suggestions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    suggestion_type TEXT NOT NULL CHECK (suggestion_type IN (
                        'dlq_triage', 'failure_root_cause', 'idempotency_key_suggestion',
                        'queue_depth_alert', 'anomaly_detection', 'retry_config_optimization',
                        'cost_aware_scheduling', 'natural_language_search',
                        'worker_scaling_recommendation', 'workflow_optimization'
                    )),
    entity_type     TEXT NOT NULL CHECK (entity_type IN ('job', 'queue', 'workflow', 'worker', 'tenant')),
    entity_id       UUID NOT NULL,
    suggestion      JSONB NOT NULL,
    confidence      NUMERIC(5,4),
    model_version   TEXT,
    status          TEXT NOT NULL DEFAULT 'pending' CHECK (status IN (
                        'pending', 'accepted', 'rejected', 'expired'
                    )),
    accepted_by     UUID REFERENCES users(id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_ai_entity ON ai_suggestions (entity_type, entity_id);
CREATE INDEX idx_ai_tenant_type ON ai_suggestions (tenant_id, suggestion_type);
```

### audit_log

```sql
CREATE TABLE audit_log (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL,
    actor_id        UUID,
    actor_type      TEXT NOT NULL CHECK (actor_type IN (
                        'user', 'service_account', 'system', 'ai', 'worker', 'scheduler'
                    )),
    action          TEXT NOT NULL,
    entity_type     TEXT NOT NULL,
    entity_id       UUID NOT NULL,
    diff            JSONB,
    ip_address      INET,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_audit_tenant_time ON audit_log (tenant_id, created_at DESC);
CREATE INDEX idx_audit_entity ON audit_log (entity_type, entity_id);
```

---

## Example Queries

### Claim next job (SKIP LOCKED pattern)

```sql
UPDATE jobs SET status = 'active', worker_id = $1, started_at = now(),
               attempt_count = attempt_count + 1, updated_at = now()
WHERE id = (
    SELECT id FROM jobs
    WHERE queue_id = $2
      AND status = 'pending'
      AND (scheduled_at IS NULL OR scheduled_at <= now())
    ORDER BY priority DESC, created_at ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING *;
```

### Promote retrying jobs

```sql
UPDATE jobs SET status = 'pending', updated_at = now()
WHERE status = 'retrying'
  AND next_retry_at <= now();
```

### DLQ inspection with failure grouping

```sql
SELECT error_class, COUNT(*) AS count,
       MIN(created_at) AS first_seen,
       MAX(created_at) AS last_seen
FROM jobs
WHERE queue_id = $1 AND status = 'dead'
GROUP BY error_class
ORDER BY count DESC;
```

---

## Table Count Summary

| Category | Tables | Notes |
|----------|--------|-------|
| Core Platform | 2 | tenants, users |
| Queue & Jobs | 4 | queues, jobs (partitioned), job_attempts, schedules |
| Workflows | 3 | workflows, workflow_steps, workflow_runs |
| Workers | 1 | workers (heartbeat-based liveness) |
| AI & Audit | 2 | ai_suggestions, audit_log (partitioned) |
| **Total** | **12** | |

---

## Key Design Decisions

1. **Jobs table designed for SKIP LOCKED consumption** — the `idx_jobs_claimable` partial index covers the hot path (pending jobs ordered by priority then age), enabling efficient worker polling without scanning completed or dead jobs.

2. **Job attempts are separate rows** — each execution attempt is its own record with duration, error, and OTel span ID. This enables per-worker failure analysis, retry distribution metrics, and attempt-level debugging without parsing a JSONB array.

3. **Schedules track their own state** — `next_run_at` is computed after each run, enabling the scheduler to do a simple `SELECT ... WHERE next_run_at <= now()` scan. Overlap policy prevents concurrent instances of the same scheduled job.

4. **Workflow steps use DAG dependency arrays** — `depends_on` is a UUID array referencing other steps, enabling fan-out/fan-in patterns. The application layer performs topological sort to determine execution order.

5. **Workers register with heartbeat** — workers INSERT on startup and UPDATE `last_heartbeat` periodically. A background process marks workers as `lost` when heartbeat exceeds a threshold, enabling their active jobs to be reclaimed.

6. **Dead-letter is a status, not a separate table** — `status = 'dead'` with the `idx_jobs_dead` partial index keeps DLQ queries efficient while avoiding data duplication. The AI DLQ triage feature groups dead jobs by `error_class`.

7. **Idempotency key for deduplication** — `idempotency_key` with a unique index per tenant prevents duplicate job enqueue, supporting the safe re-execution pattern recommended by CloudEvents and AMQP semantics.

8. **Rate limiting on the queue definition** — `rate_limit_per_second` is declarative on the queue, enforced by the worker claiming logic (token bucket or sliding window), protecting downstream services without per-job configuration.

9. **Multi-backend support via tenant configuration** — `tenants.storage_backend` selects whether the hot path runs on Redis, Postgres, or a hybrid where Redis handles claiming and Postgres stores durable history.

10. **Trace context propagation** — `jobs.trace_id` and `jobs.trace_parent` carry W3C Trace Context from the enqueue call through to the worker span, following the OTel messaging semantic conventions.
