# Data Model Suggestion 2: Hybrid Relational + JSONB

> Project: Background Job Queue Manager · Created: 2026-05-26

## Philosophy

This model collapses the job queue domain into fewer tables by embedding variable-structure data — retry history, workflow step states, worker metadata, and rate limit configurations — into JSONB columns on their parent entities. The relational backbone handles the hot path (job claiming via SKIP LOCKED) and high-cardinality queries (queue depth, DLQ inspection), while JSONB handles the parts that vary by job type, retry strategy, and workflow topology.

This mirrors BullMQ's internal Redis data model where a single job hash contains all state (attempts, stack traces, return values, parent references) rather than normalising across multiple Redis keys. It also reflects how Celery stores task results as serialised blobs — the structure varies by task type and result backend.

The hybrid approach is well-suited for job queues because job payloads and error contexts are inherently schema-flexible (an email job carries different data than a report generation job), retry configurations vary widely between job types, and workflow step states change shape as steps complete. Embedding these in JSONB avoids a proliferation of type-specific columns.

**Best for:** Rapid development of a job queue platform where the job record is the central document, development velocity matters, and the team wants Postgres-native simplicity without separate tables for every sub-entity.

**Trade-offs:**
- (+) 6 tables instead of 12 — simpler migrations, fewer JOINs, faster development
- (+) Job record is self-contained — single SELECT returns full job state with all attempts
- (+) Adding new job types or retry strategies requires no schema migration
- (+) Queue config and workflow topology are single-document reads
- (-) No foreign-key enforcement between embedded entities (attempts, steps)
- (-) Retry analytics require JSONB array unpacking (slower than indexed relational columns)
- (-) Schema validation for job payloads must happen at the application layer
- (-) Workflow step dependency resolution requires application-layer graph traversal on JSONB

---

## Standards Alignment

| Standard | How It's Used |
|----------|---------------|
| CloudEvents 1.0 | `jobs.metadata` includes ce_ fields for event-compatible webhook delivery |
| OpenTelemetry Messaging Semconv | `jobs.trace_id` and per-attempt `span_id` in `attempts_json` follow OTel messaging attributes |
| W3C Trace Context | `trace_parent` stored in job metadata for cross-boundary propagation |
| PostgreSQL SKIP LOCKED | `jobs` table designed for SKIP LOCKED consumption on the `status`/`priority` index |
| JSON Schema 2020-12 | `queues.payload_schema` stores JSON Schema for enqueue-time validation |
| AsyncAPI 3.0 | Queue definitions exportable as AsyncAPI channel documents from `queues` table |
| OAuth 2.0 | Service account credentials in `tenants.users_json` for worker authentication |
| Redis Streams | When Redis-backed, `jobs` metadata mirrors stream entries; Postgres stores durable state |

---

## Tables

### tenants

```sql
CREATE TABLE tenants (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT NOT NULL,
    slug            TEXT NOT NULL UNIQUE,
    plan            TEXT NOT NULL DEFAULT 'free' CHECK (plan IN ('free', 'pro', 'enterprise', 'self_hosted')),
    storage_backend TEXT NOT NULL DEFAULT 'postgres' CHECK (storage_backend IN ('postgres', 'redis', 'redis_postgres')),

    users_json      JSONB NOT NULL DEFAULT '[]'::jsonb,
    -- users_json example:
    -- [{"id": "uuid", "email": "alice@co.com", "name": "Alice", "role": "admin",
    --   "api_key_prefix": "sk_", "scopes": ["queues:write", "jobs:write"]},
    --  {"id": "uuid", "email": "worker-pool@co.com", "name": "Worker Pool",
    --   "role": "service_account", "api_key_prefix": "wk_", "scopes": ["jobs:claim"]}]

    config_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- config_json example:
    -- {"max_queues": 25, "max_jobs_per_second": 500,
    --  "retention_days": 30, "max_payload_bytes": 1048576,
    --  "redis_url": "redis://...", "redis_tls": true,
    --  "webhook": {"url": "https://...", "secret_hash": "sha256...",
    --    "events": ["job.dead", "workflow.completed"]}}

    workers_json    JSONB NOT NULL DEFAULT '[]'::jsonb,
    -- workers_json example:
    -- [{"id": "uuid", "hostname": "worker-01", "pid": 12345,
    --   "sdk_language": "python", "sdk_version": "1.2.0",
    --   "queues": ["emails", "reports"], "concurrency": 10,
    --   "status": "active", "active_jobs": 3,
    --   "last_heartbeat": "2026-05-26T10:30:00Z",
    --   "started_at": "2026-05-26T08:00:00Z"}]

    integrations_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- integrations_json example:
    -- {"slack": {"webhook_url": "https://...", "channel": "#ops"},
    --  "pagerduty": {"routing_key": "..."},
    --  "prometheus": {"push_gateway_url": "https://..."},
    --  "otel": {"collector_endpoint": "https://...", "service_name": "job-queue"}}

    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### queues

```sql
CREATE TABLE queues (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    name            TEXT NOT NULL,
    priority        INTEGER NOT NULL DEFAULT 0,
    is_paused       BOOLEAN NOT NULL DEFAULT false,
    tags            TEXT[] DEFAULT '{}',

    config_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- config_json example:
    -- {"concurrency": 10, "max_retries": 5,
    --  "retry_backoff": "exponential", "retry_delay_ms": 1000,
    --  "retry_max_delay_ms": 300000, "retry_jitter": true,
    --  "rate_limit": {"per_second": 50, "window_ms": 1000},
    --  "dead_letter_queue": "emails-dlq",
    --  "max_payload_bytes": 524288,
    --  "backpressure": {"max_pending": 10000, "action": "reject"}}

    payload_schema  JSONB,
    -- payload_schema example (JSON Schema 2020-12):
    -- {"$schema": "https://json-schema.org/draft/2020-12/schema",
    --  "type": "object", "required": ["to", "subject"],
    --  "properties": {"to": {"type": "string", "format": "email"},
    --    "subject": {"type": "string"}, "body": {"type": "string"}}}

    schedules_json  JSONB NOT NULL DEFAULT '[]'::jsonb,
    -- schedules_json example:
    -- [{"id": "uuid", "name": "daily-digest", "job_type": "email.digest",
    --   "cron": "0 8 * * *", "timezone": "America/New_York",
    --   "payload": {"template": "daily_digest"},
    --   "overlap_policy": "skip", "is_active": true,
    --   "last_run_at": "2026-05-26T08:00:00Z",
    --   "next_run_at": "2026-05-27T08:00:00Z",
    --   "run_count": 142, "failure_count": 2}]

    stats_json      JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- stats_json example (rolling window):
    -- {"pending": 234, "active": 8, "completed_24h": 12450,
    --  "failed_24h": 23, "dead_24h": 2,
    --  "throughput_per_minute": 8.6,
    --  "avg_duration_ms": 1250, "p95_duration_ms": 4200,
    --  "last_updated_at": "2026-05-26T10:30:00Z"}

    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, name)
);

CREATE INDEX idx_queues_tenant ON queues (tenant_id);
CREATE INDEX idx_queues_tags ON queues USING GIN (tags);
CREATE INDEX idx_queues_schedules ON queues USING GIN (schedules_json);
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
    idempotency_key TEXT,

    attempts_json   JSONB NOT NULL DEFAULT '[]'::jsonb,
    -- attempts_json example:
    -- [{"attempt": 1, "worker_id": "uuid", "started_at": "2026-05-26T10:00:00Z",
    --   "completed_at": "2026-05-26T10:00:02Z", "duration_ms": 2100,
    --   "status": "failed", "error_class": "TimeoutError",
    --   "error_message": "SMTP connection timed out", "span_id": "abc123"},
    --  {"attempt": 2, "worker_id": "uuid", "started_at": "2026-05-26T10:01:05Z",
    --   "completed_at": "2026-05-26T10:01:06Z", "duration_ms": 850,
    --   "status": "completed", "result": {"message_id": "msg_123"}, "span_id": "def456"}]

    retry_config    JSONB,
    -- retry_config example (overrides queue default):
    -- {"max_retries": 5, "backoff": "exponential",
    --  "delay_ms": 2000, "max_delay_ms": 600000, "jitter": true}

    workflow_json   JSONB,
    -- workflow_json example (when part of a workflow):
    -- {"workflow_id": "uuid", "run_id": "uuid", "step_name": "charge_payment",
    --  "depends_on": ["validate_order"], "parent_job_id": "uuid"}

    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- metadata example:
    -- {"source": "orders-api", "user_id": "uuid", "correlation_id": "uuid",
    --  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
    --  "trace_parent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    --  "ce_source": "orders-service", "ce_type": "com.app.payment.charge"}

    scheduled_at    TIMESTAMPTZ,
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    deadline_at     TIMESTAMPTZ,
    next_retry_at   TIMESTAMPTZ,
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
CREATE INDEX idx_jobs_type_status ON jobs (tenant_id, job_type, status);
CREATE INDEX idx_jobs_idempotency ON jobs (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
CREATE INDEX idx_jobs_workflow ON jobs (tenant_id, (workflow_json->>'run_id'))
    WHERE workflow_json IS NOT NULL;
CREATE INDEX idx_jobs_metadata ON jobs USING GIN (metadata);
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

    steps_json      JSONB NOT NULL DEFAULT '[]'::jsonb,
    -- steps_json example:
    -- [{"name": "validate_order", "job_type": "order.validate",
    --   "queue": "orders", "order": 0, "depends_on": [],
    --   "payload_template": {"order_id": "{{input.order_id}}"},
    --   "timeout_ms": 30000, "max_retries": 2},
    --  {"name": "charge_payment", "job_type": "payment.charge",
    --   "queue": "payments", "order": 1,
    --   "depends_on": ["validate_order"],
    --   "condition": {"field": "validate_order.result.valid", "operator": "eq", "value": true},
    --   "payload_template": {"amount": "{{input.amount}}", "method": "{{input.payment_method}}"},
    --   "timeout_ms": 60000, "max_retries": 3},
    --  {"name": "send_confirmation", "job_type": "email.send",
    --   "queue": "emails", "order": 2,
    --   "depends_on": ["charge_payment"],
    --   "payload_template": {"to": "{{input.email}}", "template": "order_confirmation"}}]

    runs_json       JSONB NOT NULL DEFAULT '[]'::jsonb,
    -- runs_json stores recent runs (last N); historical runs queryable from jobs table
    -- [{"run_id": "uuid", "status": "completed",
    --   "started_at": "2026-05-26T10:00:00Z",
    --   "completed_at": "2026-05-26T10:02:30Z",
    --   "step_states": {
    --     "validate_order": {"status": "completed", "job_id": "uuid"},
    --     "charge_payment": {"status": "completed", "job_id": "uuid"},
    --     "send_confirmation": {"status": "completed", "job_id": "uuid"}
    --   },
    --   "triggered_by": "api", "trace_id": "..."}]

    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, name, version)
);

CREATE INDEX idx_workflows_tenant ON workflows (tenant_id, status);
```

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
    entity_type     TEXT NOT NULL CHECK (entity_type IN ('job', 'queue', 'workflow', 'tenant')),
    entity_id       UUID NOT NULL,
    suggestion      JSONB NOT NULL,
    confidence      NUMERIC(5,4),
    model_version   TEXT,
    status          TEXT NOT NULL DEFAULT 'pending' CHECK (status IN (
                        'pending', 'accepted', 'rejected', 'expired'
                    )),
    accepted_by     UUID,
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

### Claim next job (same SKIP LOCKED pattern — relational columns on hot path)

```sql
UPDATE jobs SET status = 'active', started_at = now(), updated_at = now()
WHERE id = (
    SELECT id FROM jobs
    WHERE queue_id = $1
      AND status = 'pending'
      AND (scheduled_at IS NULL OR scheduled_at <= now())
    ORDER BY priority DESC, created_at ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING *;
```

### Record attempt completion (append to JSONB array)

```sql
UPDATE jobs
SET attempts_json = attempts_json || $2::jsonb,
    status = CASE WHEN ($2::jsonb->>'status') = 'completed' THEN 'completed'
                  WHEN jsonb_array_length(attempts_json) + 1 >= max_retries THEN 'dead'
                  ELSE 'retrying' END,
    completed_at = CASE WHEN ($2::jsonb->>'status') = 'completed' THEN now() ELSE NULL END,
    next_retry_at = CASE WHEN ($2::jsonb->>'status') = 'failed'
                         THEN now() + interval '1 second' * power(2, jsonb_array_length(attempts_json))
                         ELSE NULL END,
    updated_at = now()
WHERE id = $1;
```

### DLQ triage with error grouping

```sql
SELECT attempts_json->-1->>'error_class' AS error_class,
       COUNT(*) AS count,
       MIN(created_at) AS first_seen,
       MAX(created_at) AS last_seen
FROM jobs
WHERE queue_id = $1 AND status = 'dead'
GROUP BY attempts_json->-1->>'error_class'
ORDER BY count DESC;
```

### Full workflow run state (single query)

```sql
SELECT w.name, w.steps_json,
       j.id AS job_id, j.job_type, j.status AS job_status,
       j.workflow_json->>'step_name' AS step_name,
       j.attempts_json, j.result
FROM workflows w
JOIN jobs j ON j.workflow_json->>'run_id' = $1::text
WHERE w.id = $2
ORDER BY (j.workflow_json->>'step_name');
```

---

## Table Count Summary

| Category | Tables | Notes |
|----------|--------|-------|
| Core Platform | 1 | tenants (embeds users, workers, config, integrations) |
| Queue & Jobs | 2 | queues (embeds schedules, stats, config), jobs (embeds attempts, retry config, workflow ref) |
| Workflows | 1 | workflows (embeds steps and recent runs) |
| AI & Audit | 2 | ai_suggestions, audit_log (partitioned) |
| **Total** | **6** | |

---

## Key Design Decisions

1. **Job claiming stays relational** — despite the JSONB-heavy approach, the SKIP LOCKED hot path uses indexed relational columns (`status`, `priority`, `scheduled_at`). JSONB is used for variable-structure data (attempts, metadata), not for the consumption path.

2. **Attempts embedded as JSONB array** — each attempt is appended to `attempts_json`, keeping the full retry history on the job record. This trades per-attempt indexability for single-row retrieval of complete job state.

3. **Schedules embedded on queues** — cron schedules live in `queues.schedules_json`, keeping the scheduler's scan to a single table. The scheduler reads all queues, extracts schedules where `next_run_at <= now()`, and creates jobs.

4. **Workers embedded on tenants** — worker registration and heartbeat updates modify `tenants.workers_json`. This is appropriate for moderate worker counts (< 100 per tenant); high-scale deployments would promote workers to their own table.

5. **Queue stats as rolling JSONB** — `queues.stats_json` stores pre-computed rolling metrics (pending count, throughput, latency percentiles), updated periodically by a background projection. Dashboard reads are single-column fetches.

6. **Workflow steps as JSONB DAG** — `workflows.steps_json` stores the full DAG topology with dependency references. The application layer resolves dependencies and creates jobs for steps whose predecessors have completed.

7. **Job metadata carries CloudEvents and OTel fields** — `metadata` includes `ce_source`, `ce_type`, `trace_id`, and `trace_parent`, enabling event-compatible webhook delivery and distributed trace correlation without dedicated columns.

8. **Payload schema on queue** — `queues.payload_schema` stores a JSON Schema definition used to validate job payloads at enqueue time, preventing malformed jobs from entering the queue.
