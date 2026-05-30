# Data Model Suggestion 3: Event-Sourced / Audit-First

> Project: Background Job Queue Manager · Created: 2026-05-26

## Philosophy

Every state change in the job queue — job enqueue, claim, attempt start, attempt failure, retry scheduling, dead-lettering, workflow step completion — is recorded as an immutable event in a single append-only store. The current state of any job, queue, or workflow run is derived by replaying its event stream. Read-optimised materialised views serve the hot paths: job claiming, queue dashboards, and DLQ inspection.

This architecture directly mirrors Temporal's core design, where workflow state is reconstructed from an event history rather than stored as mutable rows. It is a natural fit for job queues because the retry lifecycle (enqueued → claimed → started → failed → retrying → claimed → completed) is inherently a sequence of state transitions, and Temporal proved that event-sourcing these transitions enables features like deterministic replay, time-travel debugging, and fault-tolerant recovery.

The event-sourced model makes the audit trail a structural guarantee rather than a bolt-on feature. Every job state transition is an event with an actor, timestamp, and full payload — there is no separate audit log because the event store *is* the audit log.

**Best for:** Platforms where Temporal-grade durability, deterministic replay, time-travel debugging, and complete operational audit trails are core requirements.

**Trade-offs:**
- (+) Complete audit trail by construction — impossible to lose state transitions
- (+) Deterministic replay enables testing statistical engines and retry logic against recorded event streams
- (+) Time-travel debugging: reconstruct the state of any job or queue at any past timestamp
- (+) Worker failure recovery: replay events since last checkpoint to reconstruct in-progress state
- (+) AI agents can subscribe to the event stream for real-time anomaly detection
- (-) Job claiming requires a read model — cannot do SKIP LOCKED directly on the event store
- (-) Higher write amplification — every state change is an INSERT rather than an UPDATE
- (-) Eventual consistency between event writes and read model updates
- (-) Event schema evolution requires careful versioning

---

## Standards Alignment

| Standard | How It's Used |
|----------|---------------|
| CloudEvents 1.0 | Every event follows CloudEvents envelope: `ce_source`, `ce_type`, `ce_specversion`, `ce_time` |
| OpenTelemetry Messaging Semconv | Job events carry `messaging.system`, `messaging.destination`, `messaging.operation` attributes |
| W3C Trace Context | `trace_id` and `trace_parent` propagated through job lifecycle events |
| AMQP 1.0 | Event delivery semantics (settlement, acknowledgement) align with AMQP at-least-once guarantees |
| PostgreSQL SKIP LOCKED | `rm_claimable_jobs` read model uses SKIP LOCKED for consumption |
| AsyncAPI 3.0 | Event stream channels documentable as AsyncAPI specs |
| JSON Schema 2020-12 | Event payloads validated against versioned JSON Schema definitions |

---

## Infrastructure Tables

### event_store

```sql
CREATE TABLE event_store (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_type     TEXT NOT NULL CHECK (stream_type IN (
                        'tenant', 'user', 'queue', 'job', 'schedule',
                        'workflow', 'workflow_run', 'worker', 'ai', 'config'
                    )),
    stream_id       UUID NOT NULL,
    sequence_number BIGINT NOT NULL,
    event_type      TEXT NOT NULL,
    event_data      JSONB NOT NULL,
    actor_id        UUID,
    actor_type      TEXT NOT NULL CHECK (actor_type IN (
                        'user', 'service_account', 'system', 'ai', 'worker',
                        'scheduler', 'dlq_processor', 'rate_limiter'
                    )),
    tenant_id       UUID NOT NULL,
    ce_source       TEXT NOT NULL,
    ce_type         TEXT NOT NULL,
    ce_specversion  TEXT NOT NULL DEFAULT '1.0',
    ce_time         TIMESTAMPTZ NOT NULL DEFAULT now(),
    schema_version  TEXT NOT NULL DEFAULT '1.0',
    correlation_id  UUID,
    trace_id        TEXT,
    trace_parent    TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (stream_type, stream_id, sequence_number)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_events_stream ON event_store (stream_type, stream_id, sequence_number);
CREATE INDEX idx_events_tenant_time ON event_store (tenant_id, created_at DESC);
CREATE INDEX idx_events_type ON event_store (event_type, created_at DESC);
CREATE INDEX idx_events_correlation ON event_store (correlation_id) WHERE correlation_id IS NOT NULL;
CREATE INDEX idx_events_trace ON event_store (trace_id) WHERE trace_id IS NOT NULL;
```

### stream_snapshots

```sql
CREATE TABLE stream_snapshots (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_type     TEXT NOT NULL,
    stream_id       UUID NOT NULL,
    sequence_number BIGINT NOT NULL,
    snapshot_data   JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX idx_snapshots_stream ON stream_snapshots (stream_type, stream_id, sequence_number DESC);
```

### projection_checkpoints

```sql
CREATE TABLE projection_checkpoints (
    projection_name TEXT PRIMARY KEY,
    last_event_id   UUID NOT NULL,
    last_sequence   BIGINT NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

---

## Event Types by Stream

### tenant stream
- `tenant.created` — name, slug, plan, storage_backend
- `tenant.plan_changed` — old_plan, new_plan
- `tenant.config_updated` — max_queues, max_jobs_per_second, retention_days
- `tenant.webhook_configured` — url, events, secret_hash
- `tenant.integration_added` — type (slack/pagerduty/prometheus/otel), config
- `tenant.integration_removed` — type

### user stream
- `user.created` — email, name, role
- `user.role_changed` — old_role, new_role
- `user.api_key_created` — key_prefix, scopes
- `user.api_key_revoked` — key_prefix, reason
- `user.deactivated` — reason

### queue stream
- `queue.created` — name, priority, concurrency, retry_config, rate_limit
- `queue.config_updated` — changed fields with old/new values
- `queue.paused` — reason, paused_by
- `queue.resumed` — resumed_by
- `queue.payload_schema_set` — json_schema
- `queue.backpressure_triggered` — pending_count, max_pending, action
- `queue.archived` — reason

### job stream
- `job.enqueued` — job_type, queue_id, payload, priority, idempotency_key, scheduled_at, trace_parent
- `job.scheduled` — scheduled_at (for delayed jobs)
- `job.claimed` — worker_id, attempt_number
- `job.attempt_started` — worker_id, attempt_number, span_id
- `job.attempt_heartbeat` — worker_id, progress_pct, progress_message
- `job.attempt_completed` — attempt_number, duration_ms, result
- `job.attempt_failed` — attempt_number, duration_ms, error_class, error_message, error_stack
- `job.attempt_timed_out` — attempt_number, deadline_at, elapsed_ms
- `job.retry_scheduled` — attempt_number, next_retry_at, backoff_delay_ms
- `job.dead_lettered` — reason, final_error_class, total_attempts
- `job.replayed` — replayed_by, new_job_id, from_dlq
- `job.cancelled` — reason, cancelled_by
- `job.result_read` — reader_id (for jobs whose results are consumed)

### schedule stream
- `schedule.created` — name, queue, job_type, cron_expression, timezone, payload, overlap_policy
- `schedule.updated` — changed fields
- `schedule.triggered` — run_number, job_id
- `schedule.skipped` — reason (overlap/paused)
- `schedule.failed` — run_number, error
- `schedule.paused` — reason
- `schedule.resumed` — resumed_by
- `schedule.deleted` — reason

### workflow stream
- `workflow.created` — name, version, steps (DAG definition)
- `workflow.updated` — version, changed_steps
- `workflow.archived` — reason

### workflow_run stream
- `workflow_run.started` — workflow_id, version, input_payload, triggered_by, trace_id
- `workflow_run.step_enqueued` — step_name, job_id
- `workflow_run.step_completed` — step_name, job_id, result
- `workflow_run.step_failed` — step_name, job_id, error
- `workflow_run.step_skipped` — step_name, reason (condition not met)
- `workflow_run.completed` — output_payload, duration_ms
- `workflow_run.failed` — failed_step, error
- `workflow_run.cancelled` — reason, cancelled_by
- `workflow_run.timed_out` — elapsed_ms, last_completed_step

### worker stream
- `worker.registered` — hostname, pid, sdk_language, sdk_version, queues, concurrency
- `worker.heartbeat` — active_jobs, memory_mb, cpu_pct
- `worker.draining` — reason
- `worker.stopped` — reason, jobs_completed, jobs_failed
- `worker.lost` — last_heartbeat, orphaned_job_ids
- `worker.jobs_reclaimed` — job_ids, reclaimed_by

### ai stream
- `ai.dlq_triage_generated` — queue_id, error_groups, suggested_actions, confidence
- `ai.failure_root_cause_analyzed` — job_id, root_cause, correlated_failures, confidence
- `ai.queue_depth_alert` — queue_id, current_depth, predicted_depth_1h, recommended_action
- `ai.anomaly_detected` — entity_type, entity_id, anomaly_type, severity, details
- `ai.retry_config_suggested` — queue_id, current_config, suggested_config, reasoning
- `ai.worker_scaling_recommended` — queue_id, current_workers, recommended_workers, reasoning
- `ai.idempotency_key_suggested` — job_type, suggested_key_pattern, reasoning
- `ai.suggestion_accepted` — suggestion_id, accepted_by
- `ai.suggestion_rejected` — suggestion_id, rejected_by, reason

### config stream
- `config.default_retry_updated` — old_config, new_config
- `config.retention_policy_set` — completed_days, failed_days, dead_days
- `config.rate_limit_global_set` — max_jobs_per_second

---

## Read Models

### rm_claimable_jobs

The hot-path read model for job consumption via SKIP LOCKED.

```sql
CREATE TABLE rm_claimable_jobs (
    id              UUID PRIMARY KEY,
    tenant_id       UUID NOT NULL,
    queue_id        UUID NOT NULL,
    job_type        TEXT NOT NULL,
    priority        INTEGER NOT NULL DEFAULT 0,
    payload         JSONB NOT NULL,
    idempotency_key TEXT,
    scheduled_at    TIMESTAMPTZ,
    trace_id        TEXT,
    trace_parent    TEXT,
    metadata        JSONB,
    enqueued_at     TIMESTAMPTZ NOT NULL,
    source_event_id UUID NOT NULL
);

CREATE INDEX idx_claimable_queue ON rm_claimable_jobs (queue_id, priority DESC, enqueued_at ASC);
CREATE INDEX idx_claimable_scheduled ON rm_claimable_jobs (scheduled_at)
    WHERE scheduled_at IS NOT NULL;
CREATE INDEX idx_claimable_idempotency ON rm_claimable_jobs (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
```

### rm_queue_dashboard

Materialised view powering the queue list and monitoring dashboard.

```sql
CREATE TABLE rm_queue_dashboard (
    id              UUID PRIMARY KEY,
    tenant_id       UUID NOT NULL,
    name            TEXT NOT NULL,
    priority        INTEGER NOT NULL,
    is_paused       BOOLEAN NOT NULL,
    concurrency     INTEGER NOT NULL,
    pending_count   BIGINT NOT NULL DEFAULT 0,
    active_count    BIGINT NOT NULL DEFAULT 0,
    completed_1h    BIGINT NOT NULL DEFAULT 0,
    completed_24h   BIGINT NOT NULL DEFAULT 0,
    failed_1h       BIGINT NOT NULL DEFAULT 0,
    failed_24h      BIGINT NOT NULL DEFAULT 0,
    dead_count      BIGINT NOT NULL DEFAULT 0,
    throughput_per_min NUMERIC(10,2) NOT NULL DEFAULT 0,
    avg_duration_ms INTEGER NOT NULL DEFAULT 0,
    p95_duration_ms INTEGER NOT NULL DEFAULT 0,
    p99_duration_ms INTEGER NOT NULL DEFAULT 0,
    rate_limit      JSONB,
    active_workers  INTEGER NOT NULL DEFAULT 0,
    schedule_count  INTEGER NOT NULL DEFAULT 0,
    next_scheduled_run TIMESTAMPTZ,
    oldest_pending_at TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_dashboard_tenant ON rm_queue_dashboard (tenant_id);
```

### rm_dlq_triage

Materialised view of dead-lettered jobs grouped by error pattern for AI-assisted triage.

```sql
CREATE TABLE rm_dlq_triage (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL,
    queue_id        UUID NOT NULL,
    queue_name      TEXT NOT NULL,
    error_class     TEXT NOT NULL,
    error_pattern   TEXT,
    job_count       INTEGER NOT NULL DEFAULT 0,
    first_seen      TIMESTAMPTZ NOT NULL,
    last_seen       TIMESTAMPTZ NOT NULL,
    sample_job_ids  UUID[] NOT NULL,
    sample_errors   JSONB NOT NULL,
    -- sample_errors example:
    -- [{"job_id": "uuid", "error_message": "SMTP timeout", "attempts": 3,
    --   "payload_summary": {"to": "user@...", "template": "welcome"},
    --   "dead_lettered_at": "2026-05-26T..."}]
    ai_root_cause   JSONB,
    -- ai_root_cause example:
    -- {"cause": "SMTP server rate limiting", "confidence": 0.89,
    --  "recommendation": "Reduce email queue rate limit to 10/sec",
    --  "correlated_with": "smtp_provider_status_page_incident_123"}
    ai_triage_status TEXT CHECK (ai_triage_status IN ('pending', 'analyzed', 'actioned')),
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_dlq_queue ON rm_dlq_triage (queue_id, job_count DESC);
CREATE INDEX idx_dlq_tenant ON rm_dlq_triage (tenant_id, last_seen DESC);
```

### rm_worker_health

Materialised view of worker fleet status and health metrics.

```sql
CREATE TABLE rm_worker_health (
    id              UUID PRIMARY KEY,
    tenant_id       UUID NOT NULL,
    hostname        TEXT NOT NULL,
    process_id      INTEGER NOT NULL,
    sdk_language    TEXT NOT NULL,
    sdk_version     TEXT NOT NULL,
    queues          TEXT[] NOT NULL,
    concurrency     INTEGER NOT NULL,
    status          TEXT NOT NULL,
    active_jobs     INTEGER NOT NULL DEFAULT 0,
    jobs_completed  BIGINT NOT NULL DEFAULT 0,
    jobs_failed     BIGINT NOT NULL DEFAULT 0,
    avg_duration_ms INTEGER NOT NULL DEFAULT 0,
    last_heartbeat  TIMESTAMPTZ NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL,
    memory_mb       INTEGER,
    cpu_pct         NUMERIC(5,2),
    uptime_seconds  BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_worker_tenant ON rm_worker_health (tenant_id, status);
CREATE INDEX idx_worker_heartbeat ON rm_worker_health (last_heartbeat) WHERE status = 'active';
```

### rm_workflow_progress

Materialised view of active and recent workflow run progress.

```sql
CREATE TABLE rm_workflow_progress (
    run_id          UUID PRIMARY KEY,
    tenant_id       UUID NOT NULL,
    workflow_id     UUID NOT NULL,
    workflow_name   TEXT NOT NULL,
    workflow_version INTEGER NOT NULL,
    status          TEXT NOT NULL,
    input_payload   JSONB,
    output_payload  JSONB,
    step_states     JSONB NOT NULL,
    -- step_states example:
    -- {"validate_order": {"status": "completed", "job_id": "uuid",
    --    "started_at": "...", "completed_at": "...", "duration_ms": 120},
    --  "charge_payment": {"status": "active", "job_id": "uuid",
    --    "started_at": "...", "attempt": 1},
    --  "send_confirmation": {"status": "pending"}}
    total_steps     INTEGER NOT NULL,
    completed_steps INTEGER NOT NULL DEFAULT 0,
    failed_steps    INTEGER NOT NULL DEFAULT 0,
    progress_pct    NUMERIC(5,2) NOT NULL DEFAULT 0,
    started_at      TIMESTAMPTZ NOT NULL,
    completed_at    TIMESTAMPTZ,
    duration_ms     BIGINT,
    triggered_by    TEXT,
    trace_id        TEXT,
    source_event_id UUID NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_workflow_tenant ON rm_workflow_progress (tenant_id, status);
CREATE INDEX idx_workflow_def ON rm_workflow_progress (workflow_id, started_at DESC);
```

---

## Table Count Summary

| Category | Tables | Notes |
|----------|--------|-------|
| Infrastructure | 3 | event_store (partitioned), stream_snapshots, projection_checkpoints |
| Read Models | 5 | rm_claimable_jobs, rm_queue_dashboard, rm_dlq_triage, rm_worker_health, rm_workflow_progress |
| **Total** | **8** | |

---

## Key Design Decisions

1. **Job claiming via read model, not event store** — `rm_claimable_jobs` is a projection of `job.enqueued` events that is consumed via SKIP LOCKED. When a job is claimed, the row is DELETEd from the read model and a `job.claimed` event is appended. This separates the hot consumption path from the durable event log.

2. **Event store IS the audit log** — there is no separate audit table because every state change is already an event with actor, timestamp, and full payload. The `rm_queue_dashboard` and UI derive audit views from the event stream.

3. **DLQ triage as a dedicated read model** — `rm_dlq_triage` groups dead-lettered jobs by error class and provides AI-generated root cause analysis. This supports the "intelligent DLQ triage" differentiator identified in the features survey.

4. **Worker lifecycle as events** — `worker.registered` → `worker.heartbeat` → `worker.lost` events enable deterministic reconstruction of worker fleet history and detection of orphaned jobs when workers disappear.

5. **Workflow runs are event streams** — each workflow run is a `workflow_run` stream. Steps completing, failing, or being skipped are individual events, enabling the progress tracker to show real-time step-level status and the system to deterministically replay workflow logic.

6. **Schedule triggers are events** — `schedule.triggered` events create a full history of cron execution, enabling queries like "how many times did this schedule fire last month?" and "what was the failure rate of scheduled runs?"

7. **Job heartbeat events** — `job.attempt_heartbeat` events enable long-running jobs to report progress without completing, supporting Temporal-style heartbeat-based timeout detection.

8. **Idempotency enforcement via read model** — `rm_claimable_jobs` has a unique index on `(tenant_id, idempotency_key)`. Duplicate enqueue attempts are rejected at the read model layer before the event is written, preventing duplicate processing.

9. **Correlation ID for request tracing** — `correlation_id` on events links all events produced by a single API request (e.g., a workflow start that enqueues multiple jobs), enabling request-level debugging across the event stream.

10. **Trace context propagation through events** — `trace_id` and `trace_parent` flow from the `job.enqueued` event through to `job.attempt_started`, ensuring OTel spans on the worker side are linked to the originating request span.
