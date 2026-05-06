# Standards & API Reference

> Project: Background Job Queue Manager · Generated: 2026-05-06

## Industry Standards & Specifications

### IETF & OASIS Messaging Standards

- **AMQP 1.0 — Advanced Message Queuing Protocol** (OASIS Standard, ISO/IEC 19464:2014)
  - Official URL: https://www.amqp.org/resources/specifications
  - The wire-level protocol for reliable, secure, interoperable message exchange between brokers and clients. AMQP 1.0 defines framing, multiplexing, flow control, and error handling that underpin broker-based job delivery systems. Relevant as the transport protocol for RabbitMQ-backed Celery deployments and any enterprise queue integration.

- **MQTT 3.1.1 & 5.0** (OASIS Standard / ISO/IEC 20922:2016)
  - Official URL: https://mqtt.org/mqtt-specification/
  - Lightweight publish-subscribe protocol, primarily IoT-focused. At-least-once and exactly-once QoS levels directly mirror job delivery guarantees. Relevant when background job events are produced by edge devices or constrained environments.

- **RFC 6749 — OAuth 2.0 Authorization Framework** (IETF)
  - Official URL: https://www.rfc-editor.org/rfc/rfc6749
  - Defines the Client Credentials Grant type which is the appropriate mechanism for background workers (confidential clients) to authenticate against protected APIs without user interaction. Essential for workers that call secured downstream services.

- **RFC 7519 — JSON Web Tokens (JWT)** (IETF)
  - Official URL: https://www.rfc-editor.org/rfc/rfc7519
  - Compact, URL-safe token format used for job payload signing and for passing authorization context from the producer through to the worker. Relevant for multi-tenant job isolation and audit trails.

- **RFC 8628 — OAuth 2.0 Device Authorization Grant** (IETF)
  - Official URL: https://www.rfc-editor.org/rfc/rfc8628
  - Relevant when worker processes running in headless or containerised environments need to be authorised against an OAuth server without a browser redirect.

### W3C & CNCF Standards

- **CloudEvents v1.0.2** (CNCF Graduated Project)
  - Official URL: https://cloudevents.io/ · Specification: https://github.com/cloudevents/spec
  - Vendor-neutral specification for describing event data in a common format. Defines required context attributes (`id`, `source`, `specversion`, `type`) and optional attributes (`time`, `datacontenttype`, `subject`). A job queue that publishes events on job lifecycle transitions (enqueued, started, completed, failed) can adopt CloudEvents as the envelope format to achieve interoperability with event buses (Azure Event Grid, AWS EventBridge, Knative Eventing).

- **OpenTelemetry Semantic Conventions — Messaging** (CNCF)
  - Official URL: https://opentelemetry.io/docs/specs/semconv/general/trace/
  - Defines standard span and attribute names for messaging systems, including `messaging.system`, `messaging.destination`, `messaging.operation`, `messaging.message.id`, and `messaging.message.body.size`. Background job libraries should propagate W3C Trace Context headers across the enqueue/execute boundary so that distributed traces remain coherent. BullMQ 5.71+ adopts this convention natively.

- **W3C Trace Context** (W3C Recommendation)
  - Official URL: https://www.w3.org/TR/trace-context/
  - Defines the `traceparent` and `tracestate` HTTP headers (and their analogues in message metadata) for propagating distributed trace identifiers. Background job payloads should carry these as metadata fields so worker spans are linked to the originating request span.

### Data Model & API Specifications

- **OpenAPI Specification 3.1** (OpenAPI Initiative / Linux Foundation)
  - Official URL: https://spec.openapis.org/oas/v3.1.0.html
  - De-facto standard for describing REST/HTTP APIs. A job queue platform with an HTTP management API should publish an OAS 3.1 document covering endpoints for enqueuing jobs, querying job status, replaying dead-letter jobs, and retrieving queue metrics. SAP Job Scheduling Service is a practical reference implementation.

- **AsyncAPI 3.0 / 3.1** (AsyncAPI Initiative)
  - Official URL: https://www.asyncapi.com/docs/reference/specification/v3.0.0
  - OpenAPI's counterpart for event-driven and message-driven APIs. A job queue system can publish an AsyncAPI document describing the channels (queues/topics), message schemas, and operation semantics (publish/subscribe) for each job type. Especially relevant for documenting worker contract expectations.

- **JSON Schema Draft 2020-12**
  - Official URL: https://json-schema.org/specification
  - The schema language underpinning both OpenAPI 3.1 and AsyncAPI 3.0. Use JSON Schema to validate job payloads at the enqueue boundary, preventing malformed jobs from entering the queue. Referenced by OpenAPI and AsyncAPI component schemas.

### Security & Compliance

- **OWASP Application Security Verification Standard (ASVS)**
  - Official URL: https://owasp.org/www-project-application-security-verification-standard/
  - Provides security control requirements applicable to background workers: input validation of job payloads, secure logging of job events, TLS-only broker communication, and access-control requirements on the management API. ASVS Level 2 is appropriate for most production job queue deployments.

- **OWASP Secure Coding Practices — Quick Reference**
  - Official URL: https://owasp.org/www-project-secure-coding-practices-quick-reference-guide/
  - Checklist covering input validation, error handling, logging, and cryptography, all directly applicable to job payload handling and DLQ management.

### Broker-Specific Data Structures

- **Redis Streams** (Redis)
  - Official URL: https://redis.io/docs/latest/develop/data-types/streams/
  - Redis Streams (`XADD`, `XREAD`, `XREADGROUP`, `XACK`, `XPENDING`) are the underlying data structure used by BullMQ and asynq. Understanding the stream consumer group model (claim, acknowledge, re-queue via `XCLAIM`) is essential for implementing correct at-least-once delivery semantics. The Redis documentation is the authoritative specification.

- **PostgreSQL SKIP LOCKED** (PostgreSQL)
  - Official URL: https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE
  - The `SELECT FOR UPDATE SKIP LOCKED` clause is the standard mechanism for implementing fair, non-blocking job consumption from a PostgreSQL-backed queue. It allows multiple workers to claim distinct rows concurrently without deadlocks, as used by pg-boss.

---

## Similar Products — Developer Documentation & APIs

### BullMQ
- **Description:** High-performance Redis-backed job queue for Node.js, Python, Elixir, and PHP. Provides priority queues, DAG-style flow producers, DLQ, rate limiting, and OpenTelemetry integration.
- **API Documentation:** https://docs.bullmq.io/
- **TypeScript/Node.js API Reference:** https://api.docs.bullmq.io/
- **GitHub Repository:** https://github.com/taskforcesh/bullmq
- **HTTP Proxy (REST API):** https://docs.bullmq.net/ — BullMQ Proxy exposes queue operations over standard HTTP for polyglot producers
- **Standards:** No formal OpenAPI spec published; HTTP Proxy uses REST/JSON
- **Authentication:** Redis AUTH; Proxy layer can be placed behind standard API gateway auth

### Temporal
- **Description:** Durable workflow execution engine with event-sourced state. Supports Go, Java, TypeScript, Python, .NET, and PHP SDKs. Used for long-running, fault-tolerant processes.
- **API Documentation:** https://docs.temporal.io/
- **TypeScript SDK Guide:** https://docs.temporal.io/develop/typescript
- **Python SDK Guide:** https://docs.temporal.io/develop/python
- **Go SDK Guide:** https://docs.temporal.io/develop/go
- **.NET SDK Guide:** https://docs.temporal.io/develop/dotnet
- **Go Package Reference:** https://pkg.go.dev/go.temporal.io/sdk/workflow
- **Standards:** gRPC API (protobuf); OpenTelemetry trace propagation across workflow/activity spans
- **Authentication:** mTLS for self-hosted; API keys for Temporal Cloud

### Celery
- **Description:** Python distributed task queue supporting Redis, RabbitMQ, and Amazon SQS brokers. Includes Celery Beat for cron-style scheduling and Canvas for workflow composition.
- **API Documentation:** https://docs.celeryq.dev/
- **API Reference:** https://docs.celeryq.dev/en/stable/reference/index.html
- **Task Guide:** https://docs.celeryq.dev/en/stable/userguide/tasks.html
- **GitHub Repository:** https://github.com/celery/celery
- **Standards:** AMQP 1.0 (via RabbitMQ); no REST management API by default; Prometheus metrics via celery-exporter
- **Authentication:** Broker-level (Redis AUTH, RabbitMQ credentials); no built-in API key layer

### Sidekiq
- **Description:** Redis-backed background job processing for Ruby/Rails. The de-facto standard in the Ruby ecosystem with a built-in web UI, retry management, and DLQ.
- **API Documentation:** https://github.com/sidekiq/sidekiq/wiki/API
- **Ruby API Reference:** https://www.rubydoc.info/gems/sidekiq/
- **Web UI (mountable Rails engine):** Included in gem; no separate deployment
- **Standards:** REST/JSON Web UI; no published OpenAPI spec; metrics via StatsD adapter
- **Authentication:** HTTP Basic Auth on web UI; Redis AUTH for broker

### Asynq (Go)
- **Description:** Lightweight distributed task queue for Go, backed by Redis. Includes delayed jobs, prioritised queues, DLQ, periodic tasks, and Asynqmon web UI.
- **API Documentation:** https://pkg.go.dev/github.com/hibiken/asynq
- **GitHub Repository:** https://github.com/hibiken/asynq
- **Asynqmon Web UI:** https://github.com/hibiken/asynqmon
- **Standards:** No published OpenAPI spec; uses Redis Streams/sorted sets internally; Prometheus metrics available
- **Authentication:** Redis AUTH

### pg-boss (Node.js / PostgreSQL)
- **Description:** PostgreSQL-native job queue for Node.js using SKIP LOCKED for concurrent job consumption. Provides retry, DLQ, cron scheduling, and an optional dashboard — all without a separate broker.
- **API Documentation:** https://github.com/timgit/pg-boss (README and `/docs` directory)
- **npm Package:** https://www.npmjs.com/package/pg-boss
- **Dashboard:** `@pg-boss/dashboard` package
- **Standards:** No REST API by default; PostgreSQL-native via Node.js driver; no published OpenAPI spec
- **Authentication:** PostgreSQL connection string (username/password or SSL certificates)

### Faktory
- **Description:** Language-agnostic persistent background job server with a custom TCP wire protocol (FWP). Official worker clients exist for Ruby, Go, Python, Rust, Node.js, and others.
- **Protocol Specification:** https://github.com/contribsys/faktory/blob/main/docs/protocol-specification.md
- **GitHub Repository:** https://github.com/contribsys/faktory
- **Node.js Worker Client:** https://github.com/jbielick/faktory_worker_node
- **Ruby Worker Client:** https://github.com/contribsys/faktory_worker_ruby
- **Rust Client:** https://docs.rs/faktory/
- **Standards:** Custom FWP TCP protocol (port 7419); JSON job payloads; no REST/OpenAPI spec
- **Authentication:** Faktory password (HELLO handshake); TLS optional

---

## Notes

**Emerging standard: OpenTelemetry batch job semantic conventions.** The OpenTelemetry community has an open issue ([#1347](https://github.com/open-telemetry/opentelemetry-specification/issues/1347)) tracking dedicated semantic conventions for batch job and background job queue systems, separate from the general messaging conventions. Existing tools use the messaging conventions as a proxy. A new job queue platform should monitor this work and adopt the finalised conventions once stable.

**No dominant REST API standard for job queue management.** Unlike HTTP APIs (OpenAPI) or event-driven systems (AsyncAPI), there is no widely adopted open standard for job queue management REST APIs. Individual products expose ad-hoc HTTP APIs. An opportunity exists to publish an OpenAPI 3.1 specification for queue management operations (enqueue, status, replay, metrics) that other tools could implement, reducing vendor lock-in for operators.

**Redis Streams vs. sorted sets.** BullMQ uses sorted sets for delayed/scheduled jobs and lists for active queues. Asynq and the Redis tutorial use Streams with consumer groups. Both are valid approaches; Streams provide native acknowledgement and pending-entry tracking, while sorted sets offer O(log N) priority ordering. A new implementation should document which Redis data structures it uses to allow informed capacity planning.
