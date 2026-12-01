# QForge — Build an Asynchronous Inference Platform

> **Hands-on engineering tutorial · v0.1**  
> Build a small but reliable inference platform from first principles using **Go, PostgreSQL, Redis Streams, Python, and Docker Compose**.

## What you will build

By the end, a developer can start QForge locally, submit a model inference job over HTTP, receive a job ID immediately, poll for its result, and survive an API restart or worker crash without silently losing the job.

```text
CLI / HTTP client
       |
       v
Go API (control plane) ----> PostgreSQL (durable state + results)
       |                           ^
       | transactional outbox      | authoritative transitions
       v                           |
Redis Stream (dispatch) ---> Go worker coordinator / consumer
                                    |
                                    v
                          Python model runtime (HTTP)
                          MiniLM embeddings or deterministic fake
```

**Scope:** QForge v0.1 is a single-node, local, CPU-first platform with multiple worker processes if desired. It is a learning project, **not** production-ready multi-tenant hosting. Do not implement Kubernetes, GPUs, autoscaling, a dashboard, or workflow DAGs until the basic lifecycle is reliable.

**Core learning goals:** reliable asynchronous inference, usable developer APIs, distributed state transitions, fault tolerance, observability, and rigorous performance testing. These directly exercise skills associated with developer-facing inference infrastructure.

---

## Prerequisites

- Go (recent supported stable release), Python **3.11+**, Docker Engine/Desktop with Compose, Git, and `curl` or PowerShell's `Invoke-RestMethod`.
- At least 4 GB of available RAM for the development environment; more helps when loading MiniLM.
- Comfortable with Go interfaces, SQL, basic HTTP, and Python virtual environments.
- Use Git from day one; make one small, working commit per milestone.
- Pin actual library and image versions in project files and record them in the README. Avoid `latest` tags for repeatability.

**Windows note:** run the database and Redis using Docker Compose; execute Go and Python either on the host or consistently in containers. Paths and shell commands below use Bash syntax; in PowerShell, adapt environment variable syntax or use a `.env` file. Never commit credentials.

## Suggested repository structure

```text
qforge/
├── README.md
├── instructions.md
├── .env.example
├── compose.yaml
├── Makefile                         # optional command aliases
├── api/
│   ├── cmd/api/main.go
│   ├── internal/http/              # routes, validation, responses
│   ├── internal/jobs/              # state machine and service
│   ├── internal/storage/           # PostgreSQL repositories
│   ├── internal/outbox/            # dispatch publisher
│   └── migrations/
├── worker/
│   ├── cmd/worker/main.go
│   ├── internal/queue/             # Redis Streams consumer
│   ├── internal/execution/         # leases and runtime client
│   └── internal/recovery/          # expired-lease scanner
├── runtime/
│   ├── app.py                      # Python HTTP inference runtime
│   ├── models.py                   # fake + MiniLM backends
│   ├── requirements.txt
│   └── tests/
├── sdk/python/                     # add only after API is stable
├── tests/integration/
├── tests/faults/
├── bench/
└── docs/
    ├── architecture.md
    ├── api.md
    ├── failure-modes.md
    └── benchmarks.md
```

Do not create every file immediately. Grow the structure at each milestone. You may use an `/internal` layout across one Go module instead of separate Go modules; choose one approach and document it.

---

# Part 1 — Build the smallest working inference service

## Milestone 0 — Establish the environment

**Goal:** the project starts from a clean checkout.

1. Initialize the repository and Go module (for example `github.com/<your-user>/qforge`; replace the placeholder with your actual module path).
2. Add `compose.yaml` with **PostgreSQL** and **Redis** services, named volumes, health checks, and host-only port mappings such as `127.0.0.1:5432:5432` and `127.0.0.1:6379:6379`.
3. Add `.env.example` containing `DATABASE_URL`, `REDIS_ADDR`, `RUNTIME_URL`, `API_ADDR`, `JOB_LEASE_SECONDS`, and `MAX_ATTEMPTS`. Never put real passwords in Git.
4. Add database migrations and a command or script to apply them.
5. Document `docker compose up -d`, how to check container health, and how to stop services.

**Checkpoint:** `docker compose ps` shows healthy PostgreSQL and Redis; a basic Go program can connect to both.

## Milestone 1 — Implement a model runtime (no queue yet)

**Goal:** make inference work before distributing it.

1. Create a Python HTTP service (FastAPI is suitable) with `GET /health` and `POST /infer`.
2. Start with a **deterministic fake backend**: accept `{"texts":["hello"]}` and return a repeatable result. Support a configurable artificial delay and intentional failure, for testing.
3. Add a real backend using `sentence-transformers/all-MiniLM-L6-v2`, loading the model **once on process startup**, not per request. Return a vector for each input string. For simple demonstrations, one vector per string is sufficient.
4. Select the backend through a configuration value (`fake` or `minilm`). Limit maximum input count/length. Do not return giant model outputs in application logs.
5. Add Python tests for valid inputs, invalid inputs, model startup, and injected inference failures.

**Example request** (payload contract is yours to implement):

```bash
curl -X POST http://localhost:8001/infer \
  -H 'Content-Type: application/json' \
  -d '{"texts":["hello from QForge"]}'
```

**Checkpoint:** the service returns a deterministic fake result and, when switched to MiniLM, a numeric embedding. Confirm that a second call reuses the loaded model.

**Design question:** why keep the model in a separate long-running process rather than loading it in the Go API?

---

# Part 2 — Introduce durable asynchronous jobs

## Milestone 2 — Design the database and HTTP contract

**Goal:** accepting a job does not mean executing it immediately.

Start with one logical deployment named `minilm-embedder`. Use a `jobs` table with at least:

| Column | Purpose |
|---|---|
| `id` (UUID PK) | Stable job identifier |
| `deployment_name` | Model/runtime target |
| `input_json` (JSONB) | Validated inference input (size-limited) |
| `status` | `queued`, `running`, `succeeded`, `failed`, `cancelled` |
| `result_json` (JSONB, nullable) | Inference output for small inputs |
| `error_code`, `error_message` | Safe failure diagnostics |
| `attempts`, `max_attempts` | Execution accounting |
| `lease_owner`, `lease_token`, `lease_expires_at` | Worker ownership and fencing |
| `created_at`, `started_at`, `finished_at`, `updated_at` | Timing and audit |

Add an **outbox** table: `id`, `job_id`, `event_type`, `published_at`, `created_at`. Create a `job_attempts` table later when you need full attempt history. Use indexed columns for status, creation time, and expired leases.

Implement:

```http
POST /v1/jobs
GET  /v1/jobs/{job_id}
POST /v1/jobs/{job_id}/cancel
GET  /healthz
GET  /readyz
```

**Suggested submission request:**

```json
{
  "deployment": "minilm-embedder",
  "inputs": { "texts": ["Hello inference"] }
}
```

**Suggested immediate response:** HTTP `202 Accepted`, containing a server-generated UUID, `status: "queued"`, and a URL for polling. `GET` returns status and result only when completed. Invalid JSON or input shape returns `400`; unknown job returns `404`; over-capacity conditions may return `429` or `503` with consistent error bodies.

**Important: transactional outbox.** In a single PostgreSQL transaction, insert the job and an outbox event. A publisher reads unpublished events and sends job IDs to Redis Streams (`XADD`), then marks the outbox entry published. A crash between publish and marking may produce a **duplicate notification**; the worker must therefore claim jobs idempotently in PostgreSQL. Redis is **not** the authoritative source of job status.

**Checkpoint:** with Redis or the workers offline, `POST /v1/jobs` still durably records a queued job, and the outbox can publish it after Redis returns. Restart the API and verify the job remains available.

**Design question:** what happens if you write to PostgreSQL successfully but crash before writing to Redis? How does the outbox close this gap?

## Milestone 3 — Redis Streams and worker execution

**Goal:** a Go worker consumes notifications, claims jobs, executes inference, and records outcomes.

1. Create a Redis Stream `qforge:jobs` and consumer group `qforge-workers`. The message should contain **only the job ID**, not a second authoritative copy of state.
2. Add a Go worker loop using `XREADGROUP`. Start with one worker and concurrency `1`.
3. On receiving a message, **atomically claim** the job in PostgreSQL using a conditional status update and a unique lease token. Treat messages for terminal or already-claimed jobs as duplicates and acknowledge them when safe.
4. Commit the `running` state and lease before calling the Python runtime. Increment attempts only when a claim actually succeeds.
5. Call the Python `/infer` endpoint with a deadline. Store the result or error through a conditional update requiring the **current lease token**; this is fencing against stale workers.
6. Acknowledge (`XACK`) the Redis message only once PostgreSQL has durably recorded the appropriate state. Never rely on `XACK` to make the job complete.
7. Bound worker concurrency and input size. Use context cancellation and graceful shutdown.

**Checkpoint:** start two worker processes, submit multiple jobs, and verify that each job gets one committed terminal result, even when duplicate stream messages occur. Note that **at-least-once execution** means inference itself can run more than once under failures; exactly-once side effects are not guaranteed.

**Design question:** why must a stale worker be prevented from overwriting the result after another worker has taken over?

---

# Part 3 — Make failures predictable

## Milestone 4 — Retry, lease expiry, and crash recovery

**Goal:** interrupted jobs become recoverable without human intervention.

Implement and document these rules:

- **Lease:** `running` jobs have an expiry and an owning token. A worker renews its lease periodically (for example every 10 seconds on a 30-second lease) while working.
- **Recovery:** a reconciler periodically finds expired leases. It atomically invalidates the old lease and returns eligible jobs to `queued` (or marks exhausted jobs `failed`), creates a new outbox dispatch event, and records what happened.
- **Redis pending entries:** use pending-entry inspection and `XAUTOCLAIM`/equivalent recovery where appropriate so abandoned stream messages are not forgotten. Coordinate this with PostgreSQL; don't run a second independent retry state machine in Redis.
- **Retry policy:** retry explicitly classified transient errors with bounded exponential backoff and a maximum attempt count. Never retry invalid inputs. Persist `next_attempt_at` or equivalent and let a scheduled publisher dispatch when due; don't sleep inside a worker for long backoffs.
- **Crash safety:** if a worker finishes inference but crashes before committing its result, the job may execute again. For non-idempotent model-side actions, require an idempotency strategy.
- **Cancellation:** a queued job can be cancelled immediately via a guarded DB transition. For a running job, record a cancellation request, signal cooperative cancellation, and use fencing so a late result cannot overwrite a terminal `cancelled` state. Be explicit that force-killing arbitrary Python compute isn't always immediate.
- **Terminal states:** `succeeded`, `failed`, `cancelled` are immutable through normal worker updates.

**Required fault tests:**

| Injection | Expected behavior |
|---|---|
| Stop API after accepting jobs | Submitted jobs remain in DB and eventually execute |
| Stop Redis after job creation | Outbox retains unpublished event; execution resumes when Redis returns |
| Kill worker during execution | Lease expires; job is reclaimed and retried |
| Duplicate Redis notification | No duplicate committed result or double claim |
| Simulate slow inference | Job times out or renews lease according to documented policy |
| Return invalid model input | Terminal failed state; no endless retry |
| Cancel queued job | It never starts inference |
| Cancel running job | Cancellation is requested and reflected in state; stale results are fenced out |

**Checkpoint:** automate at least four fault-injection cases; run them repeatedly. Record expected and observed state transitions.

**Design question:** why is a temporary duplicate execution sometimes preferable to permanently losing a request?

---

# Part 4 — Turn it into a usable developer product

## Milestone 5 — SDK and CLI

**Goal:** users should not need to manually construct HTTP requests.

Build a small Python client with a consistent error hierarchy, per-request timeouts, and typed results:

```python
from qforge import QForge

client = QForge(base_url="http://localhost:8080")
job = client.predict_async(
    deployment="minilm-embedder",
    inputs={"texts": ["QForge is online"]},
)
print(job.id)
print(client.jobs.wait(job.id, timeout=60))
```

Suggested CLI (commands are **targets to implement**, not pre-existing tools):

```bash
qforge jobs submit --deployment minilm-embedder --input input.json
qforge jobs get JOB_ID
qforge jobs wait JOB_ID
qforge jobs cancel JOB_ID
qforge health
```

Implement polling with a sensible interval and timeout; never busy-spin. Include clear exit codes, readable JSON output, and actionable errors for unavailable deployments or rejected inputs.

**Checkpoint:** a new developer can submit and inspect an inference job with only the README and installed CLI.

## Milestone 6 — Observability and performance experiments

**Goal:** explain a slow or failed job using evidence.

Add structured JSON logs with `job_id`, `attempt`, `worker_id`, and a request/trace identifier. Expose Prometheus metrics such as:

- jobs submitted, succeeded, failed, retried, cancelled;
- queue wait duration, actual inference duration, end-to-end latency;
- active worker slots, current queue depth, expired leases;
- runtime errors/timeouts and API request duration.

Use OpenTelemetry tracing once basic metrics and logs work. Do **not** use job IDs as Prometheus labels because that creates unbounded metric cardinality.

Benchmark with a **fake backend** first so execution time is predictable, then MiniLM:

1. 1 worker versus 2 workers.
2. 10, 100, and 500 submitted jobs.
3. Fixed model delay versus variable delays.
4. A worker crash midway through a run.

Report p50/p95/p99 end-to-end latency, queue time, execution time, completed jobs/sec, failures, and hardware specifications. Measure queue depth and overall latency together. **Do not claim a speedup without before/after data.**

**Checkpoint:** create `docs/benchmarks.md` with reproducible commands, environment details, results tables, and an explanation of the bottleneck.

---

# Part 5 — Portfolio polish

## Milestone 7 — Documentation and demonstration

Produce:

- `README.md`: one-paragraph pitch, architecture diagram, one-command local setup where practical, a 60-second quick start, and key API examples.
- `docs/architecture.md`: responsibility of each service, sequence diagram for submission/dispatch/execution, and state machine.
- `docs/failure-modes.md`: what Redis loss, DB loss, worker crash, duplicate messages, and cancellation mean.
- `docs/api.md`: OpenAPI description, consistent error schemas and examples.
- `docs/benchmarks.md`: hardware, methods, raw outputs, and interpreted results.
- A short demo video or GIF showing normal execution, a worker crash, recovery, and job inspection.
- Automated tests and CI running linting, unit tests, and integration tests (using disposable PostgreSQL/Redis services).

Suggested demo script:

1. Start the stack.
2. Submit five jobs and show `202 Accepted` with IDs.
3. Show the worker claiming and completing jobs.
4. Submit a deliberately slow job; terminate its worker process.
5. Start a replacement worker and show lease recovery and a final result.
6. Display queue wait and inference-duration metrics.

**Checkpoint:** a reviewer can reproduce your claims without contacting you.

---

## Precise v0.1 acceptance criteria

- [ ] Fresh clone starts Postgres, Redis, API, worker, and fake inference runtime from documented commands.
- [ ] `POST /v1/jobs` returns a durable job ID immediately, including when workers are offline.
- [ ] A worker executes the job and persists a retrievable terminal result.
- [ ] The API may restart without dropping accepted jobs.
- [ ] Worker crashes cause timely reclaim or a documented terminal failure.
- [ ] Duplicate dispatch does not produce contradictory state transitions.
- [ ] Max attempts and retryable/nonretryable errors behave as documented.
- [ ] Queued and running cancellation semantics are tested and documented.
- [ ] Two workers can run concurrently without both successfully owning one lease.
- [ ] Fake backend is fully testable offline; real MiniLM backend has an integration test.
- [ ] Basic queue and execution metrics are published; benchmarks are reproducible.
- [ ] SDK and CLI can submit, wait for, inspect, and cancel jobs.

## Pitfalls to avoid

1. **Queue/database dual writes:** don't accept a durable job only in Redis or attempt uncoordinated DB-plus-Redis writes; use the transactional outbox.
2. **Redis messages as truth:** keep the authoritative state in PostgreSQL; messages are notifications.
3. **No leases or fencing:** stale workers must not overwrite current state after recovery.
4. **Claiming exactly-once inference:** the realistic target here is at-least-once execution with idempotent, guarded state updates.
5. **Model load per request:** start the runtime and load the model once.
6. **Retrying everything:** permanent input errors should fail immediately, and transient errors should have bounded retry policies.
7. **Premature complexity:** avoid Kubernetes, priorities, DAGs, GPUs, multi-tenancy, and sophisticated scheduling until recovery tests pass.
8. **Unsafe demo defaults:** bind local services to loopback, do not expose unauthenticated APIs publicly, keep size limits, and do not log sensitive prompts or model outputs.

## Beyond v0.1 (optional, in this order)

1. **Deployments:** declare and manage multiple named model configurations, health states, and versioned runtime artifacts. Avoid claiming that a YAML file deploys arbitrary trusted code until you have a real deployment mechanism.
2. **Inference Chains:** orchestrate a small DAG with explicit dependencies, per-step retries, and failure propagation.
3. **React dashboard:** jobs, attempts, worker status, logs, queue metrics, and failure diagnosis.
4. **Kubernetes:** local Kind cluster, runtime pods, deployment rollouts, readiness/liveness probes, and metrics-driven scaling.
5. **Inference performance:** ONNX Runtime versus PyTorch, CPU batching, model latency benchmarks; GPU only if hardware becomes available.
6. **Security and multi-tenancy:** authentication, authorization, quotas, data isolation, audit trail, deployment sandboxing.

---

# Recommended reading (educational repositories)

**Use as references—not as code to copy wholesale.** Read one part at a time, implement your own version, and cite inspirations in your README.

1. [maumercado/task-queue-go](https://github.com/maumercado/task-queue-go) — Go + Redis Streams task queue, retry, recovery, backpressure, and metrics. Study the dispatch and worker lifecycle.
2. [FerrariDG/async-ml-inference](https://github.com/FerrariDG/async-ml-inference) — small asynchronous ML inference proof of concept. Study how API and worker responsibilities are separated.
3. [kevin-sparkflow/ml-inference-service](https://github.com/kevin-sparkflow/ml-inference-service) — inference gateway, Redis queue, ONNX execution, and load testing. Study the model runtime boundary.
4. [triton-inference-server/tutorials](https://github.com/triton-inference-server/tutorials) — official model-serving tutorials. Study deployment and serving concepts after v0.1.
5. [anishc23/distributed-task-queue-scheduler](https://github.com/anishc23/distributed-task-queue-scheduler) — scheduling policies, fault injection and benchmarking; useful once you have a correct basic scheduler.
6. [hibiken/asynq](https://github.com/hibiken/asynq) and [koddr/tutorial-go-asynq](https://github.com/koddr/tutorial-go-asynq) — mature Go task queue and guided introduction; useful for comparing ergonomic APIs and reliability decisions.

## Suggested Git commit sequence

```text
chore: initialize repository and local services
feat(runtime): add deterministic inference endpoint
feat(runtime): load MiniLM once at startup
feat(api): persist jobs and expose status endpoints
feat(dispatch): add transactional outbox and Redis publisher
feat(worker): claim and execute inference jobs
feat(worker): add leases, fencing, and crash recovery
feat(worker): implement retry and cancellation semantics
feat(sdk): add Python client and CLI
feat(metrics): add queue and inference instrumentation
test: add failure-injection and load benchmarks
docs: complete architecture and reproducible demo
```

## Learning rule

At every milestone, answer four questions in the repository docs:

1. **What failure or performance problem are we solving?**
2. **What are the invariants?** (What must always remain true?)
3. **How did we test them?**
4. **What did we deliberately leave out?**

This turns QForge from a collection of features into a credible engineering case study.
