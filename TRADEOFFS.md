
---
### File 3: `TRADEOFFS.md`

```markdown
# Architectural Trade-Off Analysis

This document outlines key technical trade-offs made during the implementation of the Task Engine[cite: 1].
---
## 1. SQLite Database Storage vs. In-Memory Python Data Structures

* **Chosen Option:** SQLite File-backed Database (`tasks.db`)[cite: 1].
* **Alternative Considered:** In-memory Python dictionaries and queues[cite: 1].
* **Trade-off Analysis:**
  In-memory data structures provide microsecond-level state access and eliminate disk I/O latency[cite: 1]. However, in-memory structures completely lose state when the service process is stopped or restarted, violating the persistence requirements[cite: 1]. SQLite introduces minor disk read/write overhead but guarantees zero-dependency persistence across process restarts[cite: 1].

---

## 2. In-Process Async Loop & Semaphores vs. Distributed Queue (Celery + Redis)

* **Chosen Option:** Single-process Python `asyncio` event loop with `asyncio.Semaphore`[cite: 1].
* **Alternative Considered:** A full distributed task worker framework like Celery backed by Redis or RabbitMQ[cite: 1].
* **Trade-off Analysis:**
  Celery and Redis allow scaling workers across multiple server nodes and provide built-in distributed task locking. However, configuring message brokers adds heavy architectural complexity and requires external system dependencies[cite: 1]. For a small service within a 4–5 hour development budget, an `asyncio` engine with explicit DB transaction limits meets all dependency, concurrency, and retry requirements without extra infra overhead[cite: 1].

---

## 3. Proactive Cascade Failure vs. Reactive Execution Checking

* **Chosen Option:** Proactively set dependent task states to `BLOCKED` as soon as a parent dependency fails, cancels, or blocks[cite: 1].
* **Alternative Considered:** Lazy evaluation—leaving dependent tasks in `WAITING` until a worker picks them up to check parent status[cite: 1].
* **Trade-off Analysis:**
  Proactive failure cascading requires scanning the dependency graph during each polling loop[cite: 1]. However, it provides immediate feedback to system operators that a branch of the pipeline is dead, preventing tasks from waiting forever in ambiguity[cite: 1].
