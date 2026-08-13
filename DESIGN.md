
---
### File 2: `DESIGN.md`

```markdown
# Service Architecture & Design Rationale

This document details the architectural decisions, operational policies, and responses to mandatory core engineering questions for the Task Engine[cite: 1].
---
## 🎯 Chosen Scenario (Part 2.A)

We modeled a **CI/CD Pipeline Service**[cite: 1].

In modern software deployment, steps naturally depend on prior steps:

* `lint`: Fast check (~1s, 5% failure rate).
* `unit-test`: Standard test suite execution (~2s, 15% failure rate).
* `docker-build`: Container image build (~4s, 10% failure rate).
* `deploy-staging`: Staging deployment (~3s, 20% failure rate).

Tasks are simulated using random durations and configurable failure probabilities[cite: 1].

---

## 🛠️ Added Value Improvement (Part 2.B)

**Feature: Manual Task Force-Retry Endpoint (`POST /tasks/{id}/retry`)**[cite: 1]

* **Problem Solved:** If an infrastructure flake causes a task to fail permanently (`FAILED`) or causes downstream dependent tasks to stall (`BLOCKED`), users previously had to resubmit the entire pipeline graph[cite: 1].
* **Solution:** This endpoint allows operators to manually reset any `FAILED` or `BLOCKED` task back to `WAITING`[cite: 1]. The engine immediately re-evaluates dependency graph conditions and resumes execution cleanly from the point of failure[cite: 1].

---

## ⚖️ Open Requirements & System Choices (Part 2.C)

1. **Task Cancellation Behavior:**

   * **Choice:** Cancelling a task directly updates its state to `CANCELLED`[cite: 1]. Any downstream task that depends on it will automatically transition to `BLOCKED`[cite: 1].
   * **Downside:** If a user cancels a high-level root task by mistake, a large downstream tree transitions to `BLOCKED` and must be manually retried or re-submitted.
2. **Interrupted Tasks on Restart:**

   * **Choice:** When the service boots up, `recover_on_startup()` scans SQLite for any tasks stranded in `RUNNING` status and updates them to `FAILED` with an incremented attempt counter[cite: 1].
   * **Downside:** Tasks that were mid-execution during a crash suffer a full execution restart, which can duplicate external side effects if the task logic is non-idempotent.
3. **Queue Prioritization:**

   * **Choice:** Ready tasks are processed using FIFO ordering (`created_at` timestamp ascending)[cite: 1].
   * **Downside:** A long-running task submitted a second earlier can hold up critical, ultra-fast tasks submitted immediately after.

---

## ❓ Answers to Four Core Questions

### 1. How do you make sure your concurrency limit is never exceeded, even when many tasks are submitted at the same moment? Describe what could go wrong if you got this wrong.

* **Mechanism:** Concurrency bounds are strictly enforced using an `asyncio.Semaphore(CONCURRENCY_LIMIT)` instance[cite: 1]. A task worker must acquire a semaphore token before updating a task state to `RUNNING` or starting simulated execution[cite: 1].
* **What could go wrong:** Without atomic concurrency controls, race conditions under heavy submission bursts could launch hundreds of concurrent async tasks[cite: 1]. This leads to system resource exhaustion, CPU thrashing, memory spikes (OOM errors), and third-party rate limiting.

### 2. If the service is killed while tasks are running, what exactly happens when it starts again? Say clearly whether any work could be lost or accidentally run twice.

* **Mechanism:** Upon service startup, the database recovery method queries all tasks marked as `RUNNING` from the last run and transitions them to `FAILED` with an incremented attempt count[cite: 1].
* **Work Loss / Duplicate Execution:**
  * **No work is ever lost:** All task metadata, graph structures, and status histories persist safely inside the SQLite database on disk[cite: 1].
  * **Work can run twice:** Because tasks were interrupted mid-run, re-attempting them causes their execution logic to execute from the beginning[cite: 1]. Tasks must be idempotent to prevent duplicate side effects.

### 3. When several tasks are ready and one slot frees up, which one runs next? Explain your rule and give an example where it gives a poor result.

* **Rule:** First-In, First-Out (FIFO) based on submission creation timestamp (`created_at ASC`)[cite: 1].
* **Poor Result Example:** Suppose `Task A` (`docker-build`, runtime: 10 minutes) was submitted at `12:00:00`. At `12:00:01`, `Task B` (`slack-critical-alert`, runtime: 0.1 seconds) becomes ready. If all concurrency slots are currently filled by `Task A` and other long-running tasks, `Task B` will sit idle in `WAITING` for 10 minutes behind `Task A`, severely delaying an urgent alert.

### 4. What is the one thing that must always be true for your service to be considered correct? Point to where in your code that is enforced.

* **Core Correctness Guarantee:** *A task must NEVER enter the `RUNNING` state unless every task listed in its `dependencies` array has reached a status of `SUCCEEDED`*[cite: 1].
* **Enforced Code Location:** Enforced inside `app/engine.py` within `process_pending_tasks()`[cite: 1]:
  ```python
  dep_states = [tasks[d]['state'] for d in deps if d in tasks]
  # Task is triggered ONLY IF all dependencies have SUCCEEDED
  if all(s == TaskState.SUCCEEDED.value for s in dep_states):
      asyncio.create_task(self.execute_task_wrapper(task_id))
  ```
