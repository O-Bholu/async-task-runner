
# CI/CD Pipeline Task Runner Engine

An asynchronous, DAG-based task scheduling service built with Python, FastAPI, and SQLite. Designed to handle job dependencies, concurrency bounds, exponential retry backoffs, worker crash recovery, and circular dependency prevention.

---

## 🛠️ Requirements & Tech Stack

* **Python:** 3.10 or higher
* **Framework:** FastAPI (REST API)
* **Database:** SQLite (Embedded persistence across restarts)
* **Concurrency:** Python `asyncio` & Semaphores
* **Testing:** Pytest

---

## 🚀 Quickstart Guide

### 1. Clone & Set Up Virtual Environment

```bash
git clone <your-repository-url>
cd task-runner

# Create virtual environment
python3 -m venv venv

# Activate virtual environment
# On Linux/macOS:
source venv/bin/activate
# On Windows:
# venv\Scripts\activate

# Install required dependencies
pip install -r requirements.txt
2. Start the ServiceBashuvicorn app.api:app --reload --port 8000
Upon startup, the service automatically creates the SQLite database file (tasks.db) and starts the background task execution engine.  3. Run Test SuiteBashpytest
📡 API Reference & Usage Examples1. Submit a Task Pipeline (POST /tasks)Submits a set of tasks along with their dependency declarations. Circular dependencies are checked and rejected at submission time[cite: 1].  Bashcurl -X POST "http://localhost:8000/tasks" \
  -H "Content-Type: application/json" \
  -d '{
    "tasks": [
      {
        "id": "lint",
        "task_type": "lint",
        "dependencies": [],
        "max_retries": 3
      },
      {
        "id": "unit-test",
        "task_type": "unit-test",
        "dependencies": ["lint"],
        "max_retries": 3
      },
      {
        "id": "docker-build",
        "task_type": "docker-build",
        "dependencies": ["unit-test"],
        "max_retries": 2
      }
    ]
  }'
2. Check Task Status (GET /tasks/{task_id})Checks the current execution state (WAITING, RUNNING, SUCCEEDED, FAILED, BLOCKED, or CANCELLED), attempt count, and error messages for a task[cite: 1].Bashcurl "http://localhost:8000/tasks/unit-test"
Response Example:JSON{
  "id": "unit-test",
  "task_type": "unit-test",
  "state": "WAITING",
  "attempts": 0,
  "max_retries": 3,
  "dependencies": ["lint"],
  "error_message": null,
  "created_at": "2026-08-13 10:00:00"
}
3. Cancel a Task (POST /tasks/{task_id}/cancel)Cancels a waiting or running task[cite: 1]. Any tasks depending on this cancelled task will transition into a BLOCKED state[cite: 1].Bashcurl -X POST "http://localhost:8000/tasks/unit-test/cancel"
4. Fetch Engine Stats (GET /stats)Returns real-time information on running tasks, waiting tasks, and the enforced concurrency limit[cite: 1].Bashcurl "http://localhost:8000/stats"
Response Example:JSON{
  "running_tasks": 2,
  "waiting_tasks": 5,
  "concurrency_limit": 3
}
5. Manually Force-Retry a Failed/Blocked Task (POST /tasks/{task_id}/retry)(Custom Added Feature) Resets a FAILED or BLOCKED task back to WAITING so it can be re-evaluated and executed without re-submitting the entire graph[cite: 1].Bashcurl -X POST "http://localhost:8000/tasks/unit-test/retry"
```
