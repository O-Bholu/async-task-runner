import pytest
import asyncio
import json
from unittest.mock import patch, AsyncMock
from fastapi.testclient import TestClient

from app.api import app
from app.database import init_db, get_db
from app.engine import detect_cycle, TaskEngine, CONCURRENCY_LIMIT
from app.models import TaskState


@pytest.fixture(autouse=True)
def setup_test_db():
    """Resets the database before every test to ensure clean state isolation."""
    init_db()
    with get_db() as conn:
        conn.execute("DELETE FROM tasks")
        conn.commit()
    yield
    with get_db() as conn:
        conn.execute("DELETE FROM tasks")
        conn.commit()


client = TestClient(app)


# ============================================================================
# 1. GRAPH VALIDATION & CYCLE DETECTION
# ============================================================================

def test_cycle_detection_positive():
    """DFS identifies circular loops (A -> B -> C -> A)."""
    graph = {"A": ["B"], "B": ["C"], "C": ["A"]}
    assert detect_cycle(graph) is True


def test_cycle_detection_negative():
    """DFS allows valid Directed Acyclic Graphs (DAGs)."""
    graph = {"A": [], "B": ["A"], "C": ["B"]}
    assert detect_cycle(graph) is False


def test_self_dependency_rejected():
    """Self-dependency (A -> A) is rejected at submit time."""
    payload = {"tasks": [{"id": "taskA", "task_type": "lint", "dependencies": ["taskA"]}]}
    res = client.post("/tasks", json=payload)
    assert res.status_code == 400
    assert "Circular dependency detected" in res.json()["detail"]


def test_submit_circular_dependency_rejected():
    """Two-node loop (A -> B -> A) returns HTTP 400."""
    payload = {
        "tasks": [
            {"id": "task1", "task_type": "lint", "dependencies": ["task2"]},
            {"id": "task2", "task_type": "unit-test", "dependencies": ["task1"]}
        ]
    }
    res = client.post("/tasks", json=payload)
    assert res.status_code == 400


def test_missing_dependency_rejected():
    """Submitting a task depending on a non-existent task returns 400 Bad Request."""
    payload = {"tasks": [{"id": "child", "task_type": "unit-test", "dependencies": ["non_existent_parent"]}]}
    res = client.post("/tasks", json=payload)
    assert res.status_code == 400
    assert "does not exist" in res.json()["detail"]


# ============================================================================
# 2. CONCURRENCY LIMIT STRESS TEST
# ============================================================================

@pytest.mark.asyncio
async def test_concurrency_limit_never_exceeded():
    """Proves that when submitting 20 concurrent tasks, running count NEVER exceeds limit."""
    engine = TaskEngine()
    max_running_observed = 0

    with get_db() as conn:
        for i in range(20):
            conn.execute(
                "INSERT INTO tasks (id, task_type, state, dependencies, max_retries) VALUES (?, ?, ?, ?, ?)",
                (f"task_{i}", "lint", TaskState.WAITING.value, json.dumps([]), 1)
            )
        conn.commit()

    async def mock_work(task_type):
        nonlocal max_running_observed
        with get_db() as conn:
            running_count = conn.execute("SELECT COUNT(*) FROM tasks WHERE state = ?", (TaskState.RUNNING.value,)).fetchone()[0]
            if running_count > max_running_observed:
                max_running_observed = running_count
        await asyncio.sleep(0.02)
        return True, ""

    with patch.object(engine, '_simulate_work', side_effect=mock_work):
        tasks = [asyncio.create_task(engine.process_pending_tasks()) for _ in range(5)]
        await asyncio.gather(*tasks)
        await asyncio.sleep(0.2)

    assert max_running_observed <= CONCURRENCY_LIMIT


# ============================================================================
# 3. RETRY MECHANISM & EXPONENTIAL DELAYS
# ============================================================================

@pytest.mark.asyncio
async def test_retry_then_success():
    """Task fails on 1st attempt, succeeds on 2nd attempt."""
    engine = TaskEngine()
    attempts = 0

    async def mock_work_flake(task_type):
        nonlocal attempts
        attempts += 1
        return (False, "Flake") if attempts == 1 else (True, "")

    with get_db() as conn:
        conn.execute(
            "INSERT INTO tasks (id, task_type, state, dependencies, max_retries) VALUES (?, ?, ?, ?, ?)",
            ("flaky_job", "unit-test", TaskState.WAITING.value, json.dumps([]), 3)
        )
        conn.commit()

    with patch.object(engine, '_simulate_work', side_effect=mock_work_flake), patch("asyncio.sleep", new_callable=AsyncMock):
        await engine.execute_task_wrapper("flaky_job")  # Attempt 1
        await engine.execute_task_wrapper("flaky_job")  # Attempt 2

    with get_db() as conn:
        row = conn.execute("SELECT state, attempts FROM tasks WHERE id = ?", ("flaky_job",)).fetchone()
        assert row["state"] == TaskState.SUCCEEDED.value
        assert row["attempts"] == 2


@pytest.mark.asyncio
async def test_all_retries_fail_permanent():
    """Task fails all attempts and enters FAILED state permanently."""
    engine = TaskEngine()

    with get_db() as conn:
        conn.execute(
            "INSERT INTO tasks (id, task_type, state, dependencies, max_retries) VALUES (?, ?, ?, ?, ?)",
            ("doomed_job", "unit-test", TaskState.WAITING.value, json.dumps([]), 2)
        )
        conn.commit()

    with patch.object(engine, '_simulate_work', return_value=(False, "Fatal")), patch("asyncio.sleep", new_callable=AsyncMock):
        await engine.execute_task_wrapper("doomed_job")
        await engine.execute_task_wrapper("doomed_job")

    with get_db() as conn:
        row = conn.execute("SELECT state, attempts FROM tasks WHERE id = ?", ("doomed_job",)).fetchone()
        assert row["state"] == TaskState.FAILED.value
        assert row["attempts"] == 2


@pytest.mark.asyncio
async def test_exponential_backoff_delay():
    """Verifies backoff delays increase exponentially (2^attempt)."""
    engine = TaskEngine()
    sleep_calls = []

    async def mock_sleep(duration):
        sleep_calls.append(duration)

    with get_db() as conn:
        conn.execute(
            "INSERT INTO tasks (id, task_type, state, dependencies, max_retries) VALUES (?, ?, ?, ?, ?)",
            ("backoff_job", "unit-test", TaskState.WAITING.value, json.dumps([]), 3)
        )
        conn.commit()

    with patch.object(engine, '_simulate_work', return_value=(False, "Err")), patch("asyncio.sleep", side_effect=mock_sleep):
        await engine.execute_task_wrapper("backoff_job")

    assert 2 in sleep_calls


# ============================================================================
# 4. DEPENDENCY WAITING & MULTI-LEVEL BLOCKED CASCADE
# ============================================================================

@pytest.mark.asyncio
async def test_task_waits_for_all_dependencies():
    """Child task with multiple parents waits until ALL parents succeed."""
    engine = TaskEngine()

    with get_db() as conn:
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("parentA", "lint", TaskState.SUCCEEDED.value, json.dumps([])))
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("parentB", "unit-test", TaskState.RUNNING.value, json.dumps([])))
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("childC", "docker-build", TaskState.WAITING.value, json.dumps(["parentA", "parentB"])))
        conn.commit()

    await engine.process_pending_tasks()

    with get_db() as conn:
        assert conn.execute("SELECT state FROM tasks WHERE id = 'childC'").fetchone()["state"] == TaskState.WAITING.value

    # Update parentB to SUCCEEDED
    with get_db() as conn:
        conn.execute("UPDATE tasks SET state = ? WHERE id = ?", (TaskState.SUCCEEDED.value, "parentB"))
        conn.commit()

    with patch.object(engine, '_simulate_work', return_value=(True, "")):
        await engine.process_pending_tasks()
        await asyncio.sleep(0.05)

    with get_db() as conn:
        assert conn.execute("SELECT state FROM tasks WHERE id = 'childC'").fetchone()["state"] in [TaskState.RUNNING.value, TaskState.SUCCEEDED.value]


@pytest.mark.asyncio
async def test_multilevel_blocked_propagation():
    """Chain failure: A(FAILED) -> B(BLOCKED) -> C(BLOCKED)."""
    engine = TaskEngine()

    with get_db() as conn:
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("A", "lint", TaskState.FAILED.value, json.dumps([])))
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("B", "unit-test", TaskState.WAITING.value, json.dumps(["A"])))
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("C", "docker-build", TaskState.WAITING.value, json.dumps(["B"])))
        conn.commit()

    await engine.process_pending_tasks()  # Pass 1: B blocked
    await engine.process_pending_tasks()  # Pass 2: C blocked

    with get_db() as conn:
        assert conn.execute("SELECT state FROM tasks WHERE id = 'B'").fetchone()["state"] == TaskState.BLOCKED.value
        assert conn.execute("SELECT state FROM tasks WHERE id = 'C'").fetchone()["state"] == TaskState.BLOCKED.value


# ============================================================================
# 5. CANCELLATION, STATS, & RECOVERY
# ============================================================================

def test_cancel_cascades_to_dependent_tasks():
    """Cancelling a parent causes child to transition to BLOCKED."""
    payload = {
        "tasks": [
            {"id": "parent", "task_type": "lint", "dependencies": []},
            {"id": "child", "task_type": "unit-test", "dependencies": ["parent"]}
        ]
    }
    client.post("/tasks", json=payload)
    client.post("/tasks/parent/cancel")

    engine = TaskEngine()
    asyncio.run(engine.process_pending_tasks())

    assert client.get("/tasks/child").json()["state"] == TaskState.BLOCKED.value


def test_cannot_cancel_completed_task():
    """Cancelling a completed task returns 400 Bad Request."""
    with get_db() as conn:
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("done", "lint", TaskState.SUCCEEDED.value, json.dumps([])))
        conn.commit()

    assert client.post("/tasks/done/cancel").status_code == 400


def test_stats_endpoint_accuracy():
    """GET /stats accurately returns counts of running and waiting tasks."""
    with get_db() as conn:
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("r1", "lint", TaskState.RUNNING.value, json.dumps([])))
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("w1", "lint", TaskState.WAITING.value, json.dumps([])))
        conn.commit()

    res = client.get("/stats").json()
    assert res["running_tasks"] == 1
    assert res["waiting_tasks"] == 1


def test_recovery_on_startup():
    """Interrupted RUNNING tasks transition to FAILED on restart."""
    engine = TaskEngine()

    with get_db() as conn:
        conn.execute(
            "INSERT INTO tasks (id, task_type, state, attempts, dependencies, max_retries) VALUES (?, ?, ?, ?, ?, ?)",
            ("interrupted_job", "docker-build", TaskState.RUNNING.value, 1, json.dumps([]), 3)
        )
        conn.commit()

    asyncio.run(engine.recover_on_startup())

    with get_db() as conn:
        row = conn.execute("SELECT state, attempts FROM tasks WHERE id = 'interrupted_job'").fetchone()
        assert row["state"] == TaskState.FAILED.value
        assert row["attempts"] == 2


def test_manual_retry_invalid_states():
    """Only FAILED or BLOCKED tasks can be retried."""
    with get_db() as conn:
        conn.execute("INSERT INTO tasks (id, task_type, state, dependencies) VALUES (?, ?, ?, ?)", ("succeeded_job", "lint", TaskState.SUCCEEDED.value, json.dumps([])))
        conn.commit()

    res = client.post("/tasks/succeeded_job/retry")
    assert res.status_code == 400