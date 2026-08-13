import asyncio
import random
import json
import logging
from typing import List, Dict, Tuple
from app.database import get_db
from app.models import TaskState

logger = logging.getLogger(__name__)

# Configurable Concurrency Limit
CONCURRENCY_LIMIT = 3
semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)

def detect_cycle(tasks_dict: Dict[str, List[str]]) -> bool:
    """Detects cycles in task dependencies using DFS with 3-color marking."""
    visited = {}  # 0: unvisited, 1: visiting, 2: visited

    def dfs(node):
        visited[node] = 1
        for dep in tasks_dict.get(node, []):
            if dep not in tasks_dict:
                continue
            if visited.get(dep, 0) == 1:
                return True
            if visited.get(dep, 0) == 0 and dfs(dep):
                return True
        visited[node] = 2
        return False

    for node in tasks_dict:
        if visited.get(node, 0) == 0:
            if dfs(node):
                return True
    return False

class TaskEngine:
    def __init__(self):
        self._running = False

    async def recover_on_startup(self):
        """Fixes interrupted tasks from process crash/restart."""
        with get_db() as conn:
            conn.execute("""
                UPDATE tasks 
                SET state = ?, attempts = attempts + 1, error_message = 'Interrupted by service restart'
                WHERE state = ?
            """, (TaskState.FAILED.value, TaskState.RUNNING.value))
            conn.commit()

    async def run_loop(self):
        self._running = True
        await self.recover_on_startup()
        
        while self._running:
            await self.process_pending_tasks()
            await asyncio.sleep(0.5)

    async def process_pending_tasks(self):
        with get_db() as conn:
            rows = conn.execute("SELECT * FROM tasks").fetchall()
            tasks = {row['id']: dict(row) for row in rows}

        for task_id, task in tasks.items():
            if task['state'] != TaskState.WAITING.value:
                continue

            deps = json.loads(task['dependencies'])
            dep_states = [tasks[d]['state'] for d in deps if d in tasks]
            
            # Cascade failure if parent task fails, cancels, or blocks
            if any(s in [TaskState.FAILED.value, TaskState.BLOCKED.value, TaskState.CANCELLED.value] for s in dep_states):
                self._update_task_state(task_id, TaskState.BLOCKED.value, "Dependency failed or was cancelled")
                continue

            # Core Requirement: Run ONLY if all dependencies succeeded
            if all(s == TaskState.SUCCEEDED.value for s in dep_states):
                asyncio.create_task(self.execute_task_wrapper(task_id))

    async def execute_task_wrapper(self, task_id: str):
        # Acquire slot bound by concurrency limit
        async with semaphore:
            with get_db() as conn:
                row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
                if not row or row['state'] != TaskState.WAITING.value:
                    return

            self._update_task_state(task_id, TaskState.RUNNING.value)
            success, err = await self._simulate_work(row['task_type'])
            
            with get_db() as conn:
                current = conn.execute("SELECT attempts, max_retries FROM tasks WHERE id = ?", (task_id,)).fetchone()
                attempts = current['attempts'] + 1
                max_retries = current['max_retries']

            if success:
                self._update_task_state(task_id, TaskState.SUCCEEDED.value, attempts=attempts)
            else:
                if attempts < max_retries:
                    delay = 2 ** attempts  # Exponential backoff
                    self._update_task_state(task_id, TaskState.WAITING.value, attempts=attempts, error=f"Attempt {attempts} failed: {err}")
                    await asyncio.sleep(delay)
                else:
                    self._update_task_state(task_id, TaskState.FAILED.value, attempts=attempts, error=f"Failed permanently after {attempts} attempts")

    async def _simulate_work(self, task_type: str) -> Tuple[bool, str]:
        configs = {
            "lint": (1, 0.05),
            "unit-test": (2, 0.15),
            "docker-build": (4, 0.10),
            "deploy-staging": (3, 0.20)
        }
        duration, fail_rate = configs.get(task_type, (2, 0.1))
        await asyncio.sleep(duration)
        if random.random() < fail_rate:
            return False, "Simulated execution error"
        return True, ""

    def _update_task_state(self, task_id: str, state: str, error: str = None, attempts: int = None):
        with get_db() as conn:
            if attempts is not None:
                conn.execute("UPDATE tasks SET state = ?, error_message = ?, attempts = ? WHERE id = ?", (state, error, attempts, task_id))
            else:
                conn.execute("UPDATE tasks SET state = ?, error_message = ? WHERE id = ?", (state, error, task_id))
            conn.commit()