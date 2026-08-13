from fastapi import FastAPI, HTTPException
from contextlib import asynccontextmanager
import asyncio
import json
from app.database import init_db, get_db
from app.models import PipelineSubmit, TaskState
from app.engine import TaskEngine, detect_cycle, CONCURRENCY_LIMIT

engine = TaskEngine()

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    loop_task = asyncio.create_task(engine.run_loop())
    yield
    engine._running = False

app = FastAPI(title="CI/CD Task Engine API", lifespan=lifespan)

@app.get("/tasks")
def list_tasks():
    with get_db() as conn:
        rows = conn.execute("SELECT * FROM tasks ORDER BY created_at DESC").fetchall()
    tasks = []
    for row in rows:
        t = dict(row)
        t["dependencies"] = json.loads(t["dependencies"])
        tasks.append(t)
    return {"total_tasks": len(tasks), "tasks": tasks}

@app.post("/tasks")
def submit_pipeline(pipeline: PipelineSubmit):
    with get_db() as conn:
        existing = conn.execute("SELECT id, dependencies FROM tasks").fetchall()
        
    dep_graph = {row['id']: json.loads(row['dependencies']) for row in existing}
    new_ids = {t.id for t in pipeline.tasks}
    
    # 1. Check duplicate task IDs
    for t in pipeline.tasks:
        if t.id in dep_graph:
            raise HTTPException(status_code=400, detail=f"Task {t.id} already exists.")
        
    # 2. Check for missing dependencies
    all_known_ids = set(dep_graph.keys()).union(new_ids)
    for t in pipeline.tasks:
        for dep in t.dependencies:
            if dep not in all_known_ids:
                raise HTTPException(status_code=400, detail=f"Dependency '{dep}' does not exist.")
        dep_graph[t.id] = t.dependencies

    # 3. Circular Dependency Check (handles self-loops, 2-node, and 3-node cycles)
    if detect_cycle(dep_graph):
        raise HTTPException(status_code=400, detail="Circular dependency detected. Submission rejected.")

    with get_db() as conn:
        for t in pipeline.tasks:
            conn.execute(
                "INSERT INTO tasks (id, task_type, state, dependencies, max_retries) VALUES (?, ?, ?, ?, ?)",
                (t.id, t.task_type, TaskState.WAITING.value, json.dumps(t.dependencies), t.max_retries)
            )
        conn.commit()
    return {"message": "Submitted successfully", "task_ids": [t.id for t in pipeline.tasks]}

@app.get("/tasks/{task_id}")
def get_status(task_id: str):
    with get_db() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Task not found")
    res = dict(row)
    res['dependencies'] = json.loads(res['dependencies'])
    return res

@app.post("/tasks/{task_id}/cancel")
def cancel_task(task_id: str):
    with get_db() as conn:
        row = conn.execute("SELECT state FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Task not found")
        if row['state'] in [TaskState.SUCCEEDED.value, TaskState.FAILED.value]:
            raise HTTPException(status_code=400, detail="Cannot cancel completed task")
        
        conn.execute("UPDATE tasks SET state = ?, error_message = 'Cancelled by user' WHERE id = ?", (TaskState.CANCELLED.value, task_id))
        conn.commit()
    return {"message": f"Task {task_id} cancelled"}

@app.get("/stats")
def get_stats():
    with get_db() as conn:
        running = conn.execute("SELECT COUNT(*) FROM tasks WHERE state = ?", (TaskState.RUNNING.value,)).fetchone()[0]
        waiting = conn.execute("SELECT COUNT(*) FROM tasks WHERE state = ?", (TaskState.WAITING.value,)).fetchone()[0]
    return {"running_tasks": running, "waiting_tasks": waiting, "concurrency_limit": CONCURRENCY_LIMIT}

@app.post("/tasks/{task_id}/retry")
def manual_retry(task_id: str):
    with get_db() as conn:
        row = conn.execute("SELECT state FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Task not found")
        if row['state'] not in [TaskState.FAILED.value, TaskState.BLOCKED.value]:
            raise HTTPException(status_code=400, detail="Only FAILED or BLOCKED tasks can be manually retried")
        
        conn.execute("UPDATE tasks SET state = ?, error_message = NULL WHERE id = ?", (TaskState.WAITING.value, task_id))
        conn.commit()
    return {"message": f"Task {task_id} reset to WAITING"}