from enum import Enum
from pydantic import BaseModel, Field
from typing import List, Optional
from datetime import datetime

class TaskState(str, Enum):
    WAITING = "WAITING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    BLOCKED = "BLOCKED"
    CANCELLED = "CANCELLED"

class TaskCreate(BaseModel):
    id: str
    task_type: str = "unit-test"
    dependencies: List[str] = Field(default_factory=list)
    max_retries: int = 3

class PipelineSubmit(BaseModel):
    tasks: List[TaskCreate]