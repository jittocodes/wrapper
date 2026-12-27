"""The subset of the xyOps Wire Protocol used by the Shell Script jobs."""

import json
import sys
from collections.abc import Callable
from typing import Any

from pydantic import BaseModel, Field, ValidationError

Object = dict[str, Any]


class WorkflowContext(BaseModel):
    job: str
    node: str = ""
    params: Object = Field(default_factory=dict)


class JobInput(BaseModel):
    data: Object = Field(default_factory=dict)


class Job(BaseModel):
    xy: int
    id: str
    params: Object = Field(default_factory=dict)
    input: JobInput = Field(default_factory=JobInput)
    workflow: WorkflowContext | None = None
    retry_count: int = Field(default=0, ge=0)

    @property
    def user_params(self) -> Object:
        return self.workflow.params if self.workflow else self.params


class TaskFailure(Exception):
    def __init__(self, message: str, data: Object | None = None) -> None:
        super().__init__(message)
        self.data = data


def emit(**message: Any) -> None:
    print(json.dumps({"xy": 1, **message}, separators=(",", ":"), allow_nan=False), flush=True)


def run(task: Callable[[Job], Object]) -> int:
    try:
        job = Job.model_validate_json(sys.stdin.readline())
        if job.xy != 1:
            raise TaskFailure("Unsupported xyOps Wire Protocol version")
        data = task(job)
    except ValidationError as exc:
        # Do not echo input values: the job envelope can contain secrets.
        fields = ", ".join(".".join(map(str, err["loc"])) for err in exc.errors())
        emit(complete=True, code=1, description=f"Invalid or missing fields: {fields}")
        return 1
    except TaskFailure as exc:
        if exc.data is not None:
            emit(data=exc.data)
        emit(complete=True, code=1, description=str(exc))
        return 1
    emit(data=data)
    emit(complete=True, code=0)
    return 0
