"""The four reporting steps; no scheduling or xyOps REST calls."""

import os
from hashlib import sha256
from typing import Literal

from pydantic import BaseModel, StrictBool

from .dataflow_client import DONE, DataflowClient, DataflowConfig, DataflowError, GcsPath, JobRef, PollTimeout
from .xyops_protocol import Job, Object, TaskFailure, emit


class ReportInputs(BaseModel):
    input_file: GcsPath
    dataset: Literal["daily", "test"] = "daily"
    simulate: StrictBool = True


def validate(job: Job) -> Object:
    return ReportInputs.model_validate(job.user_params).model_dump()


def submit(job: Job, settings: Object | None = None) -> Object:
    inputs = ReportInputs.model_validate(job.input.data)
    if not job.workflow and not inputs.simulate:
        raise TaskFailure("Live submission must run inside a workflow")
    key = f"{job.workflow.job}/{job.workflow.node}" if job.workflow else job.id
    name = "report-" + sha256(key.encode()).hexdigest()[:24]
    if inputs.simulate:
        return {
            "project_id": "simulated-project", "region": "us-central1",
            "job_id": f"simulated-{name}", "job_name": name, "simulate": True,
        }

    config = DataflowConfig.model_validate({
        key: os.environ[f"DATAFLOW_{key.upper()}"]
        for key in DataflowConfig.model_fields if f"DATAFLOW_{key.upper()}" in os.environ
    } | (settings or {}))
    parameters = {
        "inputFile": inputs.input_file,
        "output": f"{config.output_prefix.rstrip('/')}/{inputs.dataset}/{name}",
    }
    emit(status=f"Submitting or recovering Dataflow job {name}")
    try:
        with DataflowClient.adc_session() as session:
            ref = DataflowClient(session).submit(config, name, parameters, retry=job.retry_count > 0)
    except DataflowError as exc:
        raise TaskFailure(str(exc), {"job_name": name, "outcome": "submission_unconfirmed"}) from exc
    return {**ref.model_dump(), "simulate": False}


def monitor(job: Job, *, timeout: int = 3600, interval: int = 20) -> Object:
    data = job.input.data
    ref = JobRef.model_validate(data)
    if data.get("simulate") is True:
        return {**data, "state": DONE}
    try:
        with DataflowClient.adc_session() as session:
            state = DataflowClient(session).wait(
                ref, timeout=timeout, interval=interval,
                on_state=lambda value: emit(status=f"Dataflow {ref.job_id}: {value}"),
            )
    except DataflowError as exc:
        state = "MONITOR_TIMEOUT" if isinstance(exc, PollTimeout) else "MONITOR_ERROR"
        raise TaskFailure(str(exc), {**data, "state": state}) from exc
    result = {**data, "state": state}
    if state != DONE:
        raise TaskFailure(f"Dataflow {ref.job_id} ended in {state}", result)
    return result


def report(job: Job) -> Object:
    data = job.input.data
    ref = JobRef.model_validate(data)
    state = data.get("state")
    simulation = data.get("simulate") is True
    if not isinstance(state, str) or not state:
        raise TaskFailure("Monitor did not report a Dataflow state")
    result = {
        **ref.model_dump(), "state": state, "simulate": simulation,
        "outcome": "failed" if state != DONE else "simulated" if simulation else "succeeded",
    }
    if state != DONE:
        raise TaskFailure(f"Dataflow {ref.job_id}: {state}", result)
    return result
