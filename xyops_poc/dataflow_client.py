"""Regional Dataflow REST calls using Google Application Default Credentials."""

import time
from collections.abc import Callable
from typing import Annotated, Any
from urllib.parse import quote

import google.auth
import requests
from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from pydantic import BaseModel, Field, StringConstraints

API = "https://dataflow.googleapis.com/v1b3"
SCOPE = "https://www.googleapis.com/auth/cloud-platform"
DONE = "JOB_STATE_DONE"
TERMINAL = {
    DONE, "JOB_STATE_FAILED", "JOB_STATE_CANCELLED", "JOB_STATE_DRAINED",
    "JOB_STATE_UPDATED",
}
TRANSIENT = {408, 429, 500, 502, 503, 504}
GcsPath = Annotated[str, StringConstraints(pattern=r"^gs://[^/\s]+/\S+$")]
Project = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")]
Region = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9-]+[0-9]$")]


class DataflowError(Exception):
    def __init__(self, message: str, *, transient: bool = False) -> None:
        super().__init__(message)
        self.transient = transient


class PollTimeout(DataflowError):
    pass


class DataflowConfig(BaseModel):
    project_id: Project
    region: Region
    template: GcsPath
    output_prefix: GcsPath
    worker_service_account: str | None = None
    subnetwork: str | None = None
    temp_location: GcsPath | None = None
    staging_location: GcsPath | None = None
    private_workers: bool = True

    def environment(self) -> dict[str, str]:
        options = {
            "serviceAccountEmail": self.worker_service_account,
            "subnetwork": self.subnetwork,
            "tempLocation": self.temp_location,
            "stagingLocation": self.staging_location,
            "ipConfiguration": "WORKER_IP_PRIVATE" if self.private_workers else None,
        }
        return {key: value for key, value in options.items() if value}


class JobRef(BaseModel):
    project_id: Project
    region: Region
    job_id: str = Field(min_length=1)
    job_name: str = Field(min_length=1)


class DataflowClient:
    def __init__(self, session: requests.Session) -> None:
        self.session = session

    @staticmethod
    def adc_session() -> AuthorizedSession:
        try:
            credentials, _ = google.auth.default(scopes=[SCOPE])
        except GoogleAuthError as exc:
            raise DataflowError("Could not load Google Application Default Credentials") from exc
        # Do not replay a launch request, even on an authentication error.
        return AuthorizedSession(credentials, max_refresh_attempts=0, refresh_timeout=10)

    def _request(self, method: str, url: str, *, timeout: float = 30, **kwargs: Any) -> dict[str, Any]:
        try:
            response = self.session.request(
                method, url, timeout=timeout, allow_redirects=False, **kwargs,
            )
        except (requests.Timeout, requests.ConnectionError) as exc:
            raise DataflowError("Dataflow connection failed or timed out", transient=True) from exc
        except (requests.RequestException, GoogleAuthError) as exc:
            raise DataflowError("Dataflow request or authentication failed") from exc
        if not 200 <= response.status_code < 300:
            raise DataflowError(
                f"Dataflow {method} returned HTTP {response.status_code}",
                transient=response.status_code in TRANSIENT,
            )
        try:
            result = response.json()
        except ValueError as exc:
            raise DataflowError("Dataflow returned invalid JSON") from exc
        if not isinstance(result, dict):
            raise DataflowError("Expected a Dataflow response object")
        return result

    @staticmethod
    def _region(project_id: str, region: str) -> str:
        return f"{API}/projects/{project_id}/locations/{region}"

    def _find_job(self, base: str, name: str) -> str | None:
        params = {"name": name, "filter": "ALL"}
        matches = set()
        tokens = set()
        while True:
            result = self._request("GET", f"{base}/jobs", params=dict(params))
            for job in result.get("jobs", []):
                if job.get("name") == name and job.get("id"):
                    matches.add(job["id"])
            token = result.get("nextPageToken")
            if not token:
                break
            if token in tokens:
                raise DataflowError("Dataflow returned a repeated jobs page token")
            tokens.add(token)
            params["pageToken"] = token
        if len(matches) > 1:
            raise DataflowError(f"Multiple Dataflow jobs named {name}; reconcile manually")
        return next(iter(matches), None)

    def submit(
        self, config: DataflowConfig, name: str, parameters: dict[str, str], *, retry: bool = False,
    ) -> JobRef:
        base = self._region(config.project_id, config.region)
        job_id = self._find_job(base, name)
        if not job_id:
            if retry:
                raise DataflowError(f"No visible Dataflow job named {name}; retry will not resubmit")
            launch = {"jobName": name, "containerSpecGcsPath": config.template, "parameters": parameters}
            if environment := config.environment():
                launch["environment"] = environment
            try:
                result = self._request(
                    "POST", f"{base}/flexTemplates:launch", json={"launchParameter": launch}, timeout=60,
                )
                job = result.get("job")
                job_id = job.get("id") if isinstance(job, dict) else None
                if not isinstance(job_id, str) or not job_id:
                    raise DataflowError("Dataflow did not return a job ID")
            except DataflowError as exc:
                raise DataflowError(f"{exc}; reconcile job name {name} before rerunning") from exc
        return JobRef(project_id=config.project_id, region=config.region, job_id=job_id, job_name=name)

    def wait(
        self, job: JobRef, *, timeout: float, interval: float,
        on_state: Callable[[str], None] | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> str:
        if timeout <= 0 or interval <= 0:
            raise ValueError("Poll timeout and interval must be positive")
        url = f"{self._region(job.project_id, job.region)}/jobs/{quote(job.job_id, safe='')}"
        deadline = clock() + timeout
        last = "no status received"
        while (remaining := deadline - clock()) > 0:
            try:
                result = self._request("GET", url, timeout=min(30, remaining))
                state = result.get("currentState", "JOB_STATE_UNKNOWN")
                if not isinstance(state, str):
                    raise DataflowError("Dataflow returned an invalid job state")
                last = state
            except DataflowError as exc:
                if not exc.transient:
                    raise
                last = f"poll error: {exc}"
            if on_state:
                on_state(last)
            if last in TERMINAL:
                return last
            sleep(max(0, min(interval, deadline - clock())))
        raise PollTimeout(f"Timed out monitoring {job.job_id}; last observation: {last}")
