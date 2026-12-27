"""Create or update a workflow by its stable event ID."""

import json
import os
from contextlib import closing
from http.client import HTTPConnection, HTTPSConnection
from typing import Any
from urllib.parse import urlencode, urlsplit

JSON = dict[str, Any]


def publish(definition: JSON) -> JSON:
    url = urlsplit(os.getenv("XYOPS_BASE_URL", ""))
    key = os.getenv("XYOPS_API_KEY", "")
    if not url.hostname or url.username is not None or url.query or url.fragment or not key:
        raise ValueError("Set XYOPS_BASE_URL and XYOPS_API_KEY before publishing")
    if url.scheme == "https":
        connection = HTTPSConnection(url.hostname, url.port, timeout=30)
    elif url.scheme == "http" and url.hostname in {"localhost", "127.0.0.1", "::1"}:
        connection = HTTPConnection(url.hostname, url.port, timeout=30)
    else:
        raise ValueError("Use HTTPS for a remote xyOps instance")

    headers = {"X-API-Key": key, "Content-Type": "application/json"}
    base = f"{url.path.rstrip('/')}/api/app"
    event_id = definition["id"]
    query = urlencode({"id": event_id})
    with closing(connection):
        connection.request("GET", f"{base}/get_event/v1?{query}", headers=headers)
        saved = read_event(connection, allow_missing=True)
        if saved is None:
            operation, payload = "create_event", definition
        else:
            if saved.get("type") != "workflow" or saved.get("notes") != definition["notes"]:
                raise RuntimeError(f"Event {event_id} is not owned by this starter")
            changes = {name: value for name, value in definition.items()
                       if name not in {"id", "type"} and saved.get(name) != value}
            if not changes:
                return saved
            if not saved.get("revision"):
                raise RuntimeError(f"Event {event_id} has no revision")
            operation = "update_event"
            payload = {"id": event_id, "revision": saved["revision"], **changes}
        connection.request("POST", f"{base}/{operation}/v1", json.dumps(payload), headers)
        saved = read_event(connection)
        if saved is None or saved.get("id") != event_id:
            raise RuntimeError(f"Unexpected response for {event_id}")
        if scripts(saved) != scripts(definition):
            raise RuntimeError("Saved scripts differ from the preview; check Shell Script permissions")
        return saved


def read_event(connection: HTTPConnection, *, allow_missing: bool = False) -> JSON | None:
    response = connection.getresponse()
    body = json.loads(response.read())
    if not isinstance(body, dict):
        raise RuntimeError(f"Expected an xyOps JSON object (HTTP {response.status})")
    if allow_missing and response.status in {200, 404} and body.get("code") == "notfound":
        return None
    if not 200 <= response.status < 300 or body.get("code") != 0 or not isinstance(body.get("event"), dict):
        raise RuntimeError(f"xyOps HTTP {response.status}: {body.get('description', 'unexpected response')}")
    return body["event"]


def scripts(event: JSON) -> dict[str, str | None]:
    return {
        node["id"]: node["data"].get("params", {}).get("script")
        for node in event.get("workflow", {}).get("nodes", []) if node["type"] == "job"
    }
