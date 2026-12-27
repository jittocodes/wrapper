"""A small Python wrapper for native xyOps workflows."""

import json
import re
from collections import Counter
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from typing import Any

from xyops_api import publish
from xyops_schedule import schedule_trigger

JSON = dict[str, Any]


@dataclass
class Task:
    workflow: "Workflow"
    id: str
    source: str
    limits: list[JSON]

    def then(self, next_task: "Task", *, on: str = "success") -> "Task":
        if next_task.workflow is not self.workflow:
            raise ValueError("Tasks must belong to the same workflow")
        if on not in {"success", "complete"}:
            raise ValueError("Choose success or complete for the wire condition")
        self.workflow.edges[self.id, next_task.id] = on
        return next_task

    def __rshift__(self, next_task: "Task") -> "Task":
        return self.then(next_task)


class Workflow:
    def __init__(
        self, event_id: str, title: str, *, category: str = "general", target: str = "main",
        schedule: str | None = None, schedule_enabled: bool = True, timezone: str = "Etc/UTC",
        manual: bool = True, concurrency: int = 1, queue_size: int = 5,
    ) -> None:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", event_id):
            raise ValueError("Use lowercase letters, digits and underscores for event_id")
        if not manual and (not schedule or not schedule_enabled):
            raise ValueError("Enable a manual or scheduled trigger")
        if concurrency < 1 or queue_size < 0:
            raise ValueError("Concurrency must be positive and queue size must be nonnegative")
        self.id = event_id
        self.title = title
        self.category = category
        self.target = target
        self.limits = [
            {"type": "job", "enabled": True, "amount": concurrency},
            {"type": "queue", "enabled": True, "amount": queue_size},
            {"type": "retry", "enabled": True, "amount": 0},
        ]
        self.triggers = []
        if manual:
            self.triggers.append({"id": "manual", "type": "manual", "enabled": True})
        if schedule:
            self.triggers.append(schedule_trigger(schedule, timezone, schedule_enabled))
        self.fields: dict[str, JSON] = {}
        self.defaults: JSON = {}
        self.tasks: dict[str, Task] = {}
        self.edges: dict[tuple[str, str], str] = {}

    def _field(self, name: str, field_type: str, default: Any, value: Any) -> None:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", name) or name in {"constructor", "prototype"}:
            raise ValueError(f"Invalid field name: {name}")
        if name in self.fields:
            raise ValueError(f"Duplicate field: {name}")
        self.defaults[name] = default
        self.fields[name] = {"id": name, "title": name.replace("_", " ").title(),
                             "type": field_type, "value": value}

    def text(self, name: str, default: str = "") -> None:
        self._field(name, "text", default, default)

    def dropdown(self, name: str, choices: list[str]) -> None:
        if not choices or any(not re.fullmatch(r"[\w.-]+", choice, re.ASCII) for choice in choices):
            raise ValueError("Provide simple menu choices, with the default first")
        self._field(name, "select", choices[0], ", ".join(choices))

    def checkbox(self, name: str, default: bool = False) -> None:
        self._field(name, "checkbox", default, default)

    def python(
        self, task_id: str, script: str | Path, *, retries: int | None = None,
        retry_delay: int = 0, timeout: int | None = None,
    ) -> Task:
        return self._task(task_id, Path(script).read_text(encoding="utf-8"),
                          retries=retries, retry_delay=retry_delay, timeout=timeout)

    def dataflow(
        self, task_id: str, *, project_id: str | None = None, region: str | None = None,
        template: str | None = None, output_prefix: str | None = None, retries: int = 2,
    ) -> Task:
        settings = {
            "project_id": project_id, "region": region, "template": template,
            "output_prefix": output_prefix,
        }
        settings = {key: value for key, value in settings.items() if value is not None}
        return self._task(task_id, runtime_script("submit", f"settings={settings!r}"),
                          retries=retries, retry_delay=20, timeout=180)

    def sensor(self, task_id: str, *, timeout: int = 3600, interval: int = 20) -> Task:
        if timeout < 1 or interval < 1:
            raise ValueError("Sensor timeout and interval must be positive")
        return self._task(task_id, runtime_script("monitor", f"timeout={timeout}, interval={interval}"),
                          retries=0, timeout=timeout + 120)

    def _task(
        self, task_id: str, source: str, *, retries: int | None,
        timeout: int | None, retry_delay: int = 0,
    ) -> Task:
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", task_id):
            raise ValueError(f"Invalid task ID: {task_id}")
        if task_id in self.tasks:
            raise ValueError(f"Duplicate task ID: {task_id}")
        if retries is not None and retries < 0:
            raise ValueError("Retries cannot be negative")
        if retry_delay < 0:
            raise ValueError("Retry delay cannot be negative")
        if timeout is not None and timeout < 1:
            raise ValueError("Timeout must be positive")
        limits = []
        if retries is not None:
            limits.append({"type": "retry", "enabled": True, "amount": retries, "duration": retry_delay})
        if timeout is not None:
            limits.append({"type": "time", "enabled": True, "duration": timeout, "abort": True})
        if not source.startswith("#!"):
            source = "#!/usr/bin/env python3\n" + source
        compile(source, task_id, "exec")
        task = Task(self, task_id, source, limits)
        self.tasks[task_id] = task
        return task

    def compile(self) -> JSON:
        if not self.tasks:
            raise ValueError("Add at least one task")
        parents: dict[str, list[str]] = {task_id: [] for task_id in sorted(self.tasks)}
        for upstream, downstream in sorted(self.edges):
            parents[downstream].append(upstream)
        try:
            order = list(TopologicalSorter(parents).static_order())
        except CycleError as exc:
            raise ValueError("Workflow contains a cycle") from exc
        if any(len(upstream) > 1 for upstream in parents.values()):
            raise ValueError("Fan-in needs a native xyOps Join node; this wrapper supports chains and fan-out")

        roots = [task_id for task_id in order if not parents[task_id]]
        nodes: list[JSON] = []
        wires: list[JSON] = []
        triggers = self._triggers()
        for row, trigger in enumerate(triggers):
            nodes.append({"id": trigger["id"], "type": "trigger", "x": 100, "y": 150 + 120 * row})
            wires.extend(connection(trigger["id"], f"task_{root}") for root in roots)

        # One column per dependency level; sibling jobs occupy separate rows.
        depths: dict[str, int] = {}
        rows: Counter[int] = Counter()
        for task_id in order:
            upstream = parents[task_id]
            depth = depths[upstream[0]] + 1 if upstream else 0
            x = 370 + 270 * depth
            y = 150 + 330 * rows[depth]
            depths[task_id] = depth
            rows[depth] += 1

            task = self.tasks[task_id]
            node_id = f"task_{task_id}"
            nodes.append({
                "id": node_id, "type": "job", "x": x, "y": y,
                "data": {"label": task_id, "category": self.category, "targets": [self.target],
                         "algo": "random", "plugin": "shellplug", "params": {"script": task.source}},
            })
            for index, limit in enumerate(task.limits, 1):
                limit_id = f"limit_{task_id}_{limit['type']}"
                nodes.append({"id": limit_id, "type": "limit", "x": x, "y": y + 105 * index,
                              "data": dict(limit)})
                wires.append(connection(node_id, limit_id))
        for (upstream, downstream), condition in sorted(self.edges.items()):
            wires.append(connection(f"task_{upstream}", f"task_{downstream}", condition))
        return {
            "id": self.id, "title": self.title, "type": "workflow", "enabled": True,
            "category": self.category, "notes": f"Managed by portable starter: {self.id}.",
            "opts": ["preserve_sev"], "bubble": "leaf", "limits": self.limits,
            "fields": list(self.fields.values()), "triggers": triggers,
            "workflow": {"nodes": nodes, "connections": wires},
        }

    def _triggers(self) -> list[JSON]:
        triggers = [dict(trigger) for trigger in self.triggers]
        for trigger in triggers:
            if trigger["type"] == "schedule":
                trigger["params"] = dict(self.defaults)
        return triggers

    def publish(self, *, dry_run: bool = True) -> JSON:
        definition = self.compile()
        if dry_run:
            print(json.dumps(definition, indent=2))
            return definition
        return publish(definition)


def connection(source: str, dest: str, condition: str | None = None) -> JSON:
    wire = {"id": f"edge_{len(source)}_{source}_{dest}", "source": source, "dest": dest}
    if condition:
        wire["condition"] = condition
    return wire


def runtime_script(function: str, arguments: str) -> str:
    return (
        f"from xyops_poc.tasks import {function}\n"
        "from xyops_poc.xyops_protocol import run\n\n"
        f"raise SystemExit(run(lambda job: {function}(job, {arguments})))\n"
    )
