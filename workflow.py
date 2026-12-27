"""Validate, submit, monitor and report a Dataflow batch job."""

import argparse
from pathlib import Path

from xyops import Workflow

HERE = Path(__file__).resolve().parent


def build_workflow() -> Workflow:
    workflow = Workflow(
        "starter_daily_reporting", "Starter: Daily reporting",
        schedule="0 2 * * *", schedule_enabled=False,
        category="general", target="main",
    )
    workflow.text("input_file", "gs://poc-input/demo.txt")
    workflow.dropdown("dataset", ["daily", "test"])
    workflow.checkbox("simulate", True)

    validate = workflow.python("validate", HERE / "validate.py")
    submit = workflow.dataflow("submit")
    monitor = workflow.sensor("monitor")
    report = workflow.python("report", HERE / "report.py")

    validate >> submit >> monitor
    monitor.then(report, on="complete")
    return workflow


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true", help="Save the workflow to xyOps")
    args = parser.parse_args()

    try:
        event = build_workflow().publish(dry_run=not args.publish)
        if args.publish:
            print(f"Published {event['id']} (revision {event['revision']})")
    except (OSError, ValueError, RuntimeError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
