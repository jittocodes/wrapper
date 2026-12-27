# Portable xyOps wrapper starter

Copy this entire directory into another repo. The wrapper has no
dependencies for dry-run; use Python 3.11 or later.

```bash
cd starter
python workflow.py
```

This prints the native xyOps JSON for **validate → submit → monitor → report**
without credentials or a running server.

**Edit [`workflow.py`](workflow.py).** It declares the tasks, inputs, target
and schedule. Use `>>` for success and `.then(..., on="complete")` to run
after failure too.

The complete implementation is in this folder:

| File | Purpose |
|---|---|
| [`xyops.py`](xyops.py) | Workflow and task definitions; builds native xyOps JSON |
| [`xyops_schedule.py`](xyops_schedule.py) | Converts five-field cron to native triggers |
| [`xyops_api.py`](xyops_api.py) | Creates or updates by event ID |
| `xyops_poc/`, `validate.py`, `report.py` | Python code that runs on xySat workers |

To save it to an approved xyOps instance, set `XYOPS_BASE_URL` and
`XYOPS_API_KEY` and run `python workflow.py --publish`. Set `category`
and `target` in `workflow.py` to IDs on that instance. The key needs
permission to set the stock Shell Script plugin's locked script field.
On each xySat worker, run `python -m pip install .` from this directory
using the interpreter on xySat's `PATH`. Open **Workflows → Starter: Daily
reporting** and run with **Simulate** checked to test without Google.

For an authorized live run, configure `DATAFLOW_PROJECT_ID`, `DATAFLOW_REGION`,
`DATAFLOW_TEMPLATE` and `DATAFLOW_OUTPUT_PREFIX` on workers, then uncheck
**Simulate**. Workers use Google ADC and an existing batch Flex Template
with `inputFile` and `output` string parameters. The submit retry looks for
the existing job by name and never sends another launch request. Monitoring
polls in a worker process; only `JOB_STATE_DONE` counts as processing success.

The example schedule is disabled until you enable it in Python. The wrapper
supports manual/scheduled runs, text/menu/checkbox inputs, native concurrency/
queue limits, task retries, chains and fan-out. Fan-in requires a native Join
controller and is outside the wrapper.
