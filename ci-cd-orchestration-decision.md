# CI/CD & Workflow Orchestration — Decision Record

**Status:** Shortlisted for proof of concept, not approved for production.

## Requirements

- Replace Jenkins (CI/CD) and Azkaban (orchestration).
- Self-host on private GCE VMs; no mandatory paid features or Kubernetes.
- Reduce annual infrastructure cost from $6,000 to $3,000 or less.
- Two teams, approximately 10 users, dev/staging/prod, Bitbucket now and possibly GitHub later.
- Python-first workflows; thin YAML calling shared Python libraries is acceptable for CI/CD.
- Native UI with readable manual inputs, logs, scheduling, retries, dependencies, concurrency limits and auditability.
- Handle at least four concurrent workflows with around 1,000 subtasks each; validate larger-team loads.
- Active development, credible production evidence, no custom frontend.

## Shortlist

| | xyOps + Python wrapper | Crow CI + Temporal OSS |
|---|---|---|
| Approach | One platform | Two dedicated platforms |
| License | BSD-3-Clause | Apache-2.0 + MIT |
| Workflow code | Custom translation layer | Native Python/Java with Temporal |
| CI/CD | Requires additional Git/deployment integration | Crow provides Git-driven pipelines and manual inputs |
| UI | Unified visual UI | Separate built-in UIs |
| Maintenance | Less infrastructure, more custom code | More infrastructure, less custom workflow code |
| Production evidence | Large-scale evidence not established | Strong for Temporal; Crow needs validation |
| Cost | Not benchmarked | Not benchmarked |

### Option A: xyOps

Chosen initially because it has no feature paywall, supports visual workflows, scheduling, job inputs, monitoring, SSO and REST APIs. Paid support is optional.

**Why a wrapper?** xyOps executes Python, but its workflow graph is not natively defined using Python. A thin framework would translate Python task/dependency definitions into xyOps workflow objects through its API, so Git-managed definitions appear in its UI. We would own registration, updates and version reconciliation.

**Why deprioritized?** Custom framework maintenance, additional Git/CI integration, and insufficient independent evidence at our target scale.

### Option B: Crow CI + Temporal — preferred PoC

**Crow CI replaces Jenkins:** Native manual forms (dropdowns, required inputs, defaults), Git events, container execution, and API/CLI-triggered downstream pipelines. Use small YAML files invoking shared Python code for password rotation, GCP deployments and notifications. Crow is a 2025 Woodpecker fork; its lineage is not proof of Crow's production maturity.

**Temporal replaces Azkaban:** Native Python/Java workflow and activity definitions, durable state, retries, timers, scheduling, worker concurrency, task queues and execution history. Build reusable Dataflow/BigQuery activities without translating workflow graphs. Its UI is execution-oriented rather than a visual DAG editor.

**Production evidence:** Loop reports over 1 billion billable Temporal actions per month and over 60% lower cost per action after moving to self-hosting. Their infrastructure is not equivalent to our VM budget.

## Why alternatives were dropped

| Tool | Main reason |
|---|---|
| Windmill | Enterprise feature gates, workspace/Git Sync restrictions and governance limitations. |
| Kestra | YAML-first workflow definitions; enterprise-gated audit and governance. |
| Airflow | Operational overhead and unsuitable input UX; explicitly excluded. |
| Azkaban | Existing tool being replaced. |
| Dagster | Audit logs gated in Dagster+ Pro; asset-centric model less directly suited to the migration. |
| Prefect | Enterprise audit/RBAC capabilities not available in the same turnkey OSS setup; explicitly excluded. |
| Hatchet | Full self-hosted audit/governance and target-scale production evidence not established. |
| DolphinScheduler | Older platform; user preferred newer tools and a different developer experience. |
| DBOS | Full free management UI and audit capabilities not established. |
| Conductor | Complete OSS governance/audit fit not established. |
| JS7 | Structured configuration rather than native Python workflows. |
| Jenkins | Existing maintenance burden; explicitly excluded. |
| Woodpecker CI | Crow's documented manual input forms better fit operations pipelines. |
| Buildbot | Mature Python CI, but UI/input experience did not meet expectations without potential customization. |
| CircleCI | Not a fully open-source self-hosted CI server. |
| GitHub Actions / Bitbucket Pipelines | Explicitly excluded. |
| Dagger | Pipeline-as-code engine, not a standalone CI server with the required inputs UI. |

## Proposed deployment

```text
Bitbucket / GitHub
  |-- Crow CI + agents    -> shared Python deployment / rotation library
  |-- Temporal + workers -> Python workflows (Dataflow, BigQuery, etc.)

Private GCE infrastructure
  |-- PostgreSQL (separate databases and credentials)
  |-- Corporate identity provider + authorization
  |-- Central audit and execution logging
  |-- Prometheus / Grafana if needed
```

A private VM is not an authorization boundary by itself. Audit logs must identify authenticated users; ordinary execution logs are not equivalent to audit logs. Temporal Principal Attribution is public preview and does not cover every operation. Crow's comprehensive administrative audit coverage remains unverified. Logging/identity integration and GCP usage may incur costs even when software licenses are free.

## Acceptance tests before committing

- [ ] Verify Crow compatibility with our Bitbucket deployment and native manual input forms.
- [ ] Rotate Cloud SQL credentials, update Secret Manager, notify users and trigger a downstream pipeline without exposing secrets.
- [ ] Run four simultaneous Temporal workflows of 1,000 subtasks each; test retries, worker restarts, concurrency limits and larger-team load.
- [ ] Verify team/environment isolation and authenticated audit records, including administrative actions.
- [ ] Benchmark combined VM, database, storage, logging and worker costs against $250/month.

**Decision:** Start with Crow CI + Temporal OSS. Keep xyOps as a fallback if the combined stack fails the acceptance tests. Do not commit to a custom wrapper or production migration until those results are known.

## Sources

- [xyOps repository and licensing](https://github.com/pixlcore/xyops)
- [Crow CI documentation](https://docs.crowci.com/)
- [Crow manual pipeline inputs](https://docs.crowci.com/v6-0/usage/pipelines/)
- [Temporal repository](https://github.com/temporalio/temporal)
- [Temporal principal attribution](https://docs.temporal.io/principal-attribution)
- [Loop's self-hosted Temporal production experience](https://www.loop.com/engineering-blog/temporal-at-loop---evolution-and-scaling)
- [Windmill feature comparison](https://www.windmill.dev/pricing)
- [Kestra audit logs](https://kestra.io/docs/enterprise/governance/audit-logs)
- [Dagster+ audit logs](https://main.archive.dagster-docs.io/docs/deployment/dagster-plus/authentication-and-access-control/rbac/audit-logs)
- [Prefect OSS vs Cloud](https://www.prefect.io/compare/prefect-oss)
