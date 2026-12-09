# Genie Agent Optimization Workflow

A prototype workflow that automatically improves the accuracy of a [Databricks Genie Agent](https://docs.databricks.com/aws/en/genie-agents/) by running a closed-loop pipeline: snapshot the space, validate the benchmark set, measure baseline accuracy, apply optimization "levers," and re-evaluate until a target accuracy is reached (or rounds are exhausted).

The pipeline is a 5-task Databricks job that mixes standard notebook tasks with **Genie Code automations** (agentic tasks driven by natural-language prompts). All run state is passed between tasks through a Delta artifacts table.

## Pipeline

```
intake_and_snapshot   (notebook)      → fetch space config, write run manifest + snapshot
        ↓
benchmark_qc          (Genie Code)    → validate / repair the benchmark question set
        ↓
begin_baseline_run    (notebook)      → start the benchmark eval run, poll to completion, record status + accuracy
        ↓
optimize              (Genie Code)    → analyze failures, apply levers, re-evaluate in a loop
        ↓
publish_and_audit     (notebook)      → compile audit report, write final run summary
```

Each task writes a row to `<catalog>.<schema>.genie_agent_optimization_workflow_artifacts` keyed by `run_id`, which is how downstream tasks (including the Genie Code prompts) read the prior task's output.

### Tasks

| Task | Type | What it does |
|------|------|--------------|
| `intake_and_snapshot` | Notebook | Fetches the full serialized Space, computes its canonical SHA-256 hash, carries forward workflow-generated benchmark provenance from prior successful QC tasks, and writes `run_manifest` + `space_config_snapshot` artifacts. |
| `benchmark_qc` | Genie Code | Reviews every benchmark against an explicit question/SQL rubric and executes gold SQL independently of Genie's current answer. Depending on `benchmark_policy` (see [Benchmark policies](#benchmark-policies)) it excludes bad benchmarks, repairs them without changing intent, or adds coverage-focused benchmarks up to `min_benchmarks` when at least 10 verified human-authored benchmarks remain valid. Generated provenance persists across runs. Full-replacement updates use hash preconditions, verification, and conditional rollback. |
| `begin_baseline_run` | Notebook | Requires a nonempty `approved_benchmark_question_ids` list from QC, starts a Genie benchmark eval run (`genie_create_eval_run`) on those questions, and polls it to completion. It paginates the result list and requires exactly the approved benchmark IDs—no missing, duplicate, or extra results—before writing a successful `baseline_run`. |
| `optimize` | Genie Code | Iterative loop (up to `max_rounds`) that triages failures, selects one generalizable root-cause cluster, applies the smallest enabled Space-scoped lever, optionally spot-checks it, and re-evaluates the exact baseline benchmark set. Full-replacement mutations use hash preconditions and conditional rollback so concurrent edits are not overwritten. Stops on target accuracy, round exhaustion, diminishing returns, or no actionable failures. |
| `publish_and_audit` | Notebook | Runs after upstream tasks finish, even if they failed (`run_if: ALL_DONE`). Validates provenance and configuration-hash continuity, verifies the exact baseline and final benchmark-ID sets through the Genie API, scores the human-authored subset separately, and captures the post-optimization Space snapshot. Incomplete audits save their errors and fail the task. |

### Optimization levers

The `optimize` prompt can act through four levers (selectable via the `levers` job parameter):

1. **Space instructions** — concise global guidance, used only when structured metadata is insufficient
2. **Source descriptions** — Space-scoped `data_sources.tables[]` or `data_sources.metric_views[]` descriptions
3. **Column descriptions** — Space-scoped `column_configs[].description` values
4. **Example SQL / certified questions** — curated question→SQL pairs

## Repository layout

```
genie-optimization-workflow/
├── deploy.py                     # Databricks notebook source (creates the automations + 5-task job)
├── notebooks/
│   ├── intake_and_snapshot.py    # Databricks notebook source (task 1)
│   ├── begin_baseline_run.py     # Databricks notebook source (task 3)
│   └── publish_and_audit.py      # Databricks notebook source (task 5)
├── prompts/
│   ├── benchmark_qc.md           # Prompt for the benchmark_qc Genie Code automation
│   └── optimize.md               # Prompt for the optimize Genie Code automation
└── tests/
    └── test_workflow.py          # Local tests for the task notebooks (mocked SDK + Spark)
```

All `.py` files are Databricks notebook sources — upload them to the workspace as notebooks (the `%magic` and `# COMMAND ----------` markers are the Databricks format). The Genie Code tasks (`benchmark_qc`, `optimize`) have no notebook; their logic lives entirely in the prompt `.md` files, which `deploy` registers as Genie Code automations.

## Deployment

### Prerequisites

- The **Genie Code Job Task** beta enabled for your account/workspace in the [Databricks preview portal](https://previews.databricks.com). Without it, the `genie_task` entries in the job definition are not recognized — the job is still created, but the Genie Code tasks appear in the workflow UI as unconfigured tasks you must set up manually.
- Databricks CLI installed and configured (used for uploading notebooks and triggering runs — all SDK code runs inside the workspace, not locally)
- Benchmark questions loaded into the Genie Space (the eval-run API evaluates the space's own benchmark set; up to 500 questions per space)
- A SQL warehouse ID for validating benchmark SQL
- Serverless compute for notebook tasks. The job defines no clusters, so the notebook tasks run on serverless; each notebook declares environment version 6 and `databricks-sdk>=0.102.0` (the version exposing `genie_create_eval_run` / `genie_get_eval_run`) in its header

### Steps

1. If you cloned the full `databricks-genai-examples` repo, change into this example's directory first (the upload step imports from the current directory):

   ```bash
   cd databricks-genai-examples/genie/genie-optimization-workflow
   ```

2. Upload the notebooks to a workspace directory (as notebooks, not raw files). Include the `notebooks/` and `prompts/` folders — the prompt `.md` files become plain Workspace files that the deploy notebook reads directly:

   ```bash
   databricks workspace import-dir . /Workspace/Users/you@company.com/genie-agent-optimization-workflow
   ```

   (or upload the `.py` files individually via the workspace UI as notebooks)

   Any directory works, but keep `deploy`, `notebooks/`, and `prompts/` together: `deploy` finds the task notebooks and prompts relative to its own location.

3. Deploy the automations and job: open the `deploy` notebook in the target workspace, run the first cell (**Widgets**) to create the widgets, fill them in, then click *Run all*. It authenticates with the notebook's own context — no token needed.

   Parameters (widgets at the top of the notebook):

   | Widget | Default | Description |
   |--------|---------|-------------|
   | `space_id` | `""` | Target Genie Space, saved as the job's `space_id` default |
   | `catalog` / `schema` | `""` | Unity Catalog location for the artifacts table, saved as job defaults |
   | `warehouse_id` | `""` | SQL warehouse for validating benchmark SQL, saved as a job default |
   | `benchmark_policy` | `validate_and_repair` | What `benchmark_qc` may change (see [Benchmark policies](#benchmark-policies)), saved as a job default |

   Set `space_id`, `catalog`, `schema`, and `warehouse_id` here so the job runs against your space with a plain **Run now**. If `space_id`, `catalog`, or `schema` is empty, the job's default run is a dry run.

   `deploy` creates two Genie Code automations (via the internal scheduled-insights API) and one job named `genie-agent-optimization-workflow`, wiring the automation `configuration_id`s into the job's `genie_task` entries.

> **One-time only**: deploying always creates new automations and a new job — it does not update or reuse existing ones. Re-running the deploy notebook duplicates both; delete the old job and automations first if you need to redeploy.

4. Run the job: click **Run now** on the job page, or `databricks jobs run-now <job_id>`.

   To point the job at a different space later, edit the defaults under **Job parameters** in the job's details panel (no redeploy needed). For a one-off run against another space, use **Run now with different parameters**, or override at run time:

   ```bash
   databricks jobs run-now <job_id> --json '{
     "job_parameters": {
       "space_id": "<genie-space-id>",
       "catalog": "<catalog>",
       "schema": "<schema>",
       "warehouse_id": "<warehouse-id>"
     }
   }'
   ```

## Job parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `run_id` | `{{job.run_id}}` | Run identifier; auto-set to the job run ID each run (overridable at run-now) |
| `space_id` | `deploy` widget | Target Genie Space. Empty → dry run (tasks skip API/Delta work) |
| `catalog` / `schema` | `deploy` widgets | Unity Catalog location for artifacts. Either empty → dry run |
| `levers` | `[1,2,3,4]` | Which optimization levers the optimizer may use |
| `max_rounds` | `3` | Max optimization iterations |
| `target_accuracy` | `0.90` | Stop when accuracy reaches this |
| `benchmark_policy` | `deploy` widget (`validate_and_repair`) | What QC may change: `validate_only`, `validate_and_repair`, or `repair_and_augment`. Any other value fails `intake_and_snapshot` |
| `benchmark_repair_max_tries` | `3` | Repair attempts per benchmark |
| `min_benchmarks` | `20` | Minimum approved corpus; automatic augmentation requires at least 10 valid human-authored benchmarks |
| `warehouse_id` | `deploy` widget | SQL warehouse for validating benchmark SQL |
| `triggered_by` | `""` | Leave empty: `intake_and_snapshot` looks up who started the run (`creator_user_name` from the Jobs API) and records it with the trigger type in the run manifest. Set it only to attribute a run to someone else, e.g. from an external orchestrator |

### Benchmark policies

| Policy | Edits existing benchmarks | Adds benchmarks |
|--------|---------------------------|-----------------|
| `validate_only` | No; bad benchmarks are excluded | No |
| `validate_and_repair` (default) | Yes, preserving each question's intent; unfixable ones are excluded | No |
| `repair_and_augment` | Yes, as above | Yes, up to `min_benchmarks`, only when at least 10 human-authored benchmarks are valid |

No policy deletes benchmarks from the space; excluded benchmarks are left out of
the approved list. `repair_and_augment` adds nothing when fewer than 10 existing
benchmarks are valid, preventing generated questions from overwhelming a weak
human-authored corpus.

Generated benchmarks have gold SQL written by Genie Code, and the optimizer is
then graded partly against it. To keep that visible, QC lists them in
`generated_benchmark_question_ids`, and `publish_and_audit` reports
`human_authored_baseline_accuracy` and `human_authored_final_accuracy` in the
`run_summary` next to the overall numbers. If the overall accuracy improves but
the human-authored accuracy does not, review the generated benchmarks in the
space before trusting the gain.

Generated provenance is durable across workflow runs that use the same
artifacts table. Intake unions generated IDs from prior successful QC artifacts
for the same Space and intersects them with the current benchmark set. A
benchmark does not become “human-authored” merely because it existed before the
current run. QC reports both all approved generated IDs and IDs added in the
current run.

## Artifacts table

All tasks read/write `<catalog>.<schema>.genie_agent_optimization_workflow_artifacts`:

`space_config_snapshot` (written by `intake_and_snapshot`, before QC) and `space_config_post_opt` (written by `publish_and_audit`, after optimization) pair up as the before/after audit trail of the Genie Space. Both capture the full serialized space and its canonical SHA-256 hash. QC records its base/final hashes, and optimize records matching starting/final hashes, producing a verified hash chain from intake through publication. All optimization levers are Space-scoped, so their final state is captured by the post-optimization snapshot.

| Column | Description |
|--------|-------------|
| `run_id` | Groups all rows from one pipeline run |
| `artifact_type` | `run_manifest`, `space_config_snapshot`, `benchmark_qc`, `baseline_run`, `optimization_result`, `space_config_post_opt`, `run_summary` |
| `payload` | JSON string with the artifact contents |
| `created_at` | Timestamp |

JSON payloads and run IDs are bound as SQL parameters. This preserves nested
serialized-space JSON, SQL quotes, backslashes, and newlines without manual escaping.

## Run outcomes

- **Dry run:** if any of `space_id`, `catalog`, or `schema` is empty, each task
  exits before API calls or Delta reads/writes. Fully configured runs require a
  nonempty `run_id`; the job supplies it automatically.
- **QC handoff:** missing, malformed, or empty approvals stop baseline evaluation.
  The workflow never falls back to all benchmarks. A corpus below
  `min_benchmarks` may run, with `is_sufficient = false` recorded in QC; the
  same warning applies when fewer than 10 approved benchmarks are human-authored.
- **Baseline failure:** API errors, unsuccessful terminal statuses, polling
  exhaustion, invalid counts, or a result-ID set that differs from QC approvals produce a `baseline_run` diagnostic with
  `status = 'FAILED'`, an error, and `accuracy = null`; the notebook then raises
  an error. The optimizer does not run; the audit still runs and records an
  incomplete `run_summary`.
- **Incomplete audit:** missing/invalid required artifacts, a final accuracy that
  does not match the `final_eval_run_id` eval run, or a failed final snapshot produce a `run_summary` with `status = 'INCOMPLETE'`,
  `audit_complete = false`, `errors`, and `target_met = null`; the audit task
  then raises an error. Final accuracy is never inferred from the baseline.
- **Completed run:** a valid audit has `status = 'SUCCESS'` and
  `audit_complete = true`. Finishing below target is still a successful workflow
  execution, with `target_met = false`.

## Local checks

From this example directory, run the notebook regression tests with Python's
standard library:

```bash
python3 -m unittest discover -s tests -v
```

These execute the notebook source with mocked Databricks and Spark interfaces.
They cover artifact values, QC approvals, evaluation failures, dry runs, and
audit completeness. They do not replace a workspace smoke test of the native
benchmark API and Genie Code automations.

## Prototype limitations

- **Prompt-defined tasks**: Genie Code chooses its actions from the prompts. Downstream notebooks validate required handoff fields, configuration hashes, provenance, exact evaluation question IDs, and final accuracy, but cannot independently prove the optimizer's qualitative root-cause reasoning.
- **Internal API**: the `deploy` notebook uses the `/api/2.0/alerts-internal/scheduled-insights` endpoint for Genie Code automations, which is internal and may change.
