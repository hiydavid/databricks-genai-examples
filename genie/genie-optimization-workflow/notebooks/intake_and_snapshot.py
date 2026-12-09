# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "databricks-sdk>=0.102.0",
# ]
# ///
# DBTITLE 1,Intake and Snapshot Prototype
# MAGIC %md
# MAGIC # Intake & Snapshot — Genie Agent Optimization Workflow
# MAGIC
# MAGIC Simplified prototype of the `intake_and_snapshot` task. Fetches Genie Space config via SDK, writes run manifest and config snapshot to a Delta artifacts table.

# COMMAND ----------

# DBTITLE 1,Parameters
import hashlib
import json

# -- Parameters --
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("space_id", "")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("warehouse_id", "")
dbutils.widgets.text("triggered_by", "")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("benchmark_policy", "validate_and_repair")
dbutils.widgets.text("min_benchmarks", "20")

run_id = dbutils.widgets.get("run_id").strip()
space_id = dbutils.widgets.get("space_id").strip()
catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
warehouse_id = dbutils.widgets.get("warehouse_id").strip()
triggered_by = dbutils.widgets.get("triggered_by").strip()
job_run_id = dbutils.widgets.get("job_run_id").strip()
benchmark_policy = dbutils.widgets.get("benchmark_policy").strip()
min_benchmarks = int(dbutils.widgets.get("min_benchmarks") or "20")

# Keep dry runs free of API calls and Delta reads/writes, including partial config.
if not all((space_id, catalog, schema)):
    dbutils.notebook.exit(json.dumps({"status": "DRY_RUN", "run_id": run_id}))
if not run_id:
    raise ValueError("run_id is required for a configured run; use the job run ID")
if not warehouse_id:
    raise ValueError("warehouse_id is required for benchmark SQL validation")
# benchmark_qc reads the policy from its prompt; reject typos here, before QC can
# act on a value it has to guess at.
BENCHMARK_POLICIES = ("validate_only", "validate_and_repair", "repair_and_augment")
if benchmark_policy not in BENCHMARK_POLICIES:
    raise ValueError(f"benchmark_policy must be one of {', '.join(BENCHMARK_POLICIES)}; got {benchmark_policy!r}")
if not 10 <= min_benchmarks <= 500:
    raise ValueError("min_benchmarks must be an integer between 10 and 500")

print("=" * 60)
print("[TASK INTAKE] Intake & Snapshot — Prototype")
print("=" * 60)
print(f"  run_id:       {run_id}")
print(f"  space_id:     {space_id}")
print(f"  catalog:      {catalog}")
print(f"  schema:       {schema}")
print(f"  warehouse_id: {warehouse_id or '(empty)'}")
print(f"  benchmark_policy: {benchmark_policy}")
print(f"  min_benchmarks: {min_benchmarks}")

# COMMAND ----------

# DBTITLE 1,Fetch Genie Space config
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

print(f"\nFetching Genie Space config for space_id={space_id} ...")
# A failed or missing snapshot must stop the job before QC mutates the space.
space = w.genie.get_space(space_id=space_id, include_serialized_space=True)
serialized_space = json.loads(space.serialized_space) if space.serialized_space else None
if not isinstance(serialized_space, dict):
    raise ValueError("Genie did not return a valid serialized space snapshot")
serialized_space_sha256 = hashlib.sha256(
    json.dumps(serialized_space, sort_keys=True, separators=(",", ":")).encode()
).hexdigest()
space_config = {
    "space_id": space_id,
    "title": space.title,
    "description": space.description,
    "serialized_space": space.serialized_space,
    "serialized_space_sha256": serialized_space_sha256,
}
print(f"  ✓ Space title: {space_config['title']}")
print(f"  ✓ Serialized space captured: {len(space.serialized_space)} chars")

# COMMAND ----------

# DBTITLE 1,Resolve who triggered the run
# Resolve at run time rather than baking a user into the job definition: the job's
# run-as identity (current_user.me()) is not the person who clicked Run now.
trigger_type = None
if not triggered_by and job_run_id:
    try:
        job_run = w.jobs.get_run(run_id=int(job_run_id))
        triggered_by = job_run.creator_user_name or ""
        trigger_type = job_run.trigger.value if job_run.trigger else None
    except Exception as e:
        # Provenance is informational; don't fail the run over it.
        print(f"  ! Could not look up job run {job_run_id}: {e}")
print(f"  triggered_by: {triggered_by or '(unknown)'} (trigger: {trigger_type or 'n/a'})")

# COMMAND ----------

# DBTITLE 1,Write artifacts to Delta
artifacts_table = ".".join(
    f"`{part.replace('`', '``')}`" for part in (catalog, schema, "genie_agent_optimization_workflow_artifacts")
)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {artifacts_table} (
        run_id STRING,
        artifact_type STRING,
        payload STRING,
        created_at TIMESTAMP
    ) USING DELTA
""")

# Preserve workflow-generated benchmark provenance across runs. The benchmark
# schema has no origin field, so prior successful QC artifacts are the durable
# source of truth. Only IDs still present in the current Space are carried over.
current_benchmark_ids = []
questions = serialized_space.get("benchmarks", {}).get("questions", [])
if isinstance(questions, list):
    current_benchmark_ids = [
        question.get("id") for question in questions
        if isinstance(question, dict) and isinstance(question.get("id"), str)
    ]

provenance_rows = spark.sql(f"""
    SELECT run_id, artifact_type, payload, created_at
    FROM {artifacts_table}
    WHERE artifact_type IN ('run_manifest', 'benchmark_qc')
    ORDER BY created_at
""").collect()
prior_artifacts = {}
malformed_prior_artifacts = {}
for row in provenance_rows:
    prior_run_id = row["run_id"]
    if prior_run_id == run_id:
        continue
    try:
        prior_payload = json.loads(row["payload"])
    except (TypeError, ValueError):
        malformed_prior_artifacts.setdefault(prior_run_id, set()).add(row["artifact_type"])
        continue
    if isinstance(prior_payload, dict):
        prior_artifacts.setdefault(prior_run_id, {})[row["artifact_type"]] = prior_payload
    else:
        malformed_prior_artifacts.setdefault(prior_run_id, set()).add(row["artifact_type"])

known_generated_ids = set()
provenance_source_run_ids = []
for prior_run_id, prior in prior_artifacts.items():
    prior_manifest = prior.get("run_manifest", {})
    prior_qc = prior.get("benchmark_qc", {})
    if prior_manifest.get("space_id") != space_id:
        continue
    if "benchmark_qc" in malformed_prior_artifacts.get(prior_run_id, set()):
        raise ValueError(f"Prior benchmark provenance is unreadable for run_id={prior_run_id}")
    if prior_qc.get("status") != "SUCCESS":
        continue
    generated_ids = prior_qc.get("generated_benchmark_question_ids")
    if not isinstance(generated_ids, list) or any(
        not isinstance(question_id, str) or not question_id.strip()
        for question_id in generated_ids
    ):
        raise ValueError(
            f"Prior benchmark provenance is malformed for run_id={prior_run_id}"
        )
    known_generated_ids.update(generated_ids)
    provenance_source_run_ids.append(prior_run_id)

known_generated_benchmark_question_ids = [
    question_id for question_id in current_benchmark_ids
    if question_id in known_generated_ids
]

run_manifest = {
    "run_id": run_id,
    "space_id": space_id,
    "catalog": catalog,
    "schema": schema,
    "benchmark_policy": benchmark_policy,
    "min_benchmarks": min_benchmarks,
    "known_generated_benchmark_question_ids": known_generated_benchmark_question_ids,
    "benchmark_provenance_source_run_ids": provenance_source_run_ids,
    "triggered_by": triggered_by or None,
    "trigger_type": trigger_type,
}

# Bind JSON as a value: SQL string parsing must not consume its escape characters.
for artifact_type, payload in (
    ("run_manifest", run_manifest),
    ("space_config_snapshot", space_config),
):
    spark.sql(f"""
        INSERT INTO {artifacts_table} (run_id, artifact_type, payload, created_at)
        VALUES (:run_id, :artifact_type, :payload, current_timestamp())
    """, args={
        "run_id": run_id,
        "artifact_type": artifact_type,
        "payload": json.dumps(payload),
    })
    print(f"  ✓ Wrote {artifact_type} artifact to {artifacts_table}")

# COMMAND ----------

# DBTITLE 1,Summary and exit
print("\n" + "=" * 60)
print("[TASK INTAKE] Summary")
print("=" * 60)
print(f"  Space ID:      {space_id}")
print(f"  Artifacts:     written to {artifacts_table}")
print("=" * 60)

exit_payload = json.dumps({"status": "SUCCESS", "run_id": run_id})
print(f"\nExiting with: {exit_payload}")
dbutils.notebook.exit(exit_payload)
