# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "databricks-sdk>=0.102.0",
# ]
# ///
# DBTITLE 1,Publish & Audit — Genie Agent Optimization Workflow
# MAGIC %md
# MAGIC # Publish & Audit — Genie Agent Optimization Workflow
# MAGIC
# MAGIC Final task in the DAG. Reads all artifacts from the run, compiles a summary audit report, and writes the final run status to Delta.

# COMMAND ----------

# DBTITLE 1,Parameters
import hashlib
import json
import math

dbutils.widgets.text("run_id", "")
dbutils.widgets.text("space_id", "")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("target_accuracy", "0.90")
dbutils.widgets.text("max_rounds", "3")
dbutils.widgets.text("min_benchmarks", "20")

run_id = dbutils.widgets.get("run_id").strip()
space_id = dbutils.widgets.get("space_id").strip()
catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()

if not all((space_id, catalog, schema)):
    dbutils.notebook.exit(json.dumps({"status": "DRY_RUN", "run_id": run_id}))
if not run_id:
    raise ValueError("run_id is required for a configured run; use the job run ID")

target_accuracy = float(dbutils.widgets.get("target_accuracy") or "0.90")
max_rounds = int(dbutils.widgets.get("max_rounds") or "3")
min_benchmarks = int(dbutils.widgets.get("min_benchmarks") or "20")
if not math.isfinite(target_accuracy) or not 0 <= target_accuracy <= 1:
    raise ValueError("target_accuracy must be between 0 and 1")
if max_rounds < 0:
    raise ValueError("max_rounds must be a nonnegative integer")
if not 10 <= min_benchmarks <= 500:
    raise ValueError("min_benchmarks must be an integer between 10 and 500")

print("=" * 60)
print("[TASK PUBLISH] Publish & Audit — Prototype")
print("=" * 60)
print(f"  run_id:          {run_id}")
print(f"  space_id:        {space_id}")
print(f"  target_accuracy: {target_accuracy}")
print(f"  min_benchmarks:  {min_benchmarks}")

# COMMAND ----------

# DBTITLE 1,Load all artifacts for this run
artifacts = {}
parse_errors = {}
artifacts_table = ".".join(
    f"`{part.replace('`', '``')}`" for part in (catalog, schema, "genie_agent_optimization_workflow_artifacts")
)
print(f"\nLoading artifacts from {artifacts_table} for run_id={run_id} ...")

rows = spark.sql(f"""
    SELECT artifact_type, payload, created_at
    FROM {artifacts_table}
    WHERE run_id = :run_id
    ORDER BY created_at
""", args={"run_id": run_id}).collect()

for row in rows:
    artifact_type = row["artifact_type"]
    # A repaired audit must capture a fresh snapshot, not reuse its prior output.
    if artifact_type in ("space_config_post_opt", "run_summary"):
        continue
    try:
        payload = json.loads(row["payload"])
        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object")
        artifacts[artifact_type] = payload
        parse_errors.pop(artifact_type, None)
    except (ValueError, TypeError) as e:
        artifacts[artifact_type] = {}
        parse_errors[artifact_type] = f"Invalid {artifact_type} artifact: {e}"

print(f"  ✓ Found {len(artifacts)} artifact(s): {', '.join(artifacts.keys())}")

# COMMAND ----------

# DBTITLE 1,Validate the audit inputs
errors = list(parse_errors.values())
required_artifacts = ("run_manifest", "space_config_snapshot", "benchmark_qc",
                      "baseline_run", "optimization_result")
for artifact_type in required_artifacts:
    if artifact_type not in artifacts:
        errors.append(f"Missing required artifact: {artifact_type}")


def valid_accuracy(value):
    return type(value) in (int, float) and math.isfinite(value) and 0 <= value <= 1


def canonical_serialized_space(snapshot):
    try:
        serialized_space = json.loads(snapshot.get("serialized_space"))
    except (ValueError, TypeError):
        return None, None
    if not isinstance(serialized_space, dict):
        return None, None
    digest = hashlib.sha256(
        json.dumps(serialized_space, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return serialized_space, digest


def valid_snapshot(snapshot):
    _, digest = canonical_serialized_space(snapshot)
    return (
        snapshot.get("space_id") == space_id
        and digest is not None
        and snapshot.get("serialized_space_sha256") == digest
    )


manifest = artifacts.get("run_manifest", {})
qc = artifacts.get("benchmark_qc", {})
baseline = artifacts.get("baseline_run", {})
opt = artifacts.get("optimization_result", {})

if manifest.get("run_id") != run_id or manifest.get("space_id") != space_id:
    errors.append("Run manifest does not match this run and space")
if manifest.get("min_benchmarks") != min_benchmarks:
    errors.append("Run manifest min_benchmarks does not match this run")
snapshot = artifacts.get("space_config_snapshot", {})
if not valid_snapshot(snapshot):
    errors.append("Missing or invalid pre-optimization space snapshot")
snapshot_space, snapshot_hash = canonical_serialized_space(snapshot)
known_generated_ids = manifest.get("known_generated_benchmark_question_ids")
if (not isinstance(known_generated_ids, list)
        or any(not isinstance(question_id, str) or not question_id.strip()
               for question_id in known_generated_ids)
        or len(set(known_generated_ids)) != len(known_generated_ids)):
    errors.append("Run manifest benchmark provenance must be a unique list of IDs")
    known_generated_ids = []
known_generated_ids = set(known_generated_ids)
snapshot_benchmark_ids = set()
if snapshot_space is not None:
    snapshot_questions = snapshot_space.get("benchmarks", {}).get("questions", [])
    if isinstance(snapshot_questions, list):
        snapshot_benchmark_ids = {
            question.get("id") for question in snapshot_questions
            if isinstance(question, dict) and isinstance(question.get("id"), str)
        }
if not known_generated_ids <= snapshot_benchmark_ids:
    errors.append("Run manifest benchmark provenance is not present in the intake snapshot")
if qc.get("status") != "SUCCESS" or qc.get("error"):
    errors.append("Benchmark QC artifact does not report success")
if qc.get("min_benchmarks") != min_benchmarks:
    errors.append("Benchmark QC min_benchmarks does not match this run")
if qc.get("benchmark_policy") != manifest.get("benchmark_policy"):
    errors.append("Benchmark QC policy does not match the run manifest")
approved_ids = qc.get("approved_benchmark_question_ids")
if (not isinstance(approved_ids, list) or not approved_ids
        or any(not isinstance(i, str) or not i.strip() for i in approved_ids)
        or len(set(approved_ids)) != len(approved_ids)):
    errors.append("QC artifact must contain a nonempty list of unique approved benchmark IDs")
    approved_ids = []
generated_ids = qc.get("generated_benchmark_question_ids", [])
if (not isinstance(generated_ids, list)
        or any(not isinstance(i, str) or i not in approved_ids for i in generated_ids)
        or len(set(generated_ids)) != len(generated_ids)):
    errors.append("QC generated_benchmark_question_ids must be unique approved benchmark IDs")
    generated_ids = []
elif approved_ids and set(approved_ids) <= set(generated_ids):
    errors.append("QC approved only generated benchmarks; no human-authored baseline remains")
generated_ids = set(generated_ids)
generated_this_run_ids = qc.get("generated_this_run_benchmark_question_ids", [])
if (not isinstance(generated_this_run_ids, list)
        or any(not isinstance(question_id, str) or question_id not in generated_ids
               for question_id in generated_this_run_ids)
        or len(set(generated_this_run_ids)) != len(generated_this_run_ids)):
    errors.append("QC current-run generated benchmark IDs are malformed")
    generated_this_run_ids = []
generated_this_run_ids = set(generated_this_run_ids)
prior_generated_approved_ids = known_generated_ids & set(approved_ids)
if generated_ids != prior_generated_approved_ids | generated_this_run_ids:
    errors.append("QC generated benchmark provenance does not match prior and current IDs")
if known_generated_ids & generated_this_run_ids:
    errors.append("QC current-run generated IDs overlap prior generated provenance")

qc_base_hash = qc.get("base_serialized_space_sha256")
qc_final_hash = qc.get("final_serialized_space_sha256")
if qc_base_hash != snapshot_hash:
    errors.append("Benchmark QC base configuration hash does not match intake snapshot")
if (not isinstance(qc_final_hash, str) or len(qc_final_hash) != 64
        or any(character not in "0123456789abcdef" for character in qc_final_hash)):
    errors.append("Benchmark QC final configuration hash is invalid")
if type(qc.get("mutation_applied")) is not bool:
    errors.append("Benchmark QC mutation_applied must be boolean")
if qc.get("rollback_attempted") is not False or qc.get("rollback_succeeded") is not False:
    errors.append("Successful Benchmark QC must not report a rollback")

count_names = (
    "total", "valid_count", "repaired_count", "excluded_count",
    "generated_count", "approved_count", "human_authored_valid_count",
    "prior_generated_valid_count",
)
counts = {name: qc.get(name) for name in count_names}
if any(type(value) is not int or value < 0 for value in counts.values()):
    errors.append("Benchmark QC counts must be nonnegative integers")
elif approved_ids:
    if counts["total"] != counts["valid_count"] + counts["excluded_count"]:
        errors.append("Benchmark QC total does not reconcile")
    if counts["approved_count"] != counts["valid_count"] + counts["generated_count"]:
        errors.append("Benchmark QC approved_count does not reconcile")
    if counts["approved_count"] != len(approved_ids):
        errors.append("Benchmark QC approved_count does not match approved IDs")
    if counts["generated_count"] != len(generated_this_run_ids):
        errors.append("Benchmark QC generated_count does not match current-run generated IDs")
    if counts["prior_generated_valid_count"] != len(prior_generated_approved_ids):
        errors.append("Benchmark QC prior-generated count does not match provenance")
    if (counts["human_authored_valid_count"] + counts["prior_generated_valid_count"]
            != counts["valid_count"]):
        errors.append("Benchmark QC provenance counts do not match valid_count")
    if counts["repaired_count"] > counts["valid_count"]:
        errors.append("Benchmark QC repaired_count exceeds valid_count")
    expected_mutation = bool(counts["repaired_count"] or counts["generated_count"])
    if qc.get("mutation_applied") != expected_mutation:
        errors.append("Benchmark QC mutation flag does not match repairs and generation")
    expected_sufficient = (
        counts["approved_count"] >= min_benchmarks
        and counts["human_authored_valid_count"] >= 10
    )
    if type(qc.get("is_sufficient")) is not bool or qc["is_sufficient"] != expected_sufficient:
        errors.append("Benchmark QC is_sufficient does not match its counts")
    policy = manifest.get("benchmark_policy")
    if policy == "validate_only" and (counts["repaired_count"] or counts["generated_count"]
                                      or qc.get("mutation_applied")):
        errors.append("validate_only QC performed a prohibited mutation")
    if policy == "validate_and_repair" and counts["generated_count"]:
        errors.append("validate_and_repair QC generated benchmarks")
    if counts["generated_count"] and (
        policy != "repair_and_augment"
        or counts["human_authored_valid_count"] < 10
        or counts["approved_count"] != min_benchmarks
    ):
        errors.append("Benchmark QC augmentation violated policy or provenance gates")

validation_results = qc.get("validation_results")
if (not isinstance(validation_results, list)
        or any(not isinstance(result, dict) for result in validation_results)):
    errors.append("Benchmark QC validation_results must be a list of objects")
elif all(type(value) is int and value >= 0 for value in counts.values()):
    allowed_statuses = {"valid", "repaired", "excluded", "generated"}
    allowed_origins = {
        "human_authored", "generated_prior_run", "generated_current_run",
    }
    result_ids = [result.get("benchmark_question_id") for result in validation_results]
    if (len(validation_results) != counts["total"] + counts["generated_count"]
            or any(not isinstance(result_id, str) or not result_id.strip() for result_id in result_ids)
            or len(set(result_ids)) != len(result_ids)
            or any(result.get("status") not in allowed_statuses for result in validation_results)
            or any(result.get("origin") not in allowed_origins
                   for result in validation_results)
            or any(not isinstance(result.get("reason_codes"), list)
                   or any(not isinstance(code, str) or not code for code in result["reason_codes"])
                   for result in validation_results)
            or any(not isinstance(result.get("rationale"), str) for result in validation_results)):
        errors.append("Benchmark QC validation_results are malformed or do not reconcile")
    else:
        by_status = {
            status: {result["benchmark_question_id"] for result in validation_results
                     if result["status"] == status}
            for status in allowed_statuses
        }
        if len(by_status["valid"] | by_status["repaired"]) != counts["valid_count"]:
            errors.append("Benchmark QC validation results do not match valid_count")
        if len(by_status["repaired"]) != counts["repaired_count"]:
            errors.append("Benchmark QC validation results do not match repaired_count")
        if len(by_status["excluded"]) != counts["excluded_count"]:
            errors.append("Benchmark QC validation results do not match excluded_count")
        if by_status["generated"] != generated_this_run_ids:
            errors.append("Benchmark QC generated validation results do not match current-run IDs")
        if any((result["status"] == "generated")
               != (result["origin"] == "generated_current_run")
               for result in validation_results):
            errors.append("Benchmark QC validation-result origins do not match statuses")
        approved_prior_generated_results = {
            result["benchmark_question_id"] for result in validation_results
            if result["origin"] == "generated_prior_run"
            and result["status"] != "excluded"
        }
        if approved_prior_generated_results != prior_generated_approved_ids:
            errors.append("Benchmark QC prior-generated validation results do not match provenance")
        approved_generated_results = approved_prior_generated_results | by_status["generated"]
        if approved_generated_results != generated_ids:
            errors.append("Benchmark QC generated validation results do not match generated IDs")
        approved_human_results = {
            result["benchmark_question_id"] for result in validation_results
            if result["origin"] == "human_authored"
            and result["status"] != "excluded"
        }
        if len(approved_human_results) != counts["human_authored_valid_count"]:
            errors.append("Benchmark QC human-authored results do not match provenance count")
        if ((by_status["valid"] | by_status["repaired"] | by_status["generated"])
                != set(approved_ids)):
            errors.append("Benchmark QC approved validation results do not match approved IDs")

repairs = qc.get("repairs")
if (not isinstance(repairs, list)
        or any(not isinstance(repair, dict)
               or not isinstance(repair.get("benchmark_question_id"), str)
               or not isinstance(repair.get("field"), str)
               or not isinstance(repair.get("rationale"), str)
               or type(repair.get("attempts")) is not int
               or repair["attempts"] <= 0
               for repair in repairs)):
    errors.append("Benchmark QC repairs must be a list")
elif isinstance(validation_results, list) and all(isinstance(result, dict) for result in validation_results):
    repaired_result_ids = {
        result.get("benchmark_question_id") for result in validation_results
        if result.get("status") == "repaired"
    }
    if {repair["benchmark_question_id"] for repair in repairs} != repaired_result_ids:
        errors.append("Benchmark QC repair logs do not match repaired validation results")
if baseline.get("eval_run_status") != "DONE" or not baseline.get("eval_run_id"):
    errors.append("Baseline evaluation did not complete successfully")
if baseline.get("status") != "SUCCESS" or baseline.get("error"):
    errors.append("Baseline artifact does not report success")
if baseline.get("space_id") != space_id:
    errors.append("Baseline artifact does not match this Space")
baseline_ids = baseline.get("benchmark_question_ids")
evaluated_baseline_ids = baseline.get("evaluated_benchmark_question_ids")
if (not isinstance(baseline_ids, list) or baseline_ids != approved_ids
        or not isinstance(evaluated_baseline_ids, list)
        or len(set(evaluated_baseline_ids)) != len(evaluated_baseline_ids)
        or set(evaluated_baseline_ids) != set(approved_ids)):
    errors.append("Baseline artifact does not contain exactly the approved benchmark IDs")
if opt.get("status") != "SUCCESS" or opt.get("error"):
    errors.append("Optimization artifact does not report success")

baseline_accuracy = baseline.get("accuracy")
final_accuracy = opt.get("final_accuracy")
baseline_num_questions = baseline.get("num_questions")
baseline_num_correct = baseline.get("num_correct")
if (type(baseline_num_questions) is not int
        or baseline_num_questions != len(approved_ids)
        or type(baseline_num_correct) is not int
        or not 0 <= baseline_num_correct <= baseline_num_questions):
    errors.append("Baseline artifact has invalid or inconsistent accuracy counts")
if not valid_accuracy(baseline_accuracy):
    errors.append("Missing or invalid baseline accuracy")
    baseline_accuracy = None
elif (type(baseline_num_questions) is int and baseline_num_questions > 0
      and type(baseline_num_correct) is int
      and not math.isclose(baseline_accuracy, baseline_num_correct / baseline_num_questions)):
    errors.append("Baseline accuracy does not match its counts")
if not valid_accuracy(final_accuracy):
    errors.append("Missing or invalid final accuracy in optimization_result")
    final_accuracy = None
if not valid_accuracy(opt.get("starting_accuracy")):
    errors.append("Missing or invalid starting accuracy in optimization_result")
elif baseline_accuracy is not None and not math.isclose(opt["starting_accuracy"], baseline_accuracy):
    errors.append("Optimization starting accuracy does not match the baseline")
rounds = opt.get("rounds_executed")
if type(rounds) is not int or not 0 <= rounds <= max_rounds:
    errors.append("Missing or invalid rounds_executed in optimization_result")
changes = opt.get("changes_per_round")
if (not isinstance(changes, list)
        or any(not isinstance(r, dict) or not isinstance(r.get("summary"), str) for r in changes)):
    errors.append("Missing or invalid changes_per_round in optimization_result")
    changes = []
if not isinstance(opt.get("remaining_failures"), list):
    errors.append("Missing or invalid remaining_failures in optimization_result")
starting_config_hash = opt.get("starting_serialized_space_sha256")
final_config_hash = opt.get("final_serialized_space_sha256")
if starting_config_hash != qc_final_hash:
    errors.append("Optimization starting configuration hash does not match Benchmark QC")
if (not isinstance(final_config_hash, str) or len(final_config_hash) != 64
        or any(character not in "0123456789abcdef" for character in final_config_hash)):
    errors.append("Optimization final configuration hash is invalid")
if not isinstance(opt.get("rollback_events"), list):
    errors.append("Missing or invalid rollback_events in optimization_result")
final_eval_run_id = opt.get("final_eval_run_id")
if not isinstance(final_eval_run_id, str) or not final_eval_run_id.strip():
    errors.append("Missing or invalid final_eval_run_id in optimization_result")
    final_eval_run_id = None
elif (type(rounds) is int and rounds > 0
        and final_eval_run_id == baseline.get("eval_run_id")):
    errors.append("final_eval_run_id is the baseline eval run, but optimization rounds ran")
elif type(rounds) is int and rounds == 0 and final_eval_run_id != baseline.get("eval_run_id"):
    errors.append("Zero-round optimization must use the baseline eval run")

# COMMAND ----------

# DBTITLE 1,Verify baseline and final evaluations against the Genie API
evaluation_results_cache = {}


def exact_evaluation_results(eval_run_id):
    if eval_run_id in evaluation_results_cache:
        return evaluation_results_cache[eval_run_id]
    results = []
    page_token = None
    while True:
        page = w.genie.genie_list_eval_results(
            space_id=space_id, eval_run_id=eval_run_id, page_token=page_token
        )
        results.extend(page.eval_results or [])
        page_token = page.next_page_token
        if not page_token:
            break
    result_question_ids = [result.benchmark_question_id for result in results]
    if (any(not isinstance(question_id, str) or not question_id.strip()
            for question_id in result_question_ids)
            or len(set(result_question_ids)) != len(result_question_ids)
            or set(result_question_ids) != set(approved_ids)):
        raise ValueError("evaluation results do not contain exactly the approved benchmark IDs")
    evaluation_results_cache[eval_run_id] = results
    return results


try:
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
except Exception as e:
    w = None
    errors.append(f"Could not initialize the Genie audit client: {e}")

if w and baseline.get("eval_run_id"):
    try:
        exact_evaluation_results(baseline["eval_run_id"])
    except Exception as e:
        errors.append(f"Could not verify baseline evaluation {baseline['eval_run_id']}: {e}")

# The optimizer reports its own final accuracy; re-read the named eval run and
# use the API counts after verifying the exact benchmark-ID set.
if w and final_eval_run_id and final_accuracy is not None:
    try:
        final_eval = w.genie.genie_get_eval_run(space_id=space_id, eval_run_id=final_eval_run_id)
        final_eval_status = final_eval.eval_run_status.value if final_eval.eval_run_status else None
        total, correct = final_eval.num_questions, final_eval.num_correct
        if final_eval_status != "DONE":
            errors.append(f"Final evaluation {final_eval_run_id} has status {final_eval_status}")
        elif (type(total) is not int or total <= 0
                or type(correct) is not int or not 0 <= correct <= total):
            errors.append(f"Final evaluation {final_eval_run_id} has invalid accuracy counts")
        elif abs(correct / total - final_accuracy) > 0.5 / total:
            errors.append("Reported final accuracy does not match the final evaluation")
        elif total != len(approved_ids):
            errors.append("Final evaluation question count does not match approved benchmarks")
        else:
            exact_evaluation_results(final_eval_run_id)
            final_accuracy = correct / total
    except Exception as e:
        errors.append(f"Could not verify final evaluation {final_eval_run_id}: {e}")

# COMMAND ----------

# DBTITLE 1,Score the human-authored benchmarks separately
# When the approved set contains workflow-generated benchmarks, the optimizer is
# partly graded against gold SQL Genie wrote. Accuracy on the human-authored subset
# shows whether gains hold up on questions the workflow did not write. GOOD counts as
# correct, as in num_correct.
human_ids = set(approved_ids) - generated_ids


def human_authored_accuracy(eval_run_id):
    correct = total = 0
    for result in exact_evaluation_results(eval_run_id):
        if result.benchmark_question_id not in human_ids:
            continue
        details = w.genie.genie_get_eval_result_details(
            space_id=space_id, eval_run_id=eval_run_id, result_id=result.result_id
        )
        total += 1
        correct += details.assessment is not None and details.assessment.value == "GOOD"
    if total != len(human_ids):
        raise ValueError(f"expected {len(human_ids)} human-authored results, found {total}")
    return correct / total


human_baseline_accuracy = human_final_accuracy = None
if generated_ids and human_ids:
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    for label, eval_run_id in (("baseline", baseline.get("eval_run_id")), ("final", final_eval_run_id)):
        if not eval_run_id:
            continue  # already reported as an audit error above
        try:
            accuracy = human_authored_accuracy(eval_run_id)
        except Exception as e:
            errors.append(f"Could not score human-authored benchmarks in {label} eval {eval_run_id}: {e}")
            continue
        if label == "baseline":
            human_baseline_accuracy = accuracy
        else:
            human_final_accuracy = accuracy

# COMMAND ----------

# DBTITLE 1,Compile audit report
print("\n" + "═" * 60)
print("AUDIT REPORT")
print("═" * 60)

# --- Run manifest ---
print(f"\n📋 Run Manifest")
print(f"  Run ID:     {manifest.get('run_id', run_id)}")
print(f"  Space ID:   {manifest.get('space_id', space_id)}")

# --- Benchmark QC ---
if qc:
    print(f"\n🔍 Benchmark QC")
    print(f"  Total benchmarks:     {qc.get('total', 'n/a')}")
    print(f"  Valid:                {qc.get('valid_count', 'n/a')}")
    print(f"  Repaired:             {qc.get('repaired_count', 'n/a')}")
    print(f"  Excluded:             {qc.get('excluded_count', 'n/a')}")
    print(f"  Generated:            {len(generated_ids)}")
    print(f"  Minimum required:     {min_benchmarks}")
    print(f"  Human-authored valid: {qc.get('human_authored_valid_count', 'n/a')}")
    print(f"  Corpus sufficient:    {qc.get('is_sufficient', 'n/a')}")
else:
    print(f"\n🔍 Benchmark QC: no artifact found")

# --- Baseline run ---
if baseline:
    print(f"\n📊 Baseline Evaluation")
    print(f"  Eval run:  {baseline.get('eval_run_id', 'n/a')}")
    print(f"  Status:    {baseline.get('eval_run_status', 'n/a')}")
    print(f"  Accuracy:  {baseline_accuracy:.1%}" if isinstance(baseline_accuracy, (int, float)) else "  Accuracy:  n/a")
else:
    print(f"\n📊 Baseline Evaluation: no artifact found")

# --- Optimization result ---
if opt:
    print(f"\n⚙️ Optimization")
    print(f"  Starting accuracy:  {opt.get('starting_accuracy', 'n/a')}")
    print(f"  Final accuracy:     {final_accuracy if final_accuracy is not None else 'n/a'}")
    print(f"  Rounds executed:    {opt.get('rounds_executed', 'n/a')} of {max_rounds}")
    if generated_ids:
        print(f"  Human-authored only ({len(human_ids)} questions):")
        print(f"    Baseline:         {human_baseline_accuracy if human_baseline_accuracy is not None else 'n/a'}")
        print(f"    Final:            {human_final_accuracy if human_final_accuracy is not None else 'n/a'}")
    if changes:
        print(f"  Changes per round:")
        for rnd in changes:
            print(f"    Round {rnd.get('round', '?')}: {rnd.get('summary', 'n/a')}")
else:
    print(f"\n⚙️ Optimization: no artifact found")

print("\n" + "═" * 60)

# COMMAND ----------

# DBTITLE 1,Capture post-optimization space config snapshot
# Mirror of the intake task's snapshot: captures the Genie Space config after the
# optimize task has finished mutating it, giving the run a before/after audit trail.
# Note: UC-level changes the optimizer may have made (table/column comments) are
# not part of get_space output and are therefore not captured here.

try:
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    print(f"\nCapturing post-optimization snapshot for space_id={space_id} ...")
    space = w.genie.get_space(space_id=space_id, include_serialized_space=True)
    post_config = {
        "space_id": space_id,
        "title": space.title,
        "description": space.description,
        "serialized_space": space.serialized_space,
    }
    _, post_config_hash = canonical_serialized_space(post_config)
    post_config["serialized_space_sha256"] = post_config_hash
    if not valid_snapshot(post_config):
        raise ValueError("Genie did not return a valid serialized space snapshot")
    if post_config_hash != final_config_hash:
        errors.append(
            "Post-optimization Space configuration does not match the optimizer's final hash"
        )
    spark.sql(f"""
        INSERT INTO {artifacts_table} (run_id, artifact_type, payload, created_at)
        VALUES (:run_id, :artifact_type, :payload, current_timestamp())
    """, args={
        "run_id": run_id,
        "artifact_type": "space_config_post_opt",
        "payload": json.dumps(post_config),
    })
    artifacts["space_config_post_opt"] = post_config
    print(f"  ✓ Wrote space_config_post_opt artifact to {artifacts_table}")
except Exception as e:
    errors.append(f"Failed to capture post-optimization snapshot: {e}")

# COMMAND ----------

# DBTITLE 1,Write final run status to Delta
audit_complete = not errors
# Unknown is distinct from a completed optimization that missed its target.
target_met = final_accuracy >= target_accuracy if audit_complete else None
final_status = {
    "status": "SUCCESS" if audit_complete else "INCOMPLETE",
    "run_id": run_id,
    "space_id": space_id,
    "baseline_accuracy": baseline_accuracy,
    "final_accuracy": final_accuracy,
    "target_accuracy": target_accuracy,
    "target_met": target_met,
    "min_benchmarks": min_benchmarks,
    "approved_benchmark_count": qc.get("approved_count"),
    "human_authored_valid_count": qc.get("human_authored_valid_count"),
    "benchmark_corpus_sufficient": qc.get("is_sufficient"),
    # None when no approved benchmark has workflow-generated provenance: the overall
    # accuracies are already human-authored.
    "generated_benchmark_count": len(generated_ids),
    "generated_this_run_benchmark_count": len(generated_this_run_ids),
    "human_authored_baseline_accuracy": human_baseline_accuracy,
    "human_authored_final_accuracy": human_final_accuracy,
    "audit_complete": audit_complete,
    "errors": errors,
    "artifacts_collected": list(artifacts.keys()),
}
spark.sql(f"""
    INSERT INTO {artifacts_table} (run_id, artifact_type, payload, created_at)
    VALUES (:run_id, :artifact_type, :payload, current_timestamp())
""", args={"run_id": run_id, "artifact_type": "run_summary", "payload": json.dumps(final_status)})
print(f"\n  ✓ Wrote run_summary artifact to {artifacts_table}")
print(f"  Audit complete: {audit_complete}; target met: {target_met}")

# COMMAND ----------

# DBTITLE 1,Exit
print("\n" + "=" * 60)
print(f"[TASK PUBLISH] {final_status['status']}")
print("=" * 60)

if errors:
    raise RuntimeError("Audit incomplete: " + "; ".join(errors))
exit_payload = json.dumps(final_status)
print(f"\nExiting with: {exit_payload}")
dbutils.notebook.exit(exit_payload)
