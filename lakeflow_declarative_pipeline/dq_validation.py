# Databricks notebook source
# MAGIC %md
# MAGIC # Dataset-level checks and reconciliation (separate from the row expectations)
# MAGIC Row expectations cannot express uniqueness or "input = target + quarantine". This notebook runs them as ordinary SQL after the pipeline update.
# MAGIC * **Dataset checks** come from the approved ODCS contract: quality entries whose `customProperties.databuckAction` is `dataset_check` (DataBuck's `dataset_checks`, e.g. the unique transaction id).
# MAGIC * **Reconciliation** proves that every input row went to exactly one place: `input = target + quarantine`.

# COMMAND ----------

import yaml

CONTRACT_PATH = dbutils.widgets.get("contract_path") if "dbutils" in globals() else ""        # approved ODCS YAML
PIPELINE_SCHEMA = dbutils.widgets.get("pipeline_schema") if "dbutils" in globals() else ""     # "<catalog>.<schema>" the pipeline writes to

# COMMAND ----------

def dataset_checks(contract):
    """quality entries that are dataset-level checks"""
    out = []
    for table in contract["schema"]:
        for q in table.get("quality", []):
            props = {p["property"]: p["value"] for p in q.get("customProperties", [])}
            if props.get("databuckAction") == "dataset_check":
                out.append(q)
    return out


def run_dataset_checks(spark, contract):
    """Execute each dataset check; the contract says the violation count must be 0 (`mustBe: 0`)."""
    results = []
    for q in dataset_checks(contract):
        observed = spark.sql(q["query"]).collect()[0][0]
        results.append({"check": q["name"], "dimension": q.get("dimension"), "observed": observed,
                        "expected": q["mustBe"], "passed": observed == q["mustBe"]})
    return results


def reconcile(spark, raw, target, quarantine):
    """every input row must be in exactly one of target / quarantine"""
    n_raw = spark.table(raw).count()
    n_target = spark.table(target).count()
    n_quarantine = spark.table(quarantine).count()
    return {"input_rows": n_raw, "target_rows": n_target, "quarantine_rows": n_quarantine,
            "difference": n_raw - n_target - n_quarantine, "passed": n_raw == n_target + n_quarantine}

# COMMAND ----------

if CONTRACT_PATH:
    with open(CONTRACT_PATH, encoding="utf-8") as f:
        contract = yaml.safe_load(f)
    checks = run_dataset_checks(spark, contract)
    rec = reconcile(spark, f"{PIPELINE_SCHEMA}.aml_raw", f"{PIPELINE_SCHEMA}.aml_transactions_clean",
                    f"{PIPELINE_SCHEMA}.aml_transactions_quarantine")
    display(spark.createDataFrame(checks))
    display(spark.createDataFrame([rec]))
    assert all(c["passed"] for c in checks) and rec["passed"], "dataset-level validation failed"
