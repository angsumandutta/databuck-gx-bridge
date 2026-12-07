# Databricks notebook source
# MAGIC %md
# MAGIC # DataBuck rules → Lakeflow Declarative Pipeline (target + quarantine)
# MAGIC Row-level rules become **native expectations**; the rules come from the approved ODCS contract (or, as a fallback, the DataBuck rules JSON).
# MAGIC
# MAGIC | DataBuck action | Pipeline expectation | Effect on a failing row |
# MAGIC |---|---|---|
# MAGIC | `warn` | `expect_all` | kept in the target, violation counted in the pipeline's **Data quality** tab |
# MAGIC | `drop` | `expect_all_or_drop` | removed from the target, written to the quarantine table |
# MAGIC | `fail` | `expect_all_or_fail` *(fail_action = abort)* | pipeline update stops |
# MAGIC | `fail` | treated like drop *(fail_action = quarantine, default demonstration setting: shows every outcome in one run)* | removed from the target, quarantined as `FAIL` |
# MAGIC
# MAGIC Dataset-level checks (uniqueness etc.) are **not** row expectations; they run in `notebooks/02_dataset_checks_and_reconciliation.py`.
# MAGIC
# MAGIC **Tables created:** `aml_raw` → `aml_transactions_clean` (target) · `aml_transactions_quarantine` · `aml_dq_summary` · `aml_dq_rule_hits`
# MAGIC
# MAGIC **Pipeline configuration keys (all optional):** `source_table` (Unity Catalog table; if empty the CSV in `data_path` is read), `contract_path` (approved ODCS YAML; preferred), `rules_path` (DataBuck rules JSON; used when `contract_path` is empty), `data_path`, `fail_action` (`quarantine`|`abort`).

# COMMAND ----------

import json
import re
import yaml                                   # add PyYAML to the pipeline dependencies if your runtime lacks it
from pyspark.sql import functions as F

try:
    from pyspark import pipelines as dp      # current Databricks runtimes
except ImportError:
    import dlt as dp                         # older runtimes: same decorators

BASE        = "/Volumes/<catalog>/<schema>/<volume>"
SOURCE_TABLE = spark.conf.get("source_table", "")            # e.g. "<catalog>.<schema>.aml_transactions"
DATA_PATH    = spark.conf.get("data_path",    f"{BASE}/AML_Dataset_10000_Rows_50_Columns.csv")
CONTRACT_PATH = spark.conf.get("contract_path", "")           # e.g. f"{BASE}/odcs_contracts/aml_table.odcs.yaml"
RULES_PATH   = spark.conf.get("rules_path",   f"{BASE}/aml_rules.json")
FAIL_ACTION  = spark.conf.get("fail_action",  "quarantine")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rules → expectation dictionaries
# MAGIC Each rule is wrapped in `COALESCE(..., FALSE)` so a NULL result counts as a violation.
# MAGIC When `contract_path` is set, the rules are read from the **approved contract**: each `quality` entry carries the DataBuck action in `customProperties.databuckAction`
# MAGIC and its condition inside `SELECT COUNT(*) FROM <table> WHERE NOT (<condition>)`. Entries with action `dataset_check` are skipped here.

# COMMAND ----------

def rules_from_contract(doc):
    """Return ({'warn': {...}, 'drop': {...}, 'fail': {...}}, [dataset_check names]) from an ODCS contract dict."""
    if doc.get("status") != "active":
        raise ValueError(f"contract {doc.get('id')} has status {doc.get('status')!r}; only an approved (active) contract may drive expectations")
    entries = []
    for table in doc["schema"]:
        entries += table.get("quality", [])
        for prop in table.get("properties", []):
            entries += prop.get("quality", [])
    out, dataset_checks = {"warn": {}, "drop": {}, "fail": {}}, []
    for q in entries:
        action = {p["property"]: p["value"] for p in q.get("customProperties", [])}.get("databuckAction")
        if action == "dataset_check":
            dataset_checks.append(q["name"])
        elif action in out:
            m = re.search(r" WHERE NOT \((.*)\)\s*$", q["query"], re.S)
            if not m:
                raise ValueError(f"cannot read the condition of rule {q['name']}")
            out[action][q["name"]] = m.group(1)
        else:
            raise ValueError(f"rule {q['name']} has no usable databuckAction ({action!r})")
    return out, dataset_checks


if CONTRACT_PATH:
    with open(CONTRACT_PATH, encoding="utf-8") as f:
        rules, _dataset_checks = rules_from_contract(yaml.safe_load(f))
else:
    with open(RULES_PATH, encoding="utf-8") as f:
        doc = json.load(f)
    rules = {sev: dict(doc.get(sev) or {}) for sev in ("warn", "drop", "fail")}

def wrap(d):
    return {name: f"COALESCE({expr}, FALSE)" for name, expr in d.items()}

warn_rules = wrap(rules["warn"])
drop_rules = wrap(rules["drop"])
fail_rules = wrap(rules["fail"])

if FAIL_ACTION == "abort":
    to_drop, to_fail = drop_rules, fail_rules                 # fail rules stop the update
else:
    to_drop, to_fail = {**drop_rules, **fail_rules}, {}       # fail rules quarantine the row

print(f"warn={len(warn_rules)} drop={len(drop_rules)} fail={len(fail_rules)} | fail_action={FAIL_ACTION}")

# COMMAND ----------

def broken(rule_dict):
    """array of rule names the row violates"""
    checks = [F.when(~F.expr(expr), F.lit(name)) for name, expr in rule_dict.items()]
    return F.filter(F.array(*checks), lambda x: x.isNotNull()) if checks else F.array().cast("array<string>")

def with_expectations(fn):
    if warn_rules: fn = dp.expect_all(warn_rules)(fn)
    if to_drop:    fn = dp.expect_all_or_drop(to_drop)(fn)
    if to_fail:    fn = dp.expect_all_or_fail(to_fail)(fn)
    return fn

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Raw data
# MAGIC Reads the Unity Catalog table given by `source_table` (fully qualified name), or the CSV when no table is configured.

# COMMAND ----------

def aml_raw():
    if SOURCE_TABLE:
        return spark.read.table(SOURCE_TABLE)
    return spark.read.option("header", True).option("inferSchema", True).csv(DATA_PATH)

dp.table(name="aml_raw", comment=f"AML transactions as received from {SOURCE_TABLE or DATA_PATH}")(aml_raw)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Target table - expectations do the filtering
# MAGIC Rows that break a drop/fail rule never reach this table. Rows that only break a warn rule are kept and flagged.

# COMMAND ----------

def aml_transactions_clean():
    return (spark.read.table("aml_raw")
            .withColumn("dq_warn_rules", broken(warn_rules))
            .withColumn("dq_status", F.when(F.size("dq_warn_rules") > 0, "WARN").otherwise("CLEAN")))

dp.table(name="aml_transactions_clean",
         comment="Rows that passed all drop/fail rules; warn violations flagged")(with_expectations(aml_transactions_clean))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Quarantine table - the rows the target rejected, with the reasons
# MAGIC Standard pattern: the inverse of the target's drop/fail rules.

# COMMAND ----------

def aml_transactions_quarantine():
    fail_arr = broken(fail_rules if FAIL_ACTION != "abort" else {})
    drop_arr = broken(drop_rules)
    return (spark.read.table("aml_raw")
            .withColumn("_fail", fail_arr).withColumn("_drop", drop_arr)
            .filter((F.size("_fail") > 0) | (F.size("_drop") > 0))
            .withColumn("dq_severity", F.when(F.size("_fail") > 0, "FAIL").otherwise("DROP"))
            .withColumn("dq_failed_rules", F.concat("_fail", "_drop"))
            .withColumn("dq_warn_rules", broken(warn_rules))
            .drop("_fail", "_drop"))

dp.table(name="aml_transactions_quarantine",
         comment="Rows rejected by drop/fail rules, with the rules they broke")(aml_transactions_quarantine)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Summary tables

# COMMAND ----------

def aml_dq_summary():
    raw = spark.read.table("aml_raw")
    t   = spark.read.table("aml_transactions_clean")
    q   = spark.read.table("aml_transactions_quarantine")
    one = lambda df, label, order: df.agg(F.count("*").alias("rows")).select(F.lit(order).alias("step"), F.lit(label).alias("outcome"), "rows")
    return (one(raw, "input rows", 1)
            .unionByName(one(t.filter("dq_status = 'CLEAN'"), "loaded to TARGET (clean)", 2))
            .unionByName(one(t.filter("dq_status = 'WARN'"),  "loaded to TARGET (with WARN flag)", 3))
            .unionByName(one(q.filter("dq_severity = 'DROP'"), "QUARANTINED - drop rules", 4))
            .unionByName(one(q.filter("dq_severity = 'FAIL'"), "QUARANTINED - fail rules", 5)))

dp.table(name="aml_dq_summary", comment="Where every input row went")(aml_dq_summary)

def aml_dq_rule_hits():
    t = spark.read.table("aml_transactions_clean")
    q = spark.read.table("aml_transactions_quarantine")
    sev = {**{n: "WARN" for n in rules["warn"]}, **{n: "DROP" for n in rules["drop"]}, **{n: "FAIL" for n in rules["fail"]}}
    sev_map = F.create_map(*[x for n, s in sev.items() for x in (F.lit(n), F.lit(s))])
    return (q.select(F.explode("dq_failed_rules").alias("rule"))
             .unionByName(t.select(F.explode("dq_warn_rules").alias("rule")))
             .groupBy("rule").agg(F.count("*").alias("rows_affected"))
             .withColumn("severity", sev_map[F.col("rule")])
             .select("severity", "rule", "rows_affected"))

dp.table(name="aml_dq_rule_hits", comment="Rule violations by severity")(aml_dq_rule_hits)
