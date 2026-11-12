"""
DataBuck SDK -> Great Expectations on GCP: Cloud Composer (Airflow) + Dataproc Serverless.

Edit the settings below for your project and bucket. Same two jobs you ran by hand:
  convert_run  : databuck_gx_convert_run.py  (existing rules file -> convert -> run in GX)
  discover_run : databuck_gx_poc.py          (SDK discovery w/ Gemini + PDFs -> convert -> run in GX)

Pick the job with the `mode` param when you trigger the DAG (Trigger DAG w/ config).
"""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.utils.trigger_rule import TriggerRule

# ---- Project settings (already filled in from your working runs) ------------
PROJECT_ID = "your-project-id"
REGION = "us-central1"
BASE = "gs://your-bucket/databuck-gx"
CONTAINER_IMAGE = f"{REGION}-docker.pkg.dev/{PROJECT_ID}/databuck-gx/gx-spark:latest"
BATCH_SA = f"dataproc-batch-sa@{PROJECT_ID}.iam.gserviceaccount.com"
SUBNET_URI = f"projects/{PROJECT_ID}/regions/{REGION}/subnetworks/default"
RUNTIME_VERSION = "2.3"

CONVERT_RUN_SCRIPT = f"{BASE}/jobs/databuck_gx_convert_run.py"
POC_SCRIPT = f"{BASE}/jobs/databuck_gx_poc.py"
LIB_URI = f"{BASE}/jobs/databuck_gx_lib.py"
# Slim jar (BigQuery connector removed) so it doesn't clash with the Dataproc runtime.
SDK_JAR = f"{BASE}/jars/databuck-spark-sdk-slim.jar"
# -----------------------------------------------------------------------------

SPARK_PROPERTIES = {
    "dataproc.tier": "standard",
    "spark.dataproc.engine": "default",
    "spark.executor.instances": "2",
    "spark.driver.cores": "4",
    "spark.driver.memory": "9600m",
    "spark.executor.cores": "4",
    "spark.executor.memory": "9600m",
}

COMMON_ARGS = [
    "--source_path={{ params.source_path }}",
    "--output_path={{ params.output_path }}",
    "--dataset_name={{ params.dataset_name }}",
    "--source_format={{ params.source_format or '' }}",
    "--sample_rows={{ params.sample_rows or '' }}",
    "--engine={{ params.engine }}",
    "--fail_on_breach={{ params.fail_on_breach }}",
]


def _batch(script: str, args: list[str], jars: list[str] | None = None) -> dict:
    pyspark_batch = {
        "main_python_file_uri": script,
        "python_file_uris": [LIB_URI],
        "args": args,
    }
    if jars:
        pyspark_batch["jar_file_uris"] = jars
    return {
        "pyspark_batch": pyspark_batch,
        "runtime_config": {
            "version": RUNTIME_VERSION,
            "container_image": CONTAINER_IMAGE,
            "properties": SPARK_PROPERTIES,
        },
        "environment_config": {
            "execution_config": {
                "service_account": BATCH_SA,
                "subnetwork_uri": SUBNET_URI,
                "authentication_config": {"user_workload_authentication_type": "SERVICE_ACCOUNT"},
            }
        },
    }


CONVERT_RUN_BATCH = _batch(
    CONVERT_RUN_SCRIPT,
    COMMON_ARGS + ["--rules_path={{ params.rules_path }}"],
)

DISCOVER_RUN_BATCH = _batch(
    POC_SCRIPT,
    COMMON_ARGS + [
        "--rules_source=sdk",
        "--rules_path={{ params.discovered_rules_path or '' }}",   # blank = written under output_path
        "--domain_name={{ params.domain_name }}",
        "--pdf_gcs_prefix={{ params.pdf_gcs_prefix }}",
        "--gemini_secret_id={{ params.gemini_secret_id }}",
        f"--sdk_jar_gcs_path={SDK_JAR}",
    ],
    jars=[SDK_JAR],
)

with DAG(
    dag_id="databuck_gx_validation",
    description="DataBuck SDK rules -> Great Expectations on Dataproc Serverless",
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Chicago"),
    schedule=None,  # manual trigger; add a cron here once stable
    catchup=False,
    max_active_runs=1,
    params={
        "mode": Param("convert_run", enum=["convert_run", "discover_run"]),
        "source_path": Param(f"{BASE}/data/input/AML_Dataset_10000_Rows_50_Columns.csv", type="string"),
        "output_path": Param(f"{BASE}/results", type="string"),
        "dataset_name": Param("dag_test", type="string"),
        # Optional: leave empty (null) to use the defaults. Type allows null so the form doesn't mark them required.
        "source_format": Param(None, type=["null", "string"]),
        "sample_rows": Param(None, type=["null", "string"]),
        "engine": Param("builtin", type="string"),
        "fail_on_breach": Param("false", enum=["true", "false"]),
        # convert_run only
        "rules_path": Param(f"{BASE}/rules/Lending_Club_Loan_V63.json", type="string"),
        # discover_run only
        "discovered_rules_path": Param(None, type=["null", "string"]),
        "domain_name": Param("banking", type="string"),
        "pdf_gcs_prefix": Param(f"{BASE}/policies/", type="string"),
        "gemini_secret_id": Param("gemini-api-key", type="string"),
    },
    default_args={"retries": 0},
    tags=["databuck", "great-expectations", "dataproc"],
) as dag:
    start = EmptyOperator(task_id="start")

    choose = BranchPythonOperator(
        task_id="choose_flow",
        python_callable=lambda **ctx: (
            "discover_and_run_gx"
            if ctx["params"]["mode"] == "discover_run"
            else "convert_and_run_gx"
        ),
    )

    convert_and_run = DataprocCreateBatchOperator(
        task_id="convert_and_run_gx",
        project_id=PROJECT_ID,
        region=REGION,
        batch=CONVERT_RUN_BATCH,
        batch_id="gx-convert-run-{{ ts_nodash | lower }}",
    )

    discover_and_run = DataprocCreateBatchOperator(
        task_id="discover_and_run_gx",
        project_id=PROJECT_ID,
        region=REGION,
        batch=DISCOVER_RUN_BATCH,
        batch_id="gx-discover-run-{{ ts_nodash | lower }}",
    )

    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    start >> choose >> [convert_and_run, discover_and_run] >> end
