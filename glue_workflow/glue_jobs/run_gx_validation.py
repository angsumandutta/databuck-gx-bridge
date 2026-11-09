"""
run_gx_validation.py  --  AWS Glue (Spark) job

DataBuck SDK  ->  discover rules  ->  GX convert  ->  GX run  ->  reports to S3
(one Glue job: discover, optionally review, convert, run, report)

  1. Read the source dataset from S3
  2. DISCOVER rules with DataBuck.discover(...)  and save the rules JSON to --rules_path
     (or, with --rules_source s3, just read an existing rules file from --rules_path)
  3. READ the rules back from S3, CONVERT them to Great Expectations and RUN them
     (DataBuckGXValidator from databuck_gx_lib.py)
  4. WRITE the reports to S3 and apply the quality gate

Job parameters
  --source_path        s3://bucket/data/file.csv or folder/            (required)
  --output_path        s3://bucket/results                             (required)
  --rules_source       sdk | s3                                        (default sdk)
  --rules_path         s3://bucket/rules/rules.json
                         sdk: discovered rules are WRITTEN here, then read back (optional;
                              default is <output_path>/<dataset>/<ts>/rules.json)
                         s3 : rules are READ from here (required)
  --dataset_name       name used in output paths                       (default dataset)
  --discover_only      true | false  stop after discovery so the rules can be reviewed before
                       they are run (rules_source=sdk only)   (default false)
  --source_format      csv | parquet | json | delta                    (default: from extension, else parquet)
  --sample_rows        run on the first N rows only                    (default all)
  --engine             builtin | checkpoint | boolean_columns | single_pass   (default builtin)
  --fail_on_breach     true | false  fail the run if the quality gate is breached (default false)

  SDK discovery only (rules_source=sdk):
  --sdk_jar_s3_path    s3://bucket/libs/databuck-spark-sdk.jar         (also put in --extra-jars)
  --domain_name        e.g. banking
  --pdf_s3_prefix      s3://bucket/policies/    (every .pdf under it is passed to the SDK)
  --gemini_secret_id   Secrets Manager secret holding the Gemini key
                       (plain string, or JSON with key "gemini_api_key")

Library parameters on the job (not read here)
  --additional-python-modules  great-expectations==<exact version>,pyyaml,databuck-spark-sdk==0.5.44
  --extra-py-files             s3://bucket/libs/databuck_gx_lib.py
  --extra-jars                 s3://bucket/libs/databuck-spark-sdk.jar
"""
import sys
import os
import io
import csv
import json
import time
import tempfile
import datetime

import boto3

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark import StorageLevel
from pyspark.context import SparkContext

from databuck_gx_lib import DataBuckGXValidator, GateConfig, ENGINES


# --------------------------------------------------------------------------
# Arguments and S3 helpers
# --------------------------------------------------------------------------
REQUIRED_ARGS = ["JOB_NAME", "source_path", "output_path"]
OPTIONAL_ARGS = {
    "rules_source": "sdk",
    "rules_path": "",
    "dataset_name": "dataset",
    "source_format": "",
    "sample_rows": "",
    "engine": "builtin",
    "fail_on_breach": "false",
    "discover_only": "false",
    "sdk_jar_s3_path": "",
    "domain_name": "",
    "pdf_s3_prefix": "",
    "gemini_secret_id": "",
}


def parse_args():
    args = getResolvedOptions(sys.argv, REQUIRED_ARGS)
    for name, default in OPTIONAL_ARGS.items():
        if f"--{name}" in sys.argv:
            args.update(getResolvedOptions(sys.argv, [name]))
        else:
            args[name] = default
    return args


S3 = boto3.client("s3")
T0 = time.time()


def log(msg):
    """Progress line with elapsed time (shows in the job's Output logs)."""
    print(f"[+{time.time() - T0:7.1f}s] {msg}", flush=True)


def split_uri(uri):
    bucket, key = uri.replace("s3://", "", 1).split("/", 1)
    return bucket, key


def read_s3_text(uri):
    bucket, key = split_uri(uri)
    return S3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")


def write_s3_text(uri, body):
    bucket, key = split_uri(uri)
    S3.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"))


def upload_file(local_path, uri):
    bucket, key = split_uri(uri)
    S3.upload_file(local_path, bucket, key)


def download_file(uri, local_dir):
    bucket, key = split_uri(uri)
    os.makedirs(local_dir, exist_ok=True)
    local_path = os.path.join(local_dir, os.path.basename(key))
    S3.download_file(bucket, key, local_path)
    return local_path


def download_prefix_pdfs(prefix_uri, local_dir):
    """Downloads every .pdf under an S3 prefix; returns the local paths."""
    bucket, prefix = split_uri(prefix_uri if prefix_uri.endswith("/") else prefix_uri + "/")
    paths = []
    paginator = S3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].lower().endswith(".pdf"):
                paths.append(download_file(f"s3://{bucket}/{obj['Key']}", local_dir))
    return paths


# --------------------------------------------------------------------------
# 1. Source data
# --------------------------------------------------------------------------
def load_source(spark, args):
    p = args["source_path"]
    low = p.lower()
    fmt = args["source_format"].lower() or (
        "csv" if low.endswith(".csv") else "json" if low.endswith(".json")
        else "parquet")
    reader = spark.read.format(fmt)
    if fmt == "csv":
        reader = reader.option("header", True).option("inferSchema", True)
    df = reader.load(p)
    if args["sample_rows"]:
        df = df.limit(int(args["sample_rows"]))
    return df


# --------------------------------------------------------------------------
# 2. Rule discovery with the DataBuck SDK
# --------------------------------------------------------------------------
def get_gemini_key(secret_id):
    """Reads the Gemini key from AWS Secrets Manager (plain string or JSON)."""
    raw = boto3.client("secretsmanager").get_secret_value(SecretId=secret_id)["SecretString"]
    try:
        obj = json.loads(raw)
        if isinstance(obj, dict):
            return obj.get("gemini_api_key") or obj.get("api_key")
    except json.JSONDecodeError:
        pass
    return raw.strip()


def discover_with_sdk(df, args, workdir):
    """Runs DataBuck.discover(...) and returns the rules JSON text."""
    # The SDK locates its jar through this variable (set before importing databuck).
    if args["sdk_jar_s3_path"]:
        jar_local = download_file(args["sdk_jar_s3_path"], os.path.join(workdir, "jar"))
        os.environ["DATABUCK_SPARK_SDK_JAR"] = jar_local
        log(f"SDK jar: {jar_local}")

    from databuck import DataBuck  # installed via --additional-python-modules

    context = {}
    if args["gemini_secret_id"]:
        context["gemini_api_key"] = get_gemini_key(args["gemini_secret_id"])
    if args["domain_name"]:
        context["domain_name"] = args["domain_name"]
    if args["pdf_s3_prefix"]:
        pdfs = download_prefix_pdfs(args["pdf_s3_prefix"], os.path.join(workdir, "pdfs"))
        log(f"Policy PDFs passed to the SDK: {len(pdfs)}")
        context["pdf_paths"] = pdfs

    # The SDK writes the rules file on the driver's local disk; we upload it afterwards.
    local_out = os.path.join(workdir, f"{args['dataset_name']}_rules.json")
    log("Starting DataBuck.discover (profiling + Gemini calls; this is the slow step)")
    out = DataBuck.discover(df, local_out, context=context)
    out = out if isinstance(out, str) and os.path.exists(out) else local_out
    log(f"DataBuck.discover finished. Rules saved locally to: {out}")
    with open(out, "r", encoding="utf-8") as f:
        return f.read()


def parse_rules(text):
    try:
        doc = json.loads(text)
    except json.JSONDecodeError:
        import yaml  # pyyaml via --additional-python-modules
        doc = yaml.safe_load(text)
    if not isinstance(doc, dict):
        raise ValueError("Rules file must contain a top-level object/mapping")
    return doc


# --------------------------------------------------------------------------
# 4. Reports
# --------------------------------------------------------------------------
def write_reports(rep, out_base, workdir):
    # Full per-rule report
    local_json = rep.save_json(os.path.join(workdir, "reports"))
    upload_file(local_json, f"{out_base}/{os.path.basename(local_json)}")

    # Flat CSV, one row per rule
    fields = []
    for row in rep.rows:
        for k in row:
            if k not in fields:
                fields.append(k)
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    for row in rep.rows:
        writer.writerow({k: ("" if v is None else str(v) if k == "run_ts" else v) for k, v in row.items()})
    write_s3_text(f"{out_base}/dq_report_{rep.run_id}.csv", buf.getvalue())

    # Run-level summary (counts, gate breaches, fallback reasons, ...)
    write_s3_text(f"{out_base}/run_summary.json", json.dumps(rep.summary, indent=2, default=str))


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main():
    args = parse_args()
    if args["engine"] not in ENGINES:
        raise ValueError(f"--engine must be one of {ENGINES}")

    sc = SparkContext.getOrCreate()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)
    spark.conf.set("spark.sql.ansi.enabled", "false")

    workdir = tempfile.mkdtemp(prefix="databuck_gx_")
    run_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_base = f"{args['output_path'].rstrip('/')}/{args['dataset_name']}/{run_ts}"

    # 1. Data
    df = load_source(spark, args)
    # Cache once: discovery runs many Spark actions, and without a cache each one
    # re-reads and re-parses the CSV from S3.
    df = df.persist(StorageLevel.MEMORY_AND_DISK)
    log(f"Source loaded: {args['source_path']} | columns={len(df.columns)} | rows={df.count()}")

    # 2. Rules: discover with the SDK (write to S3), or read an existing file
    if args["rules_source"].lower() == "sdk":
        rules_text = discover_with_sdk(df, args, workdir)
        rules_uri = args["rules_path"] or f"{out_base}/rules.json"
        write_s3_text(rules_uri, rules_text)           # step 1 output
        print("Discovered rules written to", rules_uri)
        if args["discover_only"].lower() == "true":
            # Review step: stop here. A person edits/approves the file in S3, then the job is
            # run again with --rules_source s3 --rules_path <approved file>.
            log(f"Discovery only: rules are ready for review at {rules_uri}")
            job.commit()
            return
        rules_text = read_s3_text(rules_uri)           # step 2 input: read back from S3
    elif args["rules_source"].lower() == "s3":
        if not args["rules_path"]:
            raise ValueError("--rules_path is required when --rules_source=s3")
        rules_uri = args["rules_path"]
        rules_text = read_s3_text(rules_uri)
        print("Rules loaded from", rules_uri)
    else:
        raise ValueError("--rules_source must be 'sdk' or 's3'")
    rules_doc = parse_rules(rules_text)

    # 3. Convert to GX and run
    validator = DataBuckGXValidator(rules=rules_doc, config=GateConfig())
    validator.rules_path = rules_uri                    # shown in the report
    log("Converting rules to GX and running validation")
    rep = validator.run(df, engine=args["engine"])
    log("GX validation finished")

    # 4. Reports + gate
    write_reports(rep, out_base, workdir)
    s = rep.summary
    print(f"Rules: passed={s['passed']} failed={s['failed']} errors={s['errors']} "
          f"gate_breaches={s['gate_breaches']} | rows={rep.total_rows}")
    if rep.breaches:
        print("QUALITY GATE BREACHED:", [b["rule"] for b in rep.breaches][:10])
    else:
        print("Quality gate: PASSED")
    print("Reports written to", out_base)

    job.commit()
    if args["fail_on_breach"].lower() == "true":
        rep.raise_if_breached()


if __name__ == "__main__":
    main()
