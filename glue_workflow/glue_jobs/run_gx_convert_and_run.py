"""
run_gx_convert_and_run.py  --  AWS Glue (Spark) job

Reads an ALREADY GENERATED DataBuck rules file (JSON or YAML) from S3, converts it to
Great Expectations, runs it on the source data, and writes the reports to S3.
No DataBuck SDK, no jar, no Gemini, no Secrets Manager.

Job parameters
  --source_path      s3://bucket/data/file.csv  or  s3://bucket/data/folder/     (required)
  --rules_path       s3://bucket/rules/rules.json  (or .yaml/.yml)                (required)
  --output_path      s3://bucket/results                                          (required)
  --dataset_name     name used in the output path                                 (default dataset)
  --source_format    csv | parquet | json | delta   (default: from extension, else parquet)
  --sample_rows      run on the first N rows only                                 (default all)
  --engine           builtin | checkpoint | boolean_columns | single_pass         (default builtin)
  --fail_on_breach   true | false   fail the Glue run if the quality gate is breached (default false)

Library parameters on the job (not read here)
  --additional-python-modules  great-expectations==<exact version>,pyyaml
  --extra-py-files             s3://bucket/libs/databuck_gx_lib.py
"""
import sys
import os
import io
import csv
import json
import tempfile
import datetime

import boto3

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

from databuck_gx_lib import DataBuckGXValidator, GateConfig, ENGINES


REQUIRED_ARGS = ["JOB_NAME", "source_path", "rules_path", "output_path"]
OPTIONAL_ARGS = {
    "dataset_name": "dataset",
    "source_format": "",
    "sample_rows": "",
    "engine": "builtin",
    "fail_on_breach": "false",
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


def load_source(spark, args):
    p = args["source_path"]
    low = p.lower()
    fmt = args["source_format"].lower() or (
        "csv" if low.endswith(".csv") else "json" if low.endswith(".json") else "parquet")
    reader = spark.read.format(fmt)
    if fmt == "csv":
        reader = reader.option("header", True).option("inferSchema", True)
    df = reader.load(p)
    if args["sample_rows"]:
        df = df.limit(int(args["sample_rows"]))
    return df


def parse_rules(text):
    try:
        doc = json.loads(text)
    except json.JSONDecodeError:
        import yaml  # pyyaml via --additional-python-modules
        doc = yaml.safe_load(text)
    if not isinstance(doc, dict):
        raise ValueError("Rules file must contain a top-level object/mapping")
    return doc


def write_reports(rep, out_base, workdir):
    local_json = rep.save_json(os.path.join(workdir, "reports"))
    upload_file(local_json, f"{out_base}/{os.path.basename(local_json)}")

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

    write_s3_text(f"{out_base}/run_summary.json", json.dumps(rep.summary, indent=2, default=str))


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
    print("Source:", args["source_path"], "| columns:", len(df.columns))

    # 2. Read the existing rules file from S3
    rules_doc = parse_rules(read_s3_text(args["rules_path"]))
    print("Rules loaded from", args["rules_path"])

    # 3. Convert to GX and run
    validator = DataBuckGXValidator(rules=rules_doc, config=GateConfig())
    validator.rules_path = args["rules_path"]       # shown in the report
    rep = validator.run(df, engine=args["engine"])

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
