"""
Dataproc job: convert and run an existing DataBuck rules file.

Picks up a DataBuck rules file (JSON or YAML) from Cloud Storage, converts it to
Great Expectations and runs it against the source data. Reports go to Cloud Storage.

Arguments, e.g.
  --source_path=gs://b/data/x.csv --rules_path=gs://b/rules/x.json --output_path=gs://b/results
"""
import argparse
import csv
import datetime
import io
import json
import os
import tempfile

from google.cloud import storage
from pyspark.sql import SparkSession

from databuck_gx_lib import DataBuckGXValidator, GateConfig, ENGINES


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source_path", required=True)
    ap.add_argument("--rules_path", required=True)
    ap.add_argument("--output_path", required=True)
    ap.add_argument("--dataset_name", default="dataset")
    ap.add_argument("--source_format", default="")
    ap.add_argument("--sample_rows", default="")
    ap.add_argument("--engine", default="builtin")
    ap.add_argument("--fail_on_breach", default="false")
    args, _ = ap.parse_known_args()
    return vars(args)


GCS = storage.Client()


def split_uri(uri):
    bucket, key = uri.replace("gs://", "", 1).split("/", 1)
    return bucket, key


def read_gcs_text(uri):
    bucket, key = split_uri(uri)
    return GCS.bucket(bucket).blob(key).download_as_text(encoding="utf-8")


def write_gcs_text(uri, body):
    bucket, key = split_uri(uri)
    GCS.bucket(bucket).blob(key).upload_from_string(body.encode("utf-8"))


def upload_file(local_path, uri):
    bucket, key = split_uri(uri)
    GCS.bucket(bucket).blob(key).upload_from_filename(local_path)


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
        import yaml  # pyyaml, installed in the container image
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
    write_gcs_text(f"{out_base}/dq_report_{rep.run_id}.csv", buf.getvalue())

    write_gcs_text(f"{out_base}/run_summary.json", json.dumps(rep.summary, indent=2, default=str))


def main():
    args = parse_args()
    if args["engine"] not in ENGINES:
        raise ValueError(f"--engine must be one of {ENGINES}")

    spark = SparkSession.builder.appName("databuck-gx-convert-run").getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "false")

    workdir = tempfile.mkdtemp(prefix="databuck_gx_")
    run_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_base = f"{args['output_path'].rstrip('/')}/{args['dataset_name']}/{run_ts}"

    # 1. Data
    df = load_source(spark, args)
    print("Source:", args["source_path"], "| columns:", len(df.columns))

    # 2. Read the existing rules file from GCS
    rules_doc = parse_rules(read_gcs_text(args["rules_path"]))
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

    if args["fail_on_breach"].lower() == "true":
        rep.raise_if_breached()


if __name__ == "__main__":
    main()
