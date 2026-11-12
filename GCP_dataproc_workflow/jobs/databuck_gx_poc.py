"""
Dataproc job: discover rules with the DataBuck SDK, convert them to Great Expectations and run them.

Step 1: DataBuck SDK discovers rules (optionally with Gemini + policy PDFs) and writes them to Cloud Storage.
Step 2: Reads them back, converts to Great Expectations and runs them. Reports go to Cloud Storage.
(--rules_source=gcs skips discovery and reads an existing rules file instead.)
"""
import argparse
import csv
import datetime
import io
import json
import os
import tempfile
import time

from google.cloud import storage
from pyspark import StorageLevel
from pyspark.sql import SparkSession

from databuck_gx_lib import DataBuckGXValidator, GateConfig, ENGINES


# --------------------------------------------------------------------------
# Arguments and GCS helpers
# --------------------------------------------------------------------------
def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source_path", required=True)
    ap.add_argument("--output_path", required=True)
    ap.add_argument("--rules_source", default="sdk")          # 'sdk' or 'gcs'
    ap.add_argument("--rules_path", default="")
    ap.add_argument("--dataset_name", default="dataset")
    ap.add_argument("--source_format", default="")
    ap.add_argument("--sample_rows", default="")
    ap.add_argument("--engine", default="builtin")
    ap.add_argument("--fail_on_breach", default="false")
    ap.add_argument("--sdk_jar_gcs_path", default="")
    ap.add_argument("--domain_name", default="")
    ap.add_argument("--pdf_gcs_prefix", default="")
    ap.add_argument("--gemini_secret_id", default="")         # secret name or full resource path
    args, _ = ap.parse_known_args()
    return vars(args)


GCS = storage.Client()
T0 = time.time()


def log(msg):
    """Progress line with elapsed time (shows in the batch's driver logs)."""
    print(f"[+{time.time() - T0:7.1f}s] {msg}", flush=True)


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


def download_file(uri, local_dir):
    bucket, key = split_uri(uri)
    os.makedirs(local_dir, exist_ok=True)
    local_path = os.path.join(local_dir, os.path.basename(key))
    GCS.bucket(bucket).blob(key).download_to_filename(local_path)
    return local_path


def download_prefix_pdfs(prefix_uri, local_dir):
    """Downloads every .pdf under a GCS prefix; returns the local paths."""
    bucket, prefix = split_uri(prefix_uri if prefix_uri.endswith("/") else prefix_uri + "/")
    paths = []
    for blob in GCS.list_blobs(bucket, prefix=prefix):
        if blob.name.lower().endswith(".pdf"):
            paths.append(download_file(f"gs://{bucket}/{blob.name}", local_dir))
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
    """Reads the Gemini key from GCP Secret Manager (plain string or JSON).
    secret_id may be a bare name ('gemini-api-key') or a full resource path."""
    from google.cloud import secretmanager
    name = secret_id
    if not name.startswith("projects/"):
        import google.auth
        _, project = google.auth.default()
        project = project or os.environ.get("GOOGLE_CLOUD_PROJECT")
        name = f"projects/{project}/secrets/{name}/versions/latest"
    elif "/versions/" not in name:
        name = f"{name}/versions/latest"
    raw = secretmanager.SecretManagerServiceClient().access_secret_version(
        request={"name": name}).payload.data.decode("utf-8")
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
    if args["sdk_jar_gcs_path"]:
        jar_local = download_file(args["sdk_jar_gcs_path"], os.path.join(workdir, "jar"))
        os.environ["DATABUCK_SPARK_SDK_JAR"] = jar_local
        log(f"SDK jar: {jar_local}")

    from databuck import DataBuck  # installed in the container image

    context = {}
    if args["gemini_secret_id"]:
        context["gemini_api_key"] = get_gemini_key(args["gemini_secret_id"])
    if args["domain_name"]:
        context["domain_name"] = args["domain_name"]
    if args["pdf_gcs_prefix"]:
        pdfs = download_prefix_pdfs(args["pdf_gcs_prefix"], os.path.join(workdir, "pdfs"))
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
        import yaml  # pyyaml, installed in the container image
        doc = yaml.safe_load(text)
    if not isinstance(doc, dict):
        raise ValueError("Rules file must contain a top-level object/mapping")
    return doc


# --------------------------------------------------------------------------
# 4. Reports
# --------------------------------------------------------------------------
def write_reports(rep, out_base, workdir):
    # Full per-rule report (same JSON the notebook writes)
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
    write_gcs_text(f"{out_base}/dq_report_{rep.run_id}.csv", buf.getvalue())

    # Run-level summary (counts, gate breaches, fallback reasons, ...)
    write_gcs_text(f"{out_base}/run_summary.json", json.dumps(rep.summary, indent=2, default=str))


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main():
    args = parse_args()
    if args["engine"] not in ENGINES:
        raise ValueError(f"--engine must be one of {ENGINES}")

    spark = SparkSession.builder.appName("databuck-gx-poc").getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "false")

    workdir = tempfile.mkdtemp(prefix="databuck_gx_")
    run_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_base = f"{args['output_path'].rstrip('/')}/{args['dataset_name']}/{run_ts}"

    # 1. Data
    df = load_source(spark, args)
    # Cache once: discovery runs many Spark actions, and without a cache each one
    # re-reads and re-parses the CSV from GCS.
    df = df.persist(StorageLevel.MEMORY_AND_DISK)
    log(f"Source loaded: {args['source_path']} | columns={len(df.columns)} | rows={df.count()}")

    # 2. Rules: discover with the SDK (write to GCS), or read an existing file
    src = args["rules_source"].lower()
    if src == "sdk":
        rules_text = discover_with_sdk(df, args, workdir)
        rules_uri = args["rules_path"] or f"{out_base}/rules.json"
        write_gcs_text(rules_uri, rules_text)           # step 1 output
        print("Discovered rules written to", rules_uri)
        rules_text = read_gcs_text(rules_uri)           # step 2 input: read back from GCS
    elif src == "gcs":
        if not args["rules_path"]:
            raise ValueError("--rules_path is required when --rules_source=gcs")
        rules_uri = args["rules_path"]
        rules_text = read_gcs_text(rules_uri)
        print("Rules loaded from", rules_uri)
    else:
        raise ValueError("--rules_source must be 'sdk' or 'gcs'")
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

    if args["fail_on_breach"].lower() == "true":
        rep.raise_if_breached()


if __name__ == "__main__":
    main()
