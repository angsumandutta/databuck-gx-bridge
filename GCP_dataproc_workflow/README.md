# DataBuck SDK -> Great Expectations on Google Cloud

Dataproc Serverless jobs and a Cloud Composer DAG that discover data quality rules with the
DataBuck SDK (data + policy PDFs), convert them to Great Expectations, and run them.

## Layout
- `jobs/databuck_gx_poc.py` - discover rules with the SDK (or read an existing file), convert, run, report
- `jobs/databuck_gx_convert_run.py` - convert and run an existing rules file only
- `jobs/databuck_gx_lib.py` - DataBuck GX integration library
- `Dockerfile`, `requirements.txt` - custom container image for Dataproc Serverless (runtime 2.3)
- `dags/databuck_gx_dag.py` - Cloud Composer DAG (`mode`: `convert_run` or `discover_run`)
- `init/install_deps.sh` - optional, for Dataproc on Compute Engine clusters
- SDK jar `databuck-spark-sdk-slim.jar`: **[Link](https://tmplog1.s3.us-east-1.amazonaws.com/gx-brige_jars/GCP_jar/databuck-spark-sdk.jar)**; provided by FirstEigen. Upload to `gs://<bucket>/databuck-gx/jars/`

## Quick start
1. Pin the GX version in `requirements.txt`, then build the image:
   `gcloud builds submit --tag REGION-docker.pkg.dev/PROJECT/databuck-gx/gx-spark:latest .`
2. Upload `jobs/*.py`, the lib and the slim jar to Cloud Storage; put the Gemini key in Secret Manager.
3. Submit a batch (pass the jar with `--jars` and `--sdk_jar_gcs_path`) or deploy the DAG to Composer.

See the accompanying article for the full walkthrough, IAM roles, Cloud NAT and troubleshooting.
