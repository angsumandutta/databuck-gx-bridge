# DataBuck SDK + Great Expectations on AWS Glue

Companion code for the article **Enhancing AWS Glue Data Quality Pipelines with Context-Aware Rule Discovery for Great Expectations**.

A single AWS Glue (Spark) job that:

1. reads a dataset from Amazon S3,
2. discovers data quality rules with the **DataBuck SDK** (using a domain name, your policy PDFs and an LLM API key as context),
3. writes the rules to S3, where you can optionally review and edit them,
4. converts the rules to Great Expectations (GX) Expectations and runs them,
5. writes a per-rule report to S3 and applies a quality gate.

![Architecture](docs/architecture.png)

## Repository layout

| Path | Purpose |
|---|---|
| `glue_jobs/run_gx_validation.py` | Main Glue job: discover, optionally review, convert, run, report |
| `glue_jobs/run_gx_convert_and_run.py` | Smaller job: reads an existing rules file from S3, converts and runs it. Needs no SDK jar and no API key |
| `libs/databuck_gx_lib.py` | Converter and validator library (`DataBuckGXValidator`, `GateConfig`) |
| `iam/glue_job_policy.json` | Least-privilege policy template for the job role |
| `examples/job_default_arguments.json` | Job parameters for `aws glue create-job` |
| `examples/sample_rules.json` | Abridged example of a DataBuck rules file |
| `docs/architecture.png` | Architecture diagram |

## Prerequisites

- An AWS account that can create S3 buckets, IAM roles, Secrets Manager secrets and Glue jobs.
- The DataBuck SDK: Python package `databuck-spark-sdk==0.5.44` and its jar, `databuck-spark-sdk.jar`.
- Great Expectations 1.x (pin one exact version).
- An LLM API key (this setup uses Gemini) for the policy-document step of discovery.

## Setup

1. **S3.** Create one bucket with these prefixes: `data/`, `policies/`, `libs/`, `rules/`, `results/` (and `scripts/` for the job scripts).
2. **Upload files.**
   - `libs/databuck_gx_lib.py` to `s3://<BUCKET>/libs/`
   - `databuck-spark-sdk.jar` to `s3://<BUCKET>/libs/`
   - `glue_jobs/run_gx_validation.py` to `s3://<BUCKET>/scripts/`
   - your dataset to `data/` and any policy PDFs to `policies/`
3. **Secret.** In AWS Secrets Manager, store the API key as a JSON secret named `databuck/gemini`:
   ```json
   {"gemini_api_key": "<YOUR KEY>"}
   ```
4. **IAM role.** Create a role that Glue can assume (`glue.amazonaws.com`), attach the AWS-managed `AWSGlueServiceRole` policy, and add `iam/glue_job_policy.json` after replacing `<BUCKET>`, `<REGION>` and `<ACCOUNT_ID>`.
5. **Glue job.** Create a Spark script job with Glue 5.0 (Spark 3.5, Python 3.11), worker type G.1X with 2 to 5 workers, a timeout of 30 minutes or more and 0 retries. Use `examples/job_default_arguments.json` for the parameters, replacing the placeholders. Example:
   ```bash
   aws glue create-job \
     --name databuck-gx-validation \
     --role <ROLE_NAME> \
     --glue-version 5.0 --worker-type G.1X --number-of-workers 5 --timeout 30 --max-retries 0 \
     --command Name=glueetl,ScriptLocation=s3://<BUCKET>/scripts/run_gx_validation.py,PythonVersion=3 \
     --default-arguments file://examples/job_default_arguments.json
   ```

Notes:

- `--additional-python-modules` is split at commas, so pin one exact GX version (no `>=1.0,<2.0` ranges). Do not install `pyspark`; Glue provides it.
- Discovery needs outbound internet (PyPI and the LLM API). A Glue job without a VPC connection has it by default; a VPC connection without a NAT gateway removes it.

## Run it

**One go:** discover, convert and run (`--rules_source sdk`, `--discover_only false`).

**With a review:**

1. Run with `--rules_source sdk --discover_only true`. The job writes the rules to `--rules_path` and stops.
2. Open the rules file in S3. Keep, edit or delete rules, and move rules between `fail`, `warn` and `drop` if a severity is wrong.
3. Run again with `--rules_source s3` and `--rules_path` pointing at the reviewed file. This run needs no SDK jar and no API key.

Start a run from the console, or:

```bash
aws glue start-job-run --job-name databuck-gx-validation
```

## Job parameters

| Parameter | Description |
|---|---|
| `--source_path` | S3 path of the dataset (file or folder). Required |
| `--output_path` | S3 prefix for results. Required |
| `--rules_source` | `sdk` to discover rules, `s3` to read an existing file (default `sdk`) |
| `--rules_path` | Where discovered rules are written, or where rules are read from |
| `--discover_only` | `true` to stop after discovery (default `false`) |
| `--dataset_name` | Name used in output paths |
| `--source_format` | `csv`, `parquet`, `json` or `delta`. Default is inferred from the file extension |
| `--sample_rows` | Run on the first N rows only |
| `--engine` | `builtin` (default) or `boolean_columns` |
| `--fail_on_breach` | `true` fails the Glue run when the quality gate is breached (default `false`) |
| `--sdk_jar_s3_path` | S3 path of the SDK jar (also pass it in `--extra-jars`) |
| `--domain_name` | Domain passed to discovery, for example `banking` |
| `--pdf_s3_prefix` | S3 prefix holding the policy PDFs |
| `--gemini_secret_id` | Secrets Manager secret holding the API key |

## Output

Each run writes to `results/<dataset>/<timestamp>/`:

- `dq_report_<run id>.json` and `dq_report_<run id>.csv`: one row per rule (`rule`, `kind`, `sdk_severity`, `status`, `total_rows`, `invalid_rows`, `invalid_pct`, `gate_breach`, `gx_expectation`, `error`, `sample`)
- `run_summary.json`: counts, engine and fallback reasons

## Severity and the quality gate

`fail` maps to critical, `warn` to warning and `drop` to info. The gate blocks when a `fail` rule has any failing row, when a dataset check fails, or when a `fail` rule cannot be evaluated. `warn` and `drop` rules never block.

## License

Add the license that FirstEigen approves for this repository.
