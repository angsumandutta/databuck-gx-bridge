# DataBuck SDK + Great Expectations

Discover data quality rules automatically with the **DataBuck SDK**, optionally review them, and run them as **Great Expectations (GX)** validations on your Spark platform.

## How it works

1. The DataBuck SDK profiles your dataset, reads optional policy documents for context, and discovers candidate rules.
2. You can review the rules and keep, edit or remove them.
3. DataBuck converts the rules into GX Expectations, runs them, applies a quality gate and writes a per-rule report.

The same converter and validator library runs on every platform below. Only the setup around it changes: storage, secrets, job configuration and how dependencies are attached.

## Choose your platform

| Folder | Platform | Status |
|---|---|---|
| [`databricks/`](databricks/) | Databricks | Available |
| [`aws-glue/`](aws-glue/) | AWS Glue (Spark) with Amazon S3 and AWS Secrets Manager | Available |
| [`gcp-dataproc/`](gcp-dataproc/) | Google Cloud Dataproc Serverless with Cloud Composer | In progress |

Each folder has its own README with the setup steps for that platform.

## Repository layout

```
databuck-gx/
├── common/           Shared converter and validator library (databuck_gx_lib.py)
├── databricks/       Databricks setup
├── aws-glue/         AWS Glue setup
└── gcp-dataproc/     Google Cloud Dataproc setup
```

## Shared library

`common/databuck_gx_lib.py` converts DataBuck rules into GX Expectations and runs them (`DataBuckGXValidator`, `GateConfig`). It is the single source of truth: fix or extend it in `common/` and every platform picks up the change. Each platform README explains how to attach it to that platform's jobs.

## Requirements

- The DataBuck SDK (`databuck-spark-sdk`) and its jar
- Great Expectations 1.x
- An LLM API key if you use policy documents as context during discovery

## Articles

- Using the DataBuck SDK to Discover Rules for Great Expectations (Databricks): https://discourse.greatexpectations.io/t/using-databuck-sdk-to-discover-rules-for-great-expectations/2406
- Enhancing AWS Glue Data Quality Pipelines with Context-Aware Rule Discovery for Great Expectations: *link to be added*

## License

Add the license that FirstEigen approves for this repository.

---

DataBuck is developed by [FirstEigen](https://firsteigen.com/).
