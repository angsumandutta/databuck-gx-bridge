# DataBuck SDK + Great Expectations on Microsoft Fabric

Discover data quality rules with the **DataBuck SDK** from your data and policy documents, optionally review them, and run them as **Great Expectations** validations in a Fabric notebook.

![Architecture](docs/architecture.png)

## Repository layout

| Path | Purpose |
|---|---|
| `notebooks/run_gx_validation_fabric.ipynb` | Discover, optionally review, convert, run, report |
| `notebooks/run_gx_convert_and_run_fabric.ipynb` | Convert and run an existing rules file. Needs no SDK, JAR or API key |
| `libs/databuck_gx_lib.py` | Converter and validator library (`DataBuckGXValidator`, `GateConfig`) |
| `examples/sample_rules.json` | Abridged example of a DataBuck rules file |

## Prerequisites

- A Fabric capacity (F32 used here; F64 recommended) and permission to create a workspace on it.
- The DataBuck SDK: `databuck-sdk==0.5.57`, `databuck-sdk.jar` and the signed license file `databucksdk.properties`. These are **not** in this repository.
- Great Expectations 1.25.0.
- A Gemini API key stored in Azure Key Vault.

## Setup

1. Create a workspace on the capacity and a Lakehouse in it.
2. Under `Files/`, create `data/`, `policies/`, `libs/`, `rules/` and `results/`. Upload your dataset to `data/`, policy PDFs to `policies/`, and the JAR and license file to `libs/`.
3. Create an Environment on **Runtime 1.3**. Under External repositories add `great-expectations==1.25.0` and `databuck-sdk==0.5.56`. Upload `libs/databuck_gx_lib.py` as a custom library. Publish (Full mode). Runtime 1.3 is in long-term support, so plan to retest on a newer runtime.
4. Save the Gemini key as a Key Vault secret (for example `gemini-api-key`). The identity running the notebook needs permission to read it.
5. Import the notebooks, attach the Environment and set the Lakehouse as default.
6. For discovery, add this as the first cell of `run_gx_validation_fabric`:

```python
%%configure -f
{"conf": {"spark.jars": "abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>.Lakehouse/Files/libs/databuck-sdk.jar"}}
```

For a quick interactive test without republishing the Environment, add two more cells after it: `%pip install databuck-sdk==0.5.56`, then `notebookutils.session.restartPython()`.

## Run it

Set the parameter cell, then **Run all**.

- **One go:** `rules_source = "sdk"`, `discover_only = "false"`.
- **With a review:** run with `discover_only = "true"`, edit the rules file, then run with `rules_source = "file"` and `rules_path` set to the reviewed file.

| Parameter | Description |
|---|---|
| `source_path` | `Files/...` file or folder, or `Tables/<name>` |
| `rules_path`, `output_path` | Rules file and results folder |
| `rules_source`, `discover_only` | `sdk` or `file`; stop after discovery |
| `domain_name` | For example `banking` |
| `pdf_folder`, `pdf_files` | Policy folder; empty `pdf_files` means all PDFs |
| `sdk_jar_path`, `sdk_config_path` | JAR and license file under `Files/libs/` |
| `key_vault_url`, `gemini_secret` | Key Vault URL and secret name |
| `engine` | `builtin` (default) or `boolean_columns` |
| `fail_on_breach` | `true` fails the notebook when the quality gate is breached |

## Output

Each run writes a JSON report, a CSV report and `run_summary.json` to `Files/results/<dataset>/<timestamp>/`.
