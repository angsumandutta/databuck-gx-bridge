# DataBuck rules → ODCS contract → Lakeflow expectations (Databricks)

DataBuck SDK discovers row-level quality rules for a Unity Catalog table. An owner approves them as an
[Open Data Contract Standard](https://bitol.io/odcs/) (ODCS) contract. A Lakeflow Declarative Pipeline then applies the
approved rules as native expectations (warn / drop / fail) and writes a target table and a quarantine table.
Checks a row expectation cannot express (uniqueness, row reconciliation) run in a separate validation step.

## Repository layout
| Path | Purpose |
|---|---|
| `notebooks/01_discover_and_approve_contract.ipynb` | Discovery, ODCS conversion, versioned storage in a Unity Catalog volume, optional registry table, approval |
| `pipelines/aml_quality_pipeline.py` | Lakeflow pipeline source: expectations, target, quarantine, summary tables |
| `pipelines/dq_validation.py` | Dataset-level checks (from the contract) and `input = target + quarantine` reconciliation |
| `data/Lending_loan.csv` | Sample dataset (10,000 rows, 50 columns) |
| `data/aml_rules.json` | DataBuck rules for the sample: 1 warn, 86 drop, 9 fail, 1 dataset check |
| `data/aml_transactions_v1.0.0.odcs.yaml` | Active contract generated from those rules (97 quality entries) |
| `docs/images/` | Workflow diagram and screenshots of the Databricks pipeline run |
| `requirements.txt` | Python packages for the discovery notebook |

## Prerequisites
* Databricks workspace with Unity Catalog and Lakeflow Declarative Pipelines.
* DataBuck SDK license file (`databucksdk.properties`) and `databuck-sdk.jar` attached to the compute (see the DataBuck SDK documentation).
* `pip install -r requirements.txt` (the notebook installs these itself with `%pip`).
* Keep API keys in a Databricks secret scope, not in notebooks.

## Run on Databricks
1. Load `data/Lending_loan.csv` into a Unity Catalog table.
2. Run `notebooks/01_discover_and_approve_contract.ipynb`: discover rules, build the draft contract, review and approve it (status becomes `active`). The contract is stored as a versioned YAML file in a volume.
3. Create a pipeline from `pipelines/aml_quality_pipeline.py` with these configuration keys (all optional):

| Key | Meaning |
|---|---|
| `source_table` | Fully qualified Unity Catalog table to read. If empty, the CSV in `data_path` is read |
| `contract_path` | Approved ODCS YAML (preferred; must have `status: active`) |
| `rules_path` | DataBuck rules JSON, used only when `contract_path` is empty |
| `fail_action` | `abort` (native: fail rules stop the update) or `quarantine` (default, demonstration setting: fail rules are kept aside and labelled FAIL so one run shows every outcome) |

4. After the update, run `pipelines/dq_validation.py` as a job task with widgets `contract_path` and `pipeline_schema`.

Replace the placeholders (`<catalog>`, `<schema>`, `<volume>`) in the pipeline file with your own paths.

## Expected results (sample data and rules)
| Result | Value |
|---|---|
| Input rows | 10,000 |
| Target rows | 9,583 (9,291 clean + 292 with a warn flag) |
| Quarantined rows | 417 (217 by drop rules, 200 by fail rules) |
| Expectations met / unmet on the target | 72 / 24 |
| Rows in `aml_dq_rule_hits` / `aml_dq_summary` | 24 / 5 |
| Duplicated `transaction_id` values (dataset check) | 25 |
| Reconciliation | 10,000 = 9,583 + 417 |

Screenshots of the run are in `docs/images/`.

## Notes
* Only an `active` contract may drive expectations; a draft contract is refused.
* Spark `timestamp` columns are written as `logicalType: date` for ODCS v3.0.x (v3.0.2 has no timestamp type); `physicalType` keeps the exact type.
* Dataset-level checks (uniqueness, reconciliation) are not row expectations and are run by `dq_validation.py`.
