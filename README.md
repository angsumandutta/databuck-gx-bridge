# DataBuck SDK rules in a Great Expectations pipeline

Companion code for the article **Using DataBuck SDK to Discover Rules for Great Expectations**.

The flow has two steps:

1. **Discover**: the DataBuck SDK profiles your data and writes data quality rules to a file.
2. **Convert + run**: those rules are converted into Great Expectations (GX) and executed on the same data.

## Files

| File | What it is |
|---|---|
| `databuck_to_gx.ipynb` | The whole flow in one notebook (Databricks): settings, discover, convert, run, results, quality gate. |
| `databuck_gx.py` | The converter and runner. Keep it in the same folder as the notebook. |
| `requirements.txt` | Python dependencies. |

## How to use it

1. Clone this repo into a Databricks Git folder (or upload the two files next to each other).
2. Open `databuck_to_gx.ipynb` and edit the **Settings** cell: your data path, where the rules file should be written, the DataBuck SDK jar path and a Databricks secret scope for the Gemini key.
3. Run all cells.

Already have a rules file? Skip step 1 (the `DataBuck.discover` cell) and point `RULES_PATH` at your file. Step 2 only needs GX, PySpark and PyYAML.

### Two ways to run the rules (the `ENGINE` setting)

* `boolean_columns` (default): Spark evaluates every rule once into a True/False column and GX checks them. Fastest; keeps DataBuck's SQL as written.
* `builtin`: rules become real GX Expectations when the translation is exact; the rest run as custom SQL (`UnexpectedRowsExpectation`). Slower, but reads like a normal GX suite.

In both modes **a NULL result counts as a violation**, exactly as in DataBuck.

## Using it outside the notebook

```python
from databuck_gx import DataBuckGXValidator, GateConfig

report = DataBuckGXValidator("discovered_rules.json", config=GateConfig()).run(df, engine="boolean_columns")
display(report.to_spark())      # one row per rule: status, invalid rows, gate breach
report.raise_if_breached()      # fail a job when a "fail"-severity rule is breached
```

## Good to know

* **Never commit API keys.** The notebook reads the Gemini key from a Databricks secret. If a key was ever pasted into code, revoke and re-issue it.
* Rules are Spark SQL and are executed against your data. Only run rules files you generated yourself and reviewed.
* Discovered rules are candidates. Review them before using them as a production gate.
* Tested with Great Expectations 1.24.1 and Spark 4.0.0.

## License

