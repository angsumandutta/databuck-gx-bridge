#!/usr/bin/env python3
"""DataBuck rules -> ODCS contracts -> OpenMetadata, for many BigQuery tables in one run.

For every table in a BigQuery dataset (or the tables you name):

  1. DataBuck discovers the rules               (DataBuck.discover, or saved <table>_rules.json files)
  2. rules + the BigQuery schema become one ODCS YAML contract per table
  3. the contract is checked with OpenMetadata's ODCS validate endpoint, then imported onto the
     matching table in OpenMetadata (create-or-update, so reruns are safe)
  4. a run summary lists which tables were imported and which failed, and why

Only step 1 is a DataBuck SDK call. Steps 2-4 are this script.
The BigQuery tables must already be ingested into OpenMetadata (same service, e.g. "bq_demo").
"""
from __future__ import annotations

import json
import os
import re
import time
from urllib.parse import quote

import yaml

ODCS_API_VERSION = "v3.0.2"
CONTRACT_VERSION = "1.0.0"
GENERATED_BY = "DataBuck SDK"   # (unused in the YAML now)
SEVERITY = {"warn": "warning", "drop": "error", "fail": "error"}
LOGICAL = {
    "STRING": "string", "BYTES": "string", "TIME": "string", "GEOGRAPHY": "string", "JSON": "string",
    "INT64": "integer", "INTEGER": "integer", "FLOAT64": "number", "FLOAT": "number",
    "NUMERIC": "number", "BIGNUMERIC": "number", "BOOL": "boolean", "BOOLEAN": "boolean",
    "DATE": "date", "TIMESTAMP": "timestamp", "DATETIME": "timestamp",
    "RECORD": "object", "STRUCT": "object",
}


# --------------------------------------------------------------------------- rules -> ODCS
def _dimension(name: str) -> str:
    n = name.lower()
    if n.startswith("not_null"):
        return "completeness"
    if n.startswith(("valid_length", "valid_pattern")):
        return "conformity"
    return "accuracy"


def _column_for(rule_name: str, columns: list[str]):
    m = re.match(r"(?:not_null|valid_length|valid_pattern)_(.+)$", rule_name, re.I)
    if not m:
        return None
    hits = [c for c in columns if c.lower() == m.group(1).lower()]
    return hits[0] if hits else None


_RLIKE = re.compile(r"(CAST\([^()]*\sAS\s+STRING\)|`[^`]+`|\w+)\s+RLIKE\s+('(?:[^'\\]|\\.)*')", re.I)


def _bq_sql(expr: str) -> str:
    """DataBuck rules are Spark SQL; make the common non-BigQuery bits valid BigQuery SQL."""
    return _RLIKE.sub(lambda m: f"REGEXP_CONTAINS({m.group(1)}, {m.group(2)})", expr)


def rules_to_quality(rules: dict, table_ref: str, columns: list[str]):
    """Each DataBuck rule is a SQL condition a good row satisfies; the ODCS check counts the rows that
    break it and expects zero."""
    table_q, column_q = [], {}
    for group, severity in SEVERITY.items():
        for name, expr in (rules.get(group) or {}).items():
            q = {"name": name, "type": "sql", "dimension": _dimension(name), "severity": severity,
                 "query": f"SELECT COUNT(*) FROM `{table_ref}` WHERE NOT ({_bq_sql(expr)})", "mustBe": 0,
                 "description": f"DataBuck rule (action on failure: {group})"}
            col = _column_for(name, columns)
            if col:
                column_q.setdefault(col, []).append(q)
            else:
                table_q.append(q)
    for chk in rules.get("dataset_checks") or []:
        sql = _bq_sql(chk["sql"].replace("{table}", f"`{table_ref}`").replace("{{DATAFRAME}}", f"`{table_ref}`"))
        table_q.append({"name": chk["name"], "type": "sql",
                        "dimension": "uniqueness" if "HAVING COUNT" in sql.upper() else "accuracy",
                        "severity": "error", "query": f"SELECT COUNT(*) FROM ({sql})", "mustBe": 0,
                        "description": "DataBuck dataset-level check"})
    return table_q, column_q


def contract_id(project: str, dataset: str, table: str) -> str:
    return f"urn:datacontract:bigquery:{project}:{dataset}:{table}"


def build_contract(project, dataset, table, bq_schema, rules, version=CONTRACT_VERSION,
                   status="draft", owner="data-owner@example.com") -> dict:
    table_ref = f"{project}.{dataset}.{table}"
    table_q, column_q = rules_to_quality(rules, table_ref, [f.name for f in bq_schema])
    props = []
    for f in bq_schema:
        p = {"name": f.name, "logicalType": LOGICAL.get(str(f.field_type).upper(), "string"),
             "physicalType": str(f.field_type).upper(), "required": f.mode == "REQUIRED"}
        if getattr(f, "description", None):
            p["description"] = f.description
        if f.name in column_q:
            p["quality"] = column_q[f.name]
        props.append(p)
    return {
        "apiVersion": ODCS_API_VERSION, "kind": "DataContract",
        "id": contract_id(project, dataset, table),
        "name": f"{dataset}_{table}",          # no dot: safe as an OpenMetadata contract name
        "version": version, "status": status, "domain": dataset,
        "description": {"purpose": f"Data contract for BigQuery table {table_ref}, rules discovered by DataBuck."},
        "servers": [{"server": "bigquery", "type": "bigquery", "project": project, "dataset": dataset}],
        "team": [{"username": owner, "role": "owner"}],
        "schema": [{"name": table, "physicalName": table, "physicalType": "table", "properties": props,
                    **({"quality": table_q} if table_q else {})}],
    }


def to_yaml(contract: dict) -> str:
    return yaml.safe_dump(contract, sort_keys=False, default_flow_style=False, allow_unicode=True, width=120)


def count_rules(contract: dict) -> int:
    t = contract["schema"][0]
    return len(t.get("quality", [])) + sum(len(p.get("quality", [])) for p in t["properties"])


# --------------------------------------------------------------------------- OpenMetadata
class OpenMetadataError(RuntimeError):
    pass


class OpenMetadata:
    """Small client for the OpenMetadata REST API. The token is never printed."""

    def __init__(self, url: str, token: str, session=None, timeout: int = 60):
        import requests
        base = url.rstrip("/")
        self.api = base if base.endswith("/api") else base + "/api"
        self.s = session or requests.Session()
        self.s.headers.update({"Authorization": f"Bearer {token}"})
        self.timeout = timeout

    def _call(self, method, path, **kw):
        r = self.s.request(method, f"{self.api}{path}", timeout=self.timeout, **kw)
        if r.status_code >= 400:
            raise OpenMetadataError(f"{method} {path.split('?')[0]} -> HTTP {r.status_code}: {r.text[:400]}")
        return r

    def version(self) -> str:
        return self._call("GET", "/v1/system/version").json().get("version", "?")

    def table_id(self, table_fqn: str) -> str:
        try:
            return self._call("GET", f"/v1/tables/name/{quote(table_fqn, safe='')}").json()["id"]
        except OpenMetadataError as e:
            if "HTTP 404" in str(e):
                raise OpenMetadataError(f"table {table_fqn} not found in OpenMetadata; run the BigQuery "
                                        f"metadata ingestion first") from None
            raise

    def validate(self, table_id: str, yaml_text: str):
        r = self._call("POST", "/v1/dataContracts/odcs/validate/yaml",
                       params={"entityId": table_id, "entityType": "table"},
                       data=yaml_text.encode(), headers={"Content-Type": "application/yaml"})
        return r.json() if r.content else {}

    def import_contract(self, table_id: str, yaml_text: str) -> dict:
        r = self._call("PUT", "/v1/dataContracts/odcs/yaml",           # create or update
                       params={"entityId": table_id, "entityType": "table"},
                       data=yaml_text.encode(), headers={"Content-Type": "application/yaml"})
        return r.json() if r.content else {}

    def export_yaml(self, contract_uuid: str) -> str:
        return self._call("GET", f"/v1/dataContracts/{contract_uuid}/odcs/yaml",
                          headers={"Accept": "application/yaml"}).text


# --------------------------------------------------------------------------- run
def _load_rules(table, fqn, rules_dir, rules_out_dir, discover_fn, attempts):
    if rules_dir:
        path = os.path.join(rules_dir, f"{table}_rules.json")
        if not os.path.exists(path):
            raise FileNotFoundError(f"no saved rules file {path}")
    else:
        out = os.path.join(rules_out_dir, f"{table}_rules.json")
        path = None
        for attempt in range(1, attempts + 1):
            try:
                path = discover_fn(fqn, out) or out
                break
            except Exception as e:
                print(f"  {table}: discovery attempt {attempt}/{attempts} failed: {e}")
                if attempt == attempts:
                    raise
                time.sleep(10 * attempt)
    with open(path) as fh:
        return json.load(fh)


def run(project, dataset, tables=None, *, om_url=None, om_token=None, om_service="bq_demo",
        databuck=None, discover_fn=None, context=None, rules_dir=None, out_dir="./contracts",
        status="draft", owner="data-owner@example.com", version=CONTRACT_VERSION,
        dry_run=False, attempts=2, bq_client=None, om=None) -> list[dict]:
    """Generate and import one ODCS contract per table. Returns the run summary (list of dicts).

    tables=None -> every table in the dataset.  om_service = the OpenMetadata service name of the BigQuery
    connection (the table FQN is <om_service>.<project>.<dataset>.<table>).
    """
    if bq_client is None:
        from google.cloud import bigquery
        bq_client = bigquery.Client(project=project)
    bq = bq_client
    os.makedirs(out_dir, exist_ok=True)
    rules_out_dir = os.path.join(out_dir, "rules")
    os.makedirs(rules_out_dir, exist_ok=True)

    if not rules_dir and discover_fn is None:
        if databuck is None or not hasattr(databuck, "discover"):
            raise TypeError("pass databuck=<SDK object with .discover()>, discover_fn=..., or rules_dir=...")
        discover_fn = lambda fqn, out: databuck.discover(fqn, out, context=context)   # noqa: E731

    if isinstance(tables, str):
        tables = [tables]
    if not tables:                                           # None or [] -> the whole dataset
        tables = [t.table_id for t in bq.list_tables(f"{project}.{dataset}") if t.table_type == "TABLE"]

    client = None
    if not dry_run:
        client = om or OpenMetadata(om_url, om_token)
        print(f"OpenMetadata server version: {client.version()}")
    print(f"project={project} dataset={dataset} | {len(tables)} table(s): {tables}"
          f"{' | DRY RUN (OpenMetadata is not called)' if dry_run else ''}")

    summary = []
    for i, table in enumerate(tables, 1):
        fqn = f"{project}.{dataset}.{table}"
        print(f"\n--- [{i}/{len(tables)}] {fqn}")
        row = {"table": table, "status": "failed", "contract_id": contract_id(project, dataset, table),
               "version": version, "rules": 0, "om_contract": "", "detail": ""}
        try:
            schema = bq.get_table(fqn).schema
            rules = _load_rules(table, fqn, rules_dir, rules_out_dir, discover_fn, attempts)
            contract = build_contract(project, dataset, table, schema, rules, version, status, owner)
            text = to_yaml(contract)
            row["rules"] = count_rules(contract)
            path = os.path.join(out_dir, f"{table}_v{version}.odcs.yaml")
            with open(path, "w") as fh:
                fh.write(text)
            row["detail"] = f"saved {path}"
            if dry_run:
                row["status"] = "dry-run"
            else:
                tid = client.table_id(f"{om_service}.{fqn}")
                report = client.validate(tid, text)
                print(f"  validate: {json.dumps(report)[:300]}")
                res = client.import_contract(tid, text)
                row["om_contract"] = res.get("fullyQualifiedName") or res.get("name") or res.get("id", "")
                row["om_id"] = res.get("id", "")
                if not row["om_id"]:
                    raise OpenMetadataError(f"import returned no contract id: {json.dumps(res)[:200]}")
                row["status"] = "imported"
                row["detail"] += " | contract imported onto the table in OpenMetadata"
        except Exception as e:                               # keep going with the other tables
            row["detail"] = f"{type(e).__name__}: {str(e)[:300]}"
            print(f"  FAILED: {row['detail']}")
        summary.append(row)
        print(f"  -> {row['status']}")

    print_summary(summary)
    with open(os.path.join(out_dir, "run_summary.json"), "w") as fh:
        json.dump(summary, fh, indent=2)
    return summary


def print_summary(summary: list[dict]) -> None:
    ok = [r for r in summary if r["status"] in ("imported", "dry-run")]
    bad = [r for r in summary if r["status"] == "failed"]
    print("\n==================== run summary ====================")
    print(f"{'table':<24}{'status':<10}{'version':<9}{'rules':<7}contract id")
    for r in summary:
        print(f"{r['table']:<24}{r['status']:<10}{r['version']:<9}{r['rules']:<7}{r['contract_id']}")
    print(f"\nimported: {len(ok)} | failed: {len(bad)}")
    for r in bad:
        print(f"  ERROR {r['table']}: {r['detail']}")
