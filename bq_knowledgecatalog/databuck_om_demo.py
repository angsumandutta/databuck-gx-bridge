"""DataBuck -> ODCS data contracts -> OpenMetadata, on Google Cloud. Helpers for the demo notebook.

    demo = Demo(project=..., dataset=..., om_url=..., ...)
    demo.connect()                 # SDK files, secrets, OpenMetadata, Spark + DataBuck
    demo.discover(tables)          # discover rules, write DRAFT ODCS YAML (OpenMetadata untouched); None = whole dataset
    demo.review("fin_account")     # the draft rules as a table
    demo.edit("fin_account", remove=[...], severity={...})   # human edits (or edit the YAML file by hand)
    demo.approve(tables, version="1.0.0", by="name")         # publish as ACTIVE; older approved versions become deprecated
    demo.history("fin_account")    # approved versions and their status
    demo.verify()                  # read the contracts back from OpenMetadata

Only DataBuck.discover is a DataBuck SDK call. Everything else lives in publish_bq_to_openmetadata.py and here.
"""
from __future__ import annotations

import contextlib
import glob
import html
import io
import json
import os
import re
import shutil
import sys
from datetime import date

import yaml

from publish_bq_to_openmetadata import OpenMetadata, run as publish_run, to_yaml

_NOT_FOUND = ("table_or_view_not_found", "not found", "cannot be found", "does not exist", "table or view")


# --------------------------------------------------------------------------- small utilities
def _split(path, default_bucket):
    """'folder/sub', '/folder/sub/' or 'gs://bucket/folder/sub' -> (bucket, prefix)."""
    p = (path or "").strip()
    if p.startswith("gs://"):
        bucket, _, rest = p[5:].partition("/")
        return bucket, rest.strip("/")
    return default_bucket, p.strip("/")


def _pull(gcs, folder, filename, dest, default_bucket):
    bucket, prefix = _split(folder, default_bucket)
    name = f"{prefix}/{filename}" if prefix else filename
    blob = gcs.bucket(bucket).blob(name)
    if not blob.exists():
        found = [b.name for b in gcs.list_blobs(bucket, prefix=(prefix + "/") if prefix else None, max_results=30)]
        raise FileNotFoundError(f"gs://{bucket}/{name} not found. Objects there: {found}")
    blob.download_to_filename(dest)
    return dest


def _html(markup: str, fallback: str = "") -> None:
    try:
        from IPython.display import HTML, display
        display(HTML(markup))
    except Exception:                                   # not in a notebook
        print(fallback)


def _table(headers, rows) -> str:
    th = "".join(f"<th style='text-align:left;padding:4px 14px;border-bottom:2px solid #8886'>{html.escape(h)}</th>" for h in headers)
    body = "".join(
        "<tr>" + "".join(f"<td style='padding:4px 14px;border-bottom:1px solid #8883'>{c}</td>" for c in r) + "</tr>"
        for r in rows)
    return f"<table style='border-collapse:collapse;font-size:13px'><tr>{th}</tr>{body}</table>"


def _count_quality(contract: dict) -> int:
    n = 0
    for obj in contract.get("schema") or []:
        n += len(obj.get("quality") or [])
        n += sum(len(p.get("quality") or []) for p in obj.get("properties") or [])
    return n


def _vkey(version: str):
    return tuple(int(x) for x in re.findall(r"\d+", version))


def _fingerprint(contract: dict) -> str:
    """What makes two contracts 'the same': the schema and the rules (not version, status or approval text)."""
    return json.dumps(contract.get("schema"), sort_keys=True, default=str)


def next_version(existing, bump="minor"):
    """First approval -> 1.0.0. Later ones: the highest approved version, bumped (major | minor | patch)."""
    if not existing:
        return "1.0.0"
    major, minor, patch = (list(max((_vkey(e["version"]) for e in existing))) + [0, 0, 0])[:3]
    if bump == "major":
        return f"{major + 1}.0.0"
    if bump == "patch":
        return f"{major}.{minor}.{patch + 1}"
    return f"{major}.{minor + 1}.0"


# --------------------------------------------------------------------------- the demo object
class Demo:
    def __init__(self, project, dataset, om_url, om_service, bucket, sdk_dir, pdf_dir, pdf_names, domain,
                 ui_url=None, owner="data-owner@example.com", status="draft",
                 om_secret="om-jwt-token", gemini_secret="gem-api-key",
                 sdk_props="databucksdk.properties", sdk_jar="databuck-sdk.jar",
                 mode="auto", out_dir="contracts", use_context=True):
        self.project, self.dataset, self.om_url, self.om_service = project, dataset, om_url, om_service
        self.ui_url = (ui_url or om_url).rstrip("/")
        self.bucket, self.sdk_dir, self.pdf_dir, self.pdf_names = bucket, sdk_dir, pdf_dir, list(pdf_names)
        self.domain, self.owner, self.status = domain, owner, status
        self.om_secret, self.gemini_secret = om_secret, gemini_secret
        self.sdk_props, self.sdk_jar, self.mode, self.out_dir = sdk_props, sdk_jar, mode, out_dir
        self.use_context = use_context          # False = plain auto-discovery: no Gemini key, no policy PDFs
        self.spark = self.DataBuck = self.om = self.context = None
        self.drafts, self.approved = os.path.join(out_dir, "drafts"), os.path.join(out_dir, "approved")
        self.summary: list[dict] = []
        self.published: dict[str, str] = {}              # table -> id of the published contract in the catalog
        self.target_name = "OpenMetadata"
        self._target_ready = False
        self._worked = None

    # ------------------------------------------------------------------ connect
    @staticmethod
    def _ok(msg):
        print(f"  ✔ {msg}")

    def connect(self):
        """Fetch the SDK files and policy PDFs, read the secrets, reach OpenMetadata, start Spark + DataBuck."""
        from google.cloud import secretmanager, storage

        gcs = storage.Client(project=self.project)
        home = os.path.expanduser("~")
        os.makedirs(f"{home}/databuck", exist_ok=True)
        os.makedirs(f"{home}/policies", exist_ok=True)
        props = _pull(gcs, self.sdk_dir, self.sdk_props, f"{home}/databuck/{self.sdk_props}", self.bucket)
        jar = _pull(gcs, self.sdk_dir, self.sdk_jar, f"{home}/databuck/{self.sdk_jar}", self.bucket)
        os.environ["DATABUCK_SDK_CONFIG_FILE"], os.environ["DATABUCK_SDK_JAR"] = props, jar
        sm = secretmanager.SecretManagerServiceClient()

        def secret(name):
            path = f"projects/{self.project}/secrets/{name}/versions/latest"
            return sm.access_secret_version(request={"name": path}).payload.data.decode()

        self._secret = secret
        if self.use_context:
            pdfs = [_pull(gcs, self.pdf_dir, f"{n}.pdf", f"{home}/policies/{n}.pdf", self.bucket) for n in self.pdf_names]
            gemini = secret(self.gemini_secret)
            os.environ["GEMINI_API_KEY"] = gemini
            self.context = {"gemini_api_key": gemini, "domain_name": self.domain, "pdf_paths": pdfs}
            self._ok(f"DataBuck SDK and {len(pdfs)} policy PDFs copied from Cloud Storage; keys read from Secret Manager")
        else:
            self.context = None
            self._ok("DataBuck SDK copied from Cloud Storage; context (Gemini + policy PDFs) is off")

        self._connect_target()

        import __main__
        spark = getattr(__main__, "spark", None)
        if spark is None:
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.appName("databuck-odcs").config("spark.jars", jar)
                     .config("spark.ui.showConsoleProgress", "false").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        if not spark.version.startswith("3."):
            raise RuntimeError(f"Spark {spark.version} found; the SDK needs Spark 3.5. "
                               f"Run: %pip install pyspark==3.5.3 and restart the kernel.")
        from databuck import DataBuck
        self.spark, self.DataBuck = spark, DataBuck
        self._ok(f"Spark {spark.version} and the DataBuck SDK are ready")
        return self

    # ------------------------------------------------------------------ the catalog the contracts go to (OpenMetadata)
    def _connect_target(self):
        self.om = OpenMetadata(self.om_url, self._secret(self.om_secret))
        self._ok(f"OpenMetadata {self.om.version()} reachable")
        self._target_ready = True

    def _publish_contract(self, table, text, contract, meta):
        """Validate and import one contract; returns its id in the catalog."""
        tid = self.om.table_id(f"{self.om_service}.{self.project}.{self.dataset}.{table}")
        self.om.validate(tid, text)
        res = self.om.import_contract(tid, text)
        if not res.get("id"):
            raise RuntimeError("OpenMetadata returned no contract id")
        return res["id"]

    # ------------------------------------------------------------------ BigQuery -> Spark, discovery
    def _bq_to_spark(self, fqn):
        from google.cloud import bigquery
        from pyspark.sql import types as T
        kinds = {"INTEGER": T.LongType(), "INT64": T.LongType(), "FLOAT": T.DoubleType(), "FLOAT64": T.DoubleType(),
                 "NUMERIC": T.DecimalType(38, 9), "BIGNUMERIC": T.DecimalType(38, 9), "BOOLEAN": T.BooleanType(),
                 "BOOL": T.BooleanType(), "DATE": T.DateType(), "DATETIME": T.TimestampType(),
                 "TIMESTAMP": T.TimestampType()}
        bq = bigquery.Client(project=self.project)
        t = bq.get_table(fqn)
        schema = T.StructType([T.StructField(f.name, kinds.get(f.field_type, T.StringType()), True) for f in t.schema])
        rows = [tuple(r.values()) for r in bq.list_rows(t)]
        return self.spark.createDataFrame(rows, schema)

    def _prepare(self, mode, fqn):
        spark, table = self.spark, fqn.split(".")[-1]
        if mode == "materialize":                       # local Spark copy of the BigQuery table
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {self.dataset}")
            spark.sql(f"DROP TABLE IF EXISTS {self.dataset}.{table}")
            warehouse = spark.conf.get("spark.sql.warehouse.dir").replace("file:", "")
            shutil.rmtree(os.path.join(warehouse, f"{self.dataset}.db", table), ignore_errors=True)
            self._bq_to_spark(fqn).write.mode("overwrite").saveAsTable(f"{self.dataset}.{table}")
            return f"spark_catalog.{self.dataset}.{table}"
        if mode == "tempview":
            self._bq_to_spark(fqn).createOrReplaceTempView(table)
            return table
        return fqn                                      # "direct"

    def _discover_fn(self, out, verbose):
        def discover(fqn, out_path):
            table = fqn.split(".")[-1]
            print(f"  • {table}: discovering rules (Spark{' + Gemini + policy documents' if self.context else ''}) ...", file=out)
            modes = [self._worked] if self._worked else (["materialize", "tempview", "direct"] if self.mode == "auto" else [self.mode])
            errors = {}
            for mode in modes:
                try:
                    target = self._prepare(mode, fqn)
                    with contextlib.nullcontext() if verbose else contextlib.redirect_stdout(io.StringIO()):
                        kw = {"context": self.context} if self.context else {}
                        result = self.DataBuck.discover(target, out_path, **kw)
                    self._worked = mode
                    try:
                        with open(out_path) as fh:
                            r = json.load(fh)
                        n = sum(len(r.get(g) or {}) for g in ("warn", "drop", "fail")) + len(r.get("dataset_checks") or [])
                        print(f"    {n} rules found", file=out)
                    except Exception:
                        pass
                    return result
                except Exception as e:
                    errors[mode] = str(e)[:200]
                    if len(modes) == 1 or not any(k in str(e).lower() for k in _NOT_FOUND):
                        raise
            raise RuntimeError(f"no table-resolution mode worked: {errors}")
        return discover

    # ------------------------------------------------------------------ discover / run / review / verify
    def discover(self, tables=None, verbose=False):
        """Step 1 of the flow: discover rules and save DRAFT contracts locally. Nothing is sent to OpenMetadata."""
        return self.run(tables, dry_run=True, verbose=verbose)

    def run(self, tables=None, dry_run=False, status=None, verbose=False):
        """Discover rules, write ODCS YAML, and (unless dry_run) import it into OpenMetadata.
        tables: a list of names; nothing/None = every table in the dataset. status: draft | active."""
        if self.spark is None:
            raise RuntimeError("call demo.connect() first")
        tables = [tables] if isinstance(tables, str) else tables
        real = sys.stdout
        quiet = contextlib.nullcontext() if verbose else contextlib.redirect_stdout(io.StringIO())
        with quiet:
            summary = publish_run(self.project, self.dataset, list(tables) if tables else None, om=self.om,
                                  om_service=self.om_service, discover_fn=self._discover_fn(real, verbose),
                                  status=status or self.status, owner=self.owner, dry_run=dry_run,
                                  out_dir=self.drafts)
        self.summary = summary
        self.published.update({r["table"]: r["om_id"] for r in summary if r["status"] == "imported"})
        self._show_summary(summary)
        return summary

    def _link(self, table):
        fqn = f"{self.om_service}.{self.project}.{self.dataset}.{table}"
        return f"{self.ui_url}/table/{fqn}"

    def _show_summary(self, summary):
        rows, plain = [], []
        for r in summary:
            if r["status"] == "imported":
                where = f"<a href='{self._link(r['table'])}' target='_blank'>open in {self.target_name}</a>"
            elif r["status"] == "dry-run":
                where = f"draft saved in {html.escape(self.drafts)}/"
            else:
                where = f"<span style='color:#c0392b'>{html.escape(r['detail'][:220])}</span>"
            mark = {"imported": "✔", "dry-run": "✔"}.get(r["status"], "✖")
            rows.append([f"{mark} {html.escape(r['table'])}", r["rules"], html.escape(r["status"]), where])
            plain.append(f"{mark} {r['table']:<22}{r['rules']:>3} rules  {r['status']:<9}{'' if r['status'] != 'failed' else r['detail'][:200]}")
        _html(_table(["Table", "Rules", "Status", "Result"], rows), "\n".join(plain))

    def _yaml_path(self, table, kind="draft"):
        folder = self.drafts if kind == "draft" else self.approved
        paths = glob.glob(os.path.join(folder, f"{table}_v*.odcs.yaml"))
        if not paths:
            raise FileNotFoundError(f"no {kind} contract for {table} yet; run demo.discover(['{table}']) first")
        return max(paths, key=lambda p: _vkey(re.search(r"_v([\d.]+)\.odcs", p).group(1)))

    def review(self, table, kind="draft"):
        """The rules in one table's contract (kind="draft" or "approved"), as a table."""
        with open(self._yaml_path(table, kind)) as fh:
            contract = yaml.safe_load(fh)
        rows = []
        for obj in contract["schema"]:
            for q in obj.get("quality") or []:
                rows.append(("(table)", q))
            for p in obj.get("properties") or []:
                for q in p.get("quality") or []:
                    rows.append((p["name"], q))
        out = []
        for col, q in rows:
            desc = q.get("description", "")
            action = desc.split("action on failure:")[-1].strip(" )") if "action on failure" in desc else "check"
            out.append([html.escape(col), html.escape(q["name"]), html.escape(q.get("dimension", "")),
                        html.escape(q.get("severity", "")), html.escape(action)])
        _html(_table(["Column", "Rule", "Dimension", "Severity", "On failure"], out),
              "\n".join(" | ".join(r) for r in out))

    def show_yaml(self, table, lines=45, kind="draft"):
        """First lines of the generated ODCS contract."""
        with open(self._yaml_path(table, kind)) as fh:
            text = fh.read().splitlines()
        print("\n".join(text[:lines]) + (f"\n... ({len(text) - lines} more lines)" if len(text) > lines else ""))

    def verify(self):
        """Read each published contract back from OpenMetadata."""
        if not self.published:
            print("Nothing published yet - run demo.approve(tables) first.")
            return
        rows = []
        for table, cid in self.published.items():
            c = yaml.safe_load(self.om.export_yaml(cid))
            rows.append([html.escape(table), html.escape(str(c.get("name"))), html.escape(str(c.get("status"))),
                         html.escape(str(c.get("version"))), _count_quality(c),
                         f"<a href='{self._link(table)}' target='_blank'>open</a>"])
        _html(_table(["Table", "Contract in OpenMetadata", "Status", "OpenMetadata version", "Quality checks", "UI"], rows),
              "\n".join(" | ".join(map(str, r)) for r in rows))

    # ------------------------------------------------------------------ human review: edit, approve, version
    def edit(self, table, remove=(), severity=None):
        """Edit the DRAFT contract: drop rules by name, or change a rule's severity ("warning" / "error").
        (You can also open the YAML in the file browser, edit it, and save.)"""
        path = self._yaml_path(table)
        with open(path) as fh:
            contract = yaml.safe_load(fh)
        remove, severity, changes = set(remove or ()), severity or {}, []

        def fix(rules):
            keep = []
            for q in rules or []:
                if q["name"] in remove:
                    changes.append(f"removed {q['name']}")
                    continue
                if q["name"] in severity:
                    q["severity"] = severity[q["name"]]
                    changes.append(f"{q['name']}: severity -> {severity[q['name']]}")
                keep.append(q)
            return keep

        for obj in contract["schema"]:
            for holder in [obj] + list(obj.get("properties") or []):
                if "quality" in holder:
                    holder["quality"] = fix(holder["quality"])
                    if not holder["quality"]:
                        del holder["quality"]
        with open(path, "w") as fh:
            fh.write(to_yaml(contract))
        print(f"{table}: " + ("; ".join(changes) if changes else "no change") + f"  ({_count_quality(contract)} rules in the draft)")
        return changes

    def _registry(self):
        path = os.path.join(self.out_dir, "registry.json")
        return path, (json.load(open(path)) if os.path.exists(path) else {})

    def approve(self, tables=None, version=None, by="", note="", status="active", bump="minor", force=False):
        """Publish the reviewed DRAFT contracts to OpenMetadata as an approved version (status "active").
        version=None (default): numbered automatically per table - 1.0.0 the first time, then the latest approved
        version bumped by `bump` ("major", "minor" or "patch"). Pass version="2.0.0" to set it yourself.
        Earlier approved versions of the same table are marked "deprecated" (kept in contracts/approved/).
        If a table's rules are identical to its current approved version, nothing is published and the version
        stays as it is (force=True publishes a new version anyway)."""
        self._need_target()
        if not tables:
            tables = sorted({re.sub(r"_v[\d.]+\.odcs\.yaml$", "", os.path.basename(p))
                             for p in glob.glob(os.path.join(self.drafts, "*.odcs.yaml"))})
        tables = [tables] if isinstance(tables, str) else tables
        os.makedirs(self.approved, exist_ok=True)
        reg_path, registry = self._registry()
        out_rows = []
        for table in tables:
            row = {"table": table, "ok": False, "deprecated": [], "error": "", "version": version or "-"}
            try:
                prior = registry.get(table, [])
                version_t = version or next_version(prior, bump)          # the version for THIS table
                row["version"] = version_t
                with open(self._yaml_path(table)) as fh:
                    c = yaml.safe_load(fh)
                current = [e for e in prior if e["status"] != "deprecated"]
                if current and not force:                                 # nothing changed -> no new version
                    cur = max(current, key=lambda e: _vkey(e["version"]))["version"]
                    cur_path = os.path.join(self.approved, f"{table}_v{cur}.odcs.yaml")
                    if os.path.exists(cur_path):
                        with open(cur_path) as fh:
                            if _fingerprint(yaml.safe_load(fh)) == _fingerprint(c):
                                row.update(ok=True, version=cur, unchanged=True)
                                out_rows.append(row)
                                continue
                today = date.today().isoformat()
                c["version"], c["status"] = version_t, status
                desc = c.setdefault("description", {})
                desc["purpose"] = (f"{desc.get('purpose', '')} Approved v{version_t} by {by or 'data owner'} on {today}."
                                   + (f" {note}" if note else "")).strip()
                text = to_yaml(c)
                self.published[table] = self._publish_contract(
                    table, text, c, {"by": by or "data owner", "date": today, "note": note})
                with open(os.path.join(self.approved, f"{table}_v{version_t}.odcs.yaml"), "w") as fh:
                    fh.write(text)
                entries = [e for e in registry.get(table, []) if e["version"] != version_t]
                for old in entries:                                   # older approved versions -> deprecated
                    if _vkey(old["version"]) < _vkey(version_t) and old["status"] != "deprecated":
                        old["status"] = "deprecated"
                        row["deprecated"].append(old["version"])
                        old_path = os.path.join(self.approved, f"{table}_v{old['version']}.odcs.yaml")
                        if os.path.exists(old_path):
                            with open(old_path) as fh:
                                oc = yaml.safe_load(fh)
                            oc["status"] = "deprecated"
                            with open(old_path, "w") as fh:
                                fh.write(to_yaml(oc))
                entries.append({"version": version_t, "status": status, "approved_by": by or "data owner",
                                "approved_at": today, "note": note, "rules": _count_quality(c)})
                registry[table] = sorted(entries, key=lambda e: _vkey(e["version"]))
                row["ok"] = True
            except Exception as e:                                    # keep going with the other tables
                row["error"] = f"{type(e).__name__}: {str(e)[:220]}"
            out_rows.append(row)
        with open(reg_path, "w") as fh:
            json.dump(registry, fh, indent=2)
        rows = []
        for r in out_rows:
            if r.get("unchanged"):
                rows.append([f"= {html.escape(r['table'])}", html.escape(r["version"]), "unchanged", "-",
                             "no change in the rules - no new version"])
            elif r["ok"]:
                rows.append([f"\u2714 {html.escape(r['table'])}", html.escape(r["version"]), html.escape(status),
                             html.escape(", ".join("v" + v for v in r["deprecated"]) or "-"),
                             f"<a href='{self._link(r['table'])}' target='_blank'>open in {self.target_name}</a>"])
            else:
                rows.append([f"\u2716 {html.escape(r['table'])}", "-", "-", "-",
                             f"<span style='color:#c0392b'>{html.escape(r['error'])}</span>"])
        _html(_table(["Table", "Approved version", "Status", "Deprecated", "Result"], rows),
              "\n".join(f"{r['table']}: {'unchanged, stays v' + r['version'] if r.get('unchanged') else 'approved v' + r['version'] if r['ok'] else r['error']}" for r in out_rows))
        return out_rows

    def history(self, table):
        """Approved versions of a table's contract, newest last."""
        _, registry = self._registry()
        entries = registry.get(table, [])
        rows = [[html.escape(e["version"]), html.escape(e["status"]), html.escape(e["approved_by"]),
                 html.escape(e["approved_at"]), e["rules"], html.escape(e.get("note", ""))] for e in entries]
        _html(_table(["Version", "Status", "Approved by", "Date", "Rules", "Note"], rows),
              "\n".join(" | ".join(map(str, r)) for r in rows) or f"no approved version of {table} yet")

    def _need_target(self):
        if not self._target_ready:
            raise RuntimeError("call demo.connect() first")
