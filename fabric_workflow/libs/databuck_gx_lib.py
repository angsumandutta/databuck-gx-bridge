# ====================================================================================
# databuck_gx library: DataBuck rules -> Great Expectations (converter + validator).
# Self-contained copy of databuck_gx_converter.py and databuck_gx_validator.py. Do not edit.
# ====================================================================================
import json
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import great_expectations as gx
from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (BooleanType, ByteType, DecimalType, IntegerType, LongType, ShortType,
                               StringType)


_ROW_SECTIONS = ("warn", "drop", "fail")


# --------------------------------------------------------------------------- config
@dataclass
class GateConfig:
    # DataBuck severity -> GX severity
    severity_map: Dict[str, str] = field(default_factory=lambda: {"fail": "critical", "warn": "warning", "drop": "info"})
    # Max allowed % of failing rows per severity. 0.0 = any failure blocks. None = never blocks.
    max_fail_pct: Dict[str, Optional[float]] = field(default_factory=lambda: {"fail": 0.0, "warn": None, "drop": None})
    dataset_check_blocks: bool = True   # a failing dataset check blocks the gate
    errors_block: bool = True           # an unevaluable fail-severity rule / dataset check blocks the gate
    sample_rows: int = 5                # violating rows kept per failed dataset check (0 = none)


# --------------------------------------------------------------------------- rule model
@dataclass
class Rule:
    name: str
    severity: str                    # warn | drop | fail | dataset_check
    expression: Optional[str]        # SQL boolean expr (row rule) or SQL returning violating rows (dataset check)
    kind: str                        # row_rule | dataset_check
    gx_column: Optional[str] = None  # db_rule_0000 ... (row rules only)
    status: str = "PARSED"           # PARSED | CONVERTED | CONVERSION_ERROR
    error: Optional[str] = None

    def as_dict(self) -> Dict[str, Any]:
        return {"name": self.name, "severity": self.severity, "kind": self.kind, "gx_column": self.gx_column,
                "expression": self.expression, "status": self.status, "error": self.error}




_ID = r"`?([A-Za-z_][A-Za-z0-9_]*)`?"
_NUM = r"[-+]?\d+(?:\.\d+)?"
_STR = r"'[^'\\]*'"
_ITEM = rf"(?:{_NUM}|{_STR})"
_P_NOTNULL = re.compile(rf"^{_ID}\s+IS\s+NOT\s+NULL$", re.I | re.S)
_P_BETWEEN = re.compile(rf"^{_ID}\s+BETWEEN\s+({_NUM})\s+AND\s+({_NUM})$", re.I | re.S)
_P_COMPARE = re.compile(rf"^{_ID}\s*(>=|<=|>|<)\s*({_NUM})$", re.S)
_P_EQ = re.compile(rf"^{_ID}\s*(=|==|<>|!=)\s*({_NUM}|{_STR})$", re.S)
_P_IN = re.compile(rf"^{_ID}\s+(NOT\s+)?IN\s*\(\s*((?:{_ITEM}\s*,\s*)*{_ITEM})\s*\)$", re.I | re.S)
_P_REGEX = re.compile(rf"^{_ID}\s+(?:RLIKE|REGEXP)\s+({_STR})$", re.I | re.S)
_INTEGRAL = (ByteType, ShortType, IntegerType, LongType, DecimalType)


def _num(tok: str):
    return float(tok) if "." in tok else int(tok)


def _is_str(tok: str) -> bool:
    return tok.startswith("'")


def _items(blob: str) -> List[str]:
    return re.findall(_ITEM, blob)


def _translate(expression: str, fields: Dict[str, Any]):
    """-> (parts, reason). parts = [(ExpectationClassName, kwargs, part_name), ...] or None if not translatable."""
    s = (expression or "").strip()
    while s.startswith("(") and s.endswith(")") and "(" not in s[1:-1] and ")" not in s[1:-1]:
        s = s[1:-1].strip()

    def col_of(name: str):
        f = fields.get(name.lower())
        return f if f else (None, None)

    def notnull(c):
        return ("ExpectColumnValuesToNotBeNull", {"column": c}, "not_null")

    m = _P_NOTNULL.match(s)
    if m:
        c, t = col_of(m.group(1))
        return ([("ExpectColumnValuesToNotBeNull", {"column": c}, "main")], None) if c else (None, "unknown column")

    def need_numeric(c, t):
        if c is None:
            return "unknown column"
        if isinstance(t, (StringType,)):
            return "numeric literal against a string column (Spark implicit cast)"
        if not isinstance(t, _INTEGRAL):
            return f"column type {t.simpleString()} not translated (float/NaN or other type semantics)"
        return None

    m = _P_BETWEEN.match(s)
    if m:
        c, t = col_of(m.group(1)); why = need_numeric(c, t)
        if why: return None, why
        return ([("ExpectColumnValuesToBeBetween", {"column": c, "min_value": _num(m.group(2)), "max_value": _num(m.group(3))}, "main"),
                 notnull(c)], None)

    m = _P_COMPARE.match(s)
    if m:
        c, t = col_of(m.group(1)); why = need_numeric(c, t)
        if why: return None, why
        op, v = m.group(2), _num(m.group(3))
        kw = {">=": {"min_value": v}, ">": {"min_value": v, "strict_min": True},
              "<=": {"max_value": v}, "<": {"max_value": v, "strict_max": True}}[op]
        return ([("ExpectColumnValuesToBeBetween", {"column": c, **kw}, "main"), notnull(c)], None)

    def literal_ok(c, t, toks):
        if c is None:
            return "unknown column"
        if all(_is_str(x) for x in toks):
            return None if isinstance(t, StringType) else "string literal against a non-string column (Spark implicit cast)"
        if not any(_is_str(x) for x in toks):
            return need_numeric(c, t)
        return "mixed string and numeric literals"

    m = _P_EQ.match(s)
    if m:
        c, t = col_of(m.group(1)); tok = m.group(3); why = literal_ok(c, t, [tok])
        if why: return None, why
        val = tok[1:-1] if _is_str(tok) else _num(tok)
        cls = "ExpectColumnValuesToBeInSet" if m.group(2) in ("=", "==") else "ExpectColumnValuesToNotBeInSet"
        return ([(cls, {"column": c, "value_set": [val]}, "main"), notnull(c)], None)

    m = _P_IN.match(s)
    if m:
        c, t = col_of(m.group(1)); toks = _items(m.group(3)); why = literal_ok(c, t, toks)
        if why: return None, why
        vals = [x[1:-1] if _is_str(x) else _num(x) for x in toks]
        cls = "ExpectColumnValuesToNotBeInSet" if m.group(2) else "ExpectColumnValuesToBeInSet"
        return ([(cls, {"column": c, "value_set": vals}, "main"), notnull(c)], None)

    m = _P_REGEX.match(s)
    if m:
        c, t = col_of(m.group(1))
        if c is None: return None, "unknown column"
        if not isinstance(t, StringType): return None, "regex on a non-string column"
        return ([("ExpectColumnValuesToMatchRegex", {"column": c, "regex": m.group(2)[1:-1]}, "main"), notnull(c)], None)

    return None, "SQL pattern not recognised as a single built-in expectation"


@dataclass
class NativeMapping:
    """How one DataBuck rule was expressed in GX (built-in expectation(s) or custom-SQL fallback)."""
    rule: str
    rule_id: str
    kind: str                          # "builtin" | "custom_sql"
    expectation_types: List[str]       # e.g. ["ExpectColumnValuesToBeBetween", "ExpectColumnValuesToNotBeNull"]
    kwargs: List[Dict[str, Any]]
    reason: Optional[str] = None       # why it fell back to custom SQL

    def label(self) -> str:
        return " + ".join(self.expectation_types)

    def as_dict(self) -> Dict[str, Any]:
        return {"rule": self.rule, "rule_id": self.rule_id, "kind": self.kind,
                "expectations": self.expectation_types, "kwargs": self.kwargs, "fallback_reason": self.reason}


def _esc_braces(sql: str) -> str:
    """GX fills the {batch} placeholder with str.format-style substitution, so literal braces in rule SQL
    (e.g. a regex quantifier like [0-9]{4}) must be doubled or GX rejects the query."""
    return sql.replace("{", "{{").replace("}", "}}")


def _read_rules_file(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        if path.lower().endswith((".yaml", ".yml")):
            import yaml  # add pyyaml to --additional-python-modules
            doc = yaml.safe_load(f)
        else:
            doc = json.load(f)
    if not isinstance(doc, dict):
        raise ValueError("Rules file must contain a top-level object/mapping")
    return doc


def _parse_rules(doc: Dict[str, Any]) -> List[Rule]:
    rules: List[Rule] = []
    for sev in _ROW_SECTIONS:
        section = doc.get(sev) or {}
        if not isinstance(section, dict):
            raise ValueError(f"'{sev}' must be an object/mapping of name -> SQL expression")
        for name, expr in section.items():
            rules.append(Rule(str(name), sev, str(expr), "row_rule"))
    for i, rule in enumerate(r for r in rules if r.kind == "row_rule"):
        rule.gx_column = f"db_rule_{i:04d}"
    for i, chk in enumerate(doc.get("dataset_checks") or []):
        rules.append(Rule(str(chk.get("name", "<unnamed_dataset_check>")), "dataset_check",
                          chk.get("sql"), "dataset_check", gx_column=f"db_check_{i:04d}"))
    return rules


# --------------------------------------------------------------------------- conversion result
@dataclass
class ConversionResult:
    rules: List[Rule]
    verified: bool
    suite: Optional[Any]            # gx.ExpectationSuite (None if there are no convertible row rules)
    suite_name: str
    config: GateConfig

    @property
    def row_rules(self) -> List[Rule]:
        """Row rules that are in the suite."""
        return [r for r in self.rules if r.kind == "row_rule" and r.status != "CONVERSION_ERROR"]

    @property
    def rejected(self) -> List[Rule]:
        return [r for r in self.rules if r.status == "CONVERSION_ERROR"]

    @property
    def dataset_checks(self) -> List[Rule]:
        return [r for r in self.rules if r.kind == "dataset_check"]

    def summary(self) -> Dict[str, Any]:
        return {"verified_against_dataframe": self.verified,
                "row_rules_in_suite": len(self.row_rules),
                "row_rules_rejected": len(self.rejected),
                "dataset_checks": len(self.dataset_checks),
                "suite": self.suite_name}

    def to_json(self) -> str:
        """Audit-friendly dump of what was converted and what was rejected (and why)."""
        return json.dumps({"summary": self.summary(), "rules": [r.as_dict() for r in self.rules]}, indent=2)

    def column_to_rule(self) -> Dict[str, Rule]:
        return {r.gx_column: r for r in self.row_rules}

    def builtin_suite(self, df: DataFrame, name: Optional[str] = None, select: str = "*"):
        
        fields = {f.name.lower(): (f.name, f.dataType) for f in df.schema.fields}
        expectations, mappings = [], []
        for r in self.row_rules:
            parts, why = _translate(r.expression, fields)
            base_meta = {"rule_id": r.gx_column, "rule": r.name, "sdk_severity": r.severity, "kind": "row_rule"}
            if parts:
                for cls, kw, part in parts:
                    expectations.append(getattr(gx.expectations, cls)(
                        **kw, severity=self.config.severity_map.get(r.severity, "critical"),
                        description=f"DataBuck rule {r.name} ({r.severity})", meta={**base_meta, "part": part}))
                mappings.append(NativeMapping(r.name, r.gx_column, "builtin", [c for c, _, _ in parts],
                                              [dict(k) for _, k, _ in parts]))
            else:
                query = f"SELECT {select} FROM {{batch}} WHERE NOT coalesce(({_esc_braces(r.expression)}), false)"
                expectations.append(gx.expectations.UnexpectedRowsExpectation(
                    unexpected_rows_query=query, severity=self.config.severity_map.get(r.severity, "critical"),
                    description=f"DataBuck rule {r.name} ({r.severity})", meta={**base_meta, "part": "main"}))
                mappings.append(NativeMapping(r.name, r.gx_column, "custom_sql", ["UnexpectedRowsExpectation"],
                                              [{"unexpected_rows_query": query}], why))
        for r in self.dataset_checks:
            if not r.expression:
                continue
            query = "{batch}".join(_esc_braces(p) for p in str(r.expression).split("{{DATAFRAME}}"))
            expectations.append(gx.expectations.UnexpectedRowsExpectation(
                unexpected_rows_query=query, description=f"DataBuck dataset check {r.name}",
                meta={"rule_id": r.gx_column, "rule": r.name, "sdk_severity": "dataset_check",
                      "kind": "dataset_check", "part": "main"}))
            mappings.append(NativeMapping(r.name, r.gx_column, "custom_sql", ["UnexpectedRowsExpectation"],
                                          [{"unexpected_rows_query": query}], "dataset check (custom SQL by nature)"))
        suite = (gx.ExpectationSuite(name=name or f"{self.suite_name}_builtin", expectations=expectations)
                 if expectations else None)
        return suite, mappings

    def native_suite(self, name: Optional[str] = None, select: str = "*"):
        
        expectations = []
        for r in self.row_rules:
            query = f"SELECT {select} FROM {{batch}} WHERE NOT coalesce(({_esc_braces(r.expression)}), false)"
            expectations.append(gx.expectations.UnexpectedRowsExpectation(
                unexpected_rows_query=query,
                severity=self.config.severity_map.get(r.severity, "critical"),
                description=f"DataBuck rule {r.name} ({r.severity})",
                meta={"rule_id": r.gx_column, "rule": r.name, "sdk_severity": r.severity, "kind": "row_rule"}))
        for r in self.dataset_checks:
            if not r.expression:
                continue
            query = "{batch}".join(_esc_braces(p) for p in str(r.expression).split("{{DATAFRAME}}"))
            expectations.append(gx.expectations.UnexpectedRowsExpectation(
                unexpected_rows_query=query,
                description=f"DataBuck dataset check {r.name}",
                meta={"rule_id": r.gx_column, "rule": r.name, "sdk_severity": "dataset_check", "kind": "dataset_check"}))
        if not expectations:
            return None
        return gx.ExpectationSuite(name=name or f"{self.suite_name}_native", expectations=expectations)

    def rule_frame(self, df: DataFrame, persist: bool = False) -> DataFrame:
        """Boolean DataFrame: one column per suite expectation (same names), NULL -> False.
        Feed this to GX as the batch's dataframe. Requires a verified conversion."""
        if not self.verified:
            raise ValueError("Conversion is not verified against a DataFrame. "
                             "Call DataBuckGXConverter(...).convert(df) first.")
        out = df.select(*[F.coalesce(F.expr(r.expression), F.lit(False)).alias(r.gx_column) for r in self.row_rules])
        if persist:
            try:
                out = out.persist(StorageLevel.MEMORY_AND_DISK)
            except Exception:
                pass  # serverless / shared clusters may not allow caching
        return out


# --------------------------------------------------------------------------- converter
class DataBuckGXConverter:
    """DataBuck rules file -> GX-ready artifacts. Never executes rules against data."""

    def __init__(self, rules_path: Optional[str] = None, rules: Optional[Dict[str, Any]] = None,
                 config: Optional[GateConfig] = None, suite_name: str = "databuck_sdk_suite"):
        if (rules_path is None) == (rules is None):
            raise ValueError("Provide exactly one of rules_path or rules (an already-parsed dict)")
        self.rules_path = rules_path
        self.config = config or GateConfig()
        self.suite_name = suite_name
        self._doc = _read_rules_file(rules_path) if rules_path else rules

    def convert(self, df: Optional[DataFrame] = None) -> ConversionResult:
        rules = _parse_rules(self._doc)
        verified = df is not None
        for r in rules:
            if r.kind != "row_rule":
                continue
            if not verified:
                r.status = "CONVERTED"
                continue
            try:
                dtype = df.select(F.expr(r.expression).alias("_t")).schema[0].dataType  # analysis only, no scan
                if not isinstance(dtype, BooleanType):
                    raise TypeError(f"Expected BOOLEAN, got {dtype.simpleString()}")
                r.status = "CONVERTED"
            except Exception as e:
                r.status, r.error = "CONVERSION_ERROR", str(e)[:1000]
        return ConversionResult(rules, verified, self._build_suite(rules), self.suite_name, self.config)

    def _build_suite(self, rules: List[Rule]):
        ok = [r for r in rules if r.kind == "row_rule" and r.status != "CONVERSION_ERROR"]
        if not ok:
            return None
        # Pass expectations to the constructor: add_expectation() needs an active GX data context,
        # which would make standalone conversion (no context yet) fail.
        expectations = [gx.expectations.ExpectColumnValuesToBeInSet(
            column=r.gx_column,
            value_set=[True],
            severity=self.config.severity_map.get(r.severity, "critical"),
            description=f"DataBuck rule {r.name} ({r.severity})",
            meta={"rule": r.name, "sdk_severity": r.severity},
        ) for r in ok]
        return gx.ExpectationSuite(name=self.suite_name, expectations=expectations)


# ---------------------------------------------------------------- validator
import json
import os
import uuid
import datetime as dt
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import great_expectations as gx
from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F




ENGINES = ("boolean_columns", "checkpoint", "builtin", "single_pass")

# how each engine expresses rules, shown per rule in the report's gx_expectation column
_DEFAULT_LABELS = {
    "boolean_columns": ("ExpectColumnValuesToBeInSet (boolean column)", "none (Spark SQL, outside GX)"),
    "checkpoint": ("UnexpectedRowsExpectation", "UnexpectedRowsExpectation"),
    "builtin": ("UnexpectedRowsExpectation", "UnexpectedRowsExpectation"),
    "single_pass": ("none (Spark SQL aggregation)", "none (Spark SQL, outside GX)"),
}


class DataQualityGateError(Exception):
    """Raised by ValidationReport.raise_if_breached() when the quality gate fails."""


# --------------------------------------------------------------------------- report
@dataclass
class ValidationReport:
    run_id: str
    run_ts: dt.datetime
    rules_file: Optional[str]
    total_rows: int
    rows: List[Dict[str, Any]]
    summary: Dict[str, Any]
    _spark: Any = None

    @property
    def breaches(self) -> List[Dict[str, Any]]:
        return [r for r in self.rows if r["gate_breach"]]

    @property
    def passed(self) -> bool:
        return not self.breaches

    def to_spark(self) -> DataFrame:
        schema = ("run_id string, run_ts timestamp, rules_file string, rule string, kind string, sdk_severity string, "
                  "status string, total_rows long, invalid_rows long, invalid_pct double, error string, sample string, "
                  "gate_breach boolean, gx_expectation string")
        return self._spark.createDataFrame(self.rows, schema=schema)

    def show(self, n: int = 100) -> None:
        self.to_spark().orderBy("gate_breach", "kind", "sdk_severity", "rule",
                                ascending=[False, True, True, True]).show(n, truncate=60)

    def save_json(self, directory: str) -> str:
        os.makedirs(directory, exist_ok=True)
        path = os.path.join(directory, f"dq_report_{self.run_id}.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"summary": self.summary, "rules": self.rows}, f, indent=2, default=str)
        return path

    def save_table(self, table: str, mode: str = "append") -> None:
        self.to_spark().write.mode(mode).saveAsTable(table)

    def raise_if_breached(self) -> None:
        if self.breaches:
            raise DataQualityGateError(f"Data quality gate FAILED: {len(self.breaches)} breach(es): "
                                       + ", ".join(b["rule"] for b in self.breaches[:10]))


# --------------------------------------------------------------------------- validator
class DataBuckGXValidator:
    """Convert + run. Rules file is given once; the DataFrame is given per run() so the same
    validator can be reused for many batches."""

    def __init__(self, rules_path: Optional[str] = None, rules: Optional[Dict[str, Any]] = None,
                 config: Optional[GateConfig] = None):
        self.config = config or GateConfig()
        self.converter = DataBuckGXConverter(rules_path=rules_path, rules=rules, config=self.config)
        self.rules_path = rules_path

    # public ---------------------------------------------------------------
    def run(self, df: DataFrame, run_id: Optional[str] = None, cache: bool = True,
            engine: str = "boolean_columns", gx_project_dir: Optional[str] = None) -> ValidationReport:
        """engine="boolean_columns" (default): rules are evaluated once into a cached boolean table and
            GX validates it. Fastest; dataset checks run in Spark outside GX.
        engine="checkpoint": the standard GX way. Every rule (row rules and dataset checks) is a native GX
            UnexpectedRowsExpectation run by a GX Checkpoint. Pass gx_project_dir (a folder, e.g. on a UC
            Volume) to get a persistent GX project with stored validation results and Data Docs; without it
            an in-memory context is used (no Data Docs). One Spark query per rule, so the DataFrame is cached.
        engine="builtin": the typical GX way. Rules that translate EXACTLY become GX's own expectation types
            (not-null, between, in-set, regex ...); the rest, and dataset checks, fall back to
            UnexpectedRowsExpectation. Run by a Checkpoint like "checkpoint". The summary reports how many
            rules translated; the report's gx_expectation column says which expectation each rule became.
        engine="single_pass": Spark only (GX is NOT used). ALL row rules are counted in ONE aggregation over
            the data: no cache, no GX overhead. Same report and gate. Use it for very large tables."""
        if engine not in ENGINES:
            raise ValueError(f"engine must be one of {ENGINES}")
        run_id = run_id or uuid.uuid4().hex[:12]
        run_ts = dt.datetime.now(dt.timezone.utc)
        self.converter.suite_name = f"databuck_sdk_suite_{run_id}"
        full = self.converter.convert(df)                     # verified against df; kept whole for reporting
        if engine in ("checkpoint", "builtin"):
            stats, dataset_rows, total_rows, gx_error, extra = self._run_checkpoint(
                df, full, run_id, gx_project_dir, cache, style="builtin" if engine == "builtin" else "unexpected_rows")
        elif engine == "single_pass":
            stats, dataset_rows, total_rows, gx_error, extra = self._run_single_pass(df, full, run_id)
        else:
            stats, dataset_rows, total_rows, gx_error, extra = self._run_boolean_columns(df, full, run_id, cache)

        labels = extra.pop("_labels", {})
        rows = self._build_rows(full, stats, dataset_rows, total_rows, run_id, run_ts, labels, engine)
        summary = {
            "run_id": run_id, "engine": engine, "rules_file": self.rules_path, "total_rows": total_rows,
            **{k: v for k, v in full.summary().items() if k != "suite"},
            "passed": sum(r["status"] == "PASS" for r in rows), "failed": sum(r["status"] == "FAIL" for r in rows),
            "errors": sum(r["status"] == "ERROR" for r in rows), "gate_breaches": sum(r["gate_breach"] for r in rows),
            "gx_error": gx_error, "empty_dataframe": total_rows == 0, **extra,
        }
        return ValidationReport(run_id, run_ts, self.rules_path, total_rows, rows, summary, df.sparkSession)

    # internals ------------------------------------------------------------
    def _run_boolean_columns(self, df, full: ConversionResult, run_id: str, cache: bool):
        conv = full
        stats: Dict[str, Dict[str, Any]] = {}                 # gx_column -> {invalid, error}
        executable = list(conv.row_rules)
        gx_df, total_rows, gx_error = None, 0, None
        if executable:
            try:
                gx_df, total_rows = self._materialize(conv, df, cache)
            except Exception:
                # combined run failed -> isolate rules that fail at runtime, rebuild with the rest
                good = []
                for r in executable:
                    err = self._probe(df, r)
                    if err:
                        stats[r.gx_column] = {"error": err}
                    else:
                        good.append(r)
                executable = good
                conv = self._subset(conv, executable)
                if executable:
                    gx_df, total_rows = self._materialize(conv, df, cache)
            if executable and total_rows == 0:
                # GX returns no counts for an empty frame; every rule passes vacuously. Flagged in the summary.
                for r in executable:
                    stats[r.gx_column] = {"invalid": 0}
            elif executable:
                gx_error = self._run_gx(conv, gx_df, run_id, stats)
            if gx_df is not None:
                try: gx_df.unpersist()
                except Exception: pass
        # rules GX produced no number for -> error
        for r in executable:
            s = stats.get(r.gx_column)
            if s is None or s.get("invalid") is None:
                stats[r.gx_column] = {"error": (s or {}).get("error") or gx_error or "no GX result returned for this rule"}
        return stats, self._run_dataset_checks(df, full, run_id), total_rows, gx_error, {}

    def _run_single_pass(self, df, full: ConversionResult, run_id: str):
        """One Spark aggregation computes every rule's violation count (and the row count) in a single scan.
        No cache and no GX. A rule that fails at runtime is isolated and the aggregation re-run without it."""
        stats: Dict[str, Dict[str, Any]] = {}

        def aggregate(rules: List[Rule]) -> Dict[str, Any]:
            aggs = [F.count(F.lit(1)).alias("_total")] + [
                F.sum(F.when(F.coalesce(F.expr(r.expression), F.lit(False)), 0).otherwise(1)).alias(r.gx_column)
                for r in rules]
            return df.agg(*aggs).collect()[0].asDict()

        rules, out = list(full.row_rules), None
        if rules:
            try:
                out = aggregate(rules)
            except Exception:
                good = []
                for r in rules:
                    err = self._probe(df, r)
                    if err:
                        stats[r.gx_column] = {"error": err}
                    else:
                        good.append(r)
                rules = good
                out = aggregate(rules) if rules else None
        total_rows = int(out["_total"] or 0) if out else df.count()
        for r in rules:
            stats[r.gx_column] = {"invalid": int(out[r.gx_column] or 0)}   # SUM over zero rows is NULL -> 0
        return stats, self._run_dataset_checks(df, full, run_id), total_rows, None, {}

    def _run_checkpoint(self, df, full: ConversionResult, run_id: str, project_dir: Optional[str], cache: bool,
                        style: str = "unexpected_rows"):
        """Standard GX flow: suite -> validation definition -> Checkpoint (+ Data Docs when a project dir is given)."""
        from great_expectations.checkpoint import UpdateDataDocsAction
        stats: Dict[str, Dict[str, Any]] = {}
        dataset_rows: List[Dict[str, Any]] = []
        gx_error, extra, cached = None, {}, False
        if cache:
            try:
                df.persist(StorageLevel.MEMORY_AND_DISK)      # one scan per rule: cache the source once
                cached = True
            except Exception:
                pass                                          # serverless / shared clusters may not allow caching
        try:
            total_rows = df.count()
            by_id: Dict[str, List[Any]] = {}
            if style == "builtin":
                suite, mappings = full.builtin_suite(df, name="databuck_sdk_suite")
                extra["_labels"] = {m.rule_id: m.label() for m in mappings}
                extra["builtin_rules"] = sum(m.kind == "builtin" for m in mappings if m.reason != "dataset check (custom SQL by nature)")
                extra["custom_sql_rules"] = sum(m.kind == "custom_sql" for m in mappings if m.reason != "dataset check (custom SQL by nature)")
                extra["fallback_reasons"] = {m.rule: m.reason for m in mappings if m.kind == "custom_sql" and m.reason
                                             and m.reason != "dataset check (custom SQL by nature)"}
            else:
                suite = full.native_suite(name="databuck_sdk_suite")
            if suite is not None and total_rows > 0:       # zero rows: nothing to validate, all rules pass vacuously
                ctx = (gx.get_context(mode="file", project_root_dir=project_dir) if project_dir
                       else gx.get_context(mode="ephemeral"))
                ds = ctx.data_sources.add_or_update_spark(name="databuck_spark", persist=False)  # we manage caching; GX's own persist fails on serverless
                try:
                    asset = ds.get_asset("source_dataframe")
                except Exception:
                    asset = ds.add_dataframe_asset(name="source_dataframe")
                try:
                    batch_def = asset.get_batch_definition("full_dataframe")
                except Exception:
                    batch_def = asset.add_batch_definition_whole_dataframe("full_dataframe")
                suite = ctx.suites.add_or_update(suite)
                vdef = ctx.validation_definitions.add_or_update(
                    gx.ValidationDefinition(name="databuck_validation", data=batch_def, suite=suite))
                cp = ctx.checkpoints.add_or_update(gx.Checkpoint(
                    name="databuck_checkpoint", validation_definitions=[vdef],
                    actions=[UpdateDataDocsAction(name="update_data_docs")] if project_dir else [],
                    result_format={"result_format": "SUMMARY"}))
                try:
                    result = cp.run(batch_parameters={"dataframe": df})
                    for vr in result.run_results.values():
                        for r in vr.results:
                            by_id.setdefault((r.expectation_config.meta or {}).get("rule_id"), []).append(r)
                except Exception as e:
                    gx_error = str(e)[:1000]
                if project_dir:
                    try:
                        extra["data_docs"] = [d.get("site_url") for d in ctx.get_docs_sites_urls()]
                    except Exception:
                        pass

            def outcome(rule_id):
                if total_rows == 0:
                    return 0, None
                parts = by_id.get(rule_id)
                if not parts:
                    return None, gx_error or "no GX result returned for this rule"
                total = 0
                for r in parts:                       # a translated rule may be 2 expectations: counts add up
                    err = self._gx_error(r)
                    if err:
                        return None, err
                    res = r.result or {}
                    n = res.get("observed_value") if "observed_value" in res else res.get("unexpected_count")
                    if n is None:
                        return None, "GX returned no row count for this rule"
                    total += int(n)
                return total, None

            for r in full.row_rules:
                n, err = outcome(r.gx_column)
                stats[r.gx_column] = {"invalid": n} if n is not None else {"error": err}
            for r in full.dataset_checks:
                e = {"rule": r.name, "status": "ERROR", "invalid_rows": None, "error": None, "sample": None}
                if not r.expression:
                    e["error"] = "Missing dataset-check SQL"
                else:
                    n, err = outcome(r.gx_column)
                    if n is None:
                        e["error"] = err
                    else:
                        e["invalid_rows"], e["status"] = n, ("PASS" if n == 0 else "FAIL")
                        if n > 0 and self.config.sample_rows:
                            e["sample"] = self._dataset_sample(df, r, run_id)
                dataset_rows.append(e)
        finally:
            if cached:
                try: df.unpersist()
                except Exception: pass
        return stats, dataset_rows, total_rows, gx_error, extra

    @staticmethod
    def _gx_error(res) -> Optional[str]:
        """First exception message GX recorded for an expectation, or None if it ran cleanly."""
        ei = res.exception_info or {}
        if ei.get("raised_exception") and ei.get("exception_message"):
            return str(ei["exception_message"])[:1000]
        for v in ei.values():
            if isinstance(v, dict) and v.get("exception_message"):
                return str(v["exception_message"])[:1000]
        return None

    def _dataset_sample(self, df: DataFrame, r: Rule, run_id: str) -> Optional[str]:
        spark, view = df.sparkSession, f"databuck_dq_sample_{run_id}"
        df.createOrReplaceTempView(view)
        try:
            q = spark.sql(str(r.expression).replace("{{DATAFRAME}}", f"`{view}`"))
            return json.dumps([x.asDict(recursive=True) for x in q.limit(self.config.sample_rows).collect()], default=str)
        except Exception:
            return None
        finally:
            spark.catalog.dropTempView(view)

    @staticmethod
    def _subset(conv: ConversionResult, keep: List[Rule]) -> ConversionResult:
        keep_cols = {r.gx_column for r in keep}
        rules = [r for r in conv.rules if r.kind != "row_rule" or r.gx_column in keep_cols or r.status == "CONVERSION_ERROR"]
        suite = gx.ExpectationSuite(name=conv.suite_name,
                                    expectations=[e for e in conv.suite.expectations if e.column in keep_cols])
        return ConversionResult(rules, True, suite, conv.suite_name, conv.config)

    @staticmethod
    def _materialize(conv: ConversionResult, df: DataFrame, cache: bool):
        frame = conv.rule_frame(df, persist=cache)
        try:
            return frame, frame.count()    # materializes the cache and surfaces runtime errors
        except Exception:
            try: frame.unpersist()
            except Exception: pass
            raise

    @staticmethod
    def _probe(df: DataFrame, r: Rule) -> Optional[str]:
        try:
            df.select(F.sum(F.coalesce(F.expr(r.expression), F.lit(False)).cast("int"))).collect()
            return None
        except Exception as e:
            return str(e)[:1000]

    @staticmethod
    def _run_gx(conv: ConversionResult, gx_df: DataFrame, run_id: str, stats: Dict[str, Dict[str, Any]]) -> Optional[str]:
        ctx = gx.get_context(mode="ephemeral")
        asset = ctx.data_sources.add_spark(name=f"databuck_spark_{run_id}", persist=False).add_dataframe_asset(name="sdk_rule_results")
        batch_def = asset.add_batch_definition_whole_dataframe("full_dataframe")
        suite = ctx.suites.add(conv.suite)
        vdef = ctx.validation_definitions.add(
            gx.ValidationDefinition(name=f"databuck_validation_{run_id}", data=batch_def, suite=suite))
        try:
            result = vdef.run(batch_parameters={"dataframe": gx_df}, result_format="SUMMARY")
        except Exception as e:
            return str(e)[:1000]
        for res in result.results:
            col = res.expectation_config.kwargs["column"]
            stats[col] = {"invalid": (res.result or {}).get("unexpected_count")}
        return None

    def _run_dataset_checks(self, df: DataFrame, conv: ConversionResult, run_id: str) -> List[Dict[str, Any]]:
        spark, out = df.sparkSession, []
        view = f"databuck_dq_input_{run_id}"
        df.createOrReplaceTempView(view)
        try:
            for r in conv.dataset_checks:
                e = {"rule": r.name, "status": "ERROR", "invalid_rows": None, "error": None, "sample": None}
                try:
                    if not r.expression:
                        raise ValueError("Missing dataset-check SQL")
                    q = spark.sql(str(r.expression).replace("{{DATAFRAME}}", f"`{view}`"))
                    n = q.count()
                    e["invalid_rows"], e["status"] = n, ("PASS" if n == 0 else "FAIL")
                    if n > 0 and self.config.sample_rows:
                        e["sample"] = json.dumps([x.asDict(recursive=True) for x in q.limit(self.config.sample_rows).collect()], default=str)
                except Exception as ex:
                    e["error"] = str(ex)[:1000]
                out.append(e)
        finally:
            spark.catalog.dropTempView(view)
        return out

    def _breached(self, sev: str, status: str, pct: Optional[float]) -> bool:
        c = self.config
        if status == "PASS":
            return False
        if sev == "dataset_check":
            return c.dataset_check_blocks and (status == "FAIL" or (status == "ERROR" and c.errors_block))
        if status == "ERROR":
            return c.errors_block and sev == "fail"
        thr = c.max_fail_pct.get(sev)
        return thr is not None and (pct or 0.0) > thr

    def _build_rows(self, conv, stats, dataset_rows, total_rows, run_id, run_ts, labels=None,
                    engine="boolean_columns") -> List[Dict[str, Any]]:
        labels = labels or {}
        row_default, ds_default = _DEFAULT_LABELS[engine]
        base = {"run_id": run_id, "run_ts": run_ts, "rules_file": self.rules_path}
        rows = []
        for r in conv.rules:
            if r.kind != "row_rule":
                continue
            s = stats.get(r.gx_column, {})
            inv = s.get("invalid")
            if r.status == "CONVERSION_ERROR":
                status, err = "ERROR", r.error
            elif inv is None:
                status, err = "ERROR", s.get("error")
            else:
                inv = int(inv)
                status, err = ("PASS" if inv == 0 else "FAIL"), None
            pct = (100.0 * inv / total_rows) if (inv is not None and total_rows) else (0.0 if inv == 0 else None)
            rows.append({**base, "rule": r.name, "kind": "row_rule", "sdk_severity": r.severity, "status": status,
                         "total_rows": total_rows if status != "ERROR" else None, "invalid_rows": inv if status != "ERROR" else None,
                         "invalid_pct": pct if status != "ERROR" else None, "error": err, "sample": None,
                         "gate_breach": self._breached(r.severity, status, pct),
                         "gx_expectation": labels.get(r.gx_column, row_default)})
        for d in dataset_rows:
            rows.append({**base, "rule": d["rule"], "kind": "dataset_check", "sdk_severity": "dataset_check",
                         "status": d["status"], "total_rows": None, "invalid_rows": d["invalid_rows"], "invalid_pct": None,
                         "error": d["error"], "sample": d["sample"],
                         "gate_breach": self._breached("dataset_check", d["status"], None),
                         "gx_expectation": ds_default})
        return rows
