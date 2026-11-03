"""databuck_gx: run DataBuck SDK-discovered rules inside a Great Expectations (GX) pipeline.

Reads a DataBuck rules file (JSON or YAML) and validates a Spark DataFrame with GX 1.x.
Two ways to run the rules (see DataBuckGXValidator.run): "boolean_columns" and "builtin".

"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import great_expectations as gx
from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (BooleanType, ByteType, DecimalType, IntegerType, LongType, ShortType,
                               StringType)

__all__ = ["GateConfig", "Rule", "DataBuckGXConverter", "DataBuckGXValidator", "ValidationReport",
           "DataQualityGateError", "ENGINES"]


_ROW_SECTIONS = ("warn", "drop", "fail")


@dataclass
class GateConfig:
    # DataBuck severity -> GX severity
    severity_map: Dict[str, str] = field(default_factory=lambda: {"fail": "critical", "warn": "warning", "drop": "info"})
    # Max allowed % of failing rows per severity. 0.0 = any failure blocks. None = never blocks.
    max_fail_pct: Dict[str, Optional[float]] = field(default_factory=lambda: {"fail": 0.0, "warn": None, "drop": None})
    dataset_check_blocks: bool = True   # a failing dataset check blocks the gate
    errors_block: bool = True           # an unevaluable fail-severity rule / dataset check blocks the gate


@dataclass
class Rule:
    name: str
    severity: str
    expression: Optional[str]        # SQL boolean expr (row rule) or SQL returning violating rows (dataset check)
    kind: str
    gx_column: Optional[str] = None
    status: str = "PARSED"
    error: Optional[str] = None


# A DataBuck SQL rule becomes a native GX Expectation only when the result is provably identical to
# running the SQL; everything else falls back to UnexpectedRowsExpectation (custom SQL).
# In DataBuck a NULL result is a violation but GX column checks ignore NULLs, so every translated rule
# except IS NOT NULL also gets a companion ExpectColumnValuesToNotBeNull (violations = sum of both).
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
    kind: str
    expectation_types: List[str]
    kwargs: List[Dict[str, Any]]
    reason: Optional[str] = None

    def label(self) -> str:
        return " + ".join(self.expectation_types)


def _esc_braces(sql: str) -> str:
    """GX fills the {batch} placeholder with str.format-style substitution, so literal braces in rule SQL
    (e.g. a regex quantifier like [0-9]{4}) must be doubled or GX rejects the query."""
    return sql.replace("{", "{{").replace("}", "}}")


def _read_rules_file(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        if path.lower().endswith((".yaml", ".yml")):
            import yaml  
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

    def builtin_suite(self, df: DataFrame, name: Optional[str] = None, select: str = "*"):
        """GX's own expectation types wherever a rule translates exactly (see _translate); every other
        rule and every dataset check becomes an UnexpectedRowsExpectation (custom SQL).
        Needs df (its schema decides whether a translation is safe).
        Returns (suite, mappings): mappings says, per rule, which GX expectation(s) it became and why
        any rule fell back. A translated rule can be 2 expectations (the check + a NULL companion); its
        violation count is the sum of both."""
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
                pass  
        return out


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
        expectations = [gx.expectations.ExpectColumnValuesToBeInSet(
            column=r.gx_column,
            value_set=[True],
            severity=self.config.severity_map.get(r.severity, "critical"),
            description=f"DataBuck rule {r.name} ({r.severity})",
            meta={"rule": r.name, "sdk_severity": r.severity},
        ) for r in ok]
        return gx.ExpectationSuite(name=self.suite_name, expectations=expectations)


ENGINES = ("boolean_columns", "builtin")

_DEFAULT_LABELS = {
    "boolean_columns": ("ExpectColumnValuesToBeInSet (boolean column)", "none (Spark SQL, outside GX)"),
    "builtin": ("UnexpectedRowsExpectation", "UnexpectedRowsExpectation"),
}


class DataQualityGateError(Exception):
    """Raised by ValidationReport.raise_if_breached() when the quality gate fails."""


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
                  "status string, total_rows long, invalid_rows long, invalid_pct double, error string, "
                  "gate_breach boolean, gx_expectation string")
        return self._spark.createDataFrame(self.rows, schema=schema)

    def raise_if_breached(self) -> None:
        if self.breaches:
            raise DataQualityGateError(f"Data quality gate FAILED: {len(self.breaches)} breach(es): "
                                       + ", ".join(b["rule"] for b in self.breaches[:10]))


class DataBuckGXValidator:
    """Convert + run. Rules file is given once; the DataFrame is given per run() so the same
    validator can be reused for many batches."""

    def __init__(self, rules_path: Optional[str] = None, rules: Optional[Dict[str, Any]] = None,
                 config: Optional[GateConfig] = None):
        self.config = config or GateConfig()
        self.converter = DataBuckGXConverter(rules_path=rules_path, rules=rules, config=self.config)
        self.rules_path = rules_path

    def run(self, df: DataFrame, run_id: Optional[str] = None, cache: bool = True,
            engine: str = "boolean_columns") -> ValidationReport:
        """Convert the rules to GX and run them on `df`.

        engine="boolean_columns" (default): Spark evaluates every rule once into a cached true/false column,
            and GX checks each column is all True. Fastest; keeps the rule SQL exactly as written.
            Dataset checks run in Spark, outside GX.
        engine="builtin": rules that translate exactly become GX's own Expectations (not-null, between,
            in-set, regex, ...); the rest, and the dataset checks, run as UnexpectedRowsExpectation
            (custom SQL). Executed by a GX Checkpoint. The report's gx_expectation column says which
            Expectation each rule became."""
        if engine not in ENGINES:
            raise ValueError(f"engine must be one of {ENGINES}")
        run_id = run_id or uuid.uuid4().hex[:12]
        run_ts = dt.datetime.now(dt.timezone.utc)
        self.converter.suite_name = f"databuck_sdk_suite_{run_id}"
        full = self.converter.convert(df)
        if engine == "builtin":
            stats, dataset_rows, total_rows, gx_error, extra = self._run_builtin(df, full, run_id, cache)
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

    def _run_boolean_columns(self, df, full: ConversionResult, run_id: str, cache: bool):
        conv = full
        stats: Dict[str, Dict[str, Any]] = {}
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
        for r in executable:
            s = stats.get(r.gx_column)
            if s is None or s.get("invalid") is None:
                stats[r.gx_column] = {"error": (s or {}).get("error") or gx_error or "no GX result returned for this rule"}
        return stats, self._run_dataset_checks(df, full, run_id), total_rows, gx_error, {}

    def _run_builtin(self, df, full: ConversionResult, run_id: str, cache: bool):
        """Native GX flow: suite -> validation definition -> Checkpoint, run against the source DataFrame."""
        stats: Dict[str, Dict[str, Any]] = {}
        dataset_rows: List[Dict[str, Any]] = []
        gx_error, extra, cached = None, {}, False
        if cache:
            try:
                df.persist(StorageLevel.MEMORY_AND_DISK)     
                cached = True
            except Exception:
                pass                                          
        try:
            total_rows = df.count()
            by_id: Dict[str, List[Any]] = {}
            suite, mappings = full.builtin_suite(df, name="databuck_sdk_suite")
            extra["_labels"] = {m.rule_id: m.label() for m in mappings}
            extra["builtin_rules"] = sum(m.kind == "builtin" for m in mappings if m.reason != "dataset check (custom SQL by nature)")
            extra["custom_sql_rules"] = sum(m.kind == "custom_sql" for m in mappings if m.reason != "dataset check (custom SQL by nature)")
            extra["fallback_reasons"] = {m.rule: m.reason for m in mappings if m.kind == "custom_sql" and m.reason
                                         and m.reason != "dataset check (custom SQL by nature)"}
            if suite is not None and total_rows > 0:       
                ctx = gx.get_context(mode="ephemeral")
                ds = ctx.data_sources.add_or_update_spark(name="databuck_spark", persist=False)  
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
                    result_format={"result_format": "SUMMARY"}))
                try:
                    result = cp.run(batch_parameters={"dataframe": df})
                    for vr in result.run_results.values():
                        for r in vr.results:
                            by_id.setdefault((r.expectation_config.meta or {}).get("rule_id"), []).append(r)
                except Exception as e:
                    gx_error = str(e)[:1000]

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
                e = {"rule": r.name, "status": "ERROR", "invalid_rows": None, "error": None}
                if not r.expression:
                    e["error"] = "Missing dataset-check SQL"
                else:
                    n, err = outcome(r.gx_column)
                    if n is None:
                        e["error"] = err
                    else:
                        e["invalid_rows"], e["status"] = n, ("PASS" if n == 0 else "FAIL")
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
                e = {"rule": r.name, "status": "ERROR", "invalid_rows": None, "error": None}
                try:
                    if not r.expression:
                        raise ValueError("Missing dataset-check SQL")
                    q = spark.sql(str(r.expression).replace("{{DATAFRAME}}", f"`{view}`"))
                    n = q.count()
                    e["invalid_rows"], e["status"] = n, ("PASS" if n == 0 else "FAIL")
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
                         "invalid_pct": pct if status != "ERROR" else None, "error": err,
                         "gate_breach": self._breached(r.severity, status, pct),
                         "gx_expectation": labels.get(r.gx_column, row_default)})
        for d in dataset_rows:
            rows.append({**base, "rule": d["rule"], "kind": "dataset_check", "sdk_severity": "dataset_check",
                         "status": d["status"], "total_rows": None, "invalid_rows": d["invalid_rows"], "invalid_pct": None,
                         "error": d["error"],
                         "gate_breach": self._breached("dataset_check", d["status"], None),
                         "gx_expectation": ds_default})
        return rows