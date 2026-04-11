"""Source-to-Spark type mapping rules."""
from __future__ import annotations

import re
from typing import Optional, Tuple

_NUMBER_RE = re.compile(r"NUMBER\s*\(\s*(\d+)(?:\s*,\s*(\d+))?\s*\)", re.IGNORECASE)
_VARCHAR_RE = re.compile(r"(?:N?VARCHAR2?|VARCHAR|CHARACTER VARYING|CHAR)\s*\(\s*\d+\s*\)", re.IGNORECASE)
_TIMESTAMP_RE = re.compile(r"TIMESTAMP", re.IGNORECASE)


def map_source_type_to_spark(
    data_type: str,
    precision: Optional[int] = None,
    scale: Optional[int] = None,
) -> Tuple[str, Optional[str]]:
    """Return (spark_type, optional_warning).

    Rules (Bronze→Silver):
      * Oracle NUMBER(p,0): INT if p<=9, LONG if p<=18, DECIMAL(p,0) else
      * Oracle NUMBER(p,s) with s>0: DECIMAL(p,s)
      * Oracle DATE / TIMESTAMP → TIMESTAMP (Oracle DATE has time component)
      * VARCHAR2/NVARCHAR2/CHAR → STRING
      * CLOB/NCLOB → STRING (with 64KB truncation warning)
      * BLOB / RAW → BINARY
      * Postgres types are mapped directly where possible
    """
    if not data_type:
        return "STRING", None
    dt = data_type.strip().upper()

    # Oracle NUMBER
    m = _NUMBER_RE.match(dt)
    if m or dt == "NUMBER":
        p = int(m.group(1)) if m and m.group(1) else (precision or 38)
        s = int(m.group(2)) if m and m.group(2) else (scale or 0)
        if s == 0:
            if p <= 9:
                return "INT", None
            if p <= 18:
                return "LONG", None
            return f"DECIMAL({p},0)", None
        return f"DECIMAL({p},{s})", None

    # Oracle/standard DATE → TIMESTAMP
    if dt == "DATE":
        return "TIMESTAMP", "Oracle DATE mapped to TIMESTAMP to preserve time component"

    if _TIMESTAMP_RE.search(dt):
        return "TIMESTAMP", None

    # Text
    if dt in ("VARCHAR2", "NVARCHAR2", "VARCHAR", "NVARCHAR", "CHAR", "NCHAR",
              "TEXT", "CHARACTER VARYING", "BPCHAR", "CITEXT") or _VARCHAR_RE.match(dt):
        return "STRING", None
    if dt in ("CLOB", "NCLOB", "LONG"):
        return "STRING", "CLOB/NCLOB truncated to 64KB in Silver layer"

    # Binary
    if dt in ("BLOB", "RAW", "LONG RAW", "BYTEA"):
        return "BINARY", None

    # Numeric standards
    if dt in ("INT", "INTEGER", "INT4"):
        return "INT", None
    if dt in ("BIGINT", "INT8", "LONG"):
        return "LONG", None
    if dt in ("SMALLINT", "INT2", "TINYINT"):
        return "SHORT", None
    if dt in ("REAL", "FLOAT4"):
        return "FLOAT", None
    if dt in ("DOUBLE", "DOUBLE PRECISION", "FLOAT", "FLOAT8"):
        return "DOUBLE", None
    if dt.startswith("NUMERIC") or dt.startswith("DECIMAL"):
        if precision and scale is not None:
            return f"DECIMAL({precision},{scale})", None
        return "DECIMAL(38,10)", None

    if dt == "BOOLEAN" or dt == "BOOL":
        return "BOOLEAN", None

    if dt == "UUID":
        return "STRING", None

    return "STRING", f"Unknown source type {data_type!r} — defaulted to STRING"
