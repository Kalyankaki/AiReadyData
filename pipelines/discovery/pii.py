"""PII detection via regex patterns + column-name heuristics."""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Pattern

# ---------------------------------------------------------------------------
# Patterns
# ---------------------------------------------------------------------------
_PATTERNS: Dict[str, Pattern[str]] = {
    "SSN": re.compile(r"^\d{3}-?\d{2}-?\d{4}$"),
    "EMAIL": re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"),
    "PHONE": re.compile(r"^\+?\d[\d\s\-\(\)]{7,}$"),
    "CREDIT_CARD": re.compile(r"^(?:\d[ -]?){13,19}$"),
    "IP": re.compile(
        r"^(?:(?:25[0-5]|2[0-4]\d|[01]?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|[01]?\d?\d)$"
    ),
    "DOB": re.compile(r"^(?:\d{4}-\d{2}-\d{2}|\d{2}/\d{2}/\d{4})$"),
}

_NAME_HEURISTICS: Dict[str, List[str]] = {
    "SSN": ["ssn", "social_security", "social_sec", "socialsecurity"],
    "EMAIL": ["email", "e_mail", "mail"],
    "PHONE": ["phone", "mobile", "telephone", "cell"],
    "DOB": ["dob", "birth", "date_of_birth", "birthday"],
    "CREDIT_CARD": ["credit_card", "cc_number", "card_number", "pan"],
    "IP": ["ip_address", "ip_addr", "client_ip"],
    "NAME": ["first_name", "last_name", "full_name", "customer_name"],
    "ADDRESS": ["address", "street", "postal", "zipcode", "zip_code"],
}


@dataclass
class PIIHit:
    column: str
    category: str
    confidence: float  # 0..1
    evidence: str      # "name" | "regex" | "both"


def _match_name(col_name: str) -> Optional[str]:
    lc = col_name.lower()
    for cat, keywords in _NAME_HEURISTICS.items():
        if any(k in lc for k in keywords):
            return cat
    return None


def _match_values(values: Iterable[object]) -> Dict[str, int]:
    hits: Dict[str, int] = {k: 0 for k in _PATTERNS}
    total = 0
    for v in values:
        if v is None:
            continue
        s = str(v).strip()
        if not s:
            continue
        total += 1
        for cat, pat in _PATTERNS.items():
            if pat.match(s):
                hits[cat] += 1
    return {k: v for k, v in hits.items() if total and v / total >= 0.5}


def detect_pii(column_name: str, sample_values: Iterable[object]) -> Optional[PIIHit]:
    """Detect PII on a single column.  Returns the best hit or None."""
    name_cat = _match_name(column_name)
    regex_hits = _match_values(sample_values)

    if name_cat and name_cat in regex_hits:
        return PIIHit(column_name, name_cat, 0.99, "both")
    if name_cat and name_cat in _PATTERNS:
        return PIIHit(column_name, name_cat, 0.7, "name")
    if name_cat:  # non-regex categories like NAME/ADDRESS
        return PIIHit(column_name, name_cat, 0.6, "name")
    if regex_hits:
        cat = max(regex_hits, key=regex_hits.get)
        return PIIHit(column_name, cat, 0.85, "regex")
    return None
