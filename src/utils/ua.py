"""User-agent parsing with ua-parser"""

from __future__ import annotations

from typing import Iterator

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType, StructField, StructType
from ua_parser import user_agent_parser

UA_COLUMNS = ("device_type", "os", "browser")

_BROWSER_ALIASES = {
    "Mobile Safari": "Safari",
    "Mobile Safari UI/WKWebView": "Safari",
    "Chrome Mobile": "Chrome",
    "Chrome Mobile iOS": "Chrome",
    "Chrome Mobile WebView": "Chrome",
    "IE": "Internet Explorer",
    "Other": "unknown",
}

_OS_ALIASES = {
    "Mac OS X": "macOS",
    "Other": "unknown",
}


def _parse_one(user_agent) -> dict[str, str]:
    unknown = {"device_type": "unknown", "os": "unknown", "browser": "unknown"}
    if not isinstance(user_agent, str) or not user_agent.strip():
        return unknown

    try:
        parsed = user_agent_parser.Parse(user_agent)
    except Exception:
        return unknown

    os_family = (parsed.get("os", {}).get("family") or "unknown").strip()
    browser_family = (
        parsed.get("user_agent", {}).get("family") or "unknown"
    ).strip()
    device_family = (parsed.get("device", {}).get("family") or "").strip()
    ua_lower = user_agent.lower()

    if device_family in ("iPhone", "iPod") or "ipad" in ua_lower:
        device_type = "tablet" if "ipad" in ua_lower else "mobile"
    elif device_family == "iPad":
        device_type = "tablet"
    elif "tablet" in ua_lower or "kindle" in ua_lower:
        device_type = "tablet"
    elif "mobile" in ua_lower:
        device_type = "mobile"
    elif device_family not in ("", "Other", "unknown"):
        device_type = "mobile"
    elif os_family == "Android":
        device_type = "tablet"
    elif os_family == "iOS":
        device_type = "mobile"
    elif os_family == "unknown" and browser_family == "unknown":
        device_type = "unknown"
    else:
        device_type = "desktop"

    return {
        "device_type": device_type,
        "os": _OS_ALIASES.get(os_family, os_family),
        "browser": _BROWSER_ALIASES.get(browser_family, browser_family),
    }


def parse_ua(df: pd.DataFrame, col: str) -> pd.DataFrame:
    """Add device_type, os and browser to a pandas DataFrame."""
    result = df.copy()
    parsed = [_parse_one(value) for value in result[col].tolist()]
    for column in UA_COLUMNS:
        result[column] = [row[column] for row in parsed]
    return result


def _parse_ua_partition(
    iterator: Iterator[pd.DataFrame], col: str
) -> Iterator[pd.DataFrame]:
    for pdf in iterator:
        yield parse_ua(pdf, col)


def add_ua_features(df: DataFrame, col: str = "user_agent") -> DataFrame:
    """Attach UA features with mapInPandas"""
    schema = StructType(
        list(df.schema.fields)
        + [
            StructField("device_type", StringType(), True),
            StructField("os", StringType(), True),
            StructField("browser", StringType(), True),
        ]
    )
    return df.mapInPandas(
        lambda iterator: _parse_ua_partition(iterator, col),
        schema=schema,
    )
