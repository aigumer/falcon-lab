"""Decode impression fids.
"""

from __future__ import annotations

import base64
import binascii
import logging

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger("falcon.quality")


def decode_fid(fid):
    """Return ``(request_id, position)`` or ``(None, None)`` for invalid input."""
    if not isinstance(fid, str) or not fid:
        logger.warning("[quality] invalid fid=%r reason=empty_or_not_string", fid)
        return None, None

    padded = fid + "=" * (-len(fid) % 4)
    try:
        decoded = base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
    except (ValueError, UnicodeDecodeError, binascii.Error) as exc:
        logger.warning("[quality] invalid fid=%r reason=%s", fid, exc)
        return None, None

    if ":" not in decoded:
        logger.warning("[quality] invalid fid=%r reason=missing_separator", fid)
        return None, None

    request_id, position = decoded.split(":", 1)
    if not request_id or not position.isdigit():
        logger.warning("[quality] invalid fid=%r reason=bad_request_or_position", fid)
        return None, None

    return request_id, int(position)


def _padded_base64url(column: Column) -> Column:
    remainder = F.length(column) % 4
    return (
        F.when(remainder == 0, column)
        .when(remainder == 1, F.concat(column, F.lit("===")))
        .when(remainder == 2, F.concat(column, F.lit("==")))
        .when(remainder == 3, F.concat(column, F.lit("=")))
    )


def decode_fid_columns(df: DataFrame, fid_col: str = "fid") -> DataFrame:
    """Add ``request_id``, ``position`` and ``fid_valid`` columns.

    Invalid values become NULL with ``fid_valid = false``; no exception is
    raised. This mirrors :func:`decode_fid` without a Python UDF.
    """
    fid = F.col(fid_col)
    translated = F.regexp_replace(
        F.regexp_replace(_padded_base64url(fid), "-", "+"), "_", "/"
    )
    decoded = F.try_to_binary(translated, F.lit("base64")).cast("string")
    parts = F.split(decoded, ":", 2)
    request_id = parts.getItem(0)
    position = parts.getItem(1).cast("int")
    valid = (
        decoded.isNotNull()
        & decoded.rlike("^[^:]+:[0-9]+$")
        & position.isNotNull()
    )
    return (
        df.withColumn("request_id", F.when(valid, request_id))
        .withColumn("position", F.when(valid, position))
        .withColumn("fid_valid", F.coalesce(valid, F.lit(False)))
    )
