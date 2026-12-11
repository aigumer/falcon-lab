"""Tests for fid decoding."""

import base64
import logging

from src.utils.fid import decode_fid, decode_fid_columns


def _encode(value: str) -> str:
    return base64.urlsafe_b64encode(value.encode("utf-8")).decode("ascii").rstrip("=")


def test_decode_valid():
    fid = _encode("a9b8a0ff74c6b13b:1")
    assert decode_fid(fid) == ("a9b8a0ff74c6b13b", 1)


def test_decode_invalid_returns_none_and_logs(caplog):
    with caplog.at_level(logging.WARNING, logger="falcon.quality"):
        assert decode_fid("!!!not-base64") == (None, None)
        assert decode_fid("Zm9v") == (None, None)
        assert decode_fid("YTpi") == (None, None)
        assert decode_fid("") == (None, None)

    messages = [record.getMessage() for record in caplog.records]
    assert any("invalid fid" in message for message in messages)


def test_spark_decoder_matches_python(spark):
    fids = [
        _encode("a9b8a0ff74c6b13b:1"),
        _encode("000d0fad6227ad72:0"),
        "!!!not-base64",
        "Zm9v",
        "YTpi",
        "",
    ]
    df = spark.createDataFrame([(fid,) for fid in fids], ["fid"])
    rows = {
        row["fid"]: (row["request_id"], row["position"], row["fid_valid"])
        for row in decode_fid_columns(df).collect()
    }

    for fid in fids:
        expected_request, expected_position = decode_fid(fid)
        actual_request, actual_position, valid = rows[fid]
        assert actual_request == expected_request
        assert actual_position == expected_position
        assert valid == (expected_request is not None)
