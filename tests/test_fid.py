"""Tests for FID decoding."""

import base64

from src.utils.fid import decode_fid


def _encode(value: str) -> str:
    return base64.urlsafe_b64encode(value.encode("utf-8")).decode("ascii").rstrip("=")


def test_valid_fid():
    assert decode_fid(_encode("req-123:2")) == ("req-123", 2)


def test_invalid_fid():
    assert decode_fid("not-a-valid-fid!!!") == (None, None)


def test_padding():
    fid = _encode("req-padding:7")
    assert "=" not in fid
    assert decode_fid(fid) == ("req-padding", 7)
