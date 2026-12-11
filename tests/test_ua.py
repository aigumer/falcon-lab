import pandas as pd

from src.utils.ua import parse_ua

MOBILE_SAFARI_UA = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 "
    "Mobile/15E148 Safari/604.1"
)

DESKTOP_CHROME_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)


def test_parse_mobile_safari():
    out = parse_ua(pd.DataFrame({"user_agent": [MOBILE_SAFARI_UA]}), "user_agent")
    row = out.iloc[0]

    assert row["device_type"] == "mobile"
    assert row["os"] == "iOS"
    assert row["browser"] == "Safari"


def test_parse_desktop_chrome():
    out = parse_ua(pd.DataFrame({"user_agent": [DESKTOP_CHROME_UA]}), "user_agent")
    row = out.iloc[0]

    assert row["device_type"] == "desktop"
    assert row["os"] == "Windows"
    assert row["browser"] == "Chrome"
