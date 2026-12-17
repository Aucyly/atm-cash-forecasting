import json
from dataclasses import replace
from datetime import date
from unittest.mock import MagicMock, Mock

import pytest
import requests

from src.ingestion import http_client as http
from src.ingestion.calendar_loader import parse
from src.utils.config import load_settings

CFG = load_settings().calendar
DOC = dict(holidays=["2020-01-04"], preholidays=["2020-02-28"], nowork=["2020-02-29"])


def decode(obj, year=2020):
    return parse(json.dumps(obj).encode(), year, CFG.required_fields)


@pytest.mark.parametrize("year,n", [(2020,366),(2021,365),(2100,365),(2000,366)])
def test_year(year, n):
    rows, summary = decode(dict.fromkeys(DOC, []), year)
    assert len(rows) == n == summary["ordinary"]
    assert rows[-1]["day"] == date(year,12,31)
    assert rows[-1]["n"] == n


def test_independent_flags():
    rows, stats = decode(DOC)
    assert not any(rows[0][k] for k in DOC)
    assert rows[3]["holidays"] and rows[58]["preholidays"]
    assert rows[59]["day"] == date(2020,2,29) and rows[59]["nowork"]
    assert stats["marked"] == stats["rows_read"] == 3


def test_extra_and_duplicates():
    rows, stats = decode(dict(DOC, extra=[], nowork=["2020-02-28"]*2))
    assert rows[58]["preholidays"] and rows[58]["nowork"]
    assert json.loads(rows[58]["issues"]) == ["duplicate_nowork"]
    assert stats["overlaps"] == stats["extra_fields"] == stats["duplicates"] == 1
    assert stats["rows_read"] == 4 and stats["marked"] == 2 and len(rows) == 366


@pytest.mark.parametrize("bad", [[], {}, dict(DOC, nowork2020=[]), dict(DOC, holidays=""),
                                 *[dict(DOC, nowork=[v]) for v in
                                   (None, 42, "2021-01-01", "2020-2-29", "2020-02-30")]])
def test_invalid_structure(bad):
    with pytest.raises(ValueError):
        decode(bad)


@pytest.mark.parametrize("data", [b'{', b'\xff', b'{"a":1,"a":2}', b'NaN'])
def test_invalid_document(data):
    with pytest.raises(ValueError):
        parse(data, 2020, CFG.required_fields)


def response(status=200, data=b'{}', **headers):
    r = MagicMock(status_code=status, headers=headers)
    r.__enter__.return_value = r
    r.iter_content.return_value = [data]
    return r


@pytest.mark.parametrize("first", [response(429, **{"Retry-After":"3"}), response(500),
                                   response(503), requests.Timeout(), requests.ConnectionError()])
def test_retry(first, monkeypatch):
    sleep = Mock()
    monkeypatch.setattr(http.time, "sleep", sleep)
    s = Mock()
    s.get.side_effect = [first, response(**{"Content-Type":"text/plain", "ETag":"test"})]
    result = http.fetch(s, CFG.url, CFG)
    assert result.body == b'{}' and result.etag == "test"
    sleep.assert_called_once_with(3 if getattr(first,"status_code",0)==429 else CFG.backoff)
    assert s.get.call_args.kwargs["verify"] is True


@pytest.mark.parametrize("failure", [response(404), response(403), response(200,b''),
                                     response(200,b'123'), requests.exceptions.SSLError(),
                                     response(429, **{"Retry-After":"9999"})])
def test_no_retry(failure):
    s = Mock()
    s.get.side_effect = [failure]
    with pytest.raises(http.FetchError):
        http.fetch(s, CFG.url, replace(CFG, max_bytes=2))
    assert s.get.call_count == 1


def test_exhausted(monkeypatch):
    delays = []
    monkeypatch.setattr(http.time, "sleep", delays.append)
    s = Mock()
    s.get.side_effect = requests.Timeout()
    with pytest.raises(http.FetchError):
        http.fetch(s, CFG.url, replace(CFG, retries=3, backoff=1))
    assert delays == [1,2,4] and s.get.call_count == 4


def test_no_http():
    with pytest.raises(http.FetchError):
        http.fetch(None, "http://example.org", CFG)
