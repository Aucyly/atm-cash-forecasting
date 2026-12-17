from dataclasses import replace
from decimal import Decimal
from unittest.mock import Mock, MagicMock

import pytest
import requests
from defusedxml.common import DefusedXmlException

from src.ingestion.fx_loader import FxError, load_fx, parse, request_info
from src.utils.config import load_settings

CFG = load_settings().fx


def xml(code="USD", encoding="windows-1251", day="29.02.2020", n="100", v="123,4567890123456789012345678901",
        unit="", extra="", repeat=1):
    val = CFG.currencies[code]
    record = (f'<Record Date="{day}" Id="{val}"><Nominal>{n}</Nominal><Value>{v}</Value>'
              f'{unit}{extra}</Record>')
    return (f'<?xml version="1.0" encoding="{encoding}"?><ValCurs ID="{val}" name="Котировки">'
            +record*repeat+'</ValCurs>').encode(encoding)


@pytest.mark.parametrize("code", ["USD","EUR"])
@pytest.mark.parametrize("encoding", ["windows-1251","utf-8"])
def test_precision(code,encoding):
    info = request_info(CFG,code,2020)
    rows = parse(xml(code,encoding),info)
    assert rows[0]["code"]==code and rows[0]["nominal"]==100
    assert rows[0]["value"]==Decimal("123.4567890123456789012345678901")
    assert rows[0]["unit"]==Decimal("1.234567890123456789012345678901")
    assert info["root_attributes"]["name"]=="Котировки"
    assert not info["vunit_count"] and not info["errors"]


def test_vunit_rounding():
    for value, expected in [("1", True), ("1.00005", True), ("1.00006", False)]:
        info = request_info(CFG, "USD", 2020)
        row, = parse(xml(n="3", v=value, unit="<VunitRate>0,3333</VunitRate>"), info)
        assert (not row["issues"]) is expected
        assert row["value"] == Decimal(value)


def test_vunit_extra():
    info = request_info(CFG,"EUR",2020)
    parse(xml("EUR",v="200",unit="<VunitRate>2,00</VunitRate>",extra="<Other/>"),info)
    assert info["extras"]==["Other"] and info["vunit_count"]==1 and not info["unit_mismatches"]


@pytest.mark.parametrize("kwargs,issue", [
    ({"day":""},"missing_date"), ({"day":"2020-01-01"},"invalid_date_format"),
    ({"day":"31.02.2020"},"invalid_date"), ({"day":"01.01.2019"},"outside_period"),
    ({"n":"0"},"zero_nominal"), ({"n":"-2"},"negative_nominal"), ({"n":""},"missing_nominal"),
    ({"n":"a"},"invalid_nominal"), ({"n":"12345678901"},"overflow_nominal"),
    ({"v":""},"missing_rate"), ({"v":"abc"},"invalid_rate"), ({"v":"-1"},"negative_rate"),
    ({"v":"0"},"zero_rate"), ({"v":"NaN"},"nonfinite_rate"), ({"v":"Infinity"},"nonfinite_rate"),
    ({"v":"-Inf"},"nonfinite_rate"), ({"unit":"<VunitRate>3</VunitRate>"},"unit_mismatch"),
    ({"repeat":2},"duplicate_date")])
def test_issues(kwargs,issue):
    rows = parse(xml(**kwargs),request_info(CFG,"USD",2020))
    assert len(rows)==kwargs.get("repeat",1)
    assert all(issue in row["issues"] for row in rows)


@pytest.mark.parametrize("payload", [xml("EUR"),xml(repeat=0),b"<other/>",
                                     xml().replace(b'Id="R01235"',b'Id="R01239"')])
def test_bad_structure(payload):
    with pytest.raises(FxError):
        parse(payload,request_info(CFG,"USD",2020))


@pytest.mark.parametrize("payload", [b"",b"<ValCurs>"])
def test_malformed(payload):
    from xml.etree.ElementTree import ParseError
    with pytest.raises(ParseError):
        parse(payload,request_info(CFG,"USD",2020))


def test_external():
    with pytest.raises(DefusedXmlException):
        parse(b'<!DOCTYPE ValCurs [<!ENTITY x SYSTEM "https://example.invalid/x">]>'
              b'<ValCurs>&x;</ValCurs>',request_info(CFG,"USD",2020))


@pytest.mark.parametrize("error",[requests.Timeout(),404,503,200])
def test_http(error):
    s = Mock()
    if isinstance(error,int):
        response = MagicMock(status_code=error,headers={})
        response.__enter__.return_value = response
        response.iter_content.return_value = []
        s.get.return_value = response
    else:
        s.get.side_effect = error
    r = load_fx(None,replace(CFG,retries=0),"EUR",2020,s,dry_run=True)
    assert r["status"]=="failed" and r["artifact_id"] is None
    assert s.get.call_count==1 and s.get.call_args.kwargs["verify"] is True


def test_range():
    info = request_info(replace(CFG,start_mm_dd="03-01"),"USD",2024)
    assert info["object_key"]=="cbr_USD_2024-03-01_2024-12-31.xml"
    assert info["url"].endswith("date_req1=01/03/2024&date_req2=31/12/2024&VAL_NM_RQ=R01235")
