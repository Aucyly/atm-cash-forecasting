import logging
from dataclasses import replace
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import OperationalError

from src.metadata.load_log import start_load
from src.utils.config import load_settings
from src.utils.database import check_connection
from src.utils.logger import configure_logging


@pytest.fixture
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("APP_PASSWORD", "synthetic@value!")
    config = replace(load_settings(), paths={"logs": tmp_path})
    logger = logging.getLogger("src")
    yield config
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


def test_no_secrets(settings, capsys):
    configure_logging(settings)
    log = logging.getLogger("src.sample")
    try:
        raise ValueError("private_payload")
    except ValueError:
        log.exception("Операция %s postgresql+psycopg://user:other@localhost/db", settings.password)
    log.error("password=other")
    for result in (capsys.readouterr().err, (settings.paths["logs"] / "pas.log").read_text("utf8")):
        assert "Операция" in result and "ValueError" in result
        for word in (settings.password, "postgresql", "other", "private_payload"):
            assert word not in result


def test_once(settings, capsys):
    configure_logging(settings)
    logger = configure_logging(settings)
    logger.info("запись", extra={"load_id": 25})
    assert capsys.readouterr().err.count("запись") == 1
    assert (settings.paths["logs"] / "pas.log").read_text("utf8").count("load_id=25 запись") == 1


def test_rotation(settings):
    logger = configure_logging(replace(settings, max_bytes=100, backups=1))
    for level in (logging.INFO, logging.WARNING, logging.ERROR, logging.CRITICAL):
        logger.log(level, "тест" * 10)
    assert (settings.paths["logs"] / "pas.log.1").exists()


@pytest.mark.parametrize("operation", ["connect", "begin"])
def test_offline(settings, operation):
    configure_logging(settings)
    engine = Mock()
    getattr(engine, operation).side_effect = OperationalError("private_sql", {}, OSError())
    with pytest.raises(OperationalError):
        if operation == "connect":
            check_connection(engine)
        else:
            start_load(engine, "test", "x")
    line = (settings.paths["logs"] / "pas.log").read_text("utf8")
    assert "ERROR" in line and "private_sql" not in line
