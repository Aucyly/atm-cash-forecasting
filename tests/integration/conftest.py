"""Служебные команды Docker создают только отдельную тестовую базу."""
import subprocess
from dataclasses import replace
from uuid import uuid4

import pytest

from src.utils.config import ROOT, load_settings
from src.utils.database import check_connection, engine_scope


def admin(command, *args):
    subprocess.run(["docker", "compose", "exec", "-T", "db", command, "-U", "postgres", *args],
                   cwd=ROOT, check=True, stdout=subprocess.DEVNULL)


@pytest.fixture(scope="session")
def db():
    yield from temporary_database()


@pytest.fixture(scope="module")
def publish_db():
    yield from temporary_database()


@pytest.fixture
def empty_core_db():
    yield from temporary_database()


def temporary_database():
    name = "pas_test_" + uuid4().hex
    settings = replace(load_settings(), database=name, host="127.0.0.1")
    admin("createdb", name)
    try:
        admin("psql", "-X", "-v", "ON_ERROR_STOP=1", "-d", name, "-f", "/pas/init/apply.sql")
        with engine_scope(settings) as engine:
            if check_connection(engine)["database"] != name:
                pytest.fail("Подключение вне тестовой базы")
            yield engine
    finally:
        admin("dropdb", name)
