"""Без подключения к рабочей базе."""
import json
from contextlib import nullcontext

import pytest

from scripts import recover_loads as cli
from src.utils.config import ConfigError, load_settings, recovery_age


@pytest.mark.parametrize("value", [0, -1, True, 1.5, None, "1", 2**31])
def test_bad_age(value):
    with pytest.raises(ConfigError):
        recovery_age(value)


@pytest.mark.parametrize("args", [
    ["--apply", "--dry-run"], ["--app"], ["--apply", "--load-id", "0"],
    ["--apply", "--load-id", str(2**63)], ["--apply", "--min-age-seconds", "-1"],
    ["--apply", "--min-age-seconds", "0"], ["--apply", "--min-age-seconds", "2.5"],
    ["--apply", "--load-id", "1", "--load-id", "2"],
    ["--apply", "--min-age-seconds", "1", "--min-age-seconds", "2"],
    ["--apply", "--load-id", "synthetic_secret"],
])
def test_bad_arguments(args, monkeypatch, capsys):
    monkeypatch.setattr(cli, "load_settings", lambda: pytest.fail("Запуск при неверных аргументах"))
    with pytest.raises(SystemExit) as exc:
        cli.main(args)
    assert exc.value.code == 2
    assert "synthetic_secret" not in capsys.readouterr().err


@pytest.mark.parametrize("args,apply", [([], False), (["--dry-run"], False),
                                       (["--apply", "--load-id", "7", "--min-age-seconds", "5"], True)])
def test_cli(args, apply, monkeypatch, capsys):
    def inspect(engine, age, **kwargs):
        assert kwargs == dict(apply=apply, load_id=7 if apply else None)
        assert age == (5 if apply else load_settings().recovery_min_age_seconds)
        return dict(mode="apply" if apply else "dry-run", running=0, recovered=0,
                    ambiguous=0, inspected=1)

    monkeypatch.setattr(cli, "configure_logging", lambda settings: None)
    monkeypatch.setattr(cli, "engine_scope", lambda settings: nullcontext(None))
    monkeypatch.setattr(cli, "recover", inspect)
    assert cli.main(args) == 0
    assert json.loads(capsys.readouterr().out)["mode"] == ("apply" if apply else "dry-run")


def test_safe_error(monkeypatch, capsys, caplog):
    def offline():
        raise RuntimeError("postgresql://test:synthetic_secret@invalid")

    monkeypatch.setattr(cli, "load_settings", offline)
    assert cli.main([]) == 2
    out = capsys.readouterr()
    assert "synthetic_secret" not in out.out + out.err + caplog.text
