import pytest

from scripts import run_pipeline as cli


@pytest.mark.parametrize("args", [["--apply","--dry-run"], ["--refresh","--offline"],
                                  ["--app"], ["--apply","--unknown"]])
def test_invalid(args, monkeypatch):
    monkeypatch.setattr(cli, "run_pipeline", lambda **kw: pytest.fail("unexpected run"))
    with pytest.raises(SystemExit) as exc:
        cli.main(args)
    assert exc.value.code == 2


@pytest.mark.parametrize("args,status,code", [
    ([], "success_with_warnings", 0), (["--offline","--dry-run"], "planned", 0),
    (["--apply","--offline"], "blocked", 1), (["--apply","--refresh"], "failed", 2),
    (["--dry-run","--refresh"], "success", 0)])
def test_cli(args, status, code, monkeypatch):
    def run(apply, refresh):
        assert apply == ("--apply" in args)
        assert refresh == ("--refresh" in args)
        return {"status": status}
    monkeypatch.setattr(cli, "run_pipeline", run)
    monkeypatch.setattr(cli, "summary", lambda report: report["status"])
    assert cli.main(args) == code


def test_failure_report(tmp_path, monkeypatch):
    from src.orchestration import pipeline
    def unavailable():
        raise RuntimeError("synthetic_private_value")
    monkeypatch.setattr(pipeline, "load_settings", unavailable)
    report = pipeline.run_pipeline(directory=tmp_path)
    assert report["status"] == "failed"
    assert "synthetic_private_value" not in str(report)
    assert report["stages"]["fx"]["status"] == "skipped"
