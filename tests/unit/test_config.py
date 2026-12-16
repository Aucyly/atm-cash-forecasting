import pytest

from src.utils.config import ROOT, ConfigError, load_settings


@pytest.fixture
def root(tmp_path, monkeypatch):
    for key in ("APP_PASSWORD", "DB_PORT", "DB_HOST", "DB_USER", "DB_NAME"):
        monkeypatch.delenv(key, raising=False)
    (tmp_path / "config").mkdir()
    (tmp_path / "config/settings.yaml").write_bytes((ROOT / "config/settings.yaml").read_bytes())
    (tmp_path / ".env").write_text("APP_PASSWORD=temporary_testing_value\n")
    return tmp_path


def test_settings(root, monkeypatch):
    monkeypatch.chdir(root.parent)
    config = load_settings(root)
    assert config.paths["input"] == root / "data/input"
    assert config.port == 5432 and config.user == "atm_app"
    assert config.password and config.password not in repr(config)
    monkeypatch.setenv("DB_PORT", "5544")
    assert load_settings(root).port == 5544


def test_missing_password(root):
    (root / ".env").unlink()
    with pytest.raises(ConfigError, match="APP_PASSWORD"):
        load_settings(root)


def test_missing_settings(root):
    (root / "config/settings.yaml").unlink()
    with pytest.raises(ConfigError, match="settings.yaml"):
        load_settings(root)


@pytest.mark.parametrize("key,value", [("DB_PORT", "65536"), ("DB_USER", "other")])
def test_bad_env(root, monkeypatch, key, value):
    monkeypatch.setenv(key, value)
    with pytest.raises(ConfigError, match=key):
        load_settings(root)


@pytest.mark.parametrize("before,after", [
    ("pool_size: 5", "pool_size: false"),
    ("data/raw", "../outside"),
    ("project:", "other:"),
    ("INFO", "WRONG"),
    ("Europe/Moscow", "!!python/object:builtins.object {}"),
])
def test_bad_yaml(root, before, after):
    path = root / "config/settings.yaml"
    path.write_text(path.read_text().replace(before, after))
    with pytest.raises(ConfigError):
        load_settings(root)
