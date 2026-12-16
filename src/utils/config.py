"""Настройки относительно корня проекта. Переменные процесса приоритетнее .env."""
import os
from dataclasses import dataclass, field
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[2]


class ConfigError(ValueError):
    """Сообщение не включает значения параметров."""


@dataclass(frozen=True)
class Settings:
    project: str
    timezone: ZoneInfo
    paths: dict[str, Path] = field(repr=False)
    level: str
    max_bytes: int
    backups: int
    connect_timeout: int
    pool_size: int
    max_overflow: int
    pool_timeout: int
    port: int
    password: str = field(repr=False)
    host: str = "127.0.0.1"
    database: str = "atm_forecasting"
    user: str = "atm_app"


def load_settings(root: Path = ROOT) -> Settings:
    root = root.resolve()
    try:
        config = yaml.safe_load((root / "config/settings.yaml").read_text(encoding="utf-8-sig"))
        local = dotenv_values(root / ".env", encoding="utf-8-sig", interpolate=False)
    except (OSError, UnicodeError, yaml.YAMLError):
        raise ConfigError("Не удалось прочитать config/settings.yaml или .env") from None

    def get(key, kind=str, minimum=1):
        value = config
        for part in key.split("."):
            if not isinstance(value, dict) or part not in value:
                raise ConfigError(f"Отсутствует параметр {key}")
            value = value[part]
        if type(value) is not kind or (kind is int and value < minimum) or (
            kind is str and not value.strip()
        ):
            raise ConfigError(f"Некорректный параметр {key}")
        return value

    def env(key, default=None):
        value = os.getenv(key, local.get(key, default))
        if not value or not value.strip():
            raise ConfigError(f"Не задан параметр {key}")
        return value

    paths = {}
    for key in ("input", "raw", "processed", "logs"):
        relative = Path(get(f"paths.{key}"))
        path = (root / relative).resolve()
        if relative.anchor or not path.is_relative_to(root) or path == root:
            raise ConfigError(f"Путь paths.{key} должен быть внутри проекта")
        paths[key] = path

    try:
        zone = ZoneInfo(get("timezone"))
    except (ZoneInfoNotFoundError, ValueError):
        raise ConfigError("Некорректный timezone") from None
    level = get("logging.level")
    if level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        raise ConfigError("Некорректный logging.level")
    port = env("DB_PORT", "5432")
    if not port.isdecimal() or len(port) > 5 or not 1 <= int(port) <= 65535:
        raise ConfigError("Некорректный DB_PORT")
    user = env("DB_USER", "atm_app")
    if user != "atm_app":
        raise ConfigError("Для подключения требуется DB_USER=atm_app")
    return Settings(
        project=get("project"), timezone=zone, paths=paths, level=level,
        max_bytes=get("logging.max_bytes", int), backups=get("logging.backups", int),
        connect_timeout=get("database.connect_timeout", int),
        pool_size=get("database.pool_size", int),
        max_overflow=get("database.max_overflow", int, 0),
        pool_timeout=get("database.pool_timeout", int),
        port=int(port), password=env("APP_PASSWORD"), user=user,
        host=env("DB_HOST", "127.0.0.1"), database=env("DB_NAME", "atm_forecasting"),
    )
