"""Настройки относительно корня проекта. Переменные процесса приоритетнее .env."""
import codecs
import os
import re
from datetime import date
from dataclasses import dataclass, field
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[2]


class ConfigError(ValueError):
    """Сообщение не включает значения параметров."""


@dataclass(frozen=True)
class CsvSource:
    source_code: str
    schema_version: str
    required_fields: tuple[str, ...]
    batch_size: int
    encoding: str
    delimiter: str
    keys: dict[str, str]
    files: dict[str, Path] = field(repr=False)


@dataclass(frozen=True)
class CalendarSource:
    source_code: str
    url: str
    schema_version: str
    required_fields: tuple[str, ...]
    connect_timeout: int
    read_timeout: int
    retries: int
    backoff: int
    max_delay: int
    max_bytes: int


@dataclass(frozen=True)
class FxSource:
    source_code: str
    url: str
    schema_version: str
    currencies: dict[str, str]
    start_mm_dd: str
    end_mm_dd: str
    connect_timeout: int
    read_timeout: int
    retries: int
    backoff: int
    max_delay: int
    max_bytes: int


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
    recovery_min_age_seconds: int
    port: int
    password: str = field(repr=False)
    csv: CsvSource
    calendar: CalendarSource
    fx: FxSource
    host: str = "127.0.0.1"
    database: str = "atm_forecasting"
    user: str = "atm_app"


def recovery_age(seconds: int) -> int:
    if type(seconds) is not int or not 1 <= seconds <= 2**31 - 1:
        raise ConfigError("Некорректный параметр recovery.min_age_seconds")
    return seconds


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
    keys, files = {}, {}
    for split in ("train", "test"):
        keys[split] = get(f"csv.{split}.object_key")
        relative = Path(get(f"csv.{split}.path"))
        path = (paths["input"] / relative).resolve()
        if relative.anchor or not path.is_relative_to(paths["input"]):
            raise ConfigError(f"Недопустимый путь csv.{split}.path")
        files[split] = path
    if keys["train"] == keys["test"] or files["train"] == files["test"]:
        raise ConfigError("Для train и test нужны разные ключи и файлы")
    fields = get("csv.required_fields", list)
    if (not all(isinstance(s, str) and s.strip() for s in fields)
            or len(fields) != len(set(fields))
            or not {"atm_id", "value_day", "target"} <= set(fields)):
        raise ConfigError("Некорректный csv.required_fields")
    delimiter = get("csv.delimiter")
    if len(delimiter) != 1 or delimiter in '\r\n"':
        raise ConfigError("Некорректный csv.delimiter")
    encoding = get("csv.encoding")
    try:
        codecs.lookup(encoding)
    except LookupError:
        raise ConfigError("Неизвестная кодировка CSV") from None
    url = get("calendar.url")
    required = get("calendar.required_fields", list)
    if (not url.startswith("https://raw.githubusercontent.com/")
            or not url.endswith("/consultant{year}.json") or url.count("{") != 1
            or url.count("}") != 1 or required != ["holidays", "preholidays", "nowork"]):
        raise ConfigError("Некорректная структура источника calendar")
    calendar = CalendarSource(
        get("calendar.source_code"), url, get("calendar.schema_version"), tuple(required),
        get("calendar.connect_timeout", int), get("calendar.read_timeout", int),
        get("calendar.retries", int, 0), get("calendar.backoff", int),
        get("calendar.max_delay", int), get("calendar.max_bytes", int))
    if calendar.retries > 10:
        raise ConfigError("Слишком много повторов calendar.retries")
    fx = FxSource(
        get("fx.source_code"), get("fx.url"), get("fx.schema_version"), get("fx.currencies", dict),
        get("fx.start_mm_dd"), get("fx.end_mm_dd"), get("fx.connect_timeout", int),
        get("fx.read_timeout", int), get("fx.retries", int, 0), get("fx.backoff", int),
        get("fx.max_delay", int), get("fx.max_bytes", int))
    if (fx.url != "https://www.cbr.ru/scripts/XML_dynamic.asp" or fx.retries > 10
            or not fx.currencies or not all(isinstance(k, str) and re.fullmatch("[A-Z]{3}", k)
                and isinstance(v, str) and re.fullmatch("R[0-9]{5}[A-Z]?", v)
                for k,v in fx.currencies.items())
            or len(set(fx.currencies.values())) != len(fx.currencies)):
        raise ConfigError("Некорректная конфигурация fx")
    try:
        for boundary in (fx.start_mm_dd, fx.end_mm_dd):
            date.fromisoformat("2001-"+boundary)
        if fx.start_mm_dd > fx.end_mm_dd:
            raise ValueError
    except ValueError:
        raise ConfigError("Некорректные границы периода fx") from None
    return Settings(
        fx=fx,
        calendar=calendar,
        csv=CsvSource(get("csv.source_code"), get("csv.schema_version"), tuple(fields),
                      get("csv.batch_size", int), encoding, delimiter, keys, files),
        project=get("project"), timezone=zone, paths=paths, level=level,
        max_bytes=get("logging.max_bytes", int), backups=get("logging.backups", int),
        connect_timeout=get("database.connect_timeout", int),
        pool_size=get("database.pool_size", int),
        max_overflow=get("database.max_overflow", int, 0),
        recovery_min_age_seconds=recovery_age(get("recovery.min_age_seconds", int)),
        pool_timeout=get("database.pool_timeout", int),
        port=int(port), password=env("APP_PASSWORD"), user=user,
        host=env("DB_HOST", "127.0.0.1"), database=env("DB_NAME", "atm_forecasting"),
    )
