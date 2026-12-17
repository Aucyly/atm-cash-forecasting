"""Загрузка неизменённого снимка CSV в raw и типизированных строк в staging."""
import csv
import hashlib
import io
import json
import logging
import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from itertools import batched
from time import perf_counter

from sqlalchemy import Engine

from src.ingestion.artifacts import already_loaded, store_original
from src.metadata.load_log import Attempt, loading
from src.utils.config import CsvSource

log = logging.getLogger(__name__)
COPY = """COPY staging.withdrawals
    (load_id, row_no, split, atm_id, value_day, target, target_missing, valid, issues)
    FROM STDIN"""
NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


class EmptyCsv(ValueError):
    pass


class InvalidHeader(ValueError):
    pass


class MissingColumn(ValueError):
    pass


class InvalidWidth(ValueError):
    pass


@dataclass
class LoadResult:
    filename: str
    status: str = "failed"
    load_id: int | None = None
    artifact_id: int | None = None
    digest: str = ""
    size: int | None = None
    rows_read: int = 0
    rows_written: int = 0
    invalid: int = 0
    seconds: float = 0
    error: str = ""


def parse_values(atm: str, day: str, raw: str):
    issues = []
    if not atm.strip() or "\0" in atm:
        issues.append("invalid_atm_id")
        atm = None
    try:
        if len(day) != 10 or day[4] != "-" or day[7] != "-" or not day[5:7].isdigit():
            raise ValueError
        value_day = date.fromisoformat(day)
    except ValueError:
        value_day = None
        issues.append("invalid_value_day")

    missing = raw == ""
    target = None
    if not missing:
        try:
            if not NUMBER.fullmatch(raw):
                raise InvalidOperation
            number = Decimal(raw)
            # Пределы numeric без фиксированного масштаба в PostgreSQL.
            if number.adjusted() >= 131072 or number.as_tuple().exponent < -16383:
                raise InvalidOperation
            target = number
        except InvalidOperation:
            issues.append("invalid_target")
    return atm, value_day, target, missing, issues


def records(reader, source: CsvSource, split: str, attempt: Attempt, result: LoadResult):
    header = next(reader, None)
    if not header:
        raise EmptyCsv
    if len(set(header)) != len(header) or any(not name.strip() for name in header):
        raise InvalidHeader
    if not set(source.required_fields).issubset(header):
        raise MissingColumn
    extra = set(header) - set(source.required_fields)
    if extra:
        log.warning("Дополнительных столбцов CSV: %d", len(extra),
                    extra={"load_id": attempt.load_id})
    indices = [header.index(name) for name in ("atm_id", "value_day", "target")]
    for n, row in enumerate(reader, 1):
        result.rows_read = attempt.rows_read = n
        if len(row) != len(header):
            raise InvalidWidth
        atm, day, target, missing, issues = parse_values(*(row[i] for i in indices))
        result.invalid += bool(issues)
        yield (attempt.load_id, n, split, atm, day, target, missing, not issues,
               json.dumps(issues) if issues else "[]")
    if not attempt.rows_read:
        raise EmptyCsv


def copy_batches(payload: bytes, source: CsvSource, split: str, attempt: Attempt,
                 result: LoadResult):
    driver = attempt.connection.connection.driver_connection
    with io.TextIOWrapper(io.BytesIO(payload), encoding=source.encoding, newline="") as stream:
        reader = csv.reader(stream, delimiter=source.delimiter, strict=True)
        with driver.cursor() as cursor:
            for batch in batched(records(reader, source, split, attempt, result), source.batch_size):
                with cursor.copy(COPY) as copy:
                    for row in batch:
                        copy.write_row(row)
                attempt.rows_written += cursor.rowcount
    if attempt.rows_written != attempt.rows_read:
        raise RuntimeError("Число записанных строк не совпало с числом прочитанных")


def load_csv(engine: Engine, source: CsvSource, split: str) -> LoadResult:
    if split not in ("train", "test"):
        raise ValueError("Неизвестная выборка")
    start = perf_counter()
    path, key = source.files[split], source.keys[split]
    result = LoadResult(path.name)
    payload = b""

    def prepare(load_id: int, conn) -> int:
        nonlocal payload
        result.load_id = load_id
        payload = path.read_bytes()
        result.size = len(payload)
        result.digest = hashlib.sha256(payload).hexdigest()
        result.artifact_id = store_original(
            conn, load_id, source.source_code, key, result.digest,
            source.schema_version, payload, "text/csv",
        )
        return result.artifact_id

    try:
        with loading(engine, source.source_code, key, prepare=prepare) as attempt:
            attempt.skipped = already_loaded(attempt.connection, attempt.artifact_id,
                                             source.source_code, key, result.digest)
            if not attempt.skipped:
                copy_batches(payload, source, split, attempt, result)
        result.status = "skipped" if attempt.skipped else "success"
        result.rows_written = attempt.rows_written
    except Exception as exc:
        result.error = "CSVError" if isinstance(exc, csv.Error) else type(exc).__name__
        log.error("Ошибка загрузки %s (%s), прочитано строк: %d", split, result.error,
                  result.rows_read, extra={"load_id": result.load_id})
    result.seconds = perf_counter() - start
    return result
