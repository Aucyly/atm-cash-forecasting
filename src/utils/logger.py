"""Обработчики приложения для пространства имён src."""
import logging
import re
from datetime import datetime
from logging.handlers import RotatingFileHandler
from urllib.parse import quote, quote_plus

from src.utils.config import Settings


class SafeFormatter(logging.Formatter):
    def __init__(self, settings: Settings):
        super().__init__("%(asctime)s %(levelname)s %(name)s load_id=%(load_id)s %(message)s",
                         defaults={"load_id": "-"})
        self.zone = settings.timezone
        self.hidden = {settings.password, quote(settings.password, safe=""),
                       quote_plus(settings.password)}

    def formatTime(self, record, datefmt=None):
        return datetime.fromtimestamp(record.created, self.zone).isoformat(timespec="seconds")

    def scrub(self, record):
        # Удаляем исходные аргументы до emit, в том числе для ошибок записи файла.
        exc = record.exc_info
        record.exc_info = record.exc_text = record.stack_info = None
        try:
            line = record.getMessage()
        except Exception:
            line = "Ошибка форматирования сообщения"
        if exc and exc[0]:
            line += f" ({exc[0].__name__})"
        for value in self.hidden:
            line = line.replace(value, "***")
        line = re.sub(r"(?i)postgres(?:ql)?(?:\+\w+)?://\S+", "[БД]", line)
        line = re.sub(r"(?i)\b(?:\w*password|passwd|pwd|token|secret|api_key|authorization)"
                      r"""['"]?\s*[:=].*""", "[скрыто]", line, flags=re.S)
        record.msg = line.replace("\n", " ").replace("\r", " ")
        record.args = ()
        return True


def configure_logging(settings: Settings) -> logging.Logger:
    directory = settings.paths["logs"]
    directory.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("src")
    logger.propagate = False
    logger.setLevel(settings.level)
    formatter = SafeFormatter(settings)
    file = RotatingFileHandler(directory / "pas.log", maxBytes=settings.max_bytes,
                               backupCount=settings.backups, encoding="utf-8")
    for old in logger.handlers[:]:
        logger.removeHandler(old)
        old.close()
    for handler in (logging.StreamHandler(), file):
        handler.addFilter(formatter.scrub)
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger
