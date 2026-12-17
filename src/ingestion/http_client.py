"""Ограниченная загрузка публичных объектов по HTTPS без перенаправлений."""
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit

import requests

log = logging.getLogger(__name__)


class FetchError(Exception):
    def __init__(self, reason, status=None):
        super().__init__(reason)
        self.status = status


@dataclass(frozen=True)
class ResponseData:
    body: bytes
    received: datetime
    status: int
    etag: str
    modified: str
    content_type: str = ""


def retry_seconds(value):
    if not value:
        return 0
    try:
        if value.isascii() and value.isdigit():
            return int(value)
        when = parsedate_to_datetime(value)
        return max(0, (when-datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return 0


def fetch(session, url, cfg):
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname or parts.username is not None:
        raise FetchError("Требуется публичный HTTPS")
    for n in range(cfg.retries+1):
        status = None
        delay = min(cfg.max_delay, cfg.backoff * 2**n)
        try:
            with session.get(url, timeout=(cfg.connect_timeout, cfg.read_timeout),
                             headers={"Accept-Encoding": "identity"}, stream=True,
                             allow_redirects=False, verify=True) as response:
                status = response.status_code
                if status == 200:
                    data = bytearray()
                    for chunk in response.iter_content(chunk_size=16384):
                        if len(data)+len(chunk) > cfg.max_bytes:
                            raise FetchError("Превышен размер ответа", status)
                        data.extend(chunk)
                    if not data.strip():
                        raise FetchError("Пустой ответ", status)
                    return ResponseData(bytes(data), datetime.now(timezone.utc), status,
                                        response.headers.get("ETag", "")[:256],
                                        response.headers.get("Last-Modified", "")[:128],
                                        response.headers.get("Content-Type", "")[:128])
                reason = f"HTTP {status}"
                if status not in (408, 429, 500, 502, 503, 504):
                    raise FetchError(reason, status)
                delay = max(delay, retry_seconds(response.headers.get("Retry-After")))
        except requests.exceptions.SSLError:
            raise FetchError("Ошибка проверки TLS", status) from None
        except (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError) as exc:
            reason = type(exc).__name__
        except requests.RequestException as exc:
            raise FetchError(type(exc).__name__, status) from None
        # Не повторяем запрос раньше разрешённого сервером времени.
        if n == cfg.retries or delay > cfg.max_delay:
            raise FetchError(reason, status)
        log.warning("HTTP: %s, повтор %d через %.1f с", reason, n+1, delay)
        time.sleep(delay)
