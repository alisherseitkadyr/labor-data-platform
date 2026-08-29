"""Конфигурация ingest из переменных окружения."""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Self

from labor_market.errors import ConfigError

# Дефолты вынесены из класса: slots=True убирает атрибуты класса,
# и обратиться к ним как к cls.base_url в from_env уже нельзя.
DEFAULT_BASE_URL: Final = "https://opendata.trudvsem.ru/api/v1/vacancies"
DEFAULT_REGIONS_PATH: Final = "data/regions.csv"
DEFAULT_USER_AGENT: Final = "labor-market-data-platform/0.1"
DEFAULT_REQUEST_TIMEOUT: Final = 30.0
DEFAULT_RUN_TIMEOUT: Final = 3600.0
DEFAULT_MAX_CONCURRENCY: Final = 5
DEFAULT_RATE: Final = 5.0
DEFAULT_MAX_ATTEMPTS: Final = 5
DEFAULT_MAX_BACKOFF: Final = 60.0
DEFAULT_MAX_DEPTH: Final = 12
DEFAULT_BUCKET: Final = "kz-labor"
DEFAULT_S3_REGION: Final = "us-east-1"
DEFAULT_BRONZE_ROOT: Final = "bronze"
DEFAULT_TMP_ROOT: Final = "_tmp"
DEFAULT_ROWS_PER_FILE: Final = 50_000
DEFAULT_NBK_URL: Final = "https://nationalbank.kz/rss/get_rates.cfm"


def _float(env: Mapping[str, str], key: str, default: float) -> float:
    raw = env.get(key)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{key} должен быть числом, получено {raw!r}") from exc


def _int(env: Mapping[str, str], key: str, default: int) -> int:
    value = _float(env, key, default)
    if value != int(value):
        raise ConfigError(f"{key} должен быть целым, получено {value!r}")
    return int(value)


@dataclass(frozen=True, slots=True)
class IngestConfig:
    """Всё, что ingest берёт из окружения. Секретов у открытого источника нет."""

    base_url: str = DEFAULT_BASE_URL
    regions_path: Path = Path(DEFAULT_REGIONS_PATH)
    user_agent: str = DEFAULT_USER_AGENT
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT
    run_timeout: float = DEFAULT_RUN_TIMEOUT
    max_concurrency: int = DEFAULT_MAX_CONCURRENCY
    requests_per_second: float = DEFAULT_RATE
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    max_backoff: float = DEFAULT_MAX_BACKOFF
    max_depth: int = DEFAULT_MAX_DEPTH

    @property
    def min_interval(self) -> float:
        """Минимальный интервал между запросами, секунды."""
        if self.requests_per_second <= 0:
            return 0.0
        return 1.0 / self.requests_per_second

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Self:
        """Собрать конфиг из окружения; отсутствующие ключи берут дефолты."""
        src = os.environ if env is None else env
        user_agent = src.get("TRUDVSEM_USER_AGENT", "").strip()
        if not user_agent:
            # User-Agent обязателен у источника — падаем сразу, а не на первом запросе.
            raise ConfigError("TRUDVSEM_USER_AGENT обязателен: источник требует User-Agent")
        return cls(
            base_url=src.get("TRUDVSEM_BASE_URL", DEFAULT_BASE_URL).rstrip("/"),
            regions_path=Path(src.get("TRUDVSEM_REGIONS_PATH", DEFAULT_REGIONS_PATH)),
            user_agent=user_agent,
            request_timeout=_float(src, "TRUDVSEM_REQUEST_TIMEOUT", DEFAULT_REQUEST_TIMEOUT),
            run_timeout=_float(src, "TRUDVSEM_RUN_TIMEOUT", DEFAULT_RUN_TIMEOUT),
            max_concurrency=_int(src, "TRUDVSEM_MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY),
            requests_per_second=_float(src, "TRUDVSEM_RATE", DEFAULT_RATE),
            max_attempts=_int(src, "TRUDVSEM_MAX_ATTEMPTS", DEFAULT_MAX_ATTEMPTS),
            max_backoff=_float(src, "TRUDVSEM_MAX_BACKOFF", DEFAULT_MAX_BACKOFF),
            max_depth=_int(src, "TRUDVSEM_MAX_DEPTH", DEFAULT_MAX_DEPTH),
        )


@dataclass(frozen=True, slots=True)
class S3Config:
    """Доступ к MinIO. Ключи приходят только из окружения (.env), не из кода."""

    bucket: str = DEFAULT_BUCKET
    endpoint_url: str | None = None
    access_key: str | None = None
    secret_key: str | None = None
    region: str = DEFAULT_S3_REGION
    bronze_root: str = DEFAULT_BRONZE_ROOT
    tmp_root: str = DEFAULT_TMP_ROOT
    rows_per_file: int = DEFAULT_ROWS_PER_FILE

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Self:
        """Собрать конфиг хранилища из окружения."""
        src = os.environ if env is None else env
        bucket = src.get("S3_BUCKET", "").strip() or DEFAULT_BUCKET
        rows_per_file = _int(src, "BRONZE_ROWS_PER_FILE", DEFAULT_ROWS_PER_FILE)
        if rows_per_file < 1:
            raise ConfigError(f"BRONZE_ROWS_PER_FILE должен быть >= 1, получено {rows_per_file}")
        return cls(
            bucket=bucket,
            # Пустой endpoint означает настоящий AWS; для MinIO он обязателен.
            endpoint_url=src.get("S3_ENDPOINT_URL", "").strip() or None,
            access_key=src.get("AWS_ACCESS_KEY_ID", "").strip() or None,
            secret_key=src.get("AWS_SECRET_ACCESS_KEY", "").strip() or None,
            region=src.get("AWS_DEFAULT_REGION", "").strip() or DEFAULT_S3_REGION,
            bronze_root=src.get("S3_BRONZE_ROOT", DEFAULT_BRONZE_ROOT).strip("/"),
            tmp_root=src.get("S3_TMP_ROOT", DEFAULT_TMP_ROOT).strip("/"),
            rows_per_file=rows_per_file,
        )


@dataclass(frozen=True, slots=True)
class FxConfig:
    """Фид курсов Нацбанка РК. Авторизации нет, секретов нет."""

    base_url: str = DEFAULT_NBK_URL
    user_agent: str = DEFAULT_USER_AGENT
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    max_backoff: float = DEFAULT_MAX_BACKOFF

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Self:
        """Собрать конфиг загрузчика курсов из окружения."""
        src = os.environ if env is None else env
        return cls(
            base_url=src.get("NBK_RATES_URL", DEFAULT_NBK_URL).strip() or DEFAULT_NBK_URL,
            user_agent=src.get("NBK_USER_AGENT", "").strip() or DEFAULT_USER_AGENT,
            request_timeout=_float(src, "NBK_REQUEST_TIMEOUT", DEFAULT_REQUEST_TIMEOUT),
            max_attempts=_int(src, "NBK_MAX_ATTEMPTS", DEFAULT_MAX_ATTEMPTS),
            max_backoff=_float(src, "NBK_MAX_BACKOFF", DEFAULT_MAX_BACKOFF),
        )
