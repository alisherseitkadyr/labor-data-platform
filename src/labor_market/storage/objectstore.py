"""Доступ к S3-совместимому хранилищу.

Слой намеренно тонкий: он умеет ровно те операции, из которых собран коммит
партиции, и ничего не знает ни про bronze, ни про Parquet. Publisher работает
с Protocol'ом, поэтому в тестах на его место встаёт in-memory фейк — и падение
можно воспроизвести на любом шаге, не поднимая MinIO.
"""

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError

from labor_market.config import S3Config
from labor_market.errors import ObjectStoreError

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client

# S3 DeleteObjects принимает максимум 1000 ключей за вызов.
DELETE_BATCH = 1000
HTTP_NOT_FOUND = 404
NOT_FOUND_CODES = frozenset({"404", "NoSuchKey", "NotFound"})


@dataclass(frozen=True, slots=True)
class ObjectInfo:
    """Метаданные объекта, которых хватает для сверки копии с оригиналом."""

    key: str
    size_bytes: int
    etag: str


class ObjectStore(Protocol):
    """Минимальный контракт хранилища."""

    def put_file(self, key: str, path: Path) -> ObjectInfo: ...

    def put_bytes(self, key: str, data: bytes) -> ObjectInfo: ...

    def get_bytes(self, key: str) -> bytes: ...

    def head(self, key: str) -> ObjectInfo | None: ...

    def list_objects(self, prefix: str) -> Iterator[ObjectInfo]: ...

    def copy(self, source_key: str, target_key: str) -> ObjectInfo: ...

    def delete(self, keys: Sequence[str]) -> None: ...


@contextmanager
def _wrap(operation: str, key: str) -> Iterator[None]:
    """Ошибки botocore наружу уходят своим типом, не голым ClientError."""
    try:
        yield
    except (ClientError, BotoCoreError) as exc:
        raise ObjectStoreError(operation, key, str(exc)) from exc


class S3ObjectStore:
    """`ObjectStore` поверх boto3. Один бакет на экземпляр."""

    def __init__(self, client: "S3Client", bucket: str) -> None:
        self._client = client
        self._bucket = bucket

    @property
    def bucket(self) -> str:
        return self._bucket

    def put_file(self, key: str, path: Path) -> ObjectInfo:
        size = path.stat().st_size
        with path.open("rb") as handle, _wrap("put_file", key):
            response = self._client.put_object(Bucket=self._bucket, Key=key, Body=handle)
        return ObjectInfo(key, size, _clean_etag(response.get("ETag", "")))

    def put_bytes(self, key: str, data: bytes) -> ObjectInfo:
        with _wrap("put_bytes", key):
            response = self._client.put_object(Bucket=self._bucket, Key=key, Body=data)
        return ObjectInfo(key, len(data), _clean_etag(response.get("ETag", "")))

    def get_bytes(self, key: str) -> bytes:
        with _wrap("get_bytes", key):
            return self._client.get_object(Bucket=self._bucket, Key=key)["Body"].read()

    def head(self, key: str) -> ObjectInfo | None:
        try:
            response = self._client.head_object(Bucket=self._bucket, Key=key)
        except ClientError as exc:
            if _is_not_found(exc):
                return None
            raise ObjectStoreError("head", key, str(exc)) from exc
        except BotoCoreError as exc:
            raise ObjectStoreError("head", key, str(exc)) from exc
        return ObjectInfo(key, int(response["ContentLength"]), _clean_etag(response["ETag"]))

    def list_objects(self, prefix: str) -> Iterator[ObjectInfo]:
        paginator = self._client.get_paginator("list_objects_v2")
        with _wrap("list_objects", prefix):
            for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
                for item in page.get("Contents", []):
                    yield ObjectInfo(
                        item["Key"], int(item["Size"]), _clean_etag(item.get("ETag", ""))
                    )

    def copy(self, source_key: str, target_key: str) -> ObjectInfo:
        # Копия делается на стороне сервера: байты не идут через клиент, поэтому
        # окно между удалением старой партиции и маркером остаётся узким.
        with _wrap("copy", target_key):
            self._client.copy_object(
                Bucket=self._bucket,
                Key=target_key,
                CopySource={"Bucket": self._bucket, "Key": source_key},
            )
        info = self.head(target_key)
        if info is None:
            raise ObjectStoreError("copy", target_key, "объект не появился после copy_object")
        return info

    def delete(self, keys: Sequence[str]) -> None:
        for start in range(0, len(keys), DELETE_BATCH):
            batch = keys[start : start + DELETE_BATCH]
            with _wrap("delete", batch[0]):
                self._client.delete_objects(
                    Bucket=self._bucket,
                    Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True},
                )


def _is_not_found(exc: ClientError) -> bool:
    code = str(exc.response.get("Error", {}).get("Code", ""))
    status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in NOT_FOUND_CODES or status == HTTP_NOT_FOUND


def _clean_etag(raw: str) -> str:
    return raw.strip('"')


def build_object_store(config: S3Config) -> S3ObjectStore:
    """Клиент MinIO по конфигу окружения.

    `addressing_style="path"` обязателен: MinIO не обслуживает
    virtual-hosted-стиль (`bucket.localhost`), а boto3 по умолчанию его
    выбирает для части эндпоинтов.
    """
    client: S3Client = boto3.client(
        "s3",
        endpoint_url=config.endpoint_url,
        aws_access_key_id=config.access_key,
        aws_secret_access_key=config.secret_key,
        region_name=config.region,
        config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    return S3ObjectStore(client, config.bucket)
