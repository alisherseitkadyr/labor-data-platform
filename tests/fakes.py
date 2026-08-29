"""In-memory объектное хранилище для тестов.

Нужно ради одного: воспроизвести падение на любом шаге коммита партиции
и посмотреть, в каком состоянии осталось хранилище. Поднимать для этого
MinIO незачем, а нужный шаг в нём ещё и не прервать.
"""

from collections.abc import Callable, Iterator, Sequence
from hashlib import md5
from pathlib import Path

from labor_market.errors import ObjectStoreError
from labor_market.storage.objectstore import ObjectInfo

Hook = Callable[[str, str], None]


class FakeObjectStore:
    """`ObjectStore` поверх словаря. `fail_on` роняет заданную операцию."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.calls: list[tuple[str, str]] = []
        self.hook: Hook | None = None

    def fail_on(self, operation: str, *, key_contains: str = "", after: int = 0) -> None:
        """Уронить `operation` начиная с `after`-го вызова."""
        seen = 0

        def hook(op: str, key: str) -> None:
            nonlocal seen
            if op != operation or key_contains not in key:
                return
            seen += 1
            if seen > after:
                raise ObjectStoreError(op, key, "инъекция сбоя")

        self.hook = hook

    def _enter(self, operation: str, key: str) -> None:
        self.calls.append((operation, key))
        if self.hook is not None:
            self.hook(operation, key)

    def put_file(self, key: str, path: Path) -> ObjectInfo:
        self._enter("put_file", key)
        return self._store(key, path.read_bytes())

    def put_bytes(self, key: str, data: bytes) -> ObjectInfo:
        self._enter("put_bytes", key)
        return self._store(key, data)

    def get_bytes(self, key: str) -> bytes:
        self._enter("get_bytes", key)
        if key not in self.objects:
            raise ObjectStoreError("get_bytes", key, "нет такого объекта")
        return self.objects[key]

    def head(self, key: str) -> ObjectInfo | None:
        self._enter("head", key)
        data = self.objects.get(key)
        return None if data is None else _info(key, data)

    def list_objects(self, prefix: str) -> Iterator[ObjectInfo]:
        self._enter("list_objects", prefix)
        for key in sorted(self.objects):
            if key.startswith(prefix):
                yield _info(key, self.objects[key])

    def copy(self, source_key: str, target_key: str) -> ObjectInfo:
        self._enter("copy", target_key)
        if source_key not in self.objects:
            raise ObjectStoreError("copy", source_key, "нет исходного объекта")
        return self._store(target_key, self.objects[source_key])

    def delete(self, keys: Sequence[str]) -> None:
        self._enter("delete", keys[0] if keys else "")
        for key in keys:
            self.objects.pop(key, None)

    def keys(self, prefix: str = "") -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))

    def _store(self, key: str, data: bytes) -> ObjectInfo:
        self.objects[key] = data
        return _info(key, data)


def _info(key: str, data: bytes) -> ObjectInfo:
    # MD5 здесь не про безопасность, а про ETag: S3 считает его именно так.
    return ObjectInfo(key, len(data), md5(data, usedforsecurity=False).hexdigest())
