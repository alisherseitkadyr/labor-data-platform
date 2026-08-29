"""Живой MinIO: то, что фейк воспроизвести не может.

Фейк проверяет порядок шагов коммита, а здесь проверяется, что боевой клиент
вообще говорит с MinIO на одном языке: path-style адресация, server-side copy,
пакетное удаление, ETag. Требует `make up-core`.
"""

import json
from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from labor_market.config import S3Config
from labor_market.storage.objectstore import S3ObjectStore, build_object_store
from labor_market.storage.partition import PartitionBounds, PartitionLayout, PartitionPublisher

pytestmark = pytest.mark.integration

DAY = date(2026, 1, 1)
DATASET = "itest_partition"


Fixture = tuple[S3ObjectStore, PartitionLayout, S3Config]


@pytest.fixture
def store() -> Iterator[Fixture]:
    config = S3Config.from_env()
    client = build_object_store(config)
    layout = PartitionLayout(bronze_root=config.bronze_root, tmp_root=config.tmp_root)
    yield client, layout, config
    for prefix in (
        layout.target_prefix(DATASET, DAY),
        layout.staging_prefix(DATASET, DAY, "itest"),
    ):
        keys = [info.key for info in client.list_objects(prefix)]
        if keys:
            client.delete(keys)


def test_commit_against_live_minio(store: Fixture, tmp_path: Path):
    client, layout, _config = store
    publisher = PartitionPublisher(
        client, dataset=DATASET, day=DAY, run_id="itest", source="itest", layout=layout
    )
    part = tmp_path / "part-0000.parquet"
    table = pa.table({"id": ["a", "b"]})
    pq.write_table(table, part)
    publisher.stage("part-0000.parquet", part, rows=2)

    result = publisher.publish(schema=table.schema, bounds=PartitionBounds())

    assert result.rows == 2
    marker = json.loads(client.get_bytes(layout.marker_key(DATASET, DAY)))
    assert marker["run_id"] == "itest"
    assert marker["partition_size_bytes"] == part.stat().st_size
    # Server-side copy донёс байты целиком, а стейджинг убран.
    copied = client.head(layout.target_prefix(DATASET, DAY) + "part-0000.parquet")
    assert copied is not None
    assert copied.size_bytes == part.stat().st_size
    assert list(client.list_objects(layout.staging_prefix(DATASET, DAY, "itest"))) == []
