"""ParquetPartitionWriter против живого MinIO. Требует `make up-core`."""

from collections.abc import Iterator
from datetime import date

import pytest

from labor_market.bronze.schema import VACANCIES
from labor_market.bronze.writer import ParquetPartitionWriter
from labor_market.config import S3Config
from labor_market.storage.objectstore import S3ObjectStore, build_object_store
from labor_market.storage.partition import PartitionLayout, PartitionPublisher

pytestmark = pytest.mark.integration

DAY = date(2026, 1, 1)
DATASET = "itest_writer"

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


def test_writer_roundtrip_against_live_minio(store: Fixture):
    client, layout, config = store
    publisher = PartitionPublisher(
        client,
        dataset=DATASET,
        day=DAY,
        run_id="itest",
        source=VACANCIES.source,
        layout=layout,
    )
    with ParquetPartitionWriter(VACANCIES, publisher, rows_per_file=config.rows_per_file) as sink:
        sink.write(
            {
                "id": "a",
                "region": {"region_code": "7700000000000"},
                "_source": "trudvsem",
                "_source_id": "a",
                "_source_url": "",
                "_ingested_at": "2026-01-01T00:00:00+00:00",
                "_ingestion_date": "2026-01-01",
                "_observed_date": "2026-01-01",
                "_is_backfill": False,
                "_run_id": "itest",
                "_raw": "{}",
            }
        )

    assert publisher.is_published()
    marker = publisher.read_marker()
    assert marker is not None
    assert marker["rows"] == 1
