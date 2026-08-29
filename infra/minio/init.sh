#!/bin/sh
# Создаёт бакет и префиксы слоёв. Идемпотентно: повторный запуск ничего не ломает.
set -eu

mc alias set local "${MINIO_ENDPOINT}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"

mc mb --ignore-existing "local/${S3_BUCKET}"
mc version enable "local/${S3_BUCKET}" || true

# Bronze неизменяем; слои silver/gold живут в ClickHouse, в S3 нужны только
# префиксы для выгрузок и демо-сидов. `_tmp` лежит РЯДОМ с bronze, а не внутри:
# иначе glob `bronze/**/*.parquet` в ClickHouse подхватит недописанные части.
for prefix in bronze/trudvsem_vacancies bronze/trudvsem_regions bronze/nbk_rates _tmp; do
  mc mb --ignore-existing "local/${S3_BUCKET}/${prefix}"
done

echo "minio-init: bucket '${S3_BUCKET}' ready"
