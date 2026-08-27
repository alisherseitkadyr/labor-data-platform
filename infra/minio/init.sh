#!/bin/sh
# Создаёт бакет и префиксы слоёв. Идемпотентно: повторный запуск ничего не ломает.
set -eu

mc alias set local "${MINIO_ENDPOINT}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"

mc mb --ignore-existing "local/${S3_BUCKET}"
mc version enable "local/${S3_BUCKET}" || true

# Bronze неизменяем; слои silver/gold живут в ClickHouse, в S3 нужны только
# префиксы для выгрузок и демо-сидов.
for prefix in bronze/hh_vacancies bronze/nbk_rates _tmp; do
  mc mb --ignore-existing "local/${S3_BUCKET}/${prefix}"
done

echo "minio-init: bucket '${S3_BUCKET}' ready"
