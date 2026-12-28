#!/usr/bin/env bash
# export_ubc_prevmonth.sh
# Usage: ./export_ubc_prevmonth.sh gs://dlak_bucket/path gs://lz_bucket/path
# Produces: gs://my-bucket/path/YYYYMMDD.ubc_monthly_aggrigated_fee.txt
set -euo pipefail

#if [ "$#" -ne 1 ]; then
#  echo "Usage: $0 <gcs_directory>   (example: gs://my-bucket/exports)"
#  exit 2
#fi

GCS_DIR="${1%/}"   # remove trailing slash if provided
GEN_DATE="$(date +%Y%m%d)"   # file generation date (YYYYMMDD)
SHARD_PREFIX="${GEN_DATE}.ubc_monthly_aggrigated_fee_"
SHARD_GS_URI="${GCS_DIR}/${SHARD_PREFIX}*.txt"
FINAL_FILENAME="${GEN_DATE}.ubc_monthly_aggrigated_fee.txt"
FINAL_LOCAL="$(mktemp -d)/${FINAL_FILENAME}"
SQL_FILE="$(mktemp)"

cleanup() {
  rm -f "$SQL_FILE"
}
trap cleanup EXIT

echo "GCS_DIR: $GCS_DIR"
echo "Generation date: $GEN_DATE"
echo "Shard pattern: $SHARD_GS_URI"
echo

# 1) Prepare EXPORT DATA SQL that writes shards to GCS using wildcard
cat > "$SQL_FILE" <<EOF
EXPORT DATA OPTIONS(
  uri='${GCS_DIR}/${GEN_DATE}.ubc_monthly_aggrigated_fee_*.txt',
  format='CSV',
  overwrite=true,
  header=true,
  field_delimiter='|'
) AS
SELECT
  NULLIF(TRIM(CAST(RECORD_TYPE AS STRING)), '') AS RECORD_TYPE,
  NULLIF(TRIM(CAST(GEOGRAPHICAL_REGION AS STRING)), '') AS GEOGRAPHICAL_REGION,
  NULLIF(TRIM(CAST(HIERARCHY AS STRING)), '') AS HIERARCHY,
  NULLIF(TRIM(CAST(CORPORATE AS STRING)), '') AS CORPORATE,
  NULLIF(TRIM(CAST(REGION AS STRING)), '') AS REGION,
  NULLIF(TRIM(CAST(PRINCIPAL AS STRING)), '') AS PRINCIPAL,
  NULLIF(TRIM(CAST(ASSOCIATE AS STRING)), '') AS ASSOCIATE,
  NULLIF(TRIM(CAST(CHAIN AS STRING)), '') AS CHAIN,
  NULLIF(TRIM(CAST(MERCHANT_NUMBER AS STRING)), '') AS MERCHANT_NUMBER,
  NULLIF(TRIM(CAST(MERCHANT_NUMBER_INT AS STRING)), '') AS MERCHANT_NUMBER_INT,
  NULLIF(TRIM(CAST(MERCHANT_NAME AS STRING)), '') AS MERCHANT_NAME,
  NULLIF(TRIM(CAST(REPORT_MONTH_YEAR AS STRING)), '') AS REPORT_MONTH_YEAR,
  NULLIF(TRIM(CAST(SETTLEMENT_ID AS STRING)), '') AS SETTLEMENT_ID,
  NULLIF(TRIM(CAST(SETTLEMENT_AMOUNT AS STRING)), '') AS SETTLEMENT_AMOUNT,
  NULLIF(TRIM(CAST(SETTLEMENT_AMOUNT_CURRENCY AS STRING)), '') AS SETTLEMENT_AMOUNT_CURRENCY,
  NULLIF(TRIM(CAST(EVENT_TYPE AS STRING)), '') AS EVENT_TYPE,
  NULLIF(TRIM(CAST(EVENT_FEE_CURRENCY AS STRING)), '') AS EVENT_FEE_CURRENCY,
  NULLIF(TRIM(CAST(EVENT_FEE_AMOUNT AS STRING)), '') AS EVENT_FEE_AMOUNT,
  NULLIF(TRIM(CAST(ADJUSTMENT_AMOUNT AS STRING)), '') AS ADJUSTMENT_AMOUNT,
  NULLIF(TRIM(CAST(ADJUSTMENT_TYPE AS STRING)), '') AS ADJUSTMENT_TYPE,
  NULLIF(TRIM(CAST(ADJUSTMENT_AMOUNT_CURRENCY_CODE AS STRING)), '') AS ADJUSTMENT_AMOUNT_CURRENCY_CODE,
  NULLIF(TRIM(CAST(NUMBER_OF_EVENTS AS STRING)), '') AS NUMBER_OF_EVENTS,
  NULLIF(TRIM(CAST(ADJUSTMENT_CARD_TYPE AS STRING)), '') AS ADJUSTMENT_CARD_TYPE,
  NULLIF(TRIM(CAST(ADJUSTMENT_CODE AS STRING)), '') AS ADJUSTMENT_CODE,
  NULLIF(TRIM(CAST(ADJUSTMENT_DESC AS STRING)), '') AS ADJUSTMENT_DESC
FROM
  \`consumption_layer.MONTHLY_FEE_DETAIL_CA\`
WHERE
  report_month_year IS NOT NULL
  AND trim(report_month_year)=FORMAT_DATE('%b-%Y',(DATE_TRUNC(DATE_SUB(CURRENT_DATE(), INTERVAL 1 MONTH), MONTH)))
    AND hierarchy = '05704350902536' order by report_month_year, merchant_number_int, adjustment_type DESC;
EOF

echo "Running BigQuery EXPORT DATA to create shards..."
# 2) Run the EXPORT DATA SQL via bq. Uses standard SQL.
#    If your installation requires a project flag, you can add --project_id=YOUR_PROJECT
bq query --use_legacy_sql=false --format=none < "$SQL_FILE"
echo "EXPORT DATA finished."

# 3) Verify shards exist
echo "Listing created shards:"
if ! gcloud storage ls "${SHARD_GS_URI}" >/dev/null 2>&1; then
  echo "ERROR: No shard files found at ${SHARD_GS_URI}"
  exit 3
fi
gcloud storage ls "${SHARD_GS_URI}"

# 4) Concatenate shards while removing duplicate headers.
#    Strategy: stream all shards, keep the first line (header), skip subsequent lines that exactly match the header.
echo "Concatenating shards and removing duplicate headers into local file: $FINAL_LOCAL"
gcloud storage cat "${SHARD_GS_URI}" \
  | awk 'NR==1 { header=$0; print; next } $0 != header { print }' \
  > "$FINAL_LOCAL"

# Quick sanity check
if [ ! -s "$FINAL_LOCAL" ]; then
  echo "ERROR: merged file is empty: $FINAL_LOCAL"
  exit 4
fi

# 5) Upload final file
echo "Uploading final merged file to ${GCS_DIR}/${FINAL_FILENAME}"
gcloud storage cp "$FINAL_LOCAL" "${GCS_DIR}/${FINAL_FILENAME}"

# 6) (Optional) remove shard files - uncomment to enable deletion of temporary shards
echo "Removing shard files..."
gsutil -m rm "${SHARD_GS_URI}"

echo "Success: Final file available at ${GCS_DIR}/${FINAL_FILENAME}"
echo "Local temporary file: $FINAL_LOCAL"

LZ_DIR=$2
echo "copying the file to LZ bucket"
gcloud storage cp ${GCS_DIR}/${FINAL_FILENAME} ${LZ_DIR}/${FINAL_FILENAME}
echo "Success: Final file copied to ${LZ_DIR}/${FINAL_FILENAME}"
