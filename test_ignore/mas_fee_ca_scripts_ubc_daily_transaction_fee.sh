#!/usr/bin/env bash
# export_ubc_prevmonth.sh
# Usage: ./export_ubc_prevmonth.sh gs://dlak_bucket/path gs://lz_bucket/path
# Produces: gs://my-bucket/path/YYYYMMDD.ubc_transaction_fee.txt
set -euo pipefail

#if [ "$#" -ne 1 ]; then
#  echo "Usage: $0 <gcs_directory>   (example: gs://my-bucket/exports)"
#  exit 2
#fi 

GCS_DIR="${1%/}"   # remove trailing slash if provided
GEN_DATE="$(date +%Y%m%d)"   # file generation date (YYYYMMDD)
SHARD_PREFIX="${GEN_DATE}.ubc_transaction_fee_"
SHARD_GS_URI="${GCS_DIR}/${SHARD_PREFIX}*.txt"
FINAL_FILENAME="${GEN_DATE}.ubc_transaction_fee.txt"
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
  uri='${GCS_DIR}/${GEN_DATE}.ubc_transaction_fee_*.txt',
  format='CSV',
  overwrite=true,
  header=true,
  field_delimiter='|'
) AS
SELECT
NULLIF(TRIM(CAST(record_type AS STRING)), '') AS record_type,
  NULLIF(TRIM(CAST(global_tran_id AS STRING)), '') AS global_tran_id,
  NULLIF(TRIM(CAST(global_tran_id_source AS STRING)), '') AS global_tran_id_source,
  NULLIF(TRIM(CAST(geographical_region AS STRING)), '') AS geographical_region,
  NULLIF(TRIM(CAST(hierarchy AS STRING)), '') AS hierarchy,
  NULLIF(TRIM(CAST(corporate AS STRING)), '') AS corporate,
  NULLIF(TRIM(CAST(region AS STRING)), '') AS region,
  NULLIF(TRIM(CAST(principal AS STRING)), '') AS principal,
  NULLIF(TRIM(CAST(associate AS STRING)), '') AS associate,
  NULLIF(TRIM(CAST(chain AS STRING)), '') AS chain,
  NULLIF(TRIM(CAST(merchant_number AS STRING)), '') AS merchant_number,
  NULLIF(TRIM(CAST(merchant_number_int AS STRING)), '') AS merchant_number_int,
  NULLIF(TRIM(CAST(merchant_name AS STRING)), '') AS merchant_name,
  NULLIF(TRIM(CAST(batch_key AS STRING)), '') AS batch_key,
  NULLIF(TRIM(CAST(item_reference_number AS STRING)), '') AS item_reference_number,
  NULLIF(TRIM(CAST(capture_date AS STRING)), '') AS capture_date,
  NULLIF(TRIM(CAST(event_charge_amount AS STRING)), '') AS event_charge_amount,
  NULLIF(TRIM(CAST(event_charge_currency AS STRING)), '') AS event_charge_currency,
  NULLIF(TRIM(CAST(exchange_rate AS STRING)), '') AS exchange_rate,
  NULLIF(TRIM(CAST(settlement_id AS STRING)), '') AS settlement_id,
  NULLIF(TRIM(CAST(settlement_amount AS STRING)), '') AS settlement_amount,
  NULLIF(TRIM(CAST(settlement_amount_currency AS STRING)), '') AS settlement_amount_currency,
  NULLIF(TRIM(CAST(event_type AS STRING)), '') AS event_type,
  NULLIF(TRIM(CAST(presentment_amount AS STRING)), '') AS presentment_amount,
  NULLIF(TRIM(CAST(presentment_currency AS STRING)), '') AS presentment_currency,
  NULLIF(TRIM(CAST(event_vat_amount AS STRING)), '') AS event_vat_amount,
  NULLIF(TRIM(CAST(event_vat_currency AS STRING)), '') AS event_vat_currency,
  NULLIF(TRIM(CAST(purchase_identifier AS STRING)), '') AS purchase_identifier,
  NULLIF(TRIM(CAST(event_fee_amount AS STRING)), '') AS event_fee_amount,
  NULLIF(TRIM(CAST(event_fee_currency AS STRING)), '') AS event_fee_currency,
  NULLIF(TRIM(CAST(fixed_fee_unit_fee AS STRING)), '') AS fixed_fee_unit_fee,
  NULLIF(TRIM(CAST(face_value_pct_rate_fee AS STRING)), '') AS face_value_pct_rate_fee,
  NULLIF(TRIM(CAST(fee_amount AS STRING)), '') AS fee_amount,
  NULLIF(TRIM(CAST(fee_currency_code AS STRING)), '') AS fee_currency_code,
  NULLIF(TRIM(CAST(fee_assessment_source_scheme AS STRING)), '') AS fee_assessment_source_scheme,
  NULLIF(TRIM(CAST(interchange_qualification_code AS STRING)), '') AS interchange_qualification_code,
  NULLIF(TRIM(CAST(interchange_qualification_desc AS STRING)), '') AS interchange_qualification_desc,
  NULLIF(TRIM(CAST(fee_assessment_source AS STRING)), '') AS fee_assessment_source,
  NULLIF(TRIM(CAST(fee_type AS STRING)), '') AS fee_type,
  NULLIF(TRIM(CAST(fee_subtype_category AS STRING)), '') AS fee_subtype_category,
  NULLIF(TRIM(CAST(fee_desc AS STRING)), '') AS fee_desc
FROM
  \`consumption_layer.settlement_detail_ca\`
WHERE
  CAPTURE_DATE IS NOT NULL
  AND CAPTURE_DATE BETWEEN
    DATE_TRUNC(DATE_SUB(CURRENT_DATE(), INTERVAL 1 MONTH), MONTH)
    AND DATE_SUB(DATE_TRUNC(CURRENT_DATE(), MONTH), INTERVAL 1 DAY) 
    AND hierarchy = '05704350902536' order by capture_date, merchant_number, batch_key, item_reference_number, fee_subtype_category DESC;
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
# echo "Removing shard files..."
# gsutil -m rm "${SHARD_GS_URI}"

echo "Success: Final file available at ${GCS_DIR}/${FINAL_FILENAME}"
echo "Local temporary file: $FINAL_LOCAL"

LZ_DIR=$2
echo "copying the file to LZ bucket"
gcloud storage cp ${GCS_DIR}/${FINAL_FILENAME} ${LZ_DIR}/${FINAL_FILENAME}
echo "Success: Final file copied to ${LZ_DIR}/${FINAL_FILENAME}"
