#!/usr/bin/env bash
# Download NYC TLC trip data (parquet) and the taxi zone lookup.
#
# Usage:
#   scripts/download_nyc_taxi.sh                      # yellow, 2025-01
#   scripts/download_nyc_taxi.sh 2025-01 2025-03      # yellow, Jan..Mar 2025
#   TAXI_TYPE=green OUT_DIR=/tmp/tlc scripts/download_nyc_taxi.sh 2024-06
#
# Env:
#   TAXI_TYPE  yellow | green | fhv | fhvhv   (default: yellow)
#   OUT_DIR    destination folder             (default: <repo>/data/raw)
set -euo pipefail

BASE_URL="https://d37ci6vzurychx.cloudfront.net"
TAXI_TYPE="${TAXI_TYPE:-yellow}"
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$REPO_ROOT/data/raw}"

START="${1:-2025-01}"
END="${2:-$START}"

case "$TAXI_TYPE" in
  yellow|green|fhv|fhvhv) ;;
  *) echo "Unknown TAXI_TYPE: $TAXI_TYPE" >&2; exit 1 ;;
esac

for d in "$START" "$END"; do
  [[ "$d" =~ ^[0-9]{4}-(0[1-9]|1[0-2])$ ]] || { echo "Bad month '$d', expected YYYY-MM" >&2; exit 1; }
done

mkdir -p "$OUT_DIR"

download() {
  local url="$1" dest="$2"
  if [[ -s "$dest" ]]; then
    echo "[SKIP] $(basename "$dest") already exists"
    return
  fi
  echo "[GET ] $url"
  # Download to a temp file so an interrupted run never leaves a partial file behind.
  if curl -fL --retry 3 --retry-delay 2 -o "$dest.part" "$url"; then
    mv "$dest.part" "$dest"
  else
    rm -f "$dest.part"
    echo "[FAIL] $url (not published yet?)" >&2
    return 1
  fi
}

year="${START%-*}"; month="${START#*-}"
end_year="${END%-*}"; end_month="${END#*-}"
failed=0

while (( 10#$year * 12 + 10#$month <= 10#$end_year * 12 + 10#$end_month )); do
  ym="$(printf '%04d-%02d' "$((10#$year))" "$((10#$month))")"
  file="${TAXI_TYPE}_tripdata_${ym}.parquet"
  download "$BASE_URL/trip-data/$file" "$OUT_DIR/$file" || failed=1
  month=$((10#$month + 1))
  if (( month > 12 )); then month=1; year=$((10#$year + 1)); fi
done

download "$BASE_URL/misc/taxi_zone_lookup.csv" "$OUT_DIR/taxi_zone_lookup.csv" || failed=1

echo "[DONE] files in $OUT_DIR"
exit "$failed"
