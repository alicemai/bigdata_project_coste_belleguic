#!/usr/bin/env bash
# Step 0: download the raw dataset and put it in the bronze zone of our S3 bucket.
# Run it from a terminal inside the Onyxia service. We use the aws CLI: mc is not
# installed on our Onyxia, but aws is, and it reads the endpoint and the temporary
# credentials from the env variables set by Onyxia (AWS_ENDPOINT_URL, AWS_*).
set -euo pipefail

: "${S3_BUCKET:?please export S3_BUCKET=<your onyxia bucket> first}"

# NASA Meteorite Landings (Meteoritical Society data, published on data.nasa.gov).
# data.nasa.gov moved its old Socrata links, so we use a GitHub copy of the exact
# same export and check its sha256 so everybody gets the same file.
URL="https://media.githubusercontent.com/media/count/hackathons/master/Space/Data/Meteorite_Landings.csv"
SHA256="2caa9bec963ab78f6c508840f97d9e279bd0c8150ee06837a12778afa39fbc85"
LOCAL_DIR="${LOCAL_DIR:-$HOME/work/raw}"
FILE="$LOCAL_DIR/Meteorite_Landings.csv"
TARGET="s3://$S3_BUCKET/bigdata_project/bronze/meteorite_landings/Meteorite_Landings.csv"
ENDPOINT="${AWS_ENDPOINT_URL:-https://$AWS_S3_ENDPOINT}"

mkdir -p "$LOCAL_DIR"

if [ ! -f "$FILE" ]; then
  echo "Downloading $URL"
  curl -sSL -o "$FILE" "$URL"
fi

echo "$SHA256  $FILE" | sha256sum -c -
echo "Size: $(stat -c %s "$FILE") bytes, lines: $(wc -l < "$FILE")"

# bronze = raw file, we never modify it
aws s3 cp "$FILE" "$TARGET" --endpoint-url "$ENDPOINT"
aws s3 ls --recursive --human-readable "s3://$S3_BUCKET/bigdata_project/bronze/" --endpoint-url "$ENDPOINT"
