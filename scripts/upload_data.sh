#!/usr/bin/env bash
# Upload a data version (data/v1 by default) to the R2 bucket with rclone.
# Usage: scripts/upload_data.sh [version]      e.g. scripts/upload_data.sh v1
# Env:   BUCKET (default tree-of-life), REMOTE (rclone remote name, default r2),
#        CACHE  (Cache-Control header, default 1 hour; use a year once a version is final)
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION="${1:-v1}"
BUCKET="${BUCKET:-tree-of-life}"
REMOTE="${REMOTE:-r2}"
CACHE="${CACHE:-public, max-age=3600}"
SRC="data/$VERSION"

[ -f "$SRC/manifest.json" ] || { echo "No $SRC/manifest.json. Run the pipeline first."; exit 1; }
command -v rclone >/dev/null || { echo "rclone not found. brew install rclone"; exit 1; }

echo "Uploading $SRC -> $REMOTE:$BUCKET/$VERSION"
rclone sync "$SRC" "$REMOTE:$BUCKET/$VERSION" \
  --s3-no-check-bucket \
  --header-upload "Cache-Control: $CACHE" \
  --exclude ".DS_Store" \
  --transfers 32 --checkers 32 \
  --progress
echo "Done."
