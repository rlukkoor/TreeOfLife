#!/usr/bin/env bash
# Download the Open Tree synthetic tree and the Open Tree Taxonomy into data/raw.
set -euo pipefail
SYNTH="${SYNTH:-16.1}"
OTT="${OTT:-3.7.3}"
RAW="$(cd "$(dirname "$0")/.." && pwd)/data/raw"
mkdir -p "$RAW"
cd "$RAW"

echo "Open Tree synthesis $SYNTH (tree + annotations, about 40 MB)"
curl -fL -C - -o "opentree${SYNTH}_tree.tgz" \
  "https://files.opentreeoflife.org/synthesis/opentree${SYNTH}/opentree${SYNTH}_tree.tgz"
tar -xzf "opentree${SYNTH}_tree.tgz"

echo "Open Tree Taxonomy $OTT"
curl -fL -C - -o "ott${OTT}.tgz" \
  "https://files.opentreeoflife.org/ott/ott${OTT}/ott${OTT}.tgz"
tar -xzf "ott${OTT}.tgz"

echo
echo "Tree file:     $(find "$RAW" -name labelled_supertree.tre | head -1)"
echo "Taxonomy file: $(find "$RAW" -name taxonomy.tsv | head -1)"
