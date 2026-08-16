#!/usr/bin/env bash
# Regenerate the integrity manifest over all shipped data/code files.
set -euo pipefail
cd "$(dirname "$0")/.."
find batch bronze_raw streaming scripts README.md DATA_DICTIONARY.md -type f \
  ! -name 'SHA256SUMS' -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS
echo "wrote SHA256SUMS ($(wc -l < SHA256SUMS) files)"
