#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
case "${1:-sample}" in sample|full) scope=${1:-sample};; *) exit 2;; esac
python3 -u bootstrap_data.py --scope "$scope"
bash verify_outputs.sh "$scope"
