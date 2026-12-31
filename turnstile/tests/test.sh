#!/bin/sh
set -eu
verifier=$(CDPATH= cd "$(dirname "$0")" && pwd)
exec python3 -I -B "$verifier/grade.py" "${1:-/app}" "${2:-/logs/verifier}" --harbor
