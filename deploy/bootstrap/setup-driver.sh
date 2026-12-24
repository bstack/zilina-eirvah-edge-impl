#!/bin/sh
# Plan-only by default; installation requires an explicit --execute and owned driver.
set -eu
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
exec python3 "$script_dir/../../scripts/driver_setup.py" "$@"
