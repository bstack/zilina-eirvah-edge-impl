#!/bin/sh
# Explicit local tool setup only; never connects to a target host.
set -eu
[ "$(uname -s)" = Linux ] || { echo "Use a Linux controller, not native Windows" >&2; exit 1; }
controller_venv=${1:?Specify a private controller-venv path outside the application venv}
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
python3 -c 'import sys; assert sys.version_info >= (3,12), "Python 3.12+ required"'
python3 -m venv "$controller_venv"
"$controller_venv/bin/python" -m pip install -r "$script_dir/requirements-controller.txt"
"$controller_venv/bin/python" -m pip freeze > "$controller_venv/installed-packages.txt"
echo "Controller prepared. Activate its venv before a future explicit run; nothing deployed."
