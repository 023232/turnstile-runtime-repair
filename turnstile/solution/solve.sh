#!/bin/sh
set -eu
dest=${1:-/app}
here=$(CDPATH= cd "$(dirname "$0")" && pwd)
cp "$here/overlay/src/engine.rs" "$dest/src/engine.rs"
cp "$here/overlay/tests/regression.rs" "$dest/tests/regression.rs"
