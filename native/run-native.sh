#!/bin/sh
set -eu
cd "$(dirname "$0")/../broker"
exec ../native/dist/monstermq "$@"
