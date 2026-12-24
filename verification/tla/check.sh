#!/usr/bin/env bash
# Check every TLA+ model configuration under this directory. See README.md.
# Needs python3 and `everystate` (npm install -g everystate@0.4.6).
exec python3 "$(dirname "$0")/check.py" "$@"
