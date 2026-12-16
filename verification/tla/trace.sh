#!/usr/bin/env bash
# Check the code against a TLA+ model: trace validation. See README.md.
# Needs python3, cargo and `everystate` (npm install -g everystate@0.4.6).
exec python3 "$(dirname "$0")/trace.py" "$@"
