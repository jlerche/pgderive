#!/usr/bin/env bash
# Prefer GNU coreutils on hosts where tee defaults to uutils.
if command -v gnutee >/dev/null 2>&1; then
    gate_tee=$(command -v gnutee)
elif command -v gtee >/dev/null 2>&1; then
    gate_tee=$(command -v gtee)
else
    gate_tee=$(command -v tee)
fi
