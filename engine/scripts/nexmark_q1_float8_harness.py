#!/usr/bin/env python3
"""Run the explicit float8 Nexmark q1 history in its own gate lane."""
from nexmark_q1_harness import qualify
from worker_harness import run_modes


if __name__ == '__main__':
    run_modes(('float8',), qualify)
