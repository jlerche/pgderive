#!/usr/bin/env python3
"""Run the float8 Nexmark q1 history in its own gate lane."""
from nexmark_q1_harness import qualify
from worker_case_shard import select_cases
from worker_harness import run_modes


if __name__ == '__main__':
    run_modes(select_cases(('float8', 'float8-filter')), qualify)
