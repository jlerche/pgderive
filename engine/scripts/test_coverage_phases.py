"""Exercise the actual gate shell's overlap, join and failure propagation."""
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest


STUB = '''import json, os, pathlib, sys, time
root=pathlib.Path(os.environ['PHASE_EVIDENCE'])
role=sys.argv[1]
if role=='llvm-cov':
    if sys.argv[2]=='report':
        assert (root/'unit.done').exists() and (root/'live.done').exists()
        assert sys.argv[sys.argv.index('--fail-under-lines')+1] == '80'
        assert not (root/'reported').exists(), 'coverage should be merged once'
        totals = {key: {'count': 1, 'covered': 1, 'percent': 100}
                  for key in ('lines', 'functions', 'regions')}
        pathlib.Path(sys.argv[sys.argv.index('--output-path')+1]).write_text(
            json.dumps({'data': [{'totals': totals}]}))
        (root/'reported').touch()
        sys.exit(int(os.environ.get('FAIL_REPORT', '0')))
    sys.exit(0)
role='unit' if role=='test' else role
(root/(role+'.started')).touch()
if role in ('unit','live'):
    deadline=time.monotonic()+3
    peers=('live',) if role=='unit' else ('unit',)
    while not any((root/(p+'.started')).exists() for p in peers):
        if time.monotonic()>deadline:sys.exit(99)
        time.sleep(.005)
    # Make oracle/unit failures finish before the live phase. The shell must
    # still await live cleanup rather than returning with a background runner.
    if role in ('live',):time.sleep(.1)
(root/(role+'.done')).touch()
sys.exit(int(os.environ.get('FAIL_'+role.upper(),'0')))
'''


class CoveragePhasesTests(unittest.TestCase):
    def run_gate(self, root, profile, failure):
        scripts=root/'scripts';scripts.mkdir()
        source=pathlib.Path(__file__).with_name('check_coverage.sh')
        shutil.copy(source,scripts/source.name)
        shutil.copy(source.with_name("gate_tee.sh"), scripts)
        stub=root/'stub.py';stub.write_text(STUB)
        cargo=root/'cargo'
        cargo.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{stub}" "$@"\n')
        cargo.chmod(0o755)
        for filename,role in (('check_worker.sh','live'),):
            path=scripts/filename
            path.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{stub}" {role}\n')
            path.chmod(0o755)
        build=scripts/'build_gate.sh'
        build.write_text('#!/bin/sh\nmkdir -p "$1"\n: > "$1/coverage.env"\n')
        build.chmod(0o755)
        (scripts/'check_semantics_report.py').write_text(STUB.replace("role=sys.argv[1]", "role='verify'"))
        environment={**os.environ,'PATH':str(root)+os.pathsep+os.environ['PATH'],
                     'PHASE_EVIDENCE':str(root),'PGDERIVE_CHECK_PROFILE':profile}
        if failure:environment['FAIL_'+failure.upper()]='7'
        return subprocess.run(['bash',str(scripts/source.name)],env=environment,
                              capture_output=True,text=True,timeout=10)

    def test_phases_overlap_and_both_must_pass_before_reporting(self):
        for profile,failure in (('core',None),('full',None),('core','unit'),
                                ('core','verify'),('core','live'),('full','live'),('core','report')):
            with self.subTest(profile=profile,failure=failure), tempfile.TemporaryDirectory() as directory:
                root=pathlib.Path(directory)
                result=self.run_gate(root,profile,failure)
                self.assertEqual(result.returncode,7 if failure else 0,result.stdout+result.stderr)
                self.assertTrue((root/'unit.done').exists())
                self.assertTrue((root/'live.done').exists())
                reported = failure in (None, 'report')
                self.assertEqual((root/'reported').exists(),reported)
                self.assertEqual(bool(list(root.glob('artifacts/coverage/*/summary.txt'))), reported)


class GateParallelChecksTests(unittest.TestCase):
    def test_independent_check_failure_still_joins_peer(self):
        helper = pathlib.Path(__file__).with_name('check_parallel.sh')
        script = """
set -euo pipefail
source "$1"
first() {
    touch first
    for _ in {1..100}; do
        [[ ! -f second ]] || return 7
        sleep 0.01
    done
    return 99
}
second() {
    touch second
    sleep 0.1
    touch second_finished
}
run_parallel_checks first second
"""
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(['bash', '-c', script, 'check-parallel', str(helper)],
                                    cwd=directory, capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 7, result.stderr)
            self.assertTrue((pathlib.Path(directory) / 'second_finished').is_file())
