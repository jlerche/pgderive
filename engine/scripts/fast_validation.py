#!/usr/bin/env python3
"""Fast production-path checks; optional unpaced state-size measurements or live checks."""
import argparse
import json
import os
import re
import pathlib
import signal
import shutil
import subprocess
import sys
import time
from fast_replay import LIFECYCLE, endurance, export, preloaded, traces
from fast_steady import RECLAIMED_TEST, TEST as STEADY_TEST, assess as assess_steady
from fast_longevity import COLD_TEST, TEST as LONGEVITY_TEST, assess as assess_longevity
from performance.common import ROOT, save, sha256

STORAGE_GROWTH = 'engine::trace::growth_tests::fixed_change_checkpoint_growth'
REPLAY = 'worker::tests::fast_replay::fast_replay'


VIRTUAL_TESTS = {
    'worker::checkpoint::tests::virtual_checkpoint_timeout_retains_unresolved_upload_and_aborts_on_drop',
    'worker::epoch::collect::tests::virtual_time_coalesces_paced_commits_and_preserves_order',
    'worker::epoch::collect::tests::virtual_time_idle_deadline_shutdown_and_held_input',
    'worker::epoch::collect::tests::virtual_idle_uses_production_predicted_arrival_deadline',
}


def validate_tests(path, expected):
    text = path.read_text()
    passed = set(re.findall(r'^test (\S+) \.\.\. ok$', text, re.MULTILINE))
    if not expected <= passed:
        raise RuntimeError('Expected tests did not run successfully: ' + str(sorted(expected - passed)))


def validate_report(path, cases):
    report = json.loads(path.read_text())
    if not isinstance(report, list) or len(report) != len(cases):
        raise RuntimeError('Engine report lacks requested case coverage')
    expected = {case['name']: case for case in cases}
    if len(expected) != len(cases) or {row['case'] for row in report} != set(expected):
        raise RuntimeError('Engine case identities differ from requested cases')
    for row in report:
        steps = expected[row['case']]['steps']
        measured = [step for step in steps if step['measure']]
        times = row['prepare_commit_ns']
        counts = {'bootstrap_rows':len(steps[0]['updates']), 'oracle_checks': sum(step['expected'] is not None for step in steps),
                  'logical_time': sum(not step['restart'] for step in steps),
                  'measured_weighted_updates': sum(len(step['updates']) for step in measured),
                  'output_groups': len(steps[-1]['expected'])}
        if (len(times) != len(measured) or any(type(t) is not int or t < 0 for t in times)
                or any(type(row[key]) is not int or row[key] != count for key, count in counts.items())
                or any(type(row[key]) is not int or row[key] < 0 for key in [
                    'bootstrap_ns', 'memtable_bytes', 'measured_cache_misses', 'measured_decoded_bytes', 'measured_decoded_rows', 'measured_object_reads',
                    'measured_object_puts', 'object_puts', 'stored_objects', 'stored_bytes'])
                or not isinstance(row.get('lifecycle'), dict) or row.get('cold_reopen_equal') is not True):
            raise RuntimeError('Engine measurement/oracle coverage differs: ' + row['case'])
        validate_lifecycle(row['lifecycle'], steps, row)


def nonnegative_fields(value, fields):
    return isinstance(value, dict) and all(type(value.get(key)) is int and value[key] >= 0
                                           for key in fields)


def merge_events(value):
    return isinstance(value, list) and all(type(rows) is int and rows >= 0 for rows in value)


SERVICE_FIELDS = ('overflow_compactions','root_limit_compactions','selected_bytes','selected_runs','oversized_selections','pressure_selections','work_units','work_bytes','yields','requests','read_requested_bytes',
                  'read_bytes','write_requested_bytes','written_bytes','retained_bytes',
                  'referenced_pack_bytes','sparse_pack_slack_bytes')


def validate_service(report):
    jobs = report.get('service')
    if (not isinstance(jobs, list) or len(jobs) != report['checkpoints']
            or any(not nonnegative_fields(job, SERVICE_FIELDS) for job in jobs)):
        raise RuntimeError('Missing or invalid maintenance service evidence')


def validate_lifecycle(report, steps, inventory, rate=1000):
    fields = ('logical_ms','source_rows','checkpoints','rebased_uploads','capacity_flushes',
              'maintenance_ns','maximum_runs','maximum_memtable_bytes','restarts',
              'installed_source_rows','durable_roots','durable_cohorts')
    if (not nonnegative_fields(report, fields)
            or report['checkpoints'] < 1
            or report['rebased_uploads'] > report['checkpoints']
            or report['restarts'] != sum(step['restart'] for step in steps)
            or not isinstance(report.get('samples'), list)
            or len(report['samples']) != sum(not step['restart'] for step in steps[1:])
            or not isinstance(report.get('retirement'), list)
            or len(report['retirement']) != report['checkpoints']
            or report.get('maintenance_quiescent') is not True
            or inventory['memtable_bytes'] != 0):
        raise RuntimeError('Invalid checkpoint lifecycle evidence')
    validate_service(report)
    source_rows = sum(step['source_rows'] for step in steps[1:] if not step['restart'])
    if (report['source_rows'] != source_rows or report['logical_ms'] != source_rows * 1000 // rate
            or report['installed_source_rows'] != source_rows
            or report['durable_cohorts'] > report['durable_roots']):
        raise RuntimeError('Logical pacing or final durable progress differs from executed source rows')
    previous = dict.fromkeys(('source_rows','installed_source_rows','installed_checkpoints'), 0)
    for sample in report['samples']:
        fields = ('logical_ms','source_rows','prepare_ns','maintenance_ns','gets','read_bytes',
                  'puts','put_bytes','runs','memtable_bytes','installed_checkpoints',
                  'installed_source_rows','checkpoint_lag_rows','checkpoint_age_ms',
                  'durable_roots','durable_cohorts')
        if (not nonnegative_fields(sample, fields)
                or not merge_events(sample.get('merge_input_rows'))
                or type(sample.get('upload_pending')) is not bool):
            raise RuntimeError('Invalid per-epoch lifecycle sample')
        target = sample.get('checkpoint_target_source_rows')
        if (sample['installed_source_rows'] > sample['source_rows']
                or sample['source_rows'] > source_rows
                or sample['checkpoint_lag_rows'] != sample['source_rows'] - sample['installed_source_rows']
                or sample['logical_ms'] != sample['source_rows'] * 1000 // rate
                or sample['durable_cohorts'] > sample['durable_roots']
                or any(sample[key] < value for key, value in previous.items())
                or sample['installed_checkpoints'] > report['checkpoints']
                or ('checkpoint_target_source_rows' not in sample)
                or (sample['upload_pending'] and (type(target) is not int
                    or not sample['installed_source_rows'] <= target <= sample['source_rows']))
                or (not sample['upload_pending'] and (target is not None or sample['checkpoint_age_ms'] != 0))):
            raise RuntimeError('Inconsistent per-epoch durable progress')
        previous = {key:sample[key] for key in previous}
    previous_source = 0
    previous_time = 0
    for index, retirement in enumerate(report['retirement'], start=1):
        fields = ('gets','read_bytes','cache_bytes','deleted_objects','state_objects','state_bytes',
                  'rss_bytes','peak_rss_bytes','virtual_io_us','wall_us',
                  'installed_checkpoints','source_rows','logical_ms')
        if (not nonnegative_fields(retirement, fields)
                or retirement['installed_checkpoints'] != index
                or not previous_source <= retirement['source_rows'] <= source_rows
                or not previous_time <= retirement['logical_ms'] <= report['logical_ms']
                or retirement['logical_ms'] < retirement['source_rows'] * 1000 // rate):
            raise RuntimeError('Invalid fixture retirement evidence')
        previous_source, previous_time = retirement['source_rows'], retirement['logical_ms']
    final = report.get('final_maintenance')
    fields = ('gets','read_bytes','puts','put_bytes','cpu_ns','elapsed_ns',
              'durable_roots','durable_cohorts','installed_source_rows','checkpoint_lag_rows')
    if (not nonnegative_fields(final, fields)
            or not merge_events(report.get('final_merge_input_rows'))
            or not merge_events(final.get('merge_input_rows'))
            or final['merge_input_rows'] != report['final_merge_input_rows']
            or any(final[key] != report[key] for key in
                   ('durable_roots','durable_cohorts','installed_source_rows'))
            or final['checkpoint_lag_rows'] != 0):
        raise RuntimeError('Invalid final maintenance evidence')
    retired = report['retirement'][-1]
    if (retired['source_rows'] != source_rows or retired['logical_ms'] != report['logical_ms']
            or retired['state_objects'] != inventory['stored_objects']
            or retired['state_bytes'] != inventory['stored_bytes']):
        raise RuntimeError('Final retirement does not cover the cold-verified physical inventory')


def validate_storage_growth(path):
    rows = json.loads(path.read_text())
    if not isinstance(rows, list) or [row['initial_rows'] for row in rows] != [2000, 8000, 32000, 128000]:
        raise RuntimeError('Storage growth sizes differ from qualification')
    for row in rows:
        times = row['flush_ns']
        if (row['changes'] != 256 or row['weighted_bag_equal'] is not True
                or len(times) != 256 or any(type(t) is not int or t < 0 for t in times)
                or any(type(row[key]) is not int or row[key] < 0 for key in ['reads','read_bytes','puts','put_bytes'])
                or row['reads'] > 256 or row['read_bytes'] > 64*1024 or row['put_bytes'] > 256*1024 or row['puts'] > 550
                or not 0 < row['final_roots'] <= row['max_roots'] < 32):
            raise RuntimeError('Fixed-change checkpoint work grew with retained state: ' + str(row['initial_rows']))
    for key in ['reads', 'read_bytes', 'put_bytes']:
        values = [row[key] for row in rows]
        if max(values) > 2 * min(values):
            raise RuntimeError('Checkpoint work scales with retained state: ' + key)


def validate_sparse_growth(path):
    rows=[json.loads(line) for line in path.read_text().splitlines() if line.startswith('{')]
    if any(type(row.get(key)) is not int or row[key]<0 for row in rows for key in ['rows','iteration','ns','decoded_bytes','decoded_rows','reads','read_bytes','filter_rejections','filter_bytes']):
        raise RuntimeError('Invalid sparse growth counters')
    if any(type(row.get('filtered')) is not bool for row in rows):raise RuntimeError('Invalid sparse growth configuration')
    expected={(size,enabled,index) for size in [2000,32000,128000,262144] for enabled in [False,True] for index in range(4)}
    if {(row['rows'],row['filtered'],row['iteration']) for row in rows}!=expected or len(rows)!=len(expected):
        raise RuntimeError('Sparse growth case coverage missing')
    for size in [2000,32000,128000,262144]:
        totals={enabled:{key:sum(row[key] for row in rows if row['rows']==size and row['filtered']==enabled)
                         for key in ['decoded_bytes','reads','read_bytes']} for enabled in [False,True]}
        before,after=totals[False],totals[True]
        for key in ['reads','read_bytes']:
            if after[key]>before[key]*1.25+1:raise RuntimeError('Sparse synopsis increased storage work: '+str(size))
        if size>=32000 and after['decoded_bytes']>before['decoded_bytes']*.7:
            raise RuntimeError('Sparse decode amplification did not improve: '+str(size))


def execute(command, output, name, environment=None, *, isolate_compilers=False):
    started = time.monotonic()
    compiler_overlap = set()
    with (output / (name + '.log')).open('w') as log:
        child = subprocess.Popen(command, cwd=ROOT, env=environment, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            if isolate_compilers:
                from fast_maintenance import compiler_processes
                while child.poll() is None:
                    compiler_overlap.update(compiler_processes())
                    try:
                        child.wait(timeout=.1)
                    except subprocess.TimeoutExpired:
                        pass
            code = child.wait()
        except BaseException:
            if child.poll() is None:
                try:
                    os.killpg(child.pid, signal.SIGINT)
                except ProcessLookupError:
                    pass
            try:
                child.wait(timeout=30)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                child.wait()
            raise
    result = {'command': list(map(str, command)), 'seconds': time.monotonic() - started, 'exit_code': code}
    if isolate_compilers:
        result['compiler_overlap'] = sorted(compiler_overlap)
    save(output / (name + '.json'), result)
    if code:
        raise RuntimeError(f'{name} failed; see {output / (name + ".log")}')
    if compiler_overlap:
        raise RuntimeError(f'{name} overlapped compilation; timings rejected and evidence retained')
    return result


def run_replay(binary, output, *, isolate_compilers=False, cache_config=None):
    env = dict(os.environ, PGDERIVE_FAST_REPLAY=str(output/'replay.json'),
               PGDERIVE_FAST_REPORT=str(output/'engine.json'))
    env.pop('PGDERIVE_FAST_CACHE_CONFIG', None)
    if cache_config:
        env['PGDERIVE_FAST_CACHE_CONFIG'] = str(cache_config)
    # Serial libtest prefixes the first progress record with the test name.
    # Keep its result line intact for validate_tests. Only one exact test runs.
    result = execute([binary, REPLAY, '--exact', '--nocapture', '--test-threads=2'], output, 'engine-replay',
                     env, isolate_compilers=isolate_compilers)
    validate_tests(output/'engine-replay.log', {REPLAY})
    return result


def test_binary(output, release):
    command = ['cargo', 'test', '--locked', '--lib', '--no-run', '--message-format=json']
    if release:
        command.append('--release')
    execute(command, output, 'build')
    artifacts = [json.loads(line) for line in (output / 'build.log').read_text().splitlines() if line.startswith('{')]
    binaries = [item for item in artifacts if item.get('reason') == 'compiler-artifact'
                and item.get('target', {}).get('name') == 'pgderive' and item.get('executable')]
    if len(binaries) != 1:
        raise RuntimeError('Expected exactly one library test executable')
    binary = freeze_binary(binaries[0]['executable'], output)
    save(output/'binary-profile.json', dict(profile=binaries[0]['profile'], sha256=sha256(pathlib.Path(binary))))
    return binary


def freeze_binary(binary, output):
    # Cargo can reuse one executable path across source checkouts. Freeze the
    # built inode before another build replaces it, then hash and run this copy.
    frozen = output / 'pgderive-tests'
    shutil.copy2(binary, frozen)
    return str(frozen)


def growth_limits(rows):
    # Preloading wide aggregate statistics can emit many identities per group.
    # Scale fixture output and total scratch guards for bounded bootstrap workspaces.
    # Resident/cache/per-update budgets stay unchanged.
    return {'output_entries': max(250_000, rows * 16),
            'output_bytes': max(64 * 1024 * 1024, rows * 4096),
            'scratch_bytes': max(1024**3, rows * 128 * 1024)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=pathlib.Path, required=True)
    parser.add_argument('--mode', choices=['correctness', 'growth', 'storage-growth', 'steady', 'cold', 'longevity', 'endurance', 'maintenance', 'integration'], default='correctness')
    parser.add_argument('--seeds', type=int, default=3)
    parser.add_argument('--state-rows', type=int, nargs='+', default=[1000, 8000, 32000],
                        help='Growth replay sizes; steady mode uses its fixed 32k through 524k matrix')
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--warmup', type=int, default=8, help='Growth warmup updates after cold restore')
    parser.add_argument('--updates', type=int, default=32, help='Growth measured updates per case')
    parser.add_argument('--endurance-shape', choices=['growing','fixed'], default='growing')
    parser.add_argument('--group-width', type=int, default=12, help='Endurance source rows per group')
    parser.add_argument('--oracle-interval', type=int, default=16, help='Endurance full-oracle cadence')
    parser.add_argument('--cache-mib', type=int, default=64, help='Endurance decoded cache budget')
    parser.add_argument('--hot-rows', type=int, help='Endurance existing-row working set; appended rows stay cold')
    parser.add_argument('--initial-random-amounts', action='store_true',
                        help='Endurance control: initialize amounts with the same value range and seeded NULL pattern')
    parser.add_argument('--release', action='store_true')
    parser.add_argument('--replay', type=pathlib.Path)
    parser.add_argument('--worker', type=pathlib.Path)
    args = parser.parse_args()
    if args.mode == 'maintenance' and not args.release:
        parser.error('Maintenance acceptance requires --release for fast, comparable execution')
    if args.seeds < 1 or args.repeats < 1 or any(not 1 <= rows <= 1048576 for rows in args.state_rows):
        parser.error('Positive seeds/repeats and state rows in [1,1048576] required')
    if args.mode == 'endurance' and args.updates < 128:
        parser.error('Endurance requires at least 128 epochs for fixed comparison windows')
    if args.warmup < 0 or args.updates < 1:
        parser.error('Nonnegative warmup and positive measured updates required')
    if min(args.group_width, args.oracle_interval, args.cache_mib) < 1:
        parser.error('Positive endurance group width, oracle interval and cache MiB required')
    if args.hot_rows is not None and not 1 <= args.hot_rows <= min(args.state_rows):
        parser.error('Hot working set must fit every initial state size')
    output = args.output.resolve()
    if output.exists():
        parser.error('Output must be new; previous evidence is retained')
    if args.replay and args.mode != 'correctness':
        parser.error('--replay is only for correctness mode')
    if args.mode == 'integration' and sys.flags.optimize:
        parser.error('Live harness assertions require Python optimization disabled')
    if args.mode == 'integration' and (args.worker is None or not args.worker.is_file()):
        parser.error('Integration mode requires --worker PATH to the built worker')
    output.mkdir(parents=True)
    report = {'mode': args.mode, 'passed': False, 'steps': [], 'purpose': 'Component correctness and unpaced preparation measurements; not real freshness qualification'}
    try:
        if args.mode == 'integration':
            report['worker_binary_sha256'] = sha256(args.worker)
            # The existing runners own their isolated schemas and fault-controlled workers.
            directory = output / 'checkpoint-events'
            directory.mkdir()
            env = dict(os.environ, PGDERIVE_S3_LATENCY_SCALE='0')
            report['steps'].append(execute([sys.executable, 'scripts/run_with_s3_proxy.py', str(directory),
                sys.executable, 'scripts/async_checkpoint_harness.py', str(directory), '--', str(args.worker.resolve())], output, 'checkpoint-events', env))
            for name in ['during-upload', 'after-commit', 'pressure', 'debt', 'shutdown', 'timeout']:
                if json.loads((directory/name/'result.json').read_text()).get('passed') is not True:
                    raise RuntimeError('Live checkpoint case did not pass: ' + name)
        elif args.mode == 'maintenance':
            from fast_maintenance import COLD_ROOT_TEST, REVISION, assess, suite, validate_workload
            binary = test_binary(output, args.release)
            report['steps'].append(json.loads((output / 'build.json').read_text()))
            report['test_binary_sha256'] = sha256(pathlib.Path(binary))
            report['profile_revision'] = REVISION
            sources = [ROOT/'Cargo.lock', *sorted((ROOT/'src').rglob('*.rs')),
                       *(ROOT/'scripts'/name for name in ('fast_validation.py', 'fast_maintenance.py',
                          'fast_cycles.py', 'fast_endurance.py', 'fast_replay.py', 'application_model.py')),
                       ROOT/'scripts/performance/baselines/maintenance-v1.json']
            report['source_sha256'] = {str(path.relative_to(ROOT)): sha256(path) for path in sources}
            if json.loads((output/'binary-profile.json').read_text())['profile']['opt_level'] != '3':
                raise RuntimeError('Maintenance acceptance requires actual optimization level 3')
            workload = suite()
            (output/'replay.json').write_text(json.dumps(workload, ensure_ascii=False, separators=(',', ':')) + '\n')
            report['trace_sha256'] = validate_workload(output/'replay.json')
            env = dict(os.environ, PGDERIVE_COLD_ROOT_REPORT=str(output/'cold-root-state.json'))
            report['steps'].append(execute([binary, COLD_ROOT_TEST, '--exact', '--ignored', '--nocapture'],
                                           output, 'cold-roots', env, isolate_compilers=True))
            validate_tests(output/'cold-roots.log', {COLD_ROOT_TEST})
            report['steps'].append(run_replay(binary, output, isolate_compilers=True))
            validate_report(output/'engine.json', workload['cases'])
            assessment = assess(output/'cold-root-state.json', output/'engine.json')
            save(output/'assessment.json', assessment)
            if not assessment['qualified']:
                raise RuntimeError('Maintenance acceptance remains unqualified; see assessment.json')
        elif args.mode in ('steady', 'cold', 'longevity'):
            binary = test_binary(output, args.release)
            report['steps'].append(json.loads((output / 'build.json').read_text()))
            report['test_binary_sha256'] = sha256(pathlib.Path(binary))
            def run_matrix(test, name):
                report['steps'].append(execute([binary, test, '--exact', '--ignored', '--nocapture'], output, name))
                path = output / (name + '.log')
                validate_tests(path, {test})
                return path

            if args.mode == 'steady':
                assessment = assess_steady(run_matrix(STEADY_TEST, 'steady-work'),
                                           run_matrix(RECLAIMED_TEST, 'reclaimed-work'))
            else:
                test = COLD_TEST if args.mode == 'cold' else LONGEVITY_TEST
                assessment = assess_longevity(run_matrix(test, 'steady-work'), cold=args.mode == 'cold')
            save(output/'assessment.json', assessment)
            passed = (assessment['non_regression'] and assessment['component_plateau']
                      if args.mode == 'steady' else assessment['cold_capacity_passed']
                      if args.mode == 'cold' else assessment['bounded_cold_regime'])
            if not passed:
                raise RuntimeError('Component work has not qualified; see assessment.json. Do not infer worker steady state.')
        elif args.mode == 'storage-growth':
            binary = test_binary(output, args.release)
            report['steps'].append(json.loads((output / 'build.json').read_text()))
            report['test_binary_sha256'] = sha256(pathlib.Path(binary))
            report['steps'].append(execute([binary, 'engine::trace::tier_tests::', '--nocapture'], output, 'storage-correctness'))
            validate_tests(output/'storage-correctness.log', {
                'engine::trace::tier_tests::growing_tiny_flushes_never_rewrite_large_base',
                'engine::trace::tier_tests::multipack_cohort_survives_tiny_flushes_and_restart',
                'engine::trace::tier_tests::tier_subset_overflow_consolidates_only_complete_state',
                'engine::trace::tier_tests::empty_cohorts_survive_growth_cancellation_and_cold_restore'})
            env = dict(os.environ, PGDERIVE_STORAGE_GROWTH_REPORT=str(output / 'storage.json'))
            report['steps'].append(execute([binary, STORAGE_GROWTH, '--exact', '--ignored', '--nocapture'], output, 'storage-growth', env))
            validate_tests(output/'storage-growth.log', {STORAGE_GROWTH})
            validate_storage_growth(output/'storage.json')
        else:
            binary = test_binary(output, args.release)
            report['steps'].append(json.loads((output / 'build.json').read_text()))
            report['test_binary_sha256'] = sha256(pathlib.Path(binary))
            report['steps'].append(execute([binary, 'virtual_', '--nocapture'], output, 'virtual-time'))
            validate_tests(output/'virtual-time.log', VIRTUAL_TESTS)
            report['steps'].append(execute([binary,'engine::reader::cache::','--nocapture'],output,'cache-correctness'))
            validate_tests(output/'cache-correctness.log', {
                'engine::reader::cache::filter::tests::rejected_page_metadata_cannot_seed_or_reuse_an_exclusion',
                'engine::reader::cache::filter::tests::exclusions_survive_page_eviction_without_changing_weighted_identity',
                'engine::reader::cache::filter::tests::clock_eviction_work_is_amortized_and_replacements_remain_bounded',
                'engine::reader::cache::filter::tests::held_probe_heads_reference_synopses_before_clock_pressure',
                'engine::reader::cache::filter::tests::cold_source_validation_overlaps_pages_without_extra_gets',
                'engine::reader::cache::filter::tests::cold_statistics_overlap_keys_without_extra_gets',
                'engine::reader::cache::filter::tests::cancelled_statistics_never_prefetch_unreadable_prior',
                'engine::reader::cache::filter::tests::growth::stratified_keys_cover_the_full_relation_and_reject_overflow',
                'engine::reader::cache::filter::tests::growth::compaction_range_kinds_use_authenticated_identity_not_shared_pack_prefix',
                'engine::reader::cache::filter::tests::failed_and_cancelled_prefetch_preserve_heads_and_retry',
                'engine::reader::cache::range::tests::sparse_pressure_keeps_request_geometry_and_bounded_overfetch',
                'engine::reader::cache::range::tests::dense_pressure_retains_coalescing_and_read_origin_accounting',
                'engine::reader::cache::range::tests::changing_width_never_retains_duplicate_compressed_covers',
                'engine::reader::cache::range::tests::charged_windows_fit_small_cache_budgets',
                'engine::reader::cache::range::prefetch::tests::reservations_are_atomic_charge_tails_and_reuse_old_widths',
                'engine::reader::cache::range::prefetch::tests::overlapping_cold_runs_prefetch_all_windows_with_one_concurrency_bound',
                'engine::reader::cache::range::prefetch::tests::cached_wide_covers_do_not_starve_sparse_readiness',
                'engine::reader::cache::range::prefetch::tests::contiguous_misses_share_one_get_and_admit_before_waking_waiters',
                'engine::reader::cache::range::prefetch::tests::raced_middle_window_is_not_downloaded_again',
                'engine::reader::cache::range::prefetch::tests::cancelled_contiguous_load_releases_all_stripes_for_retry',
                'engine::reader::cache::range::prefetch::tests::scoped_pins_survive_eviction_release_and_invalidate',
                'engine::reader::cache::range::prefetch::tests::cancelled_partial_load_releases_registered_batches',
                'engine::reader::cache::range::prefetch::tests::cached_groups_do_not_block_later_independent_misses',
                'engine::reader::cache::range::prefetch::coalesce::tests::overlapping_covers_and_bridges_keep_readiness_equal_to_missing_groups'})
            report['steps'].append(execute([binary,'engine::dataflow::statistics::tests::','--nocapture'],output,'statistics-correctness'))
            validate_tests(output/'statistics-correctness.log', {
                'engine::dataflow::statistics::tests::queued_statistics_preserve_oracle_and_cumulative_limits',
                'engine::dataflow::statistics::tests::metadata_preparation_is_bounded_and_cancelled_groups_do_no_reads',
                'engine::dataflow::statistics::tests::ordered_statistics_keep_contribution_and_intermediate_output_limits'})
            report['steps'].append(execute([binary,'engine::trace::probe_tests::','--nocapture'],output,'coefficient-correctness'))
            validate_tests(output/'coefficient-correctness.log', {
                'engine::trace::probe_tests::batched_tuple_validation_reads_each_selected_block_once',
                'engine::trace::probe_tests::coefficient_validation_overlaps_cold_runs_with_exact_cancellation'})
            report['steps'].append(execute([binary,'engine::trace::weight_bound_tests::','--nocapture'],output,'weight-bounds'))
            validate_tests(output/'weight-bounds.log', {
                'engine::trace::weight_bound_tests::signed_certificate_skips_cold_pages_but_never_proves_bag_validity',
                'engine::trace::weight_bound_tests::uncertain_bounds_preserve_duplicates_cancellation_minimum_and_overflow'})
            report['steps'].append(execute([binary,'engine::reader::object::tests::','engine::reader::compression::tests::','--nocapture'],output,'object-format'))
            validate_tests(output/'object-format.log', {
                'engine::reader::compression::tests::row_prediction_round_trips_and_rejects_malformed_frames',
                'engine::reader::object::tests::gc_rejects_trailing_bytes_after_an_authenticated_index_pack',
                'engine::reader::object::tests::typed_and_gc_readers_reject_plain_and_oversized_roots',
                'engine::reader::object::tests::malformed_packed_ranges_fail_open_and_gc_dependency_discovery',
                'engine::reader::object::tests::declared_weight_bound_is_rechecked_for_cold_and_cached_rows'})
            report['steps'].append(execute([binary,'engine::reader::index_page_tests::','--nocapture'],output,'index-paging'))
            validate_tests(output/'index-paging.log', {
                'engine::reader::index_page_tests::navigation_fanout_boundaries_preserve_signed_cold_scans',
                'engine::reader::index_page_tests::growing_indexes_keep_only_bounded_metadata_and_preserve_navigation',
                'engine::reader::index_page_tests::authenticated_index_frames_reject_corruption_and_retry_safely',
                'engine::reader::index_page_tests::failed_index_page_load_preserves_cursor_position',
                'engine::reader::index_page_tests::wide_fences_remain_supported_without_resident_full_index',
                'engine::reader::index_page_tests::foreign_selected_metadata_cannot_bypass_validation_through_head_reuse',
                'engine::reader::index_page_tests::opaque_gc_and_typed_readers_agree_on_inline_struct_field_order',
                'engine::reader::index_page_tests::coarse_fences_exclude_unrelated_runs_without_index_io',
                'engine::reader::index_page_tests::generated_index_frames_authenticate_qualified_locations_and_cold_reopen_is_independent',
                'engine::reader::index_page_tests::full_scans_leave_foreground_index_admission_and_geometry_unchanged',
                'engine::reader::index_page_tests::warmed_typed_nodes_do_not_accept_a_wrong_authenticated_frame_length',
                'engine::reader::index_page_tests::prepared_pages_recheck_synopses_learned_after_metadata_selection'})
            frame_test = 'engine::reader::index::frames::tests::only_authenticated_frames_are_retained_under_weight_and_entry_caps'
            report['steps'].append(execute([binary,frame_test,'--exact','--nocapture'],output,'index-frame-cache'))
            validate_tests(output/'index-frame-cache.log', {frame_test})
            report['steps'].append(execute([binary,'engine::reader::index::tests::','--nocapture'],output,'index-scan-navigation'))
            validate_tests(output/'index-scan-navigation.log', {
                'engine::reader::index::tests::scan_retains_parent_navigation_after_foreground_eviction'})
            report['steps'].append(execute([binary,'catalog::storage::collect::cache::','--nocapture'],output,'gc-dependencies'))
            validate_tests(output/'gc-dependencies.log', {
                'catalog::storage::collect::cache::tests::verified_dependencies_are_reused_and_only_current_roots_are_marked',
                'catalog::storage::collect::cache::tests::reference_store_failures_and_budget_changes_never_reuse_unverified_paths',
                'catalog::storage::collect::cache::tests::repeated_wide_index_marking_has_bounded_network_work',
                'catalog::storage::collect::cache::tests::admission_eviction_keeps_complete_marks_with_a_one_entry_budget'})
            encoded='engine::reader::hybrid::tests::point_prefetch_respects_encoded_cache_without_redundant_object_reads'
            report['steps'].append(execute([binary,encoded,'--exact','--nocapture'],output,'encoded-prefetch'))
            validate_tests(output/'encoded-prefetch.log',{encoded})
            if args.mode=='correctness':
                sparse='engine::reader::cache::filter::tests::sparse_statistics_growth'
                report['steps'].append(execute([binary,sparse,'--exact','--ignored','--nocapture'],output,'sparse-growth'))
                validate_tests(output/'sparse-growth.log',{sparse})
                validate_sparse_growth(output/'sparse-growth.log')

            if args.mode == 'endurance':
                cases = [endurance(rows, args.updates, growing=args.endurance_shape=='growing',
                                   group_width=args.group_width, oracle_interval=args.oracle_interval,
                                   hot_rows=args.hot_rows, initial_random_amounts=args.initial_random_amounts)
                         for rows in args.state_rows]
            elif args.mode == 'growth':
                cases = []
                for rows in args.state_rows:
                    for repeat in range(args.repeats):
                        trace = preloaded(rows, warmup=args.warmup, measured=args.updates)
                        case = export(trace, measured_from=args.warmup + 1, final_only=True)
                        case['name'] += '-' + str(repeat)
                        cases.append(case)
            else:
                raw = [json.loads(args.replay.read_text())] if args.replay else list(traces(range(args.seeds)))
                cases = [export(trace) for trace in raw]
                for index, trace in enumerate(raw):
                    save(output / f'application-trace-{index}.json', trace)
            suite = output / 'replay.json'
            limits = growth_limits(max(args.state_rows)) if args.mode in ('growth','endurance') else {}
            if args.mode == 'endurance':
                limits.update(cache_bytes=args.cache_mib*1024**2, cache_entries=512)
            suite.write_text(json.dumps({'version': 2, 'limits': limits, 'lifecycle': LIFECYCLE, 'cases': cases}, ensure_ascii=False, separators=(',', ':')) + '\n')
            report['trace_sha256'] = sha256(suite)
            report['steps'].append(run_replay(binary, output))
            validate_report(output/'engine.json', cases)
            if args.mode == 'endurance':
                from fast_endurance import assess
                assessment = assess(output/'engine.json', cache_bytes=args.cache_mib*1024**2,
                                    cache_entries=512)
                save(output/'assessment.json', assessment)
                if not assessment['qualified']:
                    raise RuntimeError('Endurance bounds or trends failed; see assessment.json')
        report['passed'] = True
    except BaseException as error:
        report['error'] = repr(error)
        raise
    finally:
        save(output / 'result.json', report)
        if report['passed']:
            (output / 'pgderive-tests').unlink(missing_ok=True)
    print(json.dumps(report))


if __name__ == '__main__':
    def interrupted(_signal, _frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupted)
    main()
