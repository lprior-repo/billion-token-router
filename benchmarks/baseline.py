"""Linux runner. Each case gets its own process, scheduler, allocator and peak RSS."""

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import resource
import statistics
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / 'target/baseline/release/examples/baseline'
KIB = 1024
MIB = 1024 * KIB
EVENTS = ('cycles:u', 'instructions:u', 'cache-references:u', 'cache-misses:u',
          'branches:u', 'branch-misses:u')


def hardware():
    cpu = Path('/proc/cpuinfo').read_text().split('\n\n', 1)[0]
    model = next(line.split(':', 1)[1].strip() for line in cpu.splitlines() if 'model name' in line)
    caches = {}
    for cache in Path('/sys/devices/system/cpu').glob('cpu[0-9]*/cache/index*'):
        if (cache / 'level').read_text().strip() == '3':
            caches[(cache / 'shared_cpu_list').read_text().strip()] = (cache / 'size').read_text().strip()
    return dict(cpu=model, affinity=sorted(os.sched_getaffinity(0)), l3_by_cpu_set=caches,
                ram_kib=int(Path('/proc/meminfo').read_text().splitlines()[0].split()[1]),
                kernel=platform.release(), load_average=os.getloadavg())


def cases(matrix):
    # mode, bytes, timed requests, client limit, extra flags
    yield 'copy', 64*MIB, 16, 1, []
    sizes = [KIB, 64*KIB, MIB] if not matrix else [KIB, 16*KIB, 64*KIB, 256*KIB, MIB, 4*MIB, 16*MIB, 64*MIB]
    for size in sizes:
        count = min(8192, 128*MIB // size)
        for flags in ([], ['--stream']):
            yield 'core', size, count, 1, flags
    for clients in ([16] if not matrix else [16, 32, 64, 128, 256, 500]):
        yield 'core', 64*KIB, 4096, clients, ['--stream']
    yield 'http', 64*KIB, 256, 1, []
    yield 'http', 64*KIB, 256, 4, ['--stream']
    if matrix:
        yield 'http', 64*KIB, 16, 4, ['--cold', '--stream']
        yield 'http', 256*KIB, 24, 8, ['--stream', '--delay-ms', '250']


def measure(case, args):
    mode, size, count, clients, flags, *shapes = case
    shape = shapes[0] if shapes else os.environ.get('BASELINE_SHAPE', 'clean')
    cmd = [str(BINARY), '--mode', mode, '--bytes', str(size), '--requests', str(count),
           '--concurrency', str(clients), '--workers', str(args.workers), *flags]
    if args.perf:
        cmd = ['perf', 'stat', '-x', ';', '--no-big-num', '-e', ','.join(EVENTS), '--', *cmd]
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    env = {**os.environ, 'LC_ALL': 'C', 'BASELINE_SHAPE': shape,
           'BASELINE_RPS': str(args.rps if mode == 'http' else 0),
           'BASELINE_SETTLE_SECONDS': str(args.settle if mode == 'http' else 0)}
    run = subprocess.run(cmd, text=True, capture_output=True, timeout=80 + args.settle, env=env)
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    if run.returncode:
        sys.exit(f'{cmd}: {run.stderr}')
    result = json.loads(run.stdout)
    result['shape'] = shape
    result['process_cpu_ms'] = 1000 * ((after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime))
    result['major_faults'] = after.ru_majflt - before.ru_majflt
    result['context_switches'] = (after.ru_nvcsw - before.ru_nvcsw) + (after.ru_nivcsw - before.ru_nivcsw)
    if args.perf:
        counters = {}
        for line in run.stderr.splitlines():
            fields = line.split(';')
            if len(fields) > 2 and fields[2] in EVENTS:
                counters[fields[2]] = int(fields[0])
        if counters.keys() != set(EVENTS):
            sys.exit(f'Incomplete hardware counters: {run.stderr}')
        result['process_counters'] = counters
        result['process_cycles_per_op'] = counters['cycles:u'] / count
        result['process_ipc'] = counters['instructions:u'] / counters['cycles:u']
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--matrix', action='store_true', help='include large payloads, 500 core clients, cold HTTP and delayed SSE')
    parser.add_argument('--sweep', action='store_true', help='opt-in HTTP client sweep through 10000, 1 KiB bodies')
    parser.add_argument('--repeat', type=int, choices=range(1, 11), default=3)
    parser.add_argument('--workers', type=int, choices=range(1, 33), default=2)
    parser.add_argument('--perf', action='store_true', help='require Linux perf stat user counters (whole process, not timed region)')
    parser.add_argument('--output', type=Path, help='new JSON file; default stdout')
    parser.add_argument('--rps', type=int, default=0, help='HTTP scheduled arrivals/sec; 0 is closed loop')
    parser.add_argument('--settle', type=int, choices=range(31), default=0, help='HTTP post-drain seconds')
    parser.add_argument('--compare', type=Path, help='fail on throughput or p99 regression versus matching JSON')
    parser.add_argument('--tolerance', type=float, default=0.05)
    args = parser.parse_args()
    if args.output and args.output.exists():
        parser.error('choose a new output path')
    os.nice(10)
    if not 0 <= args.tolerance < 1:
        parser.error('tolerance must be in [0, 1)')
    metadata = dict(schema=2, started_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    settings={k: v for k, v in os.environ.items() if k in {
                        'BASELINE_SHAPE', 'BASELINE_ROUTER_CPUS', 'BASELINE_LOADGEN_CPUS',
                        'BASELINE_ROUTER_WORKERS', 'BASELINE_IDLE_POOL', 'BASELINE_TRANSPORT'}},
                    hardware=hardware(), binary_sha256=hashlib.sha256(BINARY.read_bytes()).hexdigest(),
                    rustc=subprocess.check_output(['rustc', '-V'], text=True).strip(),
                    base_commit=subprocess.check_output(['git', '-C', ROOT, 'rev-parse', 'HEAD'], text=True).strip(),
                    scope='One warmup. Scheduled HTTP latency includes backlog. Process counters include startup, warmup, validation, teardown, clients and synthetic server. Core bypasses network and pacing. Copy counts payload once.',
                    cases=[])
    sweep = (('http', KIB, max(clients, 128), clients, flags, shape)
             for clients in [1, 8, 32, 128, 500, 1000, 2500, 5000, 10000]
             for shape in ('clean', 'tools', 'surrogate')
             for flags in ([], ['--stream'], ['--cold'], ['--cold', '--stream']))
    for case in (sweep if args.sweep else cases(args.matrix)):
        runs = [measure(case, args) for _ in range(args.repeat)]
        median = statistics.median(run['ops_per_sec'] for run in runs)
        metadata['cases'].append(dict(median_ops_per_sec=median, runs=runs))
        print(f'{case}: {median:.1f} ops/s', file=sys.stderr, flush=True)
    data = json.dumps(metadata, indent=2, allow_nan=False) + '\n'
    if args.output:
        with args.output.open('x') as output:
            output.write(data)
    else:
        sys.stdout.write(data)
    if args.compare:
        compare(json.loads(args.compare.read_text()), metadata, args.tolerance)


def compare(previous, current, tolerance):
    if previous['schema'] != current['schema'] or previous['settings'] != current['settings']:
        sys.exit('incompatible benchmark settings')
    fields = ('mode', 'shape', 'bytes', 'requests', 'concurrency', 'workers', 'stream', 'cold',
              'delay_ms', 'scheduled_rps', 'settle_seconds')
    if len(previous['cases']) != len(current['cases']):
        sys.exit('incompatible benchmark matrix')
    failures = []
    for old, new in zip(previous['cases'], current['cases'], strict=True):
        if any(old['runs'][0][key] != new['runs'][0][key] for key in fields):
            sys.exit('incompatible benchmark workloads')
        def p99(case):
            return statistics.median(run['total_us']['p99'] for run in case['runs'])
        if (new['median_ops_per_sec'] < old['median_ops_per_sec'] * (1 - tolerance)
                or p99(new) > p99(old) * (1 + tolerance)):
            failures.append(tuple(new['runs'][0][key] for key in fields))
    if failures:
        sys.exit(f'regressions: {failures}')


if __name__ == '__main__':
    main()
