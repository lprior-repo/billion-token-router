"""Build and compare isolated Zen 5 example variants; never replace the service binary."""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / 'target/baseline'
STOCK = TARGET / 'release/examples/baseline'


def run(*cmd, **kw):
    return subprocess.run(cmd, cwd=ROOT, check=True, text=True, **kw)


def build(work, stage, host, *flags):
    dest = work / stage
    env = dict(os.environ, RUSTFLAGS=' '.join(('-Ctarget-cpu=znver5', *flags)))
    env.pop('CARGO_ENCODED_RUSTFLAGS', None)
    run('cargo', 'build', '--release', '--example', 'baseline', '--locked', '--offline',
        '--target', host, '--target-dir', dest, '--features', 'avx512', '-j2', env=env)
    return dest / host / 'release/examples/baseline'


def measure(binary, args, env=None):
    result = run(binary, *args, capture_output=True, timeout=80, env=env)
    return json.loads(result.stdout)['ops_per_sec']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--smoke', action='store_true', help='short training and one comparison per variant')
    parser.add_argument('--stock-only', action='store_true', help='exercise the comparison driver without recompiling')
    parser.add_argument('--resume-bolt', type=Path, help='reuse completed native and PGO builds from this run directory')
    opts = parser.parse_args()
    os.nice(10)
    if not STOCK.is_file():
        parser.error('run make baseline-build first')
    host = next(line[6:] for line in run('rustc', '-vV', capture_output=True).stdout.splitlines() if line.startswith('host: '))
    sysroot = Path(run('rustc', '--print', 'sysroot', capture_output=True).stdout.strip())
    profdata = sysroot / 'lib/rustlib' / host / 'bin/llvm-profdata'
    cases = [['--mode', mode, '--requests', str(n), '--concurrency', '4', *flags]
             for mode, n in [('core', 64 if opts.smoke else 4096), ('http', 8 if opts.smoke else 256)]
             for flags in ([], ['--stream'])]
    variants = {'stock': STOCK}
    if not opts.stock_only:
        if opts.resume_bolt:
            work = opts.resume_bolt.resolve()
            if work.parent != TARGET or not work.name.startswith('codegen-'):
                parser.error('expected a codegen-* directory under target/baseline')
            variants['native'] = work / 'native' / host / 'release/examples/baseline'
            pgo = work / 'pgo' / host / 'release/examples/baseline'
        else:
            work = Path(tempfile.mkdtemp(prefix='codegen-', dir=TARGET))
            raw = work / 'raw'
            raw.mkdir()
            variants['native'] = build(work, 'native', host)
            training = build(work, 'train', host, f'-Cprofile-generate={raw}')
            for case in cases:
                measure(training, case, dict(os.environ, LLVM_PROFILE_FILE=str(raw / '%m-%p.profraw')))
            merged = work / 'merged.profdata'
            run(profdata, 'merge', '-o', merged, raw)
            pgo = build(work, 'pgo', host, f'-Cprofile-use={merged}', '-Clink-arg=-Wl,--emit-relocs')
        variants['pgo'] = pgo
        # Branch samples must come from this exact linked PGO binary, not stock.
        trace, data, bolt = (work / name for name in ('branch.perf', 'bolt.fdata', 'baseline.bolt'))
        run('perf', 'record', '-e', 'cycles:u', '-j', 'any,u', '-F', '4000', '-o', trace,
            '--', pgo, '--mode', 'http', '--stream', '--requests', '256' if opts.smoke else '4096',
            '--concurrency', '16', stdout=subprocess.DEVNULL, timeout=80)
        run('perf2bolt', pgo, '-p', trace, '-o', data, stdout=subprocess.DEVNULL)
        if not data.stat().st_size:
            raise RuntimeError('empty BOLT profile')
        run('llvm-bolt', pgo, f'--data={data}', '--reorder-blocks=ext-tsp', '--reorder-functions=hfsort+',
            '--split-functions', '--split-all-cold', '-o', bolt, stdout=subprocess.DEVNULL)
        variants['bolt'] = bolt
    for case in cases:
        rates = {key: [] for key in variants}
        for i in range(1 if opts.smoke else 6):
            for key in (reversed(variants) if i % 2 else variants):
                rates[key].append(measure(variants[key], case))
        print(json.dumps({'case': case, 'median_ops_per_sec': {k: statistics.median(v) for k, v in rates.items()}}))


if __name__ == '__main__':
    main()
