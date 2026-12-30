import json
import os
from pathlib import Path
import subprocess
import sys
import time


def cpu_stats():
    try:
        lines = Path('/sys/fs/cgroup/cpu.stat').read_text().splitlines()
        return {key: int(value) for key, value in (line.split() for line in lines)}
    except (OSError, ValueError):
        return {}


def main():
    before = cpu_stats()
    start = time.monotonic()
    fresh = built = 0
    with subprocess.Popen([*sys.argv[1:], '--message-format=json-render-diagnostics'],
                          stdout=subprocess.PIPE, text=True, encoding='utf-8') as cargo:
        for line in cargo.stdout:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                print(line, end='')
                continue
            if isinstance(event, dict) and event.get('reason') == 'compiler-artifact':
                if event['fresh']:
                    fresh += 1
                else:
                    built += 1
        if cargo.wait():
            return cargo.returncode

    elapsed = time.monotonic() - start
    after = cpu_stats()
    phase = 'Instrumented' if '--release' in sys.argv else 'Optimized'
    with open(os.environ['GITHUB_STEP_SUMMARY'], 'a', encoding='utf-8') as out:
        print(f'- {phase} build took {elapsed:.1f}s. Cargo artifacts reused {fresh}, built {built}.', file=out)
        if 'usage_usec' in before and 'usage_usec' in after:
            cpu_seconds = (after['usage_usec'] - before['usage_usec']) / 1_000_000
            print(f'  Cgroup CPU time was {cpu_seconds:.1f}s.', file=out)
        if {'nr_throttled', 'nr_periods'} <= before.keys() & after.keys():
            throttled = after['nr_throttled'] - before['nr_throttled']
            periods = after['nr_periods'] - before['nr_periods']
            print(f'  CPU throttling occurred in {throttled} of {periods} scheduling periods.', file=out)
    return 0


if __name__ == '__main__':
    sys.exit(main())
