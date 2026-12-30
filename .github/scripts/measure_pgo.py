import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time


def cpu_stats():
    try:
        lines = Path('/sys/fs/cgroup/cpu.stat').read_text().splitlines()
        return {key: int(value) for key, value in (line.split() for line in lines)}
    except (OSError, ValueError):
        return {}


def log_disk(phase):
    try:
        free = shutil.disk_usage('.').free // (1024 * 1024)
        size = '0'
        if Path('target').is_dir():
            size = subprocess.check_output(['du', '-sm', 'target'], text=True,
                                           stderr=subprocess.DEVNULL, timeout=5).split()[0]
        print(f'{phase} disk sample (MiB) target {size}, filesystem free {free}', flush=True)
    except (OSError, subprocess.SubprocessError, IndexError):
        print(f'{phase} disk sample unavailable', flush=True)


def sample_disk(phase, done):
    while not done.wait(30):
        log_disk(phase)


def main():
    phase = 'Instrumented' if '--release' in sys.argv else 'Optimized'
    log_disk(phase)
    done = threading.Event()
    sampler = threading.Thread(target=sample_disk, args=(phase, done), daemon=True)
    sampler.start()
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
        status = cargo.wait()

    done.set()
    elapsed = time.monotonic() - start
    after = cpu_stats()
    sampler.join()
    log_disk(phase)
    if status:
        return status

    lines = [f'- {phase} build took {elapsed:.1f}s. Cargo artifacts reused {fresh}, built {built}.']
    if 'usage_usec' in before and 'usage_usec' in after:
        cpu_seconds = (after['usage_usec'] - before['usage_usec']) / 1_000_000
        lines.append(f'  Cgroup CPU time was {cpu_seconds:.1f}s.')
    if {'nr_throttled', 'nr_periods'} <= before.keys() & after.keys():
        throttled = after['nr_throttled'] - before['nr_throttled']
        periods = after['nr_periods'] - before['nr_periods']
        lines.append(f'  CPU throttling occurred in {throttled} of {periods} scheduling periods.')
    report = '\n'.join(lines)
    print(report)
    with open(os.environ['GITHUB_STEP_SUMMARY'], 'a', encoding='utf-8') as out:
        print(report, file=out)
    return 0


if __name__ == '__main__':
    sys.exit(main())
