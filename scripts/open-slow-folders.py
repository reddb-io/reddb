"""B-931: opens copies of kept primary folders with several versions and times the same range read.

open-slow-folders.py <folder with <name>/out.tgz> name=program [name=program ...]
"""
import collections, importlib.util, json, pathlib, shutil, subprocess, sys, tarfile, threading, time

spec = importlib.util.spec_from_file_location("crash", pathlib.Path(__file__).with_name("check-crash-safety.py"))
crash = importlib.util.module_from_spec(spec)
sys.modules["crash"] = crash
spec.loader.exec_module(crash)
Options = collections.namedtuple("Options", "binary env preload")
NARROW = "SELECT id FROM item WHERE v >= $1 AND v < $2"
READS = [
    ("index, 40 of 1000", NARROW, [480, 520]),
    ("BETWEEN", "SELECT id FROM item WHERE v BETWEEN $1 AND $2", [480, 519]),
    ("without the index", "SELECT id FROM item WHERE v + 0 >= $1 AND v + 0 < $2", [480, 520]),
    ("whole table", "SELECT id, v FROM item", None),
    ("index, 500 of 1000", NARROW, [250, 750]),
]


def stacks(pid):
    done = subprocess.run(["sudo", "-n", "timeout", "60", "gdb", "-p", str(pid), "-batch", "-nx", "-ex", "set pagination off",
                           "-ex", "thread apply all -q bt 45"], capture_output=True, text=True, errors="replace")
    threads = [t for t in done.stdout.split("\nThread ") if "query" in t or "scan" in t or "entit" in t]
    return "\n".join(t[:6000] for t in threads)[:12000] or done.stdout[-2000:] + done.stderr[-1500:]


def look(line, server, moment, sample=False):
    row, rows = {}, {}
    for name, sql, params in READS:
        timer, texts = None, []
        if sample and name == "index, 500 of 1000":
            timer = threading.Timer(1.5, lambda: texts.append(stacks(server.process.pid)))
            timer.start()
        began = time.monotonic()
        answer = line.run(sql, params, params is not None)
        row[name] = f"{(time.monotonic() - began) * 1000:.0f} ms" if not answer.error else answer.error[:80]
        rows[name] = len(answer.rows)
        if timer:
            timer.cancel()
            for _ in range(60):
                if texts or not timer.is_alive():
                    break
                time.sleep(1)
            for text in texts:
                print(f"---- stacks\n{text}\n----", flush=True)
    print(f"  {moment}: " + "; ".join(f"{name}: {row[name]} ({rows[name]} rows)" for name in row), flush=True)


def index_entries(line):
    answer = line.run("SELECT name, entries_indexed FROM red.indices WHERE collection = 'item'")
    print("  index entries:", answer.error or answer.rows, flush=True)


def one(source, name, binary, sample):
    folder = pathlib.Path("work").resolve()
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir()
    server = crash.Server(Options(str(pathlib.Path(binary).resolve()), [], None), folder / "db", folder, "server", ("--role", "primary"))
    shutil.copytree(source, server.folder, dirs_exist_ok=True)
    print(f"{name}:", flush=True)
    try:
        for moment in ("after the start", "after another start"):
            server.launch()
            server.wait_ready().close()
            line = crash.Pg(server.pg, timeout=400)
            index_entries(line)
            look(line, server, moment, sample and moment == "after the start")
            answer = line.run("VACUUM item")
            print("  VACUUM item:", answer.error or answer.tag, flush=True)
            index_entries(line)
            look(line, server, "after VACUUM")
            line.close()
            server.end()
    except (RuntimeError, crash.Lost) as error:
        print(f"  stopped: {str(error)[-500:]}", flush=True)
    finally:
        server.end()


if __name__ == "__main__":
    kept = pathlib.Path(sys.argv[1]).resolve()
    for packed in sorted(kept.glob("*/out.tgz")):
        out = packed.parent / "open"
        with tarfile.open(packed) as tar:
            tar.extractall(out, filter="data")
        for source in sorted(out.glob("run-*/db*/primary")):
            print(f"\n######## {packed.parent.name}, {source.parent.name}", flush=True)
            for pair in sys.argv[2:]:
                name, binary = pair.split("=", 1)
                one(source, name, binary, name != "v1.62.26")
        shutil.rmtree(out)
