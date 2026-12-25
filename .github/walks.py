"""How often a range read walks the table for index entries of ended rows (B-931)."""
import argparse, importlib.util, pathlib, shutil, sys, time

parser = argparse.ArgumentParser()
parser.add_argument("binary")
parser.add_argument("crash")
parser.add_argument("folder", type=pathlib.Path)
o = parser.parse_args()
spec = importlib.util.spec_from_file_location("crash", o.crash)
sys.argv = [o.crash]
crash = importlib.util.module_from_spec(spec)
spec.loader.exec_module(crash)


class Options:
    binary, env, preload = str(pathlib.Path(o.binary).resolve()), [], None


failed = []
work = pathlib.Path("work").resolve()
work.mkdir(exist_ok=True)


def start(folder, name, role, old):
    server = object.__new__(crash.Server)
    server.options, server.folder, server.name, server.role, server.login = Options, folder, name, role, False
    server.log = work / f"{name}.log"
    server.http, server.grpc, server.wire, server.pg = crash.free_ports(4)
    server.process = server.token = None
    import os
    server.env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_", "RUST_LOG"))}
    server.env.update({"RUST_LOG": "info", "B931_TRACE": "1", **({"B931_OLD": "1"} if old else {})})
    at = time.monotonic()
    server.launch()
    line = server.wait_ready()
    line.socket.settimeout(400)
    print(f"   {name}: ready after {time.monotonic() - at:.2f} s", flush=True)
    return server, line


def ask(server, line, sql, params=None):
    at = server.log.stat().st_size
    began = time.monotonic()
    answer = line.run(sql, params)
    took = time.monotonic() - began
    with open(server.log, "rb") as log:
        log.seek(at)
        said = [text[5:] for text in log.read().decode(errors="replace").split("\n") if text.startswith("B931 ")]
    return answer, took, said


def measure(server, line, title):
    print(f"\n-- {title}", flush=True)
    answer, _, _ = ask(server, line, "SELECT COUNT(*), MIN(v), MAX(v) FROM item")
    print("   rows, least v, largest v:", answer.rows, answer.error or "", flush=True)
    top = int(answer.rows[0][2])
    sql = "SELECT id FROM item WHERE v >= $1 AND v < $2"
    total = {}
    for low, high in ((0, 40), (400, 440), (100, 600), (0, top + 1), (0, top + 1)):
        answer, took, said = ask(server, line, sql, [low, high])
        total[(low, high)] = sorted(row[0] for row in answer.rows)
        print(f"   v {low}..{high}: {len(answer.rows)} rows in {took * 1000:.1f} ms {answer.error or ''} | " + " | ".join(said), flush=True)
    answer, took, said = ask(server, line, sql + " LIMIT 20", [100, 600])
    print(f"   v 100..600 LIMIT 20: {len(answer.rows)} rows in {took * 1000:.1f} ms {answer.error or ''} | " + " | ".join(said), flush=True)
    return total


def copy(source, name):
    target = work / name
    shutil.rmtree(target, ignore_errors=True)
    shutil.copytree(source, target)
    return target


for base in sorted({path.parent for path in o.folder.rglob("primary") if path.is_dir()}):
    print(f"\n==== {base}", flush=True)
    answers = {}
    for old in (True, False):
        which = "before" if old else "after"
        try:
            primary, line = start(copy(base / "primary", "p"), "primary", ("--role", "primary"), old)
            answers[which] = measure(primary, line, f"primary, {which} the repair")
            replica, other = start(copy(base / "replica", "r"), "replica",
                                   ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{primary.grpc}"), old)
            time.sleep(5)
            answers[which + " replica"] = measure(replica, other, f"replica, {which} the repair")
            replica.end()
            print("\n  ", ask(primary, line, "VACUUM item")[0].tag, flush=True)
            for text in open(primary.log, errors="replace").read().split("\n"):
                if "VACUUM processed" in text:
                    print("  ", text[:400])
            answers[which + " vacuum"] = measure(primary, line, f"primary after VACUUM, {which} the repair")
            line.close()
            primary.end()
            primary, line = start(work / "p", "primary", ("--role", "primary"), old)
            measure(primary, line, f"primary after VACUUM and another start, {which} the repair")
            primary.end()
        except Exception as error:  # noqa: BLE001
            failed.append(1); print("   STOPPED:", type(error).__name__, str(error)[:1500], flush=True)
            for name in ("primary", "replica"):
                if name in locals() and locals()[name] is not None:
                    try:
                        locals()[name].end()
                    except Exception:  # noqa: BLE001
                        pass
    try:
        single, line = start(copy(base / "primary", "s"), "single", (), True)
        measure(single, line, "single server, before the repair")
        time.sleep(30)
        measure(single, line, "single server 30 s later, before the repair")
        single.end()
    except Exception as error:  # noqa: BLE001
        failed.append(1); print("   STOPPED:", type(error).__name__, str(error)[:1500], flush=True)
    same = ["before" + kind in answers and answers["before" + kind] == answers.get("after" + kind) for kind in ("", " replica", " vacuum")]
    print(f"\n   same rows before and after the repair (primary, replica, after VACUUM): {same}", flush=True)
    failed += [1] * (not all(same))
sys.exit(bool(failed))
