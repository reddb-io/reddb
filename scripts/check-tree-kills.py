#!/usr/bin/env python3
"""Kill a server while clients change trees, start it again and look at every tree.

  check-tree-kills.py --binary path/to/red [--kills 100] [--seed n] [--transaction] [--replica]

Each client has its own graphs and knows the exact shape of each of its trees. After a kill:
  - a tree without a statement in progress has exactly the shape that was confirmed;
  - a tree with one has the shape before it or the shape after it. Everything else is counted by
    statement: the tree refuses every command, or it works with a shape that nobody asked for.
For a tree that refuses commands, it tries to get it back by deleting the rows that VALIDATE names,
and counts the confirmed nodes that this costs.
With --transaction each statement is between BEGIN and COMMIT. With --replica the rows of all graphs are
compared with those of a replica.
Nothing is built, and only servers started here are stopped.
"""
import argparse
import collections
import copy
import importlib.util
import json
import pathlib
import random
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

spec = importlib.util.spec_from_file_location("crash_safety", pathlib.Path(__file__).with_name("check-crash-safety.py"))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

CLIENTS, LIMIT, EDGE = 24, 5, "TREE_CHILD"


class Tree:
    """Labels are unique, so the shape is in labels: a new node has no known id without an answer."""

    def __init__(self, graph, name, root):
        self.graph, self.name, self.root = graph, name, root
        self.children = {root: []}      # label -> labels in their order
        self.ids = {}

    def shape(self):
        return {child: (parent, index) for parent, below in self.children.items() for index, child in enumerate(below)}

    def parent(self, node):
        return next(parent for parent, below in self.children.items() if node in below)

    def below(self, node):
        found = [node]
        for one in found:
            found.extend(self.children[one])
        return found

    def put(self, node, parent, first):
        self.children[parent].insert(0 if first else len(self.children[parent]), node)


class State:
    def __init__(self, number):
        self.c, self.serial, self.trees, self.graph = number, 0, [], None

    def next(self, what):
        self.serial += 1
        return f"{what}{self.c}x{self.serial}"


class Client(threading.Thread):
    KINDS = {"INSERT": 40, "DELETE": 20, "MOVE": 25, "REBALANCE": 8, "CREATE": 6, "DROP": 12}

    def __init__(self, state, port, seed, stop, transaction):
        super().__init__(daemon=True)
        self.s, self.port, self.stop, self.rng, self.transaction = state, port, stop, random.Random(seed), transaction
        self.doubt, self.done, self.refused, self.faults = None, collections.Counter(), collections.Counter(), []

    def run(self):
        try:
            self.line = base.Pg(self.port)
            if not self.s.graph:
                name = self.s.next("g")
                base.must(self.line, f"CREATE GRAPH {name}")
                self.s.graph = name
            while not self.stop.is_set():
                self.step()
        except base.Lost:
            pass
        except Exception as error:      # noqa: BLE001 - a fault of this program must be seen
            # A setup statement without an answer: the next round takes another graph.
            if "no answer to" not in str(error):
                self.faults.append(f"{type(error).__name__}: {error}")

    def send(self, kind, sql, before, after):
        """`before` and `after` are trees; None is a tree that isn't there."""
        self.doubt = {"kind": kind, "sql": sql, "before": before, "after": after}
        if self.transaction:
            answer = self.line.run("BEGIN")
            if not answer.error:
                answer = self.line.run(sql)
                end = self.line.run("ROLLBACK" if answer.error else "COMMIT")
                if end.error:
                    answer = end
        else:
            answer = self.line.run(sql)
        self.doubt = None
        if answer.error:
            self.refused[f"{kind}: {answer.error[:200]}"] += 1
            return None
        self.done[kind] += 1
        self.s.trees = [tree for tree in self.s.trees if tree is not before] + ([after] if after else [])
        return answer.rows

    def step(self):
        rng, trees = self.rng, self.s.trees
        kind = rng.choices(list(self.KINDS), list(self.KINDS.values()))[0]
        if not trees or (kind == "CREATE" and len(trees) < 3):
            tree = Tree(self.s.graph, self.s.next("t"), self.s.next("root"))
            # The answer to CREATE has no rows here.
            if self.send("CREATE", f"CREATE TREE {tree.name} IN {tree.graph} ROOT LABEL '{tree.root}' MAX_CHILDREN {LIMIT}", None, tree) is not None:
                tree.ids[tree.root] = int(base.must(self.line, f"SELECT rid FROM {tree.graph} WHERE label = '{tree.root}'")[0][0])
            return
        old = rng.choice(trees)
        tree, where, nodes = copy.deepcopy(old), f"{old.graph}.{old.name}", list(old.shape())
        if kind == "DROP" and len(trees) > 1:
            self.send(kind, f"DROP TREE {old.name} IN {old.graph}", old, None)
        elif kind == "REBALANCE" and len(nodes) > 2:
            plan = self.line.run(f"TREE REBALANCE {where} DRY RUN")
            if plan.error:
                self.refused[f"DRY RUN: {plan.error[:200]}"] += 1
                return
            names = {number: label for label, number in tree.ids.items()}
            tree.children = {label: [] for label in tree.children}
            for row in sorted(plan.rows, key=lambda row: int(row[4])):
                tree.children[names[int(row[2])]].append(names[int(row[0])])
            self.send(kind, f"TREE REBALANCE {where}", old, tree)
        elif kind == "DELETE" and len(nodes) > 6:
            node = rng.choice(nodes)
            gone = tree.below(node)
            tree.children[tree.parent(node)].remove(node)
            for one in gone:
                del tree.children[one], tree.ids[one]
            self.send(kind, f"TREE DELETE {where} NODE {old.ids[node]}", old, tree)
        elif kind == "MOVE" and len(nodes) > 3:
            node, first = rng.choice(nodes), rng.random() < 0.5
            parent, own = tree.parent(node), set(tree.below(node))
            free = [one for one in tree.children if one not in own and (one == parent or len(tree.children[one]) < LIMIT)]
            to = rng.choice(free)
            tree.children[parent].remove(node)
            tree.put(node, to, first)
            self.send(kind, f"TREE MOVE {where} NODE {old.ids[node]} TO PARENT {old.ids[to]} POSITION {'FIRST' if first else 'LAST'}", old, tree)
        elif len(nodes) < 40:
            label, first = self.s.next("n"), rng.random() < 0.5
            to = rng.choice([one for one, below in tree.children.items() if len(below) < LIMIT])
            tree.children[label] = []
            tree.put(label, to, first)
            rows = self.send("INSERT", f"TREE INSERT INTO {where} PARENT {old.ids[to]} LABEL '{label}' POSITION {'FIRST' if first else 'LAST'}", old, tree)
            if rows:
                tree.ids[label] = int(rows[0][2])


class Main:
    def __init__(self, options):
        self.o, self.rng, self.round, self.kills = options, random.Random(options.seed), 0, 0
        self.problems, self.done, self.refused = [], collections.Counter(), collections.Counter()
        self.after = collections.defaultdict(collections.Counter)      # statement -> what the kill left
        self.codes = collections.defaultdict(collections.Counter)
        self.repair = collections.defaultdict(collections.Counter)
        self.work = pathlib.Path(options.dir).resolve() / f"run-trees-{options.seed}"
        self.work.mkdir(parents=True)

    def problem(self, kind, text):
        self.problems.append({"kind": kind, "round": self.round, "text": text})
        if sum(p["kind"] == kind for p in self.problems) <= 8:
            print(f"!! round {self.round}: {kind}: {text[:900]}", flush=True)

    @staticmethod
    def rows(line, graph):
        """(id -> label of the nodes, number of tree edges)"""
        rows = base.must(line, f"SELECT rid, label, from_rid, to_rid FROM {graph}")
        return {int(row[0]): row[1] for row in rows if row[1] != EDGE}, sum(row[1] == EDGE for row in rows)

    @staticmethod
    def look(line, tree, labels):
        """(error, shape in labels)"""
        plan = line.run(f"TREE REBALANCE {tree.graph}.{tree.name} DRY RUN")
        if plan.error:
            return plan.error, None
        return None, {labels.get(int(row[0]), row[0]): (labels.get(int(row[1]), row[1]), int(row[3])) for row in plan.rows}

    def settle(self, line, client):
        """True if the graph of this client can be used again."""
        state, doubt, clean = client.s, client.doubt, True
        if not state.graph:
            return False
        labels, edges = self.rows(line, state.graph)
        ids = {label: number for number, label in labels.items()}
        for tree in state.trees:
            if doubt and tree is doubt["before"]:
                continue
            error, shape = self.look(line, tree, labels)
            if error or shape != tree.shape():
                clean = False
                self.problem("confirmed tree differs", f"{tree.graph}.{tree.name}: {error or self.difference(tree.shape(), shape)}; in progress: {doubt and doubt['sql']}")
        if doubt:
            clean = self.settle_doubt(line, client, labels) and clean
        if clean:
            for tree in state.trees:
                tree.ids = {label: ids[label] for label in tree.children}
            want = {label for tree in state.trees for label in tree.children}
            if set(ids) != want or edges != len(want) - len(state.trees):
                clean = False
                kind = doubt["kind"] if doubt else "nothing"
                self.after[kind]["rows left behind"] += 1
                self.problem("rows left behind", f"after {kind} in {state.graph}: nodes {sorted(set(ids) ^ want)[:6]}, {edges} edges for {len(want)} nodes in {len(state.trees)} trees")
        return clean

    def settle_doubt(self, line, client, labels):
        state, doubt = client.s, client.doubt
        kind, before, after = doubt["kind"], doubt["before"], doubt["after"]
        error, shape = self.look(line, before or after, labels)
        others = [tree for tree in state.trees if tree is not before]
        if error and "not found" in error:
            if before and after:
                self.after[kind]["the tree is gone"] += 1
                self.problem("tree gone", f"{doubt['sql']}: {error}")
                return False
            self.after[kind]["as before" if kind == "CREATE" else "as after"] += 1
            state.trees = others
            return True
        if error:
            self.after[kind]["REFUSES EVERY COMMAND"] += 1
            self.problem("tree unusable", f"{doubt['sql']}: {error}")
            self.try_repair(line, kind, before or after, before, after)
            return False
        if before and shape == before.shape():
            self.after[kind]["as before"] += 1
            state.trees = others + [before]
            return True
        if after and shape == after.shape():
            self.after[kind]["as after"] += 1
            state.trees = others + [after]
            return True
        want = (after or before).shape()
        parents = {node: place[0] for node, place in shape.items()}
        same = any(tree and parents == {node: place[0] for node, place in tree.shape().items()} for tree in (before, after))
        self.after[kind]["works, children in another order" if same else "works, nodes missing or at another parent"] += 1
        self.problem("children in another order" if same else "shape that nobody asked for", f"{doubt['sql']}: {self.difference(want, shape)}")
        return False

    @staticmethod
    def difference(want, have):
        nodes = [node for node in sorted(set(want) | set(have)) if want.get(node) != have.get(node)]
        return f"{len(nodes)} of {len(want)} differ: " + ", ".join(f"{node} {want.get(node)} is {have.get(node)}" for node in nodes[:6])

    def try_repair(self, line, kind, tree, before, after):
        """What a user could do: delete the rows that VALIDATE names, until the tree works again."""
        where = f"{tree.graph}.{tree.name}"
        for attempt in range(12):
            found = line.run(f"TREE VALIDATE {where}")
            if found.error:
                self.repair[kind][f"VALIDATE: {found.error[:80]}"] += 1
                break
            if not attempt:
                self.codes[kind].update({row[1] for row in found.rows})
            bad = {row[3] for row in found.rows if row[1] in ("missing_parent", "missing_parent_node", "missing_child_node")}
            if not bad:
                break
            for number in bad:
                answer = line.run(f"DELETE FROM {tree.graph} WHERE rid = {number}")
                if answer.error:
                    self.repair[kind][f"DELETE: {answer.error[:80]}"] += 1
        labels, _ = self.rows(line, tree.graph)
        error, _ = self.look(line, tree, labels)
        if error:
            self.repair[kind]["still refuses commands"] += 1
            answer = line.run(f"DROP TREE {tree.name} IN {tree.graph}")
            self.repair[kind]["DROP TREE refused" if answer.error else "DROP TREE works"] += 1
            return
        self.repair[kind]["works after deleting rows by hand"] += 1
        # Nodes that are in the tree before and after the statement must not be lost by it.
        both = set(before.children if before else ()) & set(after.children if after else ())
        self.repair[kind]["confirmed nodes lost by that"] += len(both - set(labels.values()))

    @staticmethod
    def stacks(server):
        """Where each thread of a server that hangs is, beside its log."""
        if not shutil.which("gdb"):
            subprocess.run("sudo apt-get update -q && sudo apt-get install -yq gdb", shell=True, stdout=subprocess.DEVNULL)
        for number in range(2):
            with open(server.log.with_name(f"{server.name}-stacks{number}.txt"), "w") as file:
                # The runner's debug files belong to another libc and break every stack that waits in it.
                subprocess.run(["sudo", "gdb", "-iex", "set debug-file-directory /nowhere", "-iex", "set debuginfod enabled off",
                                "-iex", "set auto-load safe-path /", "-p", str(server.process.pid), "-batch", "-ex", "set pagination off",
                                "-ex", "thread apply all bt 60", "-ex", "thread apply all info registers rip rax rdi rsi rdx r10"],
                               stdout=file, stderr=subprocess.STDOUT, timeout=300)
                # Threads that wait for a lock can't be unwound. The return addresses in their stack name the callers.
                words = subprocess.run(["sudo", "gdb", "-iex", "set debug-file-directory /nowhere", "-iex", "set debuginfod enabled off",
                                        "-iex", "set auto-load safe-path /", "-p", str(server.process.pid), "-batch", "-ex", "set pagination off",
                                        "-ex", "set print asm-demangle on", "-ex", "set max-value-size unlimited",
                                        *(part for thread in range(1, 41) for part in ("-ex", f"thread apply {thread} -s x/3000ga $rsp"))],
                                       capture_output=True, text=True, errors="replace", timeout=600).stdout
                kept = [line for line in words.splitlines() if line.startswith("Thread ") or "reddb" in line or "parking_lot" in line]
                print("RETURN ADDRESSES", *kept, sep=chr(10), file=file)
            time.sleep(3)

    @staticmethod
    def health(servers):
        """What each server says about itself while the replica doesn't follow."""
        for server in servers:
            for path in ("/health", "/health/live", "/health/ready", "/ready", "/ready/query", "/replication/status"):
                started = time.monotonic()
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{server.http}{path}", timeout=15) as reply:
                        status, text = reply.status, reply.read()
                except urllib.error.HTTPError as error:
                    status, text = error.code, error.read()
                except OSError as error:
                    status, text = "no answer", str(error).encode()
                print(f"STANDS STILL {server.name} {path} {status} {time.monotonic() - started:.1f} s {text.decode(errors='replace')[:1500]}", flush=True)

    def follow(self, line, replica, states, primary):
        self.marker += 1
        base.must(line, f"INSERT INTO marker (id) VALUES ({self.marker})")
        started = time.monotonic()
        while True:
            there = None
            try:
                there = base.Pg(replica.pg)
                if there.run(f"SELECT id FROM marker WHERE id = {self.marker}").rows:
                    break
            except base.Lost:
                pass
            if there:
                there.close()
            if time.monotonic() - started > 120:
                self.health((replica, primary))
                self.stacks(replica)
                raise RuntimeError(f"the replica doesn't follow any more: {replica.tail()}")
            time.sleep(0.05)
        for state, doubt in states:
            graph = state.graph
            if not graph:
                continue
            for attempt in range(3):
                one, two = (sorted(map(str, base.must(x, f"SELECT rid, label, from_rid, to_rid FROM {graph}"))) for x in (line, there))
                if one == two:
                    break
                time.sleep(0.5)
            if one != two:
                kind = doubt["kind"] if doubt else "nothing"
                self.after[kind]["replica has other rows"] += 1
                here = [row for row in one if row not in two]
                other = [row for row in two if row not in one]
                self.problem("replica differs", f"{graph}, in progress: {doubt and doubt['sql']}: only on the primary {here[:3]}, only on the replica {other[:3]}")
                state.graph, state.trees = None, []
        there.close()

    def database(self, number, kills):
        o, folder, logs = self.o, self.work / f"db{number}", self.work / f"logs{number}"
        logs.mkdir()
        server = base.Server(o, folder / "primary", logs, "primary", ("--role", "primary") if o.replica else ())
        replica = base.Server(o, folder / "replica", logs, "replica", ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{server.grpc}")) if o.replica else None
        states, before, self.marker = [State(c) for c in range(CLIENTS)], len(self.problems), 0
        try:
            server.launch()
            line = server.wait_ready()
            base.must(line, "CREATE TABLE marker (id INTEGER PRIMARY KEY)")
            line.close()
            if replica:
                replica.launch()
                replica.wait_ready().close()
            for _ in range(kills):
                self.round += 1
                stop, seconds = threading.Event(), self.rng.uniform(0.5, 2.5)
                clients = [Client(state, server.pg, f"{o.seed}/{self.round}/{state.c}", stop, o.transaction) for state in states]
                for client in clients:
                    client.start()
                time.sleep(seconds)
                if self.rng.random() < 0.3:
                    threading.Thread(target=self.checkpoint, args=(server.http,), daemon=True).start()
                    time.sleep(self.rng.uniform(0, 0.2))
                if server.process.poll() is not None:
                    self.problem("ended by itself", server.tail())
                server.end()
                self.kills += 1
                stop.set()
                for client in clients:
                    client.join(90)
                    self.done.update(client.done)
                    self.refused.update(client.refused)
                    for fault in client.faults:
                        self.problem("harness", fault)
                server.launch()
                line = server.wait_ready()
                in_progress = [(client.s, client.doubt) for client in clients]
                if replica:
                    self.follow(line, replica, in_progress, server)
                for client in clients:
                    if client.s.graph and not self.settle(line, client):
                        client.s.graph, client.s.trees = None, []
                line.close()
                print(f"round {self.round}: {seconds:.1f} s, {sum(sum(c.done.values()) for c in clients)} confirmed, "
                      f"{sum(1 for c in clients if c.doubt)} without an answer, {len(self.problems)} problems", flush=True)
        except (RuntimeError, base.Lost) as error:
            self.problem("stopped", str(error))
        finally:
            for one in (server, replica):
                if one:
                    one.end(signal.SIGKILL)
            if len(self.problems) == before or number > 1:
                shutil.rmtree(folder, ignore_errors=True)

    @staticmethod
    def checkpoint(port):
        try:
            base.Http(port).post("/checkpoint", {})
        except base.Lost:
            pass

    def run(self):
        o, number, started = self.o, 0, time.monotonic()
        print(f"seed {o.seed}, {o.kills} kills, {CLIENTS} clients, transaction: {o.transaction}, replica: {o.replica}", flush=True)
        while self.kills < o.kills and number < o.kills:
            self.database(number, min(10, o.kills - self.kills))
            number += 1
            if any(p["kind"] == "stopped" for p in self.problems) and number >= 3:
                break
        never = [kind for kind in Client.KINDS if not self.done[kind]]
        if never:
            self.problem("never confirmed", f"{never}, so this run says nothing about them")
        result = {"seed": o.seed, "kills": self.kills, "transaction": o.transaction, "minutes": round((time.monotonic() - started) / 60, 1),
                  "confirmed": dict(self.done), "refused": dict(self.refused.most_common(20)),
                  "statement in progress at a kill": {kind: dict(found.most_common()) for kind, found in sorted(self.after.items())},
                  "first VALIDATE of an unusable tree": {kind: dict(found.most_common()) for kind, found in sorted(self.codes.items())},
                  "repair by hand": {kind: dict(found.most_common()) for kind, found in sorted(self.repair.items())},
                  "problems": dict(collections.Counter(p["kind"] for p in self.problems))}
        print(json.dumps(result, indent=1, ensure_ascii=False))
        (self.work / "result.json").write_text(json.dumps({**result, "all problems": self.problems}, indent=1, ensure_ascii=False), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--kills", type=int, default=100)
    parser.add_argument("--seed", type=int, default=random.SystemRandom().randrange(1 << 31))
    parser.add_argument("--dir", default="crash-safety")
    parser.add_argument("--env", action="append", default=[], help="NAME=value for the server")
    parser.add_argument("--transaction", action="store_true", help="each statement between BEGIN and COMMIT")
    parser.add_argument("--replica", action="store_true", help="compare the rows with a replica")
    options = parser.parse_args()
    options.preload, options.binary = None, str(pathlib.Path(options.binary).resolve())
    check = Main(options)
    check.run()
    sys.exit(1 if check.problems else 0)


if __name__ == "__main__":
    main()
