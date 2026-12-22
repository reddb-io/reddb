#!/usr/bin/env python3
"""Examples and docs that run RedDB without auth must publish only loopback ports.

A port published without an address, such as `-p 5050:5050`, listens on every
network interface. With `REDDB_NO_AUTH=true`, `--no-auth` or `--dev`, that gives
the whole network full access. This checks tracked Compose files, Kubernetes
manifests and `docker run` commands, including the ones inside docs.

    python -m unittest discover -s scripts -p test_no_auth_ports.py -v
"""

import html
import re
import shlex
import subprocess
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
NO_AUTH_FLAGS = {"--no-auth", "--dev"}
NO_AUTH_ENV = re.compile(r"(?:-e|--env=)?REDDB_NO_AUTH=(?:true|1|yes|on)", re.IGNORECASE)
LOOPBACK = re.compile(r"127\.\d+\.\d+\.\d+:|\[::1\]:")
RUN = re.compile(
    r"\b(?:docker|podman)\s+(?:container\s+)?(?:run|create)\s.*?(?=&&|\|\||[;|]|$)", re.MULTILINE)
FENCE = re.compile(r"^[ >]*```ya?ml[^\n]*\n(.*?)^[ >]*```", re.MULTILINE | re.DOTALL)


def tokens(command):
    if isinstance(command, list):
        return [str(part) for part in command]
    try:
        return shlex.split(command or "")
    except ValueError:  # Prose or a snippet with an unbalanced quote.
        return (command or "").replace('"', "").replace("'", "").split()


def is_no_auth(words):
    return any(word in NO_AUTH_FLAGS or NO_AUTH_ENV.fullmatch(word) for word in words)


def environment(entries):
    """Compose `environment` as KEY=value words, from its list or mapping form."""
    if isinstance(entries, dict):
        return [f"{key}={value}" for key, value in entries.items()]
    return [str(entry) for entry in entries or []]


def compose_problems(document):
    for name, service in (document.get("services") or {}).items():
        service = service or {}
        words = environment(service.get("environment"))
        words += tokens(service.get("command")) + tokens(service.get("entrypoint"))
        if not is_no_auth(words):
            continue
        if service.get("network_mode") == "host":
            yield f"service {name} uses host networking"
        for port in service.get("ports") or []:
            if isinstance(port, dict):
                port = f"{port.get('host_ip', '')}:{port.get('published', '')}:{port.get('target')}"
            if not LOOPBACK.match(str(port)):
                yield f"service {name} publishes {port}"


def walk(node):
    yield node
    children = node.values() if isinstance(node, dict) else node if isinstance(node, list) else ()
    for child in children:
        yield from walk(child)


def kubernetes_problems(documents):
    nodes = [node for document in documents for node in walk(document) if isinstance(node, dict)]
    words = [f"REDDB_NO_AUTH={node['REDDB_NO_AUTH']}" for node in nodes if "REDDB_NO_AUTH" in node]
    for node in nodes:
        if node.get("name") == "REDDB_NO_AUTH":
            words.append(f"REDDB_NO_AUTH={node.get('value')}")
        for key in ("command", "args"):
            if isinstance(node.get(key), list):
                words += tokens(node[key])
    if not is_no_auth(words):
        return
    for node in nodes:
        if node.get("kind") == "Ingress" or node.get("type") in ("NodePort", "LoadBalancer"):
            yield f"exposes the cluster through {node.get('type') or 'an Ingress'}"
        if node.get("hostPort") or node.get("hostNetwork"):
            yield "exposes a port on the Kubernetes node"


def yaml_problems(text):
    documents = [doc for doc in yaml.safe_load_all(text) if isinstance(doc, dict)]
    for document in documents:
        if isinstance(document.get("services"), dict):
            yield from compose_problems(document)
    if any("apiVersion" in document for document in documents):
        yield from kubernetes_problems(documents)


def command_problems(text):
    text = re.sub(r"^[ \t]*[#>][#> \t]*", "", text, flags=re.MULTILINE)  # Comments and quotes.
    text = re.sub(r"\\\r?\n[ \t]*", " ", text)
    for match in RUN.finditer(re.sub(r"</?code>|</?pre>", "\n", text).replace("`", "\n")):
        words = tokens(match[0])
        if not is_no_auth(words):
            continue
        for index, word in enumerate(words):
            option, _, value = word.partition("=")
            if option in ("-p", "--publish", "--network", "--net") and not value:
                value = words[index + 1] if index + 1 < len(words) else ""
            elif re.match(r"-p[\d\[]", word):
                option, value = "-p", word[2:]
            if option in ("-p", "--publish") and not LOOPBACK.match(value):
                yield f"`docker run` publishes {value}"
            elif option in ("--network", "--net") and value == "host":
                yield "`docker run` uses host networking"
            elif option in ("-P", "--publish-all"):
                yield "`docker run` publishes every port"


def file_problems(name, text):
    if name.endswith((".yml", ".yaml")):
        if not re.match(r"charts/[^/]+/templates/", name):  # Go templates are not YAML.
            try:
                yield from yaml_problems(text)
            except yaml.YAMLError as error:
                if "REDDB_NO_AUTH" in text or "--no-auth" in text:
                    yield f"cannot be parsed: {error}"
    else:
        for block in FENCE.findall(text):
            try:
                yield from yaml_problems(re.sub(r"^> ?", "", block, flags=re.MULTILINE))
            except yaml.YAMLError:
                pass  # Docs may show fragments.
    yield from command_problems(html.unescape(text) if name.endswith(".html") else text)


class NoAuthPorts(unittest.TestCase):
    def assert_problems(self, name, text, count):
        problems = list(file_problems(name, text))
        self.assertEqual(len(problems), count, problems)

    def test_repository(self):
        names = subprocess.run(
            ["git", "ls-files", "-z", "*.md", "*.html", "*.yml", "*.yaml", "*.sh"],
            cwd=ROOT, check=True, capture_output=True, encoding="utf-8").stdout.split("\0")
        names = [name for name in names if name and (ROOT / name).is_file()]
        self.assertIn("examples/docker-compose.cluster.yml", names)
        problems = [f"{name}: {problem}" for name in names
                    for problem in file_problems(name, (ROOT / name).read_text(encoding="utf-8"))]
        self.assertEqual(problems, [], "\nPublish these on 127.0.0.1, or turn auth on.")

    def test_compose(self):
        template = "services:\n  db:\n    {}\n    ports: [{}]\n"
        no_auth = ('environment: {REDDB_NO_AUTH: "true"}', "environment: {REDDB_NO_AUTH: true}",
                   "environment: [REDDB_NO_AUTH=1]", "command: server --no-auth", "command: [server, --dev]")
        exposed = ('"5050:5050"', '"0.0.0.0:5050:5050"', '"5050"', "5050", '"[::]:5050:5050"',
                   "{target: 5050, published: 5050}")
        private = ('"127.0.0.1:5050:5050"', '"[::1]:5050:5050"',
                   "{target: 5050, published: 5050, host_ip: 127.0.0.1}")
        for setting in no_auth:
            for port in exposed:
                with self.subTest(setting=setting, port=port):
                    self.assert_problems("a.yml", template.format(setting, port), 1)
            for port in private:
                with self.subTest(setting=setting, port=port):
                    self.assert_problems("a.yml", template.format(setting, port), 0)
        for setting in ('environment: {REDDB_NO_AUTH: "false"}', "command: server"):
            self.assert_problems("a.yml", template.format(setting, exposed[0]), 0)
        self.assert_problems("a.yml", "services: {db: {command: server --dev, network_mode: host}}", 1)

    def test_compose_shared_environment(self):
        text = ('x-env: &env {REDDB_NO_AUTH: "true"}\nservices:\n'
                '  a: {environment: {<<: *env, A: b}, ports: ["5050:5050"]}\n'
                '  b: {environment: *env, ports: ["127.0.0.1:5051:5050"]}\n')
        self.assert_problems("a.yml", text, 1)
        self.assert_problems("a.md", f"Text\n```yaml\n{text}```\n", 1)

    def test_docker_run(self):
        for options, count in (
            ("-e REDDB_NO_AUTH=true -p 5050:5050 -p 5000:5000 reddb", 2),
            ('--env "REDDB_NO_AUTH=true" --publish=5050:5050 reddb', 1),
            ("-p5050:5050 reddb server --dev", 1),
            ("-P reddb server --no-auth", 1),
            ("--network host reddb server --no-auth", 1),
            ("--net=host reddb server --no-auth", 1),
            ("-p 0.0.0.0:5050:5050 reddb server --no-auth", 1),
            ("-p 127.0.0.1:5050:5050 reddb server --no-auth", 0),
            ("--network none reddb server --no-auth", 0),
            ("-p 5050:5050 reddb", 0),
            ("-p 5050:5050 reddb && red server --no-auth", 0),
        ):
            with self.subTest(options=options):
                self.assert_problems("a.md", f"```bash\ndocker run --rm {options}\n```\n", count)
                self.assert_problems("a.html", f"<pre><code>docker run {options}</code></pre>", count)
                wrapped = options.replace(" ", " \\\n  ")
                self.assert_problems("a.sh", f"docker run {wrapped}\n", count)
                self.assert_problems("a.yml", "# docker run " + wrapped.replace("\n", "\n#"), count)

    def test_kubernetes(self):
        pod = 'apiVersion: v1\nkind: Pod\nspec: {{containers: [{{name: a, {}}}]}}\n---\n'
        service = "apiVersion: v1\nkind: Service\nspec: {{type: {}}}\n"
        no_auth = pod.format('env: [{name: REDDB_NO_AUTH, value: "true"}]')
        config = 'apiVersion: v1\nkind: ConfigMap\ndata: {REDDB_NO_AUTH: "true"}\n---\n'
        for source in (no_auth, config, pod.format("args: [server, --dev]")):
            self.assert_problems("a.yaml", source + service.format("ClusterIP"), 0)
            self.assert_problems("a.yaml", source + service.format("NodePort"), 1)
            self.assert_problems("a.yaml", source + service.format("LoadBalancer"), 1)
            self.assert_problems("a.yaml", source + "apiVersion: v1\nkind: Ingress\n", 1)
        self.assert_problems("a.yaml", pod.format("args: [server]") + service.format("NodePort"), 0)
        self.assert_problems("a.yaml", no_auth.replace("name: a,", "name: a, ports: [{hostPort: 1}],"), 1)

    def test_unreadable_yaml(self):
        self.assert_problems("a.yml", "a: [\n# REDDB_NO_AUTH", 1)
        self.assert_problems("a.yml", "a: [", 0)


if __name__ == "__main__":
    unittest.main()
