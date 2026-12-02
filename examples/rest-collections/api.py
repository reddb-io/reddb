"""Loopback REST prototype. All data operations use the caller's RedDB session."""
import base64
import hashlib
import hmac
import json
import re
import secrets
import uuid
from collections import defaultdict
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler
from time import time_ns
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qsl, urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener


# All SQL identifiers come from this demo contract.
FIELDS = {
    "forms": ("id", "name"),
    "leads": ("id", "form_id", "email", "status"),
    "tags": ("id", "label"),
    "notes": ("lead_id", "title"),
    "visits": ("metric", "timestamp_ns", "value"),
    "settings": ("key", "value"),
}
KEYS = {"forms": "id", "leads": "id", "tags": "id", "settings": "key"}
# (source, route): target, local column, target column, to-one.
RELATIONS = {
    ("forms", "leads"): ("leads", "id", "form_id", False),
    ("leads", "form"): ("forms", "form_id", "id", True),
    ("leads", "notes"): ("notes", "id", "lead_id", False),
}
BRIDGES = {("leads", "tags"): ("lead_id", "tag_id"),
           ("tags", "leads"): ("tag_id", "lead_id")}
REST_PAGE_DEFAULTS = {"default_size": 25, "max_size": 1000}
RELATION_BATCH = 25
MAX_BRIDGE_SKIPS = 625
CURSOR_SECRET = secrets.token_bytes(32)
LOCAL_HTTP = build_opener(ProxyHandler({}))


class Problem(Exception):
    def __init__(self, status, message, *, retry_after=None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


def request(origin, method, path, body=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = None if body is None else json.dumps(body).encode()
    req = Request(origin + path, data=data, headers=headers, method=method)
    try:
        with LOCAL_HTTP.open(req, timeout=20) as res:
            raw = res.read()
            return res.status, json.loads(raw) if raw else None
    except HTTPError as err:
        try:
            detail = json.load(err).get("error", err.reason)
        except (ValueError, AttributeError):
            detail = err.reason
        raise Problem(err.code, detail) from err


def query(origin, token, sql, *params):
    _, reply = request(origin, "POST", "/query", {"query": sql, "params": params}, token)
    return [r["values"] for r in reply["result"]["records"]]


def select(origin, token, name, columns, conditions, values, order, limit):
    sql = f"SELECT {', '.join(columns)} FROM {name}"
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)
    return query(origin, token, sql + f" ORDER BY {order} LIMIT {limit}", *values)


def one(rows):
    if not rows:
        raise Problem(404, "Item unavailable")
    return rows[0]


@dataclass
class Page:
    items: list
    next_cursor: str | None


def cursor_codec(token, parts, filters):
    # Bind the bookmark to the caller, route and query without storing a session.
    scope = [token, parts, sorted((k, v) for k, v in filters if k not in ("cursor", "limit"))]
    scope_key = hmac.digest(CURSOR_SECRET, json.dumps(scope).encode(), "sha256")

    def encode(position):
        payload = json.dumps(position, separators=(",", ":")).encode()
        signature = hmac.digest(scope_key, payload, "sha256")
        return base64.urlsafe_b64encode(signature + payload).decode().rstrip("=")

    def decode(cursor):
        if not re.fullmatch(r"[A-Za-z0-9_-]+", cursor):
            raise Problem(400, "Invalid cursor")
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        signature, payload = raw[:32], raw[32:]
        if not hmac.compare_digest(signature, hmac.digest(scope_key, payload, "sha256")):
            raise Problem(400, "Cursor does not match this request")
        return json.loads(payload)

    return encode, decode


def matches(column, values, start=1):
    return ("(" + " OR ".join(f"{column}=${i}" for i in range(start, start + len(values))) + ")"
            if values else "rid IS NULL")


def related_rows(db, token, table, columns, field, keys, order, limit):
    values = list(dict.fromkeys(keys))
    return select(db, token, table, columns, [matches(field, values)], values, order, limit)


def rest_config(db, token):
    config, = query(db, token, "SELECT CURRENT_TENANT() AS tenant, CURRENT_USER() AS principal, "
                               "$config.rest.enabled AS enabled, "
                               "$config.rest.rate_limit.max_requests AS quota, "
                               "$config.rest.rate_limit.window_seconds AS window_seconds, "
                               "$config.rest.pagination.default_size AS size, "
                               "$config.rest.pagination.max_size AS cap")
    if config.get("enabled") is not True:
        raise Problem(404, "Unknown route")
    return config


def charge_request(config, meter):
    quota, seconds = config["quota"], config["window_seconds"]
    if type(quota) is not int or not 0 <= quota < 2**63:
        raise Problem(503, "Invalid or unavailable REST rate limit configuration")
    if quota == 0:
        return
    if type(seconds) is not int or not 1 <= seconds <= (2**63 - 1) // 2000:
        raise Problem(503, "Invalid or unavailable REST rate limit window")
    if not isinstance(config["principal"], str) or not config["principal"]:
        raise Problem(503, "Authenticated principal unavailable")
    now = time_ns() // 1_000_000_000
    window = now // seconds
    identity = [config["tenant"], config["principal"], seconds, window]
    key = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
    try:
        origin, credential = meter
        _, reply = request(origin, "POST", f"/v1/kv/rest_counters/w_{key}/incr",
                           {"by": 1, "expire_ms": seconds * 2000}, credential)
        counter, = reply["result"]["records"]
        count = counter["values"]["value"]
        if isinstance(count, dict):
            count = int(count["$int"])
        if type(count) is not int or count < 1:
            raise ValueError("Invalid increment result")
    except (Problem, URLError, TimeoutError, KeyError, TypeError, ValueError) as err:
        raise Problem(503, "REST rate limit store unavailable") from err
    if count > quota:
        remaining = max(1, (window + 1) * seconds - time_ns() // 1_000_000_000)
        raise Problem(429, "REST rate limit exceeded", retry_after=remaining)


def page_size(config, raw_limit):
    size, cap = config["size"], config["cap"]
    if (type(size) is not int or type(cap) is not int or not 1 <= size <= cap < 2**63 - 1):
        raise Problem(503, "Invalid or unavailable REST pagination configuration")
    if raw_limit is None:
        return size
    if not re.fullmatch(r"[0-9]+", raw_limit) or not 1 <= int(raw_limit) <= cap:
        raise Problem(400, f"limit must be between 1 and {cap}")
    return int(raw_limit)


def populate(db, token, source, rows, includes):
    for name in includes:
        pair = (source, name)
        by_key = defaultdict(list)
        # Fetch a whole page's references in batches. Fail explicitly if an embedded
        # set exceeds the bound; its ordinary relationship route is paginatable.
        budget = max(1, len(rows)) * RELATION_BATCH
        if pair in BRIDGES:
            local, foreign = BRIDGES[pair]
            keys = [row["id"] for row in rows]
            links = related_rows(db, token, "lead_tags", [local, foreign], local, keys,
                                 foreign, RELATION_BATCH**2 + 1)
            if len(links) > RELATION_BATCH**2:
                raise Problem(422, f"Use the /{name} relationship route to page through results")
            ids = list(dict.fromkeys(link[foreign] for link in links))
            targets = {}
            for start in range(0, max(1, len(ids)), RELATION_BATCH):
                batch = related_rows(db, token, name, FIELDS[name], "id",
                                     ids[start:start + RELATION_BATCH], "id", RELATION_BATCH)
                targets.update((row["id"], row) for row in batch)
            for link in links:
                if link[foreign] in targets:
                    by_key[link[local]].append(targets[link[foreign]])
            source_key, single = "id", False
        else:
            target, source_key, foreign, single = RELATIONS[pair]
            children = related_rows(db, token, target, FIELDS[target], foreign,
                                    [row[source_key] for row in rows], KEYS.get(target, "rid"),
                                    budget + 1)
            for child in children:
                by_key[child[foreign]].append(child)
        for row in rows:
            found = by_key[row[source_key]]
            if len(found) > RELATION_BATCH:
                raise Problem(422, f"Use the /{name} relationship route to page through results")
            row[name] = next(iter(found), None) if single else found


def bridge_page(db, token, target, bridge, conditions, values, after, count):
    local, foreign, parent = bridge
    items = []
    # Walk visible bridge keys in order and check target permissions and filters
    # before counting a row. Unreadable targets never become client bookmarks.
    for _ in range(0, count + MAX_BRIDGE_SKIPS, RELATION_BATCH):
        predicates, params = [local + "=$1"], [parent]
        if after is not None:
            predicates.append(foreign + ">$2")
            params.append(after)
        links = select(db, token, "lead_tags", [foreign], predicates, params, foreign, RELATION_BATCH + 1)
        keys = [link[foreign] for link in links[:RELATION_BATCH]]
        targets = select(db, token, target, FIELDS[target],
                         [*conditions, matches("id", keys, start=len(values) + 1)],
                         [*values, *keys], "id", RELATION_BATCH)
        by_id = {row["id"]: row for row in targets}
        items.extend(by_id[key] for key in keys if key in by_id)
        if len(items) >= count or len(links) <= RELATION_BATCH:
            return items[:count]
        after = keys[-1]
    raise Problem(422, "Relationship scan budget exceeded")


def read_page(db, token, parts, filters, resource, conditions, values, single, options, bridge, config):
    includes = options["include"].split(",") if "include" in options else []
    if len(includes) != len(set(includes)) or any(
        (resource, name) not in RELATIONS and (resource, name) not in BRIDGES for name in includes
    ):
        raise Problem(400, "Expected distinct, published, one-hop relations in include")
    if single and ("limit" in options or "cursor" in options):
        raise Problem(400, "Pagination requires a collection")
    limit = 1 if single else page_size(config, options.get("limit"))
    order = ("timestamp_ns", "rid") if resource == "visits" else (KEYS.get(resource, "rid"),)
    fields = FIELDS[resource]
    columns = list(dict.fromkeys((*fields, *order)))
    encode, decode = cursor_codec(token, parts, filters)
    position = None
    if "cursor" in options:
        position = decode(options["cursor"])
        index = len(values) + 1
        after = f"{order[0]} > ${index}"
        if len(order) == 2:
            after = f"({after} OR ({order[0]}=${index} AND {order[1]} > ${index + 1}))"
        conditions.append(after)
        values.extend(position)
    if bridge:
        rows = bridge_page(db, token, resource, bridge, conditions, values,
                           position[0] if position else None, limit + 1)
    else:
        rows = select(db, token, resource, columns, conditions, values, ", ".join(order),
                      1 if single else limit + 1)
    if single:
        one(rows)
    cursor = encode([rows[limit - 1][k] for k in order]) if len(rows) > limit else None
    items = [{k: row[k] for k in fields} for row in rows[:limit]]
    if includes:
        # An empty page still checks access to each requested collection.
        for start in range(0, max(1, len(items)), RELATION_BATCH):
            populate(db, token, resource, items[start:start + RELATION_BATCH], includes)
    return items[0] if single else Page(items, cursor)


def dispatch(db, token, method, parts, filters, body, form_owners, config, delete_return=None):
    resource = parts[0]
    def run(sql, *params):
        return query(db, token, sql, *params)

    # Queue READ reserves a delivery. GET and relationship traversal cannot consume one.
    if resource == "crm":
        if method != "POST" or filters:
            raise Problem(405, "Use POST for a queue operation")
        org = config["tenant"]
        if org not in ("acme", "orbit"):
            raise Problem(403, "Tenant queue unavailable")
        queue = org + "__crm"
        if parts == ["crm", "deliveries"] and not body:
            return 200, run(f"QUEUE READ {queue} GROUP workers CONSUMER demo COUNT 1")
        if len(parts) == 4 and parts[1] == "deliveries" and parts[3] == "ack" and not body:
            if not re.fullmatch(r"[0-9]{1,20}", parts[2]):
                raise Problem(400, "Invalid message identifier")
            # The queue grammar takes a quoted numeric message id, not a SQL bind.
            return 200, run(f"QUEUE ACK {queue} GROUP workers '{parts[2]}'")
        raise Problem(404, "Unknown queue operation")

    if resource not in FIELDS or resource == "visits":
        raise Problem(404, "Unknown resource")
    if method == "POST" and parts == ["leads"] and not filters:
        if set(body) != {"form_id", "email"} or not all(isinstance(v, str) for v in body.values()):
            raise Problem(422, "Expected form_id and email")
        # The parent fixtures are immutable during this process. The tenant is
        # resolved by RedDB from the same authenticated token used for the insert.
        tenant = config["tenant"]
        if form_owners.get(body["form_id"]) != tenant or tenant is None:
            raise Problem(403, "forbidden")
        try:
            run("INSERT INTO leads (id, form_id, email, status) VALUES ($1,$2,$3,$4)",
                str(uuid.uuid4()), body["form_id"], body["email"], "new")
        except Problem as err:
            # The 1.45 query endpoint reports uniqueness errors as HTTP 400 text.
            if err.status == 400 and re.fullmatch(
                r"query error: (?:(?:primary key|unique constraint) '[^']+' violated on "
                r"collection 'leads' for columns \[[\w, ]+\]|duplicate key violates unique "
                r"index '[^']+' on collection 'leads')", str(err)
            ):
                raise Problem(409, "Lead conflicts with a uniqueness constraint") from err
            raise
        return 201, None
    if method in ("PATCH", "DELETE") and resource == "leads" and len(parts) == 2 and not filters:
        if method == "PATCH" and set(body) == {"status"} and body["status"] in ("new", "contacted"):
            rows = run("UPDATE leads SET status=$1 WHERE id=$2 RETURNING id",
                       body["status"], parts[1])
        elif method == "DELETE" and not body:
            # RedDB 1.45 does not bind a parameter in DELETE ... RETURNING.
            # Only the demo's ASCII public key alphabet may enter this literal.
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", parts[1]):
                raise Problem(400, "Invalid application key")
            fields = "id"
            if delete_return == "representation":
                # Validate read permission (including the projection) before mutating.
                one(select(db, token, "leads", FIELDS["leads"], ["id=$1"], [parts[1]], "id", 1))
                fields = ", ".join(FIELDS["leads"])
            rows = run(f"DELETE FROM leads WHERE id='{parts[1]}' RETURNING {fields}")
            if delete_return == "representation":
                return 200, one(rows)
        else:
            raise Problem(422, "Invalid mutation")
        one(rows)
        return 204, None
    if method != "GET":
        raise Problem(405, "Unsupported operation")

    options, predicates = {}, []
    bridge = None
    for key, value in filters:
        if key in ("limit", "cursor", "include"):
            if key in options:
                raise Problem(400, f"Repeated argument: {key}")
            options[key] = value
        else:
            predicates.append((key, value))
    if len(parts) == 3:
        pair = resource, parts[2]
        if pair not in RELATIONS and pair not in BRIDGES and pair != ("forms", "visits"):
            raise Problem(404, "Unknown relationship")
        parent = one(select(db, token, resource, FIELDS[resource], ["id=$1"], [parts[1]], "id", 1))
        if pair == ("forms", "visits"):
            bounds = dict(predicates)
            if len(predicates) != 2 or set(bounds) != {"from_ns", "until_ns"}:
                raise Problem(400, "Provide from_ns and until_ns")
            start, stop = int(bounds["from_ns"]), int(bounds["until_ns"])
            if not (0 <= start < stop < 2**63 and stop - start <= 86400 * 10**9):
                raise Problem(422, "Time window must be positive and at most one day")
            resource, single = "visits", False
            conditions = ["metric=$1", "timestamp_ns >= $2", "timestamp_ns < $3"]
            values, predicates = [parent["id"], start, stop], []
        elif pair in BRIDGES:
            local, foreign = BRIDGES[pair]
            bridge = local, foreign, parent["id"]
            resource, single, conditions, values = parts[2], False, [], []
        else:
            resource, local, foreign, single = RELATIONS[pair]
            conditions, values = [foreign + "=$1"], [parent[local]]
    elif len(parts) == 2 and resource in KEYS:
        conditions, values, single = [KEYS[resource] + "=$1"], [parts[1]], True
    elif len(parts) == 1:
        conditions, values, single = [], [], False
    else:
        raise Problem(404, "No item key for this resource")

    for key, value in predicates:
        if single or key not in FIELDS[resource] or not value.startswith("eq."):
            raise Problem(400, "Expected an equality filter on a published field")
        values.append(value[3:])
        conditions.append(f"{key}=${len(values)}")
    return 200, read_page(db, token, parts, filters, resource, conditions, values, single,
                          options, bridge, config)


class Handler(BaseHTTPRequestHandler):
    def handle_request(self):
        next_url = delete_return = retry_after = None
        try:
            address = urlsplit(self.path)
            if address.path == "/" and self.command == "GET":
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Referrer-Policy", "no-referrer")
                self.end_headers()
                self.wfile.write(self.server.page)
                return
            if len(self.path) > 2048 or not address.path.startswith("/rest/v1/"):
                raise Problem(404, "Unknown route")
            auth = self.headers.get("Authorization", "")
            if not auth.startswith("Bearer ") or not auth[7:]:
                raise Problem(401, "Session required")
            config = rest_config(self.server.db, auth[7:])
            charge_request(config, self.server.meter)
            parts = address.path[len("/rest/v1/"):].split("/")
            if not all(re.fullmatch(r"[A-Za-z0-9_-]{1,100}", part) for part in parts):
                raise Problem(400, "Invalid path segment")
            size = int(self.headers.get("Content-Length", "0"))
            if size < 0 or size > 8192:
                raise Problem(413, "Body too large")
            body = json.loads(self.rfile.read(size)) if size else {}
            if not isinstance(body, dict):
                raise Problem(400, "Expected a JSON object")
            filters = (parse_qsl(address.query, keep_blank_values=True, strict_parsing=True,
                                 max_num_fields=8) if address.query else [])
            if self.command == "DELETE":
                for value in ",".join(self.headers.get_all("Prefer", [])).split(","):
                    name, _, mode = value.strip().lower().partition("=")
                    if name == "return":
                        if delete_return is not None or mode not in ("minimal", "representation"):
                            raise Problem(400, "Expected one return preference: minimal or representation")
                        delete_return = mode
            status, result = dispatch(self.server.db, auth[7:], self.command, parts,
                                      filters, body, self.server.form_owners, config, delete_return)
            if isinstance(result, Page):
                if result.next_cursor:
                    args = [(k, v) for k, v in filters if k != "cursor"]
                    args.append(("cursor", result.next_cursor))
                    next_url = address.path + "?" + urlencode(args)
                result = result.items
        except Problem as err:
            status, result = err.status, {"error": str(err)}
            retry_after = err.retry_after
        except ValueError:
            status, result = 400, {"error": "Invalid request"}
        except (URLError, TimeoutError):
            status, result = 503, {"error": "RedDB unavailable"}
        raw = b"" if result is None else json.dumps(result, ensure_ascii=False).encode()
        self.send_response(status)
        if status != 204:
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        if retry_after is not None:
            self.send_header("Retry-After", str(retry_after))
        if next_url:
            self.send_header("Link", f'<{next_url}>; rel="next"')
        if delete_return and status in (200, 204):
            self.send_header("Preference-Applied", "return=" + delete_return)
        self.end_headers()
        self.wfile.write(raw)

    do_GET = do_POST = do_PATCH = do_DELETE = handle_request

    def log_message(self, *args):
        pass
