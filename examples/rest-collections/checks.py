import json
import os
import re
import secrets
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request

from api import LOCAL_HTTP, Problem, query, request


def check_rate_limit(origin, sessions, db, admin):
    statuses = []
    def send(token, method="GET", path="leads", body=None):
        req = Request(origin + "/rest/v1/" + path, method=method,
                      headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                      data=None if body is None else json.dumps(body).encode())
        try:
            result = LOCAL_HTTP.open(req, timeout=20)
        except HTTPError as err:
            result = err
        with result:
            statuses.append(result.status)
            return result.status, int(result.headers.get("Retry-After", 0))

    _, key = request(db, "POST", "/auth/api-keys", {"username": "reader", "tenant_id": "acme",
                     "role": "read", "name": "rest-check", "expires_in_secs": 600}, admin)
    reader, writer, worker = (sessions["acme." + name] for name in ("reader", "capture", "worker"))
    tokens = [reader, key["key"]]
    # Choose a real UTC window with enough time left for all concurrent calls.
    seconds = next(n for n in (3600, 4001, 86401) if n - int(time.time()) % n > 30)
    query(db, admin, f"SET CONFIG rest.rate_limit.window_seconds = {seconds}")
    query(db, admin, "SET CONFIG rest.rate_limit.max_requests = 2")
    assert send("invalid-test-token") == (401, 0)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda i: send(tokens[i % 2]), range(12)))
    assert results.count((200, 0)) == 2, results
    assert sum(code == 429 and 1 <= retry <= seconds for code, retry in results) == 10, results
    assert send(sessions["orbit.sales"], path="leads/L99") == (200, 0)
    assert send(writer) == send(writer) == (403, 0)
    assert send(writer, "POST", body={"form_id": "site", "email": "blocked@example.test"})[0] == 429
    assert send(worker) == send(worker) == (403, 0)
    assert send(worker, "POST", "crm/deliveries")[0] == 429
    # Rejected attempts also increment the fixed-window counter.
    query(db, admin, "SET CONFIG rest.rate_limit.max_requests = 4")
    assert send(writer) == (403, 0)
    query(db, admin, "SET CONFIG rest.rate_limit.window_seconds = 0")
    assert send(reader) == (503, 0)
    query(db, admin, "SET CONFIG rest.rate_limit.max_requests = 1")
    query(db, admin, "SET CONFIG rest.rate_limit.window_seconds = 3")
    assert send(reader) == (200, 0)
    status, retry = send(reader)
    if status == 200:  # the first pair straddled the boundary
        status, retry = send(reader)
    assert status == 429 and 1 <= retry <= 3
    time.sleep(retry + 0.05)
    assert send(reader) == (200, 0)
    query(db, admin, "SET CONFIG rest.rate_limit.max_requests = 0")
    assert send(reader) == (200, 0)
    assert request(origin, "GET", "/rest/v1/leads?email=eq.blocked%40example.test", token=reader)[1] == []
    return len(statuses) + 1


def check(origin, sessions, db, admin):
    checks = 0
    def call(actor, method, path, status=200, body=None):
        nonlocal checks
        try:
            actual, result = request(origin, method, "/rest/v1/" + path, body, sessions.get(actor))
        except Problem as err:
            actual, result = err.status, str(err)
        if actual != status:
            raise AssertionError(f"{method} {path} expected {status}, got {actual}: {result}")
        checks += 1
        print(f"{actual}  {actor:13s} {method:6s} {path}", flush=True)
        return result

    sales, other, writer, worker = "acme.sales", "orbit.sales", "acme.capture", "acme.worker"
    def raw(actor, method, path, status, data=None, prefer=None):
        nonlocal checks
        headers = {"Authorization": "Bearer " + sessions[actor], "Content-Type": "application/json"}
        if prefer:
            headers["Prefer"] = prefer
        req = Request(origin + "/rest/v1/" + path, data=data, headers=headers, method=method)
        try:
            response = LOCAL_HTTP.open(req, timeout=20)
        except HTTPError as err:
            response = err
        with response:
            payload = response.read()
            assert response.status == status, (response.status, payload)
            checks += 1
            if status == 204:
                assert not payload and "Content-Length" not in response.headers
            if status >= 400:
                assert isinstance(json.loads(payload)["error"], str)
                assert "Preference-Applied" not in response.headers
            elif prefer:
                assert response.headers["Preference-Applied"] == prefer
            return json.loads(payload) if payload else None

    def page(path, actor=sales):
        nonlocal checks
        req = Request(origin + "/rest/v1/" + path,
                      headers={"Authorization": "Bearer " + sessions[actor]})
        with LOCAL_HTTP.open(req, timeout=20) as response:
            assert response.status == 200
            checks += 1
            rows, link = json.load(response), response.headers.get("Link")
        if link is None:
            return rows, None
        match = re.fullmatch(r'</rest/v1/([^>]+)>; rel="next"', link)
        assert match, link
        return rows, match.group(1)

    call(sales, "GET", "leads", 404)  # no rest.enabled key
    try:
        query(db, sessions[writer], "SET CONFIG rest.enabled = true")
    except Problem as err:
        assert err.status == 403, (err.status, str(err))
    else:
        raise AssertionError("An intake session enabled REST")
    for invalid in ("1", "'true'"):
        query(db, admin, f"SET CONFIG rest.enabled = {invalid}")
        call(sales, "GET", "leads", 404)
    query(db, admin, "SET CONFIG rest.enabled = true")
    reader = "acme.reader"
    def cached_get(actor, path):
        nonlocal checks
        req = Request(origin + "/rest/v1/" + path,
                      headers={"Authorization": "Bearer " + sessions[actor]})
        with LOCAL_HTTP.open(req, timeout=20) as response:
            checks += 1
            return response.headers["X-RedDB-Cache"], json.load(response), response.headers.get("Link")

    joined = "leads/L42?include=form,tags"
    assert cached_get(reader, joined)[0] == "bypass"
    query(db, admin, "SET CONFIG rest.cache.enabled = 'true'")
    call(reader, "GET", joined, 503)
    query(db, admin, "SET CONFIG rest.cache.enabled = true")
    cold, value, _ = cached_get(reader, joined)
    warm, repeated, _ = cached_get(reader, joined)
    assert (cold, warm) == ("miss", "hit"), (cold, warm)
    assert repeated == value and value["form"]["name"] == "Site"
    print(f"GET with form, bridge and tags: {cold} -> {warm}", flush=True)
    for actor, ids in [(sales, ["L42"]), (other, ["L99"])]:
        path = "leads?limit=1"
        _, rows, link = cached_get(actor, path)
        assert [row["id"] for row in rows] == ids and link
        assert cached_get(actor, path) == ("hit", rows, link)
    call(other, "GET", joined, 404)
    # Change dependencies through native SQL, independently of the REST handler.
    def acme_sql(sql):
        query(db, sessions["acme.maintainer"], sql)

    acme_sql("UPDATE tags SET label='Priority' WHERE id='vip'")
    assert any(t["label"] == "Priority" for t in cached_get(reader, joined)[1]["tags"])
    acme_sql("DELETE FROM lead_tags WHERE lead_id='L42' AND tag_id='vip'")
    assert [t["id"] for t in cached_get(reader, joined)[1]["tags"]] == ["web"]
    acme_sql("UPDATE forms SET name='Updated' WHERE id='site'")
    assert cached_get(reader, joined)[1]["form"]["name"] == "Updated"
    acme_sql("UPDATE forms SET name='Site' WHERE id='site'")
    acme_sql("UPDATE tags SET label='VIP' WHERE id='vip'")
    acme_sql("INSERT INTO lead_tags (lead_id,tag_id,org) VALUES ('L42','vip','acme')")
    # Grant just the bridge, warm it, then revoke it on the same live session.
    bridge_policy = {"id": "cache_bridge", "version": 1, "statements": [
        {"effect": "allow", "actions": ["select"], "resources": ["table:lead_tags"],
         "condition": {"tenant_match": True}}]}
    request(db, "PUT", "/admin/policies/cache_bridge", bridge_policy, admin)
    attachment = "/admin/users/acme.limited/policies/cache_bridge"
    request(db, "PUT", attachment, {}, admin)
    tags = "leads/L42?include=tags"
    cached_get("acme.limited", tags)
    assert cached_get("acme.limited", tags)[0] == "hit"
    request(db, "DELETE", attachment, token=admin)
    call("acme.limited", "GET", tags, 403)
    assert call("acme.limited", "GET", "leads/L42")["id"] == "L42"
    cached_get(reader, "policy_probe")
    assert cached_get(reader, "policy_probe") == ("hit", [{"id": "sales"}], None)
    query(db, admin, "DROP POLICY visible ON policy_probe")
    assert cached_get(reader, "policy_probe")[1] == []
    query(db, admin, "CREATE POLICY visible ON policy_probe FOR SELECT USING (id=CURRENT_USER())")
    assert cached_get(reader, "policy_probe") == ("bypass", [{"id": "reader"}], None)
    assert cached_get(reader, "settings/language")[0] == "bypass"

    key_path = "reports/daily"
    call("anonymous", "GET", key_path, 401)
    call(writer, "GET", key_path, 403)
    call(reader, "PUT", key_path, 403, {"value": "YQ=="})
    call(sales, "PUT", key_path, 400, {"value": "invalid base64"})
    for actor, data, tier in [(sales, "AP8=", "always"), (other, "Yg==", "never")]:
        assert call(actor, "PUT", key_path, body={"value": data, "ttl_ms": 60000,
                    "policy": {"l1_admission": tier}})["ok"]
        entry = call(actor, "GET", key_path)
        assert entry["value"] == data and 0 < entry["ttl_ms"] <= 60000
    assert call(reader, "GET", key_path)["value"] == "AP8="
    assert request(db, "GET", "/v1/cache/ns/daily_reports/daily", token=sessions[other])[1]["value"] == "Yg=="
    call(reader, "DELETE", key_path, 403)
    assert call(sales, "DELETE", key_path)["removed"]
    assert call(sales, "GET", key_path)["value"] is None
    assert call(other, "GET", key_path)["value"] == "Yg=="
    call(other, "PUT", key_path, body={"value": "Yw==", "ttl_ms": 100})
    time.sleep(0.15)
    assert call(other, "GET", key_path)["value"] is None
    call(sales, "GET", "daily_reports/daily", 404)
    query(db, admin, "SET CONFIG rest.cache.enabled = false")
    assert cached_get(reader, joined)[0] == "bypass"
    query(db, admin, "SET CONFIG rest.cache.enabled = true")
    assert [row["id"] for row in call(reader, "GET", "leads")] == ["L42", "L43"]
    assert call(reader, "GET", "leads/L42?include=form")["form"]["id"] == "site"
    call(reader, "GET", "leads/L99", 404)
    alias = request(origin, "GET", "/v1/rest/leads?limit=1&status=eq.contacted", token=sessions[reader])
    assert alias[0] == 200 and [row["id"] for row in alias[1]] == ["L43"]
    checks += 1
    for method, path in [("POST", "leads"), ("PATCH", "leads/L42"), ("DELETE", "leads/L42"),
                         ("POST", "crm/deliveries")]:
        call(reader, method, path, 403)
    try:
        query(db, sessions[reader], "SELECT id FROM leads")
    except Problem as err:
        assert err.status == 401
    else:
        raise AssertionError("read session unexpectedly passed the POST /query gate")
    call(reader, "GET", "lead_tags", 404)
    first, more = page("leads?include=form,tags&limit=1")
    assert [row["id"] for row in first] == ["L42"] and more
    assert first[0]["form"]["id"] == "site"
    assert [tag["id"] for tag in first[0]["tags"]] == ["vip", "web"]
    last, end = page(more)
    assert [row["id"] for row in last] == ["L43"] and end is None
    assert last[0]["form"]["id"] == "site" and last[0]["tags"] == []
    call(other, "GET", more, 400)
    call(sales, "GET", more + "&status=eq.new", 400)
    call(sales, "GET", more.replace("leads?", "tags?").replace("include=form%2Ctags&", ""), 400)
    assert page("leads?status=eq.new&limit=1")[1] is None
    for args in ("limit=0", "limit=-1", "limit=", "limit=1.5", "limit=1001", "limit=1&limit=2", "cursor=broken",
                 "include=form.tags", "include=unknown", "include=form,form"):
        call(sales, "GET", "leads?" + args, 400)
    call(sales, "GET", "leads/L42?limit=1", 400)
    assert [r["id"] for r in call(sales, "GET", "forms/site?include=leads")["leads"]] == ["L42", "L43"]
    assert {form["id"]: [lead["id"] for lead in form["leads"]]
            for form in call(sales, "GET", "forms?include=leads")} == {"empty": [], "site": ["L42", "L43"]}
    assert call(other, "GET", "leads/Lhidden?include=form")["form"] is None
    assert len(call(sales, "GET", "leads/L42?include=notes")["notes"]) == 1
    call("acme.limited", "GET", "leads?include=tags", 403)
    call("acme.limited", "GET", "leads/L42/tags", 403)
    call("acme.limited", "GET", "leads?include=form", 403)
    first_tag, more_tags = page("leads/L42/tags?limit=1")
    last_tag, end = page(more_tags)
    assert [r["id"] for r in first_tag + last_tag] == ["vip", "web"] and end is None
    first_tags, more_tags = page("leads/L99/tags?limit=19&label=eq.Example", other)
    last_tags, end = page(more_tags, other)
    assert [r["id"] for r in first_tags + last_tags] == [f"Z{i:02d}" for i in range(27)]
    assert len(first_tags) == 19 and end is None
    route = "leads/L99/tags?label=eq.Example"
    for argument, expected in [("", 25), ("&limit=26", 26), ("&limit=1000", 27)]:
        batch, link = page(route + argument, other)
        assert len(batch) == expected and bool(link) == (expected < 27)
    expanded, _ = page("tags?limit=26&include=leads", other)
    assert len(expanded) == 26 and all([r["id"] for r in tag["leads"]] == ["L99"] for tag in expanded)
    query(db, admin, "SET CONFIG rest.pagination.default_size = 2")
    query(db, admin, "SET CONFIG rest.pagination.max_size = 1100")
    batch, link = page(route, other)
    assert [tag["id"] for tag in batch] == ["Z00", "Z01"] and link
    resized, end = page(link + "&limit=1100", other)
    assert len(resized) == 25 and resized[0]["id"] == "Z02" and end is None
    query(db, admin, "SET CONFIG rest.pagination.max_size = 3")
    call(other, "GET", route + "&limit=4", 400)
    query(db, admin, "SET CONFIG rest.pagination.default_size = 4")
    call(other, "GET", route, 503)
    query(db, admin, "SET CONFIG rest.pagination.max_size = 1000")
    query(db, admin, "SET CONFIG rest.pagination.default_size = 25")
    call(other, "GET", "leads/L99?include=tags", 422)
    first_point, more_points = page("forms/site/visits?from_ns=100&until_ns=200&limit=1")
    last_point, end = page(more_points)
    assert [r["value"] for r in first_point + last_point] == [2, 3] and end is None
    call("anonymous", "GET", "leads", 401)
    assert call(sales, "GET", "leads/L42/form") == {"id": "site", "name": "Site"}
    assert [r["id"] for r in call(sales, "GET", "forms/site/leads?status=eq.new")] == ["L42"]
    assert call(other, "GET", "forms/site/leads", 404)
    assert call(other, "GET", "leads/L42", 404)
    assert call(sales, "GET", "leads/L42/notes") == [{"lead_id":"L42", "title":"Demo requested"}]
    assert sorted(r["value"] for r in call(sales, "GET", "forms/site/visits?from_ns=100&until_ns=200")) == [2, 3]
    call(other, "GET", "forms/site/visits?from_ns=100&until_ns=200", 404)
    call(sales, "GET", "forms/site/visits", 400)
    assert [r["id"] for r in call(sales, "GET", "leads/L42/tags")] == ["vip", "web"]
    assert [r["id"] for r in call(sales, "GET", "tags/vip/leads")] == ["L42"]
    assert call(sales, "GET", "settings/language") == {"key":"language", "value":"pt-BR"}
    call(writer, "GET", "leads", 403)
    call(writer, "GET", "forms", 403)
    call(writer, "PATCH", "leads/L42", 403, {"status":"contacted"})
    call(sales, "POST", "leads", 403, {"form_id":"site", "email":"ignored@example.test"})
    call(writer, "POST", "leads", 400, {"form_id":"expo", "email":"ignored@example.test"})
    call(writer, "POST", "leads", 422, {"form_id":"site", "email":"a@example.test", "org":"orbit"})
    raw(writer, "POST", "leads", 400, b'{"email":')
    raw(writer, "POST", "leads", 400, b'[]')
    call(writer, "POST", "leads", 422, {"form_id":"site"})
    call(sales, "PATCH", "leads/L42", 400, {"status":"invalid"})
    call(writer, "POST", "leads", 400, {"form_id":"site", "email":"invalid"})
    call(writer, "POST", "leads", 400, {"form_id":"site", "email":None})
    assert call(writer, "POST", "leads", 201, {"form_id":"site", "email":"test@example.test"}) is None
    assert raw(writer, "POST", "leads", 409, b'{"form_id":"site","email":"test@example.test"}') == {
        "ok": False, "error": "Resource conflicts with a uniqueness constraint"}
    rows = call(sales, "GET", "forms/site/leads?email=eq.test%40example.test")
    assert len(rows) == 1
    key = rows[0]["id"]
    call(other, "PATCH", "leads/" + key, 404, {"status":"contacted"})
    call(sales, "PATCH", "leads/" + key, 204, {"status":"contacted"})
    assert call(sales, "GET", "leads/" + key)["status"] == "contacted"
    call(sales, "GET", "crm/deliveries", 405)
    call(sales, "POST", "crm/deliveries", 403)
    query(db, admin, "SET CONFIG rest.enabled = false")
    call(sales, "GET", more, 404)
    call(other, "GET", "forms/expo/leads", 404)
    call(writer, "POST", "leads", 404, {"form_id":"site", "email":"disabled@example.test"})
    call(sales, "PATCH", "leads/" + key, 404, {"status":"new"})
    raw(sales, "DELETE", "leads/" + key, 404, prefer="return=representation")
    call(worker, "POST", "crm/deliveries", 404)
    query(db, admin, "SET CONFIG rest.enabled = true")
    assert call(sales, "GET", "leads?email=eq.disabled%40example.test") == []
    checks += check_rate_limit(origin, sessions, db, admin)
    delivery, = call(worker, "POST", "crm/deliveries")
    assert delivery["payload"]["after"]["id"] == key
    assert delivery["payload"]["tenant"] == "acme"
    call(worker, "POST", "crm/deliveries/" + delivery["message_id"] + "/ack")
    assert call(worker, "POST", "crm/deliveries") == []
    target = "leads/" + key
    raw(sales, "DELETE", target, 400, prefer="return=unknown")
    raw(sales, "DELETE", target, 400, prefer="return=minimal, return=representation")
    raw(sales, "DELETE", target, 422, data=b'{"status":"new"}')
    raw(other, "DELETE", target, 404, prefer="return=representation")
    raw("acme.remove", "DELETE", target, 403, prefer="return=representation")
    before = call(sales, "GET", target)
    assert before == {"id": key, "form_id":"site", "email":"test@example.test", "status":"contacted"}
    assert raw(sales, "DELETE", target, 200, prefer="return=representation") == before
    raw(sales, "DELETE", target, 404, prefer="return=representation")
    call(sales, "GET", "leads/" + key, 404)
    raw(other, "DELETE", "leads/L43", 404)
    raw(sales, "DELETE", "leads/L43", 204, prefer="return=minimal")
    raw("acme.remove", "DELETE", "leads/L42", 204)
    assert call(sales, "GET", "leads") == []
    mine = {"id": "n1", "owner": "sales", "title": "original"}
    call(sales, "POST", "owned_notes", 201, mine)
    for cache in ("false", "true"):
        query(db, admin, f"SET CONFIG rest.cache.enabled = {cache}")
        assert call(sales, "GET", "owned_notes") == [{**mine, "org": "acme"}]
        for outsider in (other, "acme.maintainer"):
            assert call(outsider, "GET", "owned_notes") == []
            call(outsider, "GET", "owned_notes/n1", 404)
            call(outsider, "PATCH", "owned_notes/n1", 404, {"title": "changed"})
            call(outsider, "DELETE", "owned_notes/n1", 404)
    call(sales, "POST", "owned_notes", 400, {**mine, "id": "n2", "owner": "maintainer"})
    call(sales, "PATCH", "owned_notes/n1", 403, {"owner": "maintainer"})
    try:
        query(db, sessions[sales], "UPDATE owned_notes SET owner=$1 WHERE id=$2", "maintainer", "n1")
    except Problem as err:
        assert "row-level security" in str(err) or err.status == 403, (err.status, str(err))
    else:
        raise AssertionError("SQL changed the owner")
    call(sales, "PATCH", "owned_notes/n1", 204, {"title": "edited"})
    assert call(sales, "GET", "owned_notes/n1") == {**mine, "org": "acme", "title": "edited"}
    query(db, admin, "DROP POLICY own ON owned_notes")
    assert call(sales, "GET", "owned_notes") == []
    query(db, admin, "CREATE POLICY read_own ON owned_notes FOR SELECT USING (owner=CURRENT_USER())")
    call(sales, "DELETE", "owned_notes/n1", 404)
    assert call(sales, "GET", "owned_notes/n1")["owner"] == "sales"
    print(f"Passed {checks} HTTP checks.")


def check_visitor(db, sessions, admin):
    def send(method, path, status, body=None, headers=None):
        req = Request(db + path, method=method,
                      data=json.dumps(body).encode() if body is not None else None,
                      headers={"Content-Type": "application/json", **(headers or {})})
        try:
            response = LOCAL_HTTP.open(req, timeout=20)
        except HTTPError as err:
            response = err
        with response:
            payload = response.read()
            assert response.status == status, (method, path, status, response.status, payload)
            return payload, response.headers

    leads = "/rest/v1/leads"
    link = "/admin/groups/__rest_visitor__/policies/public_capture"
    submission = {"form_id": "site", "email": "visitor@example.test"}
    scoped = lambda user: {"Authorization": "Bearer " + sessions[user]}
    def rows(user):
        return request(db, "GET", leads + "?email=eq.visitor%40example.test",
                       token=sessions[user])[1]

    # All workers target a previously unseen key. Compare their receipts to a known repeat.
    with ThreadPoolExecutor(max_workers=4) as pool:
        receipts = list(pool.map(lambda _: send("POST", leads, 201, submission,
                                                {"X-RedDB-Tenant": "orbit"}), range(4)))
    repeat, repeat_headers = send("POST", leads, 201, submission, {"Prefer": "return=representation"})
    for body, headers in receipts:
        assert body == repeat == b""
        assert all(headers.get(h) == repeat_headers.get(h) for h in
                   ("Content-Type", "Cache-Control", "Location", "Content-Length", "Preference-Applied"))
    assert len(rows("acme.sales")) == 1 and rows("orbit.sales") == []
    query(db, admin, "CREATE UNIQUE INDEX global_lead_email ON leads (email) USING HASH")
    for email in (submission["email"], "unseen@example.test"):
        send("POST", leads, 503, {"form_id": "expo", "email": email})
    query(db, admin, "DROP INDEX global_lead_email ON leads")
    send("POST", leads, 201, {**submission, "form_id": "expo"})
    assert len(rows("orbit.sales")) == 1
    assert rows("orbit.sales")[0]["form_id"] == "expo"
    send("POST", leads, 422, {**submission, "org": "orbit"})
    send("POST", leads, 404, {**submission, "form_id": "unpublished"})
    query(db, sessions["acme.maintainer"], "UPDATE forms SET accepting=false WHERE id='site'")
    send("POST", leads, 404, submission)
    query(db, sessions["acme.maintainer"], "UPDATE forms SET accepting=true WHERE id='site'")
    send("POST", leads + "?include=form", 400, submission)
    send("POST", leads, 401, submission, {"Authorization": "Bearer expired-test-token"})
    send("POST", "/rest/v1/forms", 401, submission)
    lead = leads + "/" + rows("acme.sales")[0]["id"]
    send("PATCH", lead, 401, {"status": "contacted"})
    query(db, admin, "SET CONFIG rest.cache.enabled = true")
    for route in ("/rest/v1/forms/site?include=leads", lead + "?include=form,tags"):
        send("GET", route, 200, headers=scoped("acme.reader"))
        payload, warm = send("GET", route, 200, headers=scoped("acme.reader"))
        assert warm["X-RedDB-Cache"] == "hit" and submission["email"].encode() in payload
        send("GET", route, 401)
        send("GET", route, 404, headers=scoped("orbit.sales"))
    for path in (leads, "/rest/v1/forms/site/leads", "/v1/rest/leads"):
        send("GET", path, 401)
    for path in ("/query", "/v1/query"):
        send("POST", path, 401, {"query": "SELECT 1"})
    request(db, "DELETE", link, token=admin)
    send("POST", leads, 403, submission)
    send("POST", leads, 403, {**submission, "email": "revoked@example.test"})
    assert request(db, "GET", leads + "?email=eq.revoked%40example.test",
                   token=sessions["acme.sales"])[1] == []
    request(db, "PUT", link, {}, admin)
    send("POST", "/v1/rest/leads", 201, submission)
    query(db, admin, "CREATE POLICY staff_insert ON leads FOR INSERT TO write USING (org=CURRENT_TENANT())")
    send("POST", leads, 403, submission)
    query(db, admin, "CREATE POLICY visitor_site ON leads FOR INSERT TO visitor USING (form_id='site')")
    send("POST", leads, 201, submission)
    send("POST", leads, 403, {**submission, "form_id": "expo"})
    send("POST", leads, 403, {"form_id": "expo", "email": "another@example.test"})
    query(db, admin, "SET CONFIG rest.rate_limit.window_seconds = 86400")
    query(db, admin, "SET CONFIG rest.rate_limit.visitor_per_ip = 1")
    send("POST", leads, 201, submission, {"X-Forwarded-For": "192.0.2.1"})
    send("POST", leads, 429, submission, {"X-Forwarded-For": "192.0.2.2"})
    print("Visitor INSERT passed for duplicate receipts, form tenancy, revocation, warm includes and SQL.", flush=True)


def check_publications(db, sessions, admin, exe):
    """Exercise the public CLI and server on a catalog created by SET CONFIG."""
    env = {**os.environ, "REDDB_HTTP_URL": db, "REDDB_API_KEY": admin}
    env.pop("REDDB_API_KEY_FILE", None)

    def cli(*args, success=True):
        run = subprocess.run([exe, "rest", *args], env=env, capture_output=True,
                             text=True, encoding="utf-8", timeout=40)
        assert (run.returncode == 0) == success, (args, run.stdout, run.stderr)
        return run.stdout if success else run.stderr

    def publication(name):
        return json.loads(cli("describe", name, "--tenant", "acme", "--json"))

    def denied(method, path, body=None, token=None, statuses=(401, 403)):
        try:
            request(db, method, path, body, token)
        except Problem as problem:
            assert problem.status in statuses, (method, path, problem.status)
        else:
            raise AssertionError((method, path, "unexpected success"))

    query(db, admin, "SET CONFIG rest.enabled = true")
    query(db, admin, "SET CONFIG rest.rate_limit.visitor_per_ip = 0")
    query(db, admin, "SET CONFIG rest.cache.enabled = true")
    query(db, admin, "CREATE POLICY publication_staff ON leads FOR SELECT TO write USING (org=CURRENT_TENANT())")
    query(db, admin, "CREATE POLICY publication_intake ON leads FOR INSERT TO visitor USING (form_id='site')")
    legacy_forms = publication("forms")
    denied("GET", "/v1/collections/forms/rest-publication?tenant=acme&tenant=orbit",
           token=admin, statuses=(400,))
    names = ["contacts_web", "contacts_event", "visitor"]
    for name in names:
        query(db, admin, f"CREATE TABLE {name} (id TEXT PRIMARY KEY, email EMAIL)")
    with ThreadPoolExecutor(max_workers=len(names)) as pool:
        list(pool.map(lambda n: cli("publish", n, "--fields", "id,email"), names))
    for name in names:
        assert publication(name)["key"] == "id"

    before = publication("leads")
    assert "422" in cli("publish", "leads", "--fields", "id,unknown", success=False)
    assert "422" in cli("publish", "leads", "--fields", "id,email", "--key", "email", success=False)
    assert "422" in cli("publish", "leads", "--fields", "id,form_id,email,status",
                        "--to-one", "form:form_id:forms:missing", success=False)
    assert publication("leads") == before
    for token in (None, sessions["acme.sales"]):
        denied("GET", "/collections/leads/rest-publication", token=token)
        denied("PUT", "/collections/leads/rest-publication", {"fields": ["id"]}, token)
        denied("DELETE", "/collections/leads/rest-publication/visitor", token=token)

    request(db, "DELETE", "/admin/groups/__rest_visitor__/policies/public_capture", token=admin)
    cli("publish", "leads", "--fields", "id,form_id,email,status", "--generate-key",
        "--insert", "form_id,email", "--update", "status", "--delete",
        "--to-one", "form:form_id:forms:id",
        "--visitor-from", "form", "--open-field", "accepting", "--deduplicate-by", "email")
    assert publication("leads")["visitor_insert"]["status"] == "denied"
    data = {"form_id": "site", "email": "cli@example.test"}
    denied("POST", "/rest/v1/leads", data, statuses=(403,))
    policy_path = "/admin/policies/rest_visitor_insert_leads"
    different = {"id": "rest_visitor_insert_leads", "version": 1,
                 "statements": [{"effect": "deny", "actions": ["insert"], "resources": ["table:leads"]}]}
    request(db, "PUT", policy_path, different, admin)
    assert "409" in cli("allow-visitor", "leads", success=False)
    assert request(db, "GET", policy_path, token=admin)[1]["statements"][0]["effect"] == "deny"
    request(db, "DELETE", policy_path, token=admin)
    cli("allow-visitor", "leads")
    cli("allow-visitor", "leads")
    info = publication("leads")["visitor_insert"]
    assert info["status"] == "conditional" and info["tenant_from"] == "forms.org", info
    assert info["fields"] == ["form_id", "email"] and info["row_conditions"]
    assert "Visitor GET: denied" in cli("describe", "leads", "--tenant", "acme")
    for _ in range(2):
        assert request(db, "POST", "/rest/v1/leads", data) == (201, None)
    listed = "/rest/v1/leads?email=eq.cli%40example.test"
    rows = request(db, "GET", listed, token=sessions["acme.sales"])[1]
    assert len(rows) == 1, rows
    assert request(db, "GET", listed, token=sessions["orbit.sales"])[1] == []
    path = f"/rest/v1/leads/{rows[0]['id']}?include=form"
    lead = request(db, "GET", path, token=sessions["acme.sales"])[1]
    req = Request(db + path, headers={"Authorization": "Bearer " + sessions["acme.sales"]})
    with LOCAL_HTTP.open(req, timeout=20) as warm:
        assert warm.headers["X-RedDB-Cache"] == "hit" and json.load(warm) == lead
    assert lead["form"]["id"] == "site", lead
    denied("GET", path, token=sessions["orbit.sales"], statuses=(404,))
    denied("GET", path)
    denied("POST", "/query", {"query": "SELECT 1"})
    explicit_deny = {"id": "pause_intake", "version": 1,
                     "statements": [{"effect": "deny", "actions": ["insert"], "resources": ["table:leads"]}]}
    request(db, "PUT", "/admin/policies/pause_intake", explicit_deny, admin)
    deny_binding = "/admin/groups/__rest_visitor__/policies/pause_intake"
    request(db, "PUT", deny_binding, {}, admin)
    decision = publication("leads")["visitor_insert"]
    assert decision["status"] == "denied" and "pause_intake" in decision["reason"], decision
    denied("POST", "/rest/v1/leads", data, statuses=(403,))
    request(db, "DELETE", deny_binding, token=admin)
    cli("revoke-visitor", "leads")
    cli("revoke-visitor", "leads")
    assert publication("leads")["visitor_insert"] is None
    denied("POST", "/rest/v1/leads", data, statuses=(401,))
    denied("GET", path)
    assert request(db, "GET", path, token=sessions["acme.sales"])[1] == lead
    assert publication("forms") == legacy_forms
    print("REST CLI publication, concurrent edits, validation, visitor policies and revocation passed.", flush=True)


def check_policy_restart(database, seed, exe):
    route = "/rest/v1/leads"
    data = {"form_id": "site", "email": "cold@example.test"}

    def rejected(db, method, path, status, body=None):
        try:
            request(db, method, path, body)
        except Problem as err:
            assert err.status == status, (method, path, err.status)
        else:
            raise AssertionError((method, path, "unexpected success"))

    with tempfile.TemporaryDirectory(prefix="reddb-rest-cold-") as directory:
        with database(exe, directory=directory) as (db, admin, _):
            seed(db, admin)
            query(db, admin, "SET CONFIG rest.enabled = true")
            query(db, admin, "CREATE POLICY intake ON leads FOR INSERT TO visitor USING (form_id='site')")
            assert request(db, "POST", route, data) == (201, None)
            # The fixture exits the process without a graceful shutdown.
        with database(exe, directory=directory) as (db, admin, _):
            assert request(db, "POST", route, data) == (201, None)
            assert request(db, "POST", route, {**data, "email": "new@example.test"}) == (201, None)
            rejected(db, "POST", route, 403, {**data, "form_id": "expo"})
            rejected(db, "GET", route + "?include=form,tags", 401)
            rejected(db, "POST", "/query", 401, {"query": "SELECT 1"})
            query(db, admin, "DROP POLICY intake ON leads")
        with database(exe, directory=directory) as (db, _, _):
            rejected(db, "POST", route, 403, data)
            rejected(db, "POST", route, 403, {**data, "email": "after-drop@example.test"})
    print("Cold REST workers restored visitor row policies and their revocation.", flush=True)


def check_shared_meter(database, exe, writer, admin):
    # Two independent native listeners represent one logical quota domain.
    query(writer, admin, "CREATE KV rest_counters")
    rule = {"effect": "allow", "actions": ["select", "insert"], "resources": ["collection:rest_counters"]}
    request(writer, "POST", "/auth/users", {"username": "meter", "password": secrets.token_urlsafe(32),
                                            "role": "write"}, admin)
    request(writer, "PUT", "/admin/policies/meter", {"id": "meter", "version": 1, "statements": [rule]}, admin)
    request(writer, "PUT", "/admin/users/meter/policies/meter", {}, admin)
    _, key = request(writer, "POST", "/auth/api-keys", {"username": "meter", "role": "write", "name": "shared"}, admin)
    meter = writer, key["key"]
    with database(exe, meter=meter) as first, database(exe, meter=meter) as second:
        for origin, session, _ in (first, second):
            for sql in ["CREATE TABLE projects (slug TEXT PRIMARY KEY)",
                        """SET CONFIG rest.resources = '{"projects":{"fields":["slug"],"key":"slug"}}'""",
                        "SET CONFIG rest.enabled = true", "SET CONFIG rest.rate_limit.window_seconds = 86401",
                        "SET CONFIG rest.rate_limit.max_requests = 1"]:
                query(origin, session, sql)
        assert request(first[0], "GET", "/rest/v1/projects", token=first[1]) == (200, [])
        try:
            request(second[0], "GET", "/rest/v1/projects", token=second[1])
        except Problem as err:
            assert err.status == 429, (err.status, str(err))
        else:
            raise AssertionError("second listener exceeded shared quota")
        deny = {**rule, "effect": "deny"}
        request(writer, "PUT", "/admin/policies/meter", {"id": "meter", "version": 2, "statements": [deny]}, admin)
        request(writer, "PUT", "/admin/users/meter/policies/meter", {}, admin)
        try:
            request(second[0], "GET", "/rest/v1/projects", token=second[1])
        except Problem as err:
            assert err.status == 503, (err.status, str(err))
        else:
            raise AssertionError("counter failure admitted a request")
    print("Shared native KV meter passed across two RedDB listeners.")
