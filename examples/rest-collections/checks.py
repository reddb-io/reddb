import json
import re
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request

from api import Handler, LOCAL_HTTP, Problem, query, request


def check_rate_limit(origin, sessions, db, admin, meter, owners):
    # Both adapters share the native counter writer. Pin the application clock
    # to test a UTC window boundary without sleeping through a real minute.
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as replica:
        replica.db, replica.meter, replica.form_owners = db, meter, owners
        second = f"http://127.0.0.1:{replica.server_port}"
        thread = threading.Thread(target=replica.serve_forever, daemon=True)
        thread.start()
        responses = []

        def send(target, token, method="GET", path="leads", body=None):
            req = Request(target + "/rest/v1/" + path, method=method,
                          headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                          data=None if body is None else json.dumps(body).encode())
            try:
                result = LOCAL_HTTP.open(req, timeout=20)
            except HTTPError as err:
                result = err
            with result:
                return result.status, result.headers.get("Retry-After")

        _, key = request(db, "POST", "/auth/api-keys", {"username": "sales", "tenant_id": "acme",
                         "role": "write", "name": "rest-check", "expires_in_secs": 600}, admin)
        sales, writer, worker = (sessions["acme." + name] for name in ("sales", "capture", "worker"))
        tokens = [sales, key["key"]]
        def race(i):
            return send((origin, second)[(i // 2) % 2], tokens[i % 2])

        def verify(actual, expected):
            assert actual == expected, (actual, expected)
            responses.append(actual)

        try:
            query(db, admin, "SET CONFIG rest.rate_limit.max_requests = 2")
            with patch("api.time_ns", return_value=6005 * 10**9) as clock:
                verify(send(origin, "invalid-test-token"), (401, None))
                with ThreadPoolExecutor(max_workers=4) as pool:
                    results = list(pool.map(race, range(12)))
                assert results.count((200, None)) == 2 and results.count((429, "55")) == 10, results
                responses.extend(results)
                verify(send(second, sales, "DELETE", "leads/L42"), (429, "55"))
                verify(send(second, sessions["orbit.sales"], path="leads/L99"), (200, None))
                verify(send(origin, writer), (403, None))
                verify(send(second, writer), (403, None))
                verify(send(origin, writer, "POST", body={"form_id":"site", "email":"blocked@example.test"}), (429, "55"))
                for _ in range(2):
                    verify(send(origin, worker), (403, None))
                verify(send(second, worker, "POST", "crm/deliveries"), (429, "55"))
                clock.return_value = 6060 * 10**9
                verify(send(origin, key["key"], path="leads/L42"), (200, None))
                verify(send(second, sales, path="leads/L99"), (404, None))
                query(db, admin, "SET CONFIG rest.rate_limit.max_requests = 3")
                verify(send(second, sales), (200, None))
                verify(send(origin, sales), (429, "60"))
                replica.meter = (meter[0], "invalid-meter-credential")
                verify(send(second, writer, "POST", body={"form_id":"site", "email":"blocked@example.test"}), (503, None))
            query(db, admin, "SET CONFIG rest.rate_limit.window_seconds = 0")
            verify(send(origin, sales), (503, None))
            query(db, admin, "SET CONFIG rest.rate_limit.window_seconds = 60")
            query(db, admin, "SET CONFIG rest.rate_limit.max_requests = 0")
            verify(send(second, sales), (200, None))  # disabled even with an unavailable counter
            assert request(origin, "GET", "/rest/v1/leads?email=eq.blocked%40example.test", token=sales)[1] == []
            return len(responses) + 1
        finally:
            replica.shutdown()
            thread.join()


def check(origin, sessions, db, admin, meter):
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
    call(writer, "POST", "leads", 403, {"form_id":"expo", "email":"ignored@example.test"})
    call(writer, "POST", "leads", 422, {"form_id":"site", "email":"a@example.test", "org":"orbit"})
    raw(writer, "POST", "leads", 400, b'{"email":')
    raw(writer, "POST", "leads", 400, b'[]')
    call(writer, "POST", "leads", 422, {"form_id":"site"})
    call(sales, "PATCH", "leads/L42", 422, {"status":"invalid"})
    call(writer, "POST", "leads", 400, {"form_id":"site", "email":"invalid"})
    assert call(writer, "POST", "leads", 201, {"form_id":"site", "email":"test@example.test"}) is None
    assert raw(writer, "POST", "leads", 409, b'{"form_id":"site","email":"test@example.test"}') == {
        "error": "Lead conflicts with a uniqueness constraint"}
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
    checks += check_rate_limit(origin, sessions, db, admin, meter, {"site":"acme", "expo":"orbit"})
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
    raw(sales, "DELETE", "leads/L42", 204)
    assert call(sales, "GET", "leads") == []
    print(f"Passed {checks} HTTP checks.")
