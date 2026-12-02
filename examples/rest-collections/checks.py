import json
import re
from urllib.request import Request

from api import LOCAL_HTTP, Problem, request


def check(origin, sessions):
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
    for args in ("limit=0", "limit=26", "limit=1&limit=2", "cursor=broken",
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
    call(writer, "POST", "leads", 400, {"form_id":"site", "email":"invalid"})
    assert call(writer, "POST", "leads", 201, {"form_id":"site", "email":"test@example.test"}) is None
    rows = call(sales, "GET", "forms/site/leads?email=eq.test%40example.test")
    assert len(rows) == 1
    key = rows[0]["id"]
    call(other, "PATCH", "leads/" + key, 404, {"status":"contacted"})
    call(sales, "PATCH", "leads/" + key, 204, {"status":"contacted"})
    assert call(sales, "GET", "leads/" + key)["status"] == "contacted"
    call(sales, "GET", "crm/deliveries", 405)
    call(sales, "POST", "crm/deliveries", 403)
    delivery, = call(worker, "POST", "crm/deliveries")
    assert delivery["payload"]["after"]["id"] == key
    assert delivery["payload"]["tenant"] == "acme"
    call(worker, "POST", "crm/deliveries/" + delivery["message_id"] + "/ack")
    assert call(worker, "POST", "crm/deliveries") == []
    call(sales, "DELETE", "leads/" + key, 204)
    call(sales, "GET", "leads/" + key, 404)
    print(f"Passed {checks} HTTP checks.")
