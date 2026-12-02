from api import Problem, request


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
    call("anonymous", "GET", "leads", 401)
    assert call(sales, "GET", "leads/L42/form") == {"id": "site", "name": "Site"}
    assert [r["id"] for r in call(sales, "GET", "forms/site/leads?status=eq.new")] == ["L42"]
    assert call(other, "GET", "forms/site/leads", 404)
    assert call(other, "GET", "leads/L42", 404)
    assert call(sales, "GET", "leads/L42/notes") == [{"lead_id":"L42", "title":"Demo requested"}]
    assert call(sales, "GET", "forms/site/visits?from_ns=100&until_ns=200") == [
        {"metric":"site", "timestamp_ns":101, "value":2}]
    call(other, "GET", "forms/site/visits?from_ns=100&until_ns=200", 404)
    call(sales, "GET", "forms/site/visits", 400)
    assert call(sales, "GET", "leads/L42/tags") == [{"id": "vip", "label": "VIP"}]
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
