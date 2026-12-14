"""Run inside the disposable NetBird Management network namespace."""
import json
import os
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


TOKEN = Path("/token").read_text()
NAME = "PGWire qualification " + os.environ["NB_TEST_PHASE"]
RESULTS = {}


def request(method, path, payload=None):
    req = Request(
        "http://127.0.0.1/api/" + path,
        json.dumps(payload).encode() if payload is not None else None,
        {"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json"},
        method=method,
    )
    try:
        with urlopen(req, timeout=10) as response:
            body = response.read()
            return response.status, json.loads(body) if body else None, {}
    except HTTPError as error:
        diagnostic = {}
        if request_id := error.headers.get("X-Request-Id"):
            diagnostic["request_id"] = request_id
        return error.code, None, diagnostic


def check(label, method, path, payload=None, verify=lambda _: True):
    status, result, diagnostic = request(method, path, payload)
    ok = 200 <= status < 300 and verify(result)
    RESULTS[label] = {"status": status, "ok": ok, **diagnostic}
    return result if ok else None


def has_id(item):
    return isinstance(item, dict) and bool(item.get("id"))


def includes(items, key, value):
    return isinstance(items, list) and any(item.get(key) == value for item in items)


def collection_flow(path, payload, *, family=None, update=None, children=None, unpack_create=lambda item: item):
    family = family or path
    created = check(family + " create", "POST", path, payload,
                    lambda result: has_id(unpack_create(result)))
    if created is None:
        return
    item_id = unpack_create(created)["id"]
    item_path = f"{path}/{item_id}"
    check(family + " read", "GET", item_path,
          verify=lambda item: has_id(item) and item["id"] == item_id and item["name"] == payload["name"])
    check(family + " list created", "GET", path, verify=lambda items: includes(items, "id", item_id))
    if update is not None:
        check(family + " update", "PUT", item_path, update)
        check(family + " read update", "GET", item_path,
              verify=lambda item: has_id(item) and item.get("name") == update["name"])
    if children:
        children(item_id)
    check(family + " delete", "DELETE", item_path)
    check(family + " list deleted", "GET", path,
          verify=lambda items: items is None or (isinstance(items, list) and not includes(items, "id", item_id)))


for path in (
    "accounts", "users", "peers", "groups", "policies", "routes", "networks",
    "networks/routers", "dns/nameservers", "dns/zones", "setup-keys", "posture-checks",
    "events/audit", "reverse-proxies/clusters", "reverse-proxies/services",
    "reverse-proxies/domains", "reverse-proxies/proxy-tokens",
):
    check(path + " list", "GET", path, verify=lambda items: isinstance(items, list))
current = check("users/current read", "GET", "users/current", verify=has_id)
check("dns/settings read", "GET", "dns/settings", verify=lambda item: isinstance(item, dict))


def group_dependents(group_id):
    policy = {
        "name": NAME, "enabled": True, "source_posture_checks": [],
        "rules": [{"name": NAME, "enabled": True, "action": "accept", "bidirectional": True,
                   "protocol": "all", "sources": [group_id], "destinations": [group_id]}],
    }
    collection_flow("policies", policy, update={**policy, "name": NAME + " updated"})
    collection_flow("dns/nameservers", {
        "name": NAME, "description": "", "nameservers": [{"ip": "192.0.2.53", "ns_type": "udp", "port": 53}],
        "enabled": True, "groups": [group_id], "primary": True, "domains": [],
        "search_domains_enabled": False,
    })
    collection_flow("dns/zones", {
        "name": NAME, "domain": os.environ["NB_TEST_PHASE"] + ".pgwire.test", "enabled": True,
        "enable_search_domain": False, "distribution_groups": [group_id],
    })

    def network_dependents(network_id):
        resource = {"name": NAME, "address": "192.0.2.0/24", "enabled": True, "groups": [group_id]}
        collection_flow(f"networks/{network_id}/resources", resource, family="networks/resources",
                        update={**resource, "name": NAME + " updated"})

    collection_flow("networks", {"name": NAME}, update={"name": NAME + " updated"}, children=network_dependents)


collection_flow("groups", {"name": NAME, "peers": []}, update={"name": NAME + " updated", "peers": []},
                children=group_dependents)
collection_flow("setup-keys", {
    "name": NAME, "type": "one-off", "expires_in": 3600, "auto_groups": [], "usage_limit": 1,
})
proxy_tokens = "reverse-proxies/proxy-tokens"
token = check(proxy_tokens + " create", "POST", proxy_tokens,
              {"name": NAME, "expires_in": 1}, has_id)
if token:
    check(proxy_tokens + " list created", "GET", proxy_tokens,
          verify=lambda items: includes(items, "id", token["id"]))
    check(proxy_tokens + " revoke", "DELETE", f"{proxy_tokens}/{token['id']}")
    check(proxy_tokens + " list revoked", "GET", proxy_tokens,
          verify=lambda items: any(item["id"] == token["id"] and item["revoked"] for item in items))
collection_flow("posture-checks", {
    "name": NAME, "description": "Isolated compatibility fixture",
    "checks": {"nb_version_check": {"min_version": "0.25.0"}},
})
if current:
    collection_flow(f"users/{current['id']}/tokens", {"name": NAME, "expires_in": 1},
                    family="users/current/tokens",
                    unpack_create=lambda result: (result or {}).get("personal_access_token"))

print(json.dumps(RESULTS, sort_keys=True))
