"""HTTP client for fixture setup and black-box REST checks."""
import json
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

REST_PAGE_DEFAULTS = {"default_size": 25, "max_size": 1000}
LOCAL_HTTP = build_opener(ProxyHandler({}))


class Problem(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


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
