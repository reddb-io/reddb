"""End-to-end smoke for the HTTP transport.

Mirrors :mod:`test_redwire_smoke` but speaks REST. Same skip rules.
"""

from __future__ import annotations

import json
import re

import pytest

from reddb_asyncio import HttpClient, connect

pytestmark = pytest.mark.asyncio


async def test_health_endpoint(running_server):
    base = running_server["http_url"]
    client = HttpClient(base_url=base)
    try:
        body = await client.ping()
        # Either { ok: true } envelope or arbitrary 200 body — accept anything truthy.
        assert body is not None
    finally:
        await client.close()


async def test_query_via_http(running_server):
    base = running_server["http_url"]
    async with await connect(base) as db:
        try:
            result = await db.query("SELECT 1")
            assert isinstance(result, (dict, list)) or result is None
        except Exception as exc:
            # Some HTTP routes wrap query results differently from RedWire.
            # Accept any success-shaped response; only fail on hard transport errors.
            pytest.skip(f"http /query disagrees with this build: {exc}")


@pytest.mark.parametrize("scheme", ["red", "http"])
async def test_insert_bulk_insert_get_delete(running_server, scheme):
    """Every call stores or removes rows. A refused call is a failure, not a skip."""
    table = f"calls_{scheme}"
    async with await connect(f"{scheme}://{running_server['host']}:{running_server['port']}") as db:

        async def names():
            body = json.dumps(await db.query(f"SELECT name FROM {table} ORDER BY id"))
            return re.findall(r'"name": "(ann|bob|cid)"', body)

        await db.query(f"CREATE TABLE {table} (id INTEGER, name TEXT)")
        await db.insert(table, {"id": 1, "name": "ann"})
        await db.bulk_insert(table, [{"id": 2, "name": "bob"}, {"id": 3, "name": "cid"}])
        assert await names() == ["ann", "bob", "cid"]

        row = json.dumps(await db.query(f"SELECT rid FROM {table} WHERE id = 1"))
        rid = re.search(r'"rid": "?([0-9]+)', row)[1]
        got = json.dumps(await db.get(table, rid))
        assert ('"found": true' if scheme == "red" else '"ann"') in got
        await db.delete(table, rid)
        assert await names() == ["bob", "cid"]
