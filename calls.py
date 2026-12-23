# The insert calls of the asyncio client of v1.62.24.
import asyncio, sys
from reddb_asyncio import connect

async def main():
    for uri in sys.argv[1:]:
        db = await connect(uri)
        t = "py_" + uri.split(":")[0]
        one = await db.insert(t, {"id": 1, "v": "x", "wide": 1e20})
        many = await db.bulk_insert(t, [{"id": 2, "v": "x"}, {"id": 3, "v": "x"}])
        rows = await db.query(f"SELECT id FROM {t} WHERE v = 'x' AND id > 0")
        wide = await db.query(f"SELECT id FROM {t} WHERE wide > 1e19")
        print("Python", uri, one, many, rows, wide)
        assert one["rid"] and many["affected"] == 2 and len(many["rids"]) == 2
        count = lambda r: len(r.get("rows") or r.get("records") or (r.get("result") or {}).get("records") or [])
        assert (count(rows), count(wide)) == (3, 1)
        await db.close()

asyncio.run(main())
