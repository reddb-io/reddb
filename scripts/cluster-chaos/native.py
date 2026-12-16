"""Native model regressions. Verify values as multisets to expose duplicates."""

import json
from collections import Counter

START = 1796601600000000000
STEP = 600000000000
PET = dict(pet=1, tutor=1, nome="pet-1", tipo="cao", ficha=dict(vacinas=1), anexo="x")
SERIES = [dict(metric="venda_ms", value=i + 20, tags=dict(loja="sul", rota="pedidos"),
               timestamp={"$uint": str(START + i * STEP)}) for i in range(12)]
POINTS = ", ".join(
    f"""('venda_ms',{20+i},{{"rota":"pedidos","loja":"sul"}},{START+i*STEP})"""
    for i in range(12)
)
# Aggregate, full and narrow projections must agree on all three nodes.
TABLES = {
    "anexos": (
        "KV anexos",
        "INSERT INTO anexos KV (key,value) VALUES ('pedido-1','comprovante')",
        "key,value", [dict(key="pedido-1", value="comprovante")],
    ),
    "movimentos": (
        "HYPERTABLE movimentos TIME_COLUMN ts CHUNK_INTERVAL '1d'",
        f"INSERT INTO movimentos (ts,pedido,cents,tipo,comprovante) VALUES ({START},1,723,'venda','recibo')",
        "ts,pedido", [dict(ts={"$int": str(START)}, pedido=1, cents=723, tipo="venda", comprovante="recibo")],
    ),
    "pets": (
        "DOCUMENT pets", "INSERT INTO pets DOCUMENT VALUES (" + json.dumps(PET) + ")",
        "pet,nome", [dict(body=PET, pet=1, nome="pet-1")],
    ),
    "produtos": (
        "VECTOR produtos DIM 4 METRIC cosine",
        "INSERT INTO produtos VECTOR (dense,content) VALUES ([2,2,2,2],'sku-1')",
        "content", [dict(content="sku-1")],
    ),
    "vinculos": (
        "GRAPH vinculos", "INSERT INTO vinculos NODE (label,node_type,codigo) VALUES ('pet1','pet',1)",
        "label", [dict(label=f"pet{i}", codigo=i) for i in (1, 2, 3)],
    ),
    "latencia": (
        "TIMESERIES latencia", "INSERT INTO latencia (metric,value,tags,timestamp) VALUES " + POINTS,
        "metric,value", SERIES,
    ),
}
MORE_NODES = "INSERT INTO vinculos NODE (label,node_type,codigo) VALUES ('pet2','pet',2),('pet3','pet',3)"


def bag(records, fields):
    return Counter(json.dumps({key: row[key] for key in fields}, sort_keys=True) for row in records)


def check(query, event, node, phase):
    for name, (_, _, projection, expected) in TABLES.items():
        if name == "vinculos" and phase == "cluster":
            expected = expected[:1]
        for cols in ["COUNT(*)", "*", projection]:
            records = query(node, f"SELECT {cols} FROM {name}")
            event("native", node=node, phase=phase, table=name, projection=cols, rows=records)
            if cols == "COUNT(*)":
                assert len(records) == 1 and list(records[0].values()) == [len(expected)]
            else:
                fields = list(expected[0]) if cols == "*" else cols.split(",")
                assert bag(records, fields) == bag(expected, fields), (name, phase, node, cols)
                assert all("__reddb_shard_key" not in row for row in records)
