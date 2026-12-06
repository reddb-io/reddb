"""Rebuild the offline flight directory from pinned public-domain snapshots."""
import csv
import io
import json
import math
import re
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path
from urllib.request import urlopen

AIRPORTS = "https://raw.githubusercontent.com/davidmegginson/ourairports-data/21987acd95a115b5eed0238bf2a7efc07dbfd767/"
PLACES = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/ca96624a56bd078437bca8184e78163e5039ad19/geojson/ne_10m_populated_places_simple.geojson"
OUTPUT = Path(__file__).resolve().parents[1] / "src" / "flight-directory.json"


def csv_rows(filename):
    with urlopen(AIRPORTS + filename) as response:
        return list(csv.DictReader(io.TextIOWrapper(response, encoding="utf-8-sig")))


def fold(name):
    return "".join(c for c in unicodedata.normalize("NFKD", name.casefold()) if not unicodedata.combining(c))


def main():
    with urlopen(PLACES) as response:
        places = json.load(response)["features"]
    capitals = defaultdict(list)
    for feature in places:
        p = feature["properties"]
        if p["adm0cap"] or p["capalt"]:
            for field in ("name", "nameascii", "namepar", "namealt", "ls_name"):
                if p[field]:
                    capitals[p["iso_a2"], fold(p[field])].append((p["latitude"], p["longitude"]))

    airports = [a for a in csv_rows("airports.csv")
                if a["continent"] in {"EU", "NA", "SA"} and a["municipality"].strip()
                and a["type"] in {"large_airport", "medium_airport", "small_airport", "seaplane_base"}]
    countries = {c["code"]: c["name"] for c in csv_rows("countries.csv")}
    iata_counts = Counter(a["iata_code"] for a in airports)
    reserved = {code for code, count in iata_counts.items() if code and count == 1}
    names = {}
    cities = {}
    codes = set()
    # Keep bookmarks, query history and the original five-city SQL sample compatible.
    legacy = {("Lisbon", "PT-11"), ("Madrid", "ES-MD"), ("Rome", "IT-62"),
              ("Oslo", "NO-32"), ("Paris", "FR-IDF")}
    for a in sorted(airports, key=lambda a: (a["type"] != "large_airport", a["id"])):
        region, country = a["iso_region"], a["iso_country"]
        raw = a["municipality"].strip()
        town = re.sub(r"\s+\([^()]+\)$", "", raw).strip() or raw
        town = names.setdefault((fold(town), region), town)
        label = town if (town, region) in legacy else f"{town} · {region}"
        lat, lon = float(a["latitude_deg"]), float(a["longitude_deg"])
        capital = any(abs(lat - y) < 0.8 and abs(lon - x) * math.cos(math.radians(lat)) < 0.8
                      for y, x in capitals[country, fold(town)])
        city = cities.setdefault(label, [country, False, []])
        city[1] |= capital
        if a["iata_code"] in reserved:
            code = a["iata_code"]
        else:
            code = a["ident"] if a["ident"] not in reserved else "OA-" + a["id"]
        assert code not in codes, code
        codes.add(code)
        city[2].append([code, a["name"], int(a["id"]), round(lat, 3), round(lon, 3), a["continent"]])
    assert len(codes) == len(airports)
    assert all(name in cities for name, _ in legacy)
    used = sorted({c[0] for c in cities.values()})
    with OUTPUT.open("w", encoding="utf-8", newline="\n") as out:
        out.write('{"countries":' + json.dumps({c: countries[c] for c in used}, ensure_ascii=False))
        out.write(',"cities":{\n')
        for i, (label, city) in enumerate(sorted(cities.items())):
            if i:
                out.write(",\n")
            out.write(json.dumps(label, ensure_ascii=False) + ":" +
                      json.dumps(city, ensure_ascii=False, separators=(",", ":")))
        out.write("\n}}\n")
    print(f"{len(cities):,} city/region entries, {len(codes):,} airports, {len(used)} countries and territories")


if __name__ == "__main__":
    main()
