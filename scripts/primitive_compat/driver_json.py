"""Feed real RedWire query payloads to RedDB and compare the resulting document bytes."""
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "drivers/python-asyncio/src"))
from reddb_asyncio.redwire import encode_query_with_params

# The expected bytes are independent of the encoders and the database.
# JS gets only representable numbers. The last case uses the Python integer path.
CASES = [
    ({"😀": 1, "Ａ": 2, "中": "𠮷", "a": "👩‍💻"}, '{"a":"👩‍💻","中":"𠮷","Ａ":2,"😀":1}'),
    ({"é": [3, {"z": 1, "a": 2}, 1], "e\u0301": "\b\f\x1f"},
     r'{"é":"\b\f\u001f","é":[3,{"a":2,"z":1},1]}'),
    ({"2": -0.0, "10": 1e20, "raw": ":base64:Zm9v"},
     '{"10":100000000000000000000,"2":0,"raw":":base64:Zm9v"}'),
    ({"n": [9007199254740991, {"$int": "9007199254740993"}, False, None]},
     '{"n":[9007199254740991,{"$int":"9007199254740993"},false,null]}'),
]
WIDE = ({"z": 2**64 - 1, "a": 2**53 + 1}, '{"a":9007199254740993,"z":18446744073709551615}')


def check(driver, frames, cases):
    if len(frames) != len(cases):
        raise AssertionError(f"{driver}: missing or extra frames")
    result = subprocess.run(
        ["cargo", "run", "--quiet", "--locked", "--release", "--example", "json_probe",
         "--", "--redwire"], cwd=HERE, check=True, stdout=subprocess.PIPE,
        input=b"".join(frame.hex().encode() + b"\n" for frame in frames),
    )
    expected = b"".join(raw.encode() + b"\n" for _, raw in cases)
    if result.stdout != expected:
        raise AssertionError(f"{driver}: {result.stdout!r} != {expected!r}")
    print(f"{driver}: {len(frames)} JSON v1 payloads matched")


if __name__ == "__main__":
    for driver in ["drivers/js/src/redwire.js", "drivers/js-client/src/redwire-core.js"]:
        script = """
            import { readFileSync } from 'node:fs'
            const { encodeQueryWithParams } = await import('./' + process.argv[1])
            for (const doc of JSON.parse(readFileSync(0, 'utf8'))) {
                console.log(Buffer.from(encodeQueryWithParams('SELECT $1', [doc])).toString('hex'))
            }
        """
        output = subprocess.check_output(
            ["node", "--input-type=module", "-e", script, driver], cwd=ROOT,
            input=json.dumps([obj for obj, _ in CASES]), text=True, encoding="utf-8",
        )
        check(driver, [bytes.fromhex(line) for line in output.splitlines()], CASES)
    cases = [*CASES, WIDE]
    check("python-asyncio", [encode_query_with_params("SELECT $1", [obj]) for obj, _ in cases], cases)
