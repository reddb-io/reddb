"""Differential JSON fuzzing. Replay with the printed seed and case count."""
import argparse
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import random
import subprocess

HERE = Path(__file__).resolve().parent
INVALID = object()
EDGES = [
    b"null", b"false", b"true", b"-0", b"9007199254740993", b"-9223372036854775808",
    b"18446744073709551615", b"1234567890123e7", b"5e-324", b"1e-400", b"-1e400",
    br'"\ud840\udc00"', br'"\ud800"', br'"\udfff"', br'{"a":0,"\u0061":1}',
    b'"\x00"', b'"\xed\xa0\x80"', b"[1,]", b"NaN", b"Infinity", b"-Infinity",
]


def reject(_):
    raise ValueError("non-finite literal")


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate decoded key")
    return obj


def number(token):
    try:
        return Decimal(token)
    except InvalidOperation:
        # A mutated exponent can exceed Decimal's range. Require exact text.
        return (Decimal, token)


def reference(raw):
    # Decimal compares exact values across different exponent and decimal spellings.
    # Tag booleans so Python's True == 1 cannot conceal a type change.
    def checked(value):
        if isinstance(value, str):
            value.encode("utf-8")  # reject lone surrogates, including object keys
        elif isinstance(value, bool):
            return (bool, value)
        elif isinstance(value, list):
            return [checked(item) for item in value]
        elif isinstance(value, dict):
            return {checked(k): checked(v) for k, v in value.items()}
        return value

    try:
        return checked(json.loads(raw.decode("utf-8"), parse_int=number, parse_float=number,
                                  parse_constant=reject, object_pairs_hook=unique))
    except ValueError:
        return INVALID


def document(rng, depth=0):
    kind = rng.randrange(4 if depth >= 4 else 6)
    if kind == 0:
        return rng.choice(EDGES)
    if kind == 1:
        return str(rng.getrandbits(rng.randrange(1, 193)) * rng.choice([-1, 1])).encode()
    if kind == 2:
        power = rng.choice([-400, -324, -308, -1, 0, 7, 20, 308, 309, rng.randint(-500, 500)])
        return f"{rng.randint(-99999999, 99999999)}.{rng.randrange(10**8)}e{power:+d}".encode()
    if kind == 3:
        chars = '中文𠮷👩‍💻e\u0301\x00\n\t"\\' + chr(rng.randrange(0x110000))
        return json.dumps("".join(rng.choices(chars, k=rng.randrange(15))),
                          ensure_ascii=rng.choice([True, False])).encode("utf-8", "surrogatepass")
    items = [document(rng, depth + 1) for _ in range(rng.randrange(4))]
    if kind == 4:
        return b"[" + b", ".join(items) + b"]"
    return b"{" + b",".join(rng.choice([b'"x"', br'"\u0078"', '"键"'.encode()]) + b":" + v
                            for v in items) + b"}"


def mutate(rng, raw):
    i = rng.randrange(len(raw) + 1)
    token = rng.choice([b"", b"\\", b'"', b"\n", b"\0", b"e", b"+", b",", rng.randbytes(1)])
    return raw[:i] + token + raw[i + rng.randrange(3):]


def run(seed, count):
    print(f"JSON differential --seed {seed} --cases {count}", flush=True)
    rng = random.Random(seed)
    cases = EDGES.copy()
    for _ in range(count):
        raw = document(rng)
        cases.extend((raw, mutate(rng, raw)))
    result = subprocess.run(
        ["cargo", "run", "--quiet", "--release", "--locked", "--example", "json_probe"],
        cwd=HERE, input=b"".join(raw.hex().encode() + b"\n" for raw in cases),
        stdout=subprocess.PIPE, check=True,
    )
    outputs = result.stdout.split(b"\n")
    if outputs.pop() != b"" or len(outputs) != len(cases):
        raise AssertionError("missing or extra probe output")
    accepted = 0
    for i, (raw, line) in enumerate(zip(cases, outputs)):
        expected = reference(raw)
        accepted += expected is not INVALID
        for name, output in zip(("utils/json", "serde_json"), line.split(b"\t"), strict=True):
            if (not output and expected is INVALID) or (
                output and expected is not INVALID and reference(output) == expected
            ):
                continue
            raise AssertionError(f"{name} case {i}, input={raw!r}, output={output!r}")
    print(f"{accepted} valid and {len(cases) - accepted} invalid cases matched both APIs")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=3408)
    parser.add_argument("--cases", type=int, default=5000)
    args = parser.parse_args()
    run(args.seed, args.cases)
