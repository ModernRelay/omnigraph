#!/usr/bin/env python3
"""A PARTIAL inventory of the net change between two `openapi.json` documents.

Usage: openapi-net-diff.py <base-sha> <head-sha> [<base-sha> <head-sha> ...]

Each input is an immutable git commit id; the script reads
`openapi.json` at that commit with `git show <sha>:openapi.json`, so the same
ids give the same output on any clone. It is run from the repository root.

It is an inventory, not a classifier. It reports, per pair, field-level
differences in the shapes it walks: operations, parameters (added, removed,
newly required, retyped), request-body and response schemas (properties added,
removed, retyped, newly required), enum values, status codes and media types.
It resolves `$ref` one level when it compares a body, so an inline schema and a
referenced schema that spell the same shape do not differ. Error-status bodies are compared once, through their named schema. It does NOT see
descriptions, `deprecated` flags, `allOf` composition beyond one flattening,
`oneOf` branches other than string enums, or any behaviour. The CI job uses
`oasdiff`, pinned, for classification; this script exists to make the
recorded measurement reproducible.
"""
import json
import subprocess
import sys

LIMIT = 30
METHODS = ("get", "post", "put", "patch", "delete", "head")


def load(sha):
    text = subprocess.run(["git", "show", f"{sha}:openapi.json"], check=True,
                          capture_output=True, text=True).stdout
    return json.loads(text)


def operations(doc):
    found = {}
    for path, item in doc["paths"].items():
        for method, op in item.items():
            if method in METHODS:
                found[f"{method.upper()} {path}"] = op
    return found


def deref(doc, schema):
    while isinstance(schema, dict) and "$ref" in schema:
        schema = doc["components"]["schemas"][schema["$ref"].rsplit("/", 1)[-1]]
    return schema


def flatten(doc, schema):
    """Properties, required set and enum of a schema, one allOf level merged."""
    schema = deref(doc, schema)
    props, required, enum = {}, set(), None
    for part in [schema] + [deref(doc, x) for x in schema.get("allOf", [])]:
        props.update(part.get("properties", {}))
        required |= set(part.get("required", []))
        enum = part.get("enum", enum)
        if enum is None and "oneOf" in part:
            enum = [x.get("const") or (x.get("enum") or [None])[0] for x in part["oneOf"]]
    return props, required, enum


def shape(doc, schema):
    schema = deref(doc, schema)
    keys = ("type", "format", "items", "oneOf", "anyOf", "nullable")
    return json.dumps({k: schema.get(k) for k in keys}, sort_keys=True)


def compare_schema(doc_a, doc_b, a, b, where, out):
    pa, ra, ea = flatten(doc_a, a)
    pb, rb, eb = flatten(doc_b, b)
    for name in sorted(set(pa) - set(pb)):
        out["properties removed"].append(f"{where}.{name}" + (" (required)" if name in ra else " (optional)"))
    for name in sorted(set(pb) - set(pa)):
        out["properties added"].append(f"{where}.{name}" + (" (required)" if name in rb else " (optional)"))
    for name in sorted(set(pa) & set(pb)):
        if shape(doc_a, pa[name]) != shape(doc_b, pb[name]):
            out["properties retyped"].append(f"{where}.{name}")
        compare_schema(doc_a, doc_b, pa[name], pb[name], f"{where}.{name}", out) if "properties" in deref(doc_b, pb[name]) else None
    for name in sorted(rb - ra):
        out["newly required"].append(f"{where}.{name}" + ("" if name in pa else " (new property)"))
    if ea and eb:
        for value in sorted(set(ea) - set(eb), key=str):
            out["enum values removed"].append(f"{where}:{value}")
        for value in sorted(set(eb) - set(ea), key=str):
            out["enum values added"].append(f"{where}:{value}")


def content(doc, holder):
    return {media: deref(doc, body.get("schema", {})) for media, body in holder.get("content", {}).items()}


def diff(doc_a, doc_b):
    out = {key: [] for key in (
        "operations removed", "operations added", "operationId changed",
        "parameters removed", "parameters added (optional)", "parameters added (required)",
        "parameters retyped or requirement changed",
        "request media removed", "request media added", "response statuses removed",
        "response statuses added", "response media removed", "response media added",
        "properties removed", "properties added", "properties retyped", "newly required",
        "enum values removed", "enum values added")}
    oa, ob = operations(doc_a), operations(doc_b)
    out["operations removed"] = sorted(set(oa) - set(ob))
    out["operations added"] = sorted(set(ob) - set(oa))
    for key in sorted(set(oa) & set(ob)):
        a, b = oa[key], ob[key]
        if a.get("operationId") != b.get("operationId"):
            out["operationId changed"].append(key)
        pa = {(p["name"], p["in"]): p for p in a.get("parameters", []) if "name" in p}
        pb = {(p["name"], p["in"]): p for p in b.get("parameters", []) if "name" in p}
        out["parameters removed"] += [f"{key} {x[1]}:{x[0]}" for x in sorted(set(pa) - set(pb))]
        for x in sorted(set(pb) - set(pa)):
            bucket = "parameters added (required)" if pb[x].get("required") else "parameters added (optional)"
            out[bucket].append(f"{key} {x[1]}:{x[0]}")
        for x in sorted(set(pa) & set(pb)):
            if bool(pa[x].get("required")) != bool(pb[x].get("required")) or \
               shape(doc_a, pa[x].get("schema", {})) != shape(doc_b, pb[x].get("schema", {})):
                out["parameters retyped or requirement changed"].append(f"{key} {x[1]}:{x[0]}")
        ra, rb = content(doc_a, a.get("requestBody", {})), content(doc_b, b.get("requestBody", {}))
        out["request media removed"] += [f"{key} {m}" for m in sorted(set(ra) - set(rb))]
        out["request media added"] += [f"{key} {m}" for m in sorted(set(rb) - set(ra))]
        for media in sorted(set(ra) & set(rb)):
            compare_schema(doc_a, doc_b, ra[media], rb[media], f"{key} request", out)
        sa, sb = a.get("responses", {}), b.get("responses", {})
        out["response statuses removed"] += [f"{key} {s}" for s in sorted(set(sa) - set(sb))]
        out["response statuses added"] += [f"{key} {s}" for s in sorted(set(sb) - set(sa))]
        for status in sorted(set(sa) & set(sb)):
            ma, mb = content(doc_a, sa[status]), content(doc_b, sb[status])
            out["response media removed"] += [f"{key} {status} {m}" for m in sorted(set(ma) - set(mb))]
            out["response media added"] += [f"{key} {status} {m}" for m in sorted(set(mb) - set(ma))]
            # Error bodies share one named schema, compared once below.
            for media in sorted(set(ma) & set(mb)) if status.startswith("2") else []:
                compare_schema(doc_a, doc_b, ma[media], mb[media], f"{key} {status}", out)
    # Named schemas, for properties no inspected operation reaches.
    sa, sb = doc_a["components"]["schemas"], doc_b["components"]["schemas"]
    out["schemas removed"] = sorted(set(sa) - set(sb))
    out["schemas added"] = sorted(set(sb) - set(sa))
    for name in sorted(set(sa) & set(sb)):
        compare_schema(doc_a, doc_b, sa[name], sb[name], f"schema {name}", out)
    return out


def main(argv):
    if len(argv) < 2 or len(argv) % 2:
        sys.exit(__doc__)
    for base, head in zip(argv[::2], argv[1::2]):
        print(f"## {base} -> {head}")
        result = diff(load(base), load(head))
        for key, values in result.items():
            values = sorted(set(values))
            shown = values[:LIMIT]
            more = f" (+{len(values) - LIMIT} more)" if len(values) > LIMIT else ""
            print(f"{key}: {len(values)}" + (f" {shown}{more}" if values else ""))
        print()


if __name__ == "__main__":
    main(sys.argv[1:])
