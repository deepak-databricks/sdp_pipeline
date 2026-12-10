#!/usr/bin/env python3
"""TC-4.3 'Slim CI': which tables changed in this PR, plus everything downstream of them?

Parses the SQL in src/native + src/gold, builds the dataset dependency graph straight from the
code (FROM / JOIN / STREAM references - the same references SDP uses to order the pipeline), then
returns the tables defined in the changed files plus all transitive downstream tables, fully
qualified for the target environment. The CI workflow passes the list to the pipeline as
`refresh_selection`, so only modified tables and their dependents are recomputed in staging.

Usage:
  python3 ci/changed_tables.py --catalog C --env stg  file1.sql file2.sql ...
  (pass the changed files from `git diff --name-only origin/main...HEAD`)
Prints a JSON array of table names ([] = no pipeline SQL changed).
"""
import argparse
import json
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent.parent
SQL_FILES = sorted((ROOT / "src/native").rglob("*.sql")) + sorted((ROOT / "src/gold").rglob("*.sql"))
DEF_RE = re.compile(r"CREATE\s+(?:OR\s+REFRESH\s+(?:STREAMING\s+TABLE|MATERIALIZED\s+VIEW)|TEMPORARY\s+VIEW)\s+([\w${}.]+)", re.I)
FLOW_RE = re.compile(r"CREATE\s+FLOW\s+\w+\s+AS\s+AUTO\s+CDC\s+INTO\s+([\w${}.]+)\s+FROM\s+STREAM\s*\(\s*([\w${}.]+)\s*\)", re.I)
REF_RE = re.compile(r"(?:FROM|JOIN)\s+(?:STREAM\s*\(\s*)?([\w${}.]+)", re.I)


def statements(path):
    sql = re.sub(r"--[^\n]*", "", path.read_text())
    return [s for s in re.split(r";\s*(?:\n|$)", sql) if s.strip()]


def build_graph():
    defined_in, upstream = {}, {}
    for f in SQL_FILES:
        for st in statements(f):
            fm = FLOW_RE.search(st)
            if fm:
                upstream.setdefault(fm.group(1), set()).add(fm.group(2))
                continue
            m = DEF_RE.search(st)
            if not m:
                continue
            name = m.group(1)
            defined_in[name] = f
            body = st[m.end():]
            upstream.setdefault(name, set()).update(r for r in REF_RE.findall(body) if r != name)
    downstream = {}
    for t, ups in upstream.items():
        for u in ups:
            downstream.setdefault(u, set()).add(t)
    return defined_in, downstream


def resolve(name, catalog, env):
    if "${" not in name:
        return None                                      # temporary view - not refreshable on its own
    layer = re.search(r"\$\{(\w+)_schema\}", name).group(1)
    return f"{catalog}.tjx_{env}_{layer}.{name.split('.')[-1]}"


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--env", required=True)
    ap.add_argument("files", nargs="*")
    a = ap.parse_args()
    defined_in, downstream = build_graph()
    changed = {pathlib.Path(f).resolve() for f in a.files}
    todo = [t for t, f in defined_in.items() if f.resolve() in changed]
    selected = set()
    while todo:
        t = todo.pop()
        if t in selected:
            continue
        selected.add(t)
        todo.extend(downstream.get(t, ()))
    out = sorted(filter(None, (resolve(t, a.catalog, a.env) for t in selected)))
    print(json.dumps(out))
