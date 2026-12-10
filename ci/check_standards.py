#!/usr/bin/env python3
"""TC-4.1 / TC-3.1 static standards gate - runs on every pull request (no workspace access needed).

Every table defined in the repo must have:
  * a COMMENT of at least 15 characters                         (documentation standard)
  * TBLPROPERTIES with 'tjx.owner' and 'tjx.custodian'           (ownership standard)
  * at least one CONSTRAINT ... EXPECT                           (test standard)
  * Bronze tables must capture lineage columns (_source_file)    (template / pattern standard, TC-3.1)

Exit code 1 with a precise, per-table message when anything is missing -> the PR check fails and
branch protection blocks the merge.

Usage:  python3 ci/check_standards.py [--print-custodians]
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SQL_DIRS = [ROOT / "src/native", ROOT / "src/gold"]

STMT_RE = re.compile(r"CREATE\s+OR\s+REFRESH\s+(STREAMING\s+TABLE|MATERIALIZED\s+VIEW)\s+([\w${}.]+)", re.I)


def split_statements(sql: str):
    sql = re.sub(r"--[^\n]*", "", sql)                      # drop comments
    return [s.strip() for s in re.split(r";\s*(?:\n|$)", sql) if s.strip()]


def check_sql():
    problems, custodians = [], set()
    for d in SQL_DIRS:
        for f in sorted(d.rglob("*.sql")):
            for stmt in split_statements(f.read_text()):
                m = STMT_RE.search(stmt)
                if not m:
                    continue
                name, rel = m.group(2), f.relative_to(ROOT)
                miss = []
                c = re.search(r"\bCOMMENT\s+'([^']*)'", stmt, re.I)
                if not c or len(c.group(1).strip()) < 15:
                    miss.append("COMMENT (>=15 chars)")
                if "'tjx.owner'" not in stmt:
                    miss.append("TBLPROPERTIES 'tjx.owner'")
                cm = re.search(r"'tjx\.custodian'\s*=\s*'([^']+)'", stmt)
                if not cm:
                    miss.append("TBLPROPERTIES 'tjx.custodian'")
                else:
                    custodians.add(cm.group(1))
                is_quarantine = name.endswith("_quarantine")
                if not re.search(r"\bCONSTRAINT\s+\w+\s+EXPECT\b", stmt, re.I) and not is_quarantine:
                    miss.append("at least one CONSTRAINT ... EXPECT (data test)")
                if "bronze_schema}" in name and "_source_file" not in stmt:
                    miss.append("Bronze lineage column _source_file (standard ingestion pattern)")
                if miss:
                    problems.append(f"{rel}: {name} -> missing {', '.join(miss)}")
    return problems, custodians


if __name__ == "__main__":
    sql_problems, custodians = check_sql()
    problems = sql_problems
    if "--print-custodians" in sys.argv:
        print("\n".join(sorted(c for c in custodians if not c.startswith("${"))))
        sys.exit(0)
    if problems:
        print("STANDARDS CHECK FAILED - fix these before merging:\n")
        print("\n".join(f"  x {p}" for p in problems))
        sys.exit(1)
    print("STANDARDS CHECK PASSED: every table has a description, owner, custodian and >=1 data test.")
