"""Compares the pipeline's error table with the generator's answer files.

Run it after loading an extract (PowerShell, from the repo folder):
    wsl -u root -- bash scripts/run.sh scripts/check_answers.py ext_001
    wsl -u root -- bash scripts/run.sh scripts/check_answers.py ext_002

ext_001: every planted defect and every BLOCKED row must be in ctl_load_error
         with the right rule, and nothing else.
ext_002: the errors fixed by ext_002 must be RESOLVED, and the rows sent
         again unfixed must have attempt_count 2.
"""
import csv
import sys
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from framework.config import load_env, load_project  # noqa: E402

extract = sys.argv[1] if len(sys.argv) > 1 else "ext_001"
env = load_env(sys.argv[2] if len(sys.argv) > 2 else "local")
project = load_project("config/parks_assets")
ctl = project["control"]["schema"]
answers = Path(env["data_root"]) / "answers" / "parks_assets"
dsn = f"host={env['host']} port={env.get('port', 5432)} dbname={env['database']} user={env['user']} password={env['password']}"


def read(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


with psycopg.connect(dsn) as db:
    errors = db.execute(f"SELECT object, business_key, rule_id, status, first_seen_run, attempt_count "
                        f"FROM {ctl}.ctl_load_error").fetchall()
    first_run = db.execute(f"SELECT min(run_id) FROM {ctl}.ctl_run WHERE extract_id = 'ext_001'").fetchone()[0]

defects = read(answers / "ext_001" / "defects.csv")
blocked = read(answers / "ext_001" / "blocked.csv")
ok = True

if extract == "ext_001":
    expected = {(d["object"], d["business_key"], d["rule_id"]) for d in defects if d["rule_id"]}
    expected |= {(b["object"], b["business_key"], b["rule_id"]) for b in blocked}
    found = {(o, k, r) for o, k, r, _, first, _ in errors if first == first_run}
    missing, extra = expected - found, found - expected
    print(f"ext_001: {len(expected):,} errors expected, {len(found):,} found in ctl_load_error")
    for label, rows in (("MISSING (planted but not caught)", missing), ("EXTRA (caught but not planted)", extra)):
        if rows:
            ok = False
            print(f"  {label}: {len(rows)}")
            for r in sorted(rows)[:10]:
                print("    ", r)
else:
    rows = read(answers / "ext_002" / "expected.csv")
    by_key = {(o, k): (r, s, a) for o, k, r, s, _, a in errors}
    fixed = [x for x in rows if x["expected_action"] == "INSERT" and x["resolves_rule"]]
    not_resolved = [x for x in fixed if by_key.get((x["object"], x["business_key"]), ("", "NO ERROR ROW"))[1] != "RESOLVED"]
    again = [x for x in rows if x["expected_action"] == "REJECTED_AGAIN"]
    wrong_attempts = [x for x in again if by_key.get((x["object"], x["business_key"]), (0, 0, 0))[2] != 2]
    print(f"ext_002: {len(fixed):,} fixed or unblocked rows, {len(not_resolved)} still with an open error")
    print(f"         {len(again)} rows rejected again, {len(wrong_attempts)} without attempt_count 2")
    ok = not not_resolved and not wrong_attempts
    for x in (not_resolved + wrong_attempts)[:10]:
        print("    ", x["object"], x["business_key"], x["expected_action"])

print("PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
