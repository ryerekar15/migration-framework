"""Checks the generated parks_assets data (Step 2's "It worked when" checks).

Run after the generator:  pytest tests/test_generator.py
Set DATA_DIR if the data is not in ./data.

Besides the four checks from the guide, it runs a tiny reference version of
the pipeline's rules in plain Python over the CSV files and confirms the
answer files list exactly the rows those rules reject or block.
"""
import csv
import json
import os
from collections import Counter, defaultdict
from pathlib import Path

import pytest

DATA = Path(os.environ.get("DATA_DIR", "data"))
LAND = DATA / "landing" / "parks_assets"
ANS = DATA / "answers" / "parks_assets"
PRE = DATA / "preload" / "parks_assets"

STATUS_MAP = {s: "NOT OPERATING" for s in
              ["DECOMMISSIONED", "BROKEN", "INACTIVE", "INVALID", "MISSING", "SEALED"]}
ALLOWED_STATUS = {"OPERATING", "NOT OPERATING", "PLANNED", "UNDER CONSTRUCTION"}
SURFACE_MAP = {"Wood Fibre": "Engineered Wood Fibre", "Cedar Weave Mulch": "Engineered Wood Fibre",
               "Cedar Weave": "Engineered Wood Fibre", "Rainbow Turf": "Rubber - Rainbow Turf"}
LOC_REQUIRED = ["location_id", "description", "status", "parent_location_id", "address_code"]
AST_REQUIRED = ["asset_num", "description", "status", "location_id", "address_code"]
SITE = "CITY01"


def read(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def extract(ext):
    names = ["domain_value", "attribute", "class", "class_spec", "location_playground", "location_playspace",
             "asset_play_apparatus", "asset_play_component", "location_spec", "asset_spec"]
    return {n: read(LAND / ext / f"{n}.csv") for n in names}


@pytest.fixture(scope="module")
def e1():
    return extract("ext_001")


@pytest.fixture(scope="module")
def ref(e1):
    domains = defaultdict(set)
    for r in e1["domain_value"]:
        domains[r["domain_id"]].add(r["value"])
    attrs = {r["attr_id"]: r for r in e1["attribute"]}
    class_attrs = defaultdict(set)
    for r in e1["class_spec"]:
        class_attrs[r["class_id"]].add(r["attr_id"])
    addresses = {r["address_code"]: r["status"] for r in read(PRE / "addresses.csv")}
    parks = {r["location_id"] for r in read(PRE / "parks.csv")}
    return dict(domains=domains, attrs=attrs, class_attrs=class_attrs, addresses=addresses, parks=parks)


# ---- the four checks from the guide ------------------------------------------
def test_ratios(e1):
    pg, ps = len(e1["location_playground"]), len(e1["location_playspace"])
    app, comp = len(e1["asset_play_apparatus"]), len(e1["asset_play_component"])
    for got, want in [(ps / pg, 1.4), (app / ps, 3.7), (comp / app, 1.65)]:
        assert abs(got - want) / want < 0.05, (got, want)
    loc_specs = Counter(r["location_id"] for r in e1["location_spec"])
    ast_specs = Counter(r["asset_num"] for r in e1["asset_spec"])
    assert 8 <= min(loc_specs.values()) and max(loc_specs.values()) <= 13
    assert 7 <= min(ast_specs.values()) and max(ast_specs.values()) <= 9


def test_parents_exist_for_clean_rows(e1, ref):
    bad_keys = {d["business_key"] for d in read(ANS / "ext_001" / "defects.csv") if d["category"] != "NONE"}
    pg = {r["location_id"] for r in e1["location_playground"]}
    ps = {r["location_id"] for r in e1["location_playspace"]}
    app = {r["asset_num"] for r in e1["asset_play_apparatus"]}
    lk = lambda k: f"location_id={k}, site_id={SITE}"
    ak = lambda k: f"asset_num={k}, site_id={SITE}"
    for r in e1["location_playground"]:
        assert lk(r["location_id"]) in bad_keys or r["parent_location_id"] in ref["parks"]
    for r in e1["location_playspace"]:
        assert lk(r["location_id"]) in bad_keys or r["parent_location_id"] in pg
    for r in e1["asset_play_apparatus"]:
        assert ak(r["asset_num"]) in bad_keys or r["location_id"] in ps
    for r in e1["asset_play_component"]:
        assert ak(r["asset_num"]) in bad_keys or (r["location_id"] in ps and r["parent_asset_num"] in app)


def test_not_operating_share(e1):
    locs = e1["location_playground"] + e1["location_playspace"]
    mapped = [STATUS_MAP.get(r["status"], r["status"]) for r in locs if r["status"]]
    share = mapped.count("NOT OPERATING") / len(mapped)
    assert 0.12 <= share <= 0.16, share


def test_answer_file_one_row_per_defect():
    defects = read(ANS / "ext_001" / "defects.csv")
    summary = json.loads((ANS / "ext_001" / "summary.json").read_text())
    assert len(defects) == summary["defect_rows"]
    assert len({d["defect_id"] for d in defects}) == len(defects)
    assert len({(d["object"], d["business_key"], d["defect_type"]) for d in defects}) == len(defects)


# ---- reference rules: the answer files match what the rules find -----------
def run_rules(ext, ref, loaded=None, earlier=None):
    """Applies the blueprint rules to one extract. loaded: keys already in the
    target from earlier runs. Returns (rejected {(object, key): rule}, blocked set, loaded keys)."""
    loaded = set(loaded or ())
    rejected, blocked = {}, set()
    lk = lambda k: f"location_id={k}, site_id={SITE}"
    ak = lambda k: f"asset_num={k}, site_id={SITE}"
    seen_in_file = set()
    for obj, kind in [("location_playground", "L"), ("location_playspace", "L"),
                      ("asset_play_apparatus", "A"), ("asset_play_component", "A")]:
        rows = ext[obj]
        key_col = "location_id" if kind == "L" else "asset_num"
        mk = lk if kind == "L" else ak
        req = LOC_REQUIRED if kind == "L" else AST_REQUIRED
        counts = Counter(r[key_col] for r in rows)
        for r in rows:
            seen_in_file.add(r[key_col])
        for r in rows:
            k = mk(r[key_col])
            if any(not r[c] for c in req):
                rejected[(obj, k)] = "R-GEN-01"
                continue
            if counts[r[key_col]] > 1:
                rejected[(obj, k)] = "R-GEN-02"
                continue
            if len(r["description"]) > 100:
                rejected[(obj, k)] = "R-GEN-03"
                continue
            status = STATUS_MAP.get(r["status"].strip(), r["status"].strip())
            assert status in ALLOWED_STATUS
            if kind == "L":
                parent = r["parent_location_id"]
                if obj == "location_playground":
                    ok_parent = parent in ref["parks"]
                    parent_known = ok_parent
                else:
                    ok_parent = lk(parent) in loaded
                    parent_known = ok_parent or parent in seen_in_file
                if not ok_parent:
                    if parent_known:
                        blocked.add((obj, k))
                    else:
                        rejected[(obj, k)] = "R-LOC-02"
                    continue
                if ref["addresses"].get(r["address_code"]) != "ACTIVE":
                    rejected[(obj, k)] = "R-LOC-03"
                    continue
            else:
                loc_ok = lk(r["location_id"]) in loaded
                par = r["parent_asset_num"]
                par_ok = (not par) or ak(par) in loaded
                if not loc_ok and r["location_id"] not in seen_in_file:
                    rejected[(obj, k)] = "R-AST-01"
                    continue
                if not par_ok and par not in seen_in_file:
                    rejected[(obj, k)] = "R-AST-02"
                    continue
                if not (loc_ok and par_ok):
                    blocked.add((obj, k))
                    continue
                if ref["addresses"].get(r["address_code"]) != "ACTIVE":
                    rejected[(obj, k)] = "R-AST-03"
                    continue
            loaded.add(k)
    owner_class = {}
    for source in ([earlier] if earlier else []) + [ext]:
        for obj, cls in [("location_playground", "PLAYGROUND"), ("location_playspace", "PLAYSPACE"),
                     ("asset_play_apparatus", "APPARATUS"), ("asset_play_component", "COMPONENT")]:
            for r in source[obj]:
                owner_class[r.get("asset_num") or r["location_id"]] = cls
    for obj, id_col, mk in [("location_spec", "location_id", lk), ("asset_spec", "asset_num", ak)]:
        for r in ext[obj]:
            k = f"{id_col}={r[id_col]}, attr_id={r['attr_id']}"
            if mk(r[id_col]) not in loaded:
                blocked.add((obj, k))
                continue
            cls = owner_class.get(r[id_col])
            if cls is not None and r["attr_id"] not in ref["class_attrs"][cls]:
                rejected[(obj, k)] = "R-SPC-01"
                continue
            dom = ref["attrs"][r["attr_id"]]["domain_id"]
            v = r["value"].strip()
            v = SURFACE_MAP.get(v, v) if r["attr_id"] == "SURFACE_TYPE" else v
            if dom and v not in ref["domains"][dom]:
                rejected[(obj, k)] = "R-SPC-02"
                continue
            loaded.add(k)
    return rejected, blocked, loaded


def test_answers_match_rules_ext_001(e1, ref):
    rejected, blocked, _ = run_rules(e1, ref)
    defects = read(ANS / "ext_001" / "defects.csv")
    want_rej = {(d["object"], d["business_key"]): d["rule_id"] for d in defects if d["category"] != "NONE"}
    assert rejected == want_rej
    want_blk = {(b["object"], b["business_key"]) for b in read(ANS / "ext_001" / "blocked.csv")}
    assert blocked == want_blk


def test_cosmetic_values_survive_in_csv(e1):
    values = [r["value"] for r in e1["location_spec"] + e1["asset_spec"]]
    assert "Cedar Weave " in values
    assert sum(v != v.strip() for v in values) > 100


def test_ext_002_expected_actions(e1, ref):
    _, _, loaded1 = run_rules(e1, ref)
    e2 = extract("ext_002")
    e2.update({n: e1[n] for n in ["domain_value", "attribute", "class", "class_spec"]})
    # the parent of a resent row may only be in ext_001 (loaded) or in ext_002
    rejected, blocked, loaded2 = run_rules(e2, ref, loaded1, earlier=e1)
    expected = read(ANS / "ext_002" / "expected.csv")
    assert not blocked
    for x in expected:
        key = (x["object"], x["business_key"])
        if x["expected_action"] == "REJECTED_AGAIN":
            assert key in rejected
        elif x["expected_action"] == "INSERT":
            assert key not in rejected and x["business_key"] not in loaded1 and x["business_key"] in loaded2
        else:  # UPDATE or SKIP: already loaded by ext_001
            assert key not in rejected and x["business_key"] in loaded1
    fixed = [d for d in read(ANS / "ext_001" / "defects.csv") if d["fixed_in_ext_002"] == "true"]
    # R-SPC-01 needs a class spec change by the migration team, so ext_002 leaves it open
    data = [d for d in read(ANS / "ext_001" / "defects.csv")
            if d["category"] == "DATA" and d["rule_id"] != "R-SPC-01"]
    assert 0.7 <= len(fixed) / len(data) <= 0.9


def test_class_tree(e1):
    parents = {r["class_id"]: r["parent_class_id"] for r in e1["class"]}
    assert parents == {"PARK": "", "PLAYGROUND": "PARK", "PLAYSPACE": "PLAYGROUND",
                       "APPARATUS": "PLAYSPACE", "COMPONENT": "APPARATUS"}
