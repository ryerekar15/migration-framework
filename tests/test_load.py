"""Tests T1 to T4 (and T8) from the blueprint, on the tiny data in tests/fixtures/data.

The tiny extract: PG-2 points at a park that does not exist (PK-9), so PG-2 is
REJECTED and everything under it (PS-2, A-2, A-4 and their specs) is BLOCKED.
ext_002 fixes PG-2 and corrects PS-1's description.

Run (PowerShell, from the repo folder):
    wsl -u root -- bash scripts/run.sh -m pytest tests/test_load.py -v
"""


def errors(p):
    return {(o, k): (rule, status, blocked_by, attempts) for o, k, rule, status, blocked_by, attempts in p.query(
        "SELECT object, business_key, rule_id, status, blocked_by_key, attempt_count FROM {ctl}.ctl_load_error")}


def test_t1_second_run_writes_nothing(fresh):
    first = fresh.run("ext_001")
    assert first["location_playground"]["inserted"] == 1
    before = fresh.query("SELECT count(*) FROM {tgt}.tgt_location")[0][0]

    second = fresh.run("ext_001")
    assert all(c["inserted"] == 0 and c["updated"] == 0 for c in second.values())
    assert second["location_playspace"]["skipped"] == 1
    assert fresh.query("SELECT count(*) FROM {tgt}.tgt_location")[0][0] == before
    # the same extract again is not a new attempt
    assert {e[3] for e in errors(fresh).values()} == {1}


def test_t2_rejected_parent_blocks_its_children(fresh):
    fresh.run("ext_001")
    e = errors(fresh)
    assert e[("location_playground", "location_id=PG-2, site_id=CITY01")][0] == "R-LOC-02"
    assert e[("location_playspace", "location_id=PS-2, site_id=CITY01")][:3] == (
        "R-DEP-01", "OPEN", "location_id=PG-2, site_id=CITY01")
    assert e[("asset_play_apparatus", "asset_num=A-2, site_id=CITY01")][2] == "location_id=PS-2, site_id=CITY01"
    assert e[("asset_play_component", "asset_num=A-4, site_id=CITY01")][2] == "asset_num=A-2, site_id=CITY01"
    assert e[("location_spec", "location_id=PS-2, attr_id=SURFACE_TYPE")][0] == "R-SPC-03"
    assert e[("asset_spec", "asset_num=A-2, attr_id=FENCED")][0] == "R-SPC-03"
    assert len(e) == 6   # nothing else failed
    loaded = {r[0] for r in fresh.query("SELECT location_id FROM {tgt}.tgt_location")}
    assert "PS-1" in loaded and "PS-2" not in loaded


def test_t3_fixed_parent_loads_its_blocked_children(fresh):
    fresh.run("ext_001")
    report = fresh.run("ext_002")
    assert report["location_playground"]["inserted"] == 1
    assert report["location_playspace"]["inserted"] == 1        # PS-2, unblocked in the same run
    assert report["asset_play_component"]["inserted"] == 1      # A-4
    locations = {r[0] for r in fresh.query("SELECT location_id FROM {tgt}.tgt_location")}
    assert {"PG-2", "PS-2"} <= locations
    assert {status for _, status, _, _ in errors(fresh).values()} == {"RESOLVED"}
    assert fresh.query("SELECT count(*) FROM {ctl}.ctl_record_state")[0][0] == 0


def test_t4_correction_updates_one_row(fresh):
    fresh.run("ext_001")
    old_hash = fresh.query("SELECT row_hash FROM {tgt}.tgt_location WHERE location_id = 'PS-1'")[0][0]
    report = fresh.run("ext_002")
    assert report["location_playspace"]["updated"] == 1
    rows = fresh.query("SELECT description, row_hash, loaded_from_extract FROM {tgt}.tgt_location "
                       "WHERE location_id = 'PS-1'")
    assert len(rows) == 1                                        # no duplicate
    description, new_hash, extract = rows[0]
    assert description.endswith("(renewed)") and extract == "ext_002" and new_hash != old_hash


def test_t8_trailing_space_and_old_surface_name_are_fixed(fresh):
    fresh.run("ext_001")
    value = fresh.query("SELECT value FROM {tgt}.tgt_location_spec WHERE location_id = 'PS-1'")[0][0]
    assert value == "Engineered Wood Fibre"                     # was 'Cedar Weave '
