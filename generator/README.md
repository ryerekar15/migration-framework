# Dummy data generator (Step 2)

`generate.py` makes the parks_assets test data for the pipeline, with known errors planted on purpose. It also writes answer files that list every planted error, so tests can check that the pipeline catches exactly those rows.

```
python generator/generate.py --dataset parks_assets --scale 1 --seed 42 --out data/
pytest tests/test_generator.py
```

Scale 1 takes about 30 seconds and makes about 7 MB. Run it inside WSL2 on Windows, like the rest of the Spark work (Spark on plain Windows can't write files without extra setup). The same seed always gives byte-identical files.

## What it makes

```
data/
  preload/parks_assets/      parks.csv (700), addresses.csv (3,000, 5% INACTIVE)
  landing/parks_assets/
    ext_001/                 full snapshot with planted errors, plus extract.json
    ext_002/                 corrected rows only, plus extract.json
  answers/parks_assets/
    ext_001/defects.csv      one row per planted error
    ext_001/blocked.csv      every row that should be BLOCKED because a parent failed
    ext_001/summary.json     expected counts per object (source, loaded, rejected, blocked)
    ext_002/expected.csv     every ext_002 row with the action the pipeline should take
    ext_002/summary.json
```

Files in each extract folder (load order): domain_value, attribute, class, class_spec, location_playground, location_playspace, asset_play_apparatus, asset_play_component, location_spec, asset_spec. The classes form a tree that follows the hierarchy: PARK at the top, then PLAYGROUND, PLAYSPACE, APPARATUS and COMPONENT, each the parent of the next. Parks are in the pre-load, not in the extract. site_id and class_id are not in the files: the object config adds them as constants (CITY01).

| Object | Rows in ext_001 |
| --- | --- |
| location_playground | 1,003 |
| location_playspace | 1,387 |
| asset_play_apparatus | 5,051 |
| asset_play_component | 8,274 |
| location_spec | 24,905 |
| asset_spec | 106,674 |

## Planted errors in ext_001

| Rule | Category | What was planted | Count |
| --- | --- | --- | --- |
| R-GEN-01 | DATA | status, description or (assets) location_id left empty | 33 |
| R-GEN-02 | DATA | the same key twice in one file (both rows fail) | 13 keys |
| R-GEN-03 | DATA | description longer than 100 characters | 13 |
| R-LOC-02 | DATA | parent location that does not exist (PK-9..., PG-9...) | 6 |
| R-LOC-03 | LOAD | inactive address code on a location | 12 |
| R-AST-01 | DATA | asset location that does not exist (PS-9...) | 13 |
| R-AST-02 | DATA | component parent asset that does not exist (A-9...) | 8 |
| R-AST-03 | LOAD | inactive address code on an asset | 66 |
| R-SPC-01 | DATA | attribute not in the class (MANUFACTURER on a location, WARD on an asset) | 106 |
| R-SPC-02 | DATA | value outside the domain (Unknown, TBD, N/A, Other, See notes, Y) | 257 |
| none | NONE | trailing spaces and old surface names ('Cedar Weave ', Wood Fibre, Rainbow Turf): must load after trim and value map | 2,558 |

Failures cascade: 5,863 rows are BLOCKED (R-DEP-01 for records, R-SPC-03 for specs of an owner that did not load). Every record defect type appears at least 3 times per object, so small scales still show every rule.

## ext_002 (corrected rows only)

- Fixes 287 DATA errors, 84% of the fixable ones. The 106 R-SPC-01 errors stay open: they need a class spec change by the migration team. LOAD errors (inactive addresses) are not sent: the migration team fixes those.
- Resends the BLOCKED children of each fixed row, so they load in the same run (test T3).
- For a fixed spec, resends the owner's whole spec set: unchanged rows should SKIP, and 3 unfixed bad rows come again (REJECTED_AGAIN, test T9: attempt_count 2).
- Changes the description of 26 loaded records (" (renewed)"), which should UPDATE (test T4).

## Answer file columns

- `defects.csv`: defect_id, object, business_key (as in ctl_load_error), source_row (data row number in the CSV, 1 = first row after the header), defect_type, rule_id, category, column, bad_value, expected_result, fixed_in_ext_002.
- `blocked.csv`: object, business_key, source_row, rule_id, blocked_by_key (the direct parent), root_cause_key and root_cause_defect_id (the row that really failed), unblocked_in_ext_002.
- `expected.csv` (ext_002): object, business_key, source_row, reason (FIX, UNBLOCKED, CORRECTION, SPEC_SET_RESEND, NOT_FIXED), expected_action (INSERT, UPDATE, SKIP, REJECTED_AGAIN), defect_id, resolves_rule.

## Config notes for Step 3

- surface_map needs "Cedar Weave" as a source value too. After trim, 'Cedar Weave ' becomes "Cedar Weave", and the blueprint's map lists only "Cedar Weave Mulch".
- Required fields used by the answer files: locations need location_id, description, status, parent_location_id and address_code; assets need asset_num, description, status, location_id and address_code. Description max length is 100.
- Rules run in this order per row: R-GEN-01, R-GEN-02, R-GEN-03, then parent checks, then the address check. A row gets only its first failing rule.

## Bigger scales (later)

`--scale 50` or `--scale 300` writes a folder of part files per object instead of one CSV. Run those as a Glue job with `--out s3://<bucket>/` and `--additional-python-modules faker==40.69.0`. ID numbering uses a few global sorts, which Spark runs on one worker; that is fine up to scale 300 but is the first thing to change if it gets slow. ext_003 and ext_004 are not built yet.
