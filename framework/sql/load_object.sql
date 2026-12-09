-- Write one object's results, all in one transaction (load.py runs these statements together).
-- {stage}  = this object's rows that passed every rule, with _action INSERT, UPDATE or SKIP
-- {failed} = this object's failed rows, one per business key and rule

-- 1. An error we already know about, failing again: update it. A new extract counts as a new attempt;
--    rerunning the same extract does not.
UPDATE {ctl}.ctl_load_error e
SET attempt_count     = e.attempt_count + CASE WHEN e.source_extract_id = '{extract_id}' THEN 0 ELSE 1 END,
    last_seen_run     = '{run_id}',
    run_id            = '{run_id}',
    source_extract_id = '{extract_id}',
    source_row        = f.source_row,
    error_message     = f.error_message,
    blocked_by_key    = f.blocked_by_key
FROM {ctl}.{failed} f
WHERE e.object = '{object}' AND e.business_key = f.business_key AND e.rule_id = f.rule_id
  AND e.status IN ('OPEN', 'REPORTED');

-- 2. A new error: add it as OPEN.
INSERT INTO {ctl}.ctl_load_error (object, business_key, source_extract_id, source_row, run_id, rule_id,
       category, error_message, blocked_by_key, status, first_seen_run, last_seen_run, attempt_count)
SELECT '{object}', f.business_key, '{extract_id}', f.source_row, '{run_id}', f.rule_id,
       f.category, f.error_message, f.blocked_by_key, 'OPEN', '{run_id}', '{run_id}', 1
FROM {ctl}.{failed} f
WHERE NOT EXISTS (SELECT 1 FROM {ctl}.ctl_load_error e
                  WHERE e.object = '{object}' AND e.business_key = f.business_key
                    AND e.rule_id = f.rule_id AND e.status IN ('OPEN', 'REPORTED'));

-- 3. A row that passes now: its open errors are RESOLVED.
UPDATE {ctl}.ctl_load_error e
SET status = 'RESOLVED', resolved_run = '{run_id}', resolved_by_extract = '{extract_id}'
FROM {ctl}.{stage} s
WHERE e.object = '{object}' AND e.business_key = s._bk AND e.status IN ('OPEN', 'REPORTED');

-- 4. Record state: replace the state of every key seen in this run, and keep only the failures.
DELETE FROM {ctl}.ctl_record_state
WHERE object = '{object}'
  AND (business_key IN (SELECT _bk FROM {ctl}.{stage})
       OR business_key IN (SELECT business_key FROM {ctl}.{failed}));

INSERT INTO {ctl}.ctl_record_state (object, target_table, business_key, state, rule_id, extract_id,
       last_run_id, updated_at)
SELECT '{object}', '{target_table}', business_key, max(state), min(rule_id), '{extract_id}', '{run_id}', {now}
FROM {ctl}.{failed}
GROUP BY business_key;

-- 5. Unchanged rows (SKIP) are not written.
DELETE FROM {ctl}.{stage} WHERE _action = 'SKIP';

-- 6. The MERGE: update the corrected rows, insert the new ones. The audit columns
--    (row_hash, loaded_from_extract, ...) are written in the same statement as the record.
MERGE INTO {tgt}.{table} USING {ctl}.{stage} s
ON {key_match}
WHEN MATCHED THEN UPDATE SET {update_set}
    row_hash = s.row_hash, loaded_from_extract = '{extract_id}', extract_date = '{extract_date}',
    last_run_id = '{run_id}', loaded_at = {now}, target_updated_at = {now}
WHEN NOT MATCHED THEN INSERT ({columns}, row_hash, loaded_from_extract, extract_date, last_run_id,
    loaded_at, target_updated_at)
VALUES ({s_columns}, s.row_hash, '{extract_id}', '{extract_date}', '{run_id}', {now}, {now});

-- 7. The run report line for this object.
INSERT INTO {ctl}.ctl_run_object (run_id, object, source_rows, inserted, updated, skipped, rejected, blocked)
VALUES ('{run_id}', '{object}', {source_rows}, {inserted}, {updated}, {skipped}, {rejected}, {blocked});
