-- Parent check, used by every object with "parents" in its config.
-- A parent that is already in the target passes (it may have loaded earlier in this run).
-- A parent that failed (REJECTED or BLOCKED) makes this row BLOCKED.
-- A parent that is nowhere fails with the object's rule_on_missing.
SELECT r._row_id,
       CASE WHEN f.business_key IS NOT NULL THEN '{rule_on_blocked}' ELSE '{rule_on_missing}' END AS rule_id,
       CASE WHEN f.business_key IS NOT NULL
            THEN concat('Parent ', f.business_key, ' did not load (', f.state, ')')
            ELSE concat('{column} ', r.{column}, ' does not exist in {parent_table}') END AS error_message,
       f.business_key AS blocked_by_key
FROM {rows} r
LEFT JOIN {parent_table} p ON {parent_match}
LEFT JOIN ctl_failed f ON f.target_table = '{parent_table}' AND f.business_key = {parent_bk}
WHERE r.{column} IS NOT NULL
  AND p.{parent_column} IS NULL
