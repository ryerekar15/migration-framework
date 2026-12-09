-- R-GEN-01: a required field is empty (after trimming).
-- validate.py fills in the conditions from the object's "required" list.
SELECT _row_id,
       concat('Required field is empty: ', {first_empty_column}) AS error_message
FROM {rows}
WHERE {any_required_empty}
