-- R-GEN-03: a value is longer than the object's max_length allows.
SELECT _row_id,
       concat('Value too long: ', {first_long_column}) AS error_message
FROM {rows}
WHERE {any_too_long}
