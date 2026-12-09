-- R-LOC-03 / R-AST-03: the address code must exist and be ACTIVE.
SELECT r._row_id,
       concat('Address code ', r.address_code, ' is inactive or does not exist') AS error_message
FROM {rows} r
LEFT JOIN tgt_address a ON a.address_code = r.address_code AND a.status = 'ACTIVE'
WHERE a.address_code IS NULL
