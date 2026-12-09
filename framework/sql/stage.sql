-- Stage one object: clean its source rows, then add a business key and a row hash.
-- stage.py fills in the names in curly brackets from the object's YAML file.
WITH cleaned AS (
    SELECT _row_id,
           {columns}              -- trimmed values, constants, defaults and value maps
    FROM src_{object}
)
SELECT cleaned.*,
       {business_key} AS _bk,     -- e.g. 'location_id=PS-0000001, site_id=CITY01'
       sha2({hash_input}, 256) AS row_hash   -- changes when any target column changes
FROM cleaned
