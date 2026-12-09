-- R-SPC-02: if the attribute has a domain, the value (after trim and value map) must be in it.
SELECT r._row_id,
       concat('Value ', r.value, ' is not in domain ', a.domain_id, ' for ', r.attr_id) AS error_message
FROM {rows} r
JOIN tgt_attribute a ON a.attr_id = r.attr_id
LEFT JOIN tgt_domain_value d ON d.domain_id = a.domain_id AND d.value = r.value
WHERE a.domain_id IS NOT NULL
  AND d.value IS NULL
