-- R-SPC-01: the attribute must be defined for the owner's class (in class_spec).
SELECT r._row_id,
       concat('Attribute ', r.attr_id, ' is not defined for class ', o.class_id) AS error_message
FROM {rows} r
JOIN {owner_table} o ON o.{owner_id} = r.{owner_id} AND o.site_id = r.site_id
LEFT JOIN tgt_class_spec cs
       ON cs.class_id = o.class_id AND cs.attr_id = r.attr_id AND cs.object_type = '{object_type}'
WHERE cs.attr_id IS NULL
