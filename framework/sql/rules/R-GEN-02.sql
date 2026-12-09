-- R-GEN-02: the same business key appears more than once in this extract.
-- Every copy fails, because we cannot know which one is right.
SELECT r._row_id,
       concat('Business key appears ', d.copies, ' times in this extract') AS error_message
FROM {rows} r
JOIN (SELECT _bk, count(*) AS copies FROM {rows} GROUP BY _bk HAVING count(*) > 1) d
  ON d._bk = r._bk
