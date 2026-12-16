-- Одна проверяемая цепочка без открытого идентификатора и суммы.
SELECT 'ATM-' || left(encode(sha256(convert_to(f.atm_id,'UTF8')),'hex'),10) AS device,
       f.value_day, f.load_id, l.object_key AS source_file, s.row_no,
       a.artifact_id, left(a.sha256,12) AS sha_prefix, f.target=s.target AS same_amount
FROM core.fact_withdrawals f
JOIN staging.withdrawals s USING(load_id,atm_id,value_day,split)
JOIN metadata.load_log l USING(load_id)
JOIN raw.artifacts a USING(artifact_id)
WHERE l.status='success' AND l.object_key=a.object_key AND l.source_code=a.source_code
ORDER BY f.load_id,s.row_no LIMIT 1;
