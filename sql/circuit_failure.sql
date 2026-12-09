INSERT INTO endpoint_circuit(endpoint_key,failures,open_until) VALUES(?1,1,CASE WHEN ?3>0 OR ?4=1 THEN ?2+max(?5,?3) ELSE 0 END)
ON CONFLICT(endpoint_key) DO UPDATE SET failures=failures+1,
 open_until=CASE WHEN open_until>0 OR failures+1>=?4 OR ?3>0 THEN ?2+max(?5,?3) ELSE open_until END
