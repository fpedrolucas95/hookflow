INSERT INTO destination_control(destination,failures,open_until) VALUES(?1,1,CASE WHEN ?3>0 OR ?4=1 THEN ?2+max(?5,?3) ELSE 0 END)
ON CONFLICT(destination) DO UPDATE SET failures=failures+1,
 open_until=CASE WHEN failures+1>=?4 OR ?3>0 THEN ?2+max(?5,?3) ELSE open_until END
