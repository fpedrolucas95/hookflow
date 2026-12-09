UPDATE deliveries SET state=CASE WHEN attempts>=max_attempts OR retry_deadline<=?1 THEN 'dead' ELSE 'pending' END,
 next_at=?1+5,updated_at=?1,lease_token=NULL,lease_until=NULL,last_error='lease expired; outcome unknown'
 WHERE state='running' AND lease_until<=?1
