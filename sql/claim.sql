UPDATE deliveries SET state='running',updated_at=?1,lease_token=?2,lease_until=?1+60,attempts=attempts+1
WHERE id=(SELECT d.id FROM deliveries d LEFT JOIN destination_schedule s ON s.destination=d.destination
 WHERE d.state='pending' AND d.next_at<=?1 AND d.attempts<d.max_attempts AND d.retry_deadline>?1
 AND NOT EXISTS(SELECT 1 FROM destination_control c WHERE c.destination=d.destination AND c.paused=1)
 AND NOT EXISTS(SELECT 1 FROM endpoint_circuit c WHERE c.endpoint_key=d.endpoint_key AND c.open_until>?1)
 AND NOT EXISTS(SELECT 1 FROM deliveries r WHERE r.destination=d.destination AND r.state='running')
 ORDER BY coalesce(s.last_claim,0),d.next_at,d.id LIMIT 1)
RETURNING id,event_id,destination,attempts,max_attempts,lease_token,destination_snapshot,retry_deadline,retry_base,retry_cap,endpoint_key
