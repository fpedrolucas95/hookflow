INSERT INTO deliveries(id,event_id,destination,state,max_attempts,next_at,updated_at,destination_snapshot,parent_delivery_id,config_revision_snapshot,retry_deadline,retry_base,retry_cap,retry_window,endpoint_key)
SELECT ?1,event_id,destination,'pending',max_attempts,?2,?2,destination_snapshot,id,config_revision_snapshot,?2+retry_window,retry_base,retry_cap,retry_window,endpoint_key
FROM deliveries WHERE id=?3 AND state='delivered' AND destination_snapshot IS NOT NULL
