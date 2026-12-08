UPDATE deliveries SET state=?1,next_at=?2,last_error=?3,updated_at=?4,lease_token=NULL,lease_until=NULL
 WHERE id=?5 AND state='running' AND lease_token=?6 AND lease_until>?4
