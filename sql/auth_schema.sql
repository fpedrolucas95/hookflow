CREATE TABLE admin_account(singleton INTEGER PRIMARY KEY CHECK(singleton=1),salt BLOB NOT NULL CHECK(length(salt)=32),password_hash BLOB NOT NULL CHECK(length(password_hash)=32));
CREATE TABLE admin_sessions(id TEXT PRIMARY KEY,token_hash BLOB NOT NULL UNIQUE CHECK(length(token_hash)=32),created_at INTEGER NOT NULL,expires_at INTEGER NOT NULL CHECK(expires_at>created_at));
CREATE INDEX admin_sessions_expiry ON admin_sessions(expires_at);
PRAGMA user_version = 10;
