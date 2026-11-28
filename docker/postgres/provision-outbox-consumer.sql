-- Run once as an authorized database administrator AFTER V5. Never run at API startup.
-- Supply OUTBOX_CONSUMER_DB_PASSWORD in the administrator's environment.
\set ON_ERROR_STOP on
\getenv consumer_password OUTBOX_CONSUMER_DB_PASSWORD
BEGIN;
CREATE ROLE crud_event_consumer LOGIN PASSWORD :'consumer_password'
    NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
GRANT CONNECT ON DATABASE crud_rest_apis TO crud_event_consumer;
GRANT USAGE ON SCHEMA app TO crud_event_consumer;
GRANT SELECT, INSERT ON app.processed_event TO crud_event_consumer;
ALTER ROLE crud_event_consumer SET statement_timeout = '5s';
ALTER ROLE crud_event_consumer SET lock_timeout = '1s';
ALTER ROLE crud_event_consumer SET idle_in_transaction_session_timeout = '10s';
COMMIT;