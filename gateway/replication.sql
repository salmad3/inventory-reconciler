-- Install once as cluster administrator in a dedicated database.
-- Replace reviewer with the service role. The worker gets a boolean only.
BEGIN;
CREATE ROLE review_monitor NOLOGIN;
GRANT pg_read_all_stats TO review_monitor;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO review_monitor;
CREATE SCHEMA review_guard AUTHORIZATION review_monitor;
REVOKE ALL ON SCHEMA review_guard FROM PUBLIC;
SET LOCAL ROLE review_monitor;

CREATE FUNCTION review_guard.ready(
    system_id text, node text, peer text, peer_port integer, standby boolean
) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
    SELECT system_identifier::text = system_id
       AND current_setting('cluster_name') = node
       AND current_setting('fsync') = 'on'
       AND pg_is_in_recovery() = standby
       AND CASE WHEN standby THEN
           pg_get_wal_replay_pause_state() = 'not paused'
           AND EXISTS (
               SELECT FROM pg_stat_wal_receiver
               WHERE status = 'streaming' AND sender_host = peer AND sender_port = peer_port
           )
       ELSE
           current_setting('synchronous_commit') = 'remote_apply'
           AND current_setting('synchronous_standby_names') = peer
           AND EXISTS (
               SELECT FROM pg_stat_replication r JOIN pg_stat_ssl s USING (pid)
               WHERE r.application_name = peer AND r.usename = peer
                 AND r.state = 'streaming' AND r.sync_state = 'sync'
                 AND s.ssl AND s.version = 'TLSv1.3' AND s.client_dn IS NOT NULL
           )
       END
    FROM pg_control_system()
$$;

REVOKE ALL ON FUNCTION review_guard.ready FROM PUBLIC;
GRANT USAGE ON SCHEMA review_guard TO reviewer;
GRANT EXECUTE ON FUNCTION review_guard.ready TO reviewer;
COMMIT;
