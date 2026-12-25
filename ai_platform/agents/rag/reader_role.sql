-- Least-privilege role for the MCP servers. Run once as the database owner, after the ingestion and RAG
-- tables exist, then grant it to the login in the credit-agents-app-db Secret:
--   psql -v ON_ERROR_STOP=1 -f reader_role.sql -c 'grant credit_agents_reader to <login>'
do $$
begin
    if not exists (select 1 from pg_roles where rolname = 'credit_agents_reader') then
        create role credit_agents_reader nologin;
    end if;
end
$$;

grant usage on schema rag, ops, serving to credit_agents_reader;
grant select on rag.document_chunks, rag.corpus_state, ops.drift_reports, serving.metric_daily
    to credit_agents_reader;
