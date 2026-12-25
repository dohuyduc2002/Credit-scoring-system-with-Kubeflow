-- Role for the review API and worker: it reads and writes reviews and nothing else. Run once as the
-- database owner, then grant it to the login in the credit-review-app-db Secret:
--   psql -v ON_ERROR_STOP=1 -f writer_role.sql -c 'grant credit_agents_reviewer to <login>'
do $$
begin
    if not exists (select from pg_roles where rolname = 'credit_agents_reviewer') then
        create role credit_agents_reviewer nologin;
    end if;
end
$$;

grant usage on schema ops to credit_agents_reviewer;
grant select, insert, update on ops.credit_reviews to credit_agents_reviewer;
