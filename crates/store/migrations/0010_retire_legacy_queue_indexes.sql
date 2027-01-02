-- Queue eligibility is indexed on lane heads. The older jobs indexes still
-- get maintained on every append, lease and completion and can draw the
-- planner into scanning a deep backlog before joining it to the heads.
DROP INDEX jobs_ready;
DROP INDEX jobs_app;
