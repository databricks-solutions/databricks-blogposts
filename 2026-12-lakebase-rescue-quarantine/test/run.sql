-- Install everything and run the tests inside one transaction, then roll it all back.
-- Safe to run against any database: nothing is left behind, pass or fail.
-- Set the isolation level with -v isolation='repeatable read' (the default is read committed).
\set ON_ERROR_STOP on
\set QUIET on
\if :{?isolation}
\else
\set isolation 'read committed'
\endif
-- Under another schema name (test/run.sh with SCHEMA set), a real rescue schema would let a reference the
-- rename missed pass unnoticed, so refuse to run while one exists.
\if :{?schema}
\else
\set schema rescue
\endif
SELECT :'schema' <> 'rescue' AND to_regnamespace('rescue') IS NOT NULL AS rescue_in_the_way \gset
\if :rescue_in_the_way
DO $$ BEGIN RAISE EXCEPTION 'refusing to run: this database has a schema named rescue, so a missed rename could pass unnoticed'; END $$;
\endif
\echo 'library schema:' :schema
BEGIN ISOLATION LEVEL :isolation;
\ir ../rescue.sql
\ir ../examples/orders.sql
\ir test.sql
ROLLBACK;
