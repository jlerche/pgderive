CREATE ROLE pgderive_fixture LOGIN REPLICATION PASSWORD 'local_fixture';
CREATE ROLE pgderive_restricted LOGIN REPLICATION PASSWORD 'local_restricted';
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO pgderive_fixture, pgderive_restricted;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_checkpoint() TO pgderive_fixture, pgderive_restricted;
CREATE TABLE public.orders (id bigint PRIMARY KEY, product_id bigint NOT NULL, amount bigint NOT NULL);
ALTER TABLE public.orders REPLICA IDENTITY FULL;
INSERT INTO public.orders VALUES (1, 1, 100);
GRANT CREATE ON DATABASE pgderive_fixture TO pgderive_fixture;
GRANT SELECT ON public.orders TO pgderive_fixture;
CREATE PUBLICATION pgderive_demo FOR TABLE public.orders;

CREATE ROLE pgderive_readonly LOGIN REPLICATION PASSWORD 'local_readonly';
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO pgderive_readonly;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_checkpoint() TO pgderive_readonly;
GRANT SELECT ON public.orders TO pgderive_readonly;

CREATE ROLE pgderive_health LOGIN PASSWORD 'local_health';
