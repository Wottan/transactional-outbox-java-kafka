\set ON_ERROR_STOP on
\getenv orders_runtime_password ORDERS_DB_RUNTIME_PASSWORD
\getenv orders_migrator_password ORDERS_DB_MIGRATOR_PASSWORD
\getenv inventory_runtime_password INVENTORY_DB_RUNTIME_PASSWORD
\getenv inventory_migrator_password INVENTORY_DB_MIGRATOR_PASSWORD

-- Serialize role/database creation in the maintenance database.
DO $$ BEGIN PERFORM pg_advisory_lock(4004, 1); END $$;

SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', requested.role_name, requested.password)
FROM (VALUES
    ('orders_runtime', :'orders_runtime_password'),
    ('orders_migrator', :'orders_migrator_password'),
    ('inventory_runtime', :'inventory_runtime_password'),
    ('inventory_migrator', :'inventory_migrator_password')
) AS requested(role_name, password)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = requested.role_name)
\gexec

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_roles role
        WHERE role.rolname IN ('orders_runtime', 'orders_migrator', 'inventory_runtime', 'inventory_migrator')
          AND (NOT role.rolcanlogin OR role.rolsuper OR role.rolcreaterole OR role.rolcreatedb
            OR role.rolreplication OR role.rolbypassrls
            OR EXISTS (SELECT 1 FROM pg_auth_members WHERE member = role.oid OR roleid = role.oid))
    ) THEN
        RAISE EXCEPTION 'Existing application roles have incompatible privileges or memberships';
    END IF;
END
$$;

SELECT 'CREATE DATABASE orders_db'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'orders_db')
\gexec
SELECT 'CREATE DATABASE inventory_db'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'inventory_db')
\gexec

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_database db JOIN pg_roles owner ON owner.oid = db.datdba
        WHERE db.datname IN ('orders_db', 'inventory_db')
          AND owner.rolname <> current_user
    ) THEN
        RAISE EXCEPTION 'Existing application database is not owned by the bootstrap administrator';
    END IF;
END
$$;

REVOKE CONNECT, TEMPORARY ON DATABASE orders_db, inventory_db, postgres, template1, template0 FROM PUBLIC;
GRANT CONNECT ON DATABASE orders_db TO orders_runtime, orders_migrator;
GRANT CONNECT ON DATABASE inventory_db TO inventory_runtime, inventory_migrator;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

\connect orders_db
DO $$ BEGIN PERFORM pg_advisory_lock(4004, 1); END $$;
CREATE SCHEMA IF NOT EXISTS orders_app AUTHORIZATION orders_migrator;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_namespace WHERE nspname = 'orders_app' AND nspowner = 'orders_migrator'::regrole
    ) THEN
        RAISE EXCEPTION 'orders_app schema owner differs from orders_migrator';
    END IF;
END
$$;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON SCHEMA orders_app FROM PUBLIC;
GRANT USAGE ON SCHEMA orders_app TO orders_runtime;
DO $$
BEGIN
    IF has_database_privilege('orders_runtime', current_database(), 'CREATE,TEMPORARY')
        OR has_database_privilege('orders_migrator', current_database(), 'CREATE,TEMPORARY')
        OR has_schema_privilege('orders_runtime', 'orders_app', 'CREATE')
        OR has_schema_privilege('orders_runtime', 'public', 'CREATE')
        OR has_schema_privilege('orders_migrator', 'public', 'CREATE') THEN
        RAISE EXCEPTION 'Existing orders grants exceed the bootstrap permission boundary';
    END IF;
END
$$;

\connect inventory_db
DO $$ BEGIN PERFORM pg_advisory_lock(4004, 1); END $$;
CREATE SCHEMA IF NOT EXISTS inventory_app AUTHORIZATION inventory_migrator;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_namespace WHERE nspname = 'inventory_app' AND nspowner = 'inventory_migrator'::regrole
    ) THEN
        RAISE EXCEPTION 'inventory_app schema owner differs from inventory_migrator';
    END IF;
END
$$;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON SCHEMA inventory_app FROM PUBLIC;
GRANT USAGE ON SCHEMA inventory_app TO inventory_runtime;
DO $$
BEGIN
    IF has_database_privilege('inventory_runtime', current_database(), 'CREATE,TEMPORARY')
        OR has_database_privilege('inventory_migrator', current_database(), 'CREATE,TEMPORARY')
        OR has_schema_privilege('inventory_runtime', 'inventory_app', 'CREATE')
        OR has_schema_privilege('inventory_runtime', 'public', 'CREATE')
        OR has_schema_privilege('inventory_migrator', 'public', 'CREATE') THEN
        RAISE EXCEPTION 'Existing inventory grants exceed the bootstrap permission boundary';
    END IF;
END
$$;