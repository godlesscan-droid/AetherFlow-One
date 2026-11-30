#!/usr/bin/env bash
set -Eeuo pipefail

export PGHOST=/var/run/postgresql
export PGDATABASE=aetherflow_one
export PGUSER=$(id -un)

psql -X -v ON_ERROR_STOP=1 <<'SQL'
DO $$
DECLARE
    t text;
    p record;
    b bigint;
    current_bucket bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(20261127);

    current_bucket :=
        floor(extract(epoch from now()) / 900)::bigint * 900;

    FOREACH t IN ARRAY ARRAY[
        'trades',
        'funding',
        'open_interest',
        'liquidations'
    ]
    LOOP
        FOR i IN -1..8 LOOP
            b := current_bucket + i * 900;

            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I
                 PARTITION OF %I
                 FOR VALUES FROM (%L) TO (%L)',
                t || '_p_' || b,
                t,
                to_timestamp(b),
                to_timestamp(b+900)
            );
        END LOOP;

        FOR p IN
            SELECT c.relname AS name
            FROM pg_inherits h
            JOIN pg_class c ON c.oid=h.inhrelid
            WHERE h.inhparent=to_regclass(t)
        LOOP
            IF p.name ~ ('^' || t || '_p_[0-9]+$')
            THEN
                IF substring(p.name FROM '[0-9]+$')::bigint
                    + 900 < current_bucket - 7200
                    AND to_timestamp(substring(p.name FROM '[0-9]+$')::bigint + 900) <= (SELECT processed_until FROM rollup_cursor WHERE id=1)
                THEN
                    EXECUTE format('DROP TABLE %I',p.name);
                END IF;
            END IF;
        END LOOP;
    END LOOP;
END $$;
SQL
