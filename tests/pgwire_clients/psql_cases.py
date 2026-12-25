"""Portable SQL and psql actions shared by RedDB and PostgreSQL controls."""

from vocabulary_cases import CONDITIONAL_FORMS, FETCH_FIRST_FORM, STRING_SEARCH_FORMS

# Each case has its own table names and runs in its own psql session.
# The optional third tuple field is the expected SQLSTATE for an error case.
CASES = [
    ("select_distinct_on_rows_and_pagination", """
        WITH items (account, score) AS (VALUES (1,10),(1,11),(2,7),(2,8),(NULL,4),(NULL,3))
        SELECT DISTINCT ON (account) score AS chosen FROM items
        ORDER BY account NULLS LAST, score DESC OFFSET 1 LIMIT 2;
    """),
    ("select_grouping_sets_totals", r"""
        \pset tuples_only off
        WITH items (account, score) AS (VALUES (1,10),(1,11),(2,7))
        SELECT account, count(*), sum(score) AS total FROM items
        GROUP BY GROUPING SETS ((account),()) ORDER BY account NULLS LAST;
    """),
    ("select_cross_join_lateral_rows", r"""
        CREATE TABLE matrix_lateral_left (id INTEGER PRIMARY KEY);
        CREATE TABLE matrix_lateral_right (id INTEGER PRIMARY KEY, parent_id INTEGER, score INTEGER);
        INSERT INTO matrix_lateral_left VALUES (1), (2), (3);
        INSERT INTO matrix_lateral_right VALUES (1,1,5), (2,1,8), (3,2,6);
        SELECT l.id, x.chosen
        FROM matrix_lateral_left AS l CROSS JOIN LATERAL (
            SELECT r.score + l.id AS chosen FROM matrix_lateral_right AS r
            WHERE r.parent_id = l.id ORDER BY r.score DESC LIMIT 1
        ) AS x ORDER BY l.id;
        SELECT l.id, x.delta
        FROM matrix_lateral_left AS l CROSS JOIN LATERAL (
            SELECT l.id - $1::integer AS delta WHERE l.id > $1::integer
        ) AS x ORDER BY l.id \bind 1 \g
    """),
    ("select_using_two_keys_and_wildcard", r"""
        \pset tuples_only off
        CREATE TABLE matrix_using_left (label text, bucket integer, item integer);
        CREATE TABLE matrix_using_right (label text, bucket integer, item integer);
        INSERT INTO matrix_using_left VALUES ('left',1,1),('null left',1,NULL),('left only',2,1);
        INSERT INTO matrix_using_right VALUES ('right',1,1),('null right',1,NULL),('right only',3,1);
        SELECT * FROM matrix_using_left l JOIN matrix_using_right r USING (item,bucket) ORDER BY item;
        SELECT l.label AS outer_label, r.label AS inner_label
        FROM matrix_using_left l JOIN matrix_using_right r USING (item,bucket);
    """),
    ("select_full_join_null_extension", """
        CREATE TABLE matrix_full_left (id integer PRIMARY KEY, label text, item integer);
        CREATE TABLE matrix_full_right (id integer PRIMARY KEY, label text, item integer);
        INSERT INTO matrix_full_left VALUES (1,'left',NULL),(2,'shared left',7),(4,'left only',8);
        INSERT INTO matrix_full_right VALUES (1,'right',NULL),(2,'shared right',7),(3,'right only',9);
        SELECT l.id AS l_id, r.id AS r_id, l.label AS l_label, r.label AS r_label
        FROM matrix_full_left l FULL OUTER JOIN matrix_full_right r ON l.item=r.item
        ORDER BY l.id NULLS LAST, r.id NULLS LAST;
        SELECT l.id AS l_id, r.id AS r_id
        FROM matrix_full_left l FULL OUTER JOIN matrix_full_right r ON l.item=r.item
        WHERE l.id IS NULL ORDER BY r.id;
    """),
    ("select_left_lateral_null_extension", r"""
        CREATE TABLE matrix_left_lateral (id integer PRIMARY KEY);
        INSERT INTO matrix_left_lateral VALUES (1),(2),(3);
        SELECT l.id AS l_id, x.id AS x_id
        FROM matrix_left_lateral l LEFT JOIN LATERAL (
            SELECT l.id WHERE l.id > $1::integer
        ) AS x ON true ORDER BY l.id \bind 1 \g
    """),
    ("correlated_scalar_cardinality", """
        CREATE TABLE matrix_scalar_outer (id integer PRIMARY KEY);
        CREATE TABLE matrix_scalar_inner (id integer PRIMARY KEY, parent integer);
        INSERT INTO matrix_scalar_outer VALUES (1);
        INSERT INTO matrix_scalar_inner VALUES (2,1),(3,1);
        SELECT (SELECT i.id FROM matrix_scalar_inner AS i WHERE i.parent=o.id) AS scalar
        FROM matrix_scalar_outer AS o;
    """, "21000"),
    ("connect", "SELECT 42 AS answer;"),
    ("pagination_unbounded", """
        CREATE TABLE matrix_page (id INTEGER PRIMARY KEY, bucket INTEGER);
        INSERT INTO matrix_page VALUES (1, 0), (2, 0), (3, 1);
        SELECT ALL bucket FROM matrix_page ORDER BY id OFFSET 1 LIMIT ALL;
        SELECT ALL bucket FROM matrix_page ORDER BY id LIMIT NULL;
        SELECT id FROM matrix_page ORDER BY id LIMIT 1 OFFSET NULL ROWS;
        SELECT id FROM matrix_page ORDER BY id FETCH FIRST NULL ROWS ONLY OFFSET 1;
        SELECT ALL l.bucket FROM matrix_page l INNER JOIN matrix_page r ON l.id = r.id
            ORDER BY l.id OFFSET NULL LIMIT ALL;
        SELECT l.id FROM matrix_page l INNER JOIN matrix_page r ON l.id = r.id
            ORDER BY l.id LIMIT ALL OFFSET 2;
        PREPARE page(bigint, bigint) AS
            SELECT id FROM matrix_page ORDER BY id LIMIT $1 OFFSET $2;
        EXECUTE page(NULL, 1);
        EXECUTE page(1, NULL);
        EXECUTE page(0, NULL);
        PREPARE joined_page(bigint, bigint) AS
            SELECT l.id FROM matrix_page l INNER JOIN matrix_page r ON l.id = r.id
            ORDER BY l.id FETCH NEXT $1 ROWS ONLY OFFSET $2;
        EXECUTE joined_page(NULL, 1);
        EXECUTE joined_page(1, NULL);
    """),
    ("pagination_duplicate_limit", "SELECT 1 LIMIT ALL FETCH FIRST ROW ONLY;", "42601"),
    ("pagination_duplicate_offset", "SELECT 1 OFFSET NULL FETCH FIRST ROW ONLY OFFSET 0;", "42601"),
    ("pagination_duplicate_join_limit", """
        CREATE TABLE matrix_page_invalid (id INTEGER PRIMARY KEY);
        SELECT l.id FROM matrix_page_invalid l INNER JOIN matrix_page_invalid r ON l.id = r.id
            LIMIT ALL FETCH FIRST ROW ONLY;
    """, "42601"),
    ("pagination_duplicate_join_offset", """
        CREATE TABLE matrix_page_invalid_offset (id INTEGER PRIMARY KEY);
        SELECT l.id FROM matrix_page_invalid_offset l INNER JOIN matrix_page_invalid_offset r
            ON l.id = r.id OFFSET NULL OFFSET 1;
    """, "42601"),
    ("crud", """
        CREATE TABLE matrix_items (id INTEGER PRIMARY KEY, name TEXT);
        INSERT INTO matrix_items VALUES (1, 'first'), (2, 'second');
        UPDATE matrix_items SET name = 'changed' WHERE id = 2;
        DELETE FROM matrix_items WHERE id = 1;
        SELECT id, name FROM matrix_items ORDER BY id;
        DROP TABLE matrix_items;
    """),
    ("parameters", r"""
        SELECT $1::integer AS id, $2::text AS label \bind 42 'ação' \g
    """),
    ("types", """
        CREATE TABLE matrix_types (id BIGINT PRIMARY KEY, enabled BOOLEAN, note TEXT, observed TIMESTAMPTZ);
        INSERT INTO matrix_types VALUES (9000000000, TRUE, NULL, '2025-03-01 12:34:56.123+00');
        SELECT cast(id AS text), enabled, note IS NULL, cast(observed AS text) FROM matrix_types;
    """),
    ("transaction_savepoint", """
        CREATE TABLE matrix_tx (id INTEGER PRIMARY KEY);
        BEGIN;
        INSERT INTO matrix_tx VALUES (1);
        SAVEPOINT keep_first;
        INSERT INTO matrix_tx VALUES (2);
        ROLLBACK TO SAVEPOINT keep_first;
        COMMIT;
        BEGIN;
        DELETE FROM matrix_tx WHERE id = 1;
        ROLLBACK;
        SELECT id FROM matrix_tx;
    """),
    ("upsert_returning", """
        CREATE TABLE matrix_upsert (id INTEGER PRIMARY KEY, name TEXT);
        INSERT INTO matrix_upsert VALUES (1, 'before') RETURNING id, name;
        INSERT INTO matrix_upsert VALUES (1, 'after')
            ON CONFLICT (id) DO UPDATE SET name = excluded.name RETURNING id, name;
    """),
    ("foreign_key_cascade", """
        CREATE TABLE matrix_parent (id INTEGER PRIMARY KEY);
        CREATE TABLE matrix_child (id INTEGER PRIMARY KEY, parent_id INTEGER,
            CONSTRAINT matrix_fk FOREIGN KEY (parent_id) REFERENCES matrix_parent(id) ON DELETE CASCADE);
        INSERT INTO matrix_parent VALUES (1);
        INSERT INTO matrix_child VALUES (10, 1);
        DELETE FROM matrix_parent WHERE id = 1;
        SELECT count(*) FROM matrix_child;
    """),
    ("netbird_policy_resource_lookup", r"""
        CREATE TABLE policies (id TEXT PRIMARY KEY, account_id TEXT);
        CREATE TABLE policy_rules (
            id TEXT PRIMARY KEY, policy_id TEXT, source_resource TEXT, destination_resource TEXT
        );
        INSERT INTO policies VALUES ('local', 'account'), ('remote', 'unrelated');
        INSERT INTO policy_rules VALUES ('dest', 'local', NULL, '{"ID":"peer"}'),
            ('source', 'local', '{"ID":"peer"}', NULL), ('remote-peer', 'remote', '{"ID":"peer"}', NULL),
            ('different', 'local', '{"ID":"other"}', NULL), ('empty', 'local', NULL, NULL);
        SELECT id, policy_id, source_resource, destination_resource FROM "policy_rules" WHERE policy_id IN (
            SELECT "id" FROM "policies" WHERE account_id = $1
        ) AND ((source_resource LIKE $2 OR destination_resource LIKE $3))
        ORDER BY id \bind account '%"ID":"peer"%' '%"ID":"peer"%' \g
    """),
    ("netbird_dns_zone_projection_alias", r"""
        \pset tuples_only off
        CREATE TABLE zones (
            id TEXT PRIMARY KEY, account_id TEXT, domain TEXT, enable_search_domain BOOLEAN,
            distribution_groups TEXT, enabled BOOLEAN
        );
        CREATE TABLE records (zone_id TEXT, name TEXT, type TEXT, ttl INTEGER, content TEXT);
        INSERT INTO zones VALUES
            ('empty', 'account', 'empty.test', TRUE, '[]', TRUE),
            ('zone-1', 'account', 'example.test', FALSE, '["group"]', TRUE),
            ('disabled', 'account', 'disabled.test', FALSE, '[]', FALSE),
            ('another', 'other', 'other.test', FALSE, '[]', TRUE);
        INSERT INTO records VALUES ('zone-1', 'service', 'A', 60, '192.0.2.1');
        SELECT 42 result;
        SELECT z.id, 7 AS ttl_default, 'IN' record_class FROM zones z
            LEFT JOIN records r ON r.zone_id = z.id WHERE z.id = 'empty';
        SELECT zones.id AS id, domain, NOT enable_search_domain AS search_domain_disabled, distribution_groups,
            r.name AS record_name, r.type AS record_type, 'IN' record_class, r.ttl AS record_ttl, r.content AS record_rdata
        FROM zones
        LEFT JOIN records AS r ON r.zone_id = zones.id
        WHERE zones.account_id=$1 AND zones.enabled
        ORDER BY zones.id \bind account \g
    """),
    ("concurrent_index", """
        CREATE TABLE matrix_indexed (id INTEGER PRIMARY KEY, label TEXT);
        INSERT INTO matrix_indexed VALUES (1, 'index me');
        CREATE INDEX CONCURRENTLY IF NOT EXISTS matrix_label_idx ON matrix_indexed (label);
        SELECT id FROM matrix_indexed WHERE label = 'index me';
    """),
    ("missing_relation", "SELECT * FROM matrix_table_that_does_not_exist;", "42P01"),
    ("unique_violation", """
        CREATE TABLE matrix_unique (id INTEGER PRIMARY KEY);
        INSERT INTO matrix_unique VALUES (1);
        INSERT INTO matrix_unique VALUES (1);
    """, "23505"),
    ("sql_prepare_and_execute", """
        PREPARE matrix_lookup(integer) AS SELECT $1 + 1 AS answer;
        EXECUTE matrix_lookup(41);
        DEALLOCATE matrix_lookup;
    """),
    ("copy_in", r"""
        CREATE TABLE matrix_import (id INTEGER PRIMARY KEY, label TEXT);
        COPY matrix_import FROM STDIN WITH (FORMAT csv);
        1,first
        2,second
        \.
        SELECT id, label FROM matrix_import ORDER BY id;
    """),
    ("copy_out", """
        CREATE TABLE matrix_export (id INTEGER PRIMARY KEY, label TEXT);
        INSERT INTO matrix_export VALUES (1, 'first'), (2, 'comma,inside');
        COPY (SELECT id, label FROM matrix_export ORDER BY id) TO STDOUT WITH (FORMAT csv);
    """),
    ("cursor_fetch", """
        CREATE TABLE matrix_cursor_items (id INTEGER PRIMARY KEY);
        INSERT INTO matrix_cursor_items VALUES (1), (2), (3);
        BEGIN;
        DECLARE matrix_cursor CURSOR FOR SELECT id FROM matrix_cursor_items ORDER BY id;
        FETCH FORWARD 2 FROM matrix_cursor;
        FETCH FORWARD 2 FROM matrix_cursor;
        CLOSE matrix_cursor;
        COMMIT;
    """),
    ("netbird_dns_boolean_filter", r"""
        CREATE TABLE matrix_dns_zones (
            id TEXT PRIMARY KEY, account_id TEXT, enabled BOOLEAN, enable_search_domain BOOLEAN
        );
        CREATE TABLE matrix_dns_records (id TEXT PRIMARY KEY, zone_id TEXT, name TEXT);
        INSERT INTO matrix_dns_zones VALUES
            ('active', 'account', TRUE, FALSE),
            ('inactive', 'account', FALSE, TRUE),
            ('unknown', 'account', NULL, NULL),
            ('other', 'different', TRUE, FALSE);
        INSERT INTO matrix_dns_records VALUES ('r1', 'active', 'host');
        SELECT z.id, NOT z.enable_search_domain AS search_domain_disabled,
               r.name AS record_name, 'IN' AS record_class
        FROM matrix_dns_zones AS z LEFT JOIN matrix_dns_records AS r ON r.zone_id = z.id
        WHERE z.account_id=$1 AND z.enabled ORDER BY z.id \bind account \g
        SELECT z.id FROM matrix_dns_zones z LEFT JOIN matrix_dns_records AS r ON r.zone_id = z.id
        WHERE z.account_id='account' AND NOT (z.enabled OR r.name IS NOT NULL) ORDER BY z.id;
        SELECT id FROM matrix_dns_zones WHERE account_id='account' AND enabled ORDER BY id;
        SELECT id FROM matrix_dns_zones WHERE account_id='account' AND NOT enabled ORDER BY id;
    """),
    ("boolean_filter_rejects_text", """
        CREATE TABLE matrix_nonbool_text (id INTEGER PRIMARY KEY, enabled TEXT);
        INSERT INTO matrix_nonbool_text VALUES (1,'true');
        SELECT id FROM matrix_nonbool_text WHERE enabled;
    """, "42804"),
    ("boolean_join_filter_rejects_integer", """
        CREATE TABLE matrix_nonbool_int (id INTEGER PRIMARY KEY, enabled INTEGER);
        INSERT INTO matrix_nonbool_int VALUES (1,1);
        SELECT l.id FROM matrix_nonbool_int AS l LEFT JOIN matrix_nonbool_int AS r ON r.id=l.id
        WHERE l.enabled ORDER BY l.id;
    """, "42804"),
    ("read_only_transaction_modes", """
        BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
        SHOW transaction_read_only;
        SHOW transaction_isolation;
        SELECT 42 AS answer;
        COMMIT;
        SHOW transaction_read_only;
        START TRANSACTION READ ONLY, ISOLATION LEVEL REPEATABLE READ;
        SHOW transaction_read_only;
        ROLLBACK;
        BEGIN READ ONLY READ WRITE;
        SHOW transaction_read_only;
        COMMIT;
    """),
    ("session_isolation_level", """
        SET default_transaction_isolation = 'serializable';
        SHOW default_transaction_isolation;
        BEGIN;
        SHOW transaction_isolation;
        SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED;
        SHOW transaction_isolation;
        SHOW default_transaction_isolation;
        ROLLBACK;
        SHOW default_transaction_isolation;
        BEGIN;
        SET LOCAL default_transaction_isolation TO 'read committed';
        SHOW default_transaction_isolation;
        COMMIT;
        SHOW transaction_isolation;
        BEGIN ISOLATION LEVEL REPEATABLE READ;
        SHOW transaction_isolation;
        COMMIT;
    """),
    ("session_isolation_level_wrong_value", """
        SET default_transaction_isolation = 'chaos';
    """, "22023"),
    ("read_only_session", """
        SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY;
        SHOW default_transaction_read_only;
        BEGIN;
        SHOW transaction_read_only;
        COMMIT;
        SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE;
        SHOW default_transaction_read_only;
        CREATE TABLE matrix_session_write (id INTEGER PRIMARY KEY);
        INSERT INTO matrix_session_write VALUES (1);
        SELECT id FROM matrix_session_write;
    """),
    ("read_only_session_insert", """
        CREATE TABLE matrix_session_insert (id INTEGER PRIMARY KEY);
        SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY;
        INSERT INTO matrix_session_insert VALUES (1);
    """, "25006"),
    ("set_transaction_modes", """
        BEGIN;
        SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY;
        SHOW transaction_isolation;
        SHOW transaction_read_only;
        COMMIT;
        BEGIN;
        SET LOCAL transaction_isolation = 'read committed';
        SHOW transaction_isolation;
        SELECT 1 AS used;
        SET TRANSACTION READ ONLY;
        SHOW transaction_read_only;
        COMMIT;
        SHOW transaction_read_only;
    """),
    ("read_only_set_transaction_insert", """
        CREATE TABLE matrix_set_insert (id INTEGER PRIMARY KEY);
        BEGIN;
        SET TRANSACTION READ ONLY;
        INSERT INTO matrix_set_insert VALUES (1);
    """, "25006"),
    ("set_transaction_isolation_after_a_query", """
        BEGIN;
        SELECT 1 AS used;
        SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;
    """, "25001"),
    ("read_only_set_transaction_back_after_a_query", """
        BEGIN READ ONLY;
        SELECT 1 AS used;
        SET TRANSACTION READ WRITE;
    """, "25001"),
    ("session_isolation_level_savepoint", """
        SET default_transaction_isolation = 'read committed';
        BEGIN;
        SAVEPOINT a;
        SET default_transaction_isolation = 'serializable';
        ROLLBACK TO SAVEPOINT a;
        SHOW default_transaction_isolation;
        COMMIT;
        SHOW default_transaction_isolation;
    """),
    ("read_only_transaction_insert", """
        CREATE TABLE matrix_snapshot_write (id INTEGER PRIMARY KEY);
        BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
        INSERT INTO matrix_snapshot_write VALUES (1);
    """, "25006"),
    ("read_only_transaction_ddl", """
        BEGIN READ ONLY;
        CREATE TABLE matrix_snapshot_ddl (id INTEGER PRIMARY KEY);
    """, "25006"),
    ("read_only_transaction_lock", """
        CREATE TABLE matrix_snapshot_lock (id INTEGER PRIMARY KEY);
        BEGIN READ ONLY;
        SELECT * FROM matrix_snapshot_lock FOR UPDATE;
    """, "25006"),
    ("row_lock", """
        CREATE TABLE matrix_lock (id INTEGER PRIMARY KEY, label TEXT);
        INSERT INTO matrix_lock VALUES (1, 'locked');
        BEGIN;
        SELECT * FROM matrix_lock WHERE id = 1 FOR UPDATE;
        COMMIT;
    """),
    ("listen_notify", """
        LISTEN matrix_notifications;
        NOTIFY matrix_notifications, 'matrix payload';
        SELECT 1;
        UNLISTEN matrix_notifications;
    """),
    ("session_settings", """
        SET application_name = 'matrix-session';
        SHOW application_name;
        RESET application_name;
    """),
    ("text_translation", """
        SELECT translate('abaç🙂', 'aabç🙂', 'xY🧡'), translate('ab', 'ab', ''),
               translate('ação', '', 'x'), translate('abc', NULL::text, 'x'),
               translate('abc', 'a', NULL::text);
    """),
    ("split_part_positions", r"""
        CREATE TABLE matrix_text_parts (id INTEGER PRIMARY KEY, label TEXT);
        INSERT INTO matrix_text_parts VALUES (1, 'á🙂💛'), (2, 'x🙂💚'), (3, NULL);
        SELECT id, split_part(label, '🙂', -1), translate(label, '🙂', ''), ascii(''),
               translate(label, '🙂', '123'), chr(id + 64)
        FROM matrix_text_parts ORDER BY id;
        SELECT id FROM matrix_text_parts WHERE split_part(label, '🙂', 2) = '💚';
        SELECT split_part('aaa', 'aa', -1), split_part('abc', '', -1),
               split_part('a..b..', '..', -1), split_part('a..b', '..', -8),
               split_part('a', '', 2), split_part('', '', 1),
               split_part(NULL::text, '/', 1), split_part('abc', '/', NULL::integer);
        SELECT split_part($1::text, $2::text, $3::integer) \bind a/b/c / -2 \g
    """),
    ("unicode_code_points", """
        SELECT ascii('éx'), ascii(''), ascii('🧡'), chr(129505), chr(233),
               ascii(NULL::text), chr(NULL::integer);
    """),
    ("split_part_zero_position", "SELECT split_part('a/b', '/', 0);", "22023"),
    ("chr_negative", "SELECT chr(-1);", "22023"),
    ("chr_null_character", "SELECT chr(0);", "54000"),
    ("chr_surrogate", "SELECT chr(55296);", "54000"),
    ("chr_outside_unicode", "SELECT chr(1114112);", "54000"),
]

CASES.extend((name, sql) for _, name, sql in [*STRING_SEARCH_FORMS, FETCH_FIRST_FORM])
CASES.append(("fetch_variants", r"""
    CREATE TABLE matrix_fetch (id INTEGER PRIMARY KEY);
    INSERT INTO matrix_fetch VALUES (1), (2), (3);
    SELECT id FROM matrix_fetch ORDER BY id OFFSET 1 ROW FETCH NEXT ROW ONLY;
    SELECT id FROM matrix_fetch ORDER BY id FETCH FIRST ROW ONLY OFFSET 2 ROWS;
    SELECT l.id FROM matrix_fetch AS l INNER JOIN matrix_fetch AS r ON l.id=r.id
        ORDER BY l.id OFFSET 1 ROWS FETCH NEXT 2 ROWS ONLY;
    SELECT id FROM matrix_fetch ORDER BY id FETCH FIRST $1 ROWS ONLY \bind 0 \g
    SELECT id FROM matrix_fetch ORDER BY id FETCH FIRST $1 ROWS ONLY \bind 2 \g
"""))

CASES.append(("some_array_parameter", r"""
    CREATE TABLE matrix_some (id INTEGER PRIMARY KEY, label TEXT);
    INSERT INTO matrix_some VALUES (1, 'alice'), (2, 'bob'), (3, NULL);
    SELECT id FROM matrix_some WHERE label = SOME($1) ORDER BY id \bind '{bob,NULL}' \g
    SELECT id, label = SOME($1::text[]) FROM matrix_some ORDER BY id \bind '{bob,NULL}' \g
    SELECT id, label = SOME($1::text[]) FROM matrix_some ORDER BY id \bind '{}' \g
"""))

CASES.extend([
    ("c_text_collation", """
        SELECT 'a' COLLATE "C" < 'B' COLLATE "C" AS ascii,
               'á' COLLATE pg_catalog."C" > 'z' AS utf8,
               NULL::text COLLATE "C" < 'z' AS nullable;
    """),
    ("extract_fixed_interval_epoch", """
        SELECT extract(epoch FROM make_interval(secs => 2.5))::text,
               extract(epoch FROM make_interval(secs => -2.5))::text,
               extract(epoch FROM make_interval(secs => NULL))::text;
    """),
    ("date_trunc_local_timestamps", """
        SELECT date_trunc('day', TIMESTAMP '2025-02-10 12:30:22')::text,
               CAST(date_trunc('week', TIMESTAMP '1969-12-31 12:30:22') AS text),
               date_trunc('quarter', TIMESTAMP '2025-05-01')::text,
               date_trunc('second', TIMESTAMP '1969-12-31 23:59:59.500')::text;
    """),
])

CASES.append(("sql_array_scalar_and_row_forms", r"""
    SELECT cardinality(ARRAY[1 + 2, NULL, 5]), cardinality(ARRAY[]::integer[]),
        cardinality(NULL::integer[]);
    SELECT 2 = ANY(ARRAY[1,2]), 3 = ANY(ARRAY[1,NULL]::integer[]),
        NULL::integer = ANY(ARRAY[]::integer[]);
    SELECT n FROM unnest(ARRAY[3,1,NULL]) AS vals(n) ORDER BY n NULLS LAST;
    SELECT n FROM unnest(ARRAY[6]) AS n;
    SELECT n FROM unnest(ARRAY[]::integer[]) AS vals(n);
    SELECT n FROM unnest(NULL::integer[]) AS vals(n);
    SELECT n + 7 FROM unnest(ARRAY[$1::integer, 2]) AS vals(n) ORDER BY n \bind 4 \g
"""))

CASES.append(("sql_array_rejects_mixed_element_types", """
    SELECT cardinality(ARRAY[1, TRUE]);
""", "42804"))

CASES.append(("repeated_scalar_projection_labels", r"""
    \pset tuples_only off
    SELECT 1 AS repeated, 'two' AS repeated, NULL::integer AS repeated;
    \pset tuples_only on
    SELECT 1 = 1, 2 = 1;
    SELECT $1::integer AS repeated, 'two' AS repeated \bind 1 \g
"""))

CASES.append(("jsonb_operators_and_path_update", r"""
    CREATE TABLE matrix_jsonb (id INTEGER PRIMARY KEY, payload JSONB);
    INSERT INTO matrix_jsonb VALUES (1,'{"label":"ação","kept":null,"items":[1,2]}'::jsonb), (2,NULL);
    SELECT id, payload ->> 'label' AS label, payload -> 'kept' AS json_null,
        payload -> 'items' ->> -1 AS last_item
    FROM matrix_jsonb ORDER BY id;
    SELECT id FROM matrix_jsonb WHERE payload @> $1::jsonb ORDER BY id \bind '{"items":[2]}' \g
    SELECT '{"nested":{"a":1,"b":2}}'::jsonb @> '{"nested":{"b":2.0}}'::jsonb AS nested,
        '[1,2,[1,3]]'::jsonb @> '[1,3]'::jsonb AS wrong_level,
        '["a","b"]'::jsonb @> '"b"'::jsonb AS scalar;
    SELECT jsonb_set('{"old":[]}'::jsonb, ARRAY['old','99'], '"new"'::jsonb)::text,
        jsonb_set('{"kept":1}'::jsonb, ARRAY['missing','leaf'], '2'::jsonb)::text,
        jsonb_set('[1,2]'::jsonb, ARRAY['-99'], '0'::jsonb)::text,
        jsonb_set('{"kept":1}'::jsonb, ARRAY['missing'], '2'::jsonb, false)::text;
"""))

CASES.extend((name, sql) for _, name, sql in CONDITIONAL_FORMS)

CASES.append(("array_subscript_and_timestamp_binning", r"""
    SELECT (ARRAY['a','b'])[$1::int] AS item \bind 2 \g
    SELECT (ARRAY[3])[0], (ARRAY[3])[-1], (ARRAY[3])[NULL::int], (NULL::integer[])[1];
    SELECT date_bin(INTERVAL '15 minutes', TIMESTAMP '1969-12-31 23:59:59',
        TIMESTAMP '1970-01-01 00:00:00')::text;
    SELECT (TIMESTAMP '2018-03-11 02:30:00' AT TIME ZONE 'America/New_York')::text,
        (TIMESTAMP '2018-11-04 01:30:00' AT TIME ZONE 'America/New_York')::text,
        (TIMESTAMPTZ '2025-02-10 12:30:00+00' AT TIME ZONE 'Asia/Kolkata')::text;
"""))

CASES.append(("table_set_operations", r"""
    CREATE TABLE matrix_set_left (item INTEGER);
    CREATE TABLE matrix_set_right (item INTEGER);
    INSERT INTO matrix_set_left VALUES (2), (1), (2), (NULL);
    INSERT INTO matrix_set_right VALUES (2), (3), (NULL);
    SELECT item AS value FROM matrix_set_left
    UNION SELECT item AS other_name FROM matrix_set_right ORDER BY value;
    SELECT item FROM matrix_set_left
    UNION ALL SELECT item FROM matrix_set_right ORDER BY 1;
    SELECT item FROM matrix_set_left
    INTERSECT ALL SELECT item FROM matrix_set_right ORDER BY 1;
    SELECT item FROM matrix_set_left
    EXCEPT ALL SELECT item FROM matrix_set_right ORDER BY 1;
    SELECT 1 UNION SELECT 2 INTERSECT SELECT 2 ORDER BY 1;
    SELECT 1 UNION SELECT 2 EXCEPT SELECT 1 ORDER BY 1;
    SELECT 1 UNION ALL (SELECT 2 ORDER BY 1 LIMIT 1) ORDER BY 1 DESC LIMIT 1;
    SELECT 1 AS z, 2 AS a UNION ALL SELECT 3 AS x, 4 AS y ORDER BY 2 DESC;
    SELECT item FROM matrix_set_left WHERE item=$1::integer
    UNION ALL SELECT item FROM matrix_set_right WHERE item=$2::integer
    ORDER BY 1 \bind 1 3 \g
"""))
CASES.extend([
    ("nullif_incompatible_types", "SELECT NULLIF(1, true);", "42883"),
    ("greatest_incompatible_types", "SELECT GREATEST(1, true);", "42804"),
])

CASES.append(("joined_write_returning_and_rollback", r"""
    CREATE TABLE matrix_joined_write (id INTEGER PRIMARY KEY, score INTEGER);
    CREATE TABLE matrix_joined_source (id INTEGER, score INTEGER);
    INSERT INTO matrix_joined_write VALUES (1, 5), (2, 6), (3, 7);
    INSERT INTO matrix_joined_source VALUES (2, 10), (2, 10), (3, NULL);
    BEGIN;
    UPDATE matrix_joined_write AS t SET score = t.score + s.score
        FROM matrix_joined_source AS s
        WHERE t.id = s.id AND s.score > $1 RETURNING t.id, t.score \bind 5 \g
    ROLLBACK;
    SELECT id, score FROM matrix_joined_write ORDER BY id;
    DELETE FROM matrix_joined_write AS t USING matrix_joined_source AS s
        WHERE t.id = s.id AND s.score > $1 RETURNING t.id \bind 5 \g
    SELECT id, score FROM matrix_joined_write ORDER BY id;
"""))

CASES.append(("merge_match_insert_and_duplicate_target", r"""
    CREATE TABLE matrix_merge_target (id INTEGER PRIMARY KEY, score INTEGER);
    CREATE TABLE matrix_merge_source (id INTEGER, score INTEGER);
    INSERT INTO matrix_merge_target VALUES (1, 5), (2, 6);
    INSERT INTO matrix_merge_source VALUES (2, 10), (3, 11);
    MERGE -- source rows
        INTO matrix_merge_target AS t USING matrix_merge_source AS s ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET score = s.score + $1::integer
        WHEN NOT MATCHED THEN INSERT (id, score) VALUES (s.id, s.score + $1::integer) \bind 2 \g
    SELECT id, score FROM matrix_merge_target ORDER BY id;
    INSERT INTO matrix_merge_source VALUES (1, 90), (2, 91);
    \set ON_ERROR_STOP off
    MERGE INTO matrix_merge_target AS t USING matrix_merge_source AS s ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET score = s.score
        WHEN NOT MATCHED THEN INSERT (id, score) VALUES (s.id, s.score);
    \echo :SQLSTATE
    \set ON_ERROR_STOP on
    SELECT id, score FROM matrix_merge_target ORDER BY id;
    TRUNCATE TABLE matrix_merge_source;
    INSERT INTO matrix_merge_source VALUES (1, 8), (2, 99);
    \set ON_ERROR_STOP off
    MERGE INTO matrix_merge_target AS t USING matrix_merge_source AS s
        ON t.id = s.id AND s.id = 1
        WHEN MATCHED THEN UPDATE SET score = s.score
        WHEN NOT MATCHED THEN INSERT (id, score) VALUES (s.id, s.score);
    \echo :SQLSTATE
    \set ON_ERROR_STOP on
    SELECT id, score FROM matrix_merge_target ORDER BY id;
"""))
