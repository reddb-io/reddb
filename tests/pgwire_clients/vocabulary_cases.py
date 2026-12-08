"""Stable identifiers for SQL forms compared through PGWire."""

CONDITIONAL_FORMS = [
    ("expressions", "nullif", """
        SELECT NULLIF(3,3), NULLIF(3,4), NULLIF(3,NULL), NULLIF(NULL,3), NULLIF(NULL,NULL);
        SELECT NULLIF('same', 'same'), NULLIF('left', 'right'), NULLIF(true, false);
        SELECT NULLIF(9007199254740992::bigint, 9007199254740993::bigint);
        SELECT NULLIF(9007199254740992::bigint, 9007199254740992::bigint);
        CREATE TABLE vocabulary_nullif (id INTEGER PRIMARY KEY, score INTEGER);
        INSERT INTO vocabulary_nullif VALUES (1,3),(2,4),(3,NULL);
        SELECT id, NULLIF(score,3) FROM vocabulary_nullif ORDER BY id;
        SELECT id FROM vocabulary_nullif WHERE NULLIF(score,3) IS NULL ORDER BY id;
    """),
    ("expressions", "greatest_least", """
        SELECT GREATEST(1,NULL,3), LEAST(3,1,NULL), GREATEST(NULL,NULL), LEAST(3);
        SELECT GREATEST('z','a'), LEAST(true,false), GREATEST(5, 2.5::float8);
        SELECT GREATEST(9007199254740992::bigint, 9007199254740993::bigint);
        CREATE TABLE vocabulary_extremes (id INTEGER PRIMARY KEY, score INTEGER);
        INSERT INTO vocabulary_extremes VALUES (1,3),(2,4),(3,NULL);
        SELECT id, GREATEST(score,2), LEAST(score,3) FROM vocabulary_extremes ORDER BY id;
        SELECT id FROM vocabulary_extremes WHERE GREATEST(score,2) >= 3 ORDER BY id;
        CREATE TABLE vocabulary_extreme_join (id INTEGER PRIMARY KEY, score INTEGER);
        INSERT INTO vocabulary_extreme_join VALUES (1,3),(2,4);
        SELECT l.id, NULLIF(r.score,3), GREATEST(r.score,2)
        FROM vocabulary_extremes AS l LEFT JOIN vocabulary_extreme_join AS r ON l.id=r.id
        ORDER BY l.id;
    """),
]

STRING_SEARCH_FORMS = [
    ("text", "starts_with", """
        CREATE TABLE vocabulary_prefix (id INTEGER PRIMARY KEY, label TEXT);
        INSERT INTO vocabulary_prefix VALUES (1, 'ação'), (2, 'bola'), (3, NULL);
        SELECT id, starts_with(label, 'aç') FROM vocabulary_prefix ORDER BY id;
        SELECT label FROM vocabulary_prefix WHERE starts_with(label, 'b');
        SELECT starts_with('A', 'a'), starts_with('', ''), starts_with('a', NULL::text);
    """),
    ("text", "strpos", """
        CREATE TABLE vocabulary_position (id INTEGER PRIMARY KEY, label TEXT);
        INSERT INTO vocabulary_position VALUES (1, 'ação'), (2, 'bola'), (3, NULL);
        SELECT id, strpos(label, 'ã') FROM vocabulary_position ORDER BY id;
        SELECT label FROM vocabulary_position WHERE strpos(label, 'ol') = 2;
        SELECT strpos('ááx', 'x'), strpos('x', ''), strpos('x', NULL::text);
    """),
]

FETCH_FIRST_FORM = ("select", "fetch_first", """
    WITH items (id) AS (VALUES (2),(1))
    SELECT id FROM items ORDER BY id FETCH FIRST 1 ROW ONLY;
""")

SQL_FORMS = [
    *CONDITIONAL_FORMS,
    ("expressions", "coalesce", "SELECT COALESCE(NULL,3,4), COALESCE(NULL::text, 'x');"),
    ("expressions", "distinct_from", "SELECT NULL IS DISTINCT FROM 1, NULL IS NOT DISTINCT FROM NULL;"),
    ("expressions", "searched_case", "SELECT CASE WHEN 3 > 2 THEN 'yes' ELSE 'no' END;"),
    ("expressions", "simple_case", "SELECT CASE 2 WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'other' END;"),
    ("expressions", "collation_c", "SELECT 'a' COLLATE \"C\" < 'B' COLLATE \"C\";"),
    ("text", "trim", "SELECT btrim('xyalphaayx', 'xy'), ltrim(' a'), rtrim('a ');"),
    ("text", "substring_syntax", "SELECT substring('áçu' FROM 2 FOR 1), position('u' IN 'áçu');"),
    ("text", "concat_ws", "SELECT concat_ws(',', 'a', NULL, 'b'), concat_ws(NULL, 'a');"),
    ("text", "translate", "SELECT translate('ábcd', 'áb', 'x');"),
    ("text", "split_part", "SELECT split_part('a/b/c', '/', 2), split_part('a/b', '/', -1);"),
    ("text", "ascii_chr", "SELECT ascii('é'), chr(233);"),
    ("text", "octet_length", "SELECT char_length('ação'), octet_length('ação');"),
    *STRING_SEARCH_FORMS,
    ("arrays", "array_constructor", "SELECT cardinality(ARRAY[1,2,3]);"),
    ("arrays", "any_literal", "SELECT 2 = ANY(ARRAY[1,2]), 3 = ANY(ARRAY[1,NULL]::integer[]);"),
    ("arrays", "unnest", "SELECT n FROM unnest(ARRAY[1,2]) AS vals(n) ORDER BY n;"),
    ("types", "cast", "SELECT CAST('42' AS integer), 42::text;"),
    ("types", "interval_named_arg", "SELECT extract(epoch FROM make_interval(secs => 2.5))::text;"),
    ("types", "date_trunc", "SELECT date_trunc('day', TIMESTAMP '2025-02-10 12:30:22')::text;"),
    ("set queries", "union", "SELECT 1 UNION SELECT 1 UNION SELECT 2 ORDER BY 1;"),
    ("set queries", "union_all", "SELECT 1 UNION ALL SELECT 1;"),
    ("set queries", "intersect", "SELECT 1 INTERSECT SELECT 1;"),
    ("set queries", "except", "SELECT 1 EXCEPT SELECT 2;"),
    ("select", "distinct_on", """
        WITH items (a,b) AS (VALUES (1,2),(1,3),(2,4))
        SELECT DISTINCT ON (a) a,b FROM items ORDER BY a,b DESC;
    """),
    ("select", "values_cte", "WITH items (id) AS (VALUES (2),(1)) SELECT id FROM items ORDER BY id;"),
    ("select", "recursive_cte", """
        WITH RECURSIVE seq(n) AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM seq WHERE n<3)
        SELECT n FROM seq ORDER BY n;
    """),
    ("select", "lateral", """
        WITH items (id) AS (VALUES (2),(1))
        SELECT items.id, x.doubled FROM items CROSS JOIN LATERAL
        (SELECT items.id*2 AS doubled) AS x ORDER BY items.id;
    """),
    FETCH_FIRST_FORM,
    ("select", "grouping_sets", """
        WITH items (id) AS (VALUES (1),(1),(2))
        SELECT id,count(*) FROM items GROUP BY GROUPING SETS ((id),())
        ORDER BY id NULLS LAST;
    """),
]
# Keep the original corpus above as a stable baseline. These forms exercise
# common application SQL across DDL, writes, transactions, and read queries.
SQL_FORMS += [
    ("ddl", "table_defaults", """
        CREATE TABLE vocab_defaults (id integer PRIMARY KEY, state text DEFAULT 'new');
        INSERT INTO vocab_defaults (id) VALUES (1);
        SELECT id, state FROM vocab_defaults;
    """),
    ("ddl", "identity_column", """
        CREATE TABLE vocab_identity (id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, label text);
        INSERT INTO vocab_identity (label) VALUES ('a'), ('b');
        SELECT id, label FROM vocab_identity ORDER BY id;
    """),
    ("ddl", "alter_table_add_column_default", """
        CREATE TABLE vocab_alter (id integer PRIMARY KEY);
        INSERT INTO vocab_alter VALUES (1);
        ALTER TABLE vocab_alter ADD COLUMN state text DEFAULT 'old';
        INSERT INTO vocab_alter (id, state) VALUES (2, 'new');
        SELECT id, state FROM vocab_alter ORDER BY id;
    """),
    ("writes", "insert_returning", """
        CREATE TABLE vocab_insert_returning (id integer PRIMARY KEY, state text);
        INSERT INTO vocab_insert_returning VALUES (1, 'new') RETURNING id, state;
    """),
    ("writes", "insert_select_implicit_columns", """
        CREATE TABLE vocab_copy_source (id integer PRIMARY KEY, score integer);
        CREATE TABLE vocab_copy_target (id integer PRIMARY KEY, score integer DEFAULT 10);
        INSERT INTO vocab_copy_source VALUES (1,7), (2,8), (3,9);
        INSERT INTO vocab_copy_target SELECT id, score + 10 FROM vocab_copy_source WHERE id > 1;
        INSERT INTO vocab_copy_target SELECT id FROM vocab_copy_source WHERE id = 1;
        SELECT id, score FROM vocab_copy_target ORDER BY id;
    """),
    ("writes", "insert_select_named_columns", """
        CREATE TABLE vocab_named_source (id integer PRIMARY KEY, score integer);
        CREATE TABLE vocab_named_target (id integer PRIMARY KEY, score integer);
        INSERT INTO vocab_named_source VALUES (1,7), (2,8), (3,9);
        INSERT INTO vocab_named_target (id, score)
            SELECT id, score + 10 FROM vocab_named_source WHERE id > 1;
        SELECT id, score FROM vocab_named_target ORDER BY id;
    """),
    ("writes", "conditional_upsert", """
        CREATE TABLE vocab_upsert (id integer PRIMARY KEY, score integer);
        INSERT INTO vocab_upsert VALUES (1,10);
        INSERT INTO vocab_upsert VALUES (1,7) ON CONFLICT (id) DO UPDATE
            SET score = excluded.score WHERE vocab_upsert.score < excluded.score;
        SELECT score FROM vocab_upsert;
        INSERT INTO vocab_upsert VALUES (1,12) ON CONFLICT (id) DO UPDATE
            SET score = excluded.score WHERE vocab_upsert.score < excluded.score;
        SELECT score FROM vocab_upsert;
    """),
    ("writes", "update_from", """
        CREATE TABLE vocab_update_from (id integer PRIMARY KEY, score integer);
        CREATE TABLE vocab_update_data (id integer PRIMARY KEY, score integer);
        INSERT INTO vocab_update_from VALUES (1,5), (2,6);
        INSERT INTO vocab_update_data VALUES (2,10);
        UPDATE vocab_update_from AS target SET score = source.score
            FROM vocab_update_data AS source WHERE target.id = source.id;
        SELECT id, score FROM vocab_update_from ORDER BY id;
    """),
    ("writes", "delete_using", """
        CREATE TABLE vocab_delete_using (id integer PRIMARY KEY);
        CREATE TABLE vocab_delete_keys (id integer PRIMARY KEY);
        INSERT INTO vocab_delete_using VALUES (1), (2), (3);
        INSERT INTO vocab_delete_keys VALUES (2);
        DELETE FROM vocab_delete_using AS target USING vocab_delete_keys AS source
            WHERE target.id = source.id RETURNING target.id;
        SELECT id FROM vocab_delete_using ORDER BY id;
    """),
    ("writes", "merge", """
        CREATE TABLE vocab_merge_target (id integer PRIMARY KEY, score integer);
        CREATE TABLE vocab_merge_source (id integer PRIMARY KEY, score integer);
        INSERT INTO vocab_merge_target VALUES (1,5), (2,6);
        INSERT INTO vocab_merge_source VALUES (2,10), (3,11);
        MERGE INTO vocab_merge_target AS target USING vocab_merge_source AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET score = source.score
            WHEN NOT MATCHED THEN INSERT (id, score) VALUES (source.id, source.score);
        SELECT id, score FROM vocab_merge_target ORDER BY id;
    """),
    ("transactions", "read_only_snapshot", """
        CREATE TABLE vocab_snapshot (id integer PRIMARY KEY);
        INSERT INTO vocab_snapshot VALUES (1);
        BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
        SELECT id FROM vocab_snapshot;
        COMMIT;
    """),
    ("transactions", "rollback", """
        CREATE TABLE vocab_rollback (id integer PRIMARY KEY);
        INSERT INTO vocab_rollback VALUES (1);
        BEGIN;
        INSERT INTO vocab_rollback VALUES (2);
        SELECT id FROM vocab_rollback ORDER BY id;
        ROLLBACK;
        SELECT id FROM vocab_rollback ORDER BY id;
    """),
    ("transactions", "savepoint", """
        CREATE TABLE vocab_savepoint (id integer PRIMARY KEY);
        BEGIN;
        INSERT INTO vocab_savepoint VALUES (1);
        SAVEPOINT restore_point;
        INSERT INTO vocab_savepoint VALUES (2);
        ROLLBACK TO SAVEPOINT restore_point;
        RELEASE SAVEPOINT restore_point;
        COMMIT;
        SELECT id FROM vocab_savepoint ORDER BY id;
    """),
    ("joins", "inner_join_using", """
        CREATE TABLE vocab_using_left (id integer PRIMARY KEY, label text);
        CREATE TABLE vocab_using_right (id integer PRIMARY KEY, score integer);
        INSERT INTO vocab_using_left VALUES (1,'a'), (2,'b');
        INSERT INTO vocab_using_right VALUES (2,8), (3,9);
        SELECT vocab_using_left.id, label, score
        FROM vocab_using_left JOIN vocab_using_right USING (id) ORDER BY 1;
    """),
    ("joins", "full_outer_join", """
        CREATE TABLE vocab_full_left (id integer PRIMARY KEY, label text);
        CREATE TABLE vocab_full_right (id integer PRIMARY KEY, label text);
        INSERT INTO vocab_full_left VALUES (1,'a'), (2,'b');
        INSERT INTO vocab_full_right VALUES (2,'c'), (3,'d');
        SELECT l.id AS left_id, r.id AS right_id, l.label AS left_label, r.label AS right_label
        FROM vocab_full_left AS l FULL OUTER JOIN vocab_full_right AS r ON l.id=r.id
        ORDER BY l.id NULLS LAST, r.id NULLS LAST;
    """),
    ("joins", "left_join_lateral", """
        CREATE TABLE vocab_left_lateral (id integer PRIMARY KEY);
        INSERT INTO vocab_left_lateral VALUES (1), (2);
        SELECT l.id, x.doubled FROM vocab_left_lateral AS l LEFT JOIN LATERAL (
            SELECT l.id * 2 AS doubled WHERE l.id = 1
        ) AS x ON true ORDER BY l.id;
    """),
    ("subqueries", "correlated_exists", """
        CREATE TABLE vocab_exists_parent (id integer PRIMARY KEY);
        CREATE TABLE vocab_exists_child (id integer PRIMARY KEY, parent_id integer);
        INSERT INTO vocab_exists_parent VALUES (1), (2), (3);
        INSERT INTO vocab_exists_child VALUES (1,1), (2,1), (3,3);
        SELECT p.id FROM vocab_exists_parent AS p WHERE EXISTS (
            SELECT 1 FROM vocab_exists_child AS c WHERE c.parent_id=p.id
        ) ORDER BY p.id;
    """),
    ("subqueries", "correlated_scalar_aggregate", """
        CREATE TABLE vocab_scalar_parent (id integer PRIMARY KEY);
        CREATE TABLE vocab_scalar_child (id integer PRIMARY KEY, parent_id integer);
        INSERT INTO vocab_scalar_parent VALUES (1), (2), (3);
        INSERT INTO vocab_scalar_child VALUES (1,1), (2,1), (3,3);
        SELECT p.id, (SELECT count(*) FROM vocab_scalar_child AS c WHERE c.parent_id=p.id)
            AS child_count FROM vocab_scalar_parent AS p ORDER BY p.id;
    """),
    ("subqueries", "not_in_nullable_subquery", """
        CREATE TABLE vocab_not_in_left (id integer PRIMARY KEY);
        CREATE TABLE vocab_not_in_right (id integer PRIMARY KEY, lookup integer);
        INSERT INTO vocab_not_in_left VALUES (1), (2), (3);
        INSERT INTO vocab_not_in_right VALUES (1,1), (2,NULL);
        SELECT id FROM vocab_not_in_left
        WHERE id NOT IN (SELECT lookup FROM vocab_not_in_right) ORDER BY id;
        SELECT id, id NOT IN (SELECT lookup FROM vocab_not_in_right) AS absent
        FROM vocab_not_in_left ORDER BY id;
        SELECT id FROM vocab_not_in_left
        WHERE id NOT IN (SELECT lookup FROM vocab_not_in_right WHERE lookup IS NOT NULL)
        ORDER BY id;
    """),
    ("aggregates", "aggregate_filter", """
        CREATE TABLE vocab_filter_agg (id integer PRIMARY KEY, score integer);
        INSERT INTO vocab_filter_agg VALUES (1,1),(2,2),(3,NULL),(4,3);
        SELECT count(*) FILTER (WHERE score >= 2) AS high,
            sum(score) FILTER (WHERE score < 2) AS low FROM vocab_filter_agg;
    """),
    ("aggregates", "aggregate_distinct", """
        CREATE TABLE vocab_distinct_agg (id integer PRIMARY KEY, score integer);
        INSERT INTO vocab_distinct_agg VALUES (1,2),(2,1),(3,2),(4,NULL),(5,3),(6,3);
        SELECT count(DISTINCT score) AS unique_count, sum(DISTINCT score) AS unique_sum
        FROM vocab_distinct_agg;
    """),
    ("aggregates", "rollup", """
        WITH items(region,kind,score) AS (VALUES (1,1,2),(1,2,3),(2,1,4))
        SELECT region, kind, sum(score) AS total FROM items
        GROUP BY ROLLUP (region,kind) ORDER BY region NULLS LAST, kind NULLS LAST;
    """),
    ("aggregates", "cube", """
        WITH items(region,kind,score) AS (VALUES (1,1,2),(1,2,3),(2,1,4))
        SELECT region, kind, sum(score) AS total FROM items
        GROUP BY CUBE (region,kind) ORDER BY region NULLS LAST, kind NULLS LAST;
        WITH items(region,kind,score) AS (VALUES (1,1,2),(1,2,3),(2,1,4))
        SELECT region, kind, sum(score) AS total FROM items
        GROUP BY CUBE ((region,kind)) ORDER BY region NULLS LAST, kind NULLS LAST;
    """),
    ("windows", "row_number", """
        CREATE TABLE vocab_row_number (id integer PRIMARY KEY, bucket integer, score integer);
        INSERT INTO vocab_row_number VALUES (1,1,3), (2,1,8), (3,2,2);
        SELECT id, row_number() OVER (PARTITION BY bucket ORDER BY score DESC, id) AS position
        FROM vocab_row_number ORDER BY id;
    """),
    ("windows", "window_running_sum_rows", """
        CREATE TABLE vocab_running (id integer PRIMARY KEY, score integer);
        INSERT INTO vocab_running VALUES (1,3), (2,8), (3,2);
        SELECT id, sum(score) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS total
        FROM vocab_running ORDER BY id;
    """),
    ("windows", "lag", """
        CREATE TABLE vocab_lag (id integer PRIMARY KEY, score integer);
        INSERT INTO vocab_lag VALUES (1,3), (2,8), (3,2);
        SELECT id, lag(score, 1, 0) OVER (ORDER BY id) AS previous FROM vocab_lag ORDER BY id;
    """),
    ("json", "jsonb_text_extraction", """
        SELECT '{"name":"ação","missing":null}'::jsonb ->> 'name',
            '{"name":"ação","missing":null}'::jsonb ->> 'missing',
            '[7,8]'::jsonb ->> 1;
    """),
    ("json", "jsonb_contains", """
        SELECT '{"a":1,"b":2}'::jsonb @> '{"a":1}'::jsonb,
            '{"a":1}'::jsonb @> '{"a":2}'::jsonb;
    """),
    ("json", "jsonb_set", """
        SELECT jsonb_set('{"a":{"b":1}}'::jsonb, ARRAY['a','b'], '2'::jsonb)::text;
    """),
    ("arrays", "array_length", r"""
        SELECT array_length(ARRAY[3,NULL,5], 1), array_length(ARRAY[]::integer[], 1),
            array_length(ARRAY[3,5], 2), array_length(ARRAY[3,5], 0),
            array_length(NULL::integer[], 1), array_length(ARRAY[3,5], NULL::integer);
        SELECT array_length(ARRAY[7,8], $1::integer) \bind 1 \g
    """),
    ("arrays", "array_subscript", """
        SELECT (ARRAY[7,8,9])[2], (ARRAY[7,8,9])[4], (ARRAY[7,NULL,9])[2];
    """),
    ("types", "at_time_zone", """
        SELECT (TIMESTAMP '2025-02-10 12:30:00' AT TIME ZONE 'America/Sao_Paulo')::text;
    """),
    ("types", "date_bin", """
        SELECT date_bin(make_interval(secs => 900), TIMESTAMP '2025-02-10 12:31:00',
            TIMESTAMP '2025-02-10 12:00:00')::text;
    """),
]

# NetBird v0.84.1 management queries and SQL emitted by PostgreSQL drivers.
SQL_FORMS += [
    ("netbird", "get_groups_correlated_array_agg", r"""
        CREATE TABLE vocab_nb_groups (id text PRIMARY KEY, account_id text, name text);
        CREATE TABLE vocab_nb_group_peers (group_id text, peer_id text, PRIMARY KEY (group_id, peer_id));
        INSERT INTO vocab_nb_groups VALUES
            ('g1','a','Developers'), ('g2','a','Empty'), ('g3','b','Other account');
        INSERT INTO vocab_nb_group_peers VALUES ('g1','peer,one'), ('g3','other');
        BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
        SELECT g.id, g.account_id, g.name, (
            SELECT array_agg(gp.peer_id) FROM vocab_nb_group_peers gp WHERE gp.group_id = g.id
        ) AS peer_ids
        FROM vocab_nb_groups g WHERE g.account_id = $1 ORDER BY g.id \bind a \g
        COMMIT;
    """),
    ("netbird", "network_router_peer_groups_json", r"""
        CREATE TABLE vocab_nb_routers (
            public_id text PRIMARY KEY, peer text, network_id text, masquerade boolean,
            "metric" integer, enabled boolean, peer_groups text, account_id text
        );
        CREATE TABLE vocab_nb_router_group_peers (account_id text, group_id text, peer_id text);
        INSERT INTO vocab_nb_routers VALUES
            ('r1',NULL,'n1',true,9999,true,'["g,1","g,1",null,"missing"]','a'),
            ('r2','direct','n1',false,9999,true,'[]','a'),
            ('r3',NULL,'n1',false,9999,false,NULL,'a'),
            ('r4',NULL,'n2',true,9999,true,'["g,1"]','b');
        INSERT INTO vocab_nb_router_group_peers VALUES ('a','g,1','peer,one'),
            ('b','g,1','other-account'), ('a','other','unrelated');
        BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
        SELECT public_id, peer, network_id, masquerade, metric, enabled, peer_groups, (
            SELECT array_agg(gp.peer_id) FROM vocab_nb_router_group_peers gp
            WHERE gp.account_id=$1 AND gp.group_id IN (SELECT json_array_elements_text(peer_groups::json))
        ) AS peers_via_groups
        FROM vocab_nb_routers WHERE account_id=$1 ORDER BY public_id \bind a \g
        COMMIT;
        SELECT
            'a,b' IN (SELECT json_array_elements_text('["a,b",null]'::json)),
            'missing' NOT IN (SELECT json_array_elements_text('["a,b",null]'::json)),
            NULL::text NOT IN (SELECT json_array_elements_text('[]'::json)),
            'missing' IN (SELECT json_array_elements_text(NULL::json));
        SELECT json_array_elements_text('["g,1",2,true,null]'::json) AS peer_group;
        SELECT json_array_elements_text(NULL::json) AS no_group;
    """),
    ("netbird", "allowed_user_auto_groups_json", r"""
        CREATE TABLE vocab_nb_allowed_users (
            id text PRIMARY KEY, account_id text, blocked boolean, is_service_user boolean, auto_groups text
        );
        INSERT INTO vocab_nb_allowed_users VALUES ('a0','a',false,false,NULL),
            ('a1','a',false,false,'["g,1","g2","g2"]'), ('a2','a',false,false,'[]'),
            ('blocked','a',true,false,'["g3"]'), ('service','a',false,true,'["g3"]'),
            ('other','b',false,false,'["g3"]');
        SELECT id, ARRAY (SELECT json_array_elements_text(auto_groups::json)) AS auto_groups
        FROM vocab_nb_allowed_users WHERE account_id=$1 AND NOT blocked AND NOT is_service_user
        ORDER BY id \bind a \g
    """),
    ("netbird", "service_access_groups_json", r"""
        CREATE TABLE vocab_nb_service_groups (
            domain text PRIMARY KEY, account_id text, enabled boolean, private boolean,
            access_groups text, proxy_cluster text
        );
        INSERT INTO vocab_nb_service_groups VALUES
            ('empty.test','a',true,false,'[]','main'),
            ('private.test','a',true,true,'["g,1","g3"]','main'),
            ('other.test','b',false,true,'["g3"]',NULL);
        SELECT enabled, private, ARRAY (SELECT json_array_elements_text(access_groups::json))
            AS access_groups, proxy_cluster, domain FROM vocab_nb_service_groups
        WHERE account_id=$1 ORDER BY domain \bind a \g
    """),
    ("netbird", "group_peers_array_parameter", r"""
        CREATE TABLE vocab_nb_members (
            account_id text, group_id text, peer_id text, PRIMARY KEY (group_id, peer_id)
        );
        INSERT INTO vocab_nb_members VALUES ('a','dev,ops','p2'), ('a','dev','p1'), ('b','staff','p3');
        SELECT account_id, group_id, peer_id FROM vocab_nb_members
        WHERE group_id = ANY($1) ORDER BY group_id \bind '{"dev,ops","staff"}' \g
        SELECT count(*) FROM vocab_nb_members WHERE group_id = ANY($1) \bind '{}' \g
        SELECT count(*) FROM vocab_nb_members WHERE group_id = ANY($1) \bind '{missing,NULL}' \g
    """),
    ("netbird", "session_registration_cte_upsert", r"""
        CREATE TABLE vocab_nb_sessions (peer_id text PRIMARY KEY, session_id bigint, instance_id text);
        INSERT INTO vocab_nb_sessions VALUES ('p1', 100, 'old');
        WITH incoming (peer_id, session_id, instance_id) AS (VALUES ($1::text, $2::bigint, $3::text))
        INSERT INTO vocab_nb_sessions (peer_id, session_id, instance_id)
        SELECT peer_id, session_id, instance_id FROM incoming
        ON CONFLICT (peer_id) DO UPDATE SET session_id = excluded.session_id,
            instance_id = excluded.instance_id
        WHERE vocab_nb_sessions.session_id < excluded.session_id \bind p1 99 stale \g
        SELECT peer_id, session_id, instance_id FROM vocab_nb_sessions ORDER BY peer_id;
        WITH incoming (peer_id, session_id, instance_id) AS (VALUES ($1::text, $2::bigint, $3::text))
        INSERT INTO vocab_nb_sessions (peer_id, session_id, instance_id)
        SELECT peer_id, session_id, instance_id FROM incoming
        ON CONFLICT (peer_id) DO UPDATE SET session_id = excluded.session_id,
            instance_id = excluded.instance_id
        WHERE vocab_nb_sessions.session_id < excluded.session_id \bind p1 101 current \g
        SELECT peer_id, session_id, instance_id FROM vocab_nb_sessions ORDER BY peer_id;
    """),
    ("netbird", "peer_read_qualified_wildcard_lock", r"""
        CREATE TABLE vocab_nb_peers (id text PRIMARY KEY, account_id text);
        CREATE TABLE vocab_nb_conn (peer_id text PRIMARY KEY, session_id bigint);
        INSERT INTO vocab_nb_peers VALUES ('p1','a'), ('p2','a'), ('p3','b');
        INSERT INTO vocab_nb_conn VALUES ('p1',42), ('p3',43);
        BEGIN;
        SELECT p.*, pc.session_id FROM vocab_nb_peers AS p
        LEFT JOIN vocab_nb_conn AS pc ON pc.peer_id = p.id
        WHERE p.account_id = $1 ORDER BY p.id FOR UPDATE OF p \bind a \g
        COMMIT;
    """),
    ("netbird", "orphan_instance_recursive_min", """
        CREATE TABLE vocab_nb_orphan_conn (peer_id text PRIMARY KEY, instance_id text);
        CREATE TABLE vocab_nb_instances (id text PRIMARY KEY);
        INSERT INTO vocab_nb_orphan_conn VALUES ('p1','dead'), ('p2','live'), ('p3','dead'),
            ('p4',NULL), ('p5','live');
        INSERT INTO vocab_nb_instances VALUES ('live'), ('idle');
        WITH RECURSIVE ids(id) AS (
            SELECT MIN(instance_id) FROM vocab_nb_orphan_conn
            UNION ALL
            SELECT (SELECT MIN(instance_id) FROM vocab_nb_orphan_conn WHERE instance_id > ids.id)
            FROM ids WHERE ids.id IS NOT NULL
        )
        SELECT id FROM ids WHERE id IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM vocab_nb_instances mi WHERE mi.id = ids.id);
    """),
    ("netbird", "heartbeat_named_interval_parameter", r"""
        CREATE TABLE vocab_nb_heartbeat (id text PRIMARY KEY, last_seen timestamptz);
        INSERT INTO vocab_nb_heartbeat VALUES ('early','2000-01-01T00:00:00Z'),
            ('recent','2099-01-01T00:00:00Z'), ('missing',NULL);
        SELECT * FROM vocab_nb_heartbeat WHERE last_seen < (now() - make_interval(secs => $1))
        \bind 30 \g
    """),
    ("netbird", "policy_resource_like_scoped", r"""
        CREATE TABLE vocab_nb_policies (id text PRIMARY KEY, account_id text);
        CREATE TABLE vocab_nb_rules (
            id text PRIMARY KEY, policy_id text, source_resource text, destination_resource text
        );
        INSERT INTO vocab_nb_policies VALUES ('policy-a','a'), ('policy-b','b');
        INSERT INTO vocab_nb_rules VALUES ('source','policy-a','{"id":"peer"}',NULL),
            ('destination','policy-a',NULL,'{"id":"peer"}'),
            ('other-account','policy-b','{"id":"peer"}',NULL),
            ('unrelated','policy-a','{"id":"peer2"}',NULL);
        SELECT id FROM vocab_nb_rules
        WHERE policy_id IN (SELECT id FROM vocab_nb_policies WHERE account_id = $1)
            AND ((source_resource LIKE $2 OR destination_resource LIKE $3))
        ORDER BY id \bind a '%"peer"%' '%"peer"%' \g
    """),
    ("netbird", "group_resource_like_for_update", r"""
        CREATE TABLE vocab_nb_resources (id text PRIMARY KEY, account_id text, resources text);
        INSERT INTO vocab_nb_resources VALUES ('g1','a','[{"id":"net"}]'),
            ('g2','a','[{"id":"network"}]'), ('g3','b','[{"id":"net"}]');
        BEGIN;
        SELECT * FROM vocab_nb_resources
        WHERE account_id = $1 AND resources LIKE $2 FOR UPDATE \bind a '%"net"%' \g
        COMMIT;
    """),
    ("catalog", "gorm_bound_has_column", r"""
        CREATE TABLE vocab_client_has_column (id text PRIMARY KEY, label text);
        SELECT count(*) FROM INFORMATION_SCHEMA.columns WHERE table_schema = CURRENT_SCHEMA()
            AND table_name = $1 AND column_name = $2 \bind vocab_client_has_column label \g
        SELECT count(*) FROM INFORMATION_SCHEMA.columns WHERE table_schema = CURRENT_SCHEMA()
            AND table_name = $1 AND column_name = $2 \bind vocab_client_has_column absent \g
    """),
    ("catalog", "schema_columns_bound_metadata", r"""
        CREATE TABLE vocab_client_columns (
            id bigint PRIMARY KEY, payload jsonb, label varchar(10) NOT NULL
        );
        SELECT column_name, is_nullable, udt_name, character_maximum_length, ordinal_position
        FROM information_schema.columns WHERE table_schema = CURRENT_SCHEMA() AND table_name = $1
        ORDER BY ordinal_position \bind vocab_client_columns \g
    """),
    ("catalog", "primary_key_column_metadata_join", r"""
        CREATE TABLE vocab_client_key (id text PRIMARY KEY, extra text);
        SELECT count(*) FROM information_schema.key_column_usage kcu
        JOIN information_schema.table_constraints tc
          ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
        WHERE tc.constraint_type = 'PRIMARY KEY' AND kcu.table_name = $1 AND kcu.column_name = $2
        \bind vocab_client_key id \g
        SELECT count(*) FROM information_schema.key_column_usage kcu
        JOIN information_schema.table_constraints tc
          ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
        WHERE tc.constraint_type = 'PRIMARY KEY' AND kcu.table_name = $1 AND kcu.column_name = $2
        \bind vocab_client_key extra \g
    """),
    ("catalog", "pg_attribute_format_type_join", r"""
        CREATE TABLE vocab_client_type (id text PRIMARY KEY, label varchar(12), flags boolean);
        SELECT a.attname AS column_name, format_type(a.atttypid, a.atttypmod) AS data_type
        FROM pg_attribute a JOIN pg_class b ON a.attrelid = b.oid AND b.relnamespace = (
            SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = CURRENT_SCHEMA()
        )
        WHERE a.attnum > 0 AND NOT a.attisdropped AND b.relname = $1 ORDER BY a.attnum
        \bind vocab_client_type \g
    """),
    ("catalog", "qualified_regclass_lookup", r"""
        CREATE TABLE vocab_client_regclass (id text PRIMARY KEY);
        SELECT to_regclass($1)::text, to_regclass($2) IS NULL
        \bind public.vocab_client_regclass public.vocab_missing_regclass \g
    """),
    ("arrays", "ordered_array_agg", """
        CREATE TABLE vocab_client_agg (id integer PRIMARY KEY, bucket integer, entry text);
        INSERT INTO vocab_client_agg VALUES (1,1,'z'), (2,1,'a'), (3,1,NULL), (4,2,'b');
        SELECT bucket, array_agg(entry ORDER BY entry DESC NULLS LAST) AS entries
        FROM vocab_client_agg GROUP BY bucket ORDER BY bucket;
    """),
    ("arrays", "distinct_array_agg", """
        CREATE TABLE vocab_client_distinct_array (id integer PRIMARY KEY, entry integer);
        INSERT INTO vocab_client_distinct_array VALUES (1,13), (2,13), (3,7), (4,NULL), (5,NULL);
        SELECT cardinality(array_agg(DISTINCT entry)), 7 = ANY(array_agg(DISTINCT entry))
        FROM vocab_client_distinct_array;
    """),
    ("arrays", "array_containment_parameter", r"""
        SELECT ARRAY['pgx', 'psycopg'] @> $1::text[], $1::text[] <@ ARRAY['pgx', 'psycopg'],
            ARRAY['pgx', 'psycopg'] @> ARRAY[]::text[] \bind '{pgx}' \g
        SELECT ARRAY['pgx', 'psycopg'] @> $1::text[] \bind '{pgx,jdbc}' \g
    """),
    ("arrays", "array_overlap_parameter", r"""
        SELECT ARRAY['pgx', 'jdbc'] && $1::text[], ARRAY['pgx', 'jdbc'] && ARRAY[]::text[]
        \bind '{jdbc,psycopg}' \g
        SELECT ARRAY['pgx', 'jdbc'] && $1::text[] \bind '{psycopg}' \g
    """),
    ("arrays", "unnest_with_ordinality", r"""
        SELECT entry, position FROM unnest($1::text[]) WITH ORDINALITY AS items(entry,position)
        ORDER BY position \bind '{"x,y",NULL,"z"}' \g
    """),
    ("json", "jsonb_containment_parameter", r"""
        CREATE TABLE vocab_client_json (id integer PRIMARY KEY, payload jsonb);
        INSERT INTO vocab_client_json VALUES (1,'{"name":"ação","tags":["vpn","db"]}'::jsonb),
            (2,'{"name":"test","tags":["db"]}'::jsonb), (3,NULL);
        SELECT id, payload ->> 'name' AS name FROM vocab_client_json WHERE payload @> $1::jsonb
        ORDER BY id \bind '{"tags":["vpn"]}' \g
    """),
    ("json", "jsonb_text_path_parameter", r"""
        SELECT $1::jsonb #>> ARRAY['role','name'], $1::jsonb #>> ARRAY['role','missing'],
            $1::jsonb #>> ARRAY['role','quota']
        \bind '{"role":{"name":"dev","quota":null}}' \g
    """),
    ("writes", "bound_update_returning_transaction", r"""
        CREATE TABLE vocab_client_update (id integer PRIMARY KEY, label text);
        INSERT INTO vocab_client_update VALUES (1,'old'), (2,'untouched');
        BEGIN;
        UPDATE vocab_client_update SET label = $2 WHERE id = $1 RETURNING id, label
        \bind 1 'new label' \g
        UPDATE vocab_client_update SET label = $2 WHERE id = $1 RETURNING id, label
        \bind 3 ignored \g
        SELECT id, label FROM vocab_client_update ORDER BY id;
        ROLLBACK;
        SELECT id, label FROM vocab_client_update ORDER BY id;
    """),
    ("writes", "bound_delete_returning_commit", r"""
        CREATE TABLE vocab_client_delete (id integer PRIMARY KEY, label text);
        INSERT INTO vocab_client_delete VALUES (1,'old'), (2,'keep');
        BEGIN;
        DELETE FROM vocab_client_delete WHERE id = $1 RETURNING id, label \bind 1 \g
        COMMIT;
        SELECT id, label FROM vocab_client_delete ORDER BY id;
    """),
    ("expressions", "bound_ilike_unicode", r"""
        CREATE TABLE vocab_client_ilike (id integer PRIMARY KEY, label text);
        INSERT INTO vocab_client_ilike VALUES (1,'ação'), (2,'Ação'), (3,'ação dupla'), (4,NULL);
        SELECT id, label FROM vocab_client_ilike WHERE label ILIKE $1 ORDER BY id \bind 'Aç__' \g
        SELECT id, label FROM vocab_client_ilike WHERE label NOT ILIKE $1 ORDER BY id \bind 'Aç__' \g
    """),
]

# Reproduced through PGWire against the PostgreSQL 17.12 control.
KNOWN_GAPS = frozenset({
    "heartbeat_named_interval_parameter",
    "group_resource_like_for_update",
    "schema_columns_bound_metadata",
    "primary_key_column_metadata_join",
    "pg_attribute_format_type_join",
    "qualified_regclass_lookup",
    "ordered_array_agg",
    "distinct_array_agg",
    "array_containment_parameter",
    "array_overlap_parameter",
    "unnest_with_ordinality",
    "jsonb_text_path_parameter",
    "bound_update_returning_transaction",
    "bound_delete_returning_commit",
    "bound_ilike_unicode",
})
