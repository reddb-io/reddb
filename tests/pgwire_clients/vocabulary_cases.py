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

# Confirmed mismatches are included in the headline coverage and published
# with their PostgreSQL and RedDB observations. Every other form gates CI.
KNOWN_GAPS = frozenset({
    "identity_column",
    "alter_table_add_column_default",
    "update_from",
    "delete_using",
    "merge",
    "savepoint",
    "inner_join_using",
    "full_outer_join",
    "left_join_lateral",
    "correlated_scalar_aggregate",
    "jsonb_text_extraction",
    "jsonb_contains",
    "jsonb_set",
    "array_subscript",
    "at_time_zone",
    "date_bin",
})
