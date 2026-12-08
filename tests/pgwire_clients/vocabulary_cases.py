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
