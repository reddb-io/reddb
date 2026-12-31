#![allow(unexpected_cfgs)]

#[path = "../../../reddb-engine/tests/support/codec_corpus.rs"]
pub mod codec_corpus;
#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "sql_query/added_column_reads.rs"]
mod added_column_reads;
#[path = "sql_query/adr_0087_canonical_taxonomy.rs"]
mod adr_0087_canonical_taxonomy;
#[path = "sql_query/aggregate_column_casing_diag.rs"]
mod aggregate_column_casing_diag;
#[path = "sql_query/alias_rid_explain_regressions.rs"]
mod alias_rid_explain_regressions;
#[path = "sql_query/change_by_row_id.rs"]
mod change_by_row_id;
#[path = "sql_query/columnar_activation_e2e.rs"]
mod columnar_activation_e2e;
#[path = "sql_query/columnar_read_bridge_e2e.rs"]
mod columnar_read_bridge_e2e;
#[path = "sql_query/columnar_sql.rs"]
mod columnar_sql;
#[path = "sql_query/conflict_returning.rs"]
mod conflict_returning;
#[path = "sql_query/constant_cast.rs"]
mod constant_cast;
#[path = "sql_query/copy_from_file.rs"]
mod copy_from_file;
#[path = "sql_query/dotted_collection_names.rs"]
mod dotted_collection_names;
#[path = "sql_query/enum_lists.rs"]
mod enum_lists;
#[path = "sql_query/explain_count_scan.rs"]
mod explain_count_scan;
#[path = "sql_query/generated_columns_are_not_written.rs"]
mod generated_columns_are_not_written;
#[path = "sql_query/group_by_after_restart.rs"]
mod group_by_after_restart;
#[path = "sql_query/grouped_subqueries.rs"]
mod grouped_subqueries;
#[path = "sql_query/hotfix_and_wave_regressions.rs"]
mod hotfix_and_wave_regressions;
#[path = "sql_query/insert_select_star.rs"]
mod insert_select_star;
#[path = "sql_query/integration_result_column_ordering.rs"]
mod integration_result_column_ordering;
#[path = "sql_query/issue_1708_array_literal_typing.rs"]
mod issue_1708_array_literal_typing;
#[path = "sql_query/join_min_max.rs"]
mod join_min_max;
#[path = "sql_query/join_subqueries.rs"]
mod join_subqueries;
#[path = "sql_query/joined_selects.rs"]
mod joined_selects;
#[path = "sql_query/joined_view_in_subquery.rs"]
mod joined_view_in_subquery;
#[path = "sql_query/keyword_columns.rs"]
mod keyword_columns;
#[path = "sql_query/limited_offset_windows.rs"]
mod limited_offset_windows;
#[path = "sql_query/many_rows_in_one_statement.rs"]
mod many_rows_in_one_statement;
#[path = "sql_query/missing_field_predicates.rs"]
mod missing_field_predicates;
#[path = "sql_query/numbered_columns.rs"]
mod numbered_columns;
#[path = "sql_query/numeric_overflow.rs"]
mod numeric_overflow;
#[path = "sql_query/order_by_keys.rs"]
mod order_by_keys;
#[path = "sql_query/patches_at_once.rs"]
mod patches_at_once;
#[path = "sql_query/portable_query_engine.rs"]
mod portable_query_engine;
#[path = "sql_query/positional_row_update_reopen.rs"]
mod positional_row_update_reopen;
#[path = "sql_query/positional_rows.rs"]
mod positional_rows;
#[path = "sql_query/range_count.rs"]
mod range_count;
#[path = "sql_query/repro_issue4_column_names_reopen.rs"]
mod repro_issue4_column_names_reopen;
#[path = "sql_query/row_id_lookup.rs"]
mod row_id_lookup;
#[path = "sql_query/runtime_query_behavior.rs"]
mod runtime_query_behavior;
#[path = "sql_query/sql_result_parity.rs"]
mod sql_result_parity;
#[path = "sql_query/sql_table_projection.rs"]
mod sql_table_projection;
#[path = "sql_query/star_shows_every_column.rs"]
mod star_shows_every_column;
#[path = "sql_query/subqueries_over_documents.rs"]
mod subqueries_over_documents;
#[path = "sql_query/table_definition.rs"]
mod table_definition;
#[path = "sql_query/unknown_functions.rs"]
mod unknown_functions;
#[path = "sql_query/update_in_list.rs"]
mod update_in_list;
#[path = "sql_query/update_with_null.rs"]
mod update_with_null;
#[path = "sql_query/whole_number_conditions.rs"]
mod whole_number_conditions;
#[path = "sql_query/window_rows.rs"]
mod window_rows;
#[path = "sql_query/with_column_names.rs"]
mod with_column_names;
