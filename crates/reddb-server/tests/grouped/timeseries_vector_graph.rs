#![allow(unexpected_cfgs)]

#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "timeseries_vector_graph/asof_join.rs"]
mod asof_join;
#[path = "timeseries_vector_graph/cron_agenda_bench.rs"]
mod cron_agenda_bench;
#[path = "timeseries_vector_graph/cron_type.rs"]
mod cron_type;
#[path = "timeseries_vector_graph/graph_cold_endpoint.rs"]
mod graph_cold_endpoint;
#[path = "timeseries_vector_graph/leaderboard_rank_e2e.rs"]
mod leaderboard_rank_e2e;
#[path = "timeseries_vector_graph/runtime_analytics_schema_registry.rs"]
mod runtime_analytics_schema_registry;
#[path = "timeseries_vector_graph/runtime_blockchain_chain_insert.rs"]
mod runtime_blockchain_chain_insert;
#[path = "timeseries_vector_graph/runtime_blockchain_kind.rs"]
mod runtime_blockchain_kind;
#[path = "timeseries_vector_graph/runtime_blockchain_verify_chain.rs"]
mod runtime_blockchain_verify_chain;
#[path = "timeseries_vector_graph/search_text_context_index.rs"]
mod search_text_context_index;
#[path = "timeseries_vector_graph/time_series_gapfill.rs"]
mod time_series_gapfill;
#[path = "timeseries_vector_graph/time_series_group_tags.rs"]
mod time_series_group_tags;
#[path = "timeseries_vector_graph/time_series_last_value.rs"]
mod time_series_last_value;
#[path = "timeseries_vector_graph/time_series_latest.rs"]
mod time_series_latest;
#[path = "timeseries_vector_graph/time_series_tag_range.rs"]
mod time_series_tag_range;
#[path = "timeseries_vector_graph/vector_search_missing_values.rs"]
mod vector_search_missing_values;
#[path = "timeseries_vector_graph/vector_search_parameters.rs"]
mod vector_search_parameters;
#[path = "timeseries_vector_graph/vision_enrichment.rs"]
mod vision_enrichment;
