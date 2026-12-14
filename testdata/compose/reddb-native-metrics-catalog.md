# Catálogo de métricas nativas do RedDB

## Escopo e leitura do catálogo

O RedDB exporta **148 famílias** de métricas operacionais próprias em
`GET /metrics` e `GET /v1/ops/metrics`. O catálogo foi conferido no código e
em um scrape autenticado do candidato à versão **1.51.0**, compilado sobre
o RedDB **1.50.2**, cujo binário local respondeu `reddb 1.50.2`. A amostra
standalone, com carga HTTP, SQL e conexões, continha **96 famílias
com valores**, incluindo as cinco novas. Das 52 restantes, o endpoint
declarou 14 sem amostras e omitiu 38. Réplicas, arquivo de WAL
serverless, limites configurados e operações específicas podem produzir
séries adicionais.

- Os endpoints exigem a capacidade de operador `ops:read:cluster`. A coluna
  **Piloto** indica a seleção do [scrape de dashboards](reddb-native-metrics.prometheus.yml),
  que mantém 37 famílias de métricas e retém apenas o agregado
  `namespace="__all__"` para métricas de cache com esse label.
- A coluna **Scrape** mostra as famílias com amostras no teste local. Um traço
  indica ausência na amostra. Séries de backup recente aparecem após backup
  bem-sucedido, limites aparecem quando configurados e as do arquivo
  serverless requerem o arquivador ativo. Séries de fila, claim, IA,
  adaptador por tenant e cota variam com a atividade.
- Gauges mostram estados ou valores atuais, counters acumulam eventos e
  histogramas publicam `_bucket`, `_sum` e `_count`. Apenas `_bucket` tem
  o label `le`. Cada linha de histograma representa uma família.
- Os labels da tabela vêm do RedDB. O Prometheus anexa `job` e `instance`
  e gera `up` e `scrape_*` no coletor. O endpoint bruto é de uso
  operacional e inclui labels legados como `principal`, `tenant`,
  `scope`, `namespace` e `collection`. Restrinja o acesso ao endpoint
  no plano de monitoramento e use a seleção do piloto no coletor do dashboard.

Cinco famílias entram com este candidato. `reddb_connections_active`,
`reddb_connections_accepted_total`, `reddb_connections_rejected_total`,
`reddb_http_edge_responses_total` e `reddb_query_failures_total`.

Para consultas de taxa, média e percentis, veja o
[contrato de scrape do piloto](reddb-native-metrics.md). As durações de SQL
e HTTP medem ciclos no servidor. Use instrumentação no cliente para latência
ponta a ponta, incluindo fila, rede e pool do cliente. O catálogo é do
RedDB nativo, cujos listeners são HTTP/HTTPS, PostgreSQL wire, RedWire e gRPC.
Métricas do Redis upstream usam um scrape separado.

CPU do processo, RSS e tráfego de rede total por direção exigem outra fonte
de coleta. Bytes e páginas existentes descrevem o armazenamento do banco e
os caches. A ocupação por HyperTable tem metadados no catálogo
`red.hypertable_chunks`, fora deste scrape. As métricas de remote write
medem o adaptador. As séries ingeridas de aplicações têm seu próprio
caminho de consulta.

## Saúde e ciclo de vida

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_uptime_seconds` | gauge | — | Sim | Sim | Segundos desde a inicialização do runtime. |
| `reddb_health_status` | gauge | — | Sim | Sim | Estado do runtime: 0 iniciando ou indisponível, 1 degradado ou drenando, 2 pronto. |
| `reddb_phase` | gauge | `phase` | Sim | — | Fase atual do runtime, com valor 1. |
| `reddb_read_only` | gauge | — | Sim | — | Vale 1 quando mutações públicas estão bloqueadas. |
| `reddb_cold_start_duration_seconds` | gauge | — | Sim | — | Segundos da inicialização do processo até a prontidão. |
| `reddb_cold_start_phase_seconds` | gauge | `phase` | Sim | — | Segundos de inicialização por fase. |

## Conexões e HTTP

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_connections_active` | gauge | `transport` | Sim | Sim | Conexões abertas na camada de transporte do servidor. |
| `reddb_connections_accepted_total` | counter | `transport` | Sim | Sim | Conexões aceitas ou classificadas pelo listener. |
| `reddb_connections_rejected_total` | counter | `transport` | Sim | Sim | Conexões recusadas após o aceite do socket em caminhos que medem a recusa. Sem série para HTTP sem TLS, gRPC ou RedWire servido apenas na porta compartilhada. |
| `reddb_http_edge_responses_total` | counter | `status`, `transport` | Sim | Sim | Respostas HTTP prontas para envio na borda. |
| `reddb_http_requests_total` | counter | `method`, `route`, `status` | Sim | Sim | Respostas do roteador HTTP, por método, rota normalizada e classe de status. |
| `http_active_handler_threads` | gauge | `transport` | Sim | Sim | Requests admitidos no handler HTTP/HTTPS. O valor do limitador é compartilhado entre os transportes. |
| `http_handler_cap` | gauge | `transport` | Sim | Sim | Cap de requests HTTP/HTTPS simultâneos. O valor é compartilhado entre os transportes. |
| `http_handler_rejected_total` | counter | `reason`, `transport` | Sim | Sim | Rejeições de requests na admissão ou execução HTTP/HTTPS. |
| `http_handler_duration_seconds` | histogram | `transport` | Sim | Sim | Segundos de duração do handler HTTP/HTTPS no servidor. |
| `http_execution_queue_wait_seconds` | histogram | `transport` | Sim | Sim | Segundos de espera de um request HTTP/HTTPS pela execução no engine. |

## Queries, concorrência e pool do engine

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_query_duration_seconds` | histogram | `kind` | Sim | Sim | Segundos de execução por tipo de query. A série `_count` contabiliza o mesmo ciclo. |
| `reddb_query_failures_total` | counter | — | Sim | Sim | Queries que terminaram com erro no ciclo instrumentado do engine. |
| `reddb_node_active_queries` | gauge | `node_id` | Sim | — | Queries em execução no nó. |
| `reddb_node_connects_total` | counter | `node_id` | Sim | — | Aquisições no pool interno do nó. |
| `reddb_node_disconnects_total` | counter | `node_id` | Sim | — | Devoluções ao pool interno do nó. |
| `reddb_execution_active_limit` | gauge | — | Sim | — | Limite de chamadas simultâneas ao engine. |
| `reddb_execution_active` | gauge | — | Sim | — | Chamadas em execução no engine. |
| `reddb_execution_queued` | gauge | — | Sim | — | Chamadas aguardando um slot de execução no engine. |
| `reddb_execution_queue_limit` | gauge | — | Sim | — | Cap da fila de execução do engine. |
| `http_execution_workers` | gauge | — | Sim | Sim | Alias de compatibilidade de `reddb_execution_active_limit`. |
| `http_execution_active` | gauge | — | Sim | Sim | Alias de compatibilidade de `reddb_execution_active`. |
| `http_execution_queued` | gauge | — | Sim | Sim | Alias de compatibilidade de `reddb_execution_queued`. |
| `http_execution_queue_capacity` | gauge | — | Sim | Sim | Alias de compatibilidade de `reddb_execution_queue_limit`. |
| `reddb_claim_attempts_total` | counter | `collection`, `model` | — | — | Instruções `UPDATE ... CLAIM` tentadas. |
| `reddb_claim_successful_total` | counter | `collection`, `model` | — | — | Linhas obtidas via `UPDATE ... CLAIM`. |
| `reddb_claim_misses_total` | counter | `collection`, `model` | — | — | Tentativas de claim que não encontraram linhas elegíveis. |
| `reddb_claim_skipped_locked_candidates_total` | counter | `collection`, `model` | — | Sim | Linhas candidatas ignoradas porque outro claim manteve o lock. |

## Armazenamento, checkpoints e TTL

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_db_size_bytes` | gauge | — | Sim | Sim | Bytes do arquivo principal em disco. |
| `reddb_storage_pages` | gauge | `state` | Sim | — | Páginas físicas por estado de alocação. |
| `reddb_checkpoint_reader_deferrals_total` | counter | — | Sim | Sim | Coleções com checkpoint adiado por leitura ativa. |
| `reddb_checkpoint_forced_publications_total` | counter | — | Sim | Sim | Coleções copiadas integralmente quando o WAL retido atingiu o limite. |
| `reddb_checkpoint_deferred_collections` | gauge | — | Sim | Sim | Coleções cuja publicação foi adiada no último checkpoint. |
| `reddb_checkpoint_deferred_wal_bytes` | gauge | — | Sim | Sim | Bytes de WAL preservados no último checkpoint por adiamentos. |
| `reddb_ttl_rows_swept_total` | counter | — | Sim | — | Linhas expiradas por TTL individual e removidas pelo sweep. |
| `reddb_ttl_pending_sweep_estimate` | gauge | — | Sim | — | Estimativa de linhas expiradas ainda elegíveis para limpeza. |
| `reddb_ttl_last_sweep_duration_seconds` | gauge | — | Sim | — | Maior duração, em segundos, entre os últimos sweeps por coleção. |

## Backups, WAL e recuperação serverless

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_backup_last_success_timestamp_seconds` | gauge | — | — | — | Timestamp Unix em segundos do último backup bem-sucedido. |
| `reddb_backup_age_seconds` | gauge | — | — | — | Segundos decorridos desde o último backup bem-sucedido. |
| `reddb_backup_last_duration_seconds` | gauge | — | — | — | Segundos da execução do último backup bem-sucedido. |
| `reddb_backup_failures_total` | counter | — | Sim | — | Backups com falha. |
| `reddb_backup_total_total` | counter | — | Sim | — | Backups bem-sucedidos. |
| `reddb_wal_current_lsn` | gauge | — | Sim | Sim | Posição LSN atual do WAL local. |
| `reddb_wal_last_archived_lsn` | gauge | — | Sim | Sim | Posição LSN do último segmento arquivado. |
| `reddb_wal_archive_lag_records` | gauge | — | Sim | Sim | Distância em registros entre o WAL local e o arquivado. |
| `reddb_writer_lease_state` | gauge | `state` | Sim | — | Estado do lease de escrita, com valor 1. |
| `reddb_serverless_wal_archive_lag_seconds` | gauge | — | — | — | Idade em segundos do registro confirmado mais antigo que ainda aguarda arquivamento. |
| `reddb_serverless_wal_archive_lag_bytes` | gauge | — | — | — | Bytes capturados do WAL que ainda aguardam arquivamento. |
| `reddb_serverless_wal_archive_lag_bound_seconds` | gauge | — | — | — | Limite em segundos da janela de arquivamento mais upload. |
| `reddb_serverless_wal_archive_over_bound` | gauge | — | — | — | Vale 1 enquanto o atraso ultrapassa o limite. |
| `reddb_serverless_wal_archive_last_lsn` | gauge | — | — | — | Último LSN do fluxo de arquivamento durável no armazenamento de objetos. |
| `reddb_serverless_wal_archive_captured_lsn` | gauge | — | — | — | Último LSN do fluxo de arquivamento capturado do WAL local. |
| `reddb_serverless_wal_archive_epoch` | gauge | — | — | — | Época do escritor que possui os novos LSNs do fluxo. |
| `reddb_serverless_generation_wal_lsn` | gauge | — | — | — | Último LSN do fluxo incluído na geração atual. |
| `reddb_serverless_restore_duration_seconds` | gauge | — | — | — | Segundos de restauração da geração na inicialização. |
| `reddb_serverless_wal_archive_segments_total` | counter | — | — | — | Segmentos do WAL enviados. |
| `reddb_serverless_wal_archive_bytes_total` | counter | — | — | — | Bytes de segmentos do WAL enviados. |
| `reddb_serverless_object_put_requests_total` | counter | — | — | — | Requests PUT emitidos para arquivamento e gerações no armazenamento de objetos. |
| `reddb_serverless_wal_archive_upload_errors_total` | counter | — | — | — | Falhas de upload de segmentos do WAL. |
| `reddb_serverless_wal_archive_lag_over_bound_total` | counter | — | — | — | Vezes em que o atraso excedeu o limite. |
| `reddb_serverless_generations_published_total` | counter | — | — | — | Gerações físicas publicadas como atuais. |
| `reddb_serverless_generation_errors_total` | counter | — | — | — | Falhas na publicação de gerações. |

## Replicação e commits

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_replication_role` | gauge | `role` | Sim | Sim | Papel da instância na topologia, com valor 1. |
| `reddb_replica_count` | gauge | — | Sim | Sim | Réplicas registradas no primário. |
| `reddb_replica_ack_lsn` | gauge | `replica_id` | — | — | Último LSN confirmado pela réplica. |
| `reddb_replica_applied_lsn` | gauge | `replica_id` | — | — | Último LSN aplicado, exposto pelo primário a partir do ACK. |
| `reddb_replica_durable_lsn` | gauge | `replica_id` | — | — | Último LSN que a réplica reportou como durável. |
| `reddb_replica_lag_records` | gauge | `replica_id` | — | — | Distância em registros entre o último LSN enviado e o aplicado. |
| `reddb_replica_lag_seconds` | gauge | `replica_id` | — | — | Segundos desde o último contato do primário com a réplica. |
| `reddb_slo_lag_budget_remaining_seconds` | gauge | `replica_id` | — | — | Segundos restantes do orçamento de atraso da réplica. Valores negativos indicam violação. |
| `reddb_replica_apply_errors_total` | counter | `kind` ou `replica_id` | Sim | Sim | Erros de aplicação de WAL reportados por réplica ou contabilizados localmente por tipo. |
| `reddb_replica_divergence_total` | counter | `replica_id` | — | — | Erros de divergência de WAL reportados pela réplica. |
| `reddb_replica_apply_health` | gauge | `state` | — | — | Último estado conhecido da aplicação na réplica, com valor 1. |
| `reddb_replication_flow_control_throttled` | gauge | — | Sim | — | Vale 1 quando o atraso das réplicas do quórum limita a admissão de escritas. |
| `reddb_replication_flow_control_soft_target_lsn` | gauge | — | Sim | — | Distância em registros a partir da qual escritas sofrem limitação. Zero desativa o controle. |
| `reddb_replication_flow_control_in_quorum_lag_lsn` | gauge | — | Sim | — | Maior atraso, em registros, nas réplicas do quórum. |
| `reddb_replication_full_resync_total` | counter | — | Sim | — | Solicitações de replicação que exigiram reinicialização completa da réplica. |
| `reddb_replication_partial_resync_total` | counter | — | Sim | — | Solicitações de replicação atendidas incrementalmente. |
| `reddb_replication_reconnects_total` | counter | `replica_id` na réplica | Sim | — | Reconexões do link primário–réplica, excluindo a conexão inicial. |
| `reddb_replication_apply_bytes_total` | counter | — | Sim | — | Bytes de payload aplicados a partir do WAL do primário. |
| `reddb_replication_apply_records_total` | counter | — | Sim | — | Registros lógicos aplicados a partir do WAL do primário. |
| `reddb_primary_replica_wal_retained_bytes` | gauge | — | Sim | — | Bytes de WAL retidos antes da poda. |
| `reddb_primary_replica_wal_retained_after_prune_bytes` | gauge | — | Sim | — | Bytes de WAL que devem permanecer após a poda elegível. |
| `reddb_primary_replica_wal_oldest_required_lsn` | gauge | — | Sim | — | LSN mais antigo necessário para os slots. Zero indica valor indisponível. |
| `reddb_primary_replica_wal_removable_segments` | gauge | — | Sim | — | Segmentos de WAL elegíveis para poda. |
| `reddb_primary_replica_wal_retention_error` | gauge | — | Sim | — | Vale 1 quando o cálculo de retenção do WAL falha. |
| `reddb_commit_wait_total` | counter | `outcome` | Sim | — | Resultados da espera de commits. |
| `reddb_commit_wait_last_seconds` | gauge | — | Sim | — | Segundos da última espera de commit. |
| `reddb_commit_watermark_lsn` | gauge | — | Sim | — | Maior LSN durável no quórum síncrono ativo. |
| `reddb_primary_commit_policy` | gauge | `policy` | Sim | — | Política de commit do primário, com valor 1. |

## Limites e cotas

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_limit_db_size_bytes` | gauge | — | — | Sim | Limite do arquivo principal em bytes. |
| `reddb_limit_connections` | gauge | — | — | — | Limite configurado de conexões. |
| `reddb_limit_qps` | gauge | — | — | — | Limite configurado de consultas por segundo. |
| `reddb_limit_batch_size` | gauge | — | — | — | Limite configurado de itens por lote. |
| `reddb_limit_memory_bytes` | gauge | — | — | Sim | Orçamento configurado de memória em bytes. |
| `reddb_quota_rejected_total` | counter | `principal` | — | — | Rejeições por cota de taxa do principal. |

## Blob Cache, cache de resultados e KV

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_cache_blob_get_total` | counter | `namespace`, `result` | Sim | Sim | Resultados de leitura do Blob Cache, incluindo hits e misses. |
| `reddb_cache_blob_put_total` | counter | `namespace`, `outcome` | Sim | — | Resultados de gravação no Blob Cache. |
| `reddb_cache_blob_invalidate_total` | counter | `kind`, `namespace` | Sim | — | Invalidações no Blob Cache. |
| `reddb_cache_blob_evict_total` | counter | `namespace`, `reason` | Sim | Sim | Remoções do Blob Cache por motivo. |
| `reddb_cache_blob_l1_bytes_in_use` | gauge | `namespace` | Sim | Sim | Estimativa de bytes residentes no L1 do Blob Cache. |
| `reddb_cache_blob_l1_bytes_max` | gauge | — | Sim | Sim | Limite de bytes no L1 após aplicar o orçamento de memória. |
| `reddb_cache_blob_namespace_bytes_max` | gauge | — | Sim | — | Limite em bytes do L1 por namespace. |
| `reddb_cache_blob_l1_entries` | gauge | `namespace` | Sim | Sim | Entradas residentes no L1 do Blob Cache. |
| `reddb_cache_blob_namespaces` | gauge | — | Sim | — | Namespaces ativos do Blob Cache. |
| `reddb_cache_blob_namespaces_max` | gauge | — | Sim | — | Limite de namespaces do Blob Cache. |
| `reddb_cache_blob_l2_bytes_in_use` | gauge | `namespace` | Sim | — | Bytes usados pelo L2 do Blob Cache. |
| `reddb_cache_blob_l2_full_rejections_total` | counter | `namespace` | Sim | — | Gravações recusadas porque o L2 está cheio. |
| `reddb_cache_blob_version_mismatch_total` | counter | `namespace` | Sim | — | Divergências de versão em compare-and-swap do Blob Cache. |
| `reddb_result_cache_hit_total` | counter | — | Sim | — | Acertos no cache de resultados. |
| `reddb_result_cache_miss_total` | counter | — | Sim | — | Consultas que exigiram recomputar um resultado. |
| `reddb_result_cache_evict_total` | counter | — | Sim | — | Entradas removidas do cache de resultados por capacidade. |
| `reddb_kv_ops_total` | counter | `verb` | Sim | — | Operações do KV nativo por verbo. |
| `reddb_kv_cas_total` | counter | `outcome` | Sim | — | Resultados de compare-and-swap do KV nativo. |
| `reddb_kv_watch_streams_active` | gauge | — | Sim | — | Streams WATCH do KV ativos. |
| `reddb_kv_watch_events_emitted_total` | counter | — | Sim | — | Eventos emitidos pelos WATCH do KV. |
| `reddb_kv_watch_drops_total` | counter | — | Sim | — | Eventos WATCH descartados por lotação dos buffers de assinantes. |

## Filas e entrega de eventos

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `queue_delivered_total` | counter | `group`, `mode`, `queue` | — | — | Mensagens entregues a consumidores. |
| `queue_acked_total` | counter | `group`, `mode`, `queue` | — | — | Mensagens com confirmação positiva. |
| `queue_nacked_total` | counter | `group`, `mode`, `outcome`, `queue` | — | — | Mensagens com confirmação negativa. |
| `queue_pending_gauge` | gauge | `group`, `queue` | — | — | Mensagens entregues ainda sem confirmação. |
| `queue_wait_started_total` | counter | `queue`, `scope` | — | — | Esperas de leitura de fila iniciadas. |
| `queue_wait_woken_total` | counter | `queue`, `scope` | — | — | Esperas encerradas com entrega. |
| `queue_wait_timed_out_total` | counter | `queue`, `scope` | — | — | Esperas encerradas no prazo sem entrega. |
| `queue_wait_cancelled_total` | counter | `queue`, `scope` | — | — | Esperas canceladas pelo registro da fila. |
| `queue_wait_duration_ms` | histogram | `queue`, `scope` | — | — | Duração da espera de leitura da fila em milissegundos. |
| `reddb_events_enqueued_total` | counter | — | Sim | — | Eventos enviados com sucesso à fila de destino. |
| `reddb_events_drain_retries_total` | counter | `reason` | Sim | — | Falhas de envio que acionaram roteamento para a fila de mensagens mortas. |
| `reddb_events_dlq_total` | counter | — | Sim | — | Eventos enviados à fila de mensagens mortas. |

## Ingestão e adaptador Prometheus

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_metrics_remote_write_samples_accepted_total` | counter | — | Sim | — | Amostras recebidas e aceitas por remote write. |
| `reddb_metrics_remote_write_series_accepted_total` | counter | — | Sim | — | Séries recebidas e aceitas por remote write. |
| `reddb_metrics_remote_write_samples_rejected_total` | counter | — | Sim | — | Amostras recusadas no remote write. |
| `reddb_metrics_remote_write_series_rejected_total` | counter | — | Sim | — | Séries recusadas no remote write. |
| `reddb_metrics_remote_write_series_rejected_by_reason_total` | counter | `reason` | Sim | — | Séries recusadas no remote write por motivo. |
| `reddb_metrics_tenant_activity_total` | counter | `namespace`, `operation`, `tenant` | — | — | Requests do adaptador por tenant, namespace e operação. |

## IA e embeddings

| Família | Tipo | Labels do RedDB | Scrape | Piloto | O que mede |
| --- | --- | --- | --- | --- | --- |
| `reddb_ai_embedding_dedup_hits_total` | counter | — | Sim | — | Acertos no cache de deduplicação de embeddings. |
| `reddb_ai_embedding_dedup_misses_total` | counter | — | Sim | — | Consultas sem resultado no cache de deduplicação. |
| `reddb_ai_embedding_chunked_total` | counter | — | Sim | — | Textos divididos antes de gerar embeddings. |
| `reddb_ai_provider_requests_total` | counter | `model`, `provider`, `status` | — | — | Requests de embeddings enviados a provedores, por resultado. |
| `reddb_ai_provider_request_duration_ms` | histogram | `model`, `provider` | — | — | Latência dos requests ao provedor em milissegundos. |
| `reddb_ai_provider_retries_total` | counter | `provider`, `reason` | — | — | Novas tentativas de requests ao provedor. |
| `reddb_ai_embedding_batch_size` | histogram | `provider` | — | — | Distribuição da quantidade de itens nos sublotes de embeddings. |
| `reddb_ai_text_tokens_total` | counter | `model`, `provider` | — | — | Tokens reportados pelo provedor, quando disponíveis. |
