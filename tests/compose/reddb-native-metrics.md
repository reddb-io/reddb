# RedDB 1.50.1 — contrato de scrape para dashboards

O baseline é a tag [v1.50.1](https://github.com/reddb-io/reddb/releases/tag/v1.50.1), commit
`8e4072f4d2ea99b19154f3c279194ef60273e3b2`. O executável oficial Windows x86-64
validado por SHA-256 retornou `reddb 1.50.1`. As séries marcadas **patch local**
requerem este checkout compilado. O número de versão continua 1.50.1 e não
identifica sozinho se um binário contém o patch.

O RedDB expõe HTTP/HTTPS, PostgreSQL wire, RedWire e gRPC, com HTTP, gRPC e
RedWire também disponíveis pelo roteador de porta compartilhada. O código de
1.50.1 não oferece um listener Redis/RESP. Os nomes abaixo descrevem o engine
nativo. O Redis upstream fica como referência de interoperabilidade.

O [catálogo completo](reddb-native-metrics-catalog.md) do candidato lista as famílias, os labels,
as séries vistas no scrape local e a seleção do piloto.

## P0

As consultas usam Prometheus completo. Use `job="reddb-native"` para selecionar
este scrape e `instance` para identificar a instância operacional. As médias e
percentis ficam em segundos. Os contadores e histogramas são cumulativos desde
o início do processo e `rate()` toma a diferença na janela com ajuste de reset.
Uma série por rota ou tipo pode surgir com a primeira ocorrência. A taxa
precisa de pelo menos duas amostras da série na janela.

| Sinal e origem | Série, tipo, unidade e labels | Estado | PromQL |
| --- | --- | --- | --- |
| Disponibilidade do scrape, pelo Prometheus, e fase do engine em [`handle_metrics`](../../crates/reddb-server/src/server/handlers_admin_metrics.rs) | `up`, gauge 0/1, `job,instance`. `reddb_health_status`, gauge 0 iniciando/parado, 1 drenando, 2 pronto, com labels do scrape. | Disponível em 1.50.1. Falha de autenticação ou da ponte também produz `up=0`. | `up{job="reddb-native"}`. Indicador de pronto `reddb_health_status{job="reddb-native"} == bool 2`. |
| Uptime de runtime, em `handle_metrics` | `reddb_uptime_seconds`, gauge em segundos, sem labels do engine. | Disponível em 1.50.1. | `reddb_uptime_seconds{job="reddb-native"}` |
| Conexões abertas agora e pico amostral, nos listeners HTTP(S), gRPC, PostgreSQL wire e RedWire | `reddb_connections_active{transport}`, gauge em conexões. | Exige instrumentação no release. Disponível no patch local. | `reddb_connections_active{job="reddb-native"}` e `max_over_time(reddb_connections_active{job="reddb-native"}[1h])`. O pico considera os valores coletados. |
| Conexões aceitas, nos listeners e na classificação HTTP/gRPC/RedWire do roteador | `reddb_connections_accepted_total{transport}`, counter em conexões aceitas ou classificadas. | Exige instrumentação no release. Disponível no patch local. | `rate(reddb_connections_accepted_total{job="reddb-native"}[5m])` |
| Conexões recusadas após o aceite, pelo cap do listener dedicado PostgreSQL wire/RedWire ou falha/timeout de TLS no listener HTTPS/RedWire TLS | `reddb_connections_rejected_total{transport}`, counter em conexões. | Exige instrumentação no release. Disponível no patch local. Para recusa anterior ao aceite TCP, a fonte é o kernel ou o balanceador. | `rate(reddb_connections_rejected_total{job="reddb-native"}[5m])` |
| Requests e erros HTTP por rota no [router](../../crates/reddb-server/src/server/routing.rs) | `reddb_http_requests_total{method,route,status}`, counter em respostas despachadas pelo router. `route` é um template estático ou `__unmatched__`, `status` é a classe. | Disponível em 1.50.1. Use para rotas. Rejeições anteriores ao despacho e caminhos servidos diretamente pela borda ficam fora desse contador. | `sum by (instance,route) (rate(reddb_http_requests_total{job="reddb-native"}[5m]))`. Para a série de erros acrescente `status=~"4xx\|5xx"` ao seletor. |
| Requests e erros HTTP na [borda](../../crates/reddb-server/src/server/axum_edge.rs) | `reddb_http_edge_responses_total{transport,status}`, counter em respostas prontas para envio, incluindo erros na leitura do corpo, rejeições de capacidade, streaming e respostas do router. | Exige instrumentação no release. Disponível no patch local. Mede as respostas criadas pelo fallback HTTP, inclusive seus retornos antecipados. O upgrade RedWire/WSS e erros de protocolo tratados diretamente pelo Hyper ficam fora. | `sum by (instance,transport) (rate(reddb_http_edge_responses_total{job="reddb-native"}[5m]))`. Taxa fracionária abaixo. |
| Rejeições explícitas HTTP em [`HttpHandlerMetrics`](../../crates/reddb-server/src/server/http_handler_metrics.rs) | `http_handler_rejected_total{transport,reason}`, counter em requests. Motivos fechados para cap, cap por principal, fila cheia e deadlines. | Disponível em 1.50.1. Pode coincidir com uma resposta contada na borda. | `sum by (instance,transport,reason) (rate(http_handler_rejected_total{job="reddb-native"}[5m]))` |
| Duração de handler HTTP na borda | `http_handler_duration_seconds_{bucket,sum,count}`, histograma em segundos, `transport` e `le` nos buckets. | Disponível em 1.50.1. Desde a entrada no handler, antes de ler o corpo, até construir a resposta. Inclui espera na admissão de execução. Em streaming mede até retornar o corpo para o Hyper, sem esperar a transmissão do último byte. Falha de leitura do corpo e rejeições antecipadas de cap/global ou por principal ficam de fora. | Média, p95 e p99 abaixo. |
| Queries/s e duração no [ciclo do engine](../../crates/reddb-server/src/runtime/impl_core.rs) | `reddb_query_duration_seconds_{bucket,sum,count}`, histograma em segundos, `kind` e `le` nos buckets. Queries que falham entram no bucket de tipo `internal`. | Disponível em 1.50.1. Do início de `execute_query*` ao fim da execução e das checagens de resultado. Conta o ciclo instrumentado do engine, inclusive chamadas internas. Operações nativas fora desse ciclo, como caminhos sintéticos do PgWire, não compõem o total. | `sum by (instance,kind) (rate(reddb_query_duration_seconds_count{job="reddb-native"}[5m]))`. Média, p95 e p99 abaixo. |
| Falhas de query no ciclo do engine | `reddb_query_failures_total`, counter de resultados de erro, sem labels do engine. | Exige instrumentação no release. Disponível no patch local. A classe `internal` inclui consultas internas bem-sucedidas e não isola falhas no release. | `rate(reddb_query_failures_total{job="reddb-native"}[5m])`. Divida pela taxa de `_count` agregada por instância para a fração de falhas do ciclo. |
| Requests HTTP em andamento e cap, em `HttpHandlerMetrics` | `http_active_handler_threads{transport}` e `http_handler_cap{transport}`, gauges em slots de request. | Disponível em 1.50.1. O mesmo valor compartilhado aparece nos dois rótulos de transporte. Use `max` por instância. | `max by (instance) (http_active_handler_threads{job="reddb-native"})` |
| Churn do pool interno, em [`NodeLoadTelemetry`](../../crates/reddb-server/src/runtime/node_load_telemetry.rs) | `reddb_node_connects_total{node_id}` e `reddb_node_disconnects_total{node_id}`, counters de aquisições e devoluções, respectivamente. | Disponível em 1.50.1 como telemetria de pool. A fonte para o painel de sockets é o listener. | `rate(reddb_node_connects_total{job="reddb-native"}[5m])` |

A medição de conexões do patch é global por runtime/instância. Inclui sockets
ociosos, sockets em handshake e a conexão do próprio scrape, quando chegam ao
transporte instrumentado. A série aparece após iniciar o listener dedicado ou
classificar o primeiro socket pelo roteador. O rótulo `transport` usa o conjunto
fixo `http`, `https`, `grpc`, `pgwire`, `redwire`, `redwire_tls` e `redwire_unix`
(em Unix). No gRPC o socket entra na contagem quando é entregue ao Tonic, tanto
no listener dedicado quanto na porta compartilhada. Recusas TLS internas ao
Tonic e sockets ainda não classificados pelo roteador ficam fora dessa medição.
A recusa por capacidade é observada onde existe
cap de conexão dedicado. Erro de autenticação PgWire/RedWire não conta como
recusa de ingresso. As métricas de rede e de execução são de servidor.
Filas do cliente, pool do cliente e round trip exigem medição no cliente/proxy.

Buckets HTTP em segundos `0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, +Inf`.
Buckets do engine em segundos `0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, +Inf`.
A soma e a contagem sustentam a média. O percentil é uma estimativa dentro do
bucket e perde resolução abaixo do menor limite e acima do último limite finito.

## Consultas de janela

```promql
# Fração de erros HTTP na borda, como 0–1. Em 1.50.1 oficial pode-se usar
# reddb_http_requests_total nos dois lados para medir respostas do router.
sum by (instance, transport) (rate(reddb_http_edge_responses_total{job="reddb-native",status=~"4xx|5xx"}[5m]))
/
(sum by (instance, transport) (rate(reddb_http_edge_responses_total{job="reddb-native"}[5m])) > 0)

# Média de duração do handler HTTP no servidor, em segundos
sum by (instance, transport) (rate(http_handler_duration_seconds_sum{job="reddb-native"}[5m]))
/
(sum by (instance, transport) (rate(http_handler_duration_seconds_count{job="reddb-native"}[5m])) > 0)

# HTTP p95 e p99 por transporte
histogram_quantile(0.95, sum by (instance, transport, le) (rate(http_handler_duration_seconds_bucket{job="reddb-native"}[5m])))
histogram_quantile(0.99, sum by (instance, transport, le) (rate(http_handler_duration_seconds_bucket{job="reddb-native"}[5m])))

# Média de duração das queries no engine, em segundos
sum by (instance, kind) (rate(reddb_query_duration_seconds_sum{job="reddb-native"}[5m]))
/
(sum by (instance, kind) (rate(reddb_query_duration_seconds_count{job="reddb-native"}[5m])) > 0)

# Queries p95 e p99 por tipo
histogram_quantile(0.95, sum by (instance, kind, le) (rate(reddb_query_duration_seconds_bucket{job="reddb-native"}[5m])))
histogram_quantile(0.99, sum by (instance, kind, le) (rate(reddb_query_duration_seconds_bucket{job="reddb-native"}[5m])))
```

Use os rótulos `job` e `instance` atribuídos pelo coletor. Com destino ao
adaptador de consultas do RedDB 1.50.1, o suporte a PromQL é parcial. Para
divisão entre vetores, traga os dois `rate()` ao painel com as mesmas dimensões
e calcule o quociente no painel. A duração e a taxa de erros compartilham
somente o escopo explicitado para cada família.

## Executar e autenticar

O smoke usa Python 3.10+, portas loopback livres, vault temporário, uma conta
de operador descartável e uma chave `read` com política `ops:metrics`. A
conta de operador recebe `200` e a chave `read` recebe `401` tanto em
`/metrics` quanto em `/v1/ops/metrics` no release oficial. O gate legado
exige credencial administrativa ou o token de operação global antes de
avaliar a política. O patch preserva esse comportamento. Em ambientes com
a ponte privada de métricas já existente, use o alvo de scrape da ponte. Sua
credencial administrativa fica na ponte. O coletor usa a rota e o acesso de
monitoramento autorizados para a ponte.

```powershell
# Executar na raiz do worktree
python tests/system/reddb_native_metrics_smoke.py C:\caminho\red-windows-x86_64.exe

# Compilar e conferir as séries novas com o binário deste checkout
cargo build --locked --bin red
python tests/system/reddb_native_metrics_smoke.py target\debug\red.exe --expect-ingress
python tests/system/reddb_native_metrics_smoke.py target\debug\red.exe --expect-ingress --shared-port
```

Configuração de referência para o coletor privado. Substitua o alvo pelo
endereço da instância de teste ou da ponte. Para um scraper que fala
diretamente com o engine, monte o arquivo de credencial fora do repositório.
Use a autorização do endpoint da ponte quando ele for o alvo.

[Configuração do Prometheus](reddb-native-metrics.prometheus.yml).

A lista de coleta inclui o P0 e séries agregadas do P1 para tamanho do
arquivo, cache, filas HTTP, função de replicação, progresso do WAL e sinais
de checkpoint. O scrape bruto do operador tem
outras famílias legadas, algumas com identificadores operacionais. SQL,
argumentos, chaves, payload e IDs de usuários ficam fora das séries coletadas
para o dashboard. As estatísticas de uma instância compartilhada ficam no
plano de monitoramento, com agregação por instância, sem atribuição a tenants.

## Piloto em loopback

Com Docker em execução, este comando sobe um RedDB temporário, inicia
Prometheus em `127.0.0.1:19090` e gera consultas bem-sucedidas, falhas e uma
conexão gRPC ociosa. Os dados recebem `instance="reddb-pilot"`.

```powershell
python tests/system/reddb_native_metrics_pilot.py target\debug\red.exe
```

Abra [Prometheus local](http://127.0.0.1:19090/graph) e execute as consultas da
tabela. Aguarde duas coletas para ver taxas. Já dá para conferir tamanho do
arquivo com `reddb_db_size_bytes`, cache agregado com
`rate(reddb_cache_blob_get_total{namespace="__all__"}[1m])` e a profundidade
da fila HTTP com `http_execution_queued`. Pressione Ctrl+C no terminal do
piloto para remover o container e encerrar o RedDB temporário.
Se uma consulta sintética expirar, o piloto registra a falha e tenta de novo.
O Prometheus continua servindo as consultas e preserva o histórico da sessão.

## Verificação local

O smoke passou com o executável oficial e com o patch. Confirmou SQL
bem-sucedido e com erro, HTTP 404, corpo HTTP recusado antes do router e
labels estáveis. No patch, confirmou três sockets HTTP ociosos sem aumento
dos handlers em andamento e o aceite, a recusa por capacidade e a queda do
gauge ao fechar sockets PostgreSQL wire e RedWire. Um teste separado
confirmou falha de negociação e liberação de sockets HTTPS e RedWire TLS.
O smoke de gRPC confirmou o contador de aceite, a subida e descida do
gauge e uma chamada Health bem-sucedida no listener dedicado e na porta
compartilhada.

Prometheus 3.16.0 coletou os dois binários com a configuração de referência
em uma janela local de 30 segundos. A média SQL bateu com o delta de
`_sum/_count` para 24 consultas. Os p95/p99 HTTP e SQL bateram com a
interpolação dos buckets observados. O intervalo foi reduzido para um
segundo durante o smoke. O binário do patch foi compilado com o perfil de
desenvolvimento e o teste verifica o contrato das métricas.

## P1

| Tema | Fonte existente em 1.50.1 | Trabalho restante |
| --- | --- | --- |
| CPU | `/cluster/status` tem amostragem de ocupação do nó em plataformas suportadas. | Usar a coleta de host/container para CPU em segundos e saturação por instância. Expor a amostra nativa apenas se houver necessidade de paridade. |
| Memória | Ocupação do nó no status, limites condicionais em `reddb_limit_memory_bytes` e Blob Cache L1 em `/metrics`. | Coletar RSS, uso e limite do container, pressão e pico conforme a fonte de host. |
| Disco e I/O | `reddb_db_size_bytes` é o tamanho em disco do arquivo principal, `reddb_limit_db_size_bytes` é condicional. | Coletar espaço livre, bytes/operações de I/O e latência de disco pela fonte de host. Instrumentar I/O do engine se o painel precisar de atribuição interna. |
| Replicação, WAL e checkpoint | `reddb_replication_role`, `reddb_replica_count`, `reddb_replica_ack_lsn`, `reddb_replica_lag_records`, `reddb_replica_apply_errors_total`, `reddb_wal_current_lsn`, `reddb_wal_archive_lag_records` e deferrals de checkpoint. Parte das séries depende da função e topologia. | Qualificar primário e réplica, incluindo falha de link. Completar duração e falhas de persistência conforme o perfil ativo. |
| Locks e filas | `reddb_claim_skipped_locked_candidates_total` cobre CLAIM. `http_execution_queued` e `http_execution_queue_wait_seconds` cobrem admissão HTTP. Filas de mensagens emitem entrega, pendências e waits quando há atividade. | Adicionar espera/posse agregada para locks gerais onde houver necessidade. Definir agregação de filas com dimensões controladas antes de ampliar o scrape. |
| Ocupação de HyperTables | `red.hypertable_chunks` e `red.timeseries` têm metadados consultáveis. | Validar cobertura de bytes e linhas por estado e propor agregação por instância/modelo, com limites de cardinalidade. |

A dependência de ativação é receber do responsável pelo monitoramento o
endereço privado do alvo autenticado, a identidade estável da instância e a
configuração de acesso do coletor. O time de dashboards pode começar pelas
séries da tag oficial e rodar o smoke com um executável local.
