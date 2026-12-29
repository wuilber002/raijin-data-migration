# Managed PostgreSQL 16 tuning / Ajuste do PostgreSQL 16

**EN-US.** The Podman launcher sizes shared buffers at a full replacement,
not on a UI request. It never initiates a restart. Defaults remain in effect
on Compose. On an existing installation, a full controlled update is needed.
No history means no extra CPU/memory or autovacuum changes. Statement
statistics are optional; their installation is attempted only at startup.
The bundle omits statement text. Inspect the numbers below before comparing
like workloads. Place the empty root-owned marker described below before a
controlled replacement to restore the original budget and omit managed
PostgreSQL arguments. No extension or database objects are dropped.

**PT-BR.** O instalador Podman dimensiona o cache durante a recriação completa
do serviço. Não provoca reinicialização nem depende de abrir a interface.
Não muda o Compose. Em instalação existente é necessária uma atualização
completa controlada. A instalação da extensão de estatísticas é opcional,
somente na inicialização. O bundle omite o texto SQL.

| Policy / Política | Value / Valor |
|---|---|
| shared_buffers | 25% of container limit / do limite, rounded down / arredondado para baixo em 256 MiB, máx. 3 GiB |
| effective_cache_size | 3 × shared_buffers (estimate only / só estimativa) |
| maintenance_work_mem | 64 MiB; 128 MiB if / se shared_buffers ≥ 2 GiB |
| autovacuum_work_mem | 64 MiB per worker / por worker |
| CPU ≥ 16 vCPU, RAM ≥ 28 GiB | PostgreSQL 20 → 25%, build 5 → 2.5%, export 5 → 2.5% |
| RAM ≥ 28 GiB, CPU ≥ 16 vCPU | PostgreSQL 28 → 30%, build 8 → 6% |

**Evidence / Evidências.** Compare fresh 30-minute windows with similar
worker counts and object sizes, excluding backup and warm-up. Compare
API p95, throughput, reads/s, temp bytes/s, throttling and OOM events.
Compare janelas de 30 minutos com quantidade de workers e tamanhos de
objetos similares, sem backup e aquecimento. Compare p95 da API, vazão,
leituras/s, temporários/s, limitação de CPU e eventos de memória. Os dados
ficam em `api-latency.json`, `runtime-lane-measurements.json`,
`postgres-diagnostics.json` e `host-resource-history.json`. Em
`postgres_interval`, divida os contadores por `seconds`. Os campos
`io_*` e `bulk_reads` são do cluster, não só do banco. Amostras ausentes
não são zero. O snapshot de SQL usa apenas identificadores e métricas.

Ten valid intervals / dez intervalos válidos (40–100 s, último ponto até
180 s, mesmo boot e instância, CPU da VM <55%, RAM <60%, sem OOM no banco):

At replacement, the policy searches bounded ten-interval windows within the
latest hour, not only the idle minutes at the end of backup/drain. The latest
sample must still be fresh (180 s), with current host headroom and the same
database instance/reset counters. This is a once-per-replacement decision,
not a live container autoscaler. Missing evidence retains the original budget.

Na substituição completa, a política considera carga sustentada na última
hora: a ociosidade do backup não apaga a pressão recente. A última amostra
ainda precisa estar fresca, com folga atual da VM e mesma instância. Não há
reinício nem ajuste contínuo automático. O bundle inclui
`container_evidence.postgres_tuning`, com a política autorizada e as janelas
que a justificam, sem SQL ou configuração privada. Confirme os parâmetros
efetivamente aplicados em `postgres-diagnostics.json`; limites, marcador de
reversão e configurações do administrador continuam prevalecendo.

- CPU: ≥10% throttled periods / períodos limitados em ≥6 intervalos
  (≥100 períodos cada). RAM: ≥6 intervalos com crescimento simultâneo de
  memory.events.max, refaults e leituras do banco.
- Alternativa de CPU: dois intervalos consecutivos na mesma janela válida,
  cada um com pelo menos 100 períodos, 40% limitados, tempo acumulado de
  limitação ≥8% do intervalo, consumo ≥70% da cota base e CPU da VM <35%.
  Mantém o teto de 25% dos núcleos (4 de 16) na próxima recriação, sem
  reduzir a reserva dos workers. Uma amostra isolada não concede capacidade.
- Autovacuum: ≥8 intervalos com pico de registros mortos ≥10% ou modificados
  ≥5% em tabelas monitoradas com ≥1 milhão de registros. Limite do container
  ≥7 GiB. Ajustes independentes e globais de vacuum (0,10) e analyze (0,05);
  opções por tabela prevalecem. Não aumenta o número de workers.
- Em `postgres-diagnostics.json`, `queries.temp_statement_fingerprints`
  lista até 20 identificadores por volume de blocos temporários escritos,
  com bytes e média por chamada. Os contadores são acumulados por consulta
  na base atual, não apenas durante o período dos logs. Compare somente
  identificadores presentes em ambas as coletas, sem reset ou descarte de
  estatísticas. Ausência da seção não indica zero; a extensão é opcional.
- Settings / configurações manuais de memória ou includes preservam o perfil
  do administrador. Nenhuma mudança de work_mem, WAL, fsync ou permissões.

**Rollback / Reversão.** Se houver regressão de latência ou vazão, OOM
ou aumento sustentado de pressão, crie como root o arquivo vazio
`/etc/raijin-data-migration/postgres-tuning.disabled` e use o próximo
reinício completo controlado, com checkpoints e backup. A decisão é fixa
por ciclo e fica em `/run/raijin-postgres-budget.json`. O marcador desativa
os argumentos e a redistribuição, não a coleta. A extensão instalada permanece
no banco; sem preload, fingerprints podem ficar indisponíveis. Não apague
dados nem force um reinício. Para reativar, remova apenas o marcador e use
o mesmo fluxo controlado.
