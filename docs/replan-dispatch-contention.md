# Replanejamento sem bloquear as reservas do Raiju

Na revisão `19b9c02`, um INSERT de lote aguardou pelo menos 3,137 s por
`raikou-shin:replan`. O histórico da source 31 indicou 2,18 s por claim e
5,56 s para reutilizar uma vaga. Em outra janela de 15 minutos foram observados
1,97 workers em média e 984 objetos distintos confirmados (65,6/min) na #118.
Essas amostras não constituem uma comparação controlada.

## Como funciona

1. O controlador considera a primeira execução elegível da source. O histórico
   de objetos e segmentos, os perfis e os marcos das waves são lidos em uma
   conexão PostgreSQL adicional, em uma transação somente leitura com
   `REPEATABLE READ`. Ela termina antes do bloqueio da source. O Raikō::Shin
   mantém localmente até 16 resumos (até 1.024 waves por execução) durante
   menos de 20 s. Mudanças na lista ou estado de waves, revisão da configuração,
   tamanho de parte ou limite de banda exigem nova leitura. Não há trigger,
   migração, fila nova ou alteração de lease.
2. O controlador readmite a execução, confere configuração, projeto, estado da
   source, execução e waves, e verifica as tarefas de restore. Na source usa
   `FOR NO KEY UPDATE NOWAIT`, compatível com o `KEY SHARE` de uma referência
   de lote. As waves agendadas recebem lock exclusivo para serializar novas
   submissões. Os locks de publicação podem ainda concorrer com atualizações
   das mesmas linhas; não há promessa de eliminar toda espera.
3. A idade do histórico é contada desde o início da leitura por relógio
   monotônico. Uma entrega pode terminar durante o cálculo sem invalidar o
   histórico. Mudança operacional incompatível, conflito de lock tratado ou
   idade superior a 30 s antes da publicação ou após o flush descartam a
   unidade da source. O próximo ciclo tenta novamente. O limite é verificado
   antes do commit e não inclui o tempo do próprio commit.
4. O reempacotamento verifica as atribuições e reutiliza os perfis. Quando
   pode mudar as waves, a previsão regular usa uma nova leitura no próximo
   ciclo. O polling de restore em atraso emite alerta e deixa o replanejamento
   a cargo do controlador. O resumo de eventos registra a data da coleta,
   preservando seu limite de frequência.

## Previsão incremental

O controlador reutiliza perfis históricos da source e agregados de waves
terminais inalteradas. Recolhe as waves ativas e agendadas, a última conclusão
da source e as evidências operacionais a cada ciclo. O PostgreSQL agrega o
início e fim dos segmentos regulares; só segmentos abertos ou com duração
inválida exigem a leitura da duração lógica do objeto. Não se usa o maior ID
como cursor: conclusões fora de ordem não podem desaparecer da previsão.

O prazo de publicação continua sendo 30 s desde a leitura **mais antiga**,
sem renovação por acerto. `RAIJIN_REPLAN_TIMING` separa `snapshot_ms`
(leitura atual), `history_age_ms` (idade ao término), `reused_profiles` e
`reused_waves`. Após reinício, expiração ou descarte do resumo há leitura
integral. Ciclos espaçados por 20 s ou mais não se beneficiam do cache.

## Ensaio local

Usar somente PostgreSQL de teste em localhost, banco `maintenance_test`.
Cada teste cria e remove seu próprio schema. O cenário misto usa o despachante
real e cópias simuladas de 4 KiB a 64 MiB, quatro vagas e uma demora
artificial de 800 ms no histórico. Reproduz o lock antigo na mesma versão do
planejador, não duas releases completas. Mede o primeiro claim, o intervalo
entre primeira e última amostra bloqueada (a cada ~15 ms), a duração da unidade,
a janela estimada sob proteção, a ocupação média ponderada por tempo e as
confirmações distintas persistidas. Não acessa AWS nem OCI.

Resultados locais de 19/12/2026, sem outras suítes concorrentes:

| Medição | Lock anterior simulado | Correção |
| --- | ---: | ---: |
| Unidade transacional de replanejamento | 1.128 ms | 1.084 ms |
| Janela de publicação protegida (aprox.) | 1.128 ms | 138 ms |
| Espera observada pelo planejador | 605 ms | não observada |
| Primeira reserva | 1.070 ms | 226 ms |
| Ocupação média / pico | 0,29 / 4 | 0,41 / 4 |
| Confirmações simuladas | 8/8 | 8/8 |
| Taxa extrapolada por minuto | 139,2 | 193,7 |

Com outras suítes concorrentes, a espera também sumiu, mas a taxa variou de
82,3 para 80,3/min. O ensaio curto demonstra o efeito no lock, não um ganho
garantido de vazão. A transação externa ainda faz leituras sem bloquear a
source durante a coleta. O ganho buscado é reduzir a janela com locks.
Em teste separado de chave estrangeira (limite de espera local de 100 ms),
0/8 inserções passaram com o lock antigo e 8/8 com a correção.

```bash
pytest -q -s tests/test_replan_dispatch_contention.py tests/test_controller_source_units.py \
  tests/test_controller_source_lock_boundaries.py tests/test_transfer_timing.py
pytest -q -s tests/test_raiju_refill_performance.py -k 'postgres and mixed_size'
```

## Validação na VM depois de instalar

Habilitar temporariamente o diagnóstico de tempos do Raiju. Comparar janelas
equivalentes de pelo menos 15 min, com backlog e tamanhos similares. Não
cancelar consultas nem alterar reservas. O log do controlador é limitado a
uma amostra por source/minuto e pode perder amostras; só sai após commit ou
rollback. `unit_ms` cobre a unidade, `snapshot_ms` a coleta e
`publication_ms` a partir da tentativa de admissão até o fim da transação.
Não confundir essa janela com tempo efetivo de lock. Procurar `deferred`
repetidos: uma coleta que sempre leva mais de 30 s impede avançar a previsão.
Comparar também claim e reutilização de vagas no worker.

```bash
sudo podman logs --timestamps --since 15m raijin-raikou-shin 2>&1 | grep RAIJIN_REPLAN_TIMING
sudo podman logs --timestamps --since 15m raijin-transfer-worker 2>&1 | grep RAIJU_TRANSFER_TIMING

sudo podman exec -i raijin-postgres psql -X -U migration -d migration -v ON_ERROR_STOP=1 <<'SQL'
BEGIN READ ONLY;
SET LOCAL statement_timeout = '8s';
SELECT now(), pid, application_name, now()-xact_start AS tx_age,
       wait_event_type, wait_event, pg_blocking_pids(pid) AS blockers
FROM pg_stat_activity
WHERE application_name IN ('raiju', 'raikou-shin:replan') AND state <> 'idle';
SELECT count(*) AS samples, round(avg(active_workers),2) AS workers_global,
       round(avg(aggregate_mbps)::numeric,2) AS mbps_global
FROM runtime_lane_measurements
WHERE observed_at >= now()-interval '15 minutes';
SELECT wave_id, count(*) AS finished,
       count(DISTINCT queue_item_id) FILTER (WHERE accepted) AS confirmed,
       round(count(DISTINCT queue_item_id) FILTER (WHERE accepted)/15.0,1) AS confirmed_per_min,
       count(*) FILTER (WHERE NOT accepted) AS other_exits
FROM (SELECT wave_id, queue_item_id,
             exit_reason IS NOT DISTINCT FROM 'OCI delivery accepted with cryptographic evidence' AS accepted
      FROM transfer_lane_segments
      WHERE completed_at >= now()-interval '15 minutes' AND wave_id IN (118,119)) s
GROUP BY wave_id;
COMMIT;
SQL
```

A consulta de locks é instantânea; repetir durante o replanejamento. A ocupação
é global e as confirmações são por wave. Ausência de linhas em uma wave não
prova que o worker esteja parado. Avaliar outras saídas (inclusive checkpoints)
antes de classificar uma falha. Se houver regressão, retornar à revisão anterior
pelo fluxo normal de atualização; não há mudança de schema a desfazer.
