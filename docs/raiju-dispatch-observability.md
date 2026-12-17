# Medir o despacho de transferência

Após atualizar a plataforma, compare janelas equivalentes antes e depois da
alteração. Não atualize a fila, os leases ou o controlador diretamente no banco.
Os IDs abaixo são um exemplo para as waves 118 e 119; substitua-os quando necessário.

```bash
sudo podman exec raijin-postgres psql -U migration -d migration -P pager=off -c "
BEGIN READ ONLY;
SET LOCAL statement_timeout = '15s';
SELECT now() AS observado_em, approved_workers, target_workers, active_workers,
       effective_worker_cap, observed_lane_mbps, observed_at,
       capacity_reason, decision_reason, updated_at
FROM runtime_lane_control_states WHERE id = 1;
SELECT wave_id, count(*) AS iniciados,
       count(*) FILTER (WHERE completed_at IS NOT NULL) AS concluidos,
       count(*) FILTER (WHERE completed_at IS NULL) AS em_andamento,
       count(DISTINCT worker_slot) AS slots_observados,
       pg_size_pretty(COALESCE(sum(bytes_transferred)
           FILTER (WHERE completed_at IS NOT NULL), 0)::bigint) AS bytes_concluidos,
       max(completed_at) AS ultima_conclusao
FROM transfer_lane_segments
WHERE wave_id IN (118, 119) AND started_at >= now() - interval '10 minutes'
GROUP BY wave_id ORDER BY wave_id;
COMMIT;"
```

`active_workers` é uma amostra instantânea, não ocupação média. Os segmentos
acima incluem somente os iniciados na janela; arquivos iniciados antes dela não
estão na soma, mesmo quando concluídos durante a janela. `observed_lane_mbps`
é a medição agregada registrada pelo controlador e deve ser interpretada junto
com `observed_at`. Não extrapole a taxa sintética de teste como capacidade real.

O despachante reutiliza por no máximo dez segundos, dentro da tarefa atual,
os totais por wave usados no bônus de disponibilidade da prioridade. O bônus
pode, portanto, refletir uma observação recente anterior. Prazo de expiração,
ordenação por vencimento, estado da fila, bloqueios de manutenção, região e
autenticação continuam sendo verificados no despacho; o cache não é um lease
nem autoriza uma cópia. As contagens internas de fila param no máximo de slots
do Raiju e não representam o tamanho total do backlog exibido na console.

## Índice de ordenação: avaliação, não implantação

Em tabela temporária isolada com 100 mil linhas sintéticas, um índice parcial
alinhado à ordenação eliminou o `Sort` da leitura da página. Um segundo ensaio
de atualização de 5 mil linhas mostrou mais buffers modificados com o índice
adicional; os tempos isolados variaram e não estabelecem o custo em produção.
Esses ensaios não reproduzem a distribuição real nem demonstram o plano
parametrizado da aplicação. Não se deve criar o índice em produção com base
apenas nesses resultados; é necessário medir planos genéricos e específicos,
custo de atualização, tamanho em disco e impacto de I/O antes de recomendá-lo.
