# Console: fundação de leituras persistidas (schema 20)

Estado em 02/12/2026: **fundação e piloto opt-in implementados; plano integral
ainda em andamento**. Não equivale a promoção da console inteira nem a aceite
na VM. O plano central é
[plan-console-persisted-read-models.md](../operacional/plan/plan-console-persisted-read-models.md).

## Matriz de leituras e destino

Inventário estático de `app/main.py` e `app/static/index.html`. Cardinalidades
são classes de crescimento, não medições da VM. A frequência depende do painel
ativo, SSE e preferência de atualização; não multiplicar cálculo por navegador.

| Painel / entrada | Leitura atual / risco | Destino / situação desta entrega |
| --- | --- | --- |
| Projetos, `/api/migration-projects?selector=true` | Metadados pequenos, sem inventário | Já independente de totais; manter leitura indexada pequena |
| Projetos, lista completa, `/summary` e métricas | `migration_project_completion_evidence`, `objects` e tarefas; custos opcionais por wave | Projeção de projeto e estados derivados; **pendente** |
| Sources, `/api/sources`, inclusive compacto | `EXISTS` de inventário/tarefas, histórico de pipelines; modo completo agrega objetos | Catálogo persistido com totais/flags; **pendente** |
| Resumo executivo e CSV atual | `GROUP BY` de objetos atuais; ETag só evita envio, não primeiro cálculo | Snapshot coerente de source/projeto; **piloto opt-in**, formato CSV antigo preservado |
| Source, `/summary` normal | Agregação por estado/classe/revisão; cache 5s pode repetir varredura | Células incrementais e metadados; **pendente** |
| Source, `/summary?operational=true` | Checkpoints pequenos, mas `MAX` de discovery_changes e última execução | Projeção de geração/discovery, sem recalcular no GET; **pendente** |
| Waves, `/waves/heads` | Lista pequena de metadados, sem totais | Preservar navegação/ações; futura paginação indexada |
| Waves, `/waves`, inclusive agregadas por projeto | `DISTINCT`, `COUNT/SUM/MIN/MAX` sobre objetos/fila e calibração histórica | Projeções por wave/timing, sem remover métricas/ações; **pendente** |
| Queue, `/api/transfer-queue` detalhado | Fila agrupada, totais/tempos por wave, workers e histórico | Projeção rica e detalhes limitados indexados; **pendente**, não substituir por tabela reduzida |
| Queue, variante operacional | Conta leases por wave; informações incompletas | Não usar como substituto funcional da fila detalhada |
| Status/atividade, `/api/operations`, `/metrics` | Totais globais, janelas móveis, taxas e estados agregados de objetos/tarefas | Contadores e amostras temporais persistidos; **pendente** |
| Operações em andamento, `/api/active-operations` | Operações/tarefas/discovery/auditorias com limites por tipo | Revisar subconsultas e consumir projeções; **pendente** |
| Relatórios wave/source, final e encerramento | Totais, integridade, restores, histórico e validação; algumas leituras acionam atualização de caches | Projeções versionadas; comandos continuam validando domínio real; **pendente** |
| Custos, previews e previsões | `wave_cost_estimate`, medições, objetos e preços; potencial leitura cloud de tarifas em caminho de cálculo | Cálculo por mudança de insumos, publicado fora da requisição; **pendente** |
| Objetos e eventos paginados | Cursor já presente no inventário/source e eventos; wave ainda tem OFFSET; filtros podem aumentar custo | Páginas indexadas limitadas, sem contagem global obrigatória; revisar índices/cursores |
| Inventários/manifestos/CSV de eventos/tarefas | Exportações podem materializar conjuntos inteiros em memória | Jobs explícitos, artefatos e retenção; **pendente** |
| Saúde da VM | Snapshot do timer do host, somente leitura | Manter; não atribuir CPU do controller à console sem medir |
| SSE/refresh | Invalida tópicos e pode iniciar leituras caras nos consumidores antigos | Publicar após commit de projeção e invalidar escopos; **pendente** |

Os limites locais do piloto são 200 entidades/unidade, teto administrativo
1000, orçamento de preparação 2s (máximo 30s), uma transação consolidadora via
advisory lock, `statement_timeout=3s` e `lock_timeout=500ms`. O orçamento de 2s
**não é um deadline da transação inteira**: publicação/flush ainda precisam
concluir atomicamente e têm limites por instrução. Medir fan-out por lote antes
de ativação em inventário real. Não há promessa de p95 de produção nesta etapa.

Orçamentos configuráveis no ambiente do controller, lidos no início da thread:

| Variável | Padrão | Limite aceito |
| --- | --- | --- |
| `RAIJIN_CONSOLE_READ_BATCH_SIZE` | 200 entidades | Inteiro de 1 a 1000 |
| `RAIJIN_CONSOLE_READ_BUDGET_SECONDS` | 2 segundos | Finito, de 0,01 a 30 |
| `RAIJIN_CONSOLE_READ_IDLE_SECONDS` | 5 segundos | Finito, de 0,25 a 60 |

O launcher do host repassa essas variáveis apenas ao `raikou-shin`; Compose
também as oferece no controller. Persistência de configuração no ambiente da
unidade systemd e reinício de container exigem a janela normal de operação.
Exportar uma variável no terminal não muda um container já em execução.
Valores inválidos impedem o início da thread/controller, sem repetir o conteúdo
inválido na mensagem de erro. Validar antes de instalar uma configuração.
Isso **não ativa captura nem bootstrap**: a fundação continua OFF por padrão.

## Contratos e invariantes já implementados

- `console_read_control`: tenant local estável, schema do contrato, geração,
  versão, estado/heartbeat e erro sanitizado. Isto **não implementa multi-tenancy**
  nem autorização distribuída; reserva a identidade para adaptação futura.
- `console_read_changes`: outbox coalescida por tenant/tipo/entidade. Não usa
  `MAX(id)` como watermark de mudanças. IDs podem concluir fora de ordem.
- Triggers do adaptador PostgreSQL local capturam INSERT/UPDATE/DELETE na mesma
  transação do domínio, incluindo mudanças diretas feitas pelos caminhos atuais.
  Nunca gravam chaves de objetos, credenciais ou PAR na outbox.
- Em OFF os triggers PostgreSQL ficam fisicamente desabilitados, sem consulta
  por objeto. A ativação usa uma barreira breve nas tabelas e falha após 1s de
  espera por lock; flags/checkpoints/triggers mudam atomicamente. Um escritor
  REPEATABLE READ anterior não consegue ignorar a captura por enxergar flag OFF.
- `console_read_contributions`: ledger compacto do último estado aplicado de
  cada entidade. Compensa contribuição anterior antes de aplicar a nova.
  Custos de armazenamento são O(objetos + itens da fila); medir espaço real
  antes de ativar em dezenas de milhões de linhas.
- `console_read_cells`: contadores por scope/source/wave, revisão atual/todas,
  estado/classe e estado da fila. Inteiros exatos para contagens/bytes.
- `console_read_source_history`: máximo conhecido do sucesso real de cópia,
  em segundos Unix UTC; adoção sem evidência de cópia não inventa timestamp.
- `console_read_bootstrap`: cursor de enumeração inicial por tabela, retomável.
  Cada lote enumera chaves, alimenta a mesma outbox e limita backlog de bootstrap.
  Escritas concorrentes passam pelo mesmo protocolo de contribuição/ack.
- `console_read_snapshots`: payload serializável versionado e data de cálculo.
  Projeto é publicado a partir de snapshots de source na mesma transação;
  não há segunda agregação do inventário. Versões sem mudança não são regravadas.
  O leitor recusa contrato desconhecido, geração diferente, revisão inválida ou
  JSON incompatível: retorna indisponibilidade explícita, sem interpretar a
  versão desconhecida nem cair no cálculo legado. Metadados públicos não incluem
  uma idade variável a cada segundo, preservando a estabilidade do ETag.
- `console_read_routes`: troca de leitor explícita por painel/projeto. Apenas
  resumo executivo implementado por enquanto. Um snapshot ausente após promoção
  responde 503/Retry-After; não volta silenciosamente à consulta pesada antiga.
- Cobertura OCI = TRANSFERRED + VERIFIED + PRESENT_IN_DESTINATION da revisão
  atual, sem dupla soma de cópia e adoção. Percentual ponderado por bytes.
  Objeto de 1 byte e totais acima de 2^53 permanecem exatos no servidor.
- Disponibilidade separada da idade: heartbeat saudável e nenhuma mudança antiga
  permitem manter AVAILABLE em snapshot sem mudanças há horas. Atraso global do
  tenant acima de 15s, erro, suspensão ou heartbeat acima de 60s resultam em STALE;
  o payload anterior continua disponível. Lag global é um limite conservador,
  não medição de atraso individual da source.
- Ausência de inventário é UNKNOWN/null, não zero. Zero conhecido é preservado.
  Enquanto houver mudanças pendentes da source o snapshot marca PARTIAL.
  **Semântica gerencial de redescoberta/última geração completa ainda depende
  da decisão R01; não promover esses casos antes dela.**

## Processo e manutenção

Uma lane em thread do `raikou-shin` usa conexão própria; não depende de sessão
web e não cresce com a quantidade de consoles. Mantém os cinco componentes
do protocolo de manutenção existentes. Cada unidade registra uma operação
`console-consolidator` antes de escrever. Mesmo que o controller principal já
tenha reconhecido HELD, essa operação ainda bloqueia quiescência. Em erro os
dados/ack/checkpoint revertem juntos. Ao parar, a thread termina a unidade antes
de reconhecer shutdown do processo. Logs/diagnóstico persistem apenas a classe
da exceção, nunca SQL com parâmetros ou mensagem contendo segredos.

## Runbook do piloto — executar somente em janela aprovada

Nada abaixo foi executado na VM. Não substituir o procedimento de manutenção,
backup, instalação e saúde do runtime. A migração 20 é aditiva e instala a
fundação OFF; não inicia backfill no startup. Schema aditivo não implica custo
de DDL nulo: programar janela sem escritores para instalar triggers.

Dentro do container o diretório de trabalho deve ser o diretório da aplicação
(Dockerfile: `/app`). Usar `PYTHONPATH=/app` para o script em `scripts/`.

```sh
# Diagnóstico leve; não aciona bootstrap.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py status

# Somente depois de R03: ativa captura e enumeração, sem promover painel.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py start-bootstrap --confirm

# O controller consome automaticamente. tick é somente diagnóstico opcional.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py tick --confirm

# Unidade manual menor, dentro dos mesmos limites (não altera a configuração do worker).
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py tick --batch-size 50 --budget-seconds .5 --confirm

# Suspende apenas consolidação; captura continua e backlog é preservado.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py suspend --confirm
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py resume --confirm
```

Escolher ID real do projeto piloto, estável e com inventário concluído. Após
concluir BUILDING e escoar mudanças, a promoção faz comparação explícita com
inventário em snapshot REPEATABLE READ (timeout 30s, sem paralelismo de gather).
O comando recusa inventários parciais/desconhecidos, além de qualquer divergência.
**Essa comparação é uma varredura administrativa deliberada**, nunca um GET.
Usar projeto pequeno no primeiro ensaio. Não repetir sob carga sem planejar.

```sh
# Exemplo: substituir 123 pelo projeto aprovado. Não executar como receita automática.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py promote-executive --project-id 123 --confirm

# Rollback explícito desse leitor. Preserva captura, snapshots e domínio.
# ATENÇÃO: o leitor antigo volta a poder fazer a consulta cara daquele painel.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py demote-executive --project-id 123 --confirm
```

Em PREPARING: conferir OFF/BUILDING, checkpoints e erro, sem abrir mais consoles
para "forçar" cálculo. Em STALE: verificar controller, manutenção, suspensão e
consecutive_failures. Em erro repetido: preservar dados/outbox, coletar apenas
diagnóstico sanitizado e corrigir antes de retomar. Não executar TRUNCATE,
apagar outbox/ledger nem reiniciar bootstrap para zerar divergência.

`status` e `GET /api/admin/console-read-models` usam o mesmo diagnóstico; a rota
HTTP exige ADMIN e não cria carga nem trabalho. O status inclui códigos de
motivo, idade do heartbeat, atraso global, checkpoints e flags de promoção.
As pendências são uma amostra de no máximo 20 registros mais um sentinela:
`count_lower_bound=21, more=true` significa **pelo menos 21**, nunca uma contagem
exata do backlog. Checkpoints e flags também têm limites de resposta; a leitura
não usa COUNT global, inventário ou chamadas cloud. A saúde global do consolidador
não certifica que todo snapshot individual seja compatível; cada leitura valida
seu contrato/geração e a promoção continua exigindo comparação explícita.

Snapshot incompatível não é corrigido por uma atualização do navegador: verificar
binário/versão/geração na janela administrativa e preservar a evidência antes de
reconstruir. Não fazer downgrade de contrato alterando números diretamente no banco.

Ack confirmado remove a entrada coalescida na mesma transação dos contadores e
snapshots; não existe GC que apague pendências por idade. O ledger é a fronteira
idempotente, não um journal imutável de eventos. Reconstrução paralela por nova
geração/reconciliação e retenção adicional ainda pertencem à continuação F1–F4.

## Evidências locais e limites

- Continuação da fundação (diagnóstico/orçamento/compatibilidade): **807
  aprovados**, nenhum ignorado, 274,63s, PostgreSQL/Chromium habilitados; quatro
  avisos FastAPI já existentes. Inclui RBAC do novo GET, leitura limitada sem
  COUNT global, recusa de contrato/geração inválidos e estabilidade do ETag.
- Suíte integrada final em 02/12/2026: **775 aprovados**, nenhum teste opcional
  ignorado, 271,54s; PostgreSQL local e Chromium habilitados. Quatro avisos de
  depreciação FastAPI já existentes. Verificador JavaScript: 20 scripts inline
  e assets próprios com sintaxe válida. Isto comprova a fundação entregue,
  não a conclusão dos leitores/gates ainda pendentes do plano.
- SQLite/full-model: cópia, adoção, compensação, reassociação de projeto,
  exclusão, invalidação de revisão, timestamps fora de ordem, rollback,
  idempotência, precisão >2^53, manutenção e leitor sem fallback.
- PostgreSQL 16 efêmero, loopback, schemas de teste isolados: commit tardio,
  produtor bloqueado no ack, rollback de publicação, dois consumidores,
  alterações durante bootstrap e ativação com escritores anteriores.
- Ensaio sintético de 100.000 objetos: bootstrap **110,680s**, um leitor
  **12,6ms**, maior latência entre dez leitores **102,8ms**. SQL capturado comprovou
  somente tabelas de projeção e nenhuma escrita nos leitores. Uma execução
  anterior mediu 132,543s/10,4ms/62,8ms; há variação de execução/cache. Não é
  baseline da VM nem p95, e não mede
  disputa com transferências/cloud. Não extrapolar linearmente para produção.
- Chromium real: seis cards na mesma linha em 1920px, valores desconhecidos
  distintos de zero, data/versão/STALE, download desabilitado sem totais e nomes
  escapados contra injeção HTML. Fila rica/layout dos demais painéis não alterados.

Pendências para encerrar o plano: decisão da geração gerencial, inventário completo
de índices/frequências, baseline representativo, reconstrução por geração,
restantes dos leitores da matriz, séries/custos/artefatos, publicação SSE após
commit, regressão da fila completa e aceite R03–R05 na VM. A automação cron/PAR
não começou; consome este produtor somente depois do gate do plano predecessor.
