# Console: leituras persistidas

## Wave restore expiration

The monitor shows the earliest recorded expiration among restore-requested
objects in the wave that are not yet delivered. Delivery includes objects
adopted at the destination. An archive class or the `RESTORED` state alone
does not establish that an S3 restore occurred.

Root publishes this deadline with the per-wave statistics, using existing
restore timestamp indexes. Older monitor snapshots remain readable and
are repaired in idle turns (up to eight inspected, one queued per turn).
The legacy reader computes the same field within its existing five-wave
totals query. The browser derives only the remaining time and warning color
from the published deadline; opening the tooltip does not call the API.

The wave ID opens the existing report. It separates the remaining delivery
window from historical wave dates, including previously delivered files.
The completion time is the last Raijin availability observation only once
all requested objects are available. Intelligent-Tiering has no temporary
copy lifetime; a missing Glacier deadline is unknown, not an estimate.
Once all requested files have been delivered the monitor hides the clock.

For Glacier Flexible Retrieval and Deep Archive, the forecast starts at
predicted first availability, adds the requested days and advances to the
following midnight UTC. This follows the [S3 restore rule](https://docs.aws.amazon.com/AmazonS3/latest/userguide/archived-objects.html).
It never rounds a confirmed HeadObject timestamp or writes an estimate to
an object. The scheduling guard still reserves one hour before the
unrounded deadline. Express keeps its earlier request-based guard; its
diagnostic `estimated_pending_expiry_at` is separate from the capacity
window and disappears when observed expirations replace pending demand.

## Renovação dos seis painéis globais

Em SHADOW, medir separadamente a espera do trabalho e a idade do conteúdo.
O consolidado idêntico não renova versão, ETag nem data de publicação.
Em `async-read-metadata.json`, `pending_seconds` é a idade da tarefa
observada, nula quando não há tarefa. Não comprova sucesso, equivalência
ou ausência de atraso antes do enfileiramento. Registrar também o código
de erro e a versão solicitada. Uma tarefa com erro pode mudar de posição.

Nas versões 1 e 3 de cada grupo de cinco, um turno comum disponível
prioriza o painel global mais antigo esperando pelo menos 10 s, sem
erro e já liberado para execução. Não cria novo worker, nem amplia o
orçamento da transação. Não é garantia de prazo. Os turnos reservados
e a fila comum continuam atendendo os demais escopos. Nos turnos disponíveis
com versão terminada em 0, 2 ou 7, aplicar os mesmos critérios aos projetos
(exceto observability). No final 0, preferir operations. Sem candidato,
atender a fila comum. O bundle inclui project_panels em async-read-metadata.json
com até 50 pares projeto/painel e indicador de truncamento.

## Comparação de Operações por projeto

Em `tasks`, estados sem tarefas são omitidos, como no agrupamento SQL.
`ACTIONABLE_FAILED` e `HISTORICAL_FAILED` continuam presentes mesmo em zero.
O consolidador em SHADOW com cobertura integral examina até quatro snapshots
de Operações por turno de reparo e agenda no máximo uma reconstrução
por vez, sem reiniciar tarefas já pendentes. Não é necessário refazer o
bootstrap. Até a republicação, a comparação estrita ainda pode apontar
diferenças nos snapshots antigos. Não promover uma leitura divergente.

Executar um projeto de cada vez (substituir 1 pelo ID desejado):

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app python3 scripts/console-read-models.py validate-panel --panel operations --scope-id 1 --wait-seconds 60 --confirm
```

Para operations, validate-panel aguarda por padrão até 30 s por vaga ou
pendência transitória (0 desliga, máximo 120 s). Cada nova tentativa começa
em outra transação, sem reter vaga ou conexão durante a espera. O motivo
inicial e suas mudanças são registrados em stderr; stdout permanece JSON
em caso de sucesso. O prazo não interrompe uma comparação já iniciada.
Erro persistido ou divergência não são motivos para repetir a comparação.

Somente na validação de operations de um projeto, até 64 alterações pendentes
podem coexistir com a comparação se todas forem atualizações de outros
projetos com vínculo confirmado no histórico e na origem atual. Escopo
incerto, mudança global ou tarefa do próprio painel continuam bloqueando.
O PostgreSQL compara a publicação e a referência na mesma visão de leitura.
A validação não habilita rotas; a promoção exige consolidação completa e
nova comparação. Confirmar matches=true antes de prosseguir.

Comparar janelas antes/depois sob carga semelhante, com amostras a cada
10 s. Verificar P95 da espera, tarefas em atraso, tempos da API por modo
de leitura, ocupação dos Raijus e vazão. Não somar respostas WAITING
às leituras bem-sucedidas. Validar individualmente operations,
transfer-queue, active-operations, discovery-queue, deep-audits e
observability usando validate-panel. Não promover automaticamente.

Na VM, na pasta com a versão de 14 colunas do SQL, coletar por pelo menos
10 minutos completos (normalmente 61 coletas com a inicial) e encerrar
com Ctrl+C. O arquivo é local e contém só metadados. A consulta pode ser
executada sem atualizar o Raijin, se a cópia do SQL for permitida na VDI.
O resumo pode ser gerado fora da VM com o script da mesma revisão.

```sh
amostras=$(mktemp /var/tmp/raijin-panel-wait.XXXXXXXX)
sudo podman exec -i raijin-postgres psql -X -U migration -d migration -f - < scripts/measure-panel-wait.sql | tee "$amostras"
python3 scripts/summarize-panel-wait.py < "$amostras"
```

O P95 considera somente amostras com tarefa pendente; não é o P95 das
requisições HTTP nem a duração individual de cada tarefa concluída.
O resumo retorna código 3 se faltarem evidências: menos de 600 s ou 60
coletas, intervalo acima de 20 s, painel ausente, snapshot sem geração
compatível, versão à frente do controle, contrato incompatível ou controle
sem avanço confirmado em SHADOW. O heartbeat de cada coleta precisa ter
idade entre 0 e 60 segundos e ser o mesmo nos seis painéis. Coletas antigas
de oito ou doze colunas ainda produzem estatísticas, mas não comprovam
atividade recente e compatibilidade do contrato. O limite de 60 s é o
mesmo de HEARTBEAT_MISSING; não é o prazo para concluir uma tarefa.
Versão estável de um painel com conteúdo idêntico não equivale a Kei parado.
Código 0 indica cobertura, não aprovação: revisar atrasos, erros e impacto
na operação. Amostras duplicadas ou inválidas interrompem a análise.

## Aceite gradual de Operações e Queue

Instalar a revisão não ativa leitores. Primeiro confirmar Kei em SHADOW,
captura e baseline completas, versão avançando, zero falhas consecutivas e
publicações atuais. Verificar as políticas existentes por escopo: o escopo
0 pode ser herdado por projetos sem configuração explícita. A política de
transfer-queue também pode controlar o monitor de waves.

Antes da comparação, execute fora da VM:

```sh
python3 scripts/compare_ui_reads.py --global-panels --minutes 10 bundle.zip
```

Em `project_impact`, `inherits_global` lista os IDs sem regra própria,
inclusive projetos sem snapshot. `explicit_on` e `explicit_off` são
exceções locais. Observability só tem escopo global. O monitor segue a
fila apenas na ausência de regra própria, inclusive global; confira
`project_monitors_following_global_queue` e `global_monitor_follows_queue`.
O relatório não comprova a geração do monitor nem a equivalência dos dados.
Não avance se o catálogo estiver incompleto, houver exceções fora do
catálogo ou faltarem as políticas. O bundle limita a coleta a 300 exceções
de projeto e sinaliza truncamento. Um bundle anterior sem a informação
não comprova que todos os projetos seguem a política global.

Com autorização e capacidade disponível, executar **um por vez** no
contêiner da API, a partir de /app. São comparações com o domínio real,
não simples consultas de status. Podem ler todo o inventário.

```sh
PYTHONPATH=/app python3 scripts/console-read-models.py validate-panel --panel operations --scope-id 0 --confirm
PYTHONPATH=/app python3 scripts/console-read-models.py validate-panel --panel transfer-queue --scope-id 0 --wait-seconds 120 --confirm
```

A comparação dos seis painéis globais (inclusive por projeto, quando
aplicável) usa uma vaga de leitura e uma transação PostgreSQL somente
leitura em REPEATABLE READ, sem travar o consolidador. Isso inclui
active-operations, discovery-queue, deep-audits e observability. Estes
quatro recusam a comparação imediatamente se não houver vaga. Promover
também exige a trava do consolidador; reverter exige a trava, mas não
disputa uma vaga de leitura nem apaga o snapshot. Para a fila, a
admissão de manutenção ainda registra e encerra uma operação à parte.
For `operations` and `transfer-queue`, `--wait-seconds` retries transient
admission and publication barriers for up to 120 seconds. Each attempt releases
its transaction, locks and maintenance admission before waiting. A mismatch,
failed publication, or active maintenance is not retried.
Exigir matches=true, promoted=false e, na fila, conferir monitor_waves_checked.
Para os seis painéis operacionais, validate-panel preserva o JSON em stdout e
retorna código 3 se a comparação indicar divergência ou não comprovar painel,
escopo, versão, ausência de promoção e, para transfer-queue, o número de waves
verificadas. Zero waves só é representativo de um escopo realmente vazio.
Um código 0 não autoriza promoção nem comprova desempenho ou estabilidade.
Se houver atraso, divergência, falta de vaga ou timeout, não promover.
Repetir por projeto que herdaria a configuração antes de autorizar o global.

Somente após aprovação, usar promote-panel em vez de validate-panel
para **um** escopo e painel por vez, começando por operations. A promoção
exige nova comparação com a trava do consolidador. Monitorar 10 minutos
por etapa: modo PERSISTED, atualidade, totais, 202/5xx, p95 (≥20 sucessos),
idade do Kei, ocupação e entregas confirmadas por minuto. Se regredir,
demote-panel no mesmo painel e escopo desliga a leitura sem apagar dados.

Exemplo de promoção autorizada de um único projeto:

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app python3 scripts/console-read-models.py promote-panel --panel operations --scope-id 1 --wait-seconds 60 --confirm
```

Em promote-panel de operations, a espera é opcional (padrão 0, máximo
120 s). A cada meio segundo, tentar novamente se faltar vaga, a trava do
consolidador estiver ocupada ou houver trabalho pendente sem erro.
Mesmo alterações de outros projetos bloqueiam a promoção. A comparação
integral ocorre sob a trava e nunca é substituída pela validação anterior.
Sem janela segura, manter a política existente e verificar a saúde do
consolidador antes de repetir. Não pausar transferências para obter a trava.
Não reativar automaticamente nem modificar leases ou cursores.

Estado em 03/12/2026: **fundação, executivo e famílias de navegação/atividade/relatório/alertas/custo de wave opt-in implementadas; plano integral
ainda em andamento**. O operador confirmou aplicação à ferramenta inteira, não
somente ao executivo. Não equivale a promoção da console inteira nem a aceite
na VM. O plano central é
[plan-console-persisted-read-models.md](../operacional/plan/plan-console-persisted-read-models.md).

## Entrega ativa: fluxo dos cinco CSVs detalhados (feature, 06/12/2026)

**Prioridade atualizada em07/12:** o consumidor prioritário é a automação do
RESUMO EXECUTIVO, distinta dos cinco CSVs detalhados abaixo. O operador aprovou
sua entrada após aceite específico E-CSV, sem exigir o F5 global. Esse gate
técnico local foi fechado com8 casos distintos SQLite/PG: entradas exatas,
conta textual/tiers/epoch UTC, vazio versus desconhecido, re-discovery, erro/
geração, READ ONLY sem inventário/cells/ledger/cloud, publicação atômica,
manutenção e rollback. Provas /tmp/raijin-executive-consumer-{acceptance-final,
neighbors}.xml; código de aceite tests/test_console_executive_export_contract.py.
Tarefa ECSV-01 ativa no plano consumidor. Não fecha os outros leitores/F4/F5,
não comprova escala em milhões e não autoriza publicação/deploy/cloud reais.

`app.console_export_pg_supervisor` conecta a seleção automática dos jobs já
cadastrados aos cinco provedores existentes: inventários de source/projeto,
manifesto, tarefas e eventos. Usa os mesmos journals, quotas, partes, assinaturas,
pins e intenções de limpeza. Não cria outro consolidador de indicadores nem
tabelas. O Root deixa de selecionar produção, retenção e pins desses jobs;
relatórios resumidos continuam na sua fila original.

O processo é **OFF por padrão**. Import, `--help`, configuração ausente e modo
OFF não inicializam store/schema, não admitem jobs e não carregam o engine da
aplicação. A invocação explícita de desenvolvimento é:

```sh
RAIJIN_CONSOLE_EXPORT_NATIVE_ENABLED=1 python3 -m app.console_export_pg_supervisor --once
```

Esse comando pressupõe **ambiente isolado**, schema atual formalmente migrado
(incluindo recibo103), guards existentes, store/chave provisionados, quotas
vinculadas e job nativo previamente cadastrado. Preflight não aceita apenas
tabelas de uma fixture privada sem recibo. Não é instrução de implantação na
VM: migração, launcher/mounts/limites/readiness opcionais e admissão/URLs/UX
públicas estão implementados e testados localmente. Mounts/cgroups reais,
escala representativa e aceite continuam pendentes. Ver a seção de
[implantação v103](#serviço-independente-dos-cinco-csvs-e-implantação-inativa-v103).
Sem `--once`, o serviço usa espera interrompível e SIGINT/SIGTERM. O JSON de
saída é estado/código/ID do job; exit 0 não afirma que um job aguardando terminou.

Limites próprios, separados do orçamento do Root. As variáveis abaixo têm
prefixo `RAIJIN_CONSOLE_EXPORT_NATIVE_`:

| Sufixo | Padrão | Finalidade |
| --- | --- | --- |
| `RATE_BYTES_PER_SECOND` | 16777216 | Pacing de saída; não é limite físico de I/O/CPU |
| `BATCH_ROWS` | 128 | Transporte do snapshot; provedores também limitam seus lotes |
| `LIFETIME_SECONDS` | 21600 | Vida máxima de uma tentativa/snapshot |
| `STATEMENT_MS` / `LOCK_MS` / `IDLE_MS` | 2000 / 250 / 30000 | Timeouts das conexões de leitura |
| `PHASE_SECONDS` | 2 | Prazo lógico de seleção/recuperação/limpeza |
| `POLL_SECONDS` / `IDLE_SECONDS` | 0.25 / 5 | Esperas entre progresso e ausência de trabalho/recusa |

Valores inválidos recusam o início. Cada fase inclui suas validações de catálogo;
chamadas aninhadas compartilham um único guard e o menor deadline, sem cachear
validações de integridade. Não há transação de controle mantida aberta entre
lotes durante o percurso do CSV. O slot global e a prova de vida pertencem à transação de dados real,
em PostgreSQL REPEATABLE READ/READ ONLY; somente journals/controle são escritos.
O launcher encaminha somente os limites explicitamente definidos nessa lista,
como ambiente do processo, sem `eval`/`source` de valores ou opções Podman livres.

| Situação | Comportamento |
| --- | --- |
| Job enfileirado e autorizado | Novo snapshot; nunca retoma cursor nativo antigo |
| Backend ainda com guard, mesmo com lease vencida | Aguarda; não presume que o processo morreu |
| Parcial interrompido | Fence confirmado, prova de fechamento, limpeza em fases e reinício do zero com a mesma reserva |
| READY | Preserva até exclusão explícita/TTL; não gera novamente |
| Falha/cancelamento/expiração | Limpa somente artefatos comprovados e libera quota apenas ao fim |
| Manutenção ativa | Apenas fence/ack de backend comprovadamente encerrado; sem novos leitores, exclusão física ou crédito de quota |

Downloads ativos mantêm a proteção de flock mesmo após o TTL do pin. O supervisor
pode recolher pins nativos expirados/ociosos, inclusive com novas admissões
desativadas. Protocolos futuros, estado contraditório, identidade de store
divergente ou arquivos desconhecidos não são adotados nem reparados. Registros
históricos abaixo descrevem etapas anteriores; não substituem este checkpoint
nem comprovam escala/F5. A automação executiva/cron/PAR continua fora desta etapa.

### Solicitação, URLs e download dos CSVs

O fluxo público reutiliza `/api/console-exports`: POST explícito com `kind`,
`scope_id` numérico exato e `request_key`32hex. Dono vem da sessão, tenant do
controle de recursos; VIEWER pode exportar somente para sua própria lista.
JSON/CSRF, isolamento de ADMIN/OPERATOR e modo local compartilhado continuam
os mesmos. Nenhum GET de navegação/lista/status inscreve job ou constrói CSV.

| Tipo (`kind`) | Escopo | URL CSV preservada |
| --- | --- | --- |
| `source-inventory` | ID da source | `/api/sources/{id}/inventory.csv` |
| `project-inventory` | ID do projeto | `/api/migration-projects/{id}/inventory.csv` |
| `wave-manifest` | ID da wave | `/api/waves/{id}/manifest.csv` |
| `tasks` | `0`, global como no contrato anterior | `/api/tasks.csv` |
| `events` | `0`, global como no contrato anterior | `/api/events.csv` |

Respeitada a autenticação, com storage/serviço opt-in ou leitor pai promovido,
essas URLs respondem303
para a console, inclusive sem JavaScript/nova aba/bookmark. Abrir a entrada
aguarda autenticação e exige clique separado em Gerar; o GET não admite job.
O retorno após login/MFA/troca de senha preserva somente o tipo/ID validados
dessas seis exportações; não aceita URL `next` livre nem cria pedidos no login.
Perda de storage/produtor não reativa geração síncrona. A exceção de referência
é exclusivamente interna na sessão de comparação, não um parâmetro HTTP.
OFF explícito sem storage/promoção preserva os CSVs legados. O sexto URL,
`/api/sources/{id}/report.csv`, continua resumido pelo Root e tem a mesma
proteção contra fallback, inclusive quando o opt-in nativo perde o storage.

Nova admissão detalhada exige schema/recibo103 íntegros, opt-in de host válido,
heartbeat READY fresco da mesma revisão completa e quotas habilitadas. Não
depende de capturar todo o inventário no Root nem amplia seu cohort. O escopo
de leitura dos detalhes é o do CSV legado; não concede mutações de migração.
Reserva e inscrição nativa são uma só transação. Retry da chave já confirmada
retorna o mesmo job, sem renovar TTL/reservar de novo ou adotar job privado
antigo do Root. Concorrência da mesma intenção é idempotente.

Output nativo por pedido é a quota de bytes do dono dividida por seus slots,
sem o antigo teto fixo de1GiB. É um orçamento explícito, não estimativa do CSV;
o modal mostra o limite. Dimensionar a política antes de grandes inventários,
sem contar objetos na requisição. Input de controle é8192 bytes, sem cópia de
inventário no journal; TTL público até24h, limitado pela política. Exceder
quota/tempo/bytes falha sem publicar CSV parcial; nunca trunca linhas para
declarar sucesso. Mudança de quotas não altera reservas existentes.

O modal trata os seis links, preserva inteiros64 sem arredondamento, mantém a
chave de pedidos incertos na mesma janela e não descarta silenciosamente essas
intenções para admitir mais. Até20 intenções incertas locais; atingir o limite
exige confirmar anteriores. Recarregar/reabrir consulta os jobs persistidos,
não gera arquivo automaticamente. Mostra snapshot PostgreSQL/referência UTC,
não uma versão Root inventada. Atualizar/visibilidade/paginação só leem estado.

READY assinado mantém o nome e bytes originais; HEAD e download usam o mesmo
contrato de tamanho. Jobs privados antigos de outro formato não ganham download
por inferência. Downloads prontos continuam permitidos com novas admissões
desabilitadas ou manutenção ativa, com dono/pins/flock/assinatura/slots intactos.
Cancelar/Remover afetam somente o CSV; quota é creditada após a limpeza física
comprovada pelo supervisor, não pelo POST/DELETE. Nem restaura nem transfere
objetos AWS/OCI. Testes locais percorrem os cinco formatos também com CLI em
outro processo, storage/chave provisionados e chamadas dos dois SDKs proibidas.
Isso não equivale a teste de mounts/cgroups, milhões de linhas ou aceite F5.

Validação deste fluxo:331 casos distintos aprovados, descontadas sobreposições,
incluindo PostgreSQL real, CLI em processo separado e Chromium real. Artefatos
`prm-detailed-{http-final,independent-cli,configuration-final,
serializers-root-regression,browser-final,login-browser,summary-regression,
auth-regression,update-guard-browser,shared-partition-final}.xml` em `.worktrees/test-env/`. Os sete
casos Chromium não ativados na rodada Auth foram executados/aprovados na suíte
específica de bloqueio de atualização; não representam cobertura pendente nem
são contados duas vezes. Sem soma aos167 casos da etapa de implantação v103.
A guarda da partição compartilhada também recusa novas reservas do resumo
quando o journal nativo é ausente/futuro; arquivos prontos permanecem legíveis.

## Matriz de leituras e destino

Inventário estático de `app/main.py` e `app/static/index.html`. Cardinalidades
são classes de crescimento, não medições da VM. A frequência depende do painel
ativo, SSE e preferência de atualização; não multiplicar cálculo por navegador.

| Painel / entrada | Leitura atual / risco | Destino / situação desta entrega |
| --- | --- | --- |
| Projetos, `/api/migration-projects?selector=true` | Metadados pequenos, sem inventário | Já independente de totais; manter leitura indexada pequena |
| Projetos, lista completa, `/summary` e métricas | `migration_project_completion_evidence`, `objects` e tarefas; custos opcionais por wave | Catálogo e resumo sem custos em shadow/opt-in; custos continuam pendentes |
| Sources, `/api/sources`, inclusive compacto | `EXISTS` de inventário/tarefas, histórico de pipelines; modo completo agrega objetos | Catálogo completo persistido, com totais/flags; shadow/opt-in |
| Resumo executivo e CSV atual | `GROUP BY` de objetos atuais; ETag só evita envio, não primeiro cálculo | Snapshot coerente de source/projeto; **piloto opt-in**, formato CSV antigo preservado |
| Source, `/summary` normal | Agregação por estado/classe/revisão; cache 5s pode repetir varredura | Resposta completa calculada das células/fatos; shadow/opt-in |
| Source, `/summary?operational=true` | Checkpoints pequenos, mas `MAX` de discovery_changes e última execução | Sob flag da source recebe o resumo completo persistido; sem flag mantém comportamento anterior |
| Waves, `/waves/heads` | Lista pequena de metadados, sem totais | Preservar navegação/ações; futura paginação indexada |
| Waves, `/waves`, inclusive agregadas por projeto | `DISTINCT`, `COUNT/SUM/MIN/MAX` sobre objetos/fila e calibração histórica | Resposta completa por source, timing/calibração de fatos; shadow/opt-in, agregador de projeto reutiliza esse leitor |
| Queue, `/api/transfer-queue` detalhado | Fila agrupada, totais/tempos por wave, workers e histórico | DTO completo em snapshot shadow/opt-in; índices derivados de posição/prazo, células e detalhes por PK; paginação de históricos/saturação e integração final ainda pendentes |
| Queue, variante operacional | Conta leases por wave; informações incompletas | Sob promoção recebe o DTO rico publicado; sem flag preserva o caminho anterior, sem usá-lo como substituto funcional |
| Discovery, `/api/discovery-queue`, global/projeto/foco | Histórico crescente e escolha do último job por source | Snapshot de até cinco execuções; foco por PK e vinte entradas de histórico indexadas; shadow/opt-in |
| Status/atividade, `/api/operations` | Totais globais/projeto, janelas móveis, taxas e tarefas | DTO persistido opt-in; contadores compartilhados de atividade/tarefas e índice esparso de leases, sem scan de inventário no HTTP |
| Observabilidade, `/api/observability` | Falhas recentes, risco, janelas e taxas; antes agregava inventário/histórico | DTO completo global opt-in dos insumos compartilhados e clocks de forecast; HTTP só snapshot + disco local |
| Prometheus, `/metrics` | Reutiliza observabilidade e indicadores de autenticação | Com ambas as famílias promovidas, somente snapshots + sinais locais baratos; disponibilidade/idade por família, sem agregar histórico |
| Segurança ADMIN, `/api/admin/auth-security-summary` | Antes agregava auditoria e tentativas por identidade | Publicação privada global `console-security`, com janelas/limiares anônimos compensáveis; não muda enforcement de login/sessão/permissões |
| Sessões ADMIN, `/api/admin/sessions`, `/history`, `/active-sessions` | Legado OFF tem COUNT/listas crescentes; expiração e revogação têm semântica própria | Leitor global independente `console-sessions`, contadores compensáveis e quatro páginas indexadas no Root existente. UI usa5/20 itens e total publicado; upgrade107 só de metadados derivados. Autorização/revogação/CSRF permanecem autoritativos. Fechamento local407 casos; sem promoção/VM. |
| Operações em andamento, `/api/active-operations` | Últimos itens RUNNING e eventos, antes obtidos do histórico | Snapshot completo; índice esparso RUNNING limitado a vinte por tipo; shadow/opt-in |
| Avisos operacionais, `/api/operational-alerts` | Última tarefa por wave, leases e cópias sem progresso | Snapshot global opt-in; contribuição compensável por wave e relógios derivados, sem varrer histórico no GET |
| Auditorias profundas, `/api/deep-audits` | Carregava todos os objetos de até 25 waves | Contadores compensáveis, extremos e eventos por identidade; shadow/opt-in, sem alterar autorização/execução |
| Relatório consolidado JSON da source | Totais/extremos por wave; builder ainda monta array inteiro | Snapshot publicado opt-in; produtor genérico crescente ainda precisa de substituição limitada |
| Source `/report.csv` | Download direto podia contornar o fluxo assíncrono | Insumo COW nativo, job owner-bound, partes duráveis e retenção. GET opt-in responde303 para confirmação explícita na console; sem fallback pesado se indisponível. Resumo permanece no Root; demais cinco CSVs têm serviço próprio |
| Relatório de wave, `/api/waves/{id}/report` | Totais, integridade, restore e históricos crescentes | Pai CURRENT/SAVED completo e assinado, páginas limitadas de detalhes; leitor e CLI opt-in registrados. Leitura promovida não calcula nem usa fallback pesado; finalização de source permanece separada |
| Relatório final/encerramento de source | Agregações de objetos, união de intervalos e histórico de uso da lane | Migração ainda **pendente**; comandos continuarão validando domínio real |
| Custo por wave, `/api/waves/{id}/cost-estimate` | Antes carregava todos os objetos da wave | Snapshot financeiro `wave-cost` opt-in, com tarifas/quantidades versionadas, invalidação limitada e relógio de restauração aberta; GET promovido não calcula nem lê preços/inventário |
| Custo de source/projeto, previews e previsões | Ainda enumera waves e medições; caminhos não promovidos continuam legados | Adaptador compartilhado disponível; publicação dos agregados pais, paginação, previews e previsões **pendentes** |
| Objetos e eventos paginados | Cursor já presente no inventário/source e eventos; wave ainda tem OFFSET; filtros podem aumentar custo | Páginas indexadas limitadas, sem contagem global obrigatória; revisar índices/cursores |
| Inventários/manifestos/CSV de eventos/tarefas | GET legado podia materializar conjuntos inteiros em memória | Cinco tipos com admissão/URLs/UX, snapshot PostgreSQL próprio, artefatos e retenção; fluxo local completo. Mounts/escala/aceite operacional pendentes |
| Saúde da VM | Snapshot do timer do host, somente leitura | Manter; não atribuir CPU do controller à console sem medir |
| Catálogos de buckets OCI e secrets AWS | GET lê cache cadastrado; chamadas cloud são POST `/refresh` explícito | Preservar a separação já existente; revisar somente ordenação/paginação e ausência de efeitos colaterais |
| Tarifas cadastradas `/cost-pricing`, lista global | Metadados pequenos por conexão/região; GET não faz refresh cloud | GET sem seed/commit; PUT explícito. Captura/versionamento schema 40 e invalidação financeira em lotes schema 41; tarifas não ficam duplicadas no ledger |
| SSE/refresh | Eventos de domínio ainda atualizam séries/observabilidade legadas | Publicações direcionam família/escopo; inicialização/manual e saúde usam leitores independentes, reconexão relê os visíveis; históricos, notificações e demais séries ainda pendentes |

### Auditoria retomada em 06/12/2026 — caminhos residuais confirmados

Inspeção do código corrente na feature, depois do fechamento local dos CSVs.
Não é aceite de performance, inventário exaustivo nem autorização de produção.
`LIMIT` depois de um agregado/join/filtro não prova trabalho limitado; esses
caminhos seguem abertos até haver produtor, comparação e ensaio apropriados.
As linhas históricas da matriz acima não substituem esta distinção atual:
`source-completion`, `source-throughput`, relatório JSON paginado de source,
`wave-report` e pais financeiros JÁ têm leitores opt-in próprios. O código
legado atrás de uma flag OFF não é, por si só, fallback de leitor promovido.

| Caminho / função no código | Uso e lacuna confirmada | Trabalho necessário para fechar |
| --- | --- | --- |
| `source_pipeline_history` (`/sources/{id}/pipeline-history`) | Consumidor da console migrado localmente: páginas indexadas de até20 execuções, pontos persistidos por execução e nenhuma escrita no GET. Lifecycle manual movido ao controller; agendados conservam o refresh do horizonte. | Opt-in por source após comparação independente. A forma antiga sem `limit` ainda preserva a lista completa para compatibilidade e precisa de tratamento de crescimento antes do aceite integral. OFF usa referência original, nunca fallback silencioso do leitor promovido. |
| `flight_board` e `flight_board_availability` | Backend público por source/run/projeto ainda agrega objetos e carrega históricos de tarefas/restore attempts; cap500 não limita esses históricos. Consumidor compartilha coordenador/resposta por visita. Pontos privados exatos de objetos, última tarefa e contagem/última tentativa já são publicados no Root, com preparação independente dos demais painéis. Decoradores antigos já estavam sobrescritos; sua remoção não comprova redução de tráfego duplicado. | Conectar fases/tempos/metadados aos pontos privados, migrar lane/fila/previsões e availability e paginar sem perder evidências ou ações. Não há novo leitor público/flag por este recorte. |
| `observability_details` | Leitor público opt-in independente já usa o índice esparso do Root para as seis categorias históricas. Riscos usam pai publicado limitado; disco é metadado local. Sem releitura para associar links; textos completos em partes. | Fechamento local358 casos/0 skips na seção do leitor público. A referência original permanece somente com flag OFF/comparação administrativa; escala/F4/F5 continuam pendentes. |
| `migration_project_wave_groups` | Enumera sources/waves/tarefas, reestima custo por wave e conta objetos do grupo. | Consumir pais financeiros publicados e contadores/grupos persistidos; manter totais e ações de cada grupo. |
| `preview_automatic_waves`, `preview_dynamic_waves` (rotas `/waves/preview`, `/waves/dynamic-preview`) | Previews parametrizados contam/somam/percorrem inventário; abrir/alterar o formulário pode refazer o trabalho. | Consulta publicada para parâmetros suportados ou planejamento explícito assíncrono limitado. Não suprimir prefixos/classes, precisão, calibração nem o preview. |
| `source_deep_audit_preview`, `deep_audit_preview` | Previews de autorização agregam objetos e checksums e enumeram waves/tarefas. | Contadores publicados, incluindo semântica exata de `SHA256_MULTIPART_PARTS`; comandos preservam confirmação financeira e elegibilidade real. Não confundir com upload multipart em aberto. |
| `/waves/{id}/reprocess-preview` | Contagens/subconjuntos/expiração usados na confirmação de custo. | Preview fora do GET pesado; execução continua validando dados reais. Não usar resumo antigo como autorização financeira. |
| `wave_objects` | Histórico salvo com relatório promovido já usa posições do índice imutável e só decodifica os itens pedidos. O caminho corrente ainda usa COUNT/OFFSET; o rollback histórico conserva o corpo original. | Fechamento local histórico descrito abaixo; ainda migrar os objetos correntes, medir carga e aceitar o fluxo completo. Endpoint continua no escopo mesmo que o relatório já contenha uma amostra. |
| Snapshots históricos no legado/rollback | Listas de source/projeto e relatório agora selecionam somente resumo/metadados; a guarda de exclusão consulta só a PK. Objetos e manifesto selecionam apenas seu próprio corpo, sem hidratação ORM dos outros arquivos. | Correção local de colunas excedentes, não fechamento do leitor: `report_json` ainda pode crescer; objetos históricos ainda são desserializados integralmente e o manifesto legado ainda é materializado. Migrar esses caminhos e medir carga continua obrigatório. |
| `list_inventory` e listas de eventos/tarefas | Cursor de inventário já existe; busca `%termo%`, combinações de filtros e clientes OFFSET ainda podem aumentar o custo. | Planos PostgreSQL e carga representativa por filtro; não declarar limitado só porque retorna até1000 itens. |
| `console_session_history`, `console_list_sessions`, `console_active_sessions` | Leitor `console-sessions` conectado aos três endpoints e consumidores. Conta/categoriza no Root; paginação e PKs da página no HTTP. | Ensaios locais de segurança/concorrência fechados abaixo; escala/F4/F5 pendentes. Contrato antigo sem `limit`: ON só devolve array completo se até100 itens; acima disso responde409 exigindo paginação, sem truncamento/fallback. Inventariar clientes antigos antes de promover. OFF preserva legado. |
| `oci_readiness`, `oci_iam_preflight` | A partir da revisão 144, GET lê apenas a última evidência local. Readiness tem escopo por projeto ou global; IAM é global e administrativo. | POST no mesmo caminho com sufixo `/validate`, ADMIN, CSRF, admissão de manutenção e `request_key` hexadecimal de 32 caracteres. Abertura e refresh não iniciam sondagens. |
| `get_aws_connection_configuration` | GET agora lê cadastro local e somente quatro colunas do cache não sensível por chave única; não consulta Vault nem valida credenciais. Conta/roles/endpoints continuam vindo do cadastro, mesmo com cache divergente. | Ver seção abaixo para distinção entre leitura e ação, manutenção e evidências. Catálogos/regiões completos ainda precisam da auditoria de crescimento/paginação; isso não encerra os demais GETs cloud. |

Uma nova coleta exige ação explícita. Somente a resposta dessa coleta pode
indicar `current_validation=true`. A evidência local nunca autoriza operações.
Em falha ou interrupção, o estado da tentativa e a data do último resultado
concluído são distintos. Repetir a chave da tentativa mais recente pelo mesmo
operador e escopo retorna o histórico, sem nova sondagem. O armazenamento é
limitado ao último registro por escopo, não a um diário de todas as chaves.
Antes de repetir uma ação interrompida, consulte **Ver último resultado**.
Clientes externos que usavam GET para testar credenciais precisam migrar
para POST e verificar a confirmação explícita, não apenas o campo `ready`.

### Configuração AWS — cadastro local sem leitura de credenciais

Abrir a configuração deixava a disponibilidade da tela dependente do Vault,
apesar de os parâmetros exibidos já existirem no banco. O GET agora consulta
`AwsConnection` e a compatibilidade persistida pelo refresh explícito existente,
sem baixar Secret, fazer probe AWS/OCI ou escrever cache/evento. Não foram criados
tabela, consolidador, flag ou novo serviço. Parâmetros regionais, endpoints,
roles e o contrato histórico congelado foram preservados.

O DTO identifica `LOCAL_REGISTRY` e `credentials_validation=NOT_PERFORMED`.
`schema_version` é o observado no último refresh (ou null sem cache), separado
de `expected_schema_version`. Compatibilidade desconhecida/incompatível e conta
divergente não provocam fallback cloud nem substituem a conta cadastrada. A
interface mostra origem, data e alertas em pt-BR/en-US; compatibilidade passada
não é sucesso atual. Mensagens de validação armazenadas não são selecionadas.

A consulta local fica disponível em manutenção, mantendo ADMIN e autenticação.
Pré-check e refresh continuam POSTs explícitos, com CSRF/admissão normais e
bloqueados na manutenção. Não se alterou a validação real, o cadastro de
conexões nem os probes das demais rotas. A enumeração dos perfis regionais e os
catálogos permanecem na auditoria de crescimento; o recorte fecha a dependência
cloud deste GET, não toda a família de configuração/readiness ou F4/F5.

Validação:290 casos distintos aprovados,0 skips, nos artefatos
`/tmp/raijin-aws-config-local-{backend,flow,neighbors}.xml` (18+257+15, sem
sobreposições). Inclui SQLite/PostgreSQL READ ONLY, cache incompatível/ausente/
divergente, histórico congelado, HTTP ADMIN/CSRF/manutenção, Chromium real nos
dois idiomas, sintaxe de todos os scripts inline e regressão dos contratos
frontend/autenticação/admissão. Não houve chamada cloud real, mudança de schema,
ativação de flag, promoção main ou acesso à VM.

### Insumos privados do bordo — contagens e marcos exatos por wave

`console_flight_board_inputs` publica `ui/flight-board-wave` pelo Root existente,
em unidades por wave e até2KiB por ponto. Não há novo consolidador/serviço nem
agregação de inventário nesse produtor: uma célula compensável e o intervalo
finito de dimensões `all:` fornecem cobertura/contagens; seis seeks temporais
fornecem limites. Somente quando todos os objetos têm o timestamp correspondente
o último timestamp passa a ser marco de conclusão. Zero objetos não inventa
conclusão. Estado atual, revisão histórica e timestamps são domínios distintos:
o contador do bordo usa timestamp não nulo, reproduzindo a consulta original.

A disponibilidade sem pedido de restore reutiliza o packet exato já existente
de completion. Um alias esparso preserva esse caso e a expiração de objetos
ainda não transferidos, sem mudar os fatos filtrados do relatório nem criar
relógio operacional. Reparent/exclusão/correção compensam a célula e o alias na
mesma aplicação/ack do Root. Versão ausente é cobertura desconhecida; protocolo
conhecido inválido cria um contador compensável de desconhecidos. Nenhum dos
dois pode ser publicado como zero. Membership pendente mantém o ponto anterior.

Schema110 adiciona somente `board_cursor`/`board_done` no controle de preparação
já existente e solicita um job privado na mesma fila do Root. Não reabre o
checkpoint global de fatos: essa alternativa inicial seguraria os demais
painéis durante uma passagem longa. O job usa a PK do ledger aplicado, página,
orçamento de entidades/prazo e transação existentes; só identidades antigas
atribuídas a waves voltam à outbox normal. Objetos sabidamente não atribuídos
não provocam releitura da tabela original. Cursor+inscrição são atômicos e
retomáveis. Jobs em preparação cedem posição, e erro de replay tem backoff em
savepoint, sem rollback de publicação vizinha. Namespaces herdados podem
solicitar sua primeira passagem no próprio Root, nunca por GET.

A migração não lê objetos/ledger, não cria tabela ou índice no inventário e
preserva flags, recibos e controles anteriores. Preflight recusa cursor receitado
ausente/incompatível antes de DDL. Uma passagem do ledger ainda pode conter
milhões de entradas e exige medição F4; não se afirma que a preparação é rápida
ou que o teto de trabalho equivale a uma medição de interferência. O GET público
do bordo permanece legado até completar lane/fila, tarefas/tentativas,
capacidade, DTO/compare gate e paginação. Main/VM e automação não são promovidos.

Fechamento local:83 casos distintos aprovados,0 skips. Artefatos
`/tmp/raijin-flight-board-inputs-{final,neighbors,root-final,inherited,membership-final}.xml`:
27+21+34+1, com a reaplicação final do caso de membership substituindo sua versão
anterior, não somada. Inclui SQLite/PostgreSQL READ ONLY, compensação/histórico,
replay interrompido/repetido, ausência de starvation/rollback vizinho, backoff,
preflight/migrações109/110, main23→110 e três planos PostgreSQL com20mil fatos
sintéticos. Os planos usam os índices temporais naturais, sem Seq Scan/Sort e
menos de64 blocos por seek; não comprovam carga representativa ou F4/F5.
Ensaios anteriores foram substituídos após corrigir asserções de OFFSET0
implícito do SQLite e de uma única rodada do agendador; a rodada com checkpoint
global também não é prova do cursor privado final. Nenhuma ativação de leitor,
chamada cloud ou promoção/instalação main/VM foi feita por esta entrega.

#### Metadados privados de tarefas e tentativas — schema111

O protocolo2 do mesmo ponto acrescenta `latest_task_id`, `latest_task_state`,
`restore_attempt_count` e `latest_restore_attempt` (`id`/`created_at`). A tarefa
é a de maior ID, independentemente da data; a tentativa é a maior tupla
`(created_at,id)`, preservando o limite de reaprovação/retry do bordo original.
São dois seeks LIMIT1 nos índices existentes, sem hidratar erros, manifests,
respostas de fornecedor ou históricos. O índice temporal completo já existente
de `console_report_records` evita ordenar/percorrer empates de timestamp. Sua
coluna `order_at` recebe a data exata da tentativa; o relatório público continua
com paginação por ID, pois tentativas não entram em `TEMPORAL`.

Uma célula compensável `board:attempts` prova cobertura e validade da data,
comparada à contagem exata já existente `report:restore_attempts`. Contadores
de requests inválidos do relatório continuam em quarentena nesse relatório,
mas não apagam uma data válida nem inventam zero retries no bordo. Data
inválida/conhecida ou cobertura ausente impedem o novo ponto e mantêm o último
publicado. Correção, exclusão e mudança de wave compensam os dois donos.

Schema111 acrescenta somente `board_attempt_cursor`/`board_attempt_done` no
mesmo controle e usa um job privado da mesma fila Root. Não cria tabela,
índice ou consolidador, não reabre checkpoint global e não reinicia
`board_cursor` dos objetos. O marcador de captura de objetos permanece1,
separado do protocolo2 do DTO. Retomada, backoff, orçamento e cessão de posição
são compartilhados; nenhuma passagem pelo inventário de objetos é solicitada
para essa evolução de metadados. O GET público permanece legado: faltam
lane/fila/previsões, composição/paginação, comparação/rollback e availability,
além de carga representativa e aceite F4/F5. Nenhum rollout main/VM é autorizado.

Fechamento111:159 casos distintos aprovados. A regressão ampliada terminou
com128 aprovados/1 não aplicável ao SQLite (ensaio de plano PostgreSQL cuja
variante PostgreSQL foi aprovada), em3291,40s. Artefatos
`/tmp/raijin-flight-metadata-{regression,local-final,plans-exact,migration,main23}.xml`
mais os dois casos de equivalência de heads aprovados em `-local.xml`/`-pg.xml`,
reutilizados individualmente: os demais casos diagnósticos falhos desses dois
artefatos não são aprovações. São160 aprovações brutas, com uma sobreposição
do builder SQLite descontada. Inclui leitura PG readonly, ordenação por data
com desempates, correção/exclusão/reparent, protocolo inválido, independência
dos contadores de requests, retomada/backoff/cessão de posição dos dois replays,
recibos110/111 e main23→111 sem reescrita de histórico ou flags.

O ensaio final usa a expressão SQL exata,20mil linhas da wave alvo e20mil de
outra wave em cada índice. Sem Seq Scan/Sort/linhas descartadas, com7/4 blocos
para tentativa/tarefa. O preparo isolado das duas tabelas derivadas reduziu o
caso de75,381s para5,20s, sem remover os contratos funcionais full-model nem
forçar o otimizador. Essa é uma melhoria do custo de teste, não do tempo da
aplicação em produção. A regressão ampla levou54m51s; não deve ser repetida
automaticamente por módulo em patches posteriores sem mapear os contratos
afetados. Não é carga representativa nem aceite F4/F5. Nenhuma chamada cloud,
ativação de flag, publicação main ou alteração na VM por esta entrega.

#### Seleção positiva da lane — schema112

O DTO privado3 acrescenta `lane_candidates` com contagens exatas de segmentos
e de segmentos positivos. A cobertura `board:segments`, compensada na mesma
transação do ledger/ack, é comparada ao contador já aplicado do relatório.
Protocolo ausente, packet inválido ou fato temporal conhecido sem contadores
não certificam uma wave vazia: mantêm preparação/último ponto publicado.
Protocolos de objetos/tentativas continuam1, sem replay do inventário.

`console_flight_positive_segments` guarda apenas IDs numéricos e data dos
segmentos positivos. O índice `(tenant,wave,queue,started_at,entity_id)` permite
escolher a maior tupla data/ID em uma wave/fila. Os índices existentes por fila
terminam em ID, não data; criar um índice sobre todo o histórico no startup
não era uma alternativa limitada. Schema112 cria esta tabela e seus dois
índices VAZIOS, acrescenta dois campos ao controle existente e inscreve replay
independente dos segmentos na mesma fila/orçamento Root. Não cria serviço,
consolidador ou outra passagem pelos objetos. Substituição/exclusão/reparent e
contadores são atômicos. Recibo112 torna tabela/índices/campos obrigatórios;
perda/incompatibilidade recusa antes de reparo. GC45 inclui a seleção, sem
reescrever a política44 nem traduzir cursores desconhecidos/concluídos.

Esse head é SOMENTE candidato por wave: não prova existência atual da fila,
não resolve deduplicação entre waves selecionadas e não publica uma união de
intervalos. O compositor ainda precisa preservar o inner join da fila, a ordem
original dos grupos, duração lógica CONTROL, intervalos abertos e prioridade
do término observado. GET público, previsão/capacidade, idle, paginação e gate
independente continuam pendentes; nenhum leitor foi ativado.

Fechamento112:86 casos distintos aprovados,0 skips/falhas/erros pendentes.
JUnit `/tmp/raijin-flight-lane-{local,selector-pg,root-pg,migration-replay,
readonly-final,regression-final,compatibility,empty-guard-final}.xml`:
93 aprovações brutas menos7 repetições, usando a última aprovação dos três
casos afetados pela guarda de histórico vazio. Inclui Root real nos dois bancos,
replay interrompido/idempotente, metadados antigos preservados, readonly,
main23→112, GC e plano natural com20mil empates e20mil linhas de outra fila,
sem Sort/Seq Scan/filtro descartado e menos de64 blocos. O primeiro ensaio de
GC tinha uma expectativa errada do teste sobre cursor EOF; foi corrigido para
o contrato existente (cursor vazio), sem alterar o coletor. Esse diagnóstico
falho não é contado. Não é regressão integral nem prova de milhões/F4/F5;
publicação restrita à feature, sem main/VM/cloud ou flags.

#### União observada e páginas de insumos do bordo — implementação privada

`console_flight_lane_windows` resolve páginas sobre dependências de um MESMO
ponto congelado e mantém somente uma janela aberta. Preserva a precedência
exata do bordo: término observado, término da wave/segmento anterior, duração
lógica CONTROL, relógio de segmento aberto e evento instantâneo de1s. O head
positivo por wave é combinado pela ordem do PRIMEIRO segmento com fila presente
em cada wave, não pelo maior ID/data global. O inner join da fila e o outer
join do objeto permanecem distintos de dependência ainda não congelada.

A união exige entrada globalmente ordenada por source/início/término, aceita
no máximo100 intervalos por unidade e emite janelas fechadas, sem guardar o
histórico. Conserva membros/bytes/objetos/segmentos/expiração mínima, merge de
adjacência e isolamento por source. Checkpoint JSON é validado e não sofre
mutação parcial em erro. O formatter preserva todos os campos/textos públicos;
a implementação original continua independente, para comparação posterior.

`segment_page` lê até8 registros físicos pelo índice temporal já existente,
sem filtro de join antes do LIMIT e sem OFFSET. Dependências de segmento/fila/
objeto são lotes de PK do ledger aplicado, com ausência explícita e sem ler
originais ou transportar campos alheios ao packet. Substrings SQL limitam
payload bruto conservador a menos de11MiB por unidade (não é teto de RSS).
Cursor vinculado a namespace/geração/wave e contagem consumida impede certificar
índice curto como vazio/completo. Não há nova tabela, migração, job ou flag.
Esse helper é um ponto de leitura, NÃO snapshot entre transações: o coordenador
ainda precisa congelar pertencimento, dependências, heads e contagens, ordenar
duravelmente e persistir saída/cursor/checkpoint juntos antes de publicar.

Fechamento local deste recorte:89 casos distintos,0 skips/falhas/erros pendentes,
nos XMLs `/tmp/raijin-flight-lane-{windows-final,pages,pages-root-final,
original-regression}.xml` (49+27+4+9, sem sobreposição). Inclui comparação com o
bordo original em SQLite/PG por projeto/source e quatro tamanhos de página,
Root real nos dois bancos, órfãos/owner estrangeiro, cursor/índice corrompido e
30mil janelas com checkpoint menor que1KiB no ensaio. O único ajuste após o
primeiro diagnóstico foi normalizar no teste a expiração naive retornada pelo
legado SQLite; PostgreSQL preserva timezone e o código legado não foi alterado.
Plano exato com20mil empates e20mil registros de outra wave:4 blocos, sem
Sort/Seq Scan/linhas descartadas. Não é baseline de RSS/milhões/interferência.
Faltam coordenador congelado/ordenação/publicação, fila pronta/previsões,
capacidade/idle, HTTP/gate/páginas e F4/F5. Feature apenas; nenhum main/VM/cloud.

#### Coordenador da lane observada coerente — schema113, ainda privado

`console_flight_lane_builds` agora congela e produz a lane observada pela fila
de painéis do MESMO Root. Admissão exige pontos privados de todas as waves
selecionadas sem publicação pendente, namespace/geração ativos, cobertura
global dos vínculos estrangeiros e cobertura exata de expiração dos segmentos.
O início fixa relógio, revisão, marcos/retries e fronteiras de identidades.
Não consulta originais, não espera silêncio de toda a outbox e não substitui
um ponto ausente por consulta pesada. O limite atual de seleção continua500.

Fases CAPTURE → FIRST → RESOLVE → UNION → DONE têm cursor durável e até8
entidades por turno. Antes do flush normal, o Root preserva primeiras imagens
de segmentos selecionados e dos pequenos valores de fila/objeto necessários
aos joins por identidade, inclusive estrangeiros. Paginação de pertencimento
usa união de IDs vivos/anteriores, pagando descartes/órfãos; exclusão, reparent,
correção e inserção tardia de ID baixo não mudam o ponto. Atraso/erro de captura
aborta somente o artefato conhecido, nunca aceita perder uma imagem e continuar
como sucesso. Protocolos futuros não são sobrescritos. Suspensão mantém o
mesmo cursor/geração. Não há outro processo, worker ou consolidador.

Os heads positivos congelados são esparsos por fila/wave (no máximo500 por
fila), evitando percorrer retries históricos para escolher o vencedor pela
ordem dos primeiros segmentos COM fila. Intervalos resolvidos são ordenados
em tabela derivada e unidos em páginas, com saída/cursor/checkpoint na mesma
transação. Leitura privada só admite DONE, cabeçalhos/ordem válidos e ordinais
contíguos; nunca retorna um prefixo faltante como histórico completo. O método
privado exige orçamento/transação Root: ainda NÃO é o leitor HTTP do bordo.

Schema113 instala quatro journals VAZIOS e três índices nesses journals.
Startup/migração não admitem builds ou ativam flags. Um marcador de expiração
e uma célula compensável independente `board:segment-expiry` impedem começar
antes do preparo aplicado. Replay usa o cursor já existente só dos segmentos;
objetos/tentativas mantêm protocolo1 e seus cursores. Não há nova passagem pelo
inventário de objetos nem backfill síncrono. Recibo113 exige a família completa,
tipos/PKs/índices/predicado conhecidos, recusando reparo silencioso. GC46 inclui
os quatro journals sem reescrever política45 ou reinterpretar cursores incertos.

Fechamento local:93 casos distintos/0 skips/falhas/erros pendentes nos XMLs
`/tmp/raijin-flight-coherent-{acceptance,migration,neighbors}.xml` (40+11+42).
Rodadas iniciais sobrepostas foram substituídas, não somadas. Inclui Root real
em SQLite/PG com alterações operacionais durante a captura, igualdade com a
lane original inalterada, rollback após escrever saída, primeiro upgrade sem
expirações, suspensão/retomada, readonly, corrupção/EOF, recibos e GC composto.
O primeiro diagnóstico corrigiu só uma expectativa do teste: o término da
wave precede o relógio de uma reserva aberta, como já implementado no kernel.
Quatro EXPLAIN naturais:7/4/23/4 blocos para primeiro segmento, pertencimento,
heads positivos e união, sem Sort/Seq Scan/linhas descartadas;40mil registros
temporais e500 heads no ensaio. Não é carga real/RSS de milhões ou aceite F5.

Permanecem: metadados completos/seleção da coorte pública, fila pronta e suas
previsões/capacidade, idle, admissão/coalescência/retenção por build, publicação
HTTP/UX, comparação/rollback/paginação e ensaios F4/F5. GC por namespace não
substitui a futura retenção por build. GET público continua legado, sem leitor
ou flag novos habilitados. Publicação somente na feature; main/VM/cloud e
automação executiva não foram alterados/iniciados.

#### Previsões da fila congelada — schema114, ainda sem produtor de capacidade

O mesmo coordenador Root admite opcionalmente protocolo2: CAPTURE →
CAPTURE_QUEUE → FIRST → RESOLVE → UNION → FORECAST → DONE. As filas selecionadas
têm pertencimento e metadados congelados por primeiras imagens, inclusive
durante CAPTURE_QUEUE. Alterações de estado/prioridade, exclusão, reparent e
inserções tardias não alteram a previsão admitida. Tráfego de objetos depois
da captura observada não pode abortar a captura da fila por prazo já gasto.

A elegibilidade reproduz o cálculo original: AVAILABLE, READY e
MULTIPART_RESUME, além de RETRY_WAIT com retry ausente ou vencido no relógio
fixo. A ordem global é prioridade descendente, expiração, disponibilidade e
ID, com NULLS LAST explícito. Cada objeto paga seu próprio ceil de duração
(mínimo1s); relógios são serializados por source, iniciados no instante fixo,
sem ancoragem no fim observado. Só runs globalmente adjacentes da mesma wave
são fundidos; a intercalação entre sources/waves não é reagrupada. O split de
overrun do legado é inalcançável nesse ponto fixo, não deve ser inventado.

Capacidade e nomes são entradas OBRIGATÓRIAS, vinculadas ao mesmo tenant,
geração e versão Root, com cobertura exata da coorte. Este módulo NÃO produz
as taxas da hierarquia runtime → projeto → source; falta esse produtor. Não
existe fallback para limite configurado quando a taxa não foi fornecida nem
consulta de capacidade por GET. Os testes fornecem as taxas exatas da
referência original no ponto admitido; isso prova o consumidor, não o produtor.

Schema114 cria uma tabela VAZIA e dois índices nela, acrescentando somente
cursor/done independentes para replay dos metadados da fila. Não reinicia
objetos/tentativas/segmentos, não percorre originais na migração nem promove
leitores. Cobertura compensável exige todos os estados da fila, não só os
elegíveis. No EOF, total capturado e total elegível projetado precisam coincidir
com suas coberturas; linhas perdidas não viram sucesso parcial. Contadores
usam intervalo alfabético queue..queuf, pois a ordenação de pontuação do
PostgreSQL invalidava queue:..queue;. Datas epoch pertencem somente às chaves
privadas, não substituem NULL nos valores públicos.

Saída FORECAST/cursor são atômicos; somente DONE permite páginas contíguas
privadas, sem releitura de fila, ledger ou histórico. O cursor limita-se a
500 nomes/relógios/bounds (até2MiB), sem acumular objetos. Protocolo1 observado
permanece compatível. Recibo114 exige família/tipos/PK/índices íntegros; GC47
adiciona a tabela sem reinterpretar cursores futuros ou históricos DONE.

Validação composta:144 casos distintos aprovados, sem skips/falhas pendentes,
nos XMLs /tmp/raijin-flight-queue-{final-targets,migration,neighbors,
root-plans-final,recovery-final,replay-final,upgrade-compatibility}.xml.
São147 observações brutas menos3 substituições de falhas de preparação dos
testes: JSON SQL agora parametrizado e campos obrigatórios completos na fixture.
Inclui SQLite/PG, Root real com alterações concorrentes, igualdade ao original,
rollback, suspensão/retomada, replay independente e GC por chave composta.
Três seeks naturais (prioridade, pertencimento, contadores) usaram4 blocos cada,
sem Sort/Seq Scan/linhas descartadas, com40mil filas e20mil células concorrentes.
Não é ensaio de milhões/RSS/interferência nem aceite F4/F5.

Continuam pendentes produtor exato de capacidade, idle, coorte/metadados
públicos, admissão/coalescência/retenção por build, HTTP/UX/comparação/rollback
e páginas públicas, demais leitores e ensaios gerais. Nenhuma ativação,
alteração main/VM/cloud ou início da automação executiva nesta entrega.

#### Calibração histórica exata por source — schema115, componente privado

`console_flight_source_capacity` acrescenta a calibração de source, NÃO a
hierarquia inteira de capacidade. Consome o mesmo ponto congelado/certificado
da captura de throughput, mas não reutiliza sua série ou seus vencedores:
a calibração original escolhe o último segmento positivo por fila pela ordem
(início,ID), INCLUINDO os abertos, ANTES de excluir intervalos sem largura.
Um último segmento aberto/reverso/instantâneo pode invalidar a amostra antiga
fechada. Não há filtro de wave nem join com fila/objeto.

Fases CAPTURE e UNION processam até8 linhas por turno do MESMO Root/fila de
painéis; não criam serviço nem passam a executar no GET/startup. A primeira
fase recompõe o hash/cobertura de TODAS as linhas do certificado denso, inclusive
ausências/owners estrangeiros/medidas, e mantém um vencedor por fila em disco.
Após EOF certificado, união temporal indexada conserva sobreposição/adjacência,
bytes inteiros e a soma dos segundos das janelas na mesma ordem do legado.
Contagem de intervalos válidos no EOF impede apresentar prefixo como sucesso.
Dados/cursor/fase revertem juntos em falha ou prazo esgotado; suspensão recusa
trabalho e mantém o checkpoint.

O perfil preserva a precedência histórico → taxa ativa → limite configurado/
cold start de1100Mbps, com zero significando SEM teto sobre observações reais.
Limite global e taxa ativa são entradas EXPLÍCITAS congeladas pelo dono no
início do ponto, ligadas a namespace/geração/revisão/source. Ainda falta seu
produtor automático vinculado ao ponto, além das camadas runtime/projeto.
Não se consultam células posteriores nem se usa o limite específico da série
como substituto. Esse contrato interno não autoriza admissão pública ou
composição de pontos com relógios diferentes.

Schema115 instala dois journals VAZIOS/dois índices; nenhum replay de histórico,
mudança de cursores/flags/controle ou inscrição de trabalho é feita na migração.
Família receitada parcial/ausente/incompatível é recusada antes de DDL/DML.
GC48 acrescenta as duas tabelas, mantendo imutáveis contratos anteriores e
cursores históricos/futuros desconhecidos. A retenção da futura coorte pública
deverá manter a captura enquanto a calibração a consome. Resultado DONE usa
somente seu cabeçalho e controle Root, sem reaprender histórico depois da captura.

Validação composta:127 casos distintos aprovados/0 skips/falhas pendentes,
141 observações brutas menos14 sobreposições/substituições nos XMLs
/tmp/raijin-flight-source-capacity-{initial,migration,root,guards-final,budget,
order-final,neighbors}.xml. As quatro falhas iniciais foram substituídas:
guarda de suspensão fortalecida e teste readonly ajustado para admitir a leitura
obrigatória do controle Root. Inclui SQLite/PG, comparação ao algoritmo original
inalterado, segmentos sem wave/abertos/órfãos, empates e bytes grandes, três
partições, Root real com alterações concorrentes, selo denso/EOF, prazo/rollback,
retomada, readonly, migrações/recibos e GC composto. Seek natural da união em
60mil candidatos:4 blocos, sem scan/sort/linhas descartadas. Não é escala em
milhões/interferência/RSS, fechamento de capacidade integral ou aceite F4/F5.

Checkpoint anterior `1b5c8df` está somente LOCAL: o envio ao remoto foi recusado
pelo controle de segurança e aguarda confirmação explícita do operador. Não
repetir o push por caminho alternativo. Esta evolução também fica local; main,
VM, flags e automação executiva permanecem intactas. Próximas dependências:
captura positiva runtime/projeto e seus vínculos aplicados, bases global/ativa
congeladas, capacidade da mesma coorte pública, idle/HTTP/UX/gates/retentores e
demais leitores/ensaios do plano.

#### Insumos aplicados de capacidade runtime/projeto — schema116

`console_flight_capacity_inputs` captura metadados compactos de observações
positivas globais/per-source e pertencimento source→projeto. São INSUMOS
PRIVADOS paginados do ponto aplicado, não a hierarquia de capacidade pronta
nem páginas congeladas. Não há leitor/flag/endpoint público novo. O futuro
coordenador precisa congelar a coorte, obter/mesclar as últimas360 amostras
e vincular taxas/bases globais/ativas ao mesmo ponto antes de usar as previsões.

O registro de owners é incondicional no flush Root, sem depender de head
financeiro configurado. Trocar o projeto substitui somente UMA linha; não
reparenta nem regrava todo o histórico de medições. Páginas de sources por
projeto exigem cobertura ALL, recusando completar um projeto com apenas o
piloto. Medições usam índices esparsos por runtime ou source: zero/negativo
não ocupa página; metadados desconhecidos/futuros/inválidos são quarentenados,
nunca convertidos em taxa0. Workers ativos não filtram amostras positivas,
como exige a hierarquia original (diferente da série de throughput).

As substituições do lote custam até4 comandos SQL, sem um par de comandos por
medição. A captura de runtime não duplica sua série de zeros no índice temporal
genérico, e NaN/infinito não escapam do pacote validado para quebrar a
serialização de contribuições não relacionadas. Pacotes contêm somente
IDs/vínculo/data/taxa, sem credenciais, configurações de sessão ou texto externo.

Schema116 cria três tabelas VAZIAS/quatro índices e instala somente o trigger
novo de runtime, pelo instalador de captura restrito: NÃO refaz os guards de
namespace ou Batch. A migração registra seus checkpoints, sem varrer originais/
ledger nem recomeçar objetos, tentativas, segmentos ou cursores dos painéis.
Captura inicial de runtime progride pela enumeração PK existente do Root,
completeness própria e sem baixar SHADOW/denominadores publicados de uma
baseline já completa. Isso NÃO dispensa a barreira da baseline inicial ou
expansão de inventário: somente runtime está nessa exceção explícita.

Replay independente percorre IDs aplicados de sources e das duas famílias de
medidas, até8 por turno na MESMA fila de painéis Root. Solicita somente seus
metadados pelo caminho normal e espera o ACK das identidades da página antes
de avançar. Cursor/pedidos revertem juntos, inclusive se o chamador capturar a
exceção. Novas gerações recebem cobertura vazia própria, nunca herdada da
ativa. Recibo116 exige shape/tipos/PKs/índices; perda parcial/total recusa reparo
antes de DDL/DML. GC49 acrescenta a família sem reescrever contratos históricos.

Seeks naturais em60mil observações e40mil owners: runtime4, source7 e owners3
blocos, sem Seq Scan/Sort/filtro descartado. Não é baseline de milhões, RSS,
latência final de bootstrap/replay ou interferência. A ordenação data/ID
estabiliza estas páginas de insumos; ainda NÃO certifica a seleção/amostra
de360 ou resolve a ambiguidade do limite em empates do cálculo legado.
Permanecem congelamento/seleção/mescla e prova contra o cálculo original,
composição da hierarquia, bases global/ativa e mesma coorte das lanes, idle,
HTTP/UX/gates/retenção/páginas e demais consumidores/ensaios F4/F5.

Validação composta:116 casos distintos aprovados/0 skips/falhas pendentes,
161 observações brutas menos45 sobreposições/substituições nos XMLs
/tmp/raijin-flight-capacity-inputs-{local,root,migration,upgrade,neighbors,
guards-final,bulk-final,migration-final,compatibility-final,installation-final,
install-guards-final}.xml. As5 falhas da regressão inicial revelaram o uso
indevido do instalador completo no upgrade; ele foi substituído pelo restrito,
e os testes legados permitem SOMENTE os DDLs adicionais conhecidos do trigger
de runtime, mantendo seus demais DDLs/coberturas exatos. Inclui SQLite/PG,
Root real, upgrade sem perder SHADOW/cursor de7,65milhões, manutenção das
gerações ativa/candidata e da baseline inicial, substituição/exclusão/reparent,
quarentena, replay/ACK/rollback, readonly, GC e índices naturais acima.
Não é suíte global, calibração final, medição de escala ou aceite F4/F5.
Nenhum teste permanece em execução.

Desenvolvimento e checkpoints continuam LOCAIS; o envio dos dois commits
anteriores aguarda confirmação explícita após recusa de segurança. Nenhuma
tentativa alternativa de push, alteração em main/VM/cloud/flags ou início da
automação executiva.

#### Decisão pendente — desempate no limite de360 amostras de capacidade

Ensaio local posterior ao checkpoint72455b9 comprovou a ambiguidade prevista.
A consulta ORIGINAL de `hierarchical_lane_capacity_profile` foi executada
inalterada em PostgreSQL isolado:361 medições positivas com a MESMA data,
taxas1..361Mbps e limite360. Index Scan Backward selecionou P25=91Mbps;
Seq Scan/Sort selecionou P25=90Mbps, sem qualquer mudança nos dados. Isso
não depende de browser, refresh ou re-discovery. O teste usa os parâmetros
locais de planner apenas na transação do ensaio, não no produto/VM.

O índice novo não pode ser chamado de equivalente em TODOS os casos apenas
por ordenar data/ID: o limite legado não define o desempate. Dois candidatos
estáveis foram comprovados: data DESC + ID DESC resulta91Mbps nesse ensaio;
data DESC + ID ASC resulta90Mbps, ambos mantendo360 amostras. Os exemplos
são sintéticos, não taxas observadas em produção nem estimativa de impacto.

Recomendação apresentada para decisão: manter360 e, em datas iguais,
preferir ID maior (DESC). A política ainda NÃO foi aprovada/aplicada ao
produto ou ao coordenador congelado. Não ampliar a amostra, trocar a
estatística ou ignorar divergência como forma de contornar essa decisão.
Continuam pendentes captura/coorte congelada, mescla por projeto e demais
contratos da hierarquia/timeline; este diagnóstico não conclui capacidade.

Três diagnósticos aprovados em3,18s no PostgreSQL de ensaio isolado:
`/tmp/raijin-flight-capacity-tie-boundary.xml`.
O teste do legado registra os resultados/planos sem exigir que TODAS as
versões futuras do PostgreSQL escolham ordens implícitas diferentes. Os
candidatos explícitos são estáveis nos dois planos. Nenhum código produtivo,
schema116, flag, main, remoto, VM ou chamada cloud foi alterado. Publicação
permanece sujeita à confirmação externa já solicitada.

#### Núcleo incremental de ociosidade do bordo — sem novo schema ou leitor

`console_flight_idle` reproduz a soma/classificação dos gaps em páginas de
até100 janelas, com um último término e sete totais. Guarda ponto/namespace/
geração/revisão/source/relógio explícitos; sondagens de outro ponto, source ou
gap são recusadas. Não mantém o histórico inteiro na memória. Cada intervalo
tem seus segundos truncados individualmente, como no cálculo original, não
depois da soma. Espera inicial usa a PRIMEIRA disponibilidade de toda a source;
ausência deve ser conhecida explicitamente, nunca campo de preparo omitido.

Reutiliza a precedência exata do classificador existente: pool sem workers,
throttle/retry, limitação de capacidade, dispatch/lease; fator0 preserva o
`or 1` do original. Um gap sem trabalho disponível fica awaiting_restore.
unknown continua0 como no caminho nativo atual. Probes têm ausência explícita
de batch quando não há decisão; batch fornecido precisa pertencer à source e
não preceder o início do próximo trabalho. Retentativa de página não altera
o checkpoint passado e erro de sufixo não entrega prefixo de resultado.

É matemática PRIVADA, ainda sem produtor de sondagens/fence/EOF ou publicação.
O dono deverá congelar TODOS os queues da source (inclusive pausados/históricos),
TODOS os segmentos globalmente ligados por ID a esses queues e o primeiro
batch da source por data/ID após cada gap. Não restringir ao status/waves
visíveis, nem ao source_id do segmento: isso mudaria a evidência histórica.
Essa regra não altera a elegibilidade de waves no monitor. Timeline sem filtro
de source deve continuar com idle_breakdown=None, não somar coortes distintas.
O seal puro só pode ser gravado depois de o futuro coordenador comprovar EOF;
não certifica captura por si só.

Validação composta:109 casos distintos aprovados/0 skips/falhas/erros em
/tmp/raijin-flight-idle-{kernel,neighbors,math-regression}.xml (36+1+72).
Comparação ao SQL original INALTERADO em SQLite/PG, quatro partições, textos
completos de64KiB, razão atravessando campos, link estrangeiro/aberto/zero bytes/
outra wave e fila pausada como única evidência de pending.10mil janelas em
páginas mantiveram JSON<1500bytes. Corruptos, probes faltantes/excedentes e
mistura de pontos rejeitados. Não é prova de carga em milhões, produtor Root,
integração pública ou F4/F5. Nenhum teste permaneceu ativo.

Decisão de desempate das360 amostras e publicação externa continuam pendentes.
Não houve mudança em consulta produtiva, schema116, flag, main, VM ou cloud;
somente implementação privada/testes/docs locais. Captura da mesma coorte,
prefixo/probes congelados, persistência/retomada Root, HTTP/UX e demais
consumidores/ensaios permanecem no plano integral.

#### Coordenador privado de ociosidade no mesmo ponto observado — schema117

`console_flight_idle_builds` acrescenta uma tabela de controle vazia e um índice.
O coordenador usa a MESMA geração, versão aplicada e relógio do build observado,
na fila Root já existente. Não cria um serviço, não lê inventário/discovery e
não inicia trabalho no GET, na migração ou no startup. Está inativo para os
leitores públicos; não implica promoção de flags ou publicação na main/VM.

Fases duráveis: CAPTURE_QUEUES → CAPTURE_BATCHES → CAPTURE_LINKS → PREFIX →
WAIT_LANE → WINDOWS → DONE. Cada turno consome até8 identidades. Captura TODOS
os queues e decisões da source por pertencimento aplicado e paginação por ID,
com primeiras imagens preservadas antes da escrita normal do Root. Os vínculos
reversos são globais: segmento estrangeiro/aberto/zero bytes ainda pode provar
trabalho pendente para um queue pausado ou de wave não selecionada. A captura
continua até fechar os vínculos, sem pausar a operação inteira.

Reutiliza os journals tipados existentes com a geração privada do build:
contextos mínimos, datas de decisões, vínculos e prefixos de disponibilidade.
Não forja headers/selos de um relatório de conclusão para autorizar essa
reutilização. O controle próprio é o único que autoriza o resultado de idle.
Contagens congeladas conferem EOF das entradas; janelas observadas exigem
ordinais contíguos e o EOF do produtor pai antes do selo. Sem janelas, preserva
os sete zeros do original sem capturar históricos da source. DONE lê apenas
controle próprio/Root, sem depender dos históricos intermediários depois disso.

Falha de orçamento durante a primeira imagem aborta somente esse cálculo:
a aplicação operacional continua e não entrega números parciais como prontos.
Suspensão e rollback preservam o checkpoint. Versões desconhecidas não são
reescritas. Migração117 não refaz bootstrap nem cursores existentes; o recibo
recusa tabela/índice ausentes antes de DDL. GC50 acrescenta somente o controle
próprio, mantendo os contratos anteriores e os journals já conhecidos pelo GC.

Validação composta:95 casos distintos aprovados,0 skips/falhas pendentes nos
XMLs /tmp/raijin-flight-idle-builds-{initial,postgres-ready,guards-root-migration,
plans,root-ready,neighbors}.xml. Reutilizados os6 casos SQLite iniciais; os6
erros de conexão PG foram substituídos após iniciar o container LOCAL de testes
que estava parado. As2 falhas de admissão do ensaio Root foram substituídas
após preparar a cobertura geométrica pelo replay explícito já existente, sem
forjar certificados nem flexibilizar a recusa produtiva.63 casos da regressão
vizinha incluem2 novos testes de COW durante a captura reversa;61 verificam o
produtor observado e a previsão congelada existentes. Nenhum teste vivo.

Root real SQLite/PG preservou o resultado do SQL ORIGINAL após alterações de
disponibilidade, exclusão de decisão, mudança do segmento estrangeiro e fim
do intervalo selecionado. Migração/GC/readonly, ausência de entradas/janelas,
protocolo futuro, suspensão/rollback e cancelamento da admissão entre sources
foram cobertos. Cinco seeks naturais em históricos de20mil+20mil linhas usam
7/4/4/4/4 blocos, sem Seq Scan/Sort/linhas removidas por filtro. Isso NÃO é
medição integral de milhões ou teste físico na VM. Compilação/diff conferidos.
Capacidade hierárquica, coorte/admissão/retenção pública, HTTP/UX, comparação/
rollback, demais leitores e ensaios de escala/F4/F5 permanecem abertos.

### Consumidor do bordo — visita isolada e cancelamento real no cliente

Reprodutor Chromium no código anterior: fechar o modal enquanto a resposta está
pendente não impedia `renderFlightBoardModal` de reabri-lo. Apenas enviar abort
não era um fence: um transporte/cache que resolvesse depois continuava dono da
tela. O catch também convertia qualquer abort em uma mensagem de45s, mesmo
quando o prazo não era a causa. O RED está em `/tmp/raijin-flight-board-race-red.xml`.

`console-flight-board.js` concentra source/execução/projeto no coordenador já
existente. Um nonce por visita e o contexto de seleção/idioma invalidam
respostas antigas; fechar por botão/Escape/backdrop, trocar contexto ou fechar
antes do primeiro frame não reabre modal nem aplica a resposta anterior.
Requisições simultâneas da mesma visita compartilham uma Promise. Prazo45s
opcional no coordenador encerra a espera também quando o transporte ignora
AbortSignal; cancelamento comum não é apresentado como timeout. O prazo é da
leitura HTTP, não um cancelamento garantido de SQL já executando no servidor.

Renderers atuais continuam recebendo o DTO inteiro: lane, fases, previsões,
tooltips, títulos e truncamento existente. Relógio `generated_at` sozinho não
recria o DOM; fases/relógios reais e proveniência continuam na comparação.
Falha no refresh preserva o gráfico confirmado, com aviso local e backoff do
coordenador. Atualização manual recupera sem aguardar o backoff. Falha inicial
deixa de mostrar spinner indefinidamente. Não há novo polling, POST, mudança
de schema, flags ou consolidador.

Os renderers/closures antigos de fetch e seus decoradores foram removidos.
A inspeção confirmou que as reatribuições posteriores já os sobrescreviam:
não se afirma que a remoção eliminou duas consultas efetivas no fluxo ativo.
O ganho comprovado aqui é ownership/cancelamento/prazo/estabilidade da leitura;
os agregados e históricos do backend e a disponibilidade continuam pendentes,
assim como carga representativa e F4/F5. Este recorte não é autorização main/VM.

Validação:322 casos distintos aprovados,0 skips, em Chromium real, contratos
frontend, nove contratos operacionais e versionamento/cache dos módulos.
Artefatos `/tmp/raijin-flight-board-{consumer-final,final-neighbors,english,
assets-final}.xml`:307+10+1+4, descontadas as rodadas anteriores sobrepostas.
O ensaio adicional de assets no sandbox foi cancelado para diagnóstico após
bloqueio do TestClient, sem resultado terminal de aprovação; não entra na soma.
A execução final com IPC local permitido aprovou os quatro casos. Nenhuma
chamada cloud, alteração na VM/main ou ativação de leitor foi realizada.

Primeira correção desta auditoria: `console-pipeline-history.js` substitui a
cadeia de dois GETs por uma leitura compartilhada no coordenador existente
`RaijinPanelReads`. A mesma resposta monta tabela, recuperação e liberação
isolada, sem segunda consulta. Troca de source/projeto cancela e invalida
imediatamente a leitura, inclusive ao sair/voltar ao mesmo escopo; erro mantém
a última tabela do MESMO escopo com aviso e backoff. Respostas iguais preservam
o DOM. Nenhuma ação financeira é executada pelo carregamento. Isso corrige
duplicação/race no consumidor, mas não eliminava os agregados nem o lifecycle
no GET. Essa migração foi conectada posteriormente na revisão105 abaixo.

Validação deste recorte:252 casos distintos aprovados,0 skips —33 Chromium
(componente e coordenador real),210 contratos de frontend e9 contratos de
bordo/validação isolada. XMLs `prm-pipeline-history-browser.xml`,
`prm-pipeline-frontend-contract-final.xml` e `prm-pipeline-operational-contract.xml`
em `.worktrees/test-env/`. O resultado inicial de contrato estático que ainda
procurava o markup antigo foi corrigido para ler o novo componente e não é
contado como aprovação. Não é prova de escala, eliminação do agregado backend,
regressão integral ou aceite F5. Nenhuma alteração de schema/flag/VM/cloud.

Consumidor dos detalhes de observabilidade: `console-observability-details.js`
substitui os decoradores por uma leitura coordenada por indicador/tarefa. A mesma
resposta preenche evidências e links (a cache antiga podia amortecer a segunda
invocação de API; não se afirma que sempre havia duas consultas ao PostgreSQL).
Troca/fechamento cancela e invalida respostas anteriores, inclusive ao reabrir
o mesmo indicador. Falhas preservam a tabela confirmada; falha inicial deixa
de mostrar carregamento e permite Atualizar. Voltar/relatório da wave, mensagens,
recuperação, bytes, disco, truncamento e indicação de publicação são preservados.
Relógio `generated_at` legado sozinho não recria a tabela nem remove seu foco.
Não há polling adicional, POST, novo schema ou serviço neste recorte.

Validação:257 casos distintos aprovados (24 Chromium do consumidor,20 do
coordenador/roteamento,210 contratos estáticos e3 contratos da API), sem skips.
XMLs `prm-observability-details-consumer-complete.xml`,
`prm-observability-details-dto-final.xml` e
`prm-observability-details-api-contract.xml` em `.worktrees/test-env/`.
Não somar aos checkpoints anteriores. Naquele checkpoint apenas do consumidor,
seleção persistida/textos eram pendentes; as seções seguintes registram a
integração backend posterior. Não houve promoção para main nem ação na VM.

### Detalhes públicos de observabilidade — leitor opt-in independente

`observability-details`, scope0, conecta os nove indicadores aos detalhes sem
reabrir histórico/inventário na requisição. As seis categorias históricas usam
o índice esparso mantido pelo mesmo Root; uma página busca até100 entradas por
padrão (limite500), com keyset data/ID e cursor por categoria/namespace/geração.
As consultas originais ficam limitadas aos IDs dessa página, com nomes atuais,
chave de objeto e prévias de erro/mensagem de2048 caracteres. Exclusão ou mudança
de pertencimento durante a leitura produz503, nunca uma página encurtada em
silêncio. Falhas24h incluem eventos recuperados, arquivados e sem wave/source,
preservando os predicados anteriores e a distinção entre source explícita do
evento e owner inferido para consolidação.

Prazos/expiração leem o pai publicado por PK, limitado a128KiB, com sua data e
estado de publicação. Preservam o teto anterior de20 riscos por categoria; não
afirmam catálogo de riscos integral. O GET não chama `observability()` caso a
flag do pai esteja OFF. Disco continua sinal local atual, sem chamada cloud.
Métricas/estados são do ponto aplicado; nomes/textos são metadados operacionais
atuais. O envelope declara essa composição, geração/revisão e defasagem.
Uma sessão HTTP PostgreSQL nova usa REPEATABLE READ/READ ONLY para página,
heads e metadados, sem outra conexão e sem bloquear publicações do Root.
Com a flag OFF, apenas a sondagem interna é encerrada e a transação legada é
preservada. Transações herdadas nunca são reiniciadas; se sua revisão mudar
durante a leitura, a resposta é503 em vez de misturar versões como AVAILABLE.

Textos longos têm acesso explícito a trechos de até8192 caracteres, por PK,
em `/api/observability/text/{tasks|events}/{id}`. Reutilizam o componente de
chunks operacionais de relatórios; nenhum `length(Text)` ou ORM completo.
O offset máximo é2**31−2 e a consulta tem um caractere de lookahead. Isso limita
o transporte, não promete custo físico constante de substring TOAST em offsets
altos. Cada trecho informa `CURRENT_OPERATIONAL_TEXT`/`CURRENT_CHUNK_ONLY`:
não é concatenação imutável; o CSV nativo continua sendo a opção de snapshot.
Detalhes de tarefa mantêm links antigos e passam a ter prévia + acesso ao erro
completo, inclusive quando abertos pelas operações ativas.

A interface usa o mesmo coordenador para tabela, tarefa e texto, sem nova
consulta para inserir links. Anterior/próxima, retorno da tarefa à mesma página,
retorno dos trechos, cancelamento por contexto/visita, escape de conteúdo e
retry explícito estão integrados. Respostas inválidas não substituem dados
confirmados. Primeira página continua acessível após falha/cursor de geração
expirada. Não há polling adicional, POST automático ou URL livre para texto.

Promoção é independente da flag do painel pai e exige cobertura ALL completa,
fatos/pertencimento/índice prontos, baseline SHADOW, captura estável e recuperação
de eventos concluída. A comparação administrativa usa originais em transação
REPEATABLE READ/READ ONLY no PostgreSQL: percorre TODAS as páginas das seis
seleções, compara contadores/tempos/IDs e lookahead (não apenas um prefixo).
Riscos têm referência independente de campos numéricos/metadados fixos, no
relógio do pai, sem carregar Event.message/Task.error do painel legado inteiro.
Orçamentos:30s,16MiB lógicos, statement_timeout3s, lock_timeout500ms e sem
paralelismo por gather. Exceder limite/divergência NÃO aprova nem ativa fallback.
São limites de admissão; escala real ainda precisa comprovar que a referência
cabe neles. Não ampliar orçamento de produção sem decisão/janela apropriada.

A comparação não segura a trava do Root. Só a gravação final, com orçamento
de2s e timeout por statement2s, toma a trava não bloqueante e verifica a mesma
geração/revisão sem novo scan. Mudança concorrente invalida a prova. Aprovação
e flag são atômicas no journal existente, com prova vinculada à geração. Uma
nova geração não herda prova antiga; ausência/incompatibilidade responde503.
Rollback desliga somente essa família, preservando outras flags e dados.
Administração participa da barreira de manutenção; GETs exigem VIEWER e não
escrevem projeções. Flags OFF por padrão, sem migração ou consolidador novos.

Comandos de referência, para uma futura janela autorizada (NÃO executados na VM):

```sh
PYTHONPATH=/app python3 scripts/console-read-models.py validate-panel --panel observability-details --scope-id 0 --confirm
PYTHONPATH=/app python3 scripts/console-read-models.py promote-panel --panel observability-details --scope-id 0 --confirm
PYTHONPATH=/app python3 scripts/console-read-models.py demote-panel --panel observability-details --scope-id 0 --confirm
```

Fechamento local:358 casos distintos aprovados/0 skips, descontadas as
sobreposições:21 do leitor público/gates/HTTP/CLI,20 do componente compartilhado
de textos,31 Chromium de evidências,21 do coordenador/operações ativas,210
contratos frontend,6 operacionais legados e49 da vizinhança (19 observabilidade,
30 navegação Root). XMLs
`prm-observability-details-{public-final,text-fences-final,owner-fence,cli-final,snapshot-final,pg-snapshot-final,pages-browser-final,frontend-final,operational,neighbor-final}.xml`.
`text-fences-final` repete4 casos públicos e `owner-fence` repete1; o recorte
operacional repete2 contratos frontend; `snapshot-final` repete4 casos e
`pg-snapshot-final` revalida o mesmo caso PG na versão final de isolamento/OFF.
Não somar as rodadas iniciais ou os
complementos sobrepostos. Cobertos PostgreSQL READ ONLY, Unicode integral em
chunks, reference/lookahead além da primeira página, metadado ausente/movido,
formato/geração/prova incompatíveis, orçamento, manutenção, versão concorrente,
autenticação/RBAC/no-store/headers e preservação da flag do pai no rollback.
PG confirma snapshot HTTP coerente enquanto outro writer publica, READ ONLY e
retorno ao comportamento READ COMMITTED do legado OFF. A vizinhança revalida
os seeks com20mil entradas invisíveis/20mil retries futuros. Não é regressão
integral, ensaio representativo de milhões ou aceite F4/F5. Nenhum teste vivo
permanece neste fechamento; quatro avisos FastAPI preexistentes.

### Objetos históricos — páginas exatas do mesmo arquivo preservado

`GET /api/waves/{id}/objects` mantém os quatro campos existentes (`items`,
`total`, `limit`, `offset`), a ordem do manifesto salvo e os valores JSON
completos de cada item. Para uma wave arquivada cujo relatório já foi promovido,
o adapter `console_archive_objects` consulta ordinais no índice Root existente;
`offset` é uma posição indexada, não um SQL OFFSET. Não lê `objects_json` inteiro,
não desserializa a coleção inteira e não consulta inventário/tarefas atuais.
Não foi criada família, tabela, consolidador ou migração adicional.

O filho usa o gate existente de comparação integral do relatório arquivado e
valida o pai publicado/atestado limitado a2MB. Esse pai é uma prévia persistida,
não o relatório histórico original. Conferir só seus metadados não bastaria:
um índice recém-pronto não pode ser servido sob um pai CURRENT antigo. O DTO
retornado não recebe essa prévia nem perde campos. Chaves Unicode/escapes,
membros JSON repetidos (último vence, como no stdlib) e extensões aninhadas
permanecem completas, sem trocar os valores por previews.

Seleção de até1000 itens em blocos de50, fragmentos de8192 caracteres, envelope
físico de1MB e prazo de2s com statement_timeout remanescente no PG. Excesso ou
incompatibilidade falha explicitamente com503; não trunca, recalcula, inicia
trabalho ou volta ao corpo original. Reduzir `limit` ou usar o download preservado
continua possível. Uma sessão PG nova estabelece REPEATABLE READ/READ ONLY antes
da consulta de flag; OFF/live libera somente a transação própria e preserva o
legado. Transação herdada incompatível é recusada, nunca reiniciada. Dentro de
um snapshot, publicação concorrente não mistura gerações/pontos. O privado e a
referência original ignoram esse adapter; rollback explícito do relatório vence
uma política herdada. Autenticação/RBAC/cache-control continuam os existentes.

Fechamento local:39 casos distintos aprovados/0 skips,23 do fluxo histórico e16
de regressão de seleção de colunas/recuperação. Artefatos locais
`prm-archive-objects-full.xml`, `prm-archive-objects-parent-final.xml` e
`prm-archive-objects-neighbors-final.xml`. Os13 casos de página/índice/privado
inalterados do primeiro artefato foram reutilizados; os10 consumidores afetados
pela conferência do pai foram reexecutados no segundo. O caso público foi
renomeado, não é caso adicional. Os dois casos de pai/índice ausente foram
fortalecidos e reexecutados no terceiro (sobreposição dos23, não soma). O primeiro
ensaio SQLite falhou por proibir também o pequeno descritor já obrigatório do
ledger; a guarda corrigida exige substr limitado e continua proibindo os corpos
originais. HTTP PG confirma401/VIEWER200/404/no-store e promoção real passa pela
comparação independente existente. EXPLAIN natural com20mil nós de outro pai
confirma seek, até3 linhas/menos de30 blocos e nenhum filtro residual. Não é
benchmark representativo de milhões, regressão integral nem aceite F4/F5.

Nenhum teste vivo neste fechamento. Objetos correntes e o caminho histórico
OFF permanecem pendentes como leitores legados explícitos; essa entrega não os
declara promovidos/limitados. Flags não foram ativadas e main/VM/cloud não foram
alteradas. As proteções sistêmicas adicionais solicitadas para discovery são
outra entrega, ainda em implementação.

### Snapshots históricos — seleção explícita de colunas no legado

Durante o diagnóstico de memória foi identificada uma leitura desnecessária:
`list_waves` carregava a entidade `WaveRecoverySnapshot` inteira só para usar
`report_json`. Isso também trazia `objects_json` e `manifest_csv`, potencialmente
com milhões de linhas, para cada wave histórica. O mesmo padrão existia no
relatório, na guarda de exclusão e nas rotas de objetos/manifesto. Não houve
captura da pilha do processo de produção: esse defeito concreto não é prova da
causa única dos29,6GiB de RSS relatados pelo operador.

Os seis consumidores (lista por source, lista por projeto, relatório, guarda
de exclusão, objetos e manifesto) agora usam projeções explícitas somente dos
campos consumidos. O guard continua negando exclusão com409. Relatório, datas,
totais, estado SUPERSEDED e arquivos completos permanecem iguais, inclusive
manifesto salvo vazio. Nenhum snapshot é apagado, truncado ou regravado; não há
DDL, novo produtor, flag ativada nem mudança nos leitores promovidos.

Validação local:26 casos distintos aprovados,0 skips:14 novos e12 da vizinhança,
sem somar aos checkpoints anteriores. Os novos casos usam SQLite/PostgreSQL,
identidade ORM vazia e guardam a projeção SQL antes da leitura. No PG, os seis
caminhos de leitura/recusa executam em transação READ ONLY. Dados de outra source
não entram na lista e todos os bytes dos três arquivos salvos são conferidos
após a leitura. A vizinhança cobre composição privada/promovida sem corpos
originais, comparação do relatório de recuperação real, reassimilação normal/
normalizada, totais AWS/OCI e drenagem global no projeto. Artefatos locais:
`prm-snapshot-projection.xml` e `prm-snapshot-projection-neighbors.xml`.
`prm-snapshot-projection-red.xml` registra a falha reproduzida antes do patch,
não uma aprovação. Quatro avisos FastAPI preexistentes, nenhum teste vivo.

Esta alteração NÃO torna limitado o corpo do relatório legado, a desserialização
integral de objetos históricos, o manifesto síncrono ou os agregados originais
das listas. Permanecem na auditoria; os caminhos publicados próprios continuam
sem fallback. Não é benchmark representativo, aceite F4/F5, promoção main ou
intervenção na VM. Publicação desta refatoração restrita à feature.

### Convergência com main23 — schema108, fluxo local fechado

A integração main → feature incorpora `b0afce9` (discovery pontual por chaves
S3) e `d125027` (controles da atualização). Não promove a refatoração para
main, não altera a VM e não permite chamadas cloud nos testes.

Há dois recibos23 conhecidos e diferentes: o publicado na main instala os
rascunhos/checkpoints/reservas do import pontual; o privado da feature instala
a fundação do inventário persistido. Nenhum pode ser renomeado ou receber o
checksum do outro. O preflight reconhece somente essas linhagens conhecidas;
main23 requer seu recibo22 canônico, não uma mistura com o antigo feature22.
Os recibos anteriores permanecem imutáveis. Para main23, a fundação persistida
faltante é instalada antes do passo24; para a feature107, o passo108 instala
as três tabelas vazias do import. Ambas convergem no108, sem ativar captura,
bootstrap, leitores ou exportações.

O preflight do import é somente de catálogo: família completa, colunas/tipos,
nullabilidade, ordem da PK, índices completos não únicos e constraint de
idempotência. Família parcial, índice ausente/parcial/indevidamente único ou
histórico incompatível são recusados antes das alterações. Um recibo main23
ou108 exige a família completa, mesmo se todas as suas tabelas desaparecerem;
não há reparo silencioso. O passo108 usa lock500ms/statement3s no PostgreSQL.
Rascunhos em andamento, itens, reservas, waves e objetos não são enumerados nem
reescritos pela convergência. Os fixtures `main23-{sqlite,postgresql}.sql`
foram congelados a partir da DDL real de `b0afce9`, com hashes verificados,
complementando os fixtures main21/main22, não o ORM atual fingindo ser main23.

As inclusões pontuais são mudanças ordinárias de `objects`, capturadas pela
outbox e aplicadas pelo mesmo Root. Não criam outro consolidador nem significam
um novo discovery COMPLETO do bucket: o denominador congelado do último
completo permanece; o inventário vivo separado recebe os objetos novos.
Cancelar libera o rascunho/reservas, não apaga os metadados ou sua captura.
Não há configuração, restore ou transferência implícitos.

Validação:590 casos distintos aprovados,0 skips, sem somar rodadas sobrepostas:
218 de migrações/import/HTTP/prontidão/launcher,107 da regressão de captura,
sessões, exportador e configurações de waves,265 Chromium/contratos frontend.
Artefatos em `.worktrees/test-env/`: `prm-main23-integration-backend.xml`,
`prm-main23-integration-backend-remaining.xml`,
`prm-main23-neighbor-regression.xml`, `prm-main23-integration-browser.xml`,
`prm-main23-receipted-loss.xml` e `prm-main23-root-capture.xml`.
O primeiro backend foi interrompido após duas falhas conhecidas; seus62 casos
nomeados aprovados foram reutilizados e os156 falhos/pendentes executados na
retomada, todos aprovados. Um testcase sem nome da interrupção não é aprovação.
As duas expectativas antigas ignoravam o replay de metadados de source já
previsto na migração105; foram corrigidas mantendo preservação de flags,
recibos/domínio e proibição de varredura do inventário. Os dois casos privados
de107→108 foram fortalecidos/reaprovados para recusar a perda integral da
família já receitada, sem alterar recibos nem recriar tabelas; são sobreposição,
não dois casos adicionais. Os quatro casos de captura também estão na regressão
de107 casos, agora verificando reservas presentes e removidas no cancelamento.
Os16 testes iniciais em `prm-main23-convergence.xml` são subconjunto, não soma.
Nenhum teste vivo neste fechamento. Não é regressão integral, prova em milhões,
diagnóstico do consumo de memória da VM, aceite F4/F5 ou liberação de produção.

### Sessões administrativas — schema107 e leitor independente

O Root já responsável pelas janelas de autenticação mantém quatro categorias
anônimas no índice esparso existente: todas por emissão, ativas por emissão,
ativas por última atividade e histórico por emissão. IDs desempatam datas
iguais. Relógios de expiração, revogação, heartbeat e exclusão compensam as
mesmas células, sem um segundo consolidador. Não há tabela nova nem cópia de
usuário, nome, token, hash CSRF ou motivo de revogação para a projeção. Um índice
de pendências por tenant/estado/tipo/ID limita as provas de prontidão, mesmo
com muitos reparos de sessão concluídos ou de outras famílias pendentes.
A identidade da sessão é a chave operacional anônima de navegação, não uma
credencial nem uma autorização.

Migração107 instala esse índice derivado e solicita replay paginado dos metadados de `console_sessions`
nos dois namespaces em captura. Não enumera sessões/inventários no startup,
não altera recibos anteriores nem ativa leitores. Um reparo de sessão usa os
jobs/retries existentes, com guarda própria para não bloquear observabilidade.
A prontidão de evidências usa quatro ranges disjuntos limitados a1 linha, não
um NOT IN que percorra reparos de sessão; tipos pendentes desconhecidos continuam
bloqueando. DDL PostgreSQL usa lock500ms/statement3s; recibo107 com índice ausente
ou incompatível recusa startup, sem recriar silenciosamente a estrutura.
A cobertura incompleta recusa a leitura, sem inscrever trabalho no GET.

O opt-in global `console-sessions`, escopo0, tem prova administrativa por geração
(`cs1:`), independente de `console-security` e de `observability-details`.
Comparação original percorre PKs em páginas de100, somente seis campos
anônimos. Confere as quatro categorias para TODO o intervalo de IDs, inclusive
lacunas e cauda de sessões já excluídas, e os três contadores persistidos.
Não basta conferir os IDs que ainda existem. Orçamento30s/16MiB, statements3s,
lock500ms, READ ONLY; varredura não segura o lock do Root. Gravação final curta
recusa mudança de geração/versão/pendência antes de salvar prova e flag.
Recuar só a família não desativa outros leitores nem muda autenticação.

HTTP ON só lê índices, células pequenas e PKs de até100 sessões/usuários. Sessões
frescas PostgreSQL usam REPEATABLE READ/READ ONLY; transações herdadas nunca são
revertidas pelo probe da flag e têm fence final de versão. Nome/papel/motivo
continuam metadados operacionais atuais, não exportação histórica imutável.
Os contadores e a ordem referem-se ao ponto aplicado pelo Root, com idade e
estado explícitos; não podem validar login, permissões, CSRF ou revogação.

`limit` explícito devolve envelope `items/total/page_size/next_cursor/has_more`
nas duas listas; cursores rejeitam troca de categoria/namespace/geração ou de
legado↔persistido. Histórico mantém os dez números de página de até5 itens,
seu total/truncamento anteriores e só avança até45 memberships indexadas, não
usa COUNT/OFFSET do histórico. O modal mostra20 sessões e o card usa `total`,
não o tamanho da página. Administração usa5. Ambos reutilizam o coordenador
de leituras, cancelamento, descarte de respostas antigas e backoff existentes;
paginar não recarrega usuários/auditoria/rede/atualização. Não há poller novo.
Preparação/erro não viram zero fictício; dados anteriores são preservados no
mesmo contexto. Novos controles/mensagens têm catálogos pt-BR/en-US.

Compatibilidade explícita: com a família OFF, chamadas antigas sem `limit`
mantêm arrays completos; o adaptador paginado da nova UI usa a referência
original com COUNT e seek, nunca como fallback silencioso de ON. Em ON, uma
chamada antiga sem `limit` recebe array COMPLETO até100 itens; se exceder esse
limite responde409 pedindo paginação. Não promete compatibilidade ilimitada,
não devolve prefixo incompleto como sucesso. Confirmar migração de eventuais
clientes externos antes da promoção; esse gate não foi aceito na VM.

Somente em ambiente isolado e administrativamente admitido, com cobertura
reconstruída e convergente:

```sh
PYTHONPATH=/app python3 scripts/console-read-models.py validate-panel --panel console-sessions --scope-id 0 --confirm
PYTHONPATH=/app python3 scripts/console-read-models.py promote-panel --panel console-sessions --scope-id 0 --confirm
PYTHONPATH=/app python3 scripts/console-read-models.py demote-panel --panel console-sessions --scope-id 0 --confirm
```

Flags permanecem OFF por padrão. Validação local:407 casos distintos aprovados,
sem contar sobreposições:74 da fundação/clocks/segurança/vizinhança original,
21 do leitor/gate público,10 de integração HTTP/PG/CLI,29 Chromium (oito de
sessões e21 do coordenador),210 contratos frontend,60 da regressão Auth/evidências
e três novos de índice/upgrade. XMLs em `.worktrees/test-env/`:
`prm-session-navigation-final.xml`, `prm-sessions-reader-backend-final.xml`,
`prm-sessions-ui-closed.xml`, `prm-sessions-integration.xml`,
`prm-sessions-neighbor-final.xml`, `prm-sessions-final-index.xml` e
`prm-sessions-pending-plan-final.xml` e `prm-sessions-last-order-regression.xml`.
A suíte `final-index` foi interrompida
deliberadamente após detectar um plano sequencial, para diagnosticar sem
aguardar todos os casos; seus26 casos aprovados são reutilizados, não somados.
O caso de plano foi corrigido/aprovado no XML isolado, com20mil reparos de
sessão concluídos e20mil de outra família pendentes, sem Seq Scan/linhas
descartadas e sem hints/configuração forçada do otimizador. Uma falha anterior
de fixture duplicada e uma de catálogo pt-BR estão substituídas pelos testes
corrigidos, não são aprovações. Os cinco contratos finais de leitura/HTTP/reparo,
após a ordenação do índice, foram novamente aprovados em `last-order-regression`,
sem somá-los. Um testcase sem nome gerado pelo pytest na interrupção não é
contado como aprovação. Nenhum teste vivo neste fechamento. Não é regressão
integral, referência em milhões,
interferência de produção ou aceite F4/F5; nenhuma main/VM/flag alterada.

### Seleção de evidências de observabilidade — schema106

`console_observability_navigation` mantém um índice esparso das seis categorias
históricas: última tarefa com falha, retomadas, falhas repetidas, checkpoints
multipart, objetos sem progresso e falhas nas últimas24h. Não copia mensagens,
erros, chaves de objeto nem JSONs extensos. Os predicados distintos do legado
são preservados (inclusive retry de wave concluída, multipart vazio não nulo e
eventos recuperados/sem source). Troca/exclusão da última tarefa e os relógios
de evento substituem ou retiram suas participações, não incrementam contagens.

O mesmo Root observa os packets aplicados e possui os journals de replay,
visibilidade e reparo. Bootstrap percorre o ledger compacto por chave, com
checkpoint transacional e até o orçamento restante de entidades. Não enumera
originais, abre serviço adicional nem usa páginas de100 como uma única unidade
de crédito. Recebe turno reservado distinto do turno financeiro; demais
publicações continuam progredindo. Esse replay pode exigir uma passagem pelo
ledger de milhões de objetos: o custo de escala ainda precisa ser medido em F4,
não é eliminado nem transferido ao GET.

Arquivar/desarquivar source reclassifica somente o índice esparso em páginas,
por source/categoria/ID. A visibilidade faz parte do índice de leitura ANTES
do LIMIT; não há filtro tardio que percorra histórico arquivado. Eventos
mantêm a regra anterior de incluir sources arquivadas. A seleção privada recusa
cobertura parcial/reclassificação pendente, sem bloquear leitores antigos.
Falha privada guarda os IDs exatos (incluindo tombstones de exclusão), com
backoff durável e erro categorizado. Um replay de IDs existentes não substituiria
essa recuperação, pois perderia exclusões e mudanças atrás do cursor.

`select_page` é adaptador PRIVADO: keyset por data/ID, fluxo separado para datas
nulas, cursor vinculado à categoria/namespace/geração, no máximo500 entradas,
sem COUNT/OFFSET lógico, join de histórico, texto ou inscrição de trabalho.
Exige cobertura ALL, baseline, fatos, pertencimento e índice completos. O
consumidor opt-in, comparação e textos estão descritos na seção anterior;
esta evidência do índice privado, isoladamente, não autoriza ativação da flag.
CSV imutável permanece no exportador nativo.

Migração106 cria apenas as duas tabelas derivadas vazias e traduz checkpoints
conhecidos de GC V43→V44, preservando DONE/desconhecidos e recibos anteriores.
Não ativa readers, capture, replay, storage ou VM. Preflight valida colunas,
tipos, PKs e índices; uma família parcial/incompatível ou ausente com recibo106
é recusada antes de reparos silenciosos. Manifesto e revisão estão alinhados.
Diagnóstico administrativo mostra amostra limitada dos jobs e prontidão.

Validação local:79 casos distintos aprovados/0 skips na suíte central (30 do
índice e49 da base/integração Root), em
`prm-observability-navigation-complete-final.xml`. Complementos de preflight,
planos, cursores, cohort ALL, guarda de cobertura incompleta, heads v105 sem
`attempts` e turno reservado estão em
`prm-observability-navigation-{schema-final,page-guards-final,legacy-guards-final,scheduling-final}.xml`;
são subconjuntos, não somar. Os testes PostgreSQL READ ONLY usam20mil entradas
invisíveis e20mil jobs com retry futuro, sem forçar o planner: índices de página
e due comprovados, retorno limitado e sem filtro tardio crescente. Não é carga
representativa nem limite físico/aceite F4/F5.

O complemento de upgrade/checksums/GC aprovou17 casos/0 skips, em
`prm-observability-navigation-upgrade.xml`; cobre outras famílias de testes,
não as repetições acima. A regressão ampliada da fundação28a4260 concluiu com
316 aprovados/0 skips em `prm-observability-navigation-root-regression.xml`
(Root/base/integração, painéis, GC e reconstrução). Esse processo já estava
carregado antes da integração HTTP posterior; comprova a fundação, não a nova
versão completa. A regressão atual de observabilidade/índice é separada.
Quatro avisos FastAPI preexistentes. XMLs em `.worktrees/test-env/`; apenas a
branch de desenvolvimento é publicada, sem main/VM/cloud nem segundo plano.

### Insumos numéricos de histórico de pipelines — privados, schema104

`console_pipeline_statistics` acrescenta insumos ao MESMO Root, não um serviço
ou consolidador novo. A captura limitada de waves registra protocolo1,
`pipeline_run_id` e o indicador de conclusão. A substituição transacional
subtrai a contribuição anterior e adiciona a atual em uma célula privada exata
`global/0/pipeline-waves:<id>`. Trocar execução, reabrir, concluir ou excluir
uma wave compensa a célula, sem somar objetos nem percorrer waves da execução.
COMPLETED/VERIFIED/TRANSFERRED contam como concluídas; SUPERSEDED permanece
no total HISTÓRICO do pipeline, sem alterar sua exclusão do acompanhamento.

O job interno `pipeline-wave` publica um ponto de até2KiB por unidade já
orçada da fila Root. Seleciona o pacote aplicado por PK e faz dois seeks com
LIMIT1 nos índices existentes de timestamps: menor `restore_requested_at`
e maior `transferred_at` dos objetos da wave, incluindo revisões antigas,
exatamente como o histórico legado. Não usa máximo histórico da source,
intervalos da lane ou previsão de serviço como substituto. Excluir/mover
objetos corrige os extremos; retirar a wave do pipeline/excluí-la retira seu
ponto. Ausência de cobertura/corrupção é desconhecido/indisponível, não zero.
Contagens só são acessíveis em um builder admitido, com baseline/recibo de
replay e sem alterações de waves aguardando aplicação. Metadado inválido gera
um sinal desconhecido compensável por source, bloqueando suas contagens até a
correção: excluir uma contribuição inválida nunca pode fabricar pipeline vazio.
O acesso faz dois PKs exatos (sinal desconhecido e totais), não enumera as
dimensões globais nem percorre as waves da execução.

Essa família é INTERNA: não pertence a READERS, não pode ser promovida pelo
CLI de leitores e não muda `/pipeline-history`. Seus jobs são separados dos
relatórios existentes: falha preserva o último ponto, recebe backoff e não
bloqueia a publicação do relatório da wave. O ponto usa os snapshots,
metadados de geração e limpeza limitada já existentes; nenhuma tabela nova.
Validação entre gerações agora reconhece todos os builders internos por wave,
inclusive source-report/monitor que antes eram rejeitados como desconhecidos.
Isso não dispensa futura comparação independente contra o inventário original.

A revisão104 pede replay de metadados de waves e reinicia somente o cursor
de publicação de waves, nos dois namespaces com captura ATIVA. Não enumera
waves/objetos no startup, não altera flags/controles, não reenfileira inventário
nem inicializa serviços/quotas. A segunda execução é idempotente. O recibo103
dos CSVs permanece intacto. Manifesto de release declara104 para schema e
required_revision (estava em101 antes deste recorte), sem mudar os demais
contratos ou o modo EXPAND_ONLY. Continua exclusivo da feature.

Esse checkpoint104 era somente a fundação privada. O consumidor opt-in e seu
gate foram conectados na revisão105, descrita abaixo. Demais linhas da
auditoria, compatibilidade não paginada, escala/interferência e F5 continuam
abertas; nenhuma dessas revisões foi promovida à main ou aplicada à VM.

Validação local deste recorte:248 casos distintos aprovados,0 skips, contando
38 de insumos na versão final,38 adicionais de validação entre gerações,
90 CSV/prontidão,81 migrações e1 regressão do relatório por wave. Sobreposições
dos XMLs foram descontadas por nome completo do caso; não somar às rodadas
anteriores. SQLite e PostgreSQL real isolado cobrem103→104, repetição sem
reiniciar cursor já avançado, controles/flags intactos e recibo103 preservado.
O PostgreSQL executou os dois seeks em transação somente leitura; planos
EXPLAIN ANALYZE/BUFFERS com20mil fatos sintéticos usaram os índices
`ix_console_facts_wave_requested_at` e `ix_console_facts_wave_completed_at`,
retornando1 linha com7/4 blocos compartilhados, respectivamente. É prova
dessas consultas, NÃO escala/interferência da plataforma inteira.

Evidências em `.worktrees/test-env/`: `prm-pipeline-inputs-final.xml`,
`prm-pipeline-inputs-validation-final.xml`, `prm-pipeline-input-plans-final.xml`,
`prm-pipeline-native-update-regression.xml`, `prm-pipeline-migrations-second.xml`
e `prm-pipeline-wave-regression.xml`. Rodadas iniciais com falha de fixture ou
manifesto antigo não foram contadas. A rodada de smoke anterior às alterações
nos jobs foi interrompida por não representar mais a versão corrente, não
por timeout; o caso passou na regressão final específica. Permanecem quatro
avisos FastAPI preexistentes, sem falhas ou skips nas suítes concluídas.

### Histórico de pipelines ponta a ponta — opt-in por source, schema105

`console_pipeline_history` publica no mesmo Root pontos `ui/pipeline-run`
de até2KiB e um cabeçalho `ui/pipeline-history` por source. O índice derivado
`console_pipeline_wave_edges` guarda pertencimento e tempos do último ponto
de wave confirmado. Contadores compensáveis de pertencimento publicado e
guardas de alterações cobrem execução anterior e nova. Ponto, índice,
compensação e confirmação da wave são atômicos; uma falha conserva o pai
anterior e recebe a recuperação/backoff da fila existente, não outro serviço.

Pais já completos podem avançar durante tráfego contínuo de waves irmãs a
partir do MESMO conjunto publicado: contagens e extremos nunca misturam
conjuntos aplicados/publicados distintos. Enquanto houver inputs pendentes,
o GET é identificado como STALE. Sem primeira cobertura completa, responde503
com Retry-After, não contagens zero inventadas. A inclusão de uma nova mudança
não acorda repetidamente o pai antes dos seus filhos. Uma assinatura limitada
dos metadados faz alterações de parâmetros/estado publicarem a dica dirigida
mesmo quando as contagens e os tempos não mudaram.

A console consulta `?limit=20` e cursor opaco vinculado à source, ordenado por
`created_at DESC,id DESC`. Preserva parâmetros, tempos, reassimilação, vínculo
de recuperação, validação isolada e botão de bordo. Navegação/falhas mantêm a
última página confirmada; troca de source/projeto cancela e invalida respostas
anteriores. Publicação dirigida atualiza só esse histórico e invalida só suas
páginas em cache. Não inicia cálculo, backfill ou chamada cloud pelo navegador.

A seleção primeiro busca até21 chaves no índice composto por source/data/ID
e só então carrega os metadados por PK. Bounds iguais de source preservam a
chave líder na ordenação do PostgreSQL: a forma com igualdade simples levou
o planner a escolher o índice só de data e filtrar outras sources depois.
Primeira página e cursor são ensaiados sem hints nem alteração das opções do
planner. Isso não substitui F4 para todas as distribuições/cargas reais.

GET promovido consulta metadados pequenos indexados e pontos publicados, sem
objetos, fila de transferência, células, edges, agregados ou writes. Falta,
oversize, corrupção ou geração divergente resultam em503 sem fallback. O
controller atualiza o lifecycle de execuções manuais; agendadas continuam com
seu dono operacional existente. NEEDS_ATTENTION não é implicitamente liberado
por leitura nem por uma execução vazia. Comandos de recuperação/liberação
continuam validando o estado real e as confirmações existentes.

O gate administrativo compara todas as páginas/execuções com COUNT/DISTINCT,
MIN e MAX do inventário original em transação consistente, com prazo30s,
statement_timeout3s/lock_timeout500ms no PostgreSQL. Não basta comparar o pai
com seus próprios filhos. Divergência impede promoção; rollback da flag é
explícito. Somente para ambiente isolado já preparado, usando o CLI existente:

```sh
python3 scripts/console-read-models.py validate-panel --panel pipeline-history --scope-id SOURCE_ID
python3 scripts/console-read-models.py promote-panel --panel pipeline-history --scope-id SOURCE_ID
python3 scripts/console-read-models.py demote-panel --panel pipeline-history --scope-id SOURCE_ID
```

Esses comandos não foram executados na VM. A revisão105 instala a tabela vazia
e índices, pede replay limitado de sources/waves/execuções, traduz apenas checkpoints GC
V42 conhecidos paraV43 e reabre provas da política1 ativa. Recibos concluídos,
políticas desconhecidas, dados operacionais e flags de leitura são preservados.
A política2 inclui execuções ausentes em ambos os namespaces na comparação,
evitando aceite baseado apenas nas chaves que chegaram a ser publicadas.
O replay de sources também publica cabeçalhos vazios: uma source sem execuções
não pode depender de um evento de pipeline inexistente para sair de preparação.

Validação local da integração105: **595 casos distintos aprovados**, deduplicados
por módulo/nome, sem opt-outs pendentes:60 backend de pipeline/Root,176 limpeza,
65 configurações/HTTP/bordo,15 migrações,33 prontidão e246 frontend (36 Chromium
e210 contratos estáticos). Não somar aos checkpoints anteriores. O caso PG de
prontidão inicialmente opt-out foi executado separadamente e aprovado. Resultados
válidos foram reutilizados para código não afetado; navegação/índices/notificações
e upgrade de históricos vazios foram reexecutados após os ajustes finais.

PostgreSQL real confirma GET somente leitura sem inventário/agregados e
pg_notify da source/projeto corretos após edição somente de parâmetros.
EXPLAIN ANALYZE com20mil edges e20mil execuções distribuídas entre sources
confirma os dois seeks de uma linha e primeira página/cursor pelo índice
composto, com no máximo21 chaves/detalhes e sem Seq Scan. Teste com mudanças
contínuas em waves irmãs confirma avanço do pai STALE sem exceder o lote10 do
Root; falha injetada conserva/recupera compensações sem duplicar pertencimento.
São evidências dessas consultas/fluxos, não escala/interferência integral.

XMLs em `.worktrees/test-env/`, prefixo `prm-pipeline-history-`:
`backend-complete`, `browser-contract-complete`, `cleanup-complete`,
`upgrade-final`, `indexed-reader-complete`, `operational-neighbors`,
`index-range-final`, `empty-upgrade-final`, `readiness-final` e
`readiness-pg-final`. Tentativas iniciais com falha de teste/índice/upgrade não
foram contadas como aprovação. O ensaio do índice detectou e corrigiu o plano
inadequado da navegação; a regressão de upgrade detectou e corrigiu a tentativa
de criar índice de domínio em schemas mínimos sem a tabela correspondente.
Avisos FastAPI/httpx de depreciação são preexistentes. Não houve VM/cloud.

Limites ainda abertos: o contrato compatível sem `limit` devolve lista completa
e não é prova de trabalho/memória limitados para clientes antigos; a console
não o utiliza. OFF ainda agrega a referência original. Não houve promoção
global, ensaio de interferência representativo nem aceite F4/F5. O segundo
plano de automação executiva permanece não iniciado.

O quantum inicial é 200 entidades/unidade, compartilhadas entre
outbox e pertencimento de inventário, teto administrativo
1000, orçamento de preparação 2s (máximo 30s), uma transação consolidadora via
advisory lock, `statement_timeout=3s` e `lock_timeout=500ms`. O orçamento de 2s
**não é um deadline da transação inteira**: publicação/flush ainda precisam
concluir atomicamente e têm limites por instrução. Medir fan-out por lote antes
de ativação em inventário real. Não há promessa de p95 de produção nesta etapa.

Orçamentos configuráveis no ambiente do controller, lidos no início da thread:

| Variável | Padrão | Limite aceito |
| --- | --- | --- |
| `RAIJIN_CONSOLE_READ_BATCH_SIZE` | 200 entidades | Quantum inicial, inteiro de 1 a 1000 |
| `RAIJIN_CONSOLE_READ_MAX_BATCH_SIZE` | 1000 entidades | Teto adaptativo, entre o quantum inicial e 1000; igual ao inicial impede crescimento |
| `RAIJIN_CONSOLE_READ_BUDGET_SECONDS` | 2 segundos | Finito, de 0,01 a 30 |
| `RAIJIN_CONSOLE_READ_IDLE_SECONDS` | 5 segundos | Finito, de 0,25 a 60 |

O único consolidador aumenta o quantum em 50% após dois turnos ocupados com
latência abaixo de 60% do prazo e folga de RAM/cgroup, carga e I/O. Latência
acima de 90% ou rollback reduzem o próximo quantum pela metade até o quantum
inicial; pressão medida de recursos pode reduzi-lo até uma entidade. Na preparação
local, o feedback usa a transação do turno dedicado, excluindo admissão/finalização
da manutenção; latência dos catálogos de um turno compartilhado não desfaz seu
crescimento. Pressão continua verificada em todas as iterações. Isso evita
que latência fixa de metadados/commit estrangule um inventário saudável.
Telemetria indisponível continua impedindo admissão. O teto efetivo também
reserva 256 KiB por entidade dentro da folga de memória observada. Os limites
dos containers, deadline de 2 s (cooperativo) e timeouts SQL/locks continuam
inalterados. O commit e a publicação podem ultrapassar o deadline cooperativo;
isso pode reduzir o próximo turno dedicado, não autoriza mais concorrência.

Na preparação local, turnos dedicados de entrada usam o quantum inteiro sem
enumeração global nem sondagem dos catálogos de famílias auxiliares. Alternam
com turnos compartilhados, nos quais a leitura local pode usar metade do quantum,
normalmente deixando um quarto para a entrada global e outro para publicação/
consumidores auxiliares. Sem trabalho local, o turno é imediatamente doado à
fila compartilhada. Não há segundo escritor nem alterações em apply, flush,
compensação ou barreiras de publicação. Reservas excepcionais dos turnos
compartilhados continuam prevalecendo.
A publicação pode aproveitar até metade do quantum, limitada também pelo
saldo restante no teto compartilhado. O rodízio circular por
source e a alternância com alterações diferenciais continuam obrigatórios.
Em turnos alternados há uma oportunidade de publicação **antes** do flush
das entradas. O trabalho antecipado é descontado do mesmo teto de entidades;
reservar apenas entidades depois do flush poderia deixar sources pequenas já
lidas esperando indefinidamente por tempo que as grandes consumiram.
Com teto unitário, os turnos de entrada local e global também usam esse cursor
durável, não `version % 4`: um turno sem progresso não pode prender a agenda
e impedir a aplicação da própria entrada que bloqueia a publicação.
No PostgreSQL, a publicação copia um lote indexado com `INSERT ... SELECT`
e agrega apenas esse lote no banco, compensando membros já adiantados por
alterações diferenciais. Não faz `COUNT`/agregação do inventário completo.

Na preparação inicial local, uma das quatro oportunidades do cursor durável
passa a ser dedicada à publicação. As demais continuam alternando duas entradas
locais e um turno compartilhado; sem publicação elegível, a oportunidade é
doada ao trabalho compartilhado. Essa faixa copia somente membros derivados já
aplicados, com rodízio por source após **cada página**: até16 páginas,16.000
linhas físicas e8 sources por turno, cada página limitada ao quantum atual
(máximo1000). O teto de entidades de entrada não aumenta; a cópia derivada tem
esse orçamento físico separado e explícito. Não há outro escritor, varredura
do inventário original ou retenção de todas as páginas em memória.

A janela de0,75s decide se outra página pode começar, reservando metade do
tempo Root restante para snapshots/acknowledgement. Não é um SLA de duração da
transação. SQL respeita o tempo restante do orçamento Root e seu teto de3s;
exceder o prazo antes do acknowledgement desfaz integralmente páginas,
checkpoints e snapshots. Commit e finalização da manutenção são medidos à parte.
Cobertura, token de discovery, inbox pendente e proteção contra source ocupada
continuam obrigatórios. O caminho não se aplica a rebuild administrativo pago
nem muda o comportamento após o baseline global completo.

A telemetria distingue `PUBLICATION`, `publication_pages` e
`publication_copied_objects`. A cópia rápida não infla o quantum de entrada;
latência dos snapshots também não desfaz o crescimento obtido pelas entradas.
Admissão por recursos continua em todas as iterações; falhas reduzem o quantum.
O bundle de09/12 às12:00UTC ainda executava741b94d: todos os sete checkpoints
pendentes tinham avanço recente, mas cinco publicações acumulavam mais de99,6%
de espera entre turnos. Nas269 janelas deduplicadas, admissão/finalização da
manutenção consumiam41,3% do tempo. Esta mudança deve ser combinada com a cerca
compartilhada da manutenção; não se aumentam concorrência ou limites de RAM.
O ganho sustentado precisa ser confirmado após a instalação com novo bundle.

Na base main/schema123, a comparação transacional no mesmo ponto, quantum100,
orçamento Root10s e a mesma janela de cópia0,75s mediu: PostgreSQL,50→302 membros,
180→187 instruções e1,301→1,202s; SQLite,50→502 membros,202→241 instruções e
0,418→0,898s. São aproximadamente6,5×/4,7× mais membros por segundo nesse caso
pequeno, não medição de escala/VM; a comparação exclui admissão/finalização da
manutenção. Em teste separado, o Root real com o orçamento **padrão de2s**
retomou uma geração com25 membros, publicou os975 restantes e preservou sua
identidade, nos dois bancos. Evidências locais em
`.worktrees/test-env/executive-publication-20261209/main-focused.xml` e
`main-default-budget.xml`; a regressão de manutenção e vizinhança é registrada
separadamente. Não são aceite F4/F5 ou suíte integral.

Entrega isolada na main/schema123: correção de contenção privada `a02a871`
reaplicada como `4ec4da6`, e publicação paga em `778aa68`/`e4281f1`, sem os
schemas privados124–129. Validação final:281 casos distintos aprovados e1 skip
esperado (`test_two_operators_do_not_unlock_twice[sqlite]`, contrato exclusivo
de PostgreSQL, aprovado no banco correspondente), sem falhas. Recortes locais:
`main-focused.xml`(71), `main-default-budget.xml`(2), `main-regression.xml`(82),
`main-fences-final.xml`(35) e `main-claims.xml`(91+1 skip), no diretório acima.
A execução ampla `main-maintenance.xml` foi interrompida e não integra esse
aceite; o recorte de cercas/snapshots/claim terminou separadamente com exit0.
Não houve nova execução Chromium, migração, atualização da VM ou chamada cloud.

`executive-preparation.json` e o DTO `preparation.performance` expõem, por
source e fase (`ENUMERATION`, `PUBLICATION`, `CHANGES`), objetos aplicados,
turnos, tempo de trabalho, espera acumulada entre turnos, limite do último
lote, objetos/s em trabalho e objetos/s incluindo espera entre turnos.
A espera atual aparece separadamente no bundle, não invalida a identidade
do resumo em tela só pela passagem do tempo.
O tempo de leitura inclui o trabalho compartilhado até seu acknowledgement;
não é CPU exclusiva nem ETA. As métricas são transacionais: rollback não
contabiliza objetos; erros continuam registrados no estado do consolidador.
O escopo `LOCAL_PREPARATION_LANE` identifica os turnos da preparação local;
`CHANGES` mede os deltas atendidos nessa faixa durante a construção global,
não todo o tráfego diferencial depois do baseline global concluído.
`measured_since` delimita a janela; fontes antigas não ganham contagens
retroativas. `preparation_restarts` conta invalidações de geração/token desde
essa instrumentação, não reinícios do processo. As métricas são metadados
limitados no catálogo já existente, sem varrer objetos na consulta do bundle.
Após a primeira publicação, objetos alterados seguem a compensação diferencial
existente, sem reiniciar o inventário. A reutilização do CSV não foi alterada.

O bundle também registra `sources[].admission`: pulos transacionais por source
ocupada/removida, pausada ou discovery alterado; eles nunca constituem progresso.
As linhas `console preparation telemetry:` agregam janelas por processo no log
existente, com contadores de turnos dedicados/compartilhados/consumidores,
manutenção, escritor ocupado, pressão e erros; tempos de admissão, processamento,
finalização, entrada, pós-entrada e polls. Fases são subconjuntos do tempo total,
não parcelas para somar novamente. Um bloqueio em andamento só é contabilizado
ao terminar. Os resultados de tick dedicado omitem flags de pendências não
sondadas e informam `pending_checks_deferred=true`, nunca falso ocioso. Ver
`tests/test_executive_preparation_quantum.py` e `docs/executive-csv-automatic.md`.

A análise do bundle `20261209T065241Z-542322a7a3e6` encontrou 75% do tempo das
janelas pós-liberação na admissão/finalização da manutenção. A correção aprovada
permite cercas compartilhadas entre trabalhos normais e retira o lock da leitura
de status em NORMAL; entrar/marcar/sair da manutenção continua exclusivo. O
Root conserva o mesmo token, escritor, orçamento e checkpoints, e operações sem
desfecho continuam bloqueantes. Não é aumento de limites nem ativação de leitor.
Contrato, testes de concorrência e cuidados na comparação de janelas estão em
[coordenação da manutenção](maintenance-and-safe-update-runbook.md#coordenação-sem-fila-global-entre-trabalhos-normais).
O ganho sustentado deve ser medido em novo bundle após instalar e liberar a
atualização; as taxas acumuladas desde antes do deploy não isolam essa revisão.

Verificação reproduzível: `tests/test_executive_adaptive_batches.py` compara
o fold Python de referência com o lote nativo, inclui compensação adiantada,
rollback, paginação, rodízio variável e starvation por flush lento (inclusive
teto unitário). `EXPLAIN` comprova buscas de membros por chave indexada. No
ensaio local de 1.000 objetos, o fold/copy caiu de aproximadamente 0,56 s para
0,063 s (~9× nesta etapa); isso não mede o tempo ponta a ponta nem constitui
promessa de vazão de produção. O teste de inventário de 10.000 objetos continua
verificando a troca atômica e o orçamento compartilhado de cada transação.

O launcher do host repassa essas variáveis apenas ao `raikou-shin`; Compose
também as oferece no controller. Persistência de configuração no ambiente da
unidade systemd e reinício de container exigem a janela normal de operação.
Exportar uma variável no terminal não muda um container já em execução.
Valores inválidos impedem o início da thread/controller, sem repetir o conteúdo
inválido na mensagem de erro. Validar antes de instalar uma configuração.
Isso **não ativa captura nem bootstrap**: a fundação continua OFF por padrão.
Com baseline concluído e trabalho de geração pendente, cerca de 25% do lote fica
reservado à geração. Uma reconstrução integral usa atendimento rotativo,
inclusive com lote unitário e backlog contínuo. Sem essa reconstrução, lote
unitário prioriza a outbox e a geração por source avança quando há espaço. O checkpoint de fontes
é justo entre scopes; um scope com mudanças pendentes não bloqueia os demais.

## Contratos e invariantes já implementados

### Quantidades compartilhadas de custo — frente F4 em andamento

- Núcleo matemático comum entre referência atual e futuro produtor persistido:
  bytes/contagens exatos, multipart inteiro e momentos byte×microssegundo.
  Preços e política de restore/retenção permanecem os mesmos. Datas de fim
  mantêm precedência transferência→expiração conhecida→instante observado.
- Intervalos fechados negativos são limitados por objeto. Intervalos abertos
  usam coeficientes com prova do maior início ativo; relógio recuado e coeficientes
  inválidos são recusados até reconciliação, não escondidos por clamp agregado.
- Payload aplicado reutiliza timestamps ISO precisos. Apenas objetos legados
  restaurados sem pedido recebem hint próprio; não altera disponibilidade
  operacional nem armazena chaves/credenciais no hint. Coluna/evidência faltante
  ou inválida pede upgrade de custo, nunca uma data adivinhada.
- Comparação independente com fórmulas anteriores: **21/5,14s**; integração
  antes dos hints **344/71,26s**, depois **375/72,16s**; PostgreSQL/captura/
  histórico/inventário/preços **56/98,37s**; contratos finais **20/5,04s**.
  Nenhum ignorado, quatro avisos existentes; grupos sobrepostos/sucessivos.
- **Não é a migração completa de custos:** GETs atuais ainda usam a referência
  legada. O produtor abaixo prepara quantidades; faltam publicação das respostas,
  insumos de preço versionados e leitores. Nenhum GET inicia bootstrap ou ajuda
  no cálculo.

### Produtor durável de quantidades de custo — schema 39

- Quatro tabelas derivadas, vazias no upgrade: `console_cost_heads`,
  `console_cost_generations`, `console_cost_cells`, `console_cost_open_clocks`.
  Integram o mesmo namespace físico e orçamento do consolidador, sem outro
  processo ou cache completo de quantidades por objeto.
- Bootstrap por seek da PK do ledger **já aplicado**, com cursor e deltas na
  mesma transação serializada. Mudanças abaixo do cursor compensam a geração;
  acima dele serão lidas pela página seguinte. Não usar MAX(id) dos produtores.
  Sources recebem também quantidades sem wave; revisão antiga segue a semântica
  de custo atual, não a regra distinta do inventário gerencial corrente.
- `multipart_part_size_mib` e versão do núcleo identificam uma geração de
  quantidades. Mudança exige candidata limitada; a anterior continua mantida,
  mas não é apresentada como compatível com o parâmetro novo. Desabilitar custo
  aposenta suas gerações; habilitar novamente reconstrói o estado aplicado atual.
- Apenas intervalos restaurados abertos, de bytes positivos e sem fim conhecido,
  mantêm clocks individuais. Índices por namespace/geração/ativo/início/ID e por
  source/wave permitem avançar e reverter o relógio em páginas, sem recalcular
  o inventário a cada segundo. Coeficientes fechados não precisam desses clocks.
- Precisão temporal ausente pede replay normal por PK, sem atravessar o buraco
  do cursor ou misturar timestamps atuais com uma contribuição antiga. O replay
  substitui o pacote completo e libera a preparação; não há enriquecimento no GET.
- Savepoint isola falha auxiliar: Root pode aplicar/acknowledge a mudança apenas
  depois de invalidar explicitamente as quantidades afetadas. Reconstrução tem
  recuo limitado e erro sanitizado. Falha de GC tem recuo separado e não invalida
  quantidades saudáveis. Configuração inválida não inicia tentativas caras contínuas.
- A preparação, clocks e GC dividem o limite de entidades e tempo da unidade.
  Há vez reservada mesmo com orçamento 1 e entradas contínuas. Trabalho somente
  de custos não força remontagem de todos os resumos executivos do projeto.
- Leitura de quantidades exige baseline completo/captura/SHADOW e geração pronta;
  prefixo incompleto nunca é publicado como zero completo. Diagnóstico ADMIN
  consulta somente metadados pequenos, no máximo vinte gerações retiradas.
- Política de limpeza V3 inclui as quatro tabelas. Upgrade v39 traduz somente
  cursores V2 conhecidos: posições de namespace permanecem; o tail se desloca
  quatro posições, preservando a PK do cursor. V1/V2 são imutáveis; registros
  históricos DONE ou desconhecidos não são reinterpretados.

### Adaptador financeiro compartilhado dos construtores

- O cálculo monetário existente recebe quantidades persistidas quando executado
  no contexto privado do construtor. Continua compartilhando componentes,
  arredondamentos, tarifas ausentes, fontes de preço, câmbio/moeda declarada e
  semântica de retenção. Não há um segundo estimador financeiro.
- Contagem de inventário da source e objetos sem wave vêm das mesmas células.
  Referência temporal é comum a todas as waves de uma publicação; preços por
  conexão/região e configuração ficam fixos somente durante esse construtor.
  A próxima publicação relê os metadados, sem cache financeiro por navegador.
- Namespace incorreto, geração ausente, parâmetro incompatível ou baseline
  incompleto são recusados. Mudança concorrente de part size após a seleção
  inicial não pode rotular quantidades antigas com o novo tamanho de parte.
- Campos de custo de wave/source/projeto são comparados integralmente com a
  referência, com e sem tarifas contratuais, objetos antigos, wave vazia,
  objetos sem wave, restauração aberta e expiração futura conhecida.
- Captura/versionamento, publicação e leitor opt-in de wave estão descritos
  abaixo. Custo de source/projeto continua pendente: a enumeração crescente
  de metadados de waves nos pais precisa respeitar paginação/orçamento antes
  do aceite integral. Nenhuma flag é promovida automaticamente.

### Identidade durável dos insumos financeiros — schema 40

- `cost_pricing` e `global_aws_pricing` entram na captura transacional existente:
  alteração e invalidação compartilham commit/rollback, inbox canônica e lotes
  do mesmo escritor. Startup instala somente triggers/checkpoints de metadados;
  não lê inventário nem preenche preços/quantidades/relatórios.
- Ledger guarda assinaturas SHA-256 versionadas e a referência de propriedade
  da tarifa (conexão/região), não tarifas/textos duplicados, settings/PARs ou
  credenciais. Sources, waves, conexão e os quatro parâmetros financeiros têm
  whitelist própria; dados operacionais alheios ao custo não entram na assinatura.
- O construtor consegue compor a versão dos insumos efetivamente utilizados,
  inclusive label da conexão, tarifa padrão transitória, preço público,
  região, retenção e parâmetros. Mesmas datas/booleans SQLite/PostgreSQL geram
  a mesma identidade; campos legados ausentes e conteúdo inválido são desconhecidos.
- Cache público corrompido/grande não é copiado para o ledger: CASE/length limita
  os campos antes da transferência, marca truncamento e recusa tratá-lo como
  um null conhecido. A lista de rates é comparada ao modelo público em teste.
- Preço produz um marcador financeiro coalescido, não fanout síncrono por todas
  as sources nem invalidação de inventário/fila/segurança. Quantidades prontas
  não são reconstruídas por mudança de tarifa. A publicação de wave abaixo
  consome essa assinatura; source/projeto ainda não têm leitores promovíveis.
- Upgrade de captura somente de preços preserva o baseline completo e seus
  denominadores; preparação continua identificada como desatualizada. Provedor
  de quantidades recusa escopo fora da cobertura do piloto, nunca zero inventado.
- Metadados anteriores à assinatura v1 são enriquecidos pelo replay limitado do
  ledger, via inbox/PK normal. O upgrade reabre somente checkpoints de metadados
  financeiros, nunca os cursores de objetos. Formato v1 já inválido não é tratado
  como formato antigo e não provoca replay infinito de um preço corrompido.
- Antes de aceitar uma versão de insumos para publicação, o construtor exige
  captura/replay completos dos seis tipos de metadados financeiros, ausência
  de invalidação financeira pendente e hashes iguais aos pacotes aplicados por
  PK no namespace correto. Metadado atual incompatível não substitui o ledger.
  Falta/formato antigo/corrupção recusa publicação, sem escrita ou fallback.
- Essa barreira **não exige inbox de objetos vazia**. Transferências podem
  continuar; as quantidades seguem a revisão aplicada pelo escritor. Apenas
  metadados financeiros relevantes são procurados por índice, em tamanho fixo.

### Publicação financeira por wave — schema 41, opt-in

- Família `wave-cost`, selecionada por ID positivo de wave. Comparação e
  promoção usam o comando administrativo de famílias já existente; é preciso
  captura/consolidação prontas, cobertura do coorte e metadados aplicados sem
  invalidação pendente. Referência legada só roda nessa comparação explícita,
  limitada e no mesmo instante da versão, nunca como fallback de GET.
- `console_cost_broadcasts` mantém versão solicitada/iniciada/concluída e cursor
  de PK em `waves`: preço/parâmetro/identidade não faz fanout por todo o inventário
  na transação produtora. Pedidos durante uma caminhada geram outro ciclo sem
  reiniciar o cursor. Quantidades alteradas invalidam somente IDs conhecidos;
  movimentação entre waves admite dois IDs por objeto e páginas de até 1000 IDs.
  Mudança na contagem de objetos da source também solicita essa caminhada,
  pois o DTO de cada wave inclui o contexto `source_inventory_objects`, mesmo
  quando o novo objeto ainda não pertence a wave alguma. A caminhada global
  é conservadora/coalescida; não é um fanout síncrono de consultas ou objetos.
- `console_cost_publications` acompanha snapshot e prova na mesma transação:
  hash dos insumos, geração/revisão/política de quantidades, part size e instante
  verificado. Não retém PAR, settings completos, credenciais ou tarifas duplicadas.
  Metadado pendente/incompatível impede a nova publicação, preservando a anterior.
- O escritor/admissão/orçamento é o mesmo. FIFO lógico dos trabalhos imediatos
  evita inanição com relógio congelado/regressivo; retries reais têm backoff
  exponencial limitado e turno reservado. Dependência ainda preparando não vira
  erro financeiro permanente. Falha de publicação reverte DTO/prova juntos;
  falha auxiliar registra apenas classe do erro, sem perder o ack saudável.
- Só restauração aberta recebe timer de republicação de 15s, por índice esparso.
  Expiração conhecida/cópia concluída não gera cálculo periódico desnecessário.
  Retorno do relógio reenfileira uma vez e aguarda publicação, sem loop de timer.
  Timer futuro não significa trabalho pendente que bloqueie validação/cutover.
- GET promovido lê snapshot e metadados indexados; não acessa `objects`, fila,
  tarifas nem cria jobs. Ausência/DTO incompatível é 503, não zero ou recálculo legado.
  Última versão válida com mudanças em curso é STALE com reason codes; custo
  desabilitado mantém 409 e wave inexistente 404. Cabeçalhos/ETag seguem o contrato
  dos outros leitores, com versão dos insumos no envelope `read_model.cost_inputs`.
- SSE identifica wave/source/projeto e sai somente após commit, apenas para a
  família promovida, sem valores monetários ou texto sensível. O modal mantém
  a versão aberta e oferece atualização manual com aviso inline único, sem
  recalcular automaticamente nem recarregar catálogos. Requisição obsoleta ou
  modal fechado cancela/ignora a resposta; erros preservam valores anteriores,
  sem toast. Idade se atualiza no navegador, sem HTTP adicional.
- Migração 41 só adiciona duas tabelas, coluna nullable e índices da fila pequena
  de painéis; não preenche inventário/custos no startup. Trabalho antigo/backoff
  é preservado. GC traduz somente checkpoints V3 conhecidos para V4, preserva
  políticas históricas e coleta só estado derivado do namespace retirado.
- Limites: source/projeto, relatórios/previews/séries e artefatos grandes seguem
  pendentes; ensaio local não é baseline nem aceite da VM. Custos continuam
  desabilitados/não promovidos onde já estavam assim; nenhuma operação cloud
  ou alteração da política de restores/transferência é feita nesta entrega.

### Custos pais: núcleo de contribuições, ainda sem leitor HTTP

`app/cost_aggregates.py` reduz o resultado do estimador atual por wave a um pacote
fixo e compensável para source/projeto. Não estima tarifas nem contém SQL. Somas
usam as casas decimais já públicas (dinheiro em microunidades, GiB-mês observado
em nanounidades), para não perder uma parcela pequena ao remover outra grande.
Contagens permanecem inteiras, inclusive acima de 2^53. `null`, incompletude e
objetos sem wave são preservados como condições diferentes.

Source vazia mantém totais desconhecidos/incompletos; projeto vazio mantém
zero/completo. A moeda continua sendo a da primeira wave por ID; não há conversão
implícita nem mudança da política de preços. O núcleo não chama providers nem
copia referências livres, settings ou credenciais em seus checkpoints.

O hash de base inclui namespace/escopo, época financeira, geração/política de
quantidades e part size, não o contador de progresso. Assim a futura construção
paginada pode compensar cópias concorrentes sem reiniciar seu cursor a cada
objeto. Gerações/partes, publicação atômica, GC e leitores de source/projeto ainda
estão pendentes. Esse módulo não ativa flags, muda GETs ou cria outro executor.

### Documentos financeiros pais: staging privado, ainda sem ativação

`console_cost_parent_builds` define gerações, parcelas/linhas públicas por wave
e inbox coalescida de correções. Enumeração e compensações compartilham a
transação do cursor e dos totais. Mudança atrás do cursor é corrigida; acima
dele é observada na página seguinte. Após EOF, inclusive IDs novos maiores que
o cursor entram nas correções, para não perder waves criadas antes do selo.
Até uma página EOF vazia cobra uma unidade de orçamento.

Estado `SEALED` é apenas preparação privada, não publicação. Partes seladas
não são alteradas na preparação de outra candidata. Namespace/política errados
e baseline suspenso/incompleto recusam escrita, inclusive com argumento de
controle antigo. Leitura de partes já seladas pode continuar durante suspensão.
As páginas retornam JSON previamente persistido, não recalculam valores e não
leem objetos, fila ou tarifas; corrupção é erro, não zero fabricado.

O schema 42 registra essas tabelas vazias, junto aos insumos congelados abaixo;
a instalação não inicia construção, backfill ou promoção. Faltam coordenador,
driver admitido, invalidações de domínio, barreiras financeiras, publicação,
retenção por documento e os leitores HTTP. Não promover source/projeto por essa primitiva.
O futuro leitor de cabeçalho/partes precisa de um snapshot de leitura coerente
também durante cutover/GC; não misturar cabeçalho de uma geração com outra lista.

### Insumos financeiros congelados — schema 42, sem ativação dos leitores pais

`cost_estimator` é a fórmula monetária existente sobre valores explícitos, sem
SQL, ORM, provider ou relógio. O adaptador legado e o futuro driver de documentos
usam a mesma função: não há outro cálculo de tarifas no caminho assíncrono.
Um oráculo independente conserva a fórmula anterior e compara todos os campos,
componentes, unidades, arredondamentos e regras de ausência de preços.

`console_cost_frames` preserva os pequenos vetores de quantidades por wave/source
e o maior início de clock ativo no mesmo ponto aplicado pelo Root. Um frame por
namespace pode estar capturando. Começar exige geração de quantidades pronta,
baseline completo e clocks reconciliados na referência. A captura ocorre antes
de mutações de coeficientes **e antes** da ativação/retirada de clocks, inclusive
após recuo do relógio. Um escopo antes vazio recebe sentinela vazia persistida.
Restores iniciados depois da referência não contaminam nem bloqueiam o documento
que já estava sendo montado. Não se conserva outra cópia por objeto.

O driver deverá congelar explicitamente os escopos ainda não tocados ao visitá-los.
`read_frozen` consulta somente frame/cópia por PK; não recorre às células vivas,
inventário, fila ou provider e pode operar em transação somente-leitura. Selo
torna os insumos imutáveis, não prova EOF/completude/publicação de um relatório.
Tarifas, pertencimento de waves e época financeira ainda precisam de suas
próprias provas antes de ligar o driver; somente congelar quantidades não basta.

Falha de captura reverte suas cópias e aborta apenas o frame privado, com classe
de erro sanitizada. Não invalida quantidades saudáveis nem perde ack do Root.
Retirada da geração de quantidades invalida o frame em captura; versões seladas
continuam autossuficientes. Cancelamento/retirada de namespace coleta essas
tabelas por PK/lote com a política V5, preservando V1–V4 e traduzindo somente
cursores V4 conhecidos. Retenção de frames/documentos publicados dentro do
namespace ativo será responsabilidade do coordenador ainda pendente.

A migração 42 só cria seis tabelas derivadas vazias e traduz checkpoints de
limpeza; não consulta objetos/fila nem inicia frames, cloud ou jobs. O guard de
upgrade do dono de captura evita UPDATE sem efeito quando já está configurado.
O manifesto declara schema 42. Fontes/projetos continuam no leitor anterior:
não há nova flag promovida ou comportamento visual ligado por essa fundação.

Próximo driver: trabalhos por source/projeto afetados, com um frame coerente por
documento e orçamento compartilhado. Não reprecificar todos os projetos a cada
cópia; progresso pede a próxima versão do escopo, sem reiniciar a corrente.
Mudanças raras de preço/parâmetro podem solicitar caminhada limitada de metadados.

### Pertencimento e política das waves no ponto de corte — schema 43

`cost_wave_metadata` conserva source, tier e dias de restore reversíveis, com
versão e assinatura iguais às dos insumos financeiros existentes. Nomes livres,
manifestos, jobs cloud, preços, settings e credenciais não entram no pacote.
Tipos e versões incompatíveis são recusados, sem coerção ou defaults inventados.

`console_cost_wave_frames` guarda a primeira versão anterior de cada wave
alterada durante um frame, inclusive ausência anterior. A fronteira de IDs
aplicados no começo é apenas um limite: sozinha não excluiria uma transação
que reservou um ID baixo e confirmou depois. A sentinela de ausência cobre
esse caso; deleção/reparentamento conserva o dono e a política anteriores.
Mudança apenas de status/poll não duplica metadados nem reinicia o frame.

O driver visita candidatos por dois seeks limitados: fatos aplicados do dono
atual e cópias do dono anterior. Une só o prefixo realmente processado. IDs
excluídos pelo snapshot também gastam orçamento e avançam o cursor; até EOF
vazio custa uma unidade. O seletor não varre objetos/fila nem agrupa/sorta todo
o catálogo. Congelamento explícito das waves visitadas permite leitura selada
por PK em transação somente-leitura, sem recorrer ao domínio vivo.

Captura, contribuição e ack do Root compartilham a transação. Falha auxiliar
reverte as cópias e aborta só o frame; quantidades saudáveis não são reconstruídas
e a mudança de domínio não perde ack. Namespace privado não lê cópias da ativa;
cancelamento/retirada coleta também a nova tabela sob política V6, preservando
V1–V5 e recusando reinterpretar cursores desconhecidos/corrompidos/DONE.

Migração 43 adiciona uma tabela e duas colunas nullable ao cabeçalho. Checkpoints
ativos/privados pedem replay limitado de **metadados de waves**, não de objetos.
O replay usa o ledger e buscas de PK; não preenche no startup nem reinicia ao
reexecutar o migrador depois de concluído. Cabeçalhos antigos ficam com política
de pertencimento desconhecida: seus vetores de quantidade selados continuam
legíveis, mas não viram snapshots de waves presumidamente completos.

O schema 43 não entrega, isoladamente, contexto/fila/driver/publicação de
documentos pais. Nenhuma rota de source/projeto ou flag é ativada por essa
fundação. A unidade posterior abaixo acrescenta o produtor, ainda sem cutover.

### Produtor financeiro por source/projeto — schema 44, opt-in privado

`console_cost_parent_state/context/driver` acrescentam uma fila coalescida por
source/projeto, índice de pertencimento aplicado, contexto mínimo verificado e
manifestos imutáveis. A execução pertence ao consolidador já admitido e usa seu
mesmo orçamento. Não há serviço novo, cálculo por navegador, cloud, job criado
por GET ou ativação no startup. `configure()` é intenção explícita do escritor;
sem ela, não há demanda ou trabalho desse produtor.

O índice é enumerado pelo ledger de metadados em páginas e depois varrido para
remover donos extintos; projeto vazio também é conhecido. A navegação de projeto
usa `(namespace, project_id, source_id)`, não uma agregação do inventário. A fila
preserva ordem lógica inicial, coalesce alterações, aplica backoff e mantém o
cursor source/wave de um candidato durante cópias concorrentes. Mudança de
preço/settings/identidade invalida o contexto, mas não apaga a última publicação.
Broadcast de política é uma caminhada limitada, não uma reprecificação síncrona
global a cada arquivo. Status/heartbeat sem mudança financeira não cria trabalho.

Cada candidato mantém referência fixa, quantidades e pertencimento reversíveis;
depois sela cabeçalho e partes na mesma transação do novo ponteiro. A moeda do
projeto continua a da menor wave por ID, mesmo quando se visita outra source
primeiro. Um candidato excluído pelo antigo dono avança/paga o cursor, mas não
remove a contribuição já registrada sob seu dono congelado. EOF, retries e
checkpoints também gastam orçamento; deadline só confirma o prefixo processado.

O contexto conserva somente labels, flags, taxas numéricas e hashes verificáveis.
Não retém referência contratual livre, URL/erro de provedor, settings completos,
PAR ou credenciais. Ausência legítima de settings usa defaults autoritativos sem
INSERT. A demanda interna de quantidades é independente da opção visual de
custos, inclusive em namespaces privados; ela não ativa os endpoints públicos.

Cabeçalho não finge uma lista vazia de waves: partes completas ficam em páginas
imutáveis com prova própria. O leitor interno usa `document_snapshot()` para
fixar namespace/cabeçalho/partes em MVCC somente-leitura. JSON de resposta tem
limite aplicado no SELECT antes de ser transferido ao processo. Falta, corrupção
ou prova antiga não dispara cálculo/fallback nem retorna zero plausível.

Custos temporários em aberto têm clock esparso; valores fechados não são
recalculados por tempo. Retirada de documentos usa cursores por tabela e grace
de 60s; leitores RR conservam sua visão mesmo quando a coleta já confirmou.
Durante backlog de coleta elegível, quatro de cinco oportunidades podem coletar:
uma wave gera uma parte e dois vetores, de modo que só 25% de orçamento de GC
acumularia versões em carga contínua. Sem GC elegível, todas as oportunidades
continuam disponíveis; construção e retries têm turnos de progresso reservados.
Frames do produtor também filtram os before-images pelo escopo financeiro:
tráfego de outros projetos não gera cópias para um pequeno relatório de source.
O dono congelado prevalece sobre o índice atual após reparentamento; ausência
de ID baixo inserido depois do corte continua explícita. Frames standalone
mantêm sua semântica global anterior.

Schema 44 cria seis tabelas vazias e uma coluna nullable de prova nas partes
privadas anteriores. Não preenche ou publica partes antigas sem prova. Política
de limpeza V7 acrescenta essas tabelas sem redefinir V6 e só traduz cursores
conhecidos, preservando DONE/desconhecidos/corrompidos. Leitores HTTP financeiros
pais, composição com métricas/grupos lógicos, comparação/promoção e seus testes
de UX continuam pendentes: esta unidade não autoriza atualizar/promover a VM.

### Leitura de custos de source — adaptador, ainda sem promoção

`console_cost_parent_reads` serve exclusivamente cabeçalho e partes persistidos.
A rota conserva seu controle de custos habilitados e autorização VIEWER; sua
dependência prepara RR somente-leitura, sem trocar a sessão fornecida ao request.
O flag seek não carrega o restante dos settings/PAR. Body, prova, política de
quantidades ou documento ausente/corrompido não permitem SQL legado como fallback.
Estado parado/atrasado conserva o último documento com `STALE` e referência UTC.

O modal usa `after_wave_id=0&limit=200`; páginas seguintes incluem
`expected_document=<uuid>`. Uma mudança do ponteiro retorna 409, não uma página
de outra versão. Append preserva linhas/cards/foco; erro preserva a página já
lida. `summary_only=true` do tooltip não lê partes e não dispara cálculo. A API
compatível sem cursor ainda monta a resposta completa por páginas persistidas;
não é a leitura usada pela tela. Não há polling de custo por timer no navegador.

Publicação de source/projeto envia evento só na troca transacional do ponteiro.
O consumidor da source oferece atualização inline, sem GET, toast ou recarga de
catálogos. Mudança de source/projeto cancela a requisição anterior. O diagnóstico
ADMIN possui amostras de até 20 jobs/documentos/retiradas, sem carregar os corpos.

Os comandos abaixo **não promovem a interface** e não devem ser executados na VM
sem a janela combinada. Seguem a coorte existente; não aceitam scope/source/
project/all. Exigem baseline SHADOW, `--confirm` e a barreira de manutenção:

```sh
python3 scripts/console-read-models.py enable-cost-documents --confirm
python3 scripts/console-read-models.py disable-cost-documents --confirm
```

A comparação financeira de mesmo ponto tem coordenador durável na reconstrução
(detalhes abaixo). Schema 46 acrescenta a referência original paginada e as
escolhas administrativas `source-cost`/`project-cost`. Elas não são builders
genéricos de uma unidade: pertencem ao registro especial de leitores, com seu
próprio checkpoint/orçamento. Promoção na VM continua exigindo a janela/gates.
A composição de projeto passa a usar os dois documentos publicados; grupos
lógicos e demais consumidores ainda pendentes continuam no escopo integral.

Evidência local: fechamento do leitor/HTTP/preços/navegador **40/314,95s**;
compatibilidade HTTP/wave **51/831,46s**; Chromium final **6/4,32s**; proteções
CLI **15/1,86s**; coorte parcial **1/5,28s**. Nenhum ignorado, quatro avisos
FastAPI preexistentes nos grupos de API. Números sobrepostos, não somar. Os
testes exercitam flags isoladas; não promovem leitores ou validam a VM.

### Comparação financeira entre gerações — schema 45

O pedido explícito de reconstrução copia apenas a intenção do produtor
financeiro para a candidata. Não copia totais, não ativa leitores e não submete
operações AWS. Cada comparação reserva os dois produtores de documentos:
frames já em andamento terminam; novos frames normais aguardam. A aplicação de
deltas, transferências e outras filas de negócio continuam independentes.

Depois da barreira comum de insumos aplicados, ambos os frames começam no
mesmo instante. COW preserva as quantidades enquanto o tráfego continua. O
checkpoint guarda UUIDs explícitos dos documentos/frames; reserva e pins
impedem substituição ou coleta durante a prova. Retomar após reinício continua
do cursor, sem recalcular relatórios inteiros em uma unidade.

A comparação lê páginas ordenadas de contextos mínimos, vetores de quantidade,
limite do clock ativo, políticas de waves, contribuições monetárias e linhas
públicas. Normaliza somente coeficientes inteiros esparsos com zero declarado;
não remove moeda, campos desconhecidos, completude ou datas semânticas. Os
UUIDs físicos e épocas locais não são tratados como conteúdo equivalente.
Dinheiro igual não basta: na regra financeira existente, tarifas ausentes
podem produzir somas conhecidas de zero e completude falsa; a quantidade
divergente ainda precisa reprovar a comparação.

Cada página compara no máximo 100 pares de IDs, respeitando o saldo do Root;
EOF também custa uma unidade. Uma reserva ociosa não é trabalho fictício do
driver financeiro. Com orçamento global de uma unidade há oportunidade de
validação a cada oito turnos, devolvida ao trabalho normal quando não progride.
Erros liberam somente as reservas privadas e mantêm a prova não aprovada.
Cancelar a reconstrução libera as reservas, sem cancelar/reenviar restore.

O manifesto mínimo publicado nos snapshots do Root inscreve/invalida a prova
pela mesma transação do ponteiro financeiro; não finge um DTO com waves vazias.
Diagnóstico ADMIN mostra só etapa/cursor/contadores/erro, sem carregar os corpos.
Eventos financeiros carregam a geração e a versão do documento: após uma troca
de namespace, versão 1 não é descartada por um modal que havia aberto versão 20.
Páginas de outra geração são recusadas, sem GET automático ou toast em loop.

Schema 45 é aditivo: uma tabela privada de checkpoints/pins por execução e uma
coluna nullable de reserva. Não há preenchimento no startup ou trabalho em GET.
O histórico é limitado junto das vinte últimas limpezas, em metadados separados
das tabelas tenant/PK coletadas pelo GC de namespace. Isoladamente, o schema 45
não tornava `source-cost`/`project-cost` opções promovíveis de `--panel`; o
schema 46 abaixo acrescenta essa administração e a composição de projeto.
Grupos lógicos, demais leitores e aceite da VM continuam pendentes.

Evidências focadas: insumos/migrações **41/332,29s**, leitura/HTTP/CLI/UX
**48/293,20s**, SQLite/PostgreSQL; grupos sobrepostos, não somar. O primeiro
ensaio ampliado teve **108 aprovados e uma falha/586,92s** na classificação do
checkpoint global como tabela por namespace; a separação real de metadados foi
corrigida, sem enfraquecer a guarda do GC; revalidação de limpeza, migrações e
RESYNC transacional: **166/271,83s**. Coordenador ampliado **10/410,48s**;
cutover financeiro/reseed real/RESYNC **5/181,32s**; navegador final/guarda GC
**10/8,39s**; reconstrução/captura final **39/186,03s**. Grupos sobrepostos,
sem ignorados; seleções por `-k` não contam casos não executados. A regressão
integral congelada de `9e0fd6a` terminou com **1944/4974,82s**, nenhum ignorado;
ela exclui o adaptador HTTP posterior e schema 45, portanto não é prova integral
da revisão atual. Quatro avisos FastAPI preexistentes nos grupos com API.

A integral posterior congelada em `2832c23` terminou com **2011/6079,67s**,
nenhum ignorado e os mesmos quatro avisos preexistentes. Inclui o schema 45;
exclui 46/47. O stack diagnóstico de 120s no ensaio de 100 mil objetos não foi
falha/término: a mesma execução prosseguiu até o resultado verde. A integral
dos schemas 46/47 começou separadamente, congelada no commit `cc4aea8`.

### Referência original e promoção financeira — schema 46

`validate-panel` de um custo pai **solicita** uma conferência, sem percorrer o
inventário na chamada. O retorno `SCANNING` não é aprovação. O consolidador
normal avança o checkpoint com seu orçamento, token de manutenção e deadline.
Cada página usa o índice existente `(source_id, object_key, id)`, seleciona só
campos quantitativos e acumula vetores por source/wave. Não usa o índice live
derivado como referência da própria correção e não faz COUNT/SUM do inventário.
O cursor privado não sai em status, diagnóstico ou SSE; não há cópia de objetos
ou criação de índice de domínio na migração/requisição.

O scanner enumera sources/waves originais, confere pertencimento e contextos,
compara coeficientes/clocks contra o frame selado, estima cada wave a partir dos
vetores originais e verifica partes/cabeçalho. Uma revisão persistida por escopo
muda com os insumos financeiros, não com o simples enqueue de atualização do
clock. Mutações relevantes invalidam a prova, mesmo se o produtor financeiro
ficar desabilitado enquanto as quantidades continuam sendo mantidas. Atividade
de objetos em outra source não invalida a source quieta. Pending/erro nunca
aprova ou inicia chamadas AWS/OCI.

A reserva mantém o documento conferido estável, pausando apenas novos frames
financeiros; transferências e projeções operacionais continuam independentes.
Durante manutenção o cursor fica parado e retoma depois da liberação. Erro ou
cancelamento libera só essa reserva. Reconstrução integral e referência original
não disputam o mesmo slot. O scratch conserva somente o último conjunto de
vetores por escopo; é limpo em páginas na próxima solicitação e pelo GC de
namespace, sem histórico por objeto.

Procedimento conceitual abaixo, **não executar na VM sem combinar a janela**:

```sh
# Pré-requisitos: captura/coorte/baseline e produtor de custos já preparados.
python3 scripts/console-read-models.py validate-panel --panel source-cost --scope-id 123 --confirm
python3 scripts/console-read-models.py status
# O tick normal do controller avança a prova; não é uma consulta da interface.
# MATCH do mesmo documento pode ser promovido sem repetir o scanner.
python3 scripts/console-read-models.py promote-panel --panel source-cost --scope-id 123 --confirm
# Também é possível solicitar promoção desde o início: continua SCANNING e só
# habilita o flag na transação em que a conferência inteira termina em MATCH.
python3 scripts/console-read-models.py cancel-panel-validation --panel source-cost --scope-id 123 --confirm
python3 scripts/console-read-models.py demote-panel --panel source-cost --scope-id 123 --confirm
```

Para `project-cost`, promover primeiro `project-summary` daquele projeto. A
dependência é revalidada antes da habilitação; não se pode compor custo leve com
um resumo operacional que voltaria a agregar objetos. A composição usa uma só
sessão RR somente-leitura e mantém `cost_read_model` separado. Horários de
cabeçalhos são normalizados para UTC. O corpo financeiro/SSE usa a versão de seu
documento; o cabeçalho compartilhado usa a revisão Root aplicada, para não tirar
o mínimo entre espaços de versões incompatíveis.

O modo explícito `operational=true&include_costs=true` conserva os cards-base
durante rollout sem calcular custos legados: ainda não promovidos são
`PREPARING`, desabilitados são `DISABLED`, sem zero inventado. O cliente estrito
sem `operational=true` recebe indisponibilidade. Documento promovido ausente ou
corrompido continua 503, nunca fallback. A navegação mantém ambos os parâmetros,
exibe a moeda do documento e atualiza só o projeto atingido pela publicação.
Quando só a versão/data muda, o conteúdo visual idêntico não recria os cards:
o foco e a identidade dos elementos são preservados. Alterações de valores,
moeda, disponibilidade, projeto ou idioma continuam atualizando o conteúdo.
Totais de waves já publicados não são mais apagados por um observer do DOM;
totais desconhecidos continuam nulos/“—”.

Schema 46 adiciona dois conjuntos vazios privados (checkpoint/revisão e vetores)
e revisão nullable no job/documento existente. Relatórios antigos permanecem
legíveis, mas revisão ausente não é presumida válida para promoção: precisam de
nova publicação do produtor. GC V8 só traduz posições V7 conhecidas e inacabadas;
políticas históricas, DONE e cursores desconhecidos não são reinterpretados.
Não há backfill ou scanner automático no startup ou em GET.

Fechamento local do schema 46: migração/GC **167/259,21s**, HTTP/CLI/UX/contratos
**261/46,28s** e referência/leitura/comparação/reconstrução **103/1590,59s**.
SQLite/PostgreSQL e Chromium real conforme o grupo, nenhum ignorado, quatro
avisos FastAPI preexistentes por grupo com API. Regressão específica contra
invalidação por status/cópia STANDARD: **2/35,62s**, 32 não selecionados.
Não somar grupos sobrepostos nem usar esses resultados como regressão integral
da revisão ou aceite operacional; VM e consumidores restantes continuam pendentes.

### Contadores de histórico para relatórios — schema 47

`console_report_statistics` acrescenta vetores numéricos pequenos ao ledger já
capturado de segmentos, lotes e tentativas de restore. O mesmo replace do Root
compensa a versão anterior; não cria outro histórico, worker, banco ou tabela
de objetos. Conta segmentos vazios também e conserva bytes como inteiros,
incluindo valores acima da precisão exata de IEEE-754. Chaves, manifesto, erro
livre, Job ID e credenciais não entram nesses vetores.

Segmentos/lotes têm source/wave próprios. Tentativas têm apenas wave_id:
seus contadores pertencem à wave; um futuro relatório de source deve dobrar suas
waves na construção paginada. Não é exposta uma soma de source baseada em um
pai desnormalizado que poderia ficar antigo após uma mudança de pertencimento.

A migração apenas reposiciona os três checkpoints de metadados, incluindo
namespaces ativos/candidatos já existentes. O Root percorre seus ledgers em
páginas e enfileira só identidades antigas para o replace ordinário. Não lê
objetos, backlog ou histórico de domínio no startup; não reinicia o replay de
objetos. Namespaces novos codificam os vetores já na captura normal. Até
enumerar/aplicar as páginas, a consulta de contadores recusa disponibilidade.

A leitura privada faz verificações limitadas de cobertura/namespace e um seek
na célula derivada, sem COUNT/SUM ou leitura de domínio. Célula ausente após
cobertura completa é zero conhecido; corpo vazio, corrompido, excessivo ou com
contador inválido não vira zero. Um contador de domínio inválido é isolado em
`invalid_objects`: impede apenas a leitura desse relatório, sem interromper
a consolidação operacional saudável; reparar/remover o registro compensa a
marca pela mesma transação.

Esta etapa prepara os insumos; **não migra sozinha o endpoint wave report**.
Cabeçalho, integridade exata, diagnóstico de evidências e históricos paginados
ainda precisam ser integrados e comparados sem fallback pesado. Não promover
um leitor de relatório nem declarar encerrado F4 a partir desses contadores.

Fechamento local: **134 testes/593,40s** de contadores/Root/escopos/roteamento/
barreira e **35/51,95s** de migrações, SQLite/PostgreSQL, sem ignorados. O grupo
ampliado inclui o bootstrap de 100 mil objetos e dez leitores persistidos.
Quatro avisos FastAPI preexistentes por grupo; não somar grupos sobrepostos
nem confundir com regressão integral ou validação da VM.

### Preparação do cabeçalho de relatório — vetor puro e captura v1

`console_report_quantities` define seis coeficientes inteiros: objetos, bytes,
objetos/bytes no predicado de archive do relatório, verificados por timestamp
e falhos por erro não nulo. Conta todas as revisões, como o relatório atual.
Verificado e falho são independentes, inclusive no mesmo objeto; não são
inferidos do estado nem subtraídos um do outro. O predicado de archive usa
as constantes existentes sem normalizar classe/status em Python, preservando
a semântica SQL exata, inclusive classes legadas e zero bytes.

A captura acrescenta `report_v=1` e, apenas se necessário, `report_error=true`
ao pacote numérico já existente. O marcador distingue NULL de erro vazio, sem
reter texto do erro, chave de objeto ou credencial. A auditoria continua com
sua semântica anterior de erro truthy; não é reinterpretada por este contador.
Colunas antigas ausentes não geram um marcador de completude fictício.

Pacote sem versão reconhecida pede replay limitado da identidade; não entrega
zero. O núcleo não faz SQL nem repara o pacote. A futura geração paginada será
responsável por solicitar o replay normal sem cruzar um buraco não contabilizado,
compensar mudanças concorrentes, publicar e coletar seus resultados. Essa
geração não foi implementada nem habilitada por uma leitura HTTP neste passo
de captura; sua implementação está descrita no schema 48 abaixo. A captura
isolada não criou tabelas, revisão de schema, backfill automático ou migração
do endpoint completo.

Uma mudança apenas nesses marcadores privados usa roteamento `report`, sem
invalidar navegação, inventário ou custos. Caso venha junto com uma mudança
real, o roteamento original de transferência/auditoria/metadados é preservado.
A futura publicação de relatório será inscrita pelo seu produtor, não pela
reconstrução indiscriminada dos outros painéis.

Núcleo/captura/roteamento/auditoria/contadores: **82/366,79s**; comparação e
cutover por gerações: **100/322,26s**, SQLite/PostgreSQL, nenhum ignorado,
quatro avisos FastAPI preexistentes por grupo. Inclui a prova de que replay
apenas do marcador não republica navegação nem altera a versão das quantidades
financeiras. São testes focados e sobrepostos, não a integral da revisão.

### Geração limitada dos vetores de relatório — schema 48

`console_report_vectors` mantém três tabelas privadas vazias na instalação:
cabeçalho por namespace, gerações e células de coeficientes por source/wave.
Não duplica objetos nem acrescenta worker. O produtor vem **desligado**, é
independente da opção de custos e segue exatamente o cohort já capturado.

Exemplos administrativos, para janela/piloto aprovado; não foram executados na
VM e não promovem um leitor de relatório:

```sh
python3 scripts/console-read-models.py enable-report-vectors --confirm
python3 scripts/console-read-models.py rebuild-report-vectors --confirm
python3 scripts/console-read-models.py disable-report-vectors --confirm
```

As ações exigem baseline concluído, admissão de manutenção e bloqueio do Root.
Não aceitam source/projeto/escopo alternativo; não trocam flags públicos nem
retomam filas. Reconstruir exige produtor habilitado: não reverte um desligamento
administrativo. Repetir enable preserva cursor e construção já em andamento.
Disable retira as gerações numéricas para coleta; dados de negócio não são
apagados. Reenable constrói outra geração após as mudanças feitas no intervalo.

O bootstrap lê o ledger aplicado por PK em páginas. Inserções tardias abaixo
do cursor, correções, exclusões e mudanças de pertencimento compensam a parte
já contabilizada na mesma transação de aplicação/ack. Pacote antigo sem
`report_v` é enfileirado pelo replay normal, em lote: o cursor não cruza o
primeiro buraco e linhas posteriores conhecidas não são somadas antes da hora.
Não é uma re-leitura integral do inventário de domínio, nem trabalho em GET ou
startup. Migração cria somente as tabelas e move posições V8 conhecidas do GC
para V9; conserva DONE/posições desconhecidas e controles/checksums antigos.

Páginas, inspeções/replay, checkpoints, EOF, coleta e tentativas revertidas
compartilham o orçamento Root. Há oportunidade reservada com limite 1, sem
prender o replay de que a construção precisa. Trabalho privado não força a
republicação de todos os projetos. Erro numérico/SQL invalida somente o vetor
privado e entra em backoff; aplicação/ack saudáveis continuam. Erro da coleta
tem estado separado e não invalida a geração ativa correta. Geração nova não
é iniciada enquanto houver retirada pendente, limitando o acúmulo de versões.

Política de archive e versão do núcleo são congeladas/assinadas por geração.
A troca do ponteiro é atômica após EOF. Leitura usa um JOIN único de ponteiro,
geração e célula, com corpo limitado, sem lacuna entre cabeça e GC físico.
Namespace, cohort, cobertura, estado, hash, tipos e invariantes numéricos são
verificados. Ausência de célula é zero apenas em geração completa; dados
indisponíveis/incompatíveis nunca iniciam cálculo, escrita ou fallback.

Reconstrução global copia apenas a intenção habilitada, não células, totais ou
cursores. A candidata constrói seus próprios vetores; validação aguarda cobertura
habilitada e a coleta por namespace remove somente os dados da candidata/retirada.
Diagnóstico ADMIN mostra cabeçalhos e até três gerações, sem corpos de política,
pacotes de objetos, chaves ou credenciais.

Validação local do schema 48: migrações/coleta **171/445,47s**; CLI e regressão
financeira administrativa **52/4,24s**; vetores ampliados **26/644,20s**;
equidade sob tráfego contínuo **2/80,88s**; clone/reconstrução/descarte isolado
e bloqueio de reenable implícito **4/141,16s**. Regressão ampliada Root,
leitores, cobertura e cutover: **215/646,60s**, incluindo PostgreSQL com 100 mil
objetos/dez leitores. Após o último ajuste do deadline, replay/equidade/prazo
foram revalidados: **6/111,49s**. Nenhum ignorado e quatro avisos preexistentes
por execução; grupos sobrepostos, não somar. O ajuste evita iniciar outro
trabalho privado depois de o vetor consumir o prazo. São evidências locais,
não regressão integral da revisão nem aceite da VM. XMLs locais:
`/tmp/raijin-report-vectors-root-compatibility-48.xml` e
`/tmp/raijin-report-vectors-final-budget-48.xml`.

**O relatório completo ainda não foi migrado por esta unidade.** Não registrar
um builder que chame o cálculo legado inteiro nem promover wave-report antes
de fechar cabeçalho, diagnóstico de evidências e históricos paginados. Os
consumidores existentes permanecem com seus contratos e ações preservados.

#### Integração do cabeçalho e amostra de falhas — em validação local

O serializer de relatório agora tem um adaptador **somente no contexto privado
do builder**. Compõe contagens/bytes/archive/integridade a partir da geração de
vetores e dos contadores aplicados; obtém extremos por seeks nos fatos. Inclui
falhas de tarefas, requisições Batch, intervalos vazios e reaprovação. Confere
objetos/bytes entre as duas projeções antes de compor. Integridade mantém os
predicados independentes do contrato legado, inclusive possível sobreposição.
Contador ausente/corrompido/incoerente não chama o SQL legado para preencher.

O cabeçalho seleciona apenas faixas reservadas de dimensões numéricas, não todas
as células da wave nem suas dimensões crescentes `attempt:<id>`. Faixas usam
limites de letras mais validação do prefixo: `':' < ';'` não é uma suposição
válida na collation `en_US.utf8` do PostgreSQL de testes. Envelope de 256 células
por faixa e 16 KiB por pacote; excesso é indisponibilidade explícita, nunca soma
parcial. O futuro driver do relatório não deve usar essa proteção como licença
para esconder históricos ou promover uma composição incompleta.

Além de `all:`/tarefas FAILED, o cabeçalho privado lê duas faixas limitadas para
READY e RUNNING. Compõe dois contadores: qualquer tarefa pendente da wave e
apenas SUBMIT_BATCH_RESTORE/POLL_RESTORE pendentes. A indicação
`can_retry_evidence` preserva os predicados distintos do contrato legado:
diagnóstico comum bloqueia diante de qualquer tarefa pendente; reaprovação
considera apenas as duas tarefas de restore. Não enumera o histórico nem
consulta a tabela `tasks` durante a composição para responder essas perguntas.
Uma alteração só muda o indicador depois de aplicada pelo Root, mantendo a
mesma revisão dos demais contadores. Isso não é autorização de execução:
comandos operacionais continuam validando o estado real antes de agir.
Matriz de diagnóstico/reaprovação, tipos/estados pendentes e isolamento por wave:
**22 aprovados/572,98s**, `/tmp/raijin-report-pending-task-hints.xml`, incluindo
EXPLAIN real das quatro faixas no PostgreSQL com 10000 dimensões de tentativas
que não pertencem ao cabeçalho; sem forçar plano nem enumerá-las. Prova de
avanço somente após consumo pelo Root: **2 aprovados/72,42s**,
`/tmp/raijin-report-hint-applied-revision.xml`. Não é aceite do leitor completo.

A amostra fixa existente de até mil falhas usa o índice derivado por wave/estado
e detalhes por PK em lotes de no máximo 512. Preserva ordem descendente de ID,
agrupamento e até cinco referências por motivo; não copia texto de provedor para
o ledger. Essa amostra não é uma contagem de todas as falhas. A regra de
reaprovação continua apenas informativa; decisões de restore continuam no
caminho operacional original.

No navegador, resumo, timeline, diagnóstico e evidência de transferência
reutilizam a mesma resposta: abrir o relatório não solicita três versões
sucessivas do mesmo endpoint. Objetos continuam em sua consulta separada e
limitada; o JSON manual contém a resposta usada nos blocos da tela.

Não há leitor `wave-report` registrado/promovível nesta etapa: históricos,
diagnósticos Batch e publicação coerente do documento inteiro ainda precisam
ser fechados. O GET público mantém o caminho anterior até a migração completa.

Busca seletiva com dez mil dimensões de tentativas e divisão dos mil IDs:
**3 aprovados/53,74s**, nenhum ignorado, quatro avisos preexistentes. O plano
natural PostgreSQL usa índices sem Seq Scan/Sort/Aggregate nem descarte amplo
por filtro; não foi forçada uma escolha de planner. A verificação é do
cabeçalho/amostra, não do histórico e diagnóstico completo ainda pendentes.

### Troca explícita de geração — sobre schema 38

- `start-rebuild`, `cancel-rebuild` e `promote-rebuild` são comandos CLI
  administrativos, confirmados e admitidos pela mesma barreira de manutenção.
  Não há troca automática nem endpoint que aceite escolher um namespace.
  A reconstrução preserva exatamente o coorte de captura já configurado.
- A promoção exige execução exata, schema/gerações compatíveis, prova READY de
  todos os escopos, nenhuma prova pendente/erro/divergência, snapshots com
  metadados válidos, heartbeat recente e ausência de falha corrente. Recheca
  entradas/fatos/gerações/painéis/relógios sob o advisory lock; não confia apenas
  no READY observado anteriormente. Erro histórico já recuperado é preservado,
  mas não é tratado como falha corrente.
- Ponteiro, revisão `max(ativa,candidata)+1`, retirada do slot privado, resultado
  e checkpoint RETIRED são confirmados juntos. Inbox canônico e flags lógicos
  não mudam; flags individuais de reversão também permanecem. Nenhuma tarefa,
  lease, pausa, drenagem, restore AWS ou configuração de domínio é alterada.
- Snapshot incompatível não é reaproveitado só porque o JSON está idêntico:
  publicação repara revisão/contrato/geração inválidos. JSON antigo danificado
  de painel temporal também não impede sua substituição válida.
- Namespace anterior fica disponível por 300s por padrão (CLI aceita 60–86400s)
  para requisições em andamento; depois o worker o coleta em páginas. Leitor RR
  conserva sua visão MVCC mesmo após GC. Produtor RR antigo e commits posteriores
  à checagem continuam no inbox estável, consumido pela nova geração.
- O novo namespace registra importação limitada de seu histórico derivado:
  até completá-la, expõe `STALE/TRANSFER_HISTORY_UPGRADE_PENDING`, nunca zeros
  substitutos. Máximo histórico protegido, último inventário completo e flags
  permanecem disponíveis. Não é uma nova varredura dos objetos.
- Um RESYNC público é entregue após commit se houver leitores públicos
  promovidos. Rollback/repetição não emite outra troca; flags exclusivamente
  de segurança ADMIN não geram sinal no stream compartilhado. Após a troca,
  reversão não é um flip ingênuo para o namespace antigo: usar flags explícitos
  de leitor ou reconstrução futura; cancelamento só é permitido antes da troca.
- Diagnóstico ADMIN/CLI mostra execução, provas e limpeza com amostras de até
  vinte por estado e limites inferiores, sem COUNT, validação ou rebuild por GET.
- Evidência inicial: **27/104,57s** para ponteiro/rollback/GC/barreira, depois
  **41/125,79s** incluindo SSE, commits concorrentes, CLI e diagnóstico ADMIN.
  Reparo/saúde: **34/76,19s**; comando bem-sucedido, ID errado, repetição, lock
  ocupado e SSE anterior: **4/10,37s**. Grupos sobrepostos, nenhum ignorado,
  PostgreSQL habilitado, quatro avisos existentes. Integração final:
  **276/426,97s**, nenhum ignorado, incluindo comandos/captura/validação/limpeza,
  reparos/flags/leitores/migrações. Nada foi executado na VM; isso não encerra o
  plano inteiro nem substitui a regressão completa congelada da nova revisão.
- Migração de cursor v38 referencia políticas históricas V1/V2 congeladas, não
  a allowlist corrente de uma revisão futura. Adicionar tabelas na próxima
  migração exige V3 e tradução explícita; não altera o significado de um upgrade
  histórico. A confirmação de cancelamento continua sem apagar projeções: seu
  único DELETE síncrono permitido é a liberação do token de manutenção.

### Validação retomável da candidata — schema 38

- Controle e fila de provas por execução/escopo, com paginação por PK. A
  enumeração une duas páginas limitadas de snapshots usando a ordenação do
  próprio banco; depois inclui flags promovidos mesmo sem snapshot publicado.
  Não usa OFFSET crescente nem enumera inventário/backlog no startup ou GET.
- Publicações, remoções e reassociações de snapshots invalidam a prova na mesma
  transação, incluindo a chave antiga. Mudanças nos flags lógicos reiniciam a
  enumeração. Rollback não deixa invalidação confirmada; outro namespace não
  interfere. Versão de mutação impede declarar READY sobre prova concorrente
  anterior. READY não é autorização suficiente para uma futura troca.
- Os dois builders são comparados na mesma referência temporal. Normalização
  só ignora o UUID interno de inventário em caminhos conhecidos e zeros de
  mapas esparsos definidos. Inteiros/bytes continuam exatos, inclusive acima de
  2^53; apenas ruído numérico limitado de campos float é tolerado. Ausência de
  campo obrigatório, identidade, status, data ou contagem diferente não é aceita.
- Comparação fundamental é pura: não observa/repara cabeças de inventário.
  O executivo usa células/membros preservados e metadados, não toma o snapshot
  antigo de source como referência: um JSON antigo danificado não impede
  reconstruir corretamente seu substituto.
  Painéis preservam a barreira contra leituras brutas e escritas no domínio.
  Correspondência publica o resultado privado e a prova atomicamente, sem SSE.
  Divergência/erro mantém a ativa e recebe recuo; diagnóstico só guarda código
  sanitizado e hashes, não payloads de erro/credenciais. Política é versionada.
- Captura/baseline, entradas, fatos/pertencimento, gerações, recuperação de
  eventos, trabalhos de painel (inclusive em recuo futuro), relógios vencidos e
  importação do histórico precisam estar resolvidos nos dois lados. Backlog
  operacional de transferência não é esvaziado por essa validação.
- O validador usa apenas sobra do mesmo lote/relógio/token/lock do consolidador,
  uma comparação ou página por unidade. Manutenção e suspensão o congelam.
  Escritores derivados abrem READ COMMITTED no PostgreSQL para observar metadados
  novos após o lock; não alteram o Engine nem o isolamento dos produtores de
  domínio. O adaptador SQLite inicia a transação externa explicitamente antes
  de savepoints, evitando confirmação prematura no modo legado do pysqlite.
- GC versão 2 remove provas em páginas antes do controle privado e mantém
  somente o pequeno resultado com os vinte resultados de limpeza. Migração
  reconhece posições v1 conhecidas; contratos/posições desconhecidos não são
  reinterpretados. Nenhuma carga ou reconstrução é iniciada pela migração.
- Na entrega inicial `e278fd7`, o validador ainda não tinha comando público de
  troca. O protocolo CLI seguinte está descrito acima; promoção/aceite reais na
  VM e leitores/relatórios restantes continuam pendentes.

### Cancelamento, limpeza e flags lógicas — schema 37

- Cancelamento identifica a execução exata e só registra intenção. O worker
  interrompe o espelhamento e apaga dados privados em páginas, sob o mesmo
  token/lock/orçamento. A geração ativa, os originais e seu processamento não
  são cancelados. Espaço só é reutilizado após a limpeza terminar.
- Lista explícita de tabelas derivadas, seleção de PKs por namespace e cursor
  composto; não usa prefixo de nome nem DELETE/CASCADE de inventário inteiro.
  Exclusão e checkpoint são atômicos. Erro SQL volta ao savepoint e recebe recuo,
  sem desfazer trabalho ativo já aplicado. Manutenção/suspensão também param GC.
- O checkpoint guarda o hash versionado da lista/ordem de tabelas e da política
  de proteção canônica. Alterar esse contrato exige migração explícita do cursor;
  o worker não reinterpreta um índice antigo sob uma lista nova.
- Histórico/recibos de cópia nunca entram na lista de limpeza. Se o namespace
  antigo for também o canônico, inbox, barreiras de pertencimento e flags de
  leitura permanecem. Alvo ativo/alias/controle privado de outra execução são
  recusados antes da exclusão. Retenção dos resultados de limpeza: vinte recentes.
- Flags de promoção/reversão pertencem ao namespace lógico imutável, não à
  geração física. Getter só lê; promoção/reversão continuam comandos validados,
  sem alterações de autenticação ou decisões de transferência. `False` explícito
  por entidade continua prevalecendo sobre `True` global.
- A migração normaliza **uma vez** os flags efetivos de um namespace físico
  experimental anterior, se existir, sem inventário/backlog. Reinstalar captura
  ou migrar de novo não copia de volta flags antigos nem desfaz reversões.
- Testes locais iniciais: **21/67,81s** de limpeza; **80/149,76s** com preparo/
  migrações; **52/79,96s** de limpeza/flags/migrações, grupos sobrepostos e
  revisões sucessivas. Seek PostgreSQL sobre 10 mil células derivadas + falha SQL:
  **2/4,72s**, PK usada, sem Seq Scan/Sort/Aggregate. Nenhum ignorado, quatro
  avisos existentes. Integração final ampliada é registrada separadamente.
- Contratos finais após a proteção de versão da limpeza: **54/99,93s**, nenhum
  ignorado, PostgreSQL habilitado; inclui os testes de flags/migração. Grupo
  sobreposto aos anteriores, não somar.
- Integração ampliada anterior ao fence adicional: **317/495,19s**, nenhum
  ignorado, PostgreSQL habilitado, quatro avisos existentes. O grupo de 54 acima
  cobre a alteração final do contrato do GC; regressão congelada completa segue
  separada. Nenhuma operação na VM ou ativação de leitor por esta validação.
- Esse estágio inicial ainda não tinha start/cutover público. As etapas de
  validação e CLI seguintes estão acima; aceite operacional continua pendente.

### Preparação durável da geração substituta — schema 36

- A entrega inicial era uma primitiva interna, anterior ao protocolo CLI
  descrito acima. A migração só cria controle/checkpoints vazios. Nem
  abrir a console nem iniciar a API/worker solicita uma reconstrução.
- A solicitação interna cria o controle privado e checkpoints sem ler objetos
  ou backlog. Coorte congelado e membros do último inventário completo são
  copiados por cursor, mesmo com discovery parcial ou objetos já removidos.
  Totais são recalculados dos membros preservados, não de caches anteriores.
- GC segura gerações aposentadas antes de enumerar as sources; depois mantém
  apenas os pins necessários. Assim a limpeza não passa à frente da cópia.
  Expansão do coorte/rebuild da source não atravessa uma substituição integral.
- Antes do ack ativo, identidades aplicadas são espelhadas transacionalmente no
  inbox da candidata. Duplicatas coalescem; falha/rollback não deixa só um lado
  confirmado. Recibos transitórios não são duplicados: a evidência histórica
  protegida do schema 35 desperta as sources correspondentes.
- Ativa, preparação e candidata compartilham transação, advisory lock, token
  de manutenção, lote e relógio de preparação. Atendimento reservado e ordem
  rotativa evitam fome, inclusive com lote unitário e backlog contínuo. Não é
  um segundo worker. SQL/flush ainda têm os limites atômicos documentados.
- Falha da candidata ou de sua preparação volta ao savepoint privado e aplica recuo; trabalho ativo
  já confirmado na unidade pode prosseguir. Diagnóstico contém só tipo/código,
  nunca SQL, nomes de objetos ou credenciais. Mudança incompatível do schema
  abandona a candidata, sem interromper o processamento ativo.
- Etapas seguintes complementam cancelamento/GC, flags lógicas, validação e
  troca explícita. Não interpretar a fundação isolada como aceite operacional.
- Validação: **113/144,24s** de preparo/contexto/captura/evidência/migrações/
  manutenção; depois **35/68,89s** com isolamento adicional de falhas no preparo,
  **2/5,69s** com erros SQL reais recuperados por savepoint no PostgreSQL, e
  **170/310,47s** de modelos/painéis/inventário/fila. Grupos sobrepostos e
  revisões sucessivas; não somar. Nenhum ignorado, quatro avisos existentes.
  A regressão integral da revisão atual é separada e não equivale ao aceite F5.

### Evidência transacional de última cópia — schema 35

- Com captura ativa, o produtor registra recibos independentes na mesma
  transação da cópia concluída. Guardam somente IDs da source/objeto e data
  conhecida: nenhuma chave de objeto, credencial ou mensagem. Não atualiza
  contador compartilhado por source, evitando um hotspot entre cópias.
- A captura também preserva a data anterior antes de limpá-la, substituí-la,
  reassociar ou excluir o objeto. Assim um sucesso transitório não depende de
  a imagem TRANSFERRED ainda existir quando o consumidor chegar. Adoção sem
  evidência de cópia não inventa data. OFF continua sem captura por objeto.
- A lane ativa dobra os máximos por source e remove os recibos consumidos na
  mesma transação do ack. Rollback conserva o recibo e o inbox; IDs tardios
  abaixo de um ID já consumido não são descartados. Recibos não viram ledger
  ou fatos permanentes por transferência. Progresso/heartbeat não os multiplica.
- `console_transfer_history` retém um inteiro Unix UTC por source. É evidência
  histórica protegida, não cache descartável na reconstrução de geração.
  Alterá-la desperta a source mesmo se o objeto já desapareceu. Serializadores
  não podem escrevê-la; o candidato privado não dobra nem apaga recibos comuns.
- Upgrade registra checkpoints para importar máximos já conhecidos do modelo
  anterior. A importação é por páginas retomáveis no orçamento existente,
  nunca por scan do inventário no startup/GET. Durante o preparo, preserva o
  inventário completo e sinaliza `TRANSFER_HISTORY_UPGRADE_PENDING`/STALE.
  Não recupera datas apagadas antes da captura sem evidência remanescente.
- O histórico é por PK global da source neste banco lógico único; não ativa
  multi-tenancy. GC futuro deve excluir essas tabelas de evidência da lista de
  projeções descartáveis. Continua sem comando online de rebuild/cutover.
- Validação local: contratos/captura/contexto/migração **74/78,28s**;
  modelos/painéis/inventário/fila **170/275,01s**; recibos e corridas PostgreSQL
  **51/86,96s**, com um ensaio 100 mil não selecionado; asserções finais de
  limpeza/guard **8/11,52s**. Nenhum ignorado, quatro avisos FastAPI existentes.
  Grupos sobrepostos, não somar. Regressão integral congelada de `9b80714`:
  **1193/944,06s**, PostgreSQL/Chromium/100 mil habilitados, nenhum ignorado.
  Não cobre a preparação do schema 36 posterior; nenhuma ativação na VM.

### Outbox canônica e namespace substituível — schema 34

- Produtores gravam sempre na identidade de captura original; a geração física
  publicada pode ser outra. `capture_tenant_id` é inicializado uma vez e protegido
  no próprio banco contra mudança/NULL acidental. Uma transação REPEATABLE READ
  anterior à adição/preenchimento usa o tenant antigo como fallback, isto é,
  o mesmo inbox estável. Não depende de o escritor enxergar o novo controle.
- O consumidor ativo drena tanto o inbox canônico quanto sua fila interna;
  candidato privado consome somente sua própria fila. Página limita linhas
  travadas e reserva atendimento interno, inclusive quando cabe só uma entidade
  por unidade. Identidade duplicada é compensada uma vez; ack apaga somente
  entradas efetivamente selecionadas, nunca uma entrada homônima não travada.
- Barreiras de pertencimento/inventário, recuperação de eventos, promoção,
  diagnóstico e atraso enxergam ambos os namespaces. São seeks separados de
  prefixo fixo; diagnóstico continua limitado, sem COUNT de histórico. Nenhuma
  nova consulta ao inventário é introduzida no HTTP.
- Upgrade acrescenta só um campo na tabela pequena de controle e reinstala
  captura; preserva flags, versões e snapshots. Sem replay de objetos no startup,
  sem índice novo sobre tabelas grandes, com timeouts de lock/SQL. Guard não é
  recriado em instalações repetidas: DROP TRIGGER no controle bloquearia um
  leitor antigo e inviabilizaria a atualização online.
- Essa rota de captura/ack foi complementada no schema 36 acima com
  encaminhamento antes do ack, pins/cópia e orçamento compartilhado. Ainda não
  é uma API pronta: cancelamento/GC e promoção validada/atômica estão pendentes.
- Validação posterior à correção do lock: **66 aprovados/106,21s**, nenhum
  ignorado e um ensaio de 100 mil explicitamente não selecionado nessa repetição;
  **43/34,79s** de contratos, migração e concorrência e **346/95,57s** de API,
  operação/manutenção/tarifas. Grupos sobrepostos, não somar; quatro avisos
  FastAPI preexistentes. A regressão integral congelada de `147272a` passou
  depois em **1160/1105,68s**, PostgreSQL/Chromium/100 mil habilitados, nenhum
  ignorado. Não cobre o schema 35 posterior.
- A reprodução TRANSFERRED→DELETE antes do consumo revelou perda do timestamp
  no schema 34. O journal transacional do schema 35 acima corrige esse caso;
  não usar o max da imagem atual como substituto de evidência histórica.

### Preparação da reconstrução integral: contexto privado

- Primitiva de isolamento, **não um comando de reconstrução pronto**: contexto
  padrão continua no controle ativo 1; contexto privado fixa controle 2, sem
  valor vindo de requisição. Não cria segundo worker, candidato ou carga no
  startup. A primitiva de contexto foi entregue sem migração no schema 33;
  a separação da captura descrita acima é uma ampliação posterior/schema 34.
- Candidato testado separadamente não altera controle/snapshot ativos, inclusive
  em rollback. Seu erro é sanitizado e pertence ao próprio controle. Cohort em
  cache é ligado à transação e ao contexto. Contexto não vaza por exceção/nesting,
  thread ou tarefa assíncrona. Ambos os controles usam o mesmo lock global.
- Publicação privada não chega a NOTIFY/SSE; alterações administrativas de
  captura/promoção/suspensão são recusadas dentro desse contexto. Leitores
  públicos não ganham seletor de tenant/slot.
- **122 testes/127,72s** de modelos/escopo/painéis/integração e **9/6,79s** de
  contexto, incluindo PostgreSQL; nenhum ignorado, grupos sobrepostos, quatro
  avisos FastAPI preexistentes. Não é evidência do protocolo ainda pendente.
- Schemas 34–36 acima acrescentam captura canônica, deltas antes do ack,
  histórico retido e preparação retomável no orçamento compartilhado. Falta
  cancelamento/GC e promoção atômica; não trocar tenant manualmente para simular
  uma reconstrução concluída.

### Inicialização progressiva e estabilidade da saúde

- Removida a cadeia de wrappers de `loadHealth`: um coordenador dispara operações,
  observabilidade, estado publicado pelo timer do host e painéis visíveis sem
  dependência entre as respostas. O catálogo não bloqueia os cards. O bootstrap
  começa somente depois de instalar todos os módulos; navegar na Queue não
  consulta resumo/inventário de uma source oculta.
- CPU/memória vêm da amostra do host; taxas/restores vêm do snapshot de operações.
  Os seis cards e suas unidades/ajudas são preservados. Ausência, serviço com
  estado desconhecido e amostra malformada não viram zero nem serviço parado.
  Falha de um painel conserva os demais e a última informação válida, com aviso
  inline único e recuo exponencial, sem repetir toast a cada polling.
- Host é global, compartilhado entre projetos; domínio é isolado/cancelável por
  projeto. Resposta tardia não troca o projeto visível. Mesmo payload não
  reconstrói DOM; alterações de taxas não refazem saúde. Foco por identidade,
  detalhes abertos e rolagem interna são preservados em atualizações legítimas.
  Nenhum botão de cancelamento é focado por posição após outro job desaparecer.
- Discovery mantém os nove campos, histórico, checkpoint/ETA, cancelamento e
  foco no job escolhido, com rolagem inicial única. Cada painel tem seu próprio
  leitor/recuo. Feed diário de tarefas/eventos usa leitores independentes, mas
  seus filtros/índices no backend e a central de notificações ainda são frentes
  separadas: `LIMIT` sozinho não comprova custo limitado.
- Inventário completo de backups, retenção/headroom, datas e serviços continuam
  disponíveis. Apenas a idade da mesma amostra não reconstrói esse inventário.
- Confirmação de backup ausente conta duas amostras distintas do timer, não
  chamadas de renderização. Releitura da mesma amostra não cria um falso alerta;
  a primeira amostra de backup conhecido reinicia a confirmação. Rodapé continua
  recebendo os sinais já carregados, independentemente de dispensar o aviso superior.
- Evidência local final: **569 testes aprovados, nenhum ignorado, 85,03s**, incluindo
  PostgreSQL/Chromium, contratos, autenticação e manutenção. Inclui smoke da
  página completa, ordem real dos assets e catálogo mantido em voo.
  Sintaxe dos vinte scripts inline e assets validada; quatro avisos FastAPI
  preexistentes. Contratos estáticos antigos foram atualizados para conferir os
  módulos externos; comportamento de cancelamento/isolamento é testado no browser.
  Não representa aceite da VM nem conclusão dos demais leitores.

### Central de notificações: histórico estável

- O refresh não esvazia a lista: conserva conteúdo, foco no evento/ação e rolagem
  enquanto lê a primeira página. Payload idêntico não recria os artigos. Evento
  removido não transfere foco para outro evento na mesma posição.
- Paginação manual de vinte eventos mantém as páginas anteriores, cursor e
  capacidade de tentar novamente após falha. Background não volta à primeira
  página quando o operador abriu mais histórico. Cursor repetido não duplica
  eventos nem deixa o botão avançar indefinidamente.
- Projeto, idioma, gravidade e período compõem o contexto. Troca de contexto
  limpa os dados antigos e aborta a requisição anterior; resposta tardia é
  descartada mesmo se ignorar o abort. Aba/painel oculto não consulta histórico;
  ocultar a aba cancela a leitura em curso.
- Requisições iguais são coalescidas; falha gera aviso inline único, conserva
  dados e cursor, com backoff em background. Retry manual ignora esse backoff.
  Resposta inválida não vira histórico vazio. Links de source/relatório e filtros
  existentes permanecem. Mensagens e identidade de evento são escapadas.
- Essa alteração é de ciclo de leitura/UX. O backend `/api/events` ainda exige
  a revisão de índices/cursores da matriz; não afirmar que filtros crescentes
  ficaram baratos somente por paginar vinte resultados.
- Rodapé usa os sinais conhecidos sem aguardar o host; ausência inicial e
  serviço em transição não viram comunicação perdida/serviço parado. Mantém
  avisos reais de indisponibilidade e parada explicitamente observadas.
- Validação final integrada: **582 aprovados, nenhum ignorado, 97,23s**,
  PostgreSQL/Chromium habilitados e quatro avisos FastAPI preexistentes.
  Inclui doze cenários reais da central e smoke do HTML completo; sintaxe dos
  vinte scripts inline e assets aprovada. Não é aceite de produção.

### Configuração de tarifas: GET sem escrita

- `pricing_for_read` consulta a configuração por conexão. Se ainda não existe,
  devolve os mesmos defaults validados do formulário/PUT em objeto transitório:
  taxas desconhecidas continuam `null`, sem inserir linha, fazer flush/commit
  ou inventar uma data `updated_at`. O GET desconhecido mantém 404.
- A estimativa existente usa esse leitor para obter preços, evitando criar
  configuração como efeito colateral. PUT conserva persistência, evento de
  auditoria, referência, data real de alteração e conversão de unidades anterior.
- Não confundir essa separação com a migração completa de custos: a estimativa
  legada ainda enumera objetos, e seu produtor persistido/versionado permanece
  pendente. Consulta de tarifas públicas já usa o cache local; os refreshes cloud
  são comandos/processo interno, não trabalho introduzido por esse GET.
- Validação local: **536 aprovados/52,25s** nos contratos operacionais, frontend,
  tarifas e probe; **8/3,18s** de SQLite/PostgreSQL, com dois cenários de dez
  leitores concorrentes em transações PostgreSQL `READ ONLY` (defaults e salvo).
  Exatamente dois SELECTs por leitor, nenhum commit e nenhuma configuração
  criada pelos GETs. Grupos sobrepostos; não somar. Quatro avisos FastAPI já existentes.

### Indicadores privados de segurança — schema 33

- Captura transacional por identidade de usuário, sessão, tentativa de login e
  evento de auditoria. Coletor lê só colunas numéricas/temporais/enum necessárias
  por PK. Token/hash de sessão, senha, username, origem e mensagem não entram
  na contribuição. Chave de agrupamento de tentativas é novamente derivada
  com tenant; não reutiliza o hash original no snapshot nem em labels.
- Contadores de janelas inclusivas de 15 min e 60s saem por relógio próprio no
  primeiro microssegundo posterior à igualdade; sessão expira na igualdade do
  menor prazo idle/absoluto, como a autorização original. Revogação, exclusão,
  mudança de identidade e alterações de usuário compensam o estado anterior.
- Lockouts usam cruzamentos de limiar por grupo, não GROUP BY/HAVING em cada
  acesso. Publicação mantém `max(hard_lockouts,soft_lockouts)` do contrato anterior,
  não altera para soma/união. Builder lê somente duas células agregadas por PK,
  sem enumerar todas as identidades. Grupos vazios e relógios vencidos são retirados.
- O mesmo snapshot alimenta alertas ADMIN e os três indicadores de autenticação
  do Prometheus. `/metrics` também expõe disponibilidade, referência Unix e idade
  de cada família promovida; dados retidos não se apresentam como coleta atual.
  Família não promovida não é descrita como modelo publicado nessas séries.
- `bootstrap_required` combina o número persistido de administradores prontos
  com configuração local barata da API. Não congela o ambiente do controller.
  Middleware, throttling, CSRF, revogação e permissões continuam consultando o
  estado autoritativo; telemetria antiga não concede acesso a sessão revogada.
- Publicação privada não envia sequer sua cadência ao stream operacional comum.
  O refresh ADMIN já existente relê o snapshot leve, com referência de versão/data
  inline. Ausência é 503; não há recálculo por navegador nem fallback automático.
- Instalação OFF/opt-in, com captura ALL exigida para promoção. Upgrade 32→33
  instala apenas captura/checkpoints e mantém lock/statement timeout de 1s/3s;
  não lê histórico de autenticação no startup. O backfill compartilha orçamento
  da lane, é retomável e preserva cards já completos durante a expansão só de
  segurança, sinalizando `CAPTURE_UPGRADE_PENDING` até concluir.
- Guard do builder permite escrita só nas tabelas realmente derivadas, não em
  qualquer nome iniciado por `console_`. Também proíbe ler histórico de autenticação
  no serializer, para que uma dependência esquecida não restaure a varredura.
- Histórico/detalhes de sessões e auditoria ADMIN ainda exigem revisão de
  paginação/índices; esta entrega cobre indicadores, não esses leitores crescentes.
- Validação: **396 aprovados/76,19s** de integração/contratos, **72/110,95s**
  de leitores/HTTP/Chromium (inclui rollback e commit tardio PostgreSQL) e
  **39/41,38s** de autenticação/configuração/shell. Nenhum ignorado; grupos
  sobrepostos, não somar como contagem única. Quatro avisos FastAPI preexistentes.
  Sintaxe dos vinte scripts inline/assets aprovada. Não é aceite de produção.

### Observabilidade e risco de expiração — schema 32

- O DTO global completo de `/api/observability` usa contribuições compensáveis
  de tarefas, atividade e eventos; não consulta `objects`, fila, eventos ou
  tarefas originais no GET promovido. Acrescenta somente o disco local vivo.
  Captura ALL é obrigatória; não publica um zero global a partir de piloto parcial.
- O forecast conserva os predicados anteriores: expiração bruta mesmo sem
  pedido de restore, checkpoints somados e limitados por wave (não por objeto),
  taxa fresca de todas as sources ativas e prioridade por menor expiração.
  A propriedade do objeto não é presumida igual à da wave. Uma referência
  esparsa por objeto elegível fornece o mínimo por índice, sem novo MIN de inventário.
- Um clock derivado por wave acorda a faixa de risco de uma hora e a expiração;
  outro marca o deadline de submissão estritamente ultrapassado. O clock de
  forecast é entregue uma vez à outbox, atomicamente; rollback conserva ambos.
  Nenhum navegador ou consulta periódica por objeto é necessário. Tarefa de
  submissão READY/RUNNING, mesmo não sendo a mais recente, suprime deadline.
- O builder usa o adaptador derivado; preflight e demais chamadas operacionais
  continuam lendo estado autoritativo. Não altera política de restore/admissão,
  não inicia jobs nem cancela/reenvia solicitações aceitas pela AWS.
- Mudanças de pertencimento e reaplicação de recuperação de eventos preservam
  o último snapshot completo com motivo STALE. Mais de 512 waves candidatas
  recusa o novo painel, preservando o anterior; paginação/saturação permanece
  uma pendência transversal, não uma restrição nova à execução das waves.
- UI tem leitor global independente: versão publicada atualiza só seus cards,
  com recuo/aviso único; mantém detalhes e foco e não limpa seus números por
  troca de projeto. Somente valores visíveis mudam o DOM; a referência temporal
  e a versão continuam no aviso de disponibilidade do painel.
- Upgrade 31→32 reinicia só checkpoints dos codecs de objetos/waves e semeadura
  de painéis. Reaplicação controlada pelo orçamento ocorre depois, fora do startup;
  sem varredura ou alteração de dados operacionais na migração. Continua OFF/opt-in.
- Cadeia de saúde inicial/manual, detalhes de evidências, autenticação de
  `/metrics`, séries, custos e artefatos grandes continuam no plano integral.
- Validação local: **74/187,54s** para painéis/upgrade/forecast final (dois casos
  PostgreSQL), **311/48,14s** para contratos operacionais existentes, e grupo
  anterior de UI/forecast **37/50,39s** com Chromium. Grupos sobrepostos,
  nenhum teste ignorado nessas execuções. Dois scopes antigos de teste foram
  ajustados para a família global e repetidos; rodada com falha não é verde.
  Sintaxe dos vinte scripts inline/assets válida; quatro avisos FastAPI antigos.

### Eventos recentes e recuperação — schema 31

- A janela global de falhas/retries de 24h tem contribuição compensável por
  evento, inclusive eventos sem source/wave. Categoria é enum fechado; o
  coletor busca somente o prefixo necessário da mensagem por PK. O corpo não
  vai para o ledger. Eventos irrelevantes recebem só o marcador de codec.
- Recuperação segue a data da última tarefa aplicada por wave, com comparação
  estrita posterior ao evento. READY/RUNNING/SUCCEEDED do mesmo polling não
  reinscrevem o histórico. Commit de tarefa mais antiga não substitui a atual.
- Mudança do corte cria `console_event_recovery_jobs`; inscrição de IDs recentes
  e marcas `console_event_recovery_pending` compartilham transação/orçamento
  com contribuições e ack. `EXISTS` indexado por wave, em páginas de até 256
  candidatos, evita percorrer todos os seus eventos apenas para criar um job.
- Reaplicação é por cursor e alterna waves pelo último atendimento, inclusive
  com relógio congelado. Novo corte reinicia o cursor; exclusão, mudança e ack
  compensam os valores anteriores. Expiração de 24h acorda a identidade original
  do evento, não aliases de lookup nem tarefas operacionais.
- O consumidor dependente não recebe totais intermediários: aguarda tarefas
  conhecidas ainda não aplicadas, inscrições e acks. O protocolo de publicação
  mantém o último snapshot com `EVENT_RECOVERY_PENDING`, sem backoff de erro;
  último ack desperta só preparações concluídas e conserva recuo de erros reais.
- Diagnóstico ADMIN/CLI contém amostras de até vinte jobs/eventos/cortes e uma
  sentinela, não `COUNT` de histórico. Maintenance usa a mesma lane já cercada;
  nenhum job cloud é cancelado ou reenviado por esses cálculos.
- Upgrade 30→31 cria só tabelas derivadas vazias e reinicia checkpoint do codec
  de eventos/semeadura. Não varre tarefas, eventos, inventário ou backlog no
  startup. Captura continua OFF/opt-in. São os mesmos insumos consumidos pela
  observabilidade do schema 32, sem criar outro consolidador.

### Operações e atividade — schema 30

- `/api/operations` tem snapshot global/projeto completo: totais de inventário
  operacional (todas as revisões, como antes), tarefas atuais/históricas, taxas
  fixas de 15s/300s, disponibilidade de restore, waves com lease e ocupação de
  workers. Não substitui o inventário gerencial congelado do executivo.
- Background lê células por source/wave, identidades esparsas de leases e
  metadados pequenos. Propriedade da wave, do objeto e do projeto durável da
  fila não são presumidas iguais. Instalação permanece OFF e promoção exige
  captura ALL, pois o piloto restrito não garante os vínculos cruzados da fila.
  Preload usa páginas de até 512 identidades, evitando uma ida ao banco para
  cada source; onze sources vazias/parciais usam uma única consulta às células.
- GET promovido lê o snapshot e acrescenta somente o envelope barato de disco
  local e presença anônima (tabela pequena com limpeza no heartbeat). Esses
  sinais vivos não pertencem à consolidação do inventário e são excluídos da
  comparação do DTO de domínio; nenhum contador/timestamp de domínio é ignorado.
  Os checks de disponibilidade fazem seeks limitados a um prazo derivado.
- Ausência publicada é 503 sem fallback pesado; mudança estrutural mantém o
  denominador anterior e avisa STALE. Mais de 512 waves com lease simultâneo
  sinaliza saturação e mantém o último painel completo, não trunca totais.
  Nenhum limite novo é aplicado à admissão ou execução das transferências.
- Um heartbeat que não muda números conserva versão, ETag e referência temporal.
  Expiração de janela ou amostra fresca atualiza os contadores sem navegador.
  Upgrade 29→30 só reinicia a semeadura dos painéis, sem replay de objetos nem
  consulta ao backlog no startup.
- Publicação de operações relê somente cards; o timer do host tem leitura
  independente e global, sem depender do projeto. Idade do mesmo snapshot não reconstrói o
  DOM. Falha preserva os números com aviso único/recuo, sem toast recorrente.
- A integração do schema 32 acrescenta o consumidor independente de observabilidade.
  Inicialização/manual e renderização diária foram separadas posteriormente;
  consultas do feed de tarefas/eventos continuam no escopo de revisão de índices.
- Validação final focada: **331 aprovados, nenhum ignorado, 174,01s**, Chromium
  e PostgreSQL habilitados; quatro avisos FastAPI preexistentes. Antes houve
  duas expectativas novas incorretas (busca limitada de saúde e arredondamento
  de Mbps) e uma ordem de chamadas SSE ajustada. Só a repetição concluída é
  evidência verde. Sintaxe dos vinte scripts inline/assets aprovada.

### Insumos temporais das métricas — schema 29

- Contribuições por objeto mantêm contagem/bytes transferidos em 300s, bytes
  de objetos pequenos concluídos em 15s, restores de arquivo em 300s, taxa de
  amostra fresca em 120s e presença booleana de checkpoint multipart. Não
  duplicam chaves de objetos, IDs de upload ou mensagens do provedor.
- Janelas seguem os predicados anteriores, incluindo igualdade no corte e
  evidência de transferência mesmo após mudança do estado do objeto. Bytes
  são inteiros exatos; taxa não é convertida em bytes entregues. O filtro de
  restore inclui os subtiers de Intelligent-Tiering e não inventa um pedido.
- Cada objeto recente mantém só o próximo despertar temporal em índice
  esparso. Expiração reinsere sua identidade original na outbox; compensação,
  relógio seguinte e ack fazem parte da mesma transação. Nenhum navegador é
  necessário para as janelas avançarem. Eventos antigos saem desse índice.
- Células `activity` por source/wave e `activity-source:<id>` por wave conservam
  os dois eixos de propriedade para leituras de taxa e operação. Revisões
  históricas não são descartadas quando o contrato anterior também as contava.
  Reassociação/exclusão compensa a célula anterior antes de contribuir na nova.
- Upgrade 28→29 reinicia apenas o checkpoint do codec de objetos e a semeadura
  dos painéis derivados, sob captura ativa. O ledger é percorrido por PK/lotes
  e a atualização usa a outbox compartilhada; não há backfill no startup.
  A base permanece OFF/opt-in e os leitores ainda não migrados de operações,
  observabilidade e séries continuam pendentes, não liberados por esse codec.
- Rodada ampliada local: **147 aprovados, nenhum ignorado, 235,69s**, PostgreSQL
  e Chromium habilitados. Inclui compensação por propriedade/revisão, cortes
  temporais exatos, ausência de scan no upgrade, orçamento compartilhado e
  rollback de relógio/ack. Quatro avisos FastAPI preexistentes. A primeira
  rodada teve 56/72,70s e está contida na ampliada, não é contagem adicional.

### Alertas e tarefas atuais — schema 28

- A tarefa de maior ID por wave, entre as contribuições aplicadas, determina a
  falha atual. Alterar ou concluir um commit de tarefa mais antiga não substitui
  essa identidade. Exclusão da tarefa mais nova recompõe a anterior por seek
  indexado; waves concluídas/superseded não geram falha acionável.
- Uma contribuição privada `task_heads` por wave mantém contadores de tarefas,
  falhas atuais/repetidas, retries e leases vencidos. Não é tarefa operacional,
  não entra na outbox e não armazena texto de erro. O proprietário vem da wave
  aplicada; reassociá-la não exige reescrever todo o histórico de tarefas.
- O ticker mantém o contrato anterior: sources arquivadas não contam; stall
  conta leases associados ao objeto, não uma amostra limitada. `POLL_RESTORE`
  continua sendo polling, não retry de falha pelo número de tentativas.
- Prazos de lease e ausência de progresso agendam releitura limitada da
  identidade original, mesmo sem navegador aberto. O predicado estrito de
  vencimento não perde o despertar quando o relógio coincide com o prazo.
  Aliases de lookup de tarefa não são donos de deadlines nem entidades de fila.
- Upgrade 27→28 altera somente revisão e checkpoints pequenos, se a captura
  estiver ativa. O codec das tarefas é reaplicado pelo ledger/outbox em lotes;
  painéis são semeados novamente após essa preparação. Não há scan de tarefas,
  inventário ou backlog no startup, nem ativação automática de leitores.
- Publicação do ticker chama seu leitor diretamente, inclusive fora de Queue,
  sem passar pelo throttle do fallback SSE nem recarregar saúde/seletores.
  Esta entrega não encerra observabilidade, séries ou métricas de operações.
- Evidência final focada: **109 aprovados, nenhum ignorado, 394,39s**, com
  PostgreSQL efêmero, Chromium e cenário de 100 mil objetos; quatro avisos
  FastAPI preexistentes. Contratos de interface/publicação também repetidos:
  214 aprovados/12,05s (grupo sobreposto, não somar como casos únicos).

### Atualizações independentes dos painéis

- Publicação da fila não recarrega saúde, auditorias, seletores ou detalhes da
  source. Cada hint mantém seu projeto/source: a coalescência não combina o
  projeto de um evento com a source de outro. Até 256 hints distintos aguardam
  flush; excesso pede ressincronização. Tráfego contínuo não adia o flush
  indefinidamente.
- Um leitor independente por painel/projeto evita requisições simultâneas,
  cancela contexto anterior e descarta respostas atrasadas. Resposta idêntica
  preserva DOM/foco/detalhes; mudanças mantêm auditorias abertas. Erros conservam
  os dados, com um aviso inline e recuo entre 5s e 5min para tentativas de fundo.
  Troca de projeto mostra preparação, não os números do projeto anterior.
- Headers/publicações identificam leitores promovidos; eventos brutos não os
  fazem ler antes de a consolidação publicar. Uma resposta legada bem-sucedida
  retira essa supressão em rollback. Falha/304 e leitura de heads não simulam
  rollback. Reconexão/retorno à aba relê mesmo os leitores promovidos, pois SSE
  não reproduz hints perdidos.
- A atualização core de saúde não invoca a cadeia inteira da fila. Status e
  observabilidade ainda precisam migrar os seus cálculos; esta separação não
  deve ser confundida com conclusão desses modelos. Inicialização/ações manuais
  continuam carregando os painéis completos.
- Contadores de operações em andamento avançam no navegador, sem requests por
  segundo. CSV da source e modal executivo não provocam recarga do seletor em
  resposta à publicação; o executivo mantém a versão explicitamente aberta.
- Evidência local da revisão: **226 testes aprovados, nenhum ignorado, 21,28s**,
  Chromium e contratos da interface/fila. Inclui reconexão, escopo, rollback,
  fluxo contínuo, aviso único, preservação do detalhe e relógio sem fetch.
  Sintaxe de 20 scripts inline/assets validada; regressão congelada ainda distinta.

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
- `console_read_routes`: troca de leitor explícita por painel/escopo. Executivo,
  catálogos, source-summary, project-summary sem custos e waves disponíveis opt-in. Um snapshot ausente após promoção
  responde 503/Retry-After; não volta silenciosamente à consulta pesada antiga.
- Cobertura OCI gerencial = TRANSFERRED + VERIFIED + PRESENT_IN_DESTINATION
  dos membros da última geração completa, sem dupla soma de cópia e adoção.
  A visão operacional atual continua separada. Percentual ponderado por bytes.
  Objeto de 1 byte e totais acima de 2^53 permanecem exatos no servidor.
- Disponibilidade separada da idade: heartbeat saudável e nenhuma mudança antiga
  permitem manter AVAILABLE em snapshot sem mudanças há horas. Atraso global do
  tenant acima de 15s, erro, suspensão ou heartbeat acima de 60s resultam em STALE;
  o payload anterior continua disponível. Lag global é um limite conservador,
  não medição de atraso individual da source.
- Ausência de inventário é UNKNOWN/null, não zero. Zero conhecido é preservado.
  Enquanto houver mudanças pendentes da source o snapshot marca PARTIAL.
  **Decisão R01 aprovada em 02/12/2026:** preservar o último inventário completo
  no gerencial e expor o parcial separadamente. O schema 21 adiciona esse
  pertencimento; contrato de projeção 2, ainda opt-in e sem promoção na VM.

## Último inventário completo e parcial separado

`console_inventory_live` é um índice derivado por tenant/source/ID com payload
compacto das revisões atuais. Não é uma nova fonte de verdade. O consolidador
o mantém com a mesma outbox/ack do ledger. `console_inventory_bootstrap` permite
preenchê-lo em lotes a partir de uma instalação schema 20 já habilitada. Ledgers
antigos sem hash de identidade são atualizados por IDs pela outbox; não há uma
varredura de objetos nem carga de dados na migração/startup.

`console_inventory_heads` aponta para a geração ativa e para a candidata;
`console_inventory_generations` persiste cursor e totais; `console_inventory_members`
persiste pertencimento, bytes, tier, estado e hash de evidência da revisão.
Nenhum nome de objeto, ETag, credencial ou PAR é copiado para esse pertencimento.
O custo passa a incluir O(inventário atual + membros da geração ativa + candidata),
além do ledger. **Medir armazenamento e interferência antes de ativar na VM.**

Somente conclusão persistida (`DISCOVERED` com data de conclusão) e baseline
escoado habilitam a publicação. Ela aguarda também as mudanças pendentes da
source na outbox — não o esvaziamento do backlog de transferências. O candidato é enumerado por índice/cursor com
limite de lote, sem `COUNT/SUM` de inventário. Alterações abaixo do cursor entram
pela outbox. Na transação final, um share lock da source impede o início de outro
discovery de cruzar a publicação; ponteiro, resumo da source e resumo do projeto
mudam juntos. Cancelamento, falha e reinício nunca expõem metade do candidato.
Um novo discovery invalida o candidato anterior, não o último inventário ativo.

Durante rediscovery, bytes/tiers/pertencimento gerenciais permanecem congelados.
Confirmações OCI continuam evoluindo **somente para a mesma identidade/hash**;
uma nova revisão, mesmo com o mesmo tamanho, não confirma a anterior. Invalidação
explícita do mesmo objeto/revisão remove sua cobertura. Exclusão/supersessão
mantém a evidência previamente registrada do inventário congelado até a próxima
conclusão; não é uma nova verificação cloud de existência no destino.
Se a captura começar no meio de um discovery, sem geração completa previamente
publicada, o gerencial será UNKNOWN/null até uma conclusão observada; não se
reconstrói histórico inexistente a partir do parcial.

O contrato da source preserva a visão operacional atual e acrescenta `managerial`
e `partial_inventory`. O executivo usa apenas `managerial`; o parcial aparece
separadamente na linha da source, sem alterar denominador/percentual. O CSV atual
mantém seu formato, mas consome os mesmos valores gerenciais publicados.
Gerações retiradas são limpas por IDs em lotes, sem DELETE/cascade do inventário
inteiro. A retenção histórica de snapshots completos ainda pertence ao plano.

## Navegação compartilhada — schema 22

A migração instala também captura nos metadados de regiões AWS, scheduler de
projeto e snapshots de recuperação de wave. Assim, mudanças nesses campos não
dependem de outra alteração no inventário para invalidar o catálogo. Mantém OFF
em instalação OFF e preserva captura ativa em instalação já habilitada. Esses
triggers novos exigem a janela de DDL, mas não varrem nem alteram o inventário.

As respostas públicas são serializadas no consolidador e publicadas em
`console_read_snapshots` com scope `ui/<família>`. Os serializadores atuais
continuam definindo campos/status/ações. A sessão de construção substitui suas
consultas de inventário por células e fatos incrementais; uma guarda faz falhar
qualquer ramo esquecido que tente ler `objects`/`transfer_queue_items` ou escrever
domínio. Os comandos não entram nessa sessão: continuam validando o estado real.

`console_read_facts` mantém ownership, estado e marcos UTC por entidade pertinente, com
índices derivados para extremos e registros recentes. `console_read_facts_bootstrap`
atualiza ledgers anteriores por páginas/IDs e pela mesma outbox; aguarda o ack
da página antes de declarar a atualização concluída. Nenhuma dessas tabelas é
preenchida na migração/startup. O custo é O(entidades capturadas), com índices
adicionais: medir bytes/entidade, WAL e interferência no piloto antes da expansão.
O índice temporal é esparso: objetos descobertos sem nenhum marco conhecido e
fora de transferência não geram uma linha vazia; seus totais permanecem nas
células. Upsert de fatos usa parâmetros em lote, sem recompilar milhares de
binds individuais em cada unidade.
Os índices parciais de timestamps só recebem entidades com o marco conhecido.

`console_read_panel_jobs` coalesce invalidações, preservando a idade original e
o recuo em erro. Uma unidade processa no máximo um painel elegível, além da
outbox/geração dentro do teto compartilhado. A publicação fica em savepoint:
uma falha preserva o snapshot anterior e aplica recuo de 5–300s, sem impedir o
ack de outras mudanças. Persiste apenas classe do erro, nunca SQL, PAR ou texto
da exceção. O diagnóstico ADMIN/CLI expõe amostras limitadas desses trabalhos.
O teto de entidades não é um limite de quantidade de queries: um catálogo lê
os metadados das sources/projetos. Ainda medir fan-out/tempo do catálogo antes
de promover todo o tenant; o orçamento temporal continua suave.

Extremos de restore/transferência vêm de seeks indexados, não de `MIN/MAX` no
inventário. Expiração é revisitada em lotes, mesmo sem nova escrita do domínio.
O leitor sinaliza `TIMING_LAG` se essa revisão estiver atrasada; `PANEL_LAG` ou
`PANEL_BUILD_ERROR` preservam e identificam a resposta anterior. Relógio de
referência é local ao contexto da construção/validação, sem mudar o relógio dos
workers nem o prazo real de restore.

Famílias administrativas disponíveis:

| Família | `--scope-id` | Conteúdo |
| --- | --- | --- |
| `sources` | 0 | Catálogo completo, inclusive flags de rota/execução e pipelines |
| `projects` | 0 | Catálogo completo, conclusão e scheduler |
| `discovery-queue` | 0 ou ID do projeto | Fila completa compacta, checkpoints e histórico limitado |
| `source-report` | ID da source | Cabeçalho publicado e páginas indexadas de até20 waves publicadas individualmente (protocolo2); promoção por source/geração após comparação completa. `/report.csv` navega para job explícito com ponto COW próprio |
| `deep-audits` | 0 ou ID do projeto | Progresso, falhas e evidências de auditorias, sem reler o inventário |
| `active-operations` | 0 ou ID do projeto | Até vinte pesquisas e vinte tarefas RUNNING com o último evento pertinente |
| `transfer-queue` | 0 ou ID do projeto | Fila rica, controles por escopo, restores e workers; exige captura ALL, não um cohort de sources |
| `restore-monitor` | 0 ou ID do projeto | Monitor paginado de restore; validação própria da navegação e dos totais de todas as waves, independente da promoção da fila; exige captura ALL |
| `operations` | 0 ou ID do projeto | Cards de saúde/atividade completos; exige captura ALL |
| `observability` | 0 | Falhas, deadlines e riscos globais; exige captura ALL |
| `console-security` | 0 | Indicadores privados ADMIN/Prometheus; exige captura ALL, sem hints públicos |
| `operational-alerts` | 0 | Avisos acionáveis globais |
| `source-summary` | ID da source | Inventário operacional, classes, estados, discovery e alterações |
| `project-summary` | ID do projeto | Métricas e conclusão, **sem custos** |
| `waves` | ID da source | Lista completa de waves, totais, timing, calibração e permissões de ação |
| `wave-cost` | ID da wave | DTO financeiro completo, versão dos insumos/quantidades e relógio de restauração aberta; source/projeto ainda pendentes |

Nenhuma flag é habilitada na instalação. Para as três famílias por entidade,
a promoção é isolada pelo ID; catálogos são globais e exigem validação de toda
sua abrangência. Falta no snapshot habilitado é 503, nunca fallback pesado.
Os cálculos de custo e a variante `include_costs=true` **não estão prontos**:
sob flag `project-summary`, essa variante responde indisponibilidade explícita,
não executa o cálculo antigo. Não promover esse painel em produção antes da
conclusão da cobertura de variantes e da indicação visual de idade nos painéis.

O monitor de restore admite validação, promoção e reversão próprias, sem
promover `transfer-queue`. A validação compara todas as waves, inclusive as
históricas e dispensadas, suas prioridades e seus totais de referência. É uma
operação administrativa potencialmente pesada, limitada por tempo e bytes;
falhas ou comparação parcial não habilitam o leitor. Captura, fatos e escopo
completos são obrigatórios. Depois de promovido, o GET lê pontos persistidos,
identifica dados atrasados e responde indisponibilidade se a prova ou um ponto
necessário faltar. O comando de reversão de um projeto sobrepõe uma promoção
global; a política da fila continua independente.

```bash
python3 scripts/console-read-models.py validate-panel --panel restore-monitor --scope-id ID_DO_PROJETO --confirm
python3 scripts/console-read-models.py promote-panel --panel restore-monitor --scope-id ID_DO_PROJETO --confirm
python3 scripts/console-read-models.py demote-panel --panel restore-monitor --scope-id ID_DO_PROJETO --confirm
```

Use `--scope-id 0` para o escopo global, somente após comparação global. A
existência desses comandos não autoriza ativação em produção.

Somente em janela aprovada, exemplos de administração **não executados na VM**:

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py validate-panel --panel waves --scope-id 123 --confirm
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py promote-panel --panel waves --scope-id 123 --confirm
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py demote-panel --panel waves --scope-id 123 --confirm
```

`validate-panel` compara com o serializador legado em snapshot consistente e na
mesma referência temporal. É uma varredura administrativa deliberada (timeout
por instrução 30s e sem paralelismo), nunca chamada por um GET. Não modifica o
domínio nem recalcula a projeção. `promote-panel` exige comparação sem divergência,
baseline/fatos prontos, nenhuma mudança pendente e painel sem trabalho/erro.
`demote-panel` retira a flag, sem apagar snapshots/captura/backlog.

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
backup, instalação e saúde do runtime. As migrações 20/21/22 são aditivas e instalam a
fundação OFF; não inicia backfill no startup. Schema aditivo não implica custo
de DDL nulo: programar janela sem escritores para instalar triggers.

**Gate antes da VM:** `start-bootstrap` ainda enumera o tenant inteiro, não apenas
o projeto informado na promoção. Escolher projeto pequeno na promoção **não**
limita essa carga inicial. A escolha aprovada de piloto pequeno exige delimitar
o bootstrap/pertencimento por escopo antes de executar a ativação em produção.
Os comandos abaixo documentam a fundação local; não são autorização nem receita
para iniciar uma carga global na VM.

Dentro do container o diretório de trabalho deve ser o diretório da aplicação
(Dockerfile: `/app`). Usar `PYTHONPATH=/app` para o script em `scripts/`.

```sh
# Diagnóstico leve; não aciona bootstrap.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py status

# Somente depois de R03: substituir 123 pelo PROJETO PEQUENO aprovado.
# Ativa captura e enumeração desse coorte, sem promover painel.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py start-bootstrap --project-id 123 --confirm

# O controller consome automaticamente. tick é somente diagnóstico opcional.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py tick --confirm

# Unidade manual menor, dentro dos mesmos limites (não altera a configuração do worker).
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py tick --batch-size 50 --budget-seconds .5 --confirm

# Suspende apenas consolidação; captura continua e backlog é preservado.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py suspend --confirm
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py resume --confirm

# Reconstrução específica: solicita trabalho, sem copiar/contar objetos no comando.
# Somente inventário completo e baseline pronto. Preserva a geração ativa.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py rebuild-source --source-id 123 --confirm

# Cancela o candidato e pausa SÓ a construção gerencial dessa source.
# Captura, transferências e cobertura dos membros ativos continuam independentes.
# rebuild-source retira essa pausa e solicita outro candidato.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py cancel-source-rebuild --source-id 123 --confirm
```

### Reconstrução integral do coorte já ativo

Somente após combinar a janela R03/R04. Não promove leitores nem escolhe outro
projeto; pressupõe captura/baseline já concluídos. O controller executa os lotes.
Abrir `status` não inicia nem avança trabalho.

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py start-rebuild --confirm
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py status
```

Copiar `generation_rebuild.job.execution_id` e aguardar `job.state=READY`,
observando `validation_work`, erros e `blocked_reason`. Se o estado mudar, a
promoção recusa de forma segura; não editar status ou apagar o inbox pelo SQL.
Substituir o placeholder abaixo pelo ID exato, com 32 caracteres hexadecimais.

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py promote-rebuild --execution-id ID_OBTIDO_NO_STATUS --confirm
```

Alternativa **antes de promover**, para desistir da candidata:

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py cancel-rebuild --execution-id ID_OBTIDO_NO_STATUS --confirm
```

Cancelar só registra intenção; aguardar `CANCELLED` e limpeza DONE antes de
solicitar outra execução. Após promover, aguardar `COLLECTING`→`SUCCEEDED`:
o período de graça e a limpeza não desfazem o processamento ativo. Não reduzir
a graça como tentativa de acelerar transferências. Manutenção suspende os
comandos e o worker; encerrá-la não altera drenagens/pausas de domínio prévias.

### Coorte do piloto — schema 24

`start-bootstrap` aceita **um** `--project-id` ou `--source-id`. Congela os IDs
das sources existentes desse escopo, até 1000, e não inscreve novas sources
automaticamente. Sem filtro (ou com `--all`) continua sendo ativação global;
**não usar esse modo no piloto pequeno**. O diagnóstico mostra `activation_scope`.
Repetir a mesma ativação é idempotente; pedir outro coorte não redefine a carga.

Os triggers usam IDs inteiros constantes na função ativada sob a barreira de
escrita, não uma leitura de configuração que um escritor REPEATABLE READ antigo
poderia não enxergar. Mudanças de ownership saindo/entrando do coorte são capturadas
para compensar a contribuição anterior. Objetos e fila de outras sources não
entram numa enumeração global filtrada: percorrem índices já existentes por
`(source_id, object_key, id)` e `(wave_id, state, id)`, com checkpoints de chave/ID.
Sem esses índices o comando recusa a ativação; não cria índice grande no startup.
Metadados globais pequenos continuam compartilhados; isso não ativa outro tenant.
O checkpoint guarda apenas a última chave/ID por coorte e tabela no mesmo banco
protegido do inventário, não uma cópia de todas as chaves. Esse cursor não aparece
no diagnóstico HTTP, nos avisos SSE ou nos erros sanitizados.

Catálogos/filas globais e projetos sem cobertura integral não podem ser
promovidos. Se uma source nova entrar num projeto já promovido e fora do coorte,
o leitor recusa o agregado em vez de apresentá-la como zero ou cair no legado.
Nenhum desses filtros muda a admissão ou os comandos reais de transferência.

Expandir depois do aceite do piloto requer uma **nova janela/decisão operacional**:

```sh
# Não executar agora: apenas após aprovação explícita da expansão global.
sudo podman exec -e PYTHONPATH=/app raijin-app python scripts/console-read-models.py expand-bootstrap --all --confirm
```

A expansão retoma enumeração em lotes, sem apagar ledger, geração gerencial ou
evidências já aplicadas. Dados dos scopes previamente cobertos permanecem STALE
durante BUILDING; scopes novos ficam indisponíveis até a carga estar completa.
O código não autoriza executar carga/promoção na VM nem encerra os gates do plano.

Escolher ID real de **projeto pequeno concluído**, conforme decisão do operador.
ID/janela ainda não definidos; não executar os exemplos como receita automática. Após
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
idempotente, não um journal imutável de eventos. A reconstrução gerencial por
source preserva a geração ativa. Reconstrução integral dos demais modelos,
reconciliação abrangente e retenção adicional ainda pertencem à continuação F1–F4.

## Fila rica — continuidade schema 26

O builder mantém o DTO anterior de `/api/transfer-queue`: restores e tentativa
atual, tarefas, plano de próximas waves, prioridade, decisões, Raijus,
reconciliação, reserva, stalled, autoscale, previsão e controles de drenagem.
Compartilha o serializador anterior; não altera execução, admissão nem leases.

`console_queue_positions` é um índice **derivado**, não uma segunda fila de
trabalho. Guarda identidades, valores numéricos, estados e prazos; não guarda
lease tokens, object keys, mensagens do provedor ou PAR. O próximo candidato
faz um seek por wave elegível em prioridade/expiração/disponibilidade/ID. Os
extremos fixam source/wave e estado em seeks individuais, evitando um sort de
milhões de linhas. A migração cria índices apenas na tabela derivada vazia.

Retries vencidos têm avanço limitado pelo mesmo orçamento do consolidador;
`QUEUE_ELIGIBILITY_LAG` marca atraso. Prazos esparsos de dez minutos reavaliam
transfers sem progresso sem depender de uma nova escrita ou do navegador. Se
restore e stall vencerem para o mesmo objeto no lote, uma identidade coalescida
evita a falha de ON CONFLICT do PostgreSQL. Não há polling por objeto na leitura.

O estado/progresso vem do ledger aplicado. Somente nomes dos objetos e detalhes
textuais do próximo item usam PKs previamente selecionadas, com lote máximo 512
e allowlist de campos. O guard continua recusando scans, agregações e DML de
domínio. Acima desse limite de detalhes ou de mil eventos de estado por wave,
preserva o painel anterior com erro explícito; paginação/artefato do histórico e
robustez de saturação ainda são pendências, não truncamento silencioso.

Controles de projeto contam o `project_id` durável da fila, inclusive quando
difere do projeto atual da source, como no contrato anterior. Por isso, promover
`transfer-queue` exige captura **ALL**: o piloto congelado por source/projeto não
captura todos os possíveis proprietários de controles. A expansão explícita
continua exigindo janela; não foi executada na VM. Ownership source/wave
inconsistente preserva o último painel com erro, sem inventar totais por projeto.

Bootstrap/replay dos novos insumos é retomável após startup; a migração 26 não
consulta objetos ou backlog para fazer backfill. Captura de decisões/amostras e
controle persistido só invalida a projeção; o GET continua sem iniciar trabalho.

## Completude dos denominadores — continuidade schema 27

Uma wave recém-materializada não pode publicar seu total depois de aplicar
somente a primeira página de objetos. `console_membership_pending` guarda
identidades/source atual e anterior de mudanças de tamanho ou pertencimento a
wave. Estado e bytes/taxa de progresso, isoladamente, não criam esse bloqueio;
objetos ainda sem wave também não bloqueiam os painéis das waves existentes.

O produtor grava a marca depois da outbox, na mesma transação. O consumidor
remove a marca na transação de compensação/ack. Enquanto a source tiver marcas,
os painéis de waves, relatório, auditoria e fila pertinentes mantêm o último
snapshot. O leitor identifica STALE com `MEMBERSHIP_CHANGES_PENDING`; ausência
continua sendo preparação, sem fallback nem totais artificiais. A source não
congela por tempo indeterminado devido a atualizações simples de progresso.

Preparação de membership não é erro de cálculo: recheck curto, sem backoff
exponencial; o último ack acorda somente publicações que realmente ficaram
liberadas. Backoff de erros reais é mantido. O status ADMIN/CLI acrescenta
`membership_bootstrap` e amostra `structural_objects_pending`, limitada a vinte
itens mais sentinela; não conta todo o backlog nem consulta objetos.

Upgrade 26→27 cria somente tabelas/índices derivados vazios e atualiza o trigger
de objetos com timeout de lock/SQL. Outbox anterior é enrolada por PK em páginas
no consolidador; não há varredura de inventário no startup. Até essa fronteira
estar preparada, o leitor registra `MEMBERSHIP_UPGRADE_PENDING`. Commits tardios
e escritores REPEATABLE READ anteriores à instalação também deixam suas marcas.

Validação focada atual: 144 casos/175,96s, depois 94 de leitores/migrações/130,29s;
grupos sobrepostos, não somar. Upgrade/barreira/migrações: 22/17,08s. Diagnóstico
limitado: 4/6,93s. PostgreSQL: 16 corridas/31,61s, duas provas adicionais de
membership/commit tardio/6,11s e escritor antigo após instalação/4,04s. Uma
primeira prova de publicação detectou que um recheck aguardava o relógio mesmo
após o último ack; corrigido com o despertar seletivo, e três casos de preparação
e backoff real passaram/11,08s. Ainda falta regressão congelada desta continuação.
Rodada posterior conjunta: **255 aprovados/63,55s**, PostgreSQL/Chromium,
com o ensaio de 100 mil separado dessa execução. Inclui a captura nova e o
contrato visual existente; não somar aos grupos focados anteriores.

## Evidências locais e limites

Commit `56e0e4e` (schema 26), testado em worktree temporária congelada:
**940 aprovados, nenhum ignorado, em 496,91s**. PostgreSQL, Chromium e ensaio de
100 mil habilitados; quatro avisos FastAPI preexistentes. Cobre a fila rica
entregue até essa revisão, não custos/séries/artefatos ainda pendentes.

Continuação da navegação por projeto: a variante operacional reutiliza os
snapshots de waves promovidos, mantém heads novos sem totais como desconhecidos
e identifica sources ainda em preparação. Não reintroduz agregações nas sources
sem flag. A tabela não some durante refresh/timeouts, resposta idêntica não
reconstrói o DOM e erro repetido ocupa um único aviso inline. Validação conjunta:
**257 testes/59,62s** com Chromium; contratos operacionais adicionais 5/2,90s.
A primeira rodada teve uma asserção estática antiga sobre a posição do guard;
foi corrigida e a suíte repetida integralmente. Não é aceite da VM.

Regressão iniciada no checkpoint schema 25: **924 aprovados e um teste estático
desatualizado falhou**, em 612,52s, PostgreSQL/Chromium/100 mil habilitados. O
teste exigia fallback zero para métricas desconhecidas das waves; foi corrigido
para o contrato testado em Chromium de mostrar `—`. Não registrar essa execução
como suíte verde ou como evidência integral do schema 26 em desenvolvimento.

Continuidade schema 26: 252 casos de frontend/fila/escopo/migrações aprovados em
51,32s; 24 PostgreSQL/Chromium em 49,37s, sem o ensaio de 100 mil nessa rodada.
Comparação adicional de upgrade 25→26 e expansão do cohort: 8 casos/33,69s.
Ownership inconsistente: 1 caso/5,73s. As últimas revisões ainda exigem uma
regressão integrada congelada. Nada disto libera atualização/ativação na VM.

Validação focada posterior: 142 casos de modelos/navegação/fila/escopo/upgrade
em 185,29s; 234 de frontend/fila/migrações em 30,08s. Os grupos se sobrepõem,
não devem ser somados. O segundo inclui projeto inválido (0/negativo/ausente)
recusado antes de ler a fila global. A consulta exata do candidato, compartilhada
com o teste EXPLAIN, e coalescência dos prazos passaram em PostgreSQL (2/5,13s).

Continuação schema 25: auditorias e operações usam o mesmo consolidador. Métricas
de auditoria são versionadas para não subtrair de ledgers antigos contadores que
nunca existiram. Fatos tipados separam tarefas VERIFY e eventos sem wave; marcos
de conclusão vêm de seeks, não de MAX sobre histórico. Evento sem source é
resolvido pela wave na consolidação, sem perder a captura de escritor antigo.
Migração ativa apenas agenda replay por identidades/lotes; configuração ausente
não é criada por um builder e preserva o painel anterior com erro explícito.
Testes focados conjuntos: **155 aprovados/165,36s**, PostgreSQL/Chromium,
um teste de escala separado dessa execução. Repetição no ambiente local atual:
**133 SQLite/129,95s + 22 PostgreSQL/Chromium/38,30s**, sem escala nessa rodada;
quatro avisos FastAPI preexistentes. Seletor de projetos: 1 caso isolado/4,63s.
A primeira execução SQLite ficou em espera assíncrona no sandbox, foi
interrompida e repetida integralmente fora dessa restrição; não conta como aprovada.
Sintaxe dos 20 scripts inline e assets próprios aprovada.
Habilitar o leitor publicado libera os totais das waves grandes, sem
voltar a uma agregação legada; refresh preserva a tabela existente, e heads novos
ainda sem snapshot aparecem com métricas desconhecidas, não zero. Casos focados
de navegador/contrato dessa integração também estão nessa rodada. O seletor de
projetos lê somente metadados, incluindo projetos recém-criados antes da próxima
publicação. JSON não finito é recusado, nunca publicado como valor válido.
A próxima regressão integrada deve incluir essas continuações. Ainda não é
liberação da VM.

Schema 24: **900 testes aprovados, nenhum ignorado, em 1233,41s**, com
PostgreSQL/Chromium e o ensaio de 100 mil objetos habilitados. Quatro avisos
FastAPI preexistentes. A guarda adicional de namespace do tenant passou em
teste focado separado (1 aprovado/7,54s); não representa multi-tenancy ativada.
A suíte focada de escopo/CLI/migrações teve 36 aprovados/23,79s antes dessa guarda.
Esta evidência cobre o piloto delimitado e consumidores entregues até schema 24,
não os painéis ainda em implementação, nem baseline/aceite da VM.

Schema 23: captura de segmentos para extremos de payload e relatório consolidado
da source/CSV opt-in, com compensação de correções e reservas vazias excluídas.
Expansão ativa apenas agenda checkpoints; não executa backfill no startup.
Publicações promovidas geram SSE apenas após commit, sem payload sensível e sem
aviso duplicado para conteúdo idêntico. Leitores de lista expõem referência e
versão por cabeçalho; a UI mostra uma linha inline por painel, sem sobreposição,
requests de timer ou notificações repetidas. Troca de source/projeto remove a
referência anterior, e respostas tardias de outro escopo não a recolocam.
**70 testes conjuntos aprovados em 87,25s**, PostgreSQL/Chromium habilitados,
um ensaio de 100 mil excluído dessa execução (evidência separada abaixo).
Quatro avisos FastAPI preexistentes. Sintaxe dos 20 scripts inline e assets
válida. Isto não encerra o plano nem libera atualização da VM.

Schema 22, continuação da navegação: comparação integral de campos com o legado
nos contratos de navegação, incluindo revisão histórica, restore, tarefas, alterações
de discovery e rollback por escopo. Leitores habilitados não fazem escrita nem
consultam inventário/backlog/histórico; ausência/incompatibilidade não retorna
zero nem fallback. Verificadas também falha isolada, recuo, expiração sem nova
escrita, remoção de marcos e atualização de ledgers/painéis anteriores em lotes.
Regressão integrada dessa etapa: **866 aprovados, um teste de escala executado
separadamente**, em 1196,28s, PostgreSQL/Chromium habilitados; quatro avisos
FastAPI preexistentes. A proteção adicional de source removida passou nos dois
casos focados. Na continuação, discovery mantém o contrato completo, checkpoint,
ETA, isolamento de projeto e foco em job histórico; lê no máximo vinte entradas
por source, sem carregar todo o histórico. A suíte dos painéis passou com
**30 testes em 69,26s**, incluindo esses casos novos; não é outra execução da
regressão completa. A fila de discovery usa snapshot global ou por projeto;
um foco fora da janela é detalhe por PK com histórico indexado e limitado.
O ensaio separado de 100 mil objetos passou em **154,51s para o teste inteiro**
(fixture, construção e leitores), com dez leitores sem consulta ao inventário.
Não mede uma geração gerencial completa de 100 mil objetos nem é baseline da VM.
Na investigação de custo foram mantidos os timeouts: leitura/ack por IDs agrupados
por tipo evita grande expressão de pares; upserts reutilizam SQL preparado e o
índice temporal é esparso. Não comparar esse tempo total diretamente ao tempo
isolado de bootstrap dos ensaios anteriores.

Entrega schema 21/contrato 2: **842 testes aprovados, nenhum ignorado**, em
497,56s, PostgreSQL/Chromium habilitados; quatro avisos FastAPI preexistentes.
O ensaio de geração completa com 10.004 objetos preserva os quatro anteriores
até publicar o conjunto inteiro, com limite compartilhado de 400 entidades por
unidade (32,211s para o teste, incluindo fixture; não é p95).
O ensaio de 100 mil objetos da fundação/índice live mediu 212,774s de bootstrap,
8,7ms para um leitor e máximo de 73,7ms entre dez leitores. Esse ensaio **não**
possui inventário gerencial completo, portanto não mede pertencimento congelado
de 100 mil objetos. A construção ficou maior que o ensaio schema 20 abaixo
(110,680s), com mais estado derivado; não é medição isolada de overhead.
Nenhuma dessas medidas substitui baseline da VM/transferências ou libera R03.
O PostgreSQL de teste foi descartado ao final, sem acessar produção.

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

Continuação schema 27: regressão congelada de `cfd2a83` com **949 aprovados,
nenhum ignorado, 710,48s**, PostgreSQL/Chromium/100 mil habilitados. Uma otimização
posterior, sem alteração de schema, classifica apenas mudanças comprovadamente
de progresso: cópia/heartbeat de lease invalida fila; auditoria invalida auditorias;
campos desconhecidos e alterações de domínio continuam conservadores. Não
regrava pertencimento nem high-water idêntico por atualização de bytes. Os 142
testes focados passaram em 208,25s; roteamento SSE ainda é uma frente distinta.

Roteamento independente e estabilidade de painéis, revisão congelada `4abe672`:
**970 aprovados, nenhum ignorado, 823,80s**, PostgreSQL/Chromium/100 mil
habilitados. Evidência separada da implementação de alertas do schema 28; não
constitui aceite da VM ou conclusão das frentes restantes.

Alertas operacionais, revisão congelada `2ff35aa`: **980 aprovados, nenhum
ignorado, 885,78s**, PostgreSQL/Chromium/100 mil habilitados e quatro avisos
FastAPI preexistentes. Não representa a suíte completa do schema 29/30 posterior.

Operações/atividade, revisão congelada `5ef7cbc`: **1014 aprovados, nenhum
ignorado, 821,09s**, PostgreSQL/Chromium/100 mil habilitados, quatro avisos
FastAPI preexistentes. Evidência distinta dos eventos do schema 31 posterior.

Eventos recentes, revisão congelada `6f1645b`: **1034 aprovados, nenhum ignorado,
939,17s**, PostgreSQL/Chromium/100 mil habilitados e quatro avisos FastAPI
preexistentes. Não é evidência da integração posterior de observabilidade/schema 32.

Observabilidade, revisão congelada `75cbd0a`: **1066 aprovados, nenhum ignorado,
809,20s**, PostgreSQL/Chromium/100 mil habilitados e quatro avisos FastAPI
preexistentes. Essa execução não inclui os indicadores de segurança do schema 33.

Segurança, revisão congelada `82a0794`: **1090 aprovados, nenhum ignorado,
758,22s**, PostgreSQL/Chromium/100 mil habilitados, quatro avisos FastAPI
preexistentes. Execução distinta da refatoração posterior da inicialização/UI.

Inicialização/saúde, revisão congelada `0574aa4`: **1113 aprovados, nenhum
ignorado, 825,22s**, PostgreSQL/Chromium/100 mil habilitados e quatro avisos
FastAPI preexistentes. Não cobre a central de notificações de `8de0125` nem a
separação de leitura de tarifas posterior.

Notificações/tarifas, revisão congelada `27c3411`: **1134 aprovados, nenhum
ignorado, 791,28s**, PostgreSQL/Chromium/100 mil habilitados; quatro avisos
FastAPI preexistentes. Não inclui contexto privado de `b940708` nem schema 34.

Captura canônica, revisão congelada `147272a`: **1160 aprovados, nenhum
ignorado, 1105,68s**, PostgreSQL/Chromium/100 mil habilitados, quatro avisos
FastAPI preexistentes. É anterior ao journal de cópias/schema 35.

Evidência de cópias, revisão congelada `9b80714`: **1193 aprovados, nenhum
ignorado, 944,06s**, PostgreSQL/Chromium/100 mil habilitados, quatro avisos
FastAPI preexistentes. Não inclui a preparação da candidata/schema 36.

Preparação/espelhamento, revisão congelada `c6b0c36`: **1230 aprovados, nenhum
ignorado, 1042,53s**, PostgreSQL/Chromium/100 mil habilitados, quatro avisos
FastAPI preexistentes. Não cobre cancelamento/GC/flags do schema 37 posterior.

Cancelamento/flags, revisão congelada `112dcd5`: **1266 aprovados, nenhum
ignorado, 1121,58s**, PostgreSQL/Chromium/100 mil habilitados e quatro avisos
FastAPI preexistentes. Não é prova da validação/schema 38 posterior.

Validação/schema 38, grupos locais focados: **36/62,16s** para comparação,
invalidação, rollback, falha SQL real e seeds indexados (20 mil snapshots), e
**16/17,01s** para upgrade/limpeza de provas. PostgreSQL habilitado, nenhum
ignorado, quatro avisos existentes. Rodadas intermediárias que falharam não
contam como verdes; regressão integrada final é registrada separadamente.

Após retirar a dependência do snapshot antigo da source na comparação executiva:
**37/80,69s**, nenhum ignorado, PostgreSQL habilitado e quatro avisos existentes.
Repete/sobrepõe os 36 anteriores, não somar. O teste adicional usa JSON antigo
danificado e verifica ausência de DML e de leitura do inventário/backlog bruto.
Upgrade v37→v38 isolado: **1/3,17s**, preserva snapshots e cursor conhecido,
metadados de validação vazios, captura OFF e nenhuma reconstrução iniciada.
Integração ampliada: **260/546,42s**, nenhum ignorado, PostgreSQL/100 mil
habilitados, quatro avisos existentes. Rodada iniciada antes da independência
executiva final, coberta pelos 37 acima; grupos sobrepostos, não somar. A suíte
completa dessa revisão está registrada abaixo, sem atribuí-la ao cutover
posterior. Nenhum desses ensaios locais substitui o aceite operacional.

Validação retomável, revisão congelada `e278fd7`: **1320 aprovados, nenhum
ignorado, 1260,36s**, PostgreSQL/Chromium/100 mil habilitados, quatro avisos
FastAPI existentes. Não cobre a troca explícita de geração/CLI posterior.

Troca explícita/CLI, revisão congelada `6bc1a4d`: **1386 aprovados, nenhum
ignorado, 1426,61s**, PostgreSQL/Chromium/100 mil habilitados e quatro avisos
FastAPI existentes. Não cobre a extração posterior do núcleo de quantidades.

Núcleo compartilhado de custos, revisão congelada `77bd1bc`: **1406 aprovados,
nenhum ignorado, 1375,97s**, PostgreSQL/Chromium/100 mil habilitados e quatro
avisos FastAPI existentes. Não cobre o produtor de quantidades/schema 39 posterior.

Produtor durável, revisão congelada `a4e5d9b`: **1455 aprovados, nenhum ignorado,
1560,25s**, PostgreSQL/Chromium/100 mil habilitados e quatro avisos existentes.
Não inclui o adaptador de `703be4e` nem a captura de insumos/schema 40 posterior.

Produtor de quantidades/schema 39: **113/171,26s** para custos/limpeza/migrações;
**3/7,70s** para índices/upgrade final; **1/4,62s** para prefixo booleano dos
índices; **2/8,87s** para reconstrução/cutover com custos habilitados. Nenhum
ignorado, PostgreSQL local habilitado, quatro avisos existentes. Grupos
sobrepostos/sucessivos, não somar nem chamar de suíte integral congelada. Os
planos de execução usam 10 mil linhas derivadas/100 sources, sem forçar o planner;
não comprovam latência ou interferência na VM de produção.

Adaptador financeiro, integração local: **105/264,97s**, nenhum ignorado,
PostgreSQL habilitado e quatro avisos existentes. Contratos completos de custo,
ausência de consultas de inventário no construtor, namespace, preços fixos por
publicação e painéis existentes. Não é regressão integral congelada nem prova
de publicação/GETs de custo, ainda pendentes.
Commit concorrente de part size em PostgreSQL READ COMMITTED: **1/17,54s**,
nenhum ignorado, quatro avisos existentes. O construtor recusa a mistura sem
publicar dados incorretos. Sintaxe JavaScript: vinte scripts/ativos validados.

Captura/versões de insumos, integração inicial: **51/178,57s**, seguida de
**74/247,92s** para metadados/corrupção/cobertura/upgrade/roteamento. Nenhum
ignorado, PostgreSQL habilitado e quatro avisos existentes. Reforço separado
de upgrade e ausência de fanout: **3/21,30s**. Grupos sobrepostos; não somar nem
usar como prova de publicação HTTP, ainda pendente. A etapa final de roteamento
sem consultas a sources, quantidades e cutover passou em **95/273,48s**.
Replay de metadados/upgrade: **23/24,86s**; caches inválidos, incluindo JSON
profundamente aninhado: **8/2,95s**. Nenhum ignorado, quatro avisos existentes;
rodadas sucessivas/sobrepostas, não são uma suíte integral congelada combinada.

Barreira de insumos aplicados: **37/254,23s**, nenhum ignorado, PostgreSQL
habilitado e quatro avisos existentes. Preço novo fica pendente até ack; tráfego
de objetos não bloqueia; formato antigo/diferente/JSON inválido não faz fallback.
Seek de metadados com 10 mil itens de objetos na inbox: **1/13,51s**, EXPLAIN
ANALYZE sem seqscan/sort/aggregate nem linhas descartadas por filtro. Rodada
separada/sobreposta, não somar; não comprova a posterior publicação/rota HTTP de custo.

Regressão integral congelada `0a11e1d`: **1496 aprovados, nenhum ignorado,
1888,11s**, PostgreSQL/Chromium/100 mil habilitados, quatro avisos existentes.
Não inclui a barreira posterior `b290854` nem a publicação/schema 41.

Publicação/schema 41 em validação local: **125/401,79s** para leitores iniciais,
limpeza e migrações; **7/256,75s** para cutover/retomada com tempo em movimento,
backoff e índices. Reforços separados: **2/6,12s** upgrade do formato real antigo
em SQLite/PostgreSQL, **4/49,71s** fanout/retirada do coorte e **2/40,65s** dez
leitores PostgreSQL somente-leitura/SSE pós-commit. Índices com 10 mil registros,
sem forçar o planner: **1/21,89s**, sem seqscan/sort ou descarte amplo por filtro.
Chromium/contratos do frontend: **232/18,55s**; sintaxe dos vinte scripts inline
e ativos válida. Fechamento financeiro/migrações: **66/590,28s**; consumidores
centrais/validação/cutover: **150/266,04s**; painéis/promoção/custo opcional e
configuração inválida/recuperação: **49/134,20s**. Contexto de source, fanout e
reconstrução com relógio em movimento: **8/240,74s**. Grupos sucessivos e
sobrepostos, não somar. A regressão integral congelada da revisão publicada
ainda precisa ser registrada; esses números não são aceite ou medição da VM.

Núcleo dos custos pais: **39/46,68s**, nenhum ignorado, PostgreSQL habilitado e
quatro avisos existentes. Comparação independente com os contratos legados de
source/projeto, com/sem tarifas; vazio/null/moedas, compensação, grandes inteiros,
precisão e identidade de geração. Não cobre a futura persistência/leitor pai.

Staging privado + núcleo: **95/104,73s**, seguido de fechamento de staging/índices
**57/72,43s**, nenhum ignorado e quatro avisos existentes. Rollback de cursor,
partes e ack; correções concorrentes/EOF; namespaces, suspensão, imutabilidade e
recusa de corrupção. Seek PostgreSQL em 10 mil partes usa PK, sem forçar planner,
sem sort/seqscan/agregação/descarte amplo. Grupos sobrepostos, não somar; não são
prova da futura publicação/rota HTTP de source/projeto ou aceite na VM.

A regressão integral congelada de `d53a5ee` terminou com **1 falha /1477
aprovações em 2809,17s**, interrompida no primeiro erro: grupos lógicos de waves
podem calcular estimativa antes de existir `RuntimeSettings`. O novo leitor
recusava esse consumidor interno, que anteriormente utilizava defaults.
Corrigido sem retornar ao INSERT/commit de leitura: os quatro defaults
financeiros são obtidos do modelo em instância transitória. A API pública
continua desabilitada (409) quando ainda não configurada. Suite de contratos
operacionais, leitura de preços/defaults e componentes pais: **417/147,96s**,
nenhum ignorado e quatro avisos existentes, incluindo PostgreSQL somente-leitura.
A nova regressão integral da revisão congelada `56d6076` terminou com
**1675/3010,72s**, nenhum ignorado, PostgreSQL/Chromium habilitados e quatro
avisos existentes. Cobre a correção; não inclui o estimador extraído nem os
schemas 42/43 posteriores. A execução anterior com falha continua registrada
como falha. A regressão congelada de `873c86e` terminou com **1808/3145,18s**,
nenhum ignorado, PostgreSQL/Chromium habilitados e quatro avisos existentes.
Não inclui schemas 43/44 posteriores. Isso não é aceite ou baseline da VM.

Estimador único de insumos explícitos: **510/261,89s** de contratos/integração,
incluindo os **80** testes contra a fórmula histórica; **38/261,38s** de captura
financeira e **49/673,11s** de publicação/modal Chromium. Nenhum ignorado,
quatro avisos existentes por grupo. Não é uma nova política de preços.

Frames/schema 42: fechamento **160/271,01s** para snapshots, limpeza e migrações,
mais **103/141,16s** para captura canônica, quantidades e staging; nenhum
ignorado, PostgreSQL habilitado, quatro avisos existentes por grupo. O ensaio
com 20 mil vetores e 10 mil clocks confirma seeks naturais de PK/top-one, sem
seqscan, sort, agregação ou descarte por filtro. READ ONLY, clocks posteriores
à referência/recuo, falha após gravar cópias, troca de política e limpeza de
namespace privado cobertos. Essa evidência não ativa o driver/leitor pai ainda
pendente, não inclui baseline da VM e não substitui a regressão integral final.

Política/pertencimento de waves/schema 43: **77/442,08s** para codec, cópias de
metadados e quantidades, seguidos de **202/745,59s** para migrações/limpeza,
assinaturas e adaptador financeiro; nenhum ignorado, quatro avisos existentes
por grupo, PostgreSQL habilitado. Confirma commits tardios abaixo da fronteira,
delete/reparent, rollback, READ ONLY, isolamento/GC e reprodução integral do DTO
pré-mudança quando metadados e quantidades mudam juntos. Migração de layout real
antigo preserva coeficientes selados e não repete replay já concluído ao reiniciar.
No ensaio de 20 mil metadados, páginas não vazias usam índices de dono; EOF vazio
pode usar seek de PK com zero linhas/descarte e footprint fixo de buffers. Sem
forçar planner ou admitir seqscan/sort/agregação. A unidade ainda não implementa
o contexto/driver/publicação/leitor HTTP pai nem substitui o aceite na VM.

Produtor financeiro pai/schema 44: grupo inicial de driver/staging
**100/732,14s**; compatibilidade/migrações/limpeza/quantidades/adaptador
**206/481,49s**; concorrência e divisão de orçamento **10/152,15s**;
leitura/provas/RR contra publicação e GC **9/144,64s**. Isolamento posterior de
captura/reparentamento/tráfego **10/172,54s**; IDs tardios **2/34,00s**;
retomada com exclusões ocorridas enquanto desligado **4/85,39s**.
SQLite/PostgreSQL, nenhum ignorado, quatro avisos existentes por grupo.
Grupos se sobrepõem, não somar; não substituem a regressão integral atualizada,
as comparações financeiras no mesmo ponto e os gates operacionais. O produtor
continua privado e explicitamente opt-in, sem ativar leitores de source/projeto.

Pendências para encerrar o plano: inventário completo de índices/frequências,
baseline representativo e aceite real da reconstrução por geração,
restantes dos leitores da matriz, séries/custos pais/artefatos, publicação SSE após
commit, regressão da fila completa e aceite R03–R05 na VM. A automação cron/PAR
não começou; consome este produtor somente depois do gate do plano predecessor.

## Retomada na feature e contrato do diagnóstico Batch — 03/12/2026

Esta refatoração está isolada em `feature/console-persisted-read-models`.
Sua integração com `main` é de entrada: absorve correções estáveis, sem publicar
modelos de leitura na revisão operacional. A política `0 = sem limite` de
`74e6633` foi incorporada também aos adaptadores de atividade e risco; o fluxo
financeiro da feature continua com publicação/paginação próprias.

`app/restore_diagnostics.py` estabelece a semântica versão 1 compartilhável
entre a decisão operacional e a futura consolidação. `fold` ainda recebe as
linhas autoritativas do chamador legado; não consulta SQL nem comprova que uma
geração derivada esteja pronta. Não registra leitor nem promove uma família.

Contrato a preservar na projeção:

- Status usa uppercase sem trim; sucesso prevalece sobre campos contraditórios
  de erro, e PENDING prevalece sobre `RestoreAlreadyInProgress`.
- Contadores independentes: sucesso bruto, aceito equivalente, falha inesperada,
  evidência pendente. Só os dois primeiros compõem a aceitação efetiva.
- Agrupamento pela tupla exata código/HTTP/mensagem, cortando o sufixo
  ` (Service:` antes de limitar a mensagem a 500 caracteres. Um seek SQL de
  mensagem deve conservar também a fronteira desse delimitador, não cortar
  antes de reconhecê-lo. SHA-256 é apenas a identidade limitada do índice;
  conservar/conferir a tupla, não expor o hash no lugar da evidência.
- Motivos ordenados por contagem decrescente e código; empates preservam a
  primeira identidade de resultado. SQL deve preservar a ordem de comparação
  de strings do contrato, inclusive na collation PostgreSQL. Amostras são os
  primeiros três registros por identidade, não nomes ordenados nem DISTINCT.
- `restore_object_results` é mutável. PENDING→SUCCEEDED, alterações de motivo,
  reimportação, movimentação de tentativa e exclusão são substituições
  compensáveis. Atualização de DescribeJob, sozinha, não deve revarrer todos
  os resultados. A outbox não deve conter chaves de objeto ou texto de erros.
- Contrato vazio só pode ser publicado após comprovar captura e cobertura;
  ausência de checkpoint/resultados derivados não significa evidência vazia.
  Decisões de submissão/polling continuam autoritativas, sem esperar resumos.

Próximos gates ainda pendentes: captura de resultado por identidade no Root,
replay limitado e retomável, índices de motivos/amostras, cobertura por geração,
compensação atômica em rollback/delete/reimportação, isolamento de candidata/GC,
históricos paginados sem perda de acesso, publicação/comparação do documento
integral e ativação explícita. Não usar o fold autoritativo como fallback de GET,
recontar em DescribeJob ou esconder motivos para apresentar a migração pronta.

### Captura e recuperação Batch preparadas, ainda não ativadas

`console_batch_capture` fornece o SQL físico e `console_batch_recovery` fornece
as transações de descoberta/reconciliação. Captura e travessia de donos continuam
privadas/em preparação: o Root, as migrações e os endpoints **não as ativam**.
Há hooks condicionais de pacote/compensação/referência no Root, mas não registro
de bootstrap/captura nem consumo dos avisos de dono. O schema continua na versão
48. Não executar `install_results` numa instalação operacional.

No piloto, o trigger resolve tentativa→wave→source para os resultados da coorte
e enfileira apenas suas identidades. Para um dono externo/desconhecido, mantém
um aviso coalescido por tentativa, sem enfileirar cada resultado externo. Isso
não é custo zero de escrita: há verificação do dono e upsert de metadados,
necessários para não perder commits de um writer com snapshot anterior a uma
mudança do pai. Sem esse aviso, uma inserção ou exclusão tardia abaixo de um
cursor já concluído ficaria invisível. ALL não faz essa consulta transitiva no
trigger. OFF no PostgreSQL desabilita fisicamente o trigger.

A source gravada na outbox é uma pista, não uma prova de cobertura. O consumidor
deve resolver os pais atuais por PKs, aplicar a coorte e compensar o pacote
anterior. O inbox produtor continua com identidade canônica após troca de
namespace. O contexto de candidata não pode alterar os triggers físicos.

Mudanças de dono/identidade e exclusões de wave/tentativa geram um aviso, não
um fan-out dos filhos dentro do trigger. Alterações ordinárias de DescribeJob
não iniciam uma recontagem. Os fragmentos de pai serão incorporados ao corpo
já protegido do trigger do Root; os wrappers separados existem só nos testes.

A recuperação durável usa:

- Referências aplicadas indexadas por namespace/tentativa/resultado e por
  namespace/wave/resultado. São metadados, sem chave do objeto ou erro AWS.
- Jobs coalescidos por dono, com cursor, fase, teto finito de ID e versões de
  solicitação/processamento. Novos avisos pedem outra passagem sem reiniciar
  aquela em curso, evitando starvation sob tráfego.
- Passagem no domínio para encontrar inserções e passagem nas referências
  para encontrar exclusões/reparentamentos. Donos externos sem referência são
  descartados com consultas pontuais; com referência usam só a passagem
  derivada, sem percorrer o histórico externo.
- Uma página de até 512 unidades por chamada, cobrando também EOF vazio,
  alternância entre donos e prazo compartilhado fornecido pelo chamador.
  Cursor, jobs descendentes e outbox emitida compartilham a transação.
- Bootstrap por waves selecionadas, paginado por source/ID no piloto ou PK
  de wave em ALL. Ele agenda os mesmos jobs, nunca enumera globalmente
  `restore_object_results`. Repetir preparação preserva o checkpoint;
  expansão de coorte deverá resetá-lo explicitamente pelo Root.

Pré-requisitos de índice: `restore_object_results(attempt_id,id)`,
`restore_attempts(wave_id,id)` e, no bootstrap limitado por source,
`waves(source_id,id)`. Índices não B-tree, parciais ou INCLUDE sem chave de ordenação não
substituem esses seeks. Nenhuma primitiva cria índices do domínio durante um
tick. A futura revisão EXPAND deve instalar/aprovar os índices antes da ativação.

Finalizar descoberta ou um job não significa que o relatório esteja pronto:
a aplicação dos resultados emitidos, os avisos pendentes nas duas inboxes,
cobertura/generation e a integridade dos contadores ainda são gates separados.
As referências deverão ser substituídas atomicamente com o ledger/células,
nunca usadas como autorização operacional nem alimentadas pela pista de source.

Codec, substituição e índices de motivos/amostras foram integrados nos hooks
condicionais descritos abaixo. Schema 49 instala os metadados e sua limpeza V10
sem redefinir V9. Ainda faltam reserva justa de orçamento entre captura/bootstrap/
recuperação, cobertura, expansão, clone/espelhamento de avisos e validação da
candidata. Só então ativar a captura. Paginação dos históricos e publicação/
comparação integral do relatório continuam pendentes; o fold operacional
permanece autoritativo.

### Pacotes Batch e substituição no Root, sem ativação

`console_batch_results` agora atende o caminho pontual de `_payloads` em páginas
de no máximo 512 IDs. A consulta traz somente campos permitidos e 512 caracteres
de mensagem do provedor, suficientes para reconhecer o delimitador antes do
corte semântico a 500. Não lê chaves de objeto, manifestos, report body ou toda
a tentativa. O join de existência do objeto é preservado, mas o dono para a
coorte vem da tentativa/wave, mesmo que o objeto legado pertença a outro dono.

O pacote versionado identifica uma das quatro contribuições mutuamente
exclusivas e a tupla/hash do motivo, sem usar o hash como evidência de apresentação. Pacotes
incompletos, incompatíveis ou contraditórios falham explicitamente. Não substituir
esse erro por contribuição zero. Novas políticas exigirão replay próprio.

`_apply`/`_flush` usam as células globais privadas `batch-attempt:<id>` e o ledger
já existentes para subtrair/adicionar contribuições, junto com as referências
aplicadas de dono. A mesma transação desfaz tudo em rollback. Um lote Root de
mil identidades divide a atualização de referências em duas páginas; não cria
mil snapshots de inventário. O roteamento é exclusivo de relatório, sem acionar
painéis de inventário/fila/segurança. O índice genérico de fatos não duplica
cada resultado como uma linha sem timestamp: a recuperação já tem seu índice
de pertencimento próprio, que também servirá a motivos/amostras.

Isso integra a substituição privada, não a captura completa: o registry físico
continua sem esse domínio, avisos de dono e compartilhamento de orçamento ainda
precisam seu driver. As tabelas privadas são instaladas e coletadas desde o
schema 49, sem que isso ative captura ou enumeração.
O relatório público não lê essas células até o gate integral de cobertura,
motivos, histórico paginado e geração ser implementado e validado.

O índice de motivos abaixo reaproveita outbox, ledger e compensação do Root,
sem outro processo consolidador. Contribuições por tentativa ficam no escopo
privado global, sem snapshot de inventário por motivo de erro. Paginação segue
contagem/código/primeira identidade, nunca o hash. O adapter resolve donos por
PKs limitadas de tentativa/wave e conserva o delimitador antes do corte da
mensagem a 500 caracteres.

Essa extensão exige gate de cobertura/replay; sua revisão explícita de limpeza
por namespace é V10, sem redefinir o contrato V9 existente. Validar captura
desativada/ativação, commits tardios, rollback, correção/reparent/delete,
candidata, GC, prazo compartilhado e ausência de varredura com READ ONLY/EXPLAIN
antes de usar os dados no relatório. O núcleo puro não substitui esses testes.

O resultado Batch tem dono transitivo tentativa→wave→source. Não reutilizar o
fallback de “metadados globais pequenos” da enumeração para esse histórico.
Bootstrap e captura devem limitar o piloto antes de percorrer os resultados;
filtrar só depois de enfileirar todo o ambiente não oferece esse isolamento.
Prever cursor limitado de descoberta de tentativas, índice composto por
tentativa/ID e invalidação durável dos filhos quando o pai muda de dono.
Nenhum trigger pode enumerar ilimitadamente os resultados de uma tentativa.

Validação da retomada em `ef5144f`: 673 testes aprovados, nenhum ignorado,
435,68s, PostgreSQL e Chromium habilitados; quatro avisos preexistentes.
XML `/tmp/raijin-feature-resume-compatibility.xml`. Grupo focado do núcleo/UX:
33 aprovados/28,15s. São grupos sobrepostos, não somar. Captura/persistência do
diagnóstico e os demais consumidores pendentes continuam fora dessa evidência;
não apresentar o checkpoint como refatoração integral ou promoção aprovada.

### Índice privado de motivos Batch e amostras, ainda sem captura ativada

`console_batch_reasons` mantém uma linha por namespace/tentativa/motivo. A
substituição do Root agora atualiza, na mesma transação, ledger, contadores,
pertencimento aplicado e motivos. Referências existentes ganham `object_id` e
`reason_id`, evitando uma segunda tabela com todos os membros de cada motivo.
Contagens são compensadas a partir do pertencimento aplicado anterior; não
executar COUNT/GROUP BY sobre o histórico para reconstruí-las a cada alteração.

O índice de apresentação usa `(-count, code, first_result_id, reason_id)`, com
collation C no PostgreSQL para conservar a ordem Unicode do algoritmo legado.
O hash só identifica a tupla exata, também persistida e conferida; não ordena
motivos no lugar do código ou da primeira identidade. A paginação usa seek,
limite máximo de cem e uma linha adicional de lookahead, sem OFFSET.

Somente o escritor consulta até três referências por motivo afetado, usando
`(tenant_id, attempt_id, reason_id, result_id)`. PostgreSQL materializa apenas
até 64 chaves seletoras e usa seeks LATERAL LIMIT 3 correlacionados; não
materializa os membros. Constantes muito densas podiam induzir uso da PK
curta por namespace/resultado e descarte de milhares antes do LIMIT. SQLite
usa UNION ALL de até 64 ramos LIMIT 3. Nenhum caminho agrega todos os membros.
Chaves das amostras vêm de consultas pontuais por PK de objeto, em páginas de
até 512, e são persistidas em número máximo de três por motivo. Não entram
no pacote de resultado nem são relidas do inventário pelo leitor. Duplicatas
de chave são conservadas, assim como a ordem dos IDs dos resultados.

Leitor privado só consulta o índice derivado. Versão/tupla/contagem/amostras
inconsistentes causam recusa explícita, não um diagnóstico zero ou uma lista
silenciosamente incompleta. Rename/delete de objeto exige também reconciliação
durável dos resultados afetados: o driver futuro deverá capturar essa dependência,
inclusive se o objeto pertence a outro dono legado. Um refresh explícito no
escritor já substitui a amostra sem alterar a contagem.

Schema 49 instala as quatro tabelas derivadas vazias no instalador e registra
a limpeza V10 por namespace. Não cria índices nas tabelas operacionais,
triggers, jobs ou baselines Batch durante a migração; não altera captura,
completude ou estado das gerações ativa/candidata. V9 mantém seu contrato:
somente cursores reconhecidos e ainda não concluídos são traduzidos, movendo
o tail por quatro posições sem alterar a PK já percorrida. Histórico DONE e
posições desconhecidas não são reinterpretados. Limpeza de cada página e seu
checkpoint compartilham rollback e preservam o namespace ativo/canônico.

As tabelas continuam privadas e fora do registry de captura. `page` não é
endpoint nem prova cobertura/generation fence. Antes de habilitar o relatório:
integrar driver e orçamento, reparo das dependências, validação/candidata e
composição com históricos paginados. O relatório público permanece no caminho
anterior enquanto esses gates não forem satisfeitos. Os metadados vazios, por
si, não declaram o diagnóstico Batch pronto.

### Driver Batch admitido pelo Root, ainda sem promoção pública

`console_batch_driver` avança somente namespaces com checkpoint de donos
explicitamente preparado. Migração, startup e leituras HTTP não o criam.
Bootstrap e recuperação alternam uma página por chamada, com até 512 identidades
e o mesmo deadline recebido do Root. O trabalho, inclusive EOF, debita o
orçamento de entidades da unidade; não há outra thread, conexão ou escritor.
Com orçamento de uma entidade e tráfego contínuo, uma vez a cada oito versões
o Root reserva a unidade à recuperação pendente. Inventário, custos e demais
lanes continuam compartilhando o limite, não recebem um segundo orçamento.

Hints de tentativa/wave são controle por identidade: solicitam reconciliação,
não viram payloads históricos no ledger/facts. Sua criação de job, cursor e ack
compartilham a transação admitida. O inbox estável continua sendo o ponto único
dos produtores; seu ack espelha resultados/hints para a candidata antes de
apagar a notificação ativa. A candidata herda somente a intenção e inicia seus
próprios cursores, sem copiar uma declaração de cobertura da geração antiga.
Cancelamento/GC V10 já reconhecem os quatro metadados Batch.

Diagnóstico é metadata-only, com no máximo 20 donos e lookahead. Expõe
`publication_ready=false`: terminar jobs não prova captura nem equivalência.
Pendência inclui a última página emitida ainda no inbox, não apenas jobs.
Diagnóstico permanece consultável em transação READ ONLY, inclusive OFF ou
SUSPENDED; a proibição de escrever não impede observar o backlog preservado.
Enquanto comparação privada Batch não estiver implementada, a presença deste
checkpoint bloqueia explicitamente a prova/troca de geração com
`BATCH_COMPARISON_PENDING`. O produtor ainda não é exposto por CLI/API. Não
habilitar triggers ou promover leitores usando apenas este checkpoint.
Continuam necessários reparo de chaves de amostras, preparo online dos índices
operacionais, integração física/expansão, comparação completa e composição do
DTO público com históricos paginados. Nenhuma ativação de VM foi autorizada.

Validação do código atual: **80 aprovados/130,30s**, nenhum ignorado,
`/tmp/raijin-batch-driver-frozen-root.xml`; inclui os 32 casos de driver
SQLite/PostgreSQL, Root e invariantes concorrentes PostgreSQL. O ensaio de
100 mil objetos foi explicitamente não selecionado (uma variante), não
reclassificado como prova atual. Primeira integração: **151 aprovados, 12
ignorados/275,86s**, `/tmp/raijin-batch-driver-postgres-integration.xml`, anterior
aos últimos ajustes de justiça/pendência; grupos sobrepostos, não somar.
Regressão ampliada sobre a primeira integração: **236 aprovados/635,77s**, sem
ignorados, `/tmp/raijin-batch-driver-root-lifecycle-regression.xml`; reconstrução,
validação, cutover, lifecycle Batch e migrações. Os 80 cobrem os últimos ajustes
de driver; não apresentar os 236 como nova regressão integral da ferramenta.

### Dependências de amostras Batch e preparo explícito de índices

O trigger privado de dependências registra somente identidade de objeto em
rename de chave, troca de ID ou exclusão. Atualização de progresso/bytes não
gera esse hint. O objeto pode pertencer a outra source legada: a seleção do
resultado segue tentativa → wave → source, não a source do objeto. A recuperação
de uma dependência percorre somente referências já aplicadas e indexadas por
`(tenant_id, object_id, result_id)`, nunca busca resultados operacionais pelo
objeto. Hints repetidos não reiniciam o cursor em execução; solicitam outra
passagem derivada, limitada pelo mesmo orçamento/deadline do Root.

Existência, teto e página de referências no PostgreSQL materializam uma única
chave seletora e fazem um seek LATERAL com LIMIT interno. Não materializam
membros. A versão simples da consulta de existência podia preferir varredura
quando um objeto tinha muitas referências, mesmo com índice presente. O
seletor correlacionado evita essa estimativa baseada na constante densa; a
ordenação externa envolve somente a página limitada, não o histórico. SQLite
mantém o seek direto. O mesmo acesso atende os donos tentativa/wave derivados.

Uma exclusão pode remover centenas de resultados e seu objeto na mesma
transação. Enquanto o Root compensa isso em páginas, ainda podem existir
referências aplicadas ao objeto removido. Nesse intervalo o motivo conserva
sua contagem aplicada exata, mas `samples_json=null` marca amostras pendentes;
o leitor privado recusa a página, sem encurtar amostras, inventar zero ou
voltar ao inventário. A mesma transação agenda reparo durável da dependência.
A primeira página de compensação consegue confirmar; as seguintes eliminam
as referências/grupos ou restabelecem três amostras válidas. Pacotes novos
com evidência de objeto inválida continuam sendo recusados com rollback.

O índice adicional é criado somente junto a uma tabela derivada nova/vazia.
`install/create_all` não o acrescenta a uma tabela preexistente; nem startup,
tick ou requisição tenta construir índices ausentes sobre dados existentes.
O schema permanece 49. Antes da ativação física será obrigatório validar todos
os índices, incluindo os do domínio; a existência do schema não prova isso.

Comandos administrativos locais, para uma janela aprovada (não executados na VM):

```bash
PYTHONPATH=/app python3 scripts/prepare-console-batch-indexes.py check
PYTHONPATH=/app python3 scripts/prepare-console-batch-indexes.py prepare --confirm --timeout-seconds 1800
```

`check` consulta apenas catálogos e devolve código 2 se algum índice está ausente
ou inválido. `prepare` exige PostgreSQL e confirmação explícita; usa a barreira
de manutenção e um advisory lock exclusivo de preparo, sem segurar o lock do
Root. Constrói somente os quatro índices fixos, com `CREATE INDEX CONCURRENTLY`
fora de transação, lock timeout de 1s e statement timeout configurável de 60 a
7200s por comando. Não ativa captura, inicia baseline nem altera controles.

São aceitos índices equivalentes com outro nome. A validação exige prefixo
btree completo e flags PostgreSQL valid/ready/live, rejeitando índices parciais
ou colunas apenas INCLUDE. Conflitos de nome são detectados antes do primeiro
build; não há DROP, substituição automática nem `IF NOT EXISTS` que esconda
definição incompatível. O processo não é atômico: índices já concluídos são
preservados se outro build falhar. Um build interrompido pode deixar índice
inválido; inspecionar e aprovar sua correção separadamente, não repetir às
cegas ou remover índice do operador. Configurações da sessão/lock de preparo
são liberadas ao sair normalmente ou por exceção. Referências PostgreSQL:
[CREATE INDEX](https://www.postgresql.org/docs/16/sql-createindex.html) e
[pg_index](https://www.postgresql.org/docs/16/catalog-pg-index.html).

Primeira validação focada, anterior à ampliação da prova de existência:
**38 aprovados, 5 ignorados/79,77s**,
`/tmp/raijin-batch-dependencies-indexes.xml`. Inclui PostgreSQL real com índice
inválido após interrupção de build concorrente, manutenção/concorrência de
preparo, rollback de hint, objeto fora da source, exclusão de 600 resultados
e EXPLAIN ANALYZE READ ONLY com 25 mil referências. O seek de objeto retorna
no máximo duas linhas usando o índice completo, sem descarte por filtro e
com menos de cem blocos. Os ignorados são variantes PostgreSQL em SQLite e
o ensaio de plano nesse backend, não testes omitidos de produção. A ampliação
encontrou a escolha ruim no probe de existência; após o reparo, a prova atual
de existência/teto/página em ambas as extremidades passou: **2 aprovados,
2 ignorados/12,76s**, `/tmp/raijin-batch-object-seek-fixed.xml`. São casos
sobrepostos ao primeiro grupo, não somar; regressão integrada será registrada
separadamente sobre o código final.

Recuperação, driver Root, objetos e preparo de índices sobre o código final:
**112 aprovados, 9 ignorados/218,68s**,
`/tmp/raijin-batch-object-final-driver.xml`. Uma primeira regressão ampliada,
executada junto a essa suíte no mesmo banco de testes, terminou com 182
aprovados/14 ignorados e um lock timeout no build concorrente; esse resultado
não é verde nem regressão completa. DDL concorrente também espera transações/
snapshots antigos, inclusive de outras tabelas nas condições documentadas pelo
PostgreSQL. O timeout de 1s foi mantido: a regressão final deve executar esse
grupo sem outra suíte concorrente, em vez de relaxar a proteção operacional.

A matriz de cardinalidade ampliada também passou: **4 aprovados, 4 ignorados/
19,59s**, `/tmp/raijin-batch-object-cardinality-plans.xml`. São 25 mil referências
com duas ou milhares de identidades distintas, variando a posição do objeto
selecionado, incluindo o probe de existência e os seeks de teto/página reais.
Esse grupo amplia, mas se sobrepõe aos anteriores; não somar suas contagens.

Regressão Batch encerrada sobre o código de produção final: **224 aprovados,
18 ignorados, nenhuma falha/392,39s**,
`/tmp/raijin-batch-dependencies-final-regression.xml`; captura, resultados,
recuperação, motivos, driver Root, objetos, índices e lifecycle SQLite/PG.
Os ignorados são variantes dependentes do backend. O grupo DDL terminou sem
outra suíte concorrente. A matriz de cardinalidade acima e a prova atual de
seeks derivados por tentativa/wave (**1 aprovado, 1 ignorado/8,34s**,
`/tmp/raijin-batch-owner-seek-current.xml`) complementam a coleção desse grupo;
não somar resultados sobrepostos. Permanecem quatro avisos preexistentes de
depreciação FastAPI. Esta é regressão Batch, não de toda a ferramenta nem F5.

Este checkpoint ainda é privado: integração física/expansão e comparação
entre gerações permanecem bloqueadas, assim como publicação do DTO completo.
Nenhum novo leitor público foi considerado concluído por estas provas.

### Captura física Batch explícita e órfãos — schema 50

`console_batch_activation` mantém um controle físico pequeno e independente
dos namespaces substituíveis. Registra tenant canônico, versão do protocolo,
hash do cohort congelado e estado habilitado. A migração cria essa tabela
vazia e acrescenta três campos pequenos ao checkpoint Batch: cursor/teto e
conclusão da passagem por referências aplicadas. Não ativa produtores,
enumera resultados, cria índices operacionais ou troca flags/baselines.
Descrição/checksums anteriores e contrato de GC V10 continuam imutáveis.
O controle físico global não pertence à lista de limpeza por namespace.

Após preparo aprovado dos índices e bootstrap explícito do Root, os comandos
administrativos abaixo administram somente esta captura; **não executados na VM**:

```bash
PYTHONPATH=/app python3 scripts/console-read-models.py enable-batch-results --confirm
PYTHONPATH=/app python3 scripts/console-read-models.py disable-batch-results --confirm
```

Seguem o cohort já congelado; opções de source/projeto/escopo/all são recusadas.
Usam token de manutenção, lock do único escritor e barreira física nas quatro
tabelas envolvidas, com lock timeout de 1s. Um produtor em escrita pode fazer
a ativação falhar atomicamente; seu commit anterior será descoberto pelo
bootstrap posterior. Não mudar os limites nem fazer retry cego sob carga.
Desabilitar interrompe somente a captura Batch, não cancela restores AWS ou
pausa transferências. Preserva inbox, ledger, motivos, referências e jobs.

Os triggers de tentativa/wave emitem apenas hints de mudança de dono/ID ou
exclusão. São independentes do filtro do trigger comum: um pai fora do piloto
pode continuar tendo referências aplicadas ou escritores RR antigos.
Atualização DescribeJob/status/contadores não reinicia filhos; nenhum trigger
enumera descendentes. A dependência de chave do objeto continua incluindo
referências legadas entre sources. PostgreSQL usa ativação física, sem depender
de um flag novo invisível a uma transação RR antiga. SQLite usa guards no
controle e remoção dos triggers específicos ao desabilitar.

Reativação após captura OFF/lacuna reinicia somente cursores limitados, sem
apagar totais, sobrescrever jobs em execução ou resetar seus cursores. Descobre
donos no catálogo operacional **e** nas referências já aplicadas. Sem a segunda
passagem, uma wave excluída durante OFF deixaria contadores órfãos para sempre.
A passagem derivada usa PK por namespace/resultado e teto finito; deduplica
até uma página de donos em memória, sem DISTINCT/GROUP BY global. EOF também
debita o orçamento do Root. Concluir o catálogo sozinho não encerra pendência.
Alterações e cursor/job têm rollback comum. Novos campos possuem defaults de
servidor seguros para o contrato de inserção antigo, inclusive em schema novo.

Expansão piloto→ALL participa da manutenção e inclui resultados na barreira.
Atualiza o hash físico e solicita ambas as passagens, preservando evidência
aplicada e jobs. Repetir enable saudável ou reinstalar não reseta progresso.
SUSPENDED para consolidação conserva captura; retomada consome o inbox retido.
Candidata clona somente intenção e cursores novos, não o controle físico nem
uma prova de cobertura. Cancelamento/GC preservam o controle global/canônico.

No startup, somente um opt-in existente, coerente e fisicamente saudável pode
ser reinstalado. Trigger ausente/desabilitado ou cohort incompatível não causa
reparo/backfill implícito nem derruba o restante da plataforma: Batch permanece
indisponível e requer reativação explícita para reconciliar a lacuna. O operador
pode inspecionar `batch_recovery.capture_ready` sem ler o inventário. Captura
saudável **não** significa `publication_ready`: comparação entre gerações,
DTO integral e históricos paginados ainda são gates pendentes. Este checkpoint
não migra o endpoint público do relatório nem fecha F4/F5.

Evidências locais encerradas, com escopos/versões separados; não somar grupos
sobrepostos nem transformar estes resultados em aceite integral da ferramenta:

- Batch, lifecycle e migrações: **293 aprovados, 20 ignorados/611,36s**,
  `/tmp/raijin-schema50-batch-final.xml`; coleção iniciada antes do ajuste
  final de startup degradado e do acesso pontual a células globais.
- Root e reconstrução/validação/troca/GC: **303 aprovados/822,05s**,
  `/tmp/raijin-schema50-root-generations.xml`; mesma versão anterior ao
  último ajuste do construtor global, com Batch desativado por padrão.
- Captura física/CLI após o ajuste de startup: **41 aprovados, 4 ignorados/
  115,67s**, `/tmp/raijin-batch-physical-final.xml`; inclui commits RR tardios
  após entrada/saída do dono e a fronteira já consumida pelo Root.
- Indicadores sobre o acesso pontual/guard finais: **56 aprovados/267,55s**,
  `/tmp/raijin-batch-global-cell-metrics-regression.xml`; eventos, operações,
  observabilidade e ensaio de vinte mil células privadas. Migração focada
  anterior: **4 aprovados/15,85s**, `/tmp/raijin-schema50-batch-migration.xml`.
- Preparo de índices isolado sobre schema 50: **19 aprovados, 4 ignorados/
  26,66s**, `/tmp/raijin-schema50-batch-indexes.xml`; sem outras suítes locais
  ativas durante os builds concorrentes.

Os ignorados são variantes PostgreSQL sem aplicação em SQLite. Permanecem
quatro avisos FastAPI preexistentes. Nenhuma intervenção na VM/cloud.

Ao habilitar muitas tentativas, o construtor global de eventos não pode usar
`groups(global,0)`: isso também carregaria dimensões privadas históricas de
Batch/autenticação. `View.cell` faz lookup de uma dimensão por PK e a mantém
somente no cache daquela publicação. O indicador de eventos usa apenas
`event-window`, sem alterar seus valores. Enumeração/preload globais por essa
API são recusados; grupos de source/wave permanecem disponíveis. Prova com
20 mil células Batch confirma uma linha, sem filtro residual e menos de vinte
blocos no PostgreSQL READ ONLY. A regressão dos indicadores é registrada junto
das evidências finais; não transferir crescimento do inventário para outra
varredura de histórico derivado.

Próxima unidade: fechar comparação Batch exata e retomável entre namespaces,
com acesso paginável por PK aos contadores/motivos e invalidação sob escrita.
Avaliar o escopo das células privadas antes de implementar essa paginação;
não substituir equivalência de conteúdo por contagens ou hashes agregados,
nem criar seleção por prefixo que possa varrer o histórico global.

### Contadores Batch por tentativa numérica — schema 51 / pacote V2

Os novos pacotes internos usam `batch_v=2` e mantêm contadores em
`(tenant, scope_type=batch-attempt, scope_id=attempt_id, dimension=counts)`.
O ID numérico faz parte da PK existente; leitura de uma tentativa e paginação
entre tentativas não precisam interpretar strings nem filtrar um prefixo das
dimensões globais. Não há índice novo nem mudança de aceitação AWS: o kernel
de diagnóstico/motivos continua V1, com as mesmas quatro classes exclusivas.

Pacote V1 é aceito somente para calcular a subtração do predecessor aplicado.
O resolvedor atual, referências e motivos exigem pacote V2. Ao substituir um
resultado, o Root retira sua contribuição da antiga célula global e a adiciona
à célula numérica na mesma transação de ledger/referências/motivos. Repetir a
entrega não soma novamente. Exclusão ou movimento para fora do cohort remove
a contribuição antiga sem inventar uma nova. Rollback preserva ambos os lados.

A migração 51 só solicita outra passagem pelos checkpoints de referências já
existentes. Preserva cursores de domínio/jobs vivos, captura e controles ativa/
candidata; não cria opt-in nem lê ledger/células/inventário durante startup.
O Root enumera donos aplicados em páginas e re-resolve resultados usando seu
orçamento habitual. Donos já excluídos também são compensados. Repetir a
migração não reinicia replay parcial. Ausência do checkpoint continua OFF.
O contrato de limpeza por namespace V10 é suficiente: muda o valor das chaves,
não a PK nem a lista de tabelas. Testes incluem limpeza das novas células da
candidata preservando as da ativa e o controle físico global.

`console_batch_results.counts` e `counts_page` são leitores privados, não
endpoints nem prova de cobertura. Um lookup ausente retorna `None`, não zero.
A página usa ordem numérica e uma linha de lookahead; valida também essa linha,
para não ocultar dimensão inesperada do mesmo ID ao avançar o cursor. Leituras
limitam o JSON no SQL e rejeitam contagem booleana/float/negativa/fora de faixa,
campos desconhecidos e soma das classes diferente do total. Não fazem fallback
para a célula V1 ou para resultados operacionais. O futuro compositor precisa
provar captura, geração e término do replay antes de usar ausência como zero.

Escopos privados não viram snapshots genéricos nem invalidam o executivo a
cada resultado Batch. A transição pode ainda compensar células globais V1;
por isso o guard de leitura global pontual do schema 50 permanece necessário.

Prova focada: **62 aprovados, 2 ignorados/147,26s**,
`/tmp/raijin-batch-counter-scope-upgrade.xml`. Inclui compensação parcial sem
duplicação, reimport, pai excluído, rollback de atualização e de migração,
idempotência, paginação numérica e PostgreSQL READ ONLY com 25 mil células.
Planos naturais usam PK, sem filtro residual, sort/aggregate/seq scan e com
menos de trinta blocos; lookup retorna uma linha e página até três com lookahead.
Compatibilidade das migrações anteriores: **4 aprovados/18,36s**,
`/tmp/raijin-schema51-previous-migrations-fixed.xml`; o guard aceita exatamente
a atualização pequena dos checkpoints introduzida na 51, não escrita em dados
aplicados ou ativação. Grupos se sobrepõem; não somar suas contagens.

Regressão integrada encerrada sobre a implementação atual: **258 aprovados,
10 ignorados, nenhuma falha/598,72s**,
`/tmp/raijin-schema51-batch-root-final.xml`; escopos/upgrade, resultados,
motivos, driver Root, recuperação, ativação física, lifecycle e migrações em
SQLite/PostgreSQL. Os ignorados são variantes dependentes do backend; quatro
avisos FastAPI preexistentes. Inclui as novas células na limpeza da candidata,
preservando ativa e controle físico. Não é regressão integral da ferramenta,
prova de equivalência Batch entre gerações nem aceite operacional F5.

A comparação entre gerações e o relatório público completo continuam pendentes.
Esta unidade prepara o acesso limitado; não afirma equivalência nem libera
promoção do produtor/leitor na VM.

### Comparação Batch exata entre gerações — schema 52 / GC V11

O Root agora compara contadores por `(attempt_id, dimension)` e motivos por
`(attempt_id, reason_id)` nas duas gerações. A baseline faz duas buscas de PK
limitadas e mescla somente essas páginas, usando a ordenação do banco. Cada
família tem teto finito, cursor persistido e orçamento máximo de 512 chaves.
Não há soma/hash global usado como substituto de equivalência. A comparação
inclui classificação, política, contagem, ordem, primeiro resultado e as três
amostras persistidas; JSON/texto são limitados no SQL antes da decodificação.

Triggers transacionais nas duas tabelas derivadas retêm as chaves alteradas,
incluindo OLD/NEW em mudanças de dono e exclusões. Não leem histórico original
nem enumeram filhos. Mudanças abaixo do cursor ou após EOF invalidam a prova
e retiram READY na mesma transação. Upserts sem alteração não invalidam.
Páginas de dirty keys usam bloqueio de linha: um produtor concorrente que
encontra um ack em andamento recoloca a chave depois de seu commit, em vez
de ter sua notificação apagada. Erros conservam a chave com backoff; alteração
efetiva acorda a chave. Diagnóstico mostra até 20 IDs e uma linha de lookahead,
incluindo retries futuros, sem corpos de erro AWS nem nomes das amostras.

Baseline, invalidações e validação dos demais DTOs têm turnos separados para
evitar starvation. Comparações financeiras já congeladas terminam normalmente.
A promoção exige intenção nas duas gerações, captura física pronta, filas de
recuperação vazias e comparação exata concluída. Um Batch desativado nos dois
lados não cria intenção implícita. Reinstalar trigger derivado ausente marca
RESEED: apenas o Root admitido refaz os tetos; não reaproveita prova de antes
da lacuna nem reconstrói dados no startup. Trigger desabilitado não é reativado
silenciosamente; o fence permanece fechado.

A migração 52 instala metadados vazios e esses triggers, sem ativar Batch,
enumerar resultados ou resetar ledgers. O GC V11 acrescenta dirty/control por
namespace; o contrato V10 permanece imutável. Checkpoints vivos conhecidos
são traduzidos preservando o cursor da tabela; DONE, políticas desconhecidas
e cursores de cauda incompatíveis não são reinterpretados. Cancelar candidata
limpa a prova em páginas e preserva a ativa e a captura física global.

Provas locais: comparação/lifecycle **76 aprovados/248,42s**, antes da inclusão
do diagnóstico e dos testes de escala/concorrência, em
`/tmp/raijin-batch-validation-lifecycle-postgres.xml`. Escala/diagnóstico/corrida:
**4 aprovados, 2 ignorados/16,42s**, em
`/tmp/raijin-batch-validation-scale-race.xml`. Com 40 mil células, 10 mil grupos
e 10 mil retries futuros, planos naturais READ ONLY mantêm buscas indexadas,
até 21 linhas por ramo e menos de 180 blocos por consulta. A corrida observa
o produtor realmente bloqueado em `pg_stat_activity` antes de liberar o ack;
depois comprova a notificação conservada e a divergência detectada.

O teste ponta a ponta usa o Root real: baseline, reconstrução, READY, corrupção
da candidata recusando promoção, reparo, cutover e novo resultado pelo inbox
canônico após a troca. Isso fecha o bloqueio interno da comparação Batch;
não fecha a composição integral/paginação do relatório público nem os demais
consumidores e F5. Nenhuma VM, cloud ou branch main alterada por esta unidade.

O decodificador de motivos agora é compartilhado por paginação e comparação.
O limite de amostras no SQL é `3*(2048*12+2)+4` caracteres (73.738): o JSON
canônico usa `ensure_ascii`, e um caractere astral ocupa dois escapes de seis
caracteres. O envelope anterior de 40 mil recusava amostras legítimas desse
caso. Não foi reduzido o contrato de três chaves de até 2048 caracteres.
Codificação inválida, profundidade excessiva, contagem/ordenação/ID inválidos
ou amostra aguardando reconciliação continuam sendo indisponibilidade, nunca
lista vazia. A linha de lookahead também é validada antes de emitir cursor.
Revalidação final desse ajuste e da comparação: **93 aprovados, 3 ignorados/
222,74s**, `/tmp/raijin-batch-reason-envelope-postgres.xml`, SQLite/PostgreSQL.
Inclui equivalência com o fold legado, paginação/EXPLAIN natural, o envelope
Unicode máximo e o ciclo Root/reconstrução/cutover após o ajuste. Quatro avisos
FastAPI preexistentes. Não somar esta execução aos grupos sobrepostos acima.

### Timeline de wave sobre marcos aplicados — schema 53

O renderer existente usa no contexto privado seis seletores esparsos no índice
de fatos: submissão/aceitação/falha Batch, conclusão de inventário não-probe,
tentativa com manifesto e tentativa com Job ID. A primeira/última ocorrência
é obtida pelo timestamp indexado, não pelo ID de inserção. O inventário precisa
estar concluído antes da criação da wave. Preserva a semântica de NULL e o
fallback explícito de discovery_completed_at já persistido na source.

As mudanças normais de metadados substituem os aliases na mesma transação do
ledger/fatos; alteração de tipo/dono/data e exclusão não deixam marcos antigos
acumulados. Nenhum manifesto/corpo de erro/Job ID é copiado para o ledger.
O único detalhe operacional é um lookup de tentativa por PK, de três campos,
Job ID limitado no SQL e digest conferido contra o pacote aplicado. Se esse
detalhe mudou antes de consolidar, a publicação aguarda; não mistura revisões.

A migração 53 reinicia somente os pequenos checkpoints de events/discovery_jobs/
restore_attempts. O replay existente do Root identifica pacotes sem versão,
re-resolve-os com o orçamento compartilhado e gera os seletores. Não cria
índice sobre histórico nem calcula timeline no startup/GET. Enquanto faltar
cobertura dos três streams, não tratar ausência como marco pendente conhecido.
Os aliases seguem a limpeza por namespace de console_read_facts já existente,
sem alteração do contrato GC V11. Não há novo leitor público até compor e
validar o restante do relatório e tornar seus históricos pagináveis na UI.

### Diagnóstico Batch no compositor privado

`console_batch_report.page` serve o mesmo núcleo de classificação/recomendação
que o diagnóstico operacional, mas a partir do vetor e dos grupos aplicados.
O adaptador só aceita o contexto privado do builder, namespace/cohort correto,
baseline e fatos completos, captura Batch íntegra, recuperação concluída e
metadados de pais aplicados. Não instala nem avança nada. Falta de cobertura
mantém o último documento publicado indisponível/desatualizado, sem fold legado.

Somente após esses fences uma célula ausente pode significar zero. Um lookup
indexado de existência de membros deve concordar com a presença do contador;
motivos ausentes ou que contradizem os totais não são publicados como vazios.
As páginas preservam até 100 motivos (padrão 50), ordem/samples legados e cursor
com lookahead validado. Totais/recomendação são da tentativa inteira, não da
página. Para continuação, uma leitura adicional top-1 conserva o motivo líder
no texto do resumo. O DTO inclui `reason_pagination`, sem ocultar que faltam
motivos. Não existe carregamento em loop de todas as páginas no compositor.

O serializer privado usa esse adaptador; a função operacional mantém o fold
autoritativo para decisões de restore, sem mudar aceitação/reenvio/custo AWS.
Isso ainda não registra `wave-report`: a paginação acessível de tentativas,
tarefas, motivos e históricos e a publicação/leitura integral são o gate seguinte.
Não promover uma página parcial sem seus controles de navegação na console.

Revalidação do adaptador e da integração privada: **19 aprovados, 1 ignorado/
172,18s**, `/tmp/raijin-batch-report-final.xml`, SQLite/PostgreSQL. Inclui o
relatório inteiro com completion report importado, equivalência operacional,
121 motivos por páginas, entrada pendente/OFF, escopo, READ ONLY e rejeição
de presença de contador/membros contraditória. Não é regressão integral nem
ativação do leitor público. As provas da próxima paginação precisam tratar
mudança da tentativa sem depender da versão global (que muda durante cópias).

### Cursores Batch por tentativa — schema 54 / GC V12

Cada página contém cursor opaco, limitado e assinado, ligado ao namespace,
geração, tentativa e revisão daquela evidência. O padrão não usa versão global
do Root: progresso de cópia não invalida um Batch estável. Uma mudança real
de contador/motivo/amostra gira epoch na mesma transação de dados; rollback
desfaz ambos, upsert idêntico não invalida. A tentativa vazia conserva tombstone
até a limpeza do namespace. A leitura confere fingerprint antes/depois, sem
hash/soma/varredura de histórico. Mudança durante a navegação exige reiniciar
somente aquela coleção, não mesclar revisões.

A assinatura comprova emissão pelo servidor, não concede autorização. O futuro
endpoint deve exigir as mesmas permissões e validar o dono atual da tentativa.
A chave de assinatura permanece no controle privado do banco; nunca retornar
a linha inteira, incluí-la em diagnóstico ou mostrá-la em comandos de suporte.
`report_pagination` no status administrativo mostra só instalação, prontidão,
protocolo e geração, com leituras pequenas. Não expõe chave nem epochs de dados.

Se faltar trigger de revisão, a paginação fica indisponível. Reparar sua
instalação troca somente a geração de rastreamento para invalidar os cursores
da lacuna. Não reativa trigger desabilitado. Protocolo/chave incompatível fica
fechado sem impedir startup dos demais painéis nem sobrescrever política.
Não há ação de reparar, ativar ou consolidar em uma requisição de leitura.

A 54 instala tabela vazia de epochs por tentativa, um pequeno controle privado
e triggers derivados. Não ativa Batch nem reenumera resultados. O GC V12
limpa epochs depois das tabelas que os geram durante exclusão, evitando
ressurreição de metadados de candidata cancelada. O controle global é protegido;
V11 é imutável e apenas checkpoints vivos reconhecidos são traduzidos, mantendo
suas posições. Detalhes/UX/publicação/leitor integral continuam sendo o gate
seguinte: o compositor privado não habilita `wave-report` sozinho.

### Navegação dos motivos publicados, sem recálculo na leitura

A continuação GET em `/api/waves/{wave}/restore-attempts/{attempt}/reasons`
exige autenticação VIEWER normal, dono atual da tentativa/cohort, flag do
relatório e metadado de publicação compatível. Só depois verifica a assinatura
e o epoch e busca até 100 linhas no índice derivado. Não lê o payload inteiro
do documento nem o inventário/resultados originais; não chama o compositor,
fold ou consolidação. Assinatura válida mais epoch igual preservam a cobertura
comprovada quando o Root emitiu o cursor. Mudança de epoch/geração é 409 e
exige reiniciar a coleção; falha de rastreamento/publicação é 503, não vazio.

O componente `wave-report-reason-pages.js` preserva os totais do resumo e
mostra uma página por vez, com Início/Anterior/Próxima e download explícito da
página JSON. A memória de navegação guarda até vinte cursores recentes; as
primeiras páginas permanecem acessíveis pelo botão Início. Abrir o modal não
inicia leituras de detalhe extras. Fechar ou substituir o relatório cancela a
requisição; respostas antigas não alteram outra wave. Erros preservam o que
já está visível, sem retry automático ou ação AWS. A reabertura é só GET do
relatório publicado. A exportação JSON inicial deixa explícito que contém a
página inicial e seus cursores, não todo o histórico.

Provas: endpoint **22 aprovados, 1 ignorado/169,48s**,
`/tmp/raijin-reason-page-endpoint-final.xml`; Chromium **12 aprovados/11,70s**,
`/tmp/raijin-reason-pages-browser-final.xml`. Contratos de consulta, HTTP
autenticado, paginação extensa, DOM limitado, download, erros e respostas
obsoletas. Não é aceite F5. Leitor/publicação do relatório completo permanece
desabilitado até fechar também seus demais históricos; testes não promovem VM.
Reabertura descarta somente a entrada de cache daquele relatório, sem clique
duplicado durante a requisição. Chromium com esse caso: **13 aprovados/15,27s**,
`/tmp/raijin-reason-pages-browser-refresh.xml`. Regressão anterior congelada
em `5f6ecc7`: **466 aprovados, 6 ignorados/1829,23s** nos dois bancos,
`/tmp/raijin-schema54-frozen-5f6ecc7.xml`; não inclui esta unidade posterior.

### Históricos aplicados do relatório (schema 55; compositor ainda privado)

`console_report_records` conserva somente campos públicos allowlisted de tarefas,
tentativas Batch, intervalos da lane e lotes de despacho. Root atualiza/removê-los
na mesma transação de contribuição/ack, inclusive correções e mudança de wave.
O ledger guarda versão e digest desses campos, não outra cópia dos textos. Isso
mantém válidos os leitores estritos dos pequenos pacotes de timeline/Batch.

A seleção por wave tem índice numérico e temporal `(order_at,id)`, com índice
específico de kind para o último polling. Lê no máximo 100 registros mais uma
linha de lookahead validada; a continuação é keyset, não OFFSET. Intervalos sem
bytes e empates de horário continuam visíveis. A ordem pública cronológica é
preservada dentro da página; os totais independentes não diminuem ao paginar.

Textos têm limites no SELECT operacional do produtor, antes de atravessar o
driver. Prévias longas trazem os campos/comprimentos explícitos, inclusive um
polling fora da página de tarefas. Texto desconhecido ou registro inválido não
vira histórico vazio. Acesso ao texto excedente, endpoints/UX das continuações
e protocolo de revisão das coleções ainda são gates para o leitor público:
`wave-report` NÃO está registrado/promovido nesta etapa. Metadados de continuação
do compositor privado ainda não são uma API pública de autorização.

A migração 55 instala tabela/índices derivados vazios e solicita replay limitado
dos quatro tipos de metadados já capturados. Não consulta histórico original,
não altera contribuições/controle, não inicia reconstrução e não repete o reset
na segunda execução. GC V13 acrescenta só a nova tabela, mantendo V12 imutável e
traduzindo explicitamente checkpoints conhecidos sem perder cursor/posição.

Provas iniciais: **11 aprovados, 1 ignorado/65,97s**,
`/tmp/raijin-records-scale-and-migration.xml`, incluindo PostgreSQL READ ONLY
com 20 mil registros, seeks naturais de seis linhas e menos de quarenta blocos;
SQLite migrações/limpeza **98 aprovados, 77 ignorados/66,10s**,
`/tmp/raijin-schema55-migrations-gc-corrected.xml`. Registros ignorados nesse
último comando exigem ambiente PostgreSQL não configurado para aquela execução.
Não somar suítes sobrepostas nem tratar como aceite F5.
Rollback/DTO/replay atuais: **9 aprovados/194,09s** nos dois bancos,
`/tmp/raijin-records-current-atomic-dto.xml`. Prévia de polling fora da página
e Unicode astral máximo: **3 aprovados/9,99s**, SQLite/unidade,
`/tmp/raijin-records-preview-final.xml`. Regressão maior ainda em execução.

### Continuação HTTP/UX dos históricos e texto excedente (schema 56)

Cursores dos históricos são assinados com domínio criptográfico próprio e
fixam namespace/geração, wave, tipo, revisão da coleção e posição do keyset.
Não são autorização. O GET `/api/waves/{wave}/report/history/{kind}` exige
VIEWER normal, cohort/flag e publicação compatível. Lê só uma página derivada,
sem documento completo, fold, consolidação ou consulta de histórico original.
Alteração real de um registro gira a revisão da coleção no mesmo commit;
movimento invalida dono antigo e novo e exclusão mantém tombstone. Replay
idêntico, outra coleção e progresso global de cópia não invalidam o cursor.
Conferência antes/depois fecha corridas. Alteração é 409; falta de tracking ou
publicação é 503; token inválido é 400. Não há fallback pesado.

`console_report_history_control` é controle global protegido, sem chave própria:
reutiliza a chave privada existente com separação de domínio. Triggers derivados
mantêm `console_report_history_epochs`; reparar lacuna gira somente a geração
desse rastreador sem varrer histórico. Não reativa trigger desabilitado nem
rebaixa protocolo futuro. Migração 56 só cria metadados/triggers vazios; GC V14
remove epochs DEPOIS dos registros para não ressuscitar tombstones na limpeza.
Contrato V13 congelado; tradução explícita conserva posições/cursor conhecidos.

O GET `/api/waves/{wave}/report/text/{kind}/{id}/{field}` permite só os campos
públicos allowlisted e seu dono atual. Usa PK e `substr` com no máximo 8192
caracteres + 1 de lookahead, sem `length(full_text)`, ORM completo ou contagem.
Retorna `CURRENT_OPERATIONAL_TEXT`/`CURRENT_CHUNK_ONLY` e observação temporal:
cada trecho é atual, não uma promessa de exportação imutável da concatenação.
A publicação do resumo é identificada separadamente. Campo/dono/publicação
inválidos não expõem texto; ambos os endpoints usam os controles normais de auth.

O modal mantém as seções ricas e acrescenta controles explícitos recolhidos,
sem GET extra ao abrir. Guarda uma página atual/inicial por coleção e até vinte
cursores de retorno, sem DOM/histórico crescente. Textos têm um trecho por vez
e posições limitadas; tabelas têm seu próprio scroll horizontal, sem sobrepor
controles. Download de página é local/limitado e o JSON inicial é identificado
como páginas iniciais. Idiomas PT/EN. Trocar coleção/relatório ou fechar cancela
e descarta respostas antigas; o carregador principal também impede que uma
resposta atrasada de outra wave substitua o modal atual.

Evidências SQLite/PostgreSQL: **43 aprovados, 1 ignorado/155,31s**,
`/tmp/raijin-history-pages-and-reasons.xml`; texto **14 aprovados/12,87s**,
`/tmp/raijin-report-text-chunks.xml`; código atual/HTTP autenticado/DTO
**45 aprovados, 2 ignorados/204,63s**,
`/tmp/raijin-history-text-current-dto.xml`. Suítes se sobrepõem.
Migração/limpeza específica **6 aprovados/17,91s**,
`/tmp/raijin-history-migrations-cleanup.xml`; seek natural READ ONLY sobre
20 mil coleções **1 aprovado, 1 ignorado/6,63s**,
`/tmp/raijin-history-epochs-scale.xml` (até uma linha, menos de vinte blocos).
Migrações/GC SQLite **98 aprovados, 77 ignorados/59,86s**,
`/tmp/raijin-schema56-migrations-gc.xml`.

Chromium final: **25 aprovados/28,87s**,
`/tmp/raijin-report-pagers-layout-final.xml`, com PT/EN, texto, downloads,
respostas fora de ordem e tema real em 1460×960/390×844. Capturas locais
`/tmp/raijin-history-pager-desktop.png` e `/tmp/raijin-history-pager-mobile.png`
revisadas; controles externos cabem e tabelas largas rolam dentro do quadro.
Isso não substitui a homologação do produto completo.

O relatório ainda NÃO é registrado/promovido: faltam amostra de objetos sem
COUNT, diagnóstico acessível por tentativa histórica, recuperação histórica
limitada e publicação/invalidação/comparação integral (inclusive registros fora
da primeira página). A existência de cursores e testes privados não prova F5.
O desenvolvimento continua só na feature; main/VM/cloud não são alterados.

### Amostra de objetos publicada com o relatório (schema 57)

`console_report_vector_members` mantém só namespace/geração/objeto/wave. Não
duplica chaves, estados ou outro corpo do inventário. Participa do MESMO prefixo
contabilizado, transação, checkpoint e virada dos vetores quantitativos; um
buraco de replay não permite publicar membros posteriores como completos.
Inserção tardia abaixo do cursor, reassociação e exclusão usam a compensação
normal. Progresso/estado sem mudança de pertencimento não reescreve esse índice.

A política dos vetores agora identifica a cobertura de membros. Um produtor
explicitamente habilitado reconstrói sua geração sob o orçamento existente;
não habilita produtor OFF nem executa enumeração na migração/startup. A política
numérica antiga continua reconhecida para compensação enquanto a nova constrói,
mas não é usada para afirmar disponibilidade da amostra nova. GC de geração
tem etapa limitada de membros antes de remover o marcador final; GC de namespace
V15 acrescenta só essa tabela e conserva contrato/cursores V14 conhecidos.

O compositor privado escolhe até vinte IDs em índice de wave da mesma geração
dos totais e verifica pacotes aplicados/revisão/dono. Somente esses vinte PKs
cruzam o adaptador de nomes/ETags, com texto limitado no SQL. É uma amostra
explicitamente ordenada por ID, não uma mudança na ordenação das listagens
completas. Alteração de nome, revisão ou dono antes do Root aplicar deixa a
publicação aguardando; ausência não vira vazio nem dispara fallback. Os estados
e tamanhos mostrados vêm do ledger aplicado, não do objeto operacional mais novo.

A amostra verifica também a geração/revisão quantitativa antes e depois da
leitura. Uma revisão ausente/alterada impede publicação, inclusive nas leituras
de referência concorrentes; estar na mesma geração não basta para misturar
contadores de um ponto e detalhes de outro.

A prova de plano encontrou um IN-list resolvido como faixa do ledger seguida
de filtro. Pacotes e metadados agora usam união fixa de até vinte buscas exatas
de PK: não dependem de distribuição/correlação do namespace para limitar essa
leitura. O navegador recebe `object_sample` no mesmo JSON e faz só um GET de
relatório; não chama `/objects`/COUNT nessa rota publicada. Amostra inválida
falha explicitamente, sem recalcular por endpoint legado. O legado não promovido
preserva seu contrato/listagem até o gate do leitor integral.

Evidências finais por escopo: amostra/rollback/rebuild/migração em SQLite e PG
**14 aprovados/321,78s**, `/tmp/raijin-object-sample-exact-current.xml`;
PostgreSQL READ ONLY com 20 mil objetos extras e índices derivados maiores
**1 aprovado, 1 ignorado/58,51s**, `/tmp/raijin-object-sample-scale-exact-pk.xml`:
três consultas de dados (além dos metadados de revisão), vinte linhas cada, sem Seq Scan/Sort/Aggregate ou linhas removidas
por filtro e menos de duzentos blocos por consulta. Prova de custo de consulta,
não de reconstrução integral/1 vs 10 consoles. Batch/DTO com PK exata
**2 aprovados/71,24s**, `/tmp/raijin-sample-exact-full-batch-dto.xml`;
Chromium **27 aprovados/32,31s**, `/tmp/raijin-report-embedded-sample-browser.xml`.
Migrações/GC SQLite **98 aprovados, 77 ignorados/77,83s**,
`/tmp/raijin-schema57-migrations-gc.xml`; contrato V14/cursor
**1 aprovado/3,05s**, `/tmp/raijin-sample-cleanup-cursors.xml`.
Não somar suítes sobrepostas. Relatório público ainda não registrado: recuperação,
diagnóstico por tentativa histórica e comparação/publicação integral permanecem
gates, além dos demais leitores e do aceite F5.
Regressão dos vetores e protótipo da amostra: **48 aprovados/1118,11s**,
`/tmp/raijin-report-object-sample-vectors.xml`; essa execução carregou o adaptador
anterior à troca para PK exata e ao fence final. Não substitui a revalidação
final da amostra; a política/compensação dos vetores permaneceu a mesma.
Versão final com fence e escala: **18 aprovados, 1 ignorado/495,81s**,
`/tmp/raijin-object-sample-final-fenced.xml`, nos dois bancos. Substitui como
prova final da amostra o ensaio anterior de catorze casos; não somar execuções.
Chromium com validação adicional dos itens publicados: **28 aprovados/44,96s**,
`/tmp/raijin-report-sample-browser-final.xml` (substitui o ensaio de 27 casos).

### Diagnósticos históricos persistidos de tentativas (schema 58)

`console_batch_diagnostics` acrescenta documento por namespace/tentativa, fila
coalescida e checkpoint de enumeração derivada. O Root existente, com a mesma
admissão de manutenção, transação, limite de entidades e prazo, produz no máximo
um documento por unidade dessa lane ou até cinquenta IDs do catálogo derivado.
O seed só avança pelos IDs realmente enfileirados; EOF também é cobrado. As
reservas incluem orçamento de uma entidade sob tráfego contínuo de cópia.

Notificações vêm das revisões Batch e dos metadados de relatório já aplicados,
nunca de um novo trigger em cada objeto original. O EOF da recuperação por
tentativa também invalida o documento, cobrindo ativação tardia sem mudança de
metadados. Novas notificações são imediatamente elegíveis, independentemente
da diferença entre relógio SQL e relógio do Root. Retentativas têm prazo e
índice parcial separados; ambas as lanes recebem preferência periodicamente.
O catálogo administrativo tem seu próprio índice/limite de vinte itens e
lookahead, não uma contagem ou sort da fila inteira.

A composição reutiliza o kernel operacional somente depois da cobertura Batch
completa. Persiste os totais globais exatos, resumo, primeira página de dez
motivos e continuação assinada; não refaz fold no GET. O JSON tem limite de
um milhão de caracteres mesmo com Unicode astral escapado e amostras longas,
digest e leitura SQL limitada. Ausência de relatório importado é
`NO_COMPLETION_REPORT`/diagnóstico nulo, não zero de aceitação inventado.
Metadados e ledger precisam ter o mesmo digest/dono. Geração, política,
revisão da tentativa e do checkpoint têm fences, inclusive depois da leitura.

Falhas preservam documento anterior, gravam só classe sanitizada do erro e
recuam a próxima tentativa. Um leitor pode servir esse último documento como
STALE, com data real, sem enfileirar nada. O compositor do relatório privado
exige documento atualizado. Sua página inicial de tentativas tem dez itens;
todas as tentativas restantes continuam acessíveis por keyset, sem reduzir os
totais nem eliminar histórico. A decisão operacional de reenviar restore
continua usando sua validação real, não este cache.

O GET `/api/waves/{wave}/restore-attempts/{attempt}/diagnosis` exige o mesmo
fence de cohort/flag/publicação do relatório e valida o dono operacional por
PK antes de ler o documento. VIEWER é suficiente; falta de publicação é 503,
dono inexistente/movido é 404. Não lê o JSON inteiro do relatório, resultados
originais, inventário ou AWS. A interface oferece consulta explícita na linha
histórica, com data, estado e paginação de motivos. Diagnóstico antigo mantém
a página conhecida, mas não usa seu cursor para misturar motivos de outra
revisão; informa que as continuações aguardam consolidação. Não oferece ação
de restore na tentativa histórica. Troca/fechamento/recolhimento aborta e
descarta respostas atrasadas, inclusive se o histórico for reaberto depois.

Migração 58 cria somente tabelas/índices/triggers derivados vazios e traduz
checkpoints de GC conhecidos V15→V16. Jobs são removidos depois das fontes
que os invalidam. Protocolo/política futuros e trigger PG desabilitado não são
revertidos. Reparo de lacuna reseta só checkpoints compatíveis; o Root recupera
o catálogo paginado depois, não durante startup/GET. Nenhuma ativação Batch,
varredura de resultados ou promoção automática faz parte da migração.

Esta unidade NÃO registra/promove `wave-report`. Continuam obrigatórios o
tratamento de snapshots de recuperação, comparação integral dos novos
documentos e de todas as caudas de histórico (não só páginas iniciais),
publicação/invalidação/CLI do leitor completo, consumidores restantes e F5.
As três novas tabelas têm ciclo de vida/GC próprios, não contam como prova
implicitamente coberta pela comparação genérica dos snapshots atuais.

Evidências locais iniciais: produtor/leitor **28 aprovados, 2 ignorados/256,33s**,
`/tmp/raijin-diagnostic-current-both.xml`, anterior ao fence final/integração HTTP.
Fences/protocolo nos dois bancos **6 aprovados/70,32s**,
`/tmp/raijin-diagnostic-read-fences-both.xml`; prazo/fairness SQLite
**2 aprovados, 2 ignorados/12,34s**, `/tmp/raijin-diagnostic-deadline-fairness.xml`.
Chromium final **27 aprovados/41,82s**,
`/tmp/raijin-history-diagnosis-browser-final.xml`, capturas desktop/mobile
`/tmp/raijin-historical-diagnosis-{desktop,mobile}.png` revisadas; é UX do
componente, não aceite F5. Migrações/GC SQLite **98 aprovados, 77 ignorados/91,70s**,
`/tmp/raijin-schema58-migrations-gc-final.xml`; ignorados condicionais exigem PG.
Regressão final do produtor/HTTP/índices ainda em execução; não antecipar aceite.

Regressão final dessa unidade concluída: **39 aprovados, 3 ignorados/412,49s**,
`/tmp/raijin-diagnostic-final-root-reader.xml`, SQLite/PostgreSQL; cobre VIEWER
real, rollback, movimentação/exclusão, clock, backoff e planos naturais com
20 mil documentos/retentativas adicionais. Os probes de fila nova, prazo e
catálogo administrativo não usam sort/scan/linhas removidas por filtro;
documento é uma PK, <20 blocos por consulta avaliada. Não é benchmark integral
de rebuild ou 1 vs 10 consoles. Distinção entre backlog e trabalho elegível
em backoff: **2 aprovados/19,63s**,
`/tmp/raijin-diagnostic-backoff-intent-both.xml`.

DTO completo e correção de relógio com índice parcial: **3 aprovados,
1 ignorado/95,76s**, `/tmp/raijin-diagnostic-clock-skew-dto-scale.xml`;
todas as quinze tentativas acessíveis apesar da página inicial de dez:
**2 aprovados/103,96s**, `/tmp/raijin-diagnostic-all-historical-attempts.xml`,
sem chamar o compositor durante a leitura. Ensaios têm sobreposição.
Chromium com erro/atualização/cancelamento do diagnóstico preservado:
**28 aprovados/52,04s**, `/tmp/raijin-history-diagnosis-browser-fault-final.xml`,
substitui o ensaio anterior de 27 casos. A regressão congelada em schema 57
permanece separada e em execução; não é aprovação da unidade 58 nem de F5.
Fence final adicional do tracking do checkpoint: **2 aprovados/17,02s** nos
dois bancos, `/tmp/raijin-diagnostic-final-seed-tracking-both.xml`; não aceitar
tracking alterado só porque sua revisão permaneceu igual.

Regressão congelada `32d8c83`: **94 aprovados, 4 ignorados/600,31s**,
`/tmp/raijin-schema58-frozen-32d8c83.xml`, incluindo o produtor/leitor de
diagnósticos, relatórios Batch e fundação Root. Regressão congelada anterior
`516d88c`: **394 aprovados, 5 ignorados/3373,17s**,
`/tmp/raijin-schema57-frozen-516d88c.xml`, cobrindo amostra/vetores/cabeçalho,
históricos, migrações/GC e fundação. A segunda não cobre a unidade 58; ambas
são verificações técnicas locais por escopo, não aceite de produção/F5.

### Base incremental para evidência histórica arquivada (privada, schema inalterado)

`console_archive_json` indexa posições de valores e contêineres no JSON
imutável de recuperação, sem reter seus corpos nem decodificar listas
crescentes. Cada unidade recebe até 8192 caracteres e emite até 512 nós;
limites menores são aceitos. Checkpoint serializável/validado de até 131072
caracteres, profundidade 64 e nomes de membros de até 128 caracteres, suficientes
para o formato de relatório gerado pelo Raijin. Protocolo futuro/estado inválido,
excesso desses limites ou JSON truncado/inválido são erro explícito, não corte
silencioso. O texto original precisa continuar disponível como artefato.

IDs seguem a abertura; nós completos são emitidos antes do respectivo pai.
Guardam dono, membro/posição, tipo, início/fim e cardinalidade de contêineres.
Strings guardam comprimento decodificado exato sem guardar seu valor, inclusive
pares de surrogates escapados. Posições são caracteres Unicode, não bytes UTF-8.
Ocorrências de membros repetidos ficam separadas, não somem em um dict de
checkpoint. Cabe ao consumidor aplicar a semântica do formato preservando a
evidência original. Finalizar um número pode emitir um nó sem consumir seu
delimitador; isso exige cobrança de trabalho mesmo sem avanço de offset.
Fechar a raiz não comprova EOF: todos os caracteres físicos finais devem ser
vistos antes da publicação. Limites de caracteres/nós/prazo deixam prefixo
retomável, sem modificar o checkpoint fornecido pelo chamador.

**Restrição de armazenamento comprovada antes da integração:** o atual
`WaveRecoverySnapshot` contém `report_json`, `objects_json` e `manifest_csv`
como Texts potencialmente grandes. `substr` limita o texto que chega ao Python,
mas não demonstra trabalho limitado no servidor em offsets crescentes.
A [documentação TOAST do PostgreSQL 16](https://www.postgresql.org/docs/16/storage-toast.html)
explica compressão e armazenamento externo e suas consequências para substrings.
No ensaio local com 9,6 milhões de caracteres ASCII em banco UTF-8, uma PK
retornava sempre uma linha: sob EXTENDED/pglz, início/fim custaram aproximadamente
0,092/64,314ms; sob EXTERNAL, 0,230/67,325ms e 9/1220 blocos locais. São
observações deste ensaio, não SLA nem benchmark de produção. Nem retirar a
compressão, isoladamente, provou acesso constante nesse tipo/codificação.
Não promover esse padrão com base apenas no nome Index Scan/uma linha retornada.

Próximo incremento: fonte persistida em fragmentos físicos de tamanho fixo,
versão imutável por captura, checkpoint/nós no mesmo commit do Root, cabeçalho
publicado só após EOF e migração/conversão explícita e controlada das capturas
legadas. Preservar JSON/CSV originais, acesso completo/paginado, dono/cohort,
geração, última versão válida e GC/retencão. A conversão de textos antigos não
pode ser um fallback no GET nem trabalho oculto de startup. Não alterar/regravar
colunas grandes da VM sob a suposição de que SET STORAGE resolve o problema.

Esta unidade é uma primitiva e prova da fonte, NÃO sua integração com Root,
armazenamento definitivo, conversão legada ou leitor HTTP. Não muda schema,
habilita captura nem registra `wave-report`. Os consumidores atuais ainda
precisam deixar de carregar esses corpos integrais, inclusive na lista de waves.
Teste PostgreSQL READ ONLY com fonte de fragmentos UTF-8 e 20 mil fragmentos
adicionais: **1 aprovado/4,18s**, `/tmp/raijin-archive-json-fragment-pk-source.xml`;
buscas de início/fim/fora do documento por PK natural, uma linha/<20 blocos e
sem filtro removendo linhas. Prova da primitiva, não do job/reader futuro.
Parser final: **179 aprovados/13,99s**,
`/tmp/raijin-archive-json-final.xml`. Reinício após cada caractere/token,
estados de escape/Unicode/expoente, EOF real, limites e corrupção, duplicidade
preservada, contagem de caracteres conforme JSON e formas aleatórias
determinísticas. Um valor escapado de vários megabytes mantém checkpoint
<2048 caracteres e pico adicional medido pelo tracemalloc <2 MB. Isso prova
o parser, não a leitura do Text original pelo PostgreSQL nem o fluxo completo.

### Captura física e indexação de recuperação pelo Root (schema 59, privada)

O produtor de recuperação preserva os três Texts originais e pode gravar, na
mesma transação, sua representação normalizada em `console_recovery_documents`,
`console_recovery_fragments` e `console_recovery_source_heads`. Ele usa as strings
já serializadas da operação; não relê um Text crescente nem calcula indicadores
da console. Cada parte contém até 8192 caracteres, com CHECK no armazenamento,
checksum SHA-256 e chave `(artifact_id, part_id)`. Documentos/partes novos são
imutáveis por trigger. Substituir uma captura cria novos IDs; não altera bytes
antigos. Os cabeçalhos dos três campos mudam juntos. Falha na captura opcional
fica isolada em SAVEPOINT, com diagnóstico de classe, sem cancelar a recuperação
legada nem registrar seu conteúdo em logs.

Revisões da linha original e tracking da instalação vinculam a representação
à evidência. Alteração posterior/lacuna de trigger fecha o caminho normalizado;
não reutiliza silenciosamente os bytes anteriores. Instalação conhecida repara
trigger ausente e troca tracking, mas não reabilita trigger PG desabilitado nem
rebaixa protocolo futuro. A migração cria apenas estruturas/índices/triggers
vazios: não enumera capturas nem copia seus corpos. Capturas antigas aguardam
conversão explícita, nunca fallback de GET/startup.

`console_archive_index` integra-se à transação e admissão de manutenção do Root.
Seed pagina IDs do ledger aplicado; jobs coalescem por wave, mantêm parser,
prefixo de checksum e revisão solicitada/processada. Cada turno verifica uma
parte física e persiste no máximo o orçamento restante de nós (teto 512),
incluindo EOF, falha ou avanço sem nó. A lane divide o orçamento com as outras
projeções e tem turno reservado inclusive com orçamento de uma entidade e
tráfego contínuo de objetos. Novos jobs não dependem do relógio de quem enfileirou;
retentativas têm prazo/índice separados. Não há outro scheduler ou chamada cloud.

`console_archive_nodes` guarda spans, nomes/posições, tipos, cardinalidades e
comprimentos; não duplica os valores dos corpos. `console_archive_heads` publica
os três arquivos somente depois de EOF, conferência de todas as partes/bytes e
checksum encadeado, e revalidação da entrada aplicada/dono/cohort. Checkpoint,
nós e publicação compartilham commit/rollback. Falha preserva a publicação
anterior e deixa trabalho/erro pendente. Protocolo de publicação/checkpoint
incompatível não é sobrescrito. Texts de controle têm limites físicos no schema
e são limitados no SQL antes de chegar ao produtor.

GC V17 acrescenta cinco tabelas derivadas por namespace e traduz apenas cursores
V16 conhecidos; conserva contratos futuros, resultados históricos e posições
incompatíveis. Substituições limpam nós antigos por PK/cursor. A captura
canônica e os fragmentos imutáveis NÃO pertencem à allowlist de descarte de uma
geração. A política de retenção de evidência não é alterada por essa limpeza.

Esta integração continua privada: não registra/promove `wave-report` nem muda
os leitores públicos. Conversão legada admitida, leitores paginados completos,
comparação/publicação integral e migração dos consumidores atuais de Texts
grandes permanecem pendentes, assim como os demais itens F1/F3/F4/F5. Novas
tabelas não passam a integrar automaticamente a prova genérica dos snapshots.
Sem ativação/VM/cloud/main; automação ainda depende do gate sequencial.

Evidências desta unidade são registradas também no plano; não somar suítes
sobrepostas nem interpretar probes locais como benchmark integral/F5.

Regressão da captura/Root e contrato operacional: **354 aprovados,
2 ignorados/566,55s**, `/tmp/raijin-schema59-archive-final.xml`, nos dois bancos.
Regressão final SQLite de Root/migrações/GC: **134 aprovados,
83 ignorados/106,41s**, `/tmp/raijin-schema59-root-migrations-gc-final.xml`.
Migração real e dono fora do cohort nos dois bancos: **4 aprovados/37,34s**,
`/tmp/raijin-archive-migration-owner-both.xml`. Fonte/guards/tracking/migração:
**8 aprovados/25,01s**, `/tmp/raijin-archive-tracking-gap-final.xml`.

Ajuste posterior à primeira regressão: seed ocioso não espera uma revisão que
só seu próprio trabalho pode fazer avançar; a preferência de turno admite
fallback quando não existe outro job elegível. Liveness ociosa e sob tráfego
contínuo/orçamento de uma entidade: **4 aprovados/90,27s**,
`/tmp/raijin-archive-idle-and-busy-liveness.xml`. Falha depois de gravar partes
e antes de trocar referências: **2 aprovados/7,17s**,
`/tmp/raijin-archive-capture-atomic-fault-both.xml`; tudo revertido em SAVEPOINT.
Captura compatível funciona mesmo com tabela Root registrada sem singleton.
Contrato operacional SQLite: **312 aprovados/57,86s**,
`/tmp/raijin-archive-operational-recovery-final.xml`. Escopos se sobrepõem.

### Leitura limitada da evidência e integração com a lista de waves

`console_archive_reads.View` lê somente um índice publicado e sua captura
normalizada. Baseline/fatos, geração, versão, dono/cohort e evidência aplicada
são conferidos antes/depois; o context manager descarta resultados misturados.
Não cria job, não repara dados, não acessa cloud e não lê os Texts originais.
Buscas de membro usam a última ocorrência (semântica de `json.loads`), enquanto
as páginas preservam todas as ocorrências na ordem original, inclusive duplicadas.

Páginas têm até 50 nós; os totais vêm da cardinalidade persistida pelo Root,
sem COUNT. Continuação valida cobertura, tipos e contagem acumulada, detectando
itens ausentes em vez de declarar EOF. Números/strings pequenos são decodificados
de spans limitados; contêineres não são materializados e escalares grandes
exigem páginas explícitas, nunca prefixo apresentado como valor completo.
Cada leitura bruta retorna até 8192 caracteres, com no máximo duas partes
físicas; cache LRU de quatro partes por view. JSON/CSV/Unicode são preservados.
As posições são INTERNAS: não são tokens HTTP nem autorização. Ainda faltam
rotas/cursors assinados/UX completos dos arquivos e a conversão legada admitida.

O serializer privado de `waves` usa essa leitura para os quatro contadores
históricos necessários, mantendo DTO, `SUPERSEDED` e bloqueio de exclusão.
Ele deixou de carregar/decodificar o relatório inteiro só para montar a lista.
Arquivo ainda não indexado gera `ARCHIVE_PENDING`, conserva a última publicação
datada e não vira um zero. Publicação/remoção do índice acorda o job daquele
painel na mesma transação Root, sem aguardar backoff nem outro navegador.
Isso não fecha o trabalho restante de paginação/materialização de grupos muito
grandes de waves nem a migração do relatório/manifesto/lista de objetos públicos.

Schema permanece 59, sem promoção nova de leitor ou alteração de main/VM/cloud.
Regressão congelada anterior `f7c1f61`: **575 aprovados, 2 ignorados/1075,96s**,
`/tmp/raijin-schema59-frozen-f7c1f61.xml`; cobre captura/indexação, Root,
migrações/GC e contrato operacional, não o leitor posterior desta seção/F5.

Leitor nos dois bancos: **26 aprovados/323,73s**,
`/tmp/raijin-archive-reads-final.xml`. Integração real/preservação de painel:
**8 aprovados/108,85s**, `/tmp/raijin-archive-consumer-current.xml`, sobreposta.
Probes das consultas reais com 40 mil nós adicionais: **1 aprovado,
1 ignorado/27,95s**, `/tmp/raijin-archive-reader-real-index-scale-2.xml`;
índices naturais, sem sort/scan/linhas descartadas e <30 blocos nos três probes.
A ordenação de objetos inclui a coluna de posição nula para corresponder ao
índice existente, sem nova DDL ou instrução para forçar o planejador.
Após promoção LOCAL validada, GET de waves usa só o snapshot final, nem mesmo
a árvore histórica: **2 aprovados/24,60s**,
`/tmp/raijin-archive-promoted-wave-reader.xml`, incluindo PG READ ONLY.

Regressão ampliada em validação. O ambiente restrito reteve `asyncio.to_thread`
em epoll num teste de headers: caso isolado reproduziu a espera e passou em
**2,18s** fora dessa restrição (`/tmp/raijin-async-header-unsandboxed.xml`).
Ensaio restrito interrompido explicitamente após diagnóstico (35 aprovados,
não uma suíte concluída). Não modificar a aplicação nem retirar o teste para
mascarar essa limitação de execução. Ainda não é gate integral/F5.

Continuação privada: `View.text` decodifica strings grandes por páginas de até
8192 caracteres brutos, sem materializar o valor inteiro. Fronteiras respeitam
escapes JSON e pares UTF-16 escapados; cardinalidade decodificada é conferida
contra o valor persistido pelo Root. Mensagens longas não ficam presas ao limite
de um escalar curto. Continuação interna guarda offset bruto/contagem decodificada;
rotas futuras ainda devem assinar e vincular esse estado ao nó/publicação.
Não é um novo endpoint nem a promoção do relatório completo.

SQLite/PostgreSQL, texto grande com Unicode literal/escapado, continuidade e
validação de posição: **6 aprovados/72,62s**,
`/tmp/raijin-archive-string-pages-prototype.xml`. Primitiva comparada com
`json.loads` em todas as resoluções 12–31 de uma coleção determinística de
strings/escapes/pares completos e isolados: **1 aprovado/3,37s**,
`/tmp/raijin-archive-string-token-boundaries.xml`. Não substitui a integração
HTTP/UX, comparação integral de arquivos ou F5; schema permanece 59.

### Compositor privado do relatório salvo

`console_archive_report` monta a prévia do JSON preservado, não um relatório
recalculado a partir de tarefas/objetos que já mudaram de estado ou dono.
Mantém os campos, totais, SUPERSEDED e referência de recuperação; quando nenhuma
prévia é necessária, o DTO preservado coincide integralmente com o legado
(timestamps de recuperação representam explicitamente UTC). Inclui amostra
de até vinte objetos do arquivo preservado, sem inventário/COUNT no consumidor.

Orçamento de até 2048 nós, um milhão de bytes de saída e prazo herdado do Root;
fora dessa unidade usa dois segundos por padrão. Estruturas conhecidas têm
até 128 membros, listas iniciais até dez (motivos/amostras de motivo: três),
textos até 256 caracteres brutos por prévia. Nada é apresentado como completo
quando falta a cauda: metadados explicitam nó, posição, total e texto restante.
Os descritores começaram internos; a unidade posterior abaixo acrescenta
assinatura, rota protegida e navegação explícita, ainda sem promover a família.
Formato não suportado, orçamento ou inconsistência conservam a publicação
anterior, não acionam consulta do blob original nem geram totais zero.

O prazo compartilhado fica vinculado ao objeto da transação na conexão; uma
conexão reaproveitada do pool não herda o prazo de uma unidade encerrada.
O ramo privado de `wave_report` verifica só PKs de existência/dono antes de usar
o índice, inclusive sem carregar os campos longos do ORM Wave. Cursores
operacionais eventualmente guardados no JSON não são reutilizados como
cursores sobre a evidência congelada; o arquivo original permanece intacto.

Separado `_calculate_wave_report` da entrada HTTP. A escrita de recuperação
captura explicitamente a evidência operacional completa, nunca uma resposta
pública paginada/cacheada após a futura promoção. Leitura pública continua no
contrato anterior enquanto a família completa não estiver registrada/validada.
Esta unidade não registra `wave-report`, não promove flags e não fecha F4/F5.

Regressão congelada `df57a83` concluída: **155 aprovados, 3 ignorados/920,23s**,
`/tmp/raijin-archive-readers-frozen-df57a83.xml`, fora da restrição assíncrona
diagnosticada. Não cobre o compositor posterior desta seção. Contratos
operacionais/separação da captura: **313 aprovados/57,04s**,
`/tmp/raijin-operational-report-entrypoint-regression.xml` (inclui uma primitiva
de fronteiras de strings); Root com o contexto de prazo: **30 aprovados/15,30s**,
`/tmp/raijin-root-deadline-context-baseline.xml`. Resultados se sobrepõem.

Compositor/prazo nos dois bancos: **14 aprovados/218,21s**,
`/tmp/raijin-saved-report-shared-deadline-final.xml`. Inclui recuperação real
com comparação integral do DTO pequeno, arquivos grandes com prévias e caudas
recuperáveis, fidelidade histórica mesmo com tarefa atual diferente, limites,
prazo compartilhado/reciclagem de conexão e isolamento de cursores antigos.
Regressão do relatório privado atual/Batch: **45 aprovados, 1 ignorado/1044,90s**,
`/tmp/raijin-report-entrypoint-private-regression.xml`. Não substitui a regressão
da paginação posterior nem promove o leitor.

### Continuações assinadas da evidência preservada (schema 59)

`console_archive_pages` vincula cada cursor HMAC ao protocolo/política, namespace,
geração Root, wave/dono, versão do índice, identidade dos três documentos e
geração da assinatura. Não vincula o progresso global de outras transferências:
copiar outro objeto não invalida uma página histórica inalterada. Assinatura não
concede autorização; a rota GET `/api/waves/{id}/report/archive/page` exige
autenticação VIEWER e a barreira de publicação do relatório pai, sem ler seu
corpo. A família `wave-report` continua não registrada/não promovível.

O envelope tem até 2048 caracteres e conjunto exato de campos/tipos. Rejeita
alteração de assinatura, domínio/escopo/protocolo incompatíveis, chaves repetidas,
posições e identidades inválidas; não expõe a chave. Controles de assinatura,
dono, captura/geração e identidade do índice são verificados também ao final.
400 indica cursor inválido, 404 wave ausente, 409 referência alterada e 503
publicação/índice indisponível; nenhum desses erros inicia cálculo/reparo/carga.
Cada resposta traz até dez registros com prévias limitadas e descritores das
suas próprias caudas, ou até 8192 caracteres brutos decodificados por trecho;
preserva o orçamento de dois segundos/um milhão de bytes. Leitura é SELECT-only.

`wave-report-archive-pages.js` mantém o modo histórico separado dos históricos
operacionais: abrir/expandir/selecionar uma prévia não busca páginas. Próxima
página é explícita; listas aninhadas e textos de registros que só aparecem nas
páginas seguintes continuam acessíveis. Mantém apenas uma página atual, a prévia
inicial e até vinte referências de retorno; o catálogo mostra vinte controles
por vez. Confere publicação, identidade, limites e progresso/EOF; não concatena
históricos indefinidamente na tela. Colapso, troca de seleção, fechamento e
substituição do relatório abortam a leitura e descartam respostas atrasadas.
Conflito conserva a página anterior e exige reabrir; falha não dispara retry
automático. Valores são texto/JSON escapado, nunca HTML interpretado.

A amostra histórica é aceita exclusivamente como `ARCHIVED_REPORT_SAMPLE` em
`SAVED_MANIFEST_ORDER`, com `archive_pages` compatível. Não chama `/objects` nem
rotula essa ordem como ID. A interface identifica nomes longos/prévias e o
download JSON inicial explicitamente como **não completo**. Download de uma
página também é rotulado como parcial; não substitui o download integral de
JSON/manifesto, tratado para a evidência original na unidade posterior abaixo.
Normalização legada admitida e comparação da evidência preservada são tratadas
nas unidades posteriores abaixo. Ainda faltam publicação/comparação integral
da família corrente e demais consumidores/F5. Esta unidade
não fecha o relatório público nem autoriza atualização de produção.

Validação do backend antes da extensão de comparação aninhada: **26 aprovados/
360,58s**, `/tmp/raijin-signed-saved-report-both.xml` (compositor+paginação, dois
bancos). Autorização/fences adicionais: **5 aprovados, 1 ignorado/76,23s**,
`/tmp/raijin-signed-archive-auth-fences.xml`; VIEWER real foi exercitado em
PostgreSQL. Conjuntos se sobrepõem; não somar. Chromium: **45 aprovados/48,90s**,
`/tmp/raijin-saved-archive-ux-regression.xml`, incluindo navegação histórica,
relatório e controles operacionais preexistentes, idiomas, desktop/mobile,
cancelamento, conflitos e downloads parciais. Capturas locais dos dois tamanhos
inspecionadas; não são aceite UX da aplicação inteira. Sintaxe dos **21 scripts
inline/20 assets** validada sem executar seus efeitos no Chromium (Node não
disponível neste ambiente).

Envelope/rotas/autorização finais: **19 aprovados, 1 ignorado/365,80s**,
`/tmp/raijin-signed-archive-pages-final.xml`. Reconstrução integral das coleções
aninhadas e textos, incluindo objetos além da amostra de vinte e nome de objeto
extenso: **2 aprovados/72,27s**,
`/tmp/raijin-saved-archive-whole-nested-and-objects.xml`, nos dois bancos. São
provas deste leitor, não comparação integral de todas as famílias/artefatos ou
aceite F5; a família completa continua não promovida.

### Download integral dos arquivos originais preservados (schema 59)

`console_archive_files` serve os três documentos canônicos já persistidos:
`wave-{id}-saved-report.json`, `wave-{id}-saved-objects.json` e
`wave-{id}-saved-manifest.csv`. São os bytes UTF-8 originais da captura, não uma
recomposição do DTO atual nem um JSON de prévias com nome de relatório completo.
O status interno pode ser anterior à recuperação; a interface explica essa
proveniência e mantém o download da prévia identificado separadamente.

O compositor privado publica os três controles assinados junto à prévia. A
rota GET `/api/waves/{id}/report/archive/file` exige VIEWER e publicação pai,
depois admite um arquivo por identidade imutável verificada. Cursor de página
não serve como cursor de arquivo e vice-versa; manifesto não vira posição JSON.
Ausência/incompatibilidade retorna 503/409/400 sem converter blob legado, criar
job, recalcular, varrer inventário ou chamar cloud. Essas leituras não promovem
a família nem habilitam flags.

A transação de metadados da requisição normal é encerrada antes da resposta.
Cada parte física tem até 8192 caracteres/32768 bytes UTF-8 e sua própria conexão
curta, devolvida ao pool antes de ceder o trecho ao cliente. Em PostgreSQL,
transações somente-leitura usam statement_timeout=2s e lock_timeout=250ms,
locais e revertidos no encerramento; não alteram configurações persistentes.
A duração total do download é proporcional ao arquivo, por ação explícita;
o arquivo inteiro não é acumulado no servidor nem no JavaScript da console.

Cada parte verifica tamanho/SHA-256. Contagem total de caracteres/bytes e cadeia
SHA-256 são conferidas antes de liberar a última parte. Content-Length exato é
obrigatório; falha interrompe a resposta antes da entrega completa, sem substituir
o conteúdo por zero/erro JSON com status de download bem-sucedido. A cadeia é
identificada no header `X-Raijin-Artifact-Chain-SHA256`, não anunciada como o
SHA-256 simples do arquivo. Arquivo vazio válido não precisa consultar partes.
Não há retomada por Range; uma nova tentativa solicita o arquivo desde o início.

A identidade admitida permanece estável durante o download, mesmo que Root
avance/reconstrua. Fragmentos canônicos são imutáveis e não entram no GC de
namespace; uma futura retenção desses insumos precisará preservar leitores em
curso. Cancelamento não deixa conexão aberta durante a espera do cliente.
Este consumidor de arquivos **já prontos** não substitui os jobs/artefatos ainda
necessários às exportações geradas a partir do inventário/relatório atual.

Chromium após inclusão dos links distintos original/prévia: **47 aprovados/
46,04s**, `/tmp/raijin-saved-files-and-pages-ux-final.xml`. Arquivos/locks/HTTP:
**11 aprovados, 2 ignorados/172,81s**,
`/tmp/raijin-saved-archive-files-final.xml`: conteúdo exato dos três arquivos,
cadeia inválida sem última parte, arquivo vazio, identidade congelada durante
avanço Root, pool liberado entre trechos, timeout real por lock, publicação pai
e corpo HTTP VIEWER. Configuração local de transação é a única operação além
de SELECTs; não houve escrita de domínio/consolidação/exportação no download.
Regressão compartilhada de composição/cursores com os controles de arquivos:
**34 aprovados/442,29s** (autorização HTTP coberta na suíte anterior),
`/tmp/raijin-saved-report-with-file-controls-regression.xml`, código `17b3ad9`.
Conjuntos se sobrepõem; não somar nem declarar regressão integral/F5. Fixture
SQLite `:memory:` usa SingletonThreadPool: consulta/chunks síncronos cobrem os
dois bancos; corpo ASGI em worker thread é validado em PostgreSQL, não falsamente
declarado como cobertura entre threads do SQLite em memória.

### Conversão administrativa de capturas legadas (schema 59, sem nova migração)

`console_archive_normalize` converte **uma wave explicitamente selecionada**,
sem invocação por GET, startup, migração de schema ou tick do Root. Os três Texts
originais são preservados. A conversão só produz a representação física de
entrada; não calcula indicadores, não habilita captura/leitores nem promove
`wave-report`. `NORMALIZED` significa formato capturado, não relatório já pronto:
o Root ainda verifica/indexa/publica em seu próprio orçamento.

Inspeção lê PK/dono, versão e tamanhos. No PostgreSQL UTF-8, a consulta efetiva
usa `octet_length(text)` por PK para obter os tamanhos armazenados, sem trazer o
corpo ao Python nem percorrer offsets de substrings. UTF-8 é verificado antes
da admissão; outro encoding/protocolo desconhecido não é convertido silenciosamente.
O adaptador SQLite UTF-8 também é testado, mas sua função de tamanho não é
apresentada como prova do custo físico de PostgreSQL.

Uma operação `console-archive-normalizer` participa da barreira persistida de
manutenção. Se manutenção já estiver ativa, não começa. Uma manutenção que
começa durante a conversão aguarda a unidade admitida; não assume repouso por
heartbeat. Um advisory lock próprio serializa conversores PostgreSQL sem tomar
o lock do Root. A conversão segura apenas a linha histórica original com
`FOR SHARE`; não prende a wave operacional/source/inventário. Versão e dono
são conferidos antes/depois; reparent concorrente desfaz a conversão.

Após conferir a admissão por tamanho, lê os três corpos originais **uma vez**.
Esta leitura integral é intencional e restrita ao comando administrativo, não
é prometida como leitura de memória fixa. O limite padrão soma **16 MiB UTF-8**
nos três campos, não é teto de RSS: Unicode, driver/libpq e PostgreSQL precisam
de margem adicional. Dimensionar valores maiores para a VM e janela aprovadas,
não aumentá-los automaticamente ao receber uma recusa. Não muda memória,
paralelismo ou armazenamento global do PostgreSQL.

Partes/headers/checkpoint dos três arquivos e notificação do Root são gravados
na mesma transação. Publicação completa dos três heads com stamp compatível é
o **checkpoint durável por wave**. Interrupção antes do commit desfaz a wave
inteira; a repetição recomeça essa unidade. Depois de commit, repetição normal
usa só metadados e `changed=false`, sem reler corpos ou duplicar versões.
Nada apaga a evidência antiga. `rebuild-recovery-archive` é a intenção explícita
para refazer um espelho conhecido a partir dos originais, inclusive para corrigir
um produtor V1 defeituoso; preserva versões anteriores e não contorna protocolo
futuro/guard ausente/referência parcial. Não é reparo automático por acesso.

O prazo padrão segue `--budget-seconds` (2s; orçamento Root continua <=30s).
Conversão e comparação históricas explícitas aceitam uma janela diferente por
`--archive-budget-seconds` (.01..900s). Essa opção não é aceita em outros comandos
nem aumenta o orçamento do consolidador. Guards verificam o prazo ao codificar
partes e entre lotes; PostgreSQL usa timeout de statement ajustado ao tempo
restante e lock_timeout=250ms, locais à transação. Esgotar o prazo faz rollback,
não publica metade da captura. O número máximo de bytes admitido tem teto físico
dos três Texts; isso não é recomendação para alocar esse volume numa VM pequena.

Exemplos **ilustrativos, não executados na VM**, para uma wave 10 que realmente
possua `WaveRecoverySnapshot`; execução depende da janela R03 aprovada:

```bash
sudo podman exec raijin-app env PYTHONPATH=/app \
  python3 scripts/console-read-models.py inspect-recovery-archive --wave-id 10

sudo podman exec raijin-app env PYTHONPATH=/app \
  python3 scripts/console-read-models.py normalize-recovery-archive --wave-id 10 --confirm
```

`inspect-recovery-archive` é somente leitura e não pede `--confirm`.
`normalize-recovery-archive`/`rebuild-recovery-archive` exigem confirmação e ID
exato; recusam `--all`, projeto/source/painel e demais opções de expansão.
Esses dois writers e `compare-recovery-report` aceitam `--max-archive-bytes`
e a janela especial; os outros comandos não as aceitam.
Para uma necessidade maior **previamente dimensionada/aprovada**, por exemplo,
`--max-archive-bytes 67108864 --archive-budget-seconds 120` admite até 64 MiB e
120s por unidade, não uma carga global. Não executar esse exemplo como ajuste
automático de desempenho. Campos/contents/provider details não são impressos.

Estados/retorno: `LEGACY` na inspeção; `NORMALIZED` com `changed=true/false` após
conversão/reuso; `ADMISSION_REQUIRED` com tamanhos/limite e exit 2, sem leitura do
corpo; `BUSY` e exit 3 sem segundo conversor. Outros erros preservam o original
e usam a sanitização do CLI. Com captura ativa, o commit notifica a inbox
canônica existente e Root retoma a indexação. Com captura OFF, bootstrap futuro
encontra a entrada pronta; o comando não altera esse estado.

Em SIGKILL/falha sem reconhecimento final, a conexão desfaz a transação, mas o
registro de manutenção permanece conservadoramente pendente. Não expirar nem
remover esse registro apenas para destravar atualização: verificar processo,
conexões/locks e checkpoint e seguir o protocolo de reconciliação de manutenção.
O comando não cancela tarefas, leases, restores AWS ou a validade de cópias.
Retenção dos insumos canônicos continua decisão R03; GC de namespace não os
remove e esta unidade não introduz exclusões de evidência.

Evidências locais (há sobreposição; não somar):

- Conversão, reconstrução explícita, rollback/prazo, dono, concorrência,
  manutenção, CLI e regressão da administração: **151 aprovados, 4 ignorados/
  68,56s**, `/tmp/raijin-legacy-normalize-and-rebuild-final.xml`.
- Rodada final da unidade incluindo SIGKILL, flags/opções finais, prova TOAST e
  conversão multi-MB: **83 aprovados, 6 ignorados/79,80s**,
  `/tmp/raijin-legacy-normalization-all-final.xml`. Não somar às rodadas anteriores.
- Processo filho de teste morto durante a escrita: nenhum head/fragmento
  parcial fica visível, lock original é liberado e operação de manutenção não
  é reconhecida silenciosamente. Junto às opções/manutenção: **3 aprovados,
  1 ignorado/13,25s**, `/tmp/raijin-legacy-converter-process-crash.xml`.
- Fonte com mais 2000 capturas e corpos TOAST de 1/16/32 MB: consulta real por
  PK, uma linha e **3 blocos** em todos os tamanhos, sem forçar plano. Inspeção
  + recusa sem corpo: 0,2412/0,1044/0,1529s e pico Python adicional até 359606
  bytes. Conversão admitida de **8443915 bytes: 0,7689s / pico adicional Python
  42247943 bytes**, uma leitura original. **2 aprovados, 2 ignorados/13,71s**,
  `/tmp/raijin-legacy-normalizer-resource-measurements.xml`. Memória Python não
  representa RSS/libpq/PostgreSQL; não é benchmark da VM ou SLA.

Os ignorados são provas específicas de locks/processos/TOAST em PostgreSQL;
os fluxos de dados e atomicidade foram exercitados nos dois bancos. Regressão
ampliada da captura/indexação/composição e geração: **123 aprovados, 2 ignorados/
781,58s**, `/tmp/raijin-legacy-conversion-capture-generation-regression.xml`.
Não é regressão integral de todas as famílias; não fecha
F4/F5: relatório completo corrente/comparação/publicação, outros consumidores,
artefatos de novas exportações, escala/UX integral e aceite operacional pendentes.

### Comparação independente da evidência preservada (schema 59)

`console_archive_reference` compara o relatório **preservado**, não o relatório
corrente, com os três Texts originais de uma única wave admitida. Não é caminho
de GET, fallback, produtor, reparador nem autorização de promoção. Não cadastra
`wave-report` em `READERS`, não habilita flags, não altera processamento e não
chama AWS/OCI. Comando ilustrativo, **não executado na VM**:

```bash
sudo podman exec raijin-app env PYTHONPATH=/app \
  python3 scripts/console-read-models.py compare-recovery-report --wave-id 10 --confirm
```

Exige ID exato/confirmado, sem expansão de projeto/source/`--all`. A mesma
admissão de entrada (padrão 16 MiB UTF-8, não RSS) e janela explícita da conversão
se aplicam. A operação `console-report-reference` participa da manutenção e
serializa com o conversor pelo mesmo advisory lock, sem bloquear o Root.
Lê os três Texts uma única vez, somente depois da admissão; tamanho recusado
não lê os corpos nem compõe o candidato. Originais/capturas e estado de domínio
não são escritos. Não dimensionar automaticamente uma janela/entrada maior.

A comparação não usa o parser incremental nem o `Preview` como oráculo dos
valores. Percorre os originais com decodificação escalar da stdlib e verificação
estrutural independente: posições, pais, ordem, tipos, tamanhos, todos os nós e
EOF; inclui caudas invisíveis e membros JSON repetidos. Não materializa uma
árvore JSON completa: retém páginas de até 50 nós, profundidade até 64 e prévia
limitada; um escalar individual ainda pode ocupar memória proporcional ao seu
tamanho dentro da admissão. Confere todos os fragmentos byte a byte, seus hashes
e a cadeia dos três arquivos originais, não só igualdade semântica do JSON.

Compara exatamente o DTO limitado, as substituições documentadas de
status/recuperação, a amostra histórica e todos os controles assinados. Além da
primeira página, **executa cada continuação real**, inclusive listas/textos
aninhados que só aparecem nas páginas seguintes. Valores esperados vêm dos
originais, não da recomposição do produtor. Verifica posições/progresso/EOF,
metadados, cursores seguintes e arquivos completos oferecidos. Textos escapados
e pares substitutos nas duas fronteiras são comparados sem cortar caracteres.
Não acumula todo o histórico nem uma lista crescente de páginas anteriores.

A prova usa uma transação de comparação repeatable-read/READ ONLY no PostgreSQL,
com limites locais de statement/lock, seguida de nova conexão para conferir a
identidade completa da evidência, dono, geração e controle de assinatura. Uma
reconstrução/reparent/guard/chave alterada invalida o resultado. O hash SHA-256
é do candidato JSON destacado e efetivamente comparado, não de um objeto mutável
do chamador depois da comparação. Valores históricos/tokens/chaves não entram
nos diagnósticos; só códigos estáveis e identidades de referência.

Sem candidato explícito, a API interna compõe a prévia privada e retorna
`mode=PRIVATE_SERIALIZER`: prova o serializador, **não uma publicação pública**.
Com candidato explícito, retorna `PROVIDED_CANDIDATE` e nunca o substitui pelo
produtor. Uma futura promoção terá de vincular hash/referência à publicação
armazenada; este comando não realiza essa promoção, mesmo quando dá `MATCH`.
Estados: `MATCH`/exit 0; `MISMATCH` ou `BUSY`/exit 3;
`ADMISSION_REQUIRED`/exit 2. Todos retornam `promoted=false`; indisponibilidade
ou evidência alterada nunca é convertida em sucesso. Exceções usam a sanitização
administrativa existente. Não fecha o relatório corrente nem F4/F5.

Provas locais, não somar os conjuntos sobrepostos:

- Comparador completo, comandos e integração com a captura operacional real:
  **80 aprovados, 1 ignorado/629,02s**,
  `/tmp/raijin-archive-independent-reference-final.xml`. O ignorado é a corrida
  entre conexões RR/fresca no SQLite; foi exercitada em PostgreSQL. Inclui
  adulterações de valores/arquivos/índice/cursores e das continuações realmente
  executadas, fronteiras Unicode e hashes de candidatos mutáveis.
- Prova SQL administrativa final: **2 aprovados/22,05s**,
  `/tmp/raijin-reference-sql-trace-final.xml`, leitura original única sem
  objects/queue/tasks/attempts. O comparador de núcleo com entrada já admitida
  não consulta os Texts originais.
- Regressão do compartilhamento da admissão com o conversor:
  **83 aprovados, 6 ignorados/79,47s**,
  `/tmp/raijin-archive-shared-admission-regression.xml`. Provas de PostgreSQL
  específicas não são atribuídas ao SQLite.

### Metadados correntes da wave sem carregar Texts inteiros (schema 59)

`console_wave_report_metadata.wave` é um adaptador do **compositor privado**,
não um leitor HTTP. Seleciona uma lista fixa de escalares por PK da wave, com
join por PK da source apenas para a data de conclusão do discovery. Não faz
`Session.get(Wave)`, lazy load de Source nem lê seu `completion_estimate_json`.
O cabeçalho continua responsável pela prontidão quantitativa; o adaptador
confere namespace/cohort e o prazo compartilhado, sem preencher dados ausentes
por uma consulta legada. Metadados VARCHAR fora do contrato são indisponíveis,
não silenciosamente abreviados.

`restore_reapproval_reason` é uma prévia de até 2048 caracteres, lida com um
caractere de lookahead. Não executa `length` do Text nem inventa um tamanho
total: `history_pages.waves.text_previews` contém
`{truncated:true,preview_chars:2048}` para o campo, diferentemente dos tamanhos
exatos já disponíveis nos demais históricos. `waves` nessa estrutura é um
controle de texto de **um registro**, com `limit=1,next=null`; não foi adicionado
a `console_report_records.KINDS`, não cria histórico/worker/DDL/cursores de lista.
Os dois locais do motivo no DTO (reaprovação e diagnóstico) usam a mesma prévia;
o original persistido e o serializador operacional/legado continuam completos.

O detalhe `/api/waves/{wave}/report/text/waves/{wave}/restore_reapproval_reason`
reutiliza autorização VIEWER e a barreira de publicação/cohort do relatório.
Somente esse campo é permitido para `waves`; exige a mesma identidade da wave,
com até 8192 caracteres por trecho e lookahead, sem trazer o ORM inteiro.
Continua explicitamente `CURRENT_OPERATIONAL_TEXT`/`CURRENT_CHUNK_ONLY`:
cada trecho é uma observação atual datada, **não um arquivo imutável montado
por concatenação**. Não apresentar essas leituras como exportação congelada.
PK/limite de saída não são prova de custo constante para todo TOAST/offset;
artefatos completos e seus limites/retomada continuam no gate de exportações.

O navegador oferece a prévia/ação na aba `Texto da wave`, sem buscar ao abrir
ou selecionar. O clique solicita um trecho; mantém uma página e backtrail
limitados, escapa conteúdo e confere wave/tipo/ID/campo da resposta. Fechamento,
colapso, troca e substituição cancelam leituras e ignoram respostas atrasadas.
O download JSON inicial permanece explicitamente parcial. A pequena tabela
do motivo usa layout compacto, inclusive contra o `display:block` global de
tabelas mobile; históricos largos continuam com seu próprio scroll horizontal.

Provas locais (conjuntos sobrepostos; não somar):

- Metadados/trechos, estado original preservado, escopo, campos, prazo e auth:
  **36 aprovados, 2 ignorados/40,16s**,
  `/tmp/raijin-wave-metadata-text-final.xml`. EXPLAIN real usa PKs naturais com
  mais 10000 waves/2000 sources, sem Seq Scan/Sort/Aggregate ou plano forçado.
  SQLite ignora esse EXPLAIN PostgreSQL; PostgreSQL ignora a corrupção VARCHAR
  exclusiva do SQLite porque a rejeita já na gravação. Não são lacunas de auth.
- Compositor completo contra DTO legado, incluindo motivo longo, reaprovação
  e demais campos inalterados: **6 aprovados/159,29s**,
  `/tmp/raijin-wave-text-full-compositor.xml`, nos dois bancos.
- Regressão dos relatórios com evidência Batch importada, mais de dez tentativas
  e histórico longo de tarefas: **8 aprovados/264,58s**,
  `/tmp/raijin-wave-metadata-history-diagnostic-regression.xml`. Preserva totais,
  polling fora da primeira página e diagnósticos antigos sem fold operacional.
- Chromium final: **56 aprovados/57,91s**,
  `/tmp/raijin-wave-metadata-ux-frozen.xml`; inclui relatórios/históricos correntes
  e preservados, controles de texto, identidade, cancelamento, idiomas e tema
  desktop/mobile. Capturas locais inspecionadas, não aceite integral de UX/VM.

Não registra/promove `wave-report`, não altera execução, schema, pausas ou
política de restore. Comparação/publicação corrente integral, limites dos Texts
da amostra de falhas, artefatos gerados, demais consumidores e F5 seguem abertos.

### Evidência canônica de falhas de transferência (schema 60, entrada privada)

`console_failure_codec` separa a **identidade completa do agrupamento** da prévia
visual. A extração conserva a regra legada: dicionário `last_transfer_error`,
inclusive vazio e campos desconhecidos; na ausência/incompatibilidade, mensagem
de `decision_reason` ou fallback original. Não duplica os outros parâmetros de
agendamento de `priority_details_json`. A identidade é SHA-256 do JSON canônico
com a mesma ordenação, espaços e escapes ASCII da assinatura legada. Contagens
nunca devem agrupar apenas por uma mensagem abreviada: caudas diferentes mantêm
identidades diferentes, ainda que as prévias sejam iguais.

A prévia tem orçamento global de 16 KiB de valores, 256 nós, profundidade 16,
64 membros por objeto, 10 itens por array e texto de até 1024 caracteres. Campos
operacionais visíveis têm preferência. Indica cortes/caminhos explicitamente,
com até 32 descritores e caminhos pequenos; não transforma omissão em conteúdo
completo. Pacote serializado <=64 KiB, com checksum próprio. Dados não finitos
ou incompatíveis não são silenciosamente normalizados para outro grupo.

`console_failure_artifacts` conserva o JSON canônico **completo**, em partes
ASCII imutáveis de até 8192 caracteres, com hash por parte, cadeia e assinatura
do documento. Metadados, prévia e troca de head são atômicos por item. O
original permanece fonte de verdade; reconstrução faz um novo artefato e
preserva os anteriores. Não são tabelas de namespace e não integram a lista
destrutiva de GC/cancelamento de gerações. Retenção explícita continua em R03;
nenhuma evidência é excluída automaticamente por esta unidade.

Triggers filtrados mantêm apenas revisões pequenas por item quando estado,
pertencimento ou os dois campos de evidência de um item FAILED mudam. Não copiam
nem interpretam Texts. Progresso ordinário/lease fora de FAILED não executa o
corpo do trigger; mudanças de prioridade numérica sem mudança da evidência não
invalidam o artefato. Não criam uma linha compartilhada por wave no caminho dos
writers de negócio, evitando uma nova aresta de bloqueio entre itens diferentes.
Lacuna de trigger/guard gira tracking ao instalar; guarda
desabilitada e protocolo futuro nunca são sobrescritos/reabilitados. Uma revisão
desconhecida fecha a leitura atual em vez de entregar bytes de outro erro/wave.

Schema 60 adiciona só armazenamento/metadados/guards vazios, sem converter
originais, percorrer inventário, iniciar trabalho, habilitar flags ou mudar
pausas. `status.failure_artifacts` é somente metadados e declara
`automatic_normalization=false` quando o produtor explícito do relatório está
desabilitado; schema 61 acrescenta o consumidor privado limitado descrito abaixo.
A entrada canônica não substitui `failed_queue_sample`, não promove `wave-report`
nem oferece ainda um endpoint de download/paginação de grupos. A entrega HTTP
com autorização e identidade da publicação é a próxima camada, não permissão
implícita por possuir um artifact ID.

Normalização administrativa é por **ID do item de fila, não ID da wave**,
confirmado e sem `--all`/source/projeto. Exemplos ilustrativos, **não executados
na VM**, para um item que realmente esteja FAILED; dependem da janela R03:

```bash
sudo podman exec raijin-app env PYTHONPATH=/app \
  python3 scripts/console-read-models.py normalize-failure-evidence --item-id 12345 --confirm

sudo podman exec raijin-app env PYTHONPATH=/app \
  python3 scripts/console-read-models.py rebuild-failure-evidence --item-id 12345 --confirm
```

Padrão: soma de 16 MiB UTF-8 dos dois Texts e 2s. Admissão verifica tamanhos
antes de lê-los **uma única vez**. É um limite de entrada, não de RSS: árvore
JSON, normalização, driver e escapes ASCII exigem margem adicional. Não aumentar
automaticamente. Somente a operação explícita aceita `--max-failure-bytes` e
`--failure-budget-seconds` (.01..900s), dimensionados na janela aprovada; não
alteram o orçamento do Root. O serviço segura apenas o item ainda FAILED com
FOR SHARE, nunca retém lock num item LEASED. Ajusta statement/lock timeout local
e faz rollback integral em falha/prazo. Estado/leases/tarefas não são modificados.

`console-failure-normalizer` participa da manutenção. Advisory lock próprio é
compartilhado pelo ponto de entrada interno `capture_small`; disputa retorna
BUSY, não bloqueia o Root por uma cópia administrativa longa. Esse ponto interno
exige a transação/prazo admitidos e o contexto ativo, não uma candidata ou GET;
tem teto fixo **64 KiB**, nunca usa a admissão maior do CLI. Grande entrada retorna
ADMISSION_REQUIRED sem ler os corpos. Repetição normalizada lê só metadados.
O capturador interno confere o cohort físico congelado antes de ler conteúdo;
o CLI é uma operação administrativa explícita por item, não expansão do piloto.
O schema 60 não invocava esse capturador; schema 61 o integra somente ao Root
com produtor de relatório explicitamente habilitado, nunca ao GET/startup.

Retornos: NORMALIZED (`changed=true/false`); ADMISSION_REQUIRED/exit 2 com
tamanhos/limite; BUSY/exit 3. Reconstrução explícita não contorna protocolo
futuro/referência desconhecida. Diagnósticos não incluem textos do provedor,
credenciais ou parâmetros SQL. Falha/kill sem reconhecimento segue o protocolo
conservador de manutenção já documentado, nunca timeout de heartbeat como prova
de encerramento.

Provas locais (há sobreposição; não somar):

- Unidade canônica/codec/CLI e migrações: **128 aprovados, 1 ignorado/124,34s**,
  `/tmp/raijin-failure-schema60-frozen.xml`. Migração vazia/idempotente sem mudar
  flags, campos desconhecidos/caudas preservados, identidade completa, atômica
  reconstrução/rollback, imutabilidade, reparent/delete, gaps, candidata,
  manutenção e payload multi-MB com leitura original única. Dois escritores de
  itens distintos da mesma wave avançam sem esperar uma revisão compartilhada;
  essa prova roda em PostgreSQL e é ignorada no SQLite.
- Rodada final da unidade com cerca do cohort e trava compartilhada:
  **85 aprovados, 1 ignorado/35,35s**,
  `/tmp/raijin-failure-canonical-scope-final.xml`. Não lê textos fora do piloto
  e não amplia o teto automático quando há entrada grande/disputa administrativa.
- Regressão ampliada de Root/contexto/limpeza/agrupamento legado:
  **187 aprovados/386,70s**, `/tmp/raijin-failure-storage-foundation-regression.xml`.
  Verificação final de Root/contrato legado: **34 aprovados/46,45s**,
  `/tmp/raijin-failure-final-root-contract.xml`. Não constituem prova de escala
  do futuro produtor de grupos nem aceite F5/VM.

### Grupos de falhas retomáveis no Root (schema 61, consumidor privado)

`console_failure_groups` mantém a seleção legada dos **últimos 1.000 itens
FAILED por ID decrescente**, não todas as falhas históricas de uma wave. O número
de objetos de um grupo é referente a essa amostra; não substitui o contador
integral do cabeçalho. A identidade continua sendo SHA-256 do JSON canônico
**completo**, nunca da prévia. Representante, ordenação e primeiros cinco IDs
de cada grupo preservam a regra anterior, inclusive quando duas mensagens têm
a mesma prévia e caudas diferentes.

A geração congela um manifesto de no máximo 256 KiB, com IDs e referências
imutáveis, hash, versão de entrada e `sampled_at`. A seleção inicial faz buscas
indexadas e limitadas nos fatos aplicados e no índice `(wave_id,state,id)` da
fila. Os conjuntos precisam coincidir; a seleção também confere os eventos
pendentes dos IDs selecionados e o pertencimento da wave. São leituras limitadas
de metadados, não cargas de Texts ou contagens do inventário. O agrupamento
subsequente cobra uma unidade por membro processado do mesmo orçamento de
entidades/prazo do Root; controle, enrollment e GC também consomem esse orçamento.

Cada lote confirma os grupos de staging e cursor juntos. Ao terminar, confere
cobertura de membros/grupos e troca o head de forma atômica. Falha ou prazo
mantém o último head válido e aplica backoff. Solicitações recebidas depois do
congelamento ficam na próxima versão: não reiniciam continuamente o trabalho
já admitido. Alteração ou remoção posterior do item não muda os bytes de sua
evidência congelada. A página privada explicita a versão/data **da amostra**, não
usa a data de publicação para fingir atualidade. Não combinar esse ponto com
um cabeçalho mais novo sem a vinculação/comparação do relatório completo.

O consumidor exige o produtor de vetores de relatório explicitamente habilitado
e baseline/cobertura íntegros. Não há ativação em migração/startup nem trabalho
por GET. No Root ativo, uma evidência pequena ainda ausente pode ser normalizada
com teto fixo de **64 KiB de entrada**. Um item maior ou ocupado preserva o head
anterior; o diagnóstico do job registra `blocked_item_id`, cursor, erro sanitizado
e necessidade de admissão, sem textos do provedor. A normalização explícita por
item já documentada permite preparar o conteúdo grande fora do orçamento do
Root; retry posterior usa o artefato pronto. A candidata não normaliza o domínio
compartilhado: só consome artefatos disponíveis, ou aguarda a geração ativa.
As sondas de consistência incluem os IDs selecionados na inbox canônica estável,
mesmo antes do espelhamento para a candidata; isso não autoriza consumir essa
inbox pela candidata nem exige silêncio global/de outras waves. Reativação
faz merge de três páginas indexadas/limitadas (waves atuais, heads e jobs),
incluindo tombstones de waves removidas enquanto o produtor estava desligado.

O capturador interno usa `FOR SHARE SKIP LOCKED` em item ainda FAILED. Isso evita
inverter a ordem de locks entre a inbox retida pelo Root e um writer que já
possui a linha da fila; a tarefa não espera por esse writer e pode avançar em
outro item. Nenhum lease é concedido/alterado. A revisão opaca de evidência é
aplicada junto ao pequeno payload da fila, portanto uma alteração só de Text
não desaparece quando os números permanecem iguais. Mudanças apenas de
prioridade ou status da wave não reagrupam erros inalterados.

Páginas privadas têm até dez grupos por keyset, prévias de até 64 KiB por grupo,
geração/escopo/pertencimento conferidos e nenhuma leitura de Text original ou
escrita. Continuação de geração substituída é recusada, não misturada. GC apaga
somente grupos derivados de gerações aposentadas, em lotes. As cinco tabelas
namespaced integram o contrato de limpeza V18; a migração explícita aceita só
posições V17 conhecidas e preserva cursores/DONE/futuros. Artefatos canônicos
continuam fora desse GC. A validação de reconstrução considera também jobs
em backoff, não só trabalho pronto, antes de permitir promoção.

**Limite desta unidade:** produtor e páginas são privados. A família pública
`wave-report` continua não registrada e `failed_queue_sample` ainda não foi
substituído. Vincular/publicar/comparar o DTO inteiro, expor paginação/arquivo
completo com autenticação e token do pai e validar a UX são próximas camadas.
Os demais consumidores/artefatos e o aceite F5 continuam pendentes; não é uma
release pronta nem liberação do plano de automação.

Provas desta unidade (locais, sobrepostas; não somar nem chamar de F5):

- Base de agrupamento/canônicos/codec/CLI: **123 aprovados, 2 ignorados/542,39s**,
  `/tmp/raijin-failure-groups-schema61-final.xml`. Ignorados são verificações de
  row locks PostgreSQL no backend SQLite. Inclui integridade, prévias iguais com
  assinaturas diferentes, limites, readonly, admissão e atomicidade/retomada.
- Migrações e lifecycle completo da limpeza: **201 aprovados/527,18s**,
  `/tmp/raijin-failure-groups-migrations-lifecycle-final.xml`, ambos os bancos,
  inclusive a cadeia histórica completa até V18 e ausência de carga/flags na
  migração. Não é ensaio de escala/interferência da aplicação inteira.
- Ajuste final do orçamento/reativação/diagnóstico: **8 aprovados/95,61s**,
  `/tmp/raijin-failure-groups-final-fairness.xml`; cerca de espelhamento e ponto
  congelado: **6 aprovados/57,97s**,
  `/tmp/raijin-failure-groups-final-mirror-fence.xml`; enumeração/tombstone e
  repetição final de orçamento: **8 aprovados/97,93s**,
  `/tmp/raijin-failure-groups-final-enrollment.xml`. Essas rodadas complementam
  os ajustes posteriores à primeira suíte, não ampliam seu escopo artificialmente.
- Root/contexto/vetores/contrato legado em SQLite: **56 aprovados,
  21 ignorados/126,54s**, `/tmp/raijin-failure-groups-root-regression-sqlite.xml`.
  Essa rodada não tinha URL PostgreSQL; não alegar prova PG por seus ignorados.
  As rodadas de grupos/lifecycle acima executaram o PostgreSQL isolado local.

### Frame corrente completo no ponto do agrupamento (schema 62, privado)

O produtor `console_wave_report_frames` congela o restante do DTO **antes** de
processar os membros do agrupamento. Cabeçalho, amostra de objetos, timeline,
históricos e diagnósticos ficam vinculados à mesma geração/versão/data do
manifesto de falhas. Ao terminar os grupos, o Root une a página inicial e troca
os dois heads e o snapshot `ui/wave-report` na mesma transação. Uma falha na
última escrita desfaz também a troca do head dos grupos. Novos eventos ficam
no ponto seguinte; não se consulta um cabeçalho recente para completar grupos
antigos. `data_as_of` e a data do snapshot usam o instante congelado, não a hora
posterior da publicação. SQLite e PostgreSQL normalizam a mesma data UTC.

Existem três tabelas derivadas novas: controle por namespace, frames e head do
último pai completo por wave. A preparação é explicitamente habilitada por
operação administrativa interna e depende de vetores de relatório já ativos;
**OFF por padrão, sem CLI/rota de ativação pública nesta unidade**. A intenção
é clonada para a candidata, mas política futura não é descartada/downgraded por
uma reconstrução. O Root continua sendo o único executor, sob o mesmo token de
manutenção, transação e orçamento. Não há novo scheduler/thread/escritor.

`_calculate_wave_report` aceita uma política opaca só dentro do builder privado.
Nesse modo, ela não lê os Texts da amostra de falhas: reserva seu lugar para a
junção com os artefatos imutáveis. O serializer padrão e o gravador operacional
de recuperação mantêm seu comportamento/conteúdo completo. Não existe parâmetro
HTTP para escolher essa política ou para iniciar o cálculo de um frame.

A página inicial é explícita: dez tasks, dois attempts, dez segmentos, dez
dispatch batches, duas razões por diagnóstico e cinco grupos de falhas.
Textos operacionais têm prévia de 512 caracteres e descritores com comprimento
ou truncamento; a amostra de objetos continua com até vinte itens. Todos os
históricos conservam a continuação assinada e o acesso aos textos completos.
Diminuir de dez para duas razões **emite o cursor após a segunda**, não reaproveita
o cursor da décima. Contadores/summary/recomendação continuam iguais ao diagnóstico
persistido comprovado. Não há perda das razões intermediárias.

O esqueleto tem teto de 1.600.000 caracteres ASCII serializados e o pai completo
de 2.000.000. Incluem escapes Unicode, descritores e a página inicial de falhas;
excesso bloqueia a nova publicação, não corta campos silenciosamente. São
envelopes do relatório detalhado, não autorização para aumentar o orçamento do
Root ou carregar todos os históricos. JSON entregue ao navegador pode usar UTF-8;
os limites conservadores de armazenamento contam os escapes da representação
canônica. Ensaios de custo/interferência representativos continuam em F2/F5.

Uma geração de grupos pode avançar sem um frame novo, por exemplo ao concluir
um job admitido antes de habilitar a preparação. O último pai válido tem head
independente e **continua pinando seus grupos**. GC não os aposenta até trocar
esse pai; a liberação então acontece em lotes, junto ao frame antigo. Nenhum
artefato canônico é removido. Desligar a preparação entre captura/publicação
não troca o pai. Exclusão ou mudança de proprietário da wave invalida o ponto
antigo e descarta/reinicia o staging: um frame de outra source não bloqueia
indefinidamente a geração sucessora nem é servido com autorização do novo dono.

Hooks de objetos, waves, tasks, attempts, intervalos e eventos de timeline
relevantes apenas solicitam trabalho. A data de discovery completo da source
é um escalar do payload aplicado; mudar PAR/outros settings sem mudar esse
escalar não recalcula o relatório. Alterações de source/discovery que exigem
reenumeração usam uma solicitação coalescida: o sweep em curso chega ao fim
antes do próximo, sem reiniciar seu cursor a cada atualização. O sinal também
acorda um produtor ocioso. Sondas de pertencimento/source usam PKs na inbox
canônica e física, incluindo o intervalo anterior ao espelhamento da candidata.
O publicador de diagnósticos Batch também invalida o pai: corrigir resultados
persistidos não precisa modificar a linha da tentativa para atualizar o frame.

Schema 62 instala só tabelas/índices vazios e migra explicitamente cursores
conhecidos V18 para V19. Não lê inventário, gera frames, ativa flags ou altera
pausas no startup/migração. Cleanup por namespace inclui as três tabelas novas;
os pins acima regem o GC operacional de gerações, não autorizam excluir o
namespace ativo. Diagnóstico informa `CURRENT_REPORT_PREPARATION` e que a família
pública ainda não está registrada.

**Ainda não é o rollout de `wave-report`:** o compositor histórico preservado
segue seu caminho próprio e não é reinterpretado como um relatório corrente
com zero falhas. Faltam o publicador/contrato da família inteira, comparação
independente completa e gates de promoção/rollback. Tokens/endpoints de falhas,
streaming integral autenticado e sua UX são descritos na continuação abaixo;
não equivalem à integração da família inteira. O GET normal
ainda usa o caminho anterior; esta unidade não registra/promove o novo leitor.
Retenção/escala/interferência, consumidores restantes e aceite F5 continuam
pendentes. Automação de CSV/PAR não iniciada.

Provas locais desta unidade (sobrepostas, não somar):

- Núcleo dos frames: **27 aprovados/284,19s**,
  `/tmp/raijin-wave-report-frames-final-core.xml`, SQLite e PostgreSQL. Inclui
  publicação atômica, versão/data consistentes, cabeçalho antigo sob novas
  mudanças, readonly sem Text original/grupos ao ler o pai, pins de GC, parada
  entre captura/publicação, política futura e Unicode com todas as caudas
  históricas alcançáveis. Teste do serializer padrão conserva 30 tasks e seus
  erros integrais; paginação menor de motivos conserva todas as doze razões.
- Invalidação/wake-up após alterações e exclusão: **6 aprovados/80,36s**,
  `/tmp/raijin-wave-report-frames-final-invalidation.xml`; exclusão/reatribuição
  após congelar e repetição de wake-up: **6 aprovados/83,80s**,
  `/tmp/raijin-wave-report-frames-final-ownership.xml`, ambos os bancos.
- Migrações/lifecycle V19: **213 aprovados/468,50s**,
  `/tmp/raijin-wave-report-frames-schema62-lifecycle.xml`, ambos os bancos;
  contrato padrão/metadados/históricos em SQLite: **69 aprovados,
  31 ignorados/132,62s**, `/tmp/raijin-wave-report-frames-default-contract.xml`.
  A segunda rodada não tinha URL PostgreSQL e não prova seus casos ignorados.
  Nenhuma rodada representa regressão integral da ferramenta ou aceite F5.
- Regressão do agrupador anterior: **44 aprovados, 1 ignorado/466,07s**,
  `/tmp/raijin-wave-report-frames-group-regression.xml`, ambos os bancos (o
  ignorado exige row locks PG no backend SQLite). Hook de dependência derivada
  Batch e repetição de exclusão: **4 aprovados/48,82s**,
  `/tmp/raijin-wave-report-frames-final-derived-dependency.xml`, ambos os bancos.
  Complementam os ajustes posteriores ao núcleo; não somar conjuntos.

### Detalhes assinados das falhas do relatório corrente (contrato 2)

`console_failure_pages` emite referências no mesmo commit do pai e dos grupos.
O contrato `failure_pages.protocol=2` inclui wave, geração do pai, versão/data
congeladas, tamanho da amostra, número de grupos e continuação assinada. Cada
grupo inicial traz seu representante, SHA-256 integral e descritor do arquivo
JSON canônico completo. O tamanho do arquivo é uma string decimal exata em
bytes; não se converte um BIGINT para o número de ponto flutuante do navegador.

Os tokens são HMAC com propósito separado, até 2.048 caracteres, vinculados ao
namespace/geração Root, wave/source, geração do frame e ponto congelado. O tipo
de referência distingue arquivo de página; não se aceita um ID de artefato
avulso. Assinatura **não substitui autenticação**. Os dois endpoints GET exigem
a autenticação normal da console, cobertura e promoção explícita do relatório:

- `/api/waves/{id}/report/failures/page?cursor=…&limit=5`: até dez grupos por
  consulta, seek indexado e previews limitadas, com prova do pai antes/depois.
  Não lê `body_json` do pai, Texts operacionais ou inventário, não agrega nem
  produz/repara snapshots. A continuação pode usar os grupos antigos pinados
  pelo pai mesmo que um head de grupos independente já tenha avançado.
- `/api/waves/{id}/report/failures/file?cursor=…`: valida metadados/pertencimento
  antes dos headers e fecha sua própria transação de admissão. Stream lê cada
  fragmento imutável por PK, no máximo 8.192 caracteres ASCII, com transação
  curta read-only/timeout. Não mantém conexão enquanto o cliente consome.
  Confere tamanho, digest por parte, cadeia e SHA-256 integral; só entrega o
  último fragmento após validar o arquivo inteiro. `Content-Length` exato,
  `no-store`, `nosniff` e nome numérico fixo. Um arquivo admitido mantém sua
  identidade se o pai avançar durante o download; artefatos canônicos não são
  removidos pelo GC de gerações derivadas.

Troca do pai/namespace/proprietário ou assinatura incompatível impede misturar
pontos. Substituição da versão do pai exige reabrir explicitamente (`409`); ausência de
cobertura/publicação dá `503`, sem cálculo de contingência. Chave/protocolo
futuro não é reparado pelo GET. O caminho mantém os campos desconhecidos e as
caudas do erro original: prévia parcial não é o arquivo completo nem indica
perda de evidência. A amostra continua sendo os últimos mil FAILED, não uma
contagem de todas as falhas da wave.

`wave-report-failure-pages.js` mostra cinco grupos na abertura do pai, data e
limitação da amostra, indicação explícita da prévia parcial e links autenticados
para o JSON completo. Paginação só por ação manual, sem polling/consultas ao
abrir; primeira página preservada e no máximo três anteriores em cache. Fechar,
recolher ou substituir o relatório aborta a chamada e ignora respostas tardias.
Texto é renderizado com `textContent`, URLs são montadas localmente e os
descritores são validados. Totais e estado do pai não mudam ao paginar. Relatórios
legados sem o contrato novo mantêm sua renderização existente.

Não há novo schema ou carga automática. Frames privados publicados no contrato
1 são recusados pelo leitor novo; o administrador pode pedir a reconstrução
limitada e explícita com `console_wave_report_frames.configure(engine,
enable=True, rebuild=True)`, somente no contexto administrativo já admitido.
Isso apenas solicita reenrolamento ao Root: não transforma GET/startup em
backfill. O preparo continua OFF por padrão. **Família `wave-report` ainda não
registrada/promovida:** faltam seu publicador/contrato/comparação completos,
integração com relatórios preservados, gates operacionais e os demais
consumidores F1/F3/F4/F5. Nenhuma automação CSV/PAR, main ou VM foi alterada.

Provas locais sobrepostas desta continuação, sem extrapolar para F5:

- Detalhes/arquivos, ambos bancos: **17 aprovados, 1 ignorado/211,67s**,
  `/tmp/raijin-failure-details-initial.xml`. ASGI/SQLite ignorado por afinidade de
  thread da fixture; autenticação/streaming HTTP executados no PostgreSQL.
- Endpoints, reconstrução explícita, troca de pai/política/chave na última
  barreira e payloads inválidos: **17 aprovados/143,29s**,
  `/tmp/raijin-failure-details-final-fences.xml`, ambos bancos.
- Regressão completa dos frames correntes com as referências assinadas:
  **35 aprovados/413,36s**, `/tmp/raijin-failure-details-parent-regression.xml`,
  SQLite e PostgreSQL. Inclui atomicidade/rollback, ownership, invalidações e
  limites das janelas iniciais; não é regressão integral da ferramenta.
- UX junto aos componentes existentes: **72 aprovados/81,31s**,
  `/tmp/raijin-failure-pages-ux-regression.xml`, Chromium. Abertura real do
  relatório/uma consulta: **1 aprovado/0,81s**,
  `/tmp/raijin-failure-pages-wrapper-browser.xml`. Capturas desktop/celular
  conferidas localmente com CSS da console.

### Publicação unificada corrente/preservada e leitor com proveniência

`console_wave_report_publication` integra os dois produtores ao mesmo contrato
de pai persistido. O campo `report_publication` contém protocolo, tipo
`CURRENT`/`SAVED`, proprietário, namespace/geração Root, geração dos dados,
versão/data de origem e geração de assinatura. SHA-256 do corpo e HMAC com
propósito separado vinculam **todos os campos**, incluindo valores, textos e
cursores, ao ponto publicado. Não é prova de equivalência com a fonte original:
essa comparação independente continua sendo um gate separado obrigatório.

- Corrente: recibo gerado antes da troca atômica do frame/grupos/snapshot; a
  leitura usa um único corpo de frame limitado a dois milhões de caracteres
  ASCII, mais metadados do snapshot. Não carrega outra cópia do pai do snapshot.
  `published_version` assinado exige a revisão exata desse snapshot: outro
  documento com timestamp igual não autoriza usar um frame anterior.
- Preservado: quando o índice termina seus três arquivos, o mesmo savepoint
  compõe/assina/armazena o pai **antes** de aposentar os nós antigos. Falha no
  último store desfaz também o novo head do índice e a aposentadoria. Um índice
  previamente completo pode publicar o pai durante o reenrolamento explícito.
  Não existe intervalo entre commits com índice novo e DTO ainda antigo.
- O dono e a distinção corrente/preservado são conferidos por PK. Dados de
  recuperação não são reinterpretados como contadores correntes zerados.
  Alteração do snapshot de recuperação também solicita trabalho no Root.

O adaptador de `GET /api/waves/{id}/report` consulta a flag existente. Com flag
desligada, mantém o caminho anterior; com flag ligada, corpo ausente ou inválido
é `503`, **nunca fallback**. Não cria nem agenda dados. Lê corpos limitados,
metadados e verificações criptográficas de tamanho fixo; não lê os Texts originais,
inventário/backlog ou nós do índice histórico e não executa agregações. O recibo
protege também contra corpo adulterado com checksum de armazenamento refeito.
Troca de chave/política exige reconstrução explícita; reabrir não cria recibos.

Última publicação válida permanece datada e `STALE` quando o processamento ou
produtor está suspenso/desligado. Dados incompatíveis com proprietário, tipo,
índice, namespace ou assinatura não são apresentados como válidos. A barreira
final rejeita mudanças de publicação, dono, tipo ou chave durante a leitura.
Trabalho pendente da **própria wave** aparece no envelope; backlog/GC de outra
wave não cria artificialmente `REPORT_PUBLICATION_PENDING` neste relatório.
O alias de cobertura `wave-report` resolve o proprietário da wave, não interpreta
o número da wave como se fosse o ID de uma source.

O aviso `wave-report-publication.js` fica no fluxo normal do modal, sem overlay,
e distingue relatório persistido corrente de evidência histórica. Mostra data e
versão de origem, com indicação explícita de última publicação válida quando
desatualizada. Usa a resposta já carregada, sem polling, cálculo ou consulta
adicional. Relatórios legados sem esse contrato continuam sem o novo aviso.

Administração do **preparo**, sem ampliar o cohort nem promover leituras:

```text
python3 scripts/console-read-models.py enable-wave-reports --confirm
python3 scripts/console-read-models.py disable-wave-reports --confirm
python3 scripts/console-read-models.py rebuild-wave-reports --confirm
```

Dependem do baseline e dos vetores já preparados, admissão administrativa e
checkpoint do Root. Reconstrução apenas solicita reenrolamento limitado; não
faz backfill na CLI, migração, startup ou GET. Não aceitam seleção de source,
projeto, wave, item ou `--all`; seguem o cohort previamente configurado. Sem
DDL/schema novo, OFF por padrão. Frames privados anteriores sem recibo são
recusados pelo adaptador novo até reconstrução explícita. Diagnóstico usa
`UNIFIED_REPORT_PREPARATION`.

**Ainda não há promoção da família:** `wave-report` permanece fora de `READERS`
até completar o comparador/gate da família inteira, incluindo relatório corrente,
continuações, política de retomada e integração à validação entre gerações.
Testes exercitam a flag explicitamente em fixtures; não equivalem a habilitá-la
por um comando público. F1/F3/F4 restantes, escala/interferência e F5 seguem
abertos. Nenhuma mudança em main, VM, cloud ou automação de CSV/PAR.

Provas locais desta continuação (conjuntos sobrepostos):

- Núcleo corrente/preservado, rollback e barreiras finais: **20 aprovados/255,44s**,
  `/tmp/raijin-report-publication-core.xml`, SQLite e PostgreSQL. Testes posteriores
  complementam a vinculação exata de revisão e as políticas abaixo.
- Protocolos futuros e cobertura por proprietário: **6 aprovados/64,65s**,
  `/tmp/raijin-report-publication-policy-scope.xml`, ambos os bancos; pendência
  somente da própria wave: **2 aprovados/24,32s**,
  `/tmp/raijin-report-publication-local-lag.xml`.
- Revisão exata do snapshot (inclusive timestamp coincidente), GET dos dois
  tipos e repetição das barreiras finais: **12 aprovados/165,97s**,
  `/tmp/raijin-report-publication-final-point.xml`, ambos os bancos; complementa
  a alteração final de `published_version` sem extrapolar a prova do núcleo.
- HTTP real: **1 aprovado, 1 ignorado/27,20s**,
  `/tmp/raijin-report-publication-http.xml`. ASGI executado no PostgreSQL;
  ignorado SQLite é afinidade de thread da fixture, não prova substituta.
- Corpo preservado efetivamente publicado, comparado independentemente com os
  três originais e todas as continuações: **2 aprovados/30,54s**,
  `/tmp/raijin-report-publication-saved-reference.xml`, ambos os bancos. O
  comparador não usa o compositor como resultado esperado e não promove nada.
- CLI/preparo e compatibilidade dos comandos de vetores: **60 aprovados/2,36s**,
  `/tmp/raijin-report-publication-cli.xml`. Contratos legados sem infraestrutura
  de projeções: **3 aprovados/3,35s**,
  `/tmp/raijin-report-publication-legacy-contract.xml`.
- UX/abertura/falhas em Chromium: **31 aprovados/28,63s**,
  `/tmp/raijin-report-publication-ux.xml`; aviso móvel conferido sem overlay ou
  scroll horizontal. Não equivale à homologação operacional F5.
- Regressão dos produtores de índice/frame: **81 aprovados, 2 ignorados/811,63s**,
  `/tmp/raijin-report-publication-producers-regression.xml`, SQLite e PostgreSQL.
  Ignorados exigem trigger admission e prova de storage/buffers PostgreSQL no backend SQLite;
  não são falhas nem prova desses casos no SQLite. A rodada de revisão exata
  acima cobre o ajuste posterior de `published_version`. Não somar conjuntos.

### Comparação original completa do relatório corrente (administração explícita)

`console_wave_report_reference.compare_current` compara o pai realmente
publicado com `_calculate_wave_report` executado **sem contexto de projeção**,
sobre os originais, na transação de referência `REPEATABLE READ`. O relógio é o
instante persistido do pai: `utcnow()` já respeita o contexto administrativo de
referência. Não chama o Root para preparar/corrigir dados e não usa vetores,
compositor privado ou codec de prévia como resultado esperado.

`console_current_report_inputs` admite os dados **antes** de carregar Texts:
até 16 MiB por padrão, limite administrativo explícito de 1 GiB, mais orçamento
de tempo (2 segundos por padrão, opção explícita até 900 segundos). A medida
conta bytes UTF-8 e uma margem fixa de 2.048 bytes por linha para metadados,
incluindo todas as tasks/attempts/segmentos/batches, resultados Batch e chaves
associadas, os mil FAILED selecionados, amostra de objetos e cardinalidade de
estados. É limite de entrada, **não reserva nem previsão exata de RSS**: JSON,
escapes e objetos Python têm amplificação. Aumentar a admissão exige avaliar
memória e janela; tamanho TB/PB do bucket não é memória carregada pela referência.
Campos irrelevantes da Wave/Source, configurações de conexão e credenciais não
são carregados por relacionamentos ORM. Contagens numéricas sobre o inventário
ficam apenas nesta ação administrativa admitida, nunca no GET ou no Root.

`console_current_report_reference` confere o contrato inteiro:

- Corpo, cabeçalho, timeline, totais, estados e diagnósticos comparados com o
  serializer original. A política inicial é declarada independentemente:
  10/2/10/10 registros, textos de 512 caracteres, duas razões e cinco falhas.
  Só campos tipados como timestamp admitem normalização UTC; erros, chaves e
  mensagens continuam literais. Booleano não equivale a inteiro.
- Todos os históricos por paginação real e todos os campos da metadata de
  cada registro, inclusive após a janela inicial. Cursores e comprimentos são
  conferidos contra a posição/quantidade original. Textos grandes são comparados
  por todos os chunks, não apenas pela prévia. A amostra de vinte objetos por
  ID é conferida independentemente do endpoint antigo ordenado por chave.
- Todos os motivos de todas as tentativas com completion report, inclusive
  tentativas históricas fora das duas visíveis inicialmente. O fold operacional
  sobre resultados originais é a referência; páginas persistidas são o sujeito
  comparado, não seu próprio oráculo.
- `console_current_failure_reference` verifica todos os grupos da amostra,
  contagens/IDs, assinatura e **todos os bytes** da evidência canônica contra
  o JSON completo original, incluindo campos desconhecidos/caudas grandes.
  Preview parcial precisa ser prefixo/subconjunto verdadeiro com omissões
  explícitas; preview completo precisa ser literal. Não agrupa por prévia.

A conexão PostgreSQL é read-only, sem paralelismo e com lock timeout de 250ms;
o statement timeout restante é atualizado antes de cada consulta. No SQLite,
allowlist somente leitura recusa inclusive `WITH ... UPDATE`. Guardas de prazo
também cercam loops de CPU/páginas/partes. Um advisory lock não bloqueante limita
referências concorrentes; `BUSY` não carrega os originais. Admissão participa do
protocolo de manutenção e libera seu token também em erro. Nada submete cloud.

Após fechar a transação RR, uma conexão nova verifica recibo, revisão publicada
e inboxes atuais da source, incluindo metadata de proprietário desconhecido.
Uma alteração concorrente não pode ser aprovada por reler o mesmo snapshot
antigo. O resultado contém códigos estáveis, contagens de históricos/páginas/
arquivos/chunks, bytes admitidos e hash do pai sem o envelope variável de saúde;
não inclui erros originais, chaves S3 ou detalhes de provedor.

```text
python3 scripts/console-read-models.py compare-current-wave-report --wave-id 64 --confirm --max-report-bytes 16777216 --report-budget-seconds 30
```

`MATCH` retorna sucesso; `MISMATCH`/`BUSY` retornam código não zero e admissão
insuficiente retorna `ADMISSION_REQUIRED`, sem truncamento ou aprovação parcial.
O comando exige uma wave exata, não aceita projeto/source/`--all`, não promove
flags nem oferece modo de fornecer um candidato externo. A função interna tem
`PROVIDED_CANDIDATE` para diagnóstico/testes; esse modo **não é prova de promoção**.
`PUBLISHED_PARENT` identifica a comparação do corpo de fato publicado.

O teste de transferência em andamento encontrou subtração entre datetime UTC
naive/aware no serializer legado no SQLite. Normalizar ambos com `utc_timestamp`
antes da diferença corrige a compatibilidade sem mudar a fórmula/relógio ou a
política operacional. Nenhum novo schema, migração, writer de fundo ou fallback.

**Gate ainda pendente:** comparação individual não registra/promove `wave-report`.
Falta integrar a prova dos dois tipos ao gate administrativo atômico, demotion,
validação entre gerações e rollout. F1/F3/F4 restantes e F5 continuam abertos.

Provas locais da comparação corrente (conjuntos sobrepostos):

- Rodada final completa: **47 aprovados, 1 ignorado/527,99s**,
  `/tmp/raijin-current-reference-final.xml`, SQLite e PostgreSQL. Inclui contador
  realmente publicado incorreto com recibo válido, escrita simples/CTE recusada,
  liberação do token, alterações concorrentes após RR, admissão prévia, campos
  literais e duração em andamento. Ignorado SQLite exige o writer MVCC PG;
  esse caso foi executado no PostgreSQL.
- Após reforçar os metadados de chunks/razões: **6 aprovados/96,00s**,
  `/tmp/raijin-current-reference-final-coverage.xml`, ambos os bancos. Repete
  históricos/Batch e inclui motivo de reaprovação com 9.000 emojis em dois
  chunks, além de todas as caudas de evidência.
- CLI nova e compatibilidade de administração existente: **68 aprovados/2,96s**,
  `/tmp/raijin-current-reference-cli.xml`.
- Contratos legados de relatório/duração em SQLite: **28 aprovados,
  24 ignorados/223,52s**, `/tmp/raijin-current-reference-legacy-regression.xml`.
  Essa rodada não recebeu URL PG; seus casos ignorados não são prova PostgreSQL.
  A comparação e a duração em ambos os bancos estão nas rodadas acima. Nenhuma
  rodada equivale à regressão integral da ferramenta, interferência ou aceite F5.

### Controle privado de ativação dos relatórios — em integração

`console_wave_report_gate` une as referências independentes corrente/preservada
à publicação real. Não aceita DTO nem prova fornecida pelo operador: lê o pai
persistido e seu recibo, compara com os originais sob admissão e relê recibo,
revisão, hash e mudanças pendentes em uma conexão nova. A promoção repete essa
barreira numa transação de no máximo dois segundos com o lock do Root, timeout
SQL decrescente e lock timeout de 250 ms no PostgreSQL; nenhuma comparação
integral é feita segurando esse lock. As etapas compartilham o prazo original, sem
renová-lo ao trocar de comparador. Falta de admissão, mudança concorrente,
manutenção ou reconstrução em andamento não habilitam nenhuma configuração.

A resolução metadata-only da leitura e da notificação tem a precedência:

1. Configuração explícita `wave-report/<wave-id>`, inclusive `false`.
2. Política `wave-report-source/<source-id>`, inclusive `false`.
3. Política global `wave-report/0`, se houver.

A primeira aprovação de uma source exige aprovação individual de todas as suas
waves existentes. A política então abrange waves futuras sem recalcular nada
ao abri-las: enquanto não existir pai publicado, o leitor retorna preparação
(503), nunca o relatório legado. Reativar uma política previamente aprovada
não apaga reversões individuais nem modifica estados, leases, jobs AWS ou
drenagens operacionais. A aprovação global exige captura ALL, políticas das
sources existentes e ausência de entrada pendente; não amplia um piloto.
Reverter um nível não remove aprovações explícitas dos níveis mais específicos.

Uma reversão nova grava `verified_version=-1` e uma data obrigatória: não é
prova de comparação. Uma reversão de aprovação existente preserva sua data e
versão. A validação sem promoção não desativa uma configuração já habilitada.
As notificações só saem após commit e identificam wave, source e projeto com
o tópico `waves`; candidatas e waves revertidas permanecem silenciosas.

**Situação histórica desta unidade, anterior ao schema 65:** `wave-report`
permanecia fora de `READERS`, sem comando operacional. A integração completa à validação entre gerações,
incluindo todas as páginas e a interpretação dos diferentes relógios de
publicação, permanece obrigatória antes de registrar a promoção pública.
Não substituir essa integração por um bloqueio permanente de reconstrução.
Schema 62 preservado naquela unidade; nenhuma ativação na VM, cloud ou `main`.
Essas pendências são substituídas pelas seções de coordenação e registro
público do schema 65 abaixo; não são uma proibição permanente do novo comando.

#### Fase paginada de comparação de históricos, ainda não ligada ao cutover

`console_report_history_comparison.advance` prepara a fase de metadata para o
coordenador de validação entre gerações. Lê no máximo `2*(limit+1)` registros
por chamada (`limit <= 8`), buscando pelo índice de namespace/tipo/wave/ID,
com `substr` e envelope rígido antes de decodificar. Inclui as quatro coleções
inteiras, campos, comprimentos dos textos, IDs, datas e índices auxiliares —
não só as primeiras linhas exibidas. Datas são normalizadas apenas em campos
de data conhecidos; um erro que parece ISO continua uma mensagem literal.

O checkpoint V1 limitado a 16 KiB contém apenas vínculos de wave/namespaces,
gerações, epochs, hashes, contadores e cursores; nunca mensagens históricas.
Round-robin e revisão independente por coleção impedem que alterações na lane
reiniciem todo o histórico de tarefas. Uma coleção alterada invalida sua prova,
inclusive um MATCH anterior. Futuro protocolo, cursor/vínculo inválido, índice
incoerente ou rastreamento incompleto recusam avanço sem modificar o checkpoint
recebido. O chamador ainda deve persistir o retorno atomicamente e provar a
cobertura, pai, relógio, falhas e arquivos; esta fase não promove nem aprova
uma geração sozinha e ainda não é chamada pelo coordenador/cutover.

Limite conhecido da fase: uma coleção que muda continuamente pode reiniciar
antes de terminar sua própria varredura longa. O isolamento entre coleções
evita reiniciar as outras, mas não resolve sozinho esse caso. A integração
deve provar progresso com tráfego (por ponto congelado/COW ou recuperação
limitada das chaves alteradas), não exigir pausa global nem remover a checagem
de epochs para obter MATCH artificialmente.

Prova local desta fase: **20 aprovados/33,24s**, SQLite e PostgreSQL,
`/tmp/raijin-report-history-comparison.xml`. Cobre caudas fora da prévia,
inserção/remoção, época alterada, retomada, dano de metadata, limite de leitura,
prazo e protocolo incompatível. Não equivale à integração geracional final.

Regressões desta unidade:

- Gate final com orçamento do writer: **33 aprovados/376,46s**, SQLite e
  PostgreSQL, `/tmp/raijin-report-gate-budget-final.xml`. Comparação/promoção
  reais corrente/preservada, pai errado com recibo válido, dois pontos de
  mudança concorrente, admissão, herança, novas waves/sources, manutenção,
  reconstrução, rollback após gravar mas antes do commit por prazo esgotado e
  notificação PostgreSQL apenas após commit.
- Complemento de recusa de lock (resultado `_lock=False` simulado):
  **2 aprovados/27,76s**, `/tmp/raijin-report-gate-root-contention.xml`.
  Todos os tipos de writer preservam flags; não alegar que esta simulação
  sozinha seja ensaio de dois consolidadores reais ou aceite de interferência.
- Leitura/publicação dos relatórios e validador de gerações existentes:
  **70 aprovados, 1 ignorado/570,03s**, `/tmp/raijin-report-gate-regression.xml`.
  Ambos os bancos; o único ignorado é ASGI/SQLite por afinidade de threads,
  com a correspondente execução PostgreSQL incluída. Nenhum caso ignorado
  deve ser apresentado como prova de ASGI em SQLite.
- CLI/compatibilidade de comandos (sem registrar a família nova):
  **68 aprovados/2,16s**, `/tmp/raijin-report-gate-cli.xml`.
- Prova inicial de notificação transacional/argumentos:
  **3 aprovados/22,50s**, `/tmp/raijin-report-gate-sse.xml`, sobreposta à suíte
  do gate. Não somar rodadas sobrepostas como cobertura distinta.

### Validação durável dos históricos por chave — schema 63

A fase de históricos usada pelo coordenador agora compartilha o validador
exato já existente em `console_batch_validation` (política V2). Não usa o
reinício por epoch do helper privado acima, nem cria outra cópia dos dados.
Uma varredura inicial finita visita a união das chaves dos dois namespaces;
triggers transacionais enfileiram somente chaves alteradas, inclusive atrás
do cursor, após EOF e acima do teto inicial. Uma chave igual sai da fila e
sua prova continua válida até a próxima alteração. Atualizar uma lane não
reinicia tarefas nem a própria varredura inicial de lanes.

As quatro coleções são comparadas integralmente, com PKs, wave, campos,
comprimentos das prévias, índice auxiliar e datas tipadas. Erros com aparência
ISO permanecem literais. A fronteira usa a ordem real `(tenant,kind,id)` e a
colação do banco, não o maior ID global nem uma ordenação Python. As consultas
de corpo usam PK e `substr` antes de decodificar. IDs de trabalho mantêm o seek
por prazo já indexado; cada chamada compara no máximo oito pares de corpos de
histórico, preservando o limite maior das páginas exclusivamente numéricas.
Não filtrar famílias antes do LIMIT nesse índice: isso poderia percorrer uma
fila extensa para encontrar uma família ausente.

Comparação e ack pertencem à mesma transação do Root. Correções concorrentes
recriam a chave pendente após o ack; rollback preserva trabalho e cursor.
Mismatches/dados inválidos usam backoff, invalidam READY na transação produtora
e não carregam mensagem de provedor no diagnóstico. A varredura inicial e as
chaves pendentes recebem atendimento alternado. O coordenador já avança essa
fase sob tráfego, antes da barreira final de entrada vazia exigida no cutover.

O protocolo é opcional: intenção Batch ou de frames ativa a conferência
compartilhada. Um relatório sozinho não exige ativar o produtor Batch. Sem
qualquer desses produtores e sem prova explicitamente preparada, alterações
de metadata não criam uma fila sem consumidor. No diagnóstico administrativo,
`batch_comparison` passa a incluir `family=history`; por compatibilidade,
`attempt_id` é o ID do registro e `row_key` é o tipo da coleção nesse caso,
**não** o número de uma tentativa AWS.

A migração 63 acrescenta dois campos de teto com default constante no pequeno
controle de prova e instala os triggers derivados; não lê nem reescreve
históricos operacionais. Provas V1 permanecem V1 no startup, indisponíveis para
aceite: somente o próximo avanço admitido pelo Root captura tetos e as atualiza
para V2, preservando contadores. Gap de trigger marca RESEED, sem varredura no
install. Política futura é recusada sem sobrescrever evidência. Nenhuma tabela,
PK ou cursor de limpeza mudou: contrato de GC V19 preservado. O manifesto da
feature exige schema 63; isso não publica uma atualização em `main`.

Isso não muda a barreira de schema da reconstrução integral: uma candidata
criada no schema 62 continua sendo recusada com `REBUILD_INPUT_SCHEMA_CHANGED`
após atualizar para 63, preservando a geração ativa. Cancele/limpe essa candidata
e solicite uma nova; não altere `schema_revision` manualmente. A compatibilidade
V1→V2 da prova só se aplica quando o job também passa por essa barreira, não
autoriza reaproveitar implicitamente uma candidata de outro schema.

**Limite desta entrega:** fecha a comparação durável da metadata, não a do
relatório pai completo. Ainda faltam pai corrente/preservado com relógios
coerentes, todos os grupos/arquivos, políticas source/global e registro público
da família. Não regravar/redatar snapshot candidato para fabricar igualdade:
isso quebra o recibo assinado. `wave-report` permanece fora de `READERS`; F4/F5,
demais leitores e homologação continuam abertos. Automação CSV/PAR não iniciada.

Provas locais desta unidade (não somar execuções sobrepostas):

- Históricos + regressão Batch: **88 aprovados, 2 ignorados/304,81s**,
  `/tmp/raijin-history-key-validation-final.xml`, SQLite e PostgreSQL. Inclui
  quatro tipos, fronteira finita sob tráfego, correção fora da prévia, chave
  movida, tipos desconhecidos, limite de oito pares, rollback, planos PG
  naturais sobre 15.000 registros e corrida real entre atualização/ack.
  Ignorados SQLite exigem planos/row-lock PostgreSQL, executados nesse banco.
- Após acrescentar o gate de interesse ao trigger, complemento final:
  **9 aprovados/85,82s**, `/tmp/raijin-history-key-interest-final.xml`, ambos os
  bancos (concorrência específica apenas PG). Produtores OFF não acumulam
  dívida, relatório sem Batch, migração 62→63, reconstrução/cutover reais e
  captura após a troca. Não é a prova do pai `wave-report` inteiro.
- Migrações + helper estável: **69 aprovados/163,65s**,
  `/tmp/raijin-history-key-migrations-verified.xml`; após o gate de interesse,
  migrações completas novamente: **49 aprovados/136,19s**,
  `/tmp/raijin-history-key-migrations-interest.xml`. Manifesto da feature e
  lista estrita de triggers derivados atualizados; proibição de leituras/
  escritas operacionais mantida. Não interpretar isso como ensaio em escala.
- Regressão ampliada de geração/frames/GC: **236 aprovados/899,28s**,
  `/tmp/raijin-history-key-lifecycle-regression.xml`, ambos os bancos. Coletada
  antes do gate final de interesse; o complemento de nove casos acima cobre
  a alteração posterior. Não equivale à regressão integral/escala da ferramenta.
- Proteção final de checkpoint futuro em gap de trigger, migração V1 e
  reseed conhecido: **8 aprovados/19,26s**,
  `/tmp/raijin-history-key-future-gap.xml`, ambos os bancos. Install não altera
  fase/cursor/contadores de política desconhecida, mesmo com trigger ausente.
  A família permanece não registrada, sem promoção na VM/liberação de produção.
- Barreira de candidata incompatível preservando processamento ativo:
  **2 aprovados/6,10s**, `/tmp/raijin-history-key-schema-fence-verified.xml`,
  SQLite e PostgreSQL. Não confundir suporte ao protocolo V1 com autorização
  para reaproveitar uma candidata criada em outro schema.

### Índice preservado completo na prova entre gerações — schema 64

O mesmo protocolo por chave passa a V3, acrescentando `family=archive`.
Compara todos os nós de `console_archive_nodes`, não apenas campos/páginas
lidos pela prévia do relatório. A fronteira finita usa a PK real
`(tenant,artifact_id,node_id)`; na fila administrativa existente, `row_key`
contém o artefato e `attempt_id` contém o nó, não uma tentativa AWS.

Cada par lê metadata por PK com limite SQL de 1.539 caracteres para o nome
codificado, validado pelo mesmo decoder estrito do leitor. Compara os campos
inteiros, inclusive spans, parentesco, ordenação e cardinalidades; somente o
namespace físico difere. Documento canônico ausente/futuro, nó unilateral,
exclusão e caudas fora da amostra impedem MATCH. Documentos/fragmentos canônicos
são globais e imutáveis: não são copiados nem reconstruídos nesta conferência.

Triggers derivados invalidam e reenfileiram chaves na transação produtora;
comparação/ack são atômicos no Root. Mudanças após EOF não reiniciam a fronteira.
O checkpoint do índice preservado também ativa a prova, sem exigir Batch ou
frames correntes. A barreira final espera captura/índices/aposentadoria de nós;
um namespace sem checkpoint nem evidência preservada é legitimamente vazio.

A migração 64 acrescenta apenas dois tetos com defaults constantes e triggers,
sem ler textos originais, fragmentos ou inventário. V1/V2 continuam antigas no
startup e exigem reseed admitido no Root para V3, com contadores preservados.
Política futura continua recusada sem sobrescrita. Sem novas tabelas/PKs nem
mudança de GC V19. Manifesto da feature exige schema 64; a barreira que recusa
candidata criada em outro schema continua obrigatória.

Isso fecha a conferência de todos os nós derivados, não o gate de `wave-report`
inteiro: faltam pai assinado/relógios/grupos completos, políticas source/global,
registro/CLI e os demais consumidores/F5. Nenhuma promoção na main ou na VM.

Provas locais, sem somar sobreposições:

- Índice completo, cauda além de 300 nós, drift/reparo, progresso com inserções
  tardias, gap de trigger, Root/cutover reais e captura posterior:
  **20 aprovados/644,33s**, `/tmp/raijin-archive-key-validation-expanded.xml`,
  SQLite e PostgreSQL.
- Compatibilidade V2 e migração 63→64 idempotente/sem leitura de corpos:
  **4 aprovados/140,40s**, `/tmp/raijin-archive-key-compatibility.xml`, ambos.
- Históricos/Batch/migrações: **143 aprovados, 2 ignorados/713,60s**,
  `/tmp/raijin-archive-key-regression.xml`; ignorados SQLite são os casos de
  planos/row-lock PostgreSQL, executados nesse banco.
- Rollback de ack e planos naturais por PK sobre 20.000 nós alheios:
  **3 aprovados/66,85s**, `/tmp/raijin-archive-key-plans-rollback-verified.xml`.
  A primeira execução em sandbox falhou ao abrir conexão PG (não um defeito
  da prova); rodada verificada executada com acesso ao PostgreSQL local.
- Leitor preservado e referência original independente após extrair o decoder:
  **87 aprovados, 2 ignorados/1.188,76s**,
  `/tmp/raijin-archive-key-read-reference.xml`, ambos os bancos. Os casos
  específicos de PostgreSQL não são executados no SQLite.

### Observação privada do pai de relatório antes da comparação de gerações

`console_report_generation_observation.observe` exige a transação e o orçamento
do Root. Não é um leitor HTTP, não está registrado em `panels.READERS` e ainda
não autoriza a troca de geração. O coordenador só poderá usá-lo após completar
as invalidações duráveis descritas abaixo.

- Primeiro lê o pai real e verifica recibo, assinatura e sua revisão exata.
  Para CURRENT, recompõe o esqueleto derivado no horário original e exige
  equivalência de todos os campos, sem retirar textos de negócio desconhecidos.
  Só depois compõe esse esqueleto no relógio comum de comparação. Não chama
  `_store`, não atualiza a versão da candidata e não troca a data do relatório.
- Confere todos os grupos do contrato de amostra (até 1.000), não apenas os
  cinco visíveis. Uma consulta limitada, usando o índice do agrupamento e a PK
  do documento global, carrega metadata/vínculos dos arquivos sem fragmentos
  nem textos originais. O decoder puro de documento congelado é compartilhado
  com o leitor. Previews são lidos somente para os cinco itens iniciais.
- Verifica os tokens de arquivo/grupos e os controles de histórico/Batch
  antes de substituir referências físicas por posições lógicas. Campos
  desconhecidos de `failure_pages` não são descartados silenciosamente.
  JSON de evidência e conteúdo preservado são comparados literalmente, com
  tipos exatos: uma chave arbitrária `at` do provedor não autoriza normalizar
  seu texto como se fosse um relógio do contrato do relatório.
- SAVED é conferido contra a composição limitada do índice na sua própria
  publicação. Verifica os controles de coleção/texto/arquivo antes de retirar
  apenas geração, versão e horário físicos desse índice. Datas históricas do
  conteúdo e recuperação permanecem. A prova V3 da árvore inteira continua
  obrigatória; não se trata da conferência somente da prévia.
- Os arquivos canônicos globais são imutáveis e compartilhados: comparar seu
  vínculo/documento/checksum comprova a mesma evidência completa entre os dois
  namespaces. Isto não substitui a referência administrativa independente
  contra originais nem o verificador de integridade no download dos fragmentos.

Falta ligar o observador ao coordenador com invalidação durável para alterações
dos grupos, frames, cabeças do índice e política de assinatura; a barreira deve
ser revalidada no cutover, inclusive após MATCH. Não utilizar o caminho genérico
`fresh/_store` para esses pais. Também permanecem políticas source/global,
registro/CLI, demais consumidores e F5. Schema da feature mantido em 64; nenhum
endpoint, flag de produção, carga na VM ou operação cloud foi acionado.

### Rastreamento privado de dependências do pai de relatório

`console_report_validation_tracking` prepara invalidações por wave na fila de
comparação já existente. Sua instalação ainda é explícita em testes: não foi
ligado ao startup/migrador/Root, não registra leitores e não autoriza cutover.

- Mudanças em frames/cabeças, agrupamentos de falhas, cabeças/nós preservados,
  históricos aplicados e resumos Batch retornam somente o relatório afetado a
  `PENDING` na mesma transação. Mudança de proprietário preserva as chaves OLD
  e NEW; rollback desfaz dado, invalidação e retirada de READY conjuntamente.
- Lookups reversos usam PKs/índices de metadata: geração fixada do frame,
  documento canônico → wave e metadata aplicada da tentativa → wave. Não usam
  a tentativa operacional mais nova que o namespace nem buscam por conteúdo de
  JSON em catálogos crescentes, não leem fragmentos e não copiam históricos.
- Atualização sem mudança e namespace alheio não invalidam. Frames/grupos
  ainda não fixados não invalidam o pai atual. Índices compartilhados sozinhos,
  sem pai/prova/intenção do produtor, não criam checks sem consumidor.
- Protocolo futuro é preservado/recusado. Falha de trigger fecha a emissão do
  fingerprint; reinstalação muda um witness global pequeno, sem percorrer os
  checks. Trigger desativado não é reabilitado automaticamente.
- Fingerprint privado incorpora a política de assinatura, mas retorna apenas
  SHA-256, nunca chave/recibo/token. É somente leitura, sem reparo implícito.

O witness diferente ainda exige um reset **durável, paginado e finito** dos
checks de relatório pelo coordenador. Reinstalar um trigger e voltar a ter
`ready=true` não valida provas MATCH anteriores ao gap. Esse reset, o fence de
cutover e a integração do observador sem `_store` continuam sendo a próxima
unidade, antes de políticas source/global e registro/CLI. Esta preparação
privada não altera o schema 64 publicado nem representa fechamento de F1/F4/F5.

### Coordenação completa das provas de relatório — schema 65, somente feature

Esta unidade substitui as pendências de integração das duas seções anteriores,
não os gates de registro público e de aceite operacional. O migrador e o
instalador agora conectam as invalidações derivadas ao coordenador existente.

- Cinco campos pequenos no controle da comparação guardam witness aplicado,
  witness em reset, cursor, teto congelado e necessidade de política herdada.
  Alteração de assinatura ou reparo de captura inicia um reset finito por PK,
  limitado pelo orçamento do Root. Rotação durante uma passagem não reinicia
  seu cursor: a passagem termina e outra é iniciada se ainda necessária.
- A comparação de `ui/wave-report` observa os dois pais reais no mesmo relógio,
  sem `_store`, mudança de versão, nova assinatura ou alteração da data de
  publicação. Provas incluem CURRENT e SAVED completos, não só as prévias.
  Texto arbitrário de provedor permanece literal. Ausência dos dois pais só é
  tombstone se a metadata aplicada das duas waves também estiver ausente.
- O reconhecimento de MATCH é condicionado à versão de invalidação e ao
  witness anterior à observação. O cutover real revalida o fence mesmo depois
  de READY; instalação/trigger saudável não torna um MATCH antigo confiável.
- Triggers de pai e flags também fazem parte da disponibilidade da captura.
  Um gap é registrado antes do reparo do instalador; triggers PG desativados e
  protocolos futuros não são reabilitados/rebaixados silenciosamente.
- Flags source/global representam política herdada, não relatório fictício
  de wave zero. A semente percorre todas as linhas por PK com LIMIT e só então
  filtra habilitadas, evitando varrer catálogo desabilitado fora do orçamento.

Evidência local terminal: migrações completas SQLite/PostgreSQL **51 aprovados
em 270,28s** (`/tmp/raijin-report-policy-migrations-final.xml`); paginação de
flags/coordenação/Root **15 aprovados em 96,11s**
(`/tmp/raijin-report-policy-bounded-flags.xml`). Complementos sobrepostos:
política com cinco campos **24 aprovados/188,61s**; reconstrução real até READY
e rejeição pelo cutover após rotação **2 aprovados/231,34s**; admissão Root e
reconhecimento válido **6 aprovados/29,05s**. As duas primeiras coletas desses
complementos antecedem a última guarda Root e a paginação de flags; não
atribuí-las à regressão integral do estado final. A rodada ampla anterior de
validação/cutover teve **100 aprovados/904,67s**, antes desses últimos ajustes.

Permanecem registro/CLI e consumidores públicos, agrupamentos de projeto,
conclusão de source, relógios de séries/flightboard, artefatos grandes,
retenção e ensaios de escala/reinício/UX/F5. Não houve carga na VM, operação
cloud ou promoção de read models à main. O CSV agendado não foi iniciado.

### Registro público dos relatórios e administração explícita — schema 65

`wave-report` passa a integrar `panels.READERS`, mas **não** `FAMILIES`: não
entra no serializador genérico, no seu job ou na sua comparação. A administração
delega ao gate de referência independente já descrito; a leitura delega ao pai
assinado unificado. Registro no código não habilita nenhuma flag. Os controles
de preparo dos frames continuam sendo distintos da ativação por escopo.

Comandos de exemplo para uma **janela administrativa previamente aprovada**,
não instruções para executar carga na VM automaticamente:

```bash
PYTHONPATH=. python3 scripts/console-read-models.py validate-panel \
  --panel wave-report --scope-id 64 --confirm
PYTHONPATH=. python3 scripts/console-read-models.py promote-panel \
  --panel wave-report --scope-id 64 --confirm
PYTHONPATH=. python3 scripts/console-read-models.py demote-panel \
  --panel wave-report --scope-id 64 --confirm
```

- `validate-panel` não promove nem desativa uma flag existente. A comparação
  exata de wave aceita `--max-report-bytes` (1..1 GiB, padrão 16 MiB) e
  `--report-budget-seconds` (0,01..900, padrão 30s); os mesmos limites são
  aceitos em `promote-panel` para uma wave positiva. ADMISSION_REQUIRED/BUSY/
  MISMATCH retornam código não zero, sem habilitar a leitura. Limites não
  aplicáveis a reversão/política global/outro painel são recusados na CLI.
- Após aprovar individualmente todas as waves existentes de uma source,
  `promote-report-source --source-id 34 --confirm` habilita a herança para
  futuras waves dela. `demote-report-source` reverte somente esse nível.
  Nenhuma dessas ações recebe `--all`, projeto, wave ou scope-id adicional.
- `validate-panel/promote-panel --panel wave-report --scope-id 0 --confirm`
  verifica/ativa política global somente com cohort ALL e sources aprovadas.
  Não cria relatório da wave #0, amplia piloto ou aprova originais implicitamente.
  `demote-panel` com scope zero reverte a herança global, não os overrides
  explícitos por source/wave. Para reverter uma wave específica, usar seu ID.
- Toda ativação continua sujeita à manutenção, lock curto, identidade estável,
  reconstrução ociosa e publicação coerente. Falta de pai em rota habilitada
  retorna 503/Retry-After, nunca inventário original ou zeros fabricados.

O modal mantém a publicação explicitamente aberta e suas paginações. SSE de
`wave-report` ou RESYNC de outra geração apresenta apenas um aviso de versão
mais nova, sem GET automático, perda de expansão, novo cálculo ou troca de
dados por trás do operador. O botão **Atualizar relatório** relê a publicação;
falha preserva a versão aberta e permite tentar a leitura novamente. Eventos
de outra wave, versão anterior e modal fechado não alteram a tela. A emissão
do evento inclui geração e continua acontecendo somente após commit; candidato
e rollback permanecem silenciosos.

Essa integração não conclui relatórios finais de source, projeto/flightboard,
séries, sessões ADMIN, exportações grandes nem os ensaios de escala/UX/F5.

Validação local terminal desta integração (coletas sobrepostas, não somar):

- Registro/CLI/gate, troca real e HTTP: **84 aprovados/618,46s**,
  `/tmp/raijin-report-registration-final.xml`. Coleta anterior ao último guard
  de identidade e à atualização informativa do diagnóstico do preparo.
- Complemento do estado final para esses dois ajustes e HTTP real:
  **7 aprovados/60,39s**, `/tmp/raijin-report-registration-id-guard.xml`.
- Contratos derivados com assert de registro separado do serializador:
  **36 aprovados/578,22s**, `/tmp/raijin-report-registration-dependent-contracts.xml`.
- CLI administrativa existente: **231 aprovados/7,96s**,
  `/tmp/raijin-report-registration-cli-regression.xml`.
- Chromium do relatório/avisos: **19 aprovados/19,88s**,
  `/tmp/raijin-report-registration-browser.xml`; regressão dos outros leitores,
  paginações e custos: **65 aprovados/105,75s**,
  `/tmp/raijin-report-registration-ui-regression.xml`. Captura móvel revisada:
  aviso e botão permanecem no fluxo, sem cobrir os totais existentes.

O teste HTTP inicial omitiu `destination_bucket`, obrigatório no fixture da
source; falhou antes de preparar o leitor e foi corrigido. Não tratar essa
falha de dado sintético como migração/regressão operacional nem omiti-la da
proveniência. A troca real com relatório habilitado passou nos dois bancos.

Regressão mais ampla de registro/gate/publicação encerrada:
**126 aprovados, 1 ignorado/1.278,67s**,
`/tmp/raijin-report-registration-both-db.xml`. A coleta começou antes do campo
de geração da notificação e dos últimos guards de identidade/diagnóstico;
os complementos de 84 e 7 aprovados acima cobrem esses ajustes. O único skip
é a variante SQLite de um fixture ASGI de memória que exige PostgreSQL entre
threads; sua variante PostgreSQL executou. O novo HTTP com SQLite em arquivo
também passou no complemento. Não somar essas coletas sobrepostas nem usá-las
como evidência de escala/concorrência da ferramenta inteira ou aceite F5.

### Janelas do relatório final da source — núcleo retomável, privado

`console_completion_windows` inicia a migração da estatística final, sem
registrar outro leitor ou ativar um produtor. A entrada deve ser uma página
de intervalos derivados congelados, ordenada por início. O núcleo guarda só
a janela corrente, extremos, contadores e acumuladores; não mantém o histórico
inteiro nem a lista de janelas fechadas no checkpoint.

- Sobreposição, paralelismo e adjacência são unidos antes da duração: cinco
  Raijus paralelos não viram cinco vezes o tempo de calendário. Inícios iguais
  podem vir em qualquer ordem de fim/ID sem mudar a união.
- Páginas têm no máximo 1.000 intervalos. Lacunas fechadas retornam somente
  na página corrente, para futura classificação durável e orçada. O cursor de
  entrada, o checkpoint e essas lacunas deverão compartilhar a transação do
  produtor; a função pura nunca avança parcialmente o argumento em caso de erro.
- O checkpoint é JSON constante, com protocolo explícito; conteúdo incompatível,
  contadores inválidos, duração não finita ou entrada válida fora de ordem
  falham fechados. Datas SQLite sem fuso são UTC; instantes com offset mantêm
  seu significado após normalização. Resultado parcial não é publicável.
- O fim só será selado pelo futuro produtor após EOF e fence da geração.
  Preservada a ordem de soma em ponto flutuante e o truncamento final usados
  pelo relatório original; truncar por janela/página mudaria os números.
  Não é uma alteração silenciosa da precisão histórica dos segundos.

Testes finais locais: **78 aprovados/8,56s**,
`/tmp/raijin-completion-windows-verified.xml`. Incluem comparação independente
com a união original, 20 sementes de sobreposições, divisões/restarts JSON,
20 mil intervalos disjuntos com checkpoint inferior a 1 KiB e falha transacional
após escrever cursor/checkpoint/lacunas, repetida em SQLite e PostgreSQL.
Os testes SQL usam tabelas de fixture: comprovam a persistência do acumulador,
não a existência de um produtor Root já integrado. A rodada inicial do núcleo
teve 72 aprovados/4,57s antes dos guards e dos dois casos de banco.

Permanecem congelamento dos insumos, indexação temporal/ordenação durável,
classificação das lacunas, série/estatística completa, invalidações, migração,
orçamento e retomada no Root real, referência administrativa, leitor/CLI/UX e
F5. Schema continua 65 e os GETs de conclusão/série da source ainda são legados.

### Geometria temporal aplicada por source — schema 66, privada

`console_completion_geometry` mantém somente IDs, datas e bytes tipados de
segmentos e decisões, na mesma transação da aplicação/compensação da ledger.
O índice `(tenant, tipo, source, início, id)` permite seek cronológico limitado,
inclusive correções, exclusões, reparent e empates. Não copia provider Texts,
corpos de relatório ou credenciais. O vínculo numérico privado do segmento com
a fila é capturado pelo mesmo lote Root; o DTO público dos registros não muda.

Não foi ampliada `console_report_records`: ela exige uma wave, enquanto uma
decisão `TransferDispatchBatch` pode ter `wave_id=NULL`. O índice independente
preserva essas decisões da source sem fabricar wave #0 ou relatório inexistente.
Essa alternativa substituiu, antes de commit, o protótipo de colunas adicionais
na tabela dos relatórios.

A leitura é exclusivamente interna ao Root admitido, com prazo, namespace e
escopo conferidos. Requer cobertura inicial explícita por tipo/geração. O replay
congela teto da ledger, enumera por PK em páginas de no máximo 1.000 e coloca os
IDs na outbox normal, sem ler originais ou históricos Text. Cursor e enqueue
compartilham a transação; o marcador bootstrap preexistente é preservado.
EOF da enumeração não basta: o consumidor deve drenar os metadados admitidos
antes de declarar cobertura. Depois disso, tráfego normal não reabre o replay
nem bloqueia uma source por toda mudança de outra source; a futura publicação
ainda precisará do seu próprio fence de revisão.

Protocolo futuro não é sobrescrito, nem mesmo na exclusão. Metadados inválidos
ou sem source não viram histórico vazio. Segmentos abertos e bytes zero são
preservados: a recuperação de fim por duração/terminal da wave continua sendo
responsabilidade do futuro produtor, não deste índice. Inteiros grandes não
passam por float.

A migração 66 cria duas tabelas vazias (`console_completion_geometry` e
`console_completion_replays`), sem ativar captura, enumerar originais, executar
replay no startup ou alterar a política Root. GC V20 acrescenta essas tabelas
ao namespace; apenas checkpoints V19 conhecidos e em andamento são traduzidos,
preservando PKs. DONE, protocolo/contrato futuro e posição inválida não são
reinterpretados. A repetição da migração não reinicia cursores.

Evidência local terminal (coletas sobrepostas, não somar):

- Índice/Root/rollback/planos naturais: **24 aprovados, 1 ignorado/513,15s**,
  `/tmp/raijin-completion-geometry-verified.xml`. Skip é EXPLAIN específico PG
  na variante SQLite; a variante PostgreSQL executou com 20 mil linhas de
  outra source, LIMIT, seek sem filtro descartado e menos de 40 buffers.
- Complemento final do guard de replay/decisão sem wave/rollback do cursor/GC:
  **6 aprovados/178,25s**, `/tmp/raijin-completion-geometry-extra.xml`.
- Migração 66/65 e manifest: **5 aprovados/38,25s**,
  `/tmp/raijin-completion-geometry-migration-verified.xml`.
- Migrações completas, incluindo repetição e compatibilidade histórica:
  **53 aprovados/240,65s**, `/tmp/raijin-completion-geometry-migrations-full.xml`.

A primeira asserção SQL confundia o `OFFSET 0` emitido pelo dialeto SQLite
para um LIMIT com paginação por deslocamento; corrigida para aceitar somente
esse zero implícito. O primeiro teste da migração omitiu `inspect`; corrigido.
As coletas antigas que falharam por essas duas causas não comprovam o estado
final nem foram contabilizadas como regressões operacionais.

Ainda não há configuração/CLI de ativação, replay acoplado ao loop, congelamento
durável por relatório, classificação das lacunas ou DTO final/série da source.
Não existe leitor público deste índice; os GETs correspondentes continuam
legados. Provas de geração e invalidações do futuro produtor precisam incluir
esses novos insumos antes de qualquer promoção. Não houve main/VM/cloud/F5,
e a automação CSV continua não iniciada.

### Continuação do replay no Root — schema 67, recibos finitos

A etapa seguinte integra a continuação ao consolidador existente. Somente uma
solicitação administrativa inicial cria os dois checkpoints; tick normal,
status, GET e startup não iniciam replay ausente. Exemplo apenas para janela
administrativa combinada, **não executado na VM**:

```bash
PYTHONPATH=. python3 scripts/console-read-models.py prepare-completion-geometry --confirm
```

A ação respeita manutenção, lock Root, baseline/captura e reconstrução ociosa.
Não aceita seleção de outro projeto/source, `--all` nem opções de promoção.
Segue o cohort já aprovado. É idempotente quando concluída e não habilita
nenhum leitor. `status` mostra só os dois checkpoints limitados.

O replay usa o saldo do orçamento de entidades do mesmo tick. Sob tráfego
contínuo reserva uma oportunidade a cada 64 versões; a oportunidade também
existe com batch-size 1. A aplicação da metadata e a enumeração contam no
mesmo teto; transição EOF também paga uma unidade. Expiração do prazo desfaz
o savepoint do replay e preserva cursor/outbox. Seu progresso isolado não
força uma nova agregação de todos os projetos.

Foi removida uma espera excessivamente ampla da primeira integração: concluir
preparo não exige que toda a inbox do tipo fique vazia. Protocolo de replay 2
guarda no máximo os 1.000 IDs da página corrente, limitados também no SELECT
antes do driver. A substituição/exclusão do índice e seu recibo são atômicos
na transação Root. Outra source, uma nova identidade acima do teto ou até uma
mudança posterior do mesmo ID não anulam recibos já aplicados. A próxima página
só é enumerada após seus antecessores receberem recibo. EOF sem recibos não é
completude; metadata futura não recebe recibo falso. Checkpoint malformado é
preservado e indisponível, sem giro de tentativas vazias no Root.

A migração 67 acrescenta apenas `waiting_json`. Preparo v1 já concluído mantém
seu cursor e torna-se protocolo 2. Preparo v1 conhecido ainda em andamento
recomeça pelo zero **dentro do teto finito já congelado**, pois os recibos não
existiam. Não enumera entradas na migração, não altera o domínio, não liga
captura nem faz replay por startup. Protocolo futuro e cursor inválido não são
reinterpretados. O formato do índice numérico continua protocolo 1; GC V20
continua válido porque nenhuma tabela/PK foi acrescentada nessa revisão.

Evidência intermediária terminal, ainda não regressão final desta integração:

- CLI e Root básico antes dos recibos: **42 aprovados/23,33s**,
  `/tmp/raijin-completion-replay-cli-root-regression.xml`.
- Recibos/atomicidade/tráfego não relacionado/migração 67:
  **22 aprovados/21,25s**, `/tmp/raijin-completion-receipts-focused.xml`;
  anterior ao último limite SQL de leitura do checkpoint.
- A regressão anterior de registros+GC encerrou com **47 aprovados,
  1 ignorado e 1 falha/997,50s**: a igualdade da allowlist de teste não incluía
  o novo dono `console_completion_geometry.metadata`. Corrigido o catálogo
  explícito esperado; a implementação de GC já incluía as duas tabelas.
  `/tmp/raijin-completion-geometry-records-cleanup.xml` não comprova regressão
  completa de GC. Reexecução de GC, core final e integração real estão em curso.

Não há publicação do relatório final/série da source, congelamento de todos
os seus insumos, comparação administrativa ou promoção de leitor nessa ação.
Essas entregas e seus fences/provas continuam pendentes, assim como F5.

Encerramento dos testes desta integração, sem somar coletas sobrepostas:

- Core, CLI, Root básico, recibos e migrações completas:
  **117 aprovados/331,54s**, `/tmp/raijin-completion-receipts-final-core.xml`.
  Coleta anterior ao guard adicional de tradução de v1 conhecido e ao
  diagnóstico sanitizado; os complementos abaixo cobrem esses ajustes.
- Integração real com recibos em SQLite/PostgreSQL:
  **10 aprovados/328,73s**, `/tmp/raijin-completion-receipts-real-root.xml`.
  Inclui cota unitária, pausa de manutenção, idempotência, timeout e proteção
  de protocolo futuro. Não é ensaio de concorrência/escala da console inteira.
- Guards finais de SQL limitado/tradução conservadora/migração:
  **30 aprovados/41,95s**, `/tmp/raijin-completion-receipts-final-guards.xml`.
- Diagnóstico final/CLI/recibos: **40 aprovados/12,70s**,
  `/tmp/raijin-completion-receipts-diagnostics.xml`. O status não devolve o
  Text do checkpoint: mostra estado explícito, quantidade e até 20 IDs.
  INVALID_CHECKPOINT e INCOMPATIBLE não aparecem como zero pendente/READY.
- Coleta anterior, ainda sem protocolo de recibos 2:
  **36 aprovados, 1 ignorado/847,07s**,
  `/tmp/raijin-completion-replay-real-root.xml`. O skip é EXPLAIN PG na
  variante SQLite. Não usar essa coleta antiga como aprovação do protocolo 2.

GC encerrou a reexecução com **159 aprovados e 1 falha/640,63s**,
`/tmp/raijin-completion-receipts-cleanup-verified.xml`. Outro fixture histórico
aplicava a cadeia só até V19 e tentava executar com o contrato corrente V20.
Incluída a chamada explícita `migrate_v19_checkpoints`, mantendo o bloqueio de
contrato na implementação. Complemento da cauda/allowlist: **6 aprovados,
158 deselecionados/16,10s**, `/tmp/raijin-completion-receipts-cleanup-final-tail.xml`,
incluindo as duas variantes do caso que falhou. A coleta total contém 164
casos, mas não alegar uma coleta única com 164 aprovados: esses resultados
são sobrepostos e uma nova coleta integral ainda será acompanhada.

Não houve ativação de leitor, execução na VM, publicação de read models na main
ou início da automação.

Fechamento posterior da coleta integral GC V20: **164 aprovados/678,95s**,
`/tmp/raijin-completion-receipts-cleanup-full-final.xml`. Coletada antes dos
frames schema 68/V21 a seguir: não é aprovação dos novos três armazenamentos.
Checkpoint anterior publicado somente na feature em `cb5da54`.

### Captura temporal imutável por source — schema 68, privada

`console_completion_frames` preserva o ponto aplicado dos segmentos/decisões
antes de calcular a estatística final. Uma captura por namespace pode estar
ativa. Começa apenas no Root admitido, com baseline, fatos e geometria cobertos,
source aplicada e cohort permitido. Não há comando público ou ativação automática.
O campo `source_version` registra a revisão Root desse ponto, não um contador
independente por source; `root_generation` impede usar outra geração física.

A captura congela o teto de IDs de cada tipo na ledger. O hook da substituição
numérica guarda a primeira imagem anterior de uma identidade antes de corrigi-la,
movê-la ou apagá-la. Também guarda ausência para uma inserção atrasada abaixo do
teto e o dono anterior de uma entrada que só depois mudou para essa source.
IDs novos acima do teto não pertencem ao ponto congelado. Before-image, ledger,
índice e fatos participam da mesma transação Root; falha auxiliar aborta só o
frame privado e libera a captura, sem impedir a aplicação operacional normal.

Enumerar pelo horário mutável permitiria perder ou repetir entradas. Por isso
o preparo faz união de duas páginas de **IDs**: pertencimento aplicado atual
e donos antigos preservados. Correções de horário não mudam o cursor. IDs que
depois se mostram ausentes/de outro dono ainda pagam orçamento e avançam o
cursor; não há um filtro em Python varrendo candidatos ilimitados. Cada página
tem no máximo 1.000 IDs e EOF também paga uma unidade. Cursor/cópias/fase são
atômicos; expiração após a escrita desfaz o savepoint inteiro.

Só a cópia SEALED oferece seek cronológico `(início,id)` indexado e limitado.
Leitura não congela, conserta, consulta históricos originais ou publica algo.
Erros de checkpoint, geração ou protocolo não viram uma lista vazia. Cópias
preservam finais abertos, bytes zero e inteiros exatos, inclusive decisões sem
wave. Índice parcial por item positivo fechado prepara a seleção futura da
última cópia por item, sem aplicar antecipadamente o filtro fim>início que
mudaria a semântica da série. Ainda não há esse consumidor de série.

A migração 68 cria três tabelas vazias: heads, frames e linhas numéricas.
Não lê/copia inventário, não inicia captura e não altera rollout. GC V21
acrescenta explicitamente essas tabelas e traduz só checkpoints V20 conhecidos
em andamento, preservando o cursor/estágios anteriores. Casos DONE, protocolo
futuro e posição inválida continuam sem reinterpretação.

Evidência local terminal (coletas sobrepostas):

- Primeira rodada de frames/recibos: **39 aprovados, 1 ignorado/19,48s**,
  `/tmp/raijin-completion-frames-initial.xml`.
- Root real + migração 68: **4 aprovados/78,62s**,
  `/tmp/raijin-completion-frames-root-migration.xml`; anterior ao último guard
  de existência da source e ao índice de itens positivos.
- Guards finais/imutabilidade/rollback/deadline/planos naturais:
  **13 aprovados, 1 ignorado/37,14s**,
  `/tmp/raijin-completion-frames-final-guards.xml`. O skip é EXPLAIN PG na
  variante SQLite; PostgreSQL validou seek natural com 20 mil linhas de outro
  dono, sem linhas descartadas por filtro e menos de 40 buffers.
- Catálogo GC e encadeamento histórico até V21: **3 aprovados/8,97s**,
  `/tmp/raijin-completion-frames-gc.xml`. Core/migrações completas ainda em curso.

SEALED comprova somente esse conjunto numérico temporal, não todos os insumos
do relatório final. Antes de publicar faltam congelar contexto da source e
configuração, vínculos fila/objeto/wave para os finais recuperados, estatística
completa, classificação das lacunas, séries, invalidações/provas administrativas,
retenção por frame e integração do produtor ao orçamento/CLI/leitor/UX. Não
reutilizar uma captura antiga como ponto coerente de contexto capturado depois.
Os GETs finais da source seguem legados; nenhuma informação existente foi
suprimida para simular a conclusão dessa migração. Sem main/VM/cloud/F5/CSV.

Core desta unidade encerrado: **140 aprovados, 1 ignorado/419,25s**,
`/tmp/raijin-completion-frames-core-final.xml`, incluindo frames, recibos,
migrações completas até 68, Root básico e CLI. A coleta começou antes do
último guard da source aplicada e do índice por item; o complemento de 13
aprovados acima cobre esses ajustes. Reconexão PostgreSQL entre páginas e
asserção dos três índices da migração no estado final: **4 aprovados/31,06s**,
`/tmp/raijin-completion-frames-reconnect-migration.xml`. Coletas sobrepostas,
não somar; nenhum desses testes é aceite F5 ou validação da estatística completa.

### Insumos exatos da conclusão da source — captura privada, sem novo DDL

`console_completion_inputs` acrescenta um pacote v1 à ledger ordinária para
objetos, fila, waves, source, configuração global, medições independentes e
decisões de despacho. A captura acontece nos mesmos SELECTs de IDs conhecidos
e na mesma transação Root; não instala outro leitor, agenda replay, promove
projeção ou cria trabalho no startup/GET. O schema permanece 68.

- Pedido/disponibilidade de restore são preservados independentemente e com
  microssegundos UTC. Os aliases históricos r/q continuam em segundos e os
  fatos de restore continuam condicionando disponibilidade à presença de
  pedido: não mudar esses outros contratos para atender ao relatório final.
- Vínculos fila→objeto e segmento→wave, tempo observado terminal da wave,
  duração do objeto, tentativas, medições e atributos numéricos de autoscaling
  ficam disponíveis como insumos tipados. Preservados decisões source-only,
  bytes inteiros grandes, NULL, zero e limite global zero.
- Estimativa da source é integral dentro do contrato público conhecido, com
  limite SQL de 65.536 caracteres antes do driver e validação estrutural.
  Campos desconhecidos/futuros, tipo inválido ou texto maior invalidam só esse
  pacote; nunca viram prévia silenciosa, configuração atual ou zero. Não são
  serializadas configurações PAR, endpoints, erros ou credenciais da source.
- Dois flags numéricos classificam os motivos completos do despacho em SQL,
  inclusive termos além da prévia de 2.048 caracteres e a expressão
  “marginal gain” formada entre campos. Não baixar os Texts completos para
  classificá-los. Isso ainda não congela os textos da curva de autoscaling.
- Protocolo ausente/futuro exige preparo administrativo explícito futuro;
  pacote v1 inválido é conhecido inválido, não um replay infinito. Esta
  captura nova não certifica cobertura de versões antigas da ledger.

`console_completion_resolve` liga uma página de até 1.000 segmentos aos
pacotes já congelados de fila/objeto/wave, sem SQL. Preserva INNER JOIN da fila
e wave, OUTER JOIN do objeto e vínculos históricos entre owners diferentes.
Chave não carregada é trabalho pendente, não evidência de ausência. Fim aberto
ou invertido usa primeiro duração positiva do objeto e depois o terminal da
wave. Segmentos sem payload também participam da duração; não aplicar a seleção
last-positive da série de throughput a esse relatório. Classificador privado
preserva precedência worker→throttle/retry→capacidade→dispatch e a semântica
histórica de host factor zero (`or 1`).

Validação local já encerrada dos insumos: **58 aprovados/74,62s**,
`.worktrees/test-env/completion-inputs-final.xml`. Comparação inicial do
resolvedor com relatório original e casos adversos: **22 aprovados/8,07s**,
`.worktrees/test-env/completion-resolve-initial.xml`, antes do último caso de
wave NULL. Coleta conjunta final encerrada: **159 aprovados/94,43s**,
`.worktrees/test-env/completion-context-contract-final.xml`, incluindo insumos,
resolvedor com wave NULL e união de janelas. As coletas se sobrepõem; não somar.
Regressão ampla do Root e coleta integral de GC V21 ainda em execução.

Após reinício do ambiente local, os XMLs antigos em `/tmp` deixaram de existir.
Os resultados terminais históricos acima continuam registros da execução,
não links para arquivos atualmente disponíveis. Reexecutados frames/recibos:
**41 aprovados, 1 ignorado/25,62s**, agora em
`.worktrees/test-env/completion-frames-restarted.xml` (skip da variante SQLite
para EXPLAIN PostgreSQL). Nenhuma VM foi acessada para essa recuperação local.

**Ainda não entregue:** congelamento durável desses contextos no mesmo ponto
do frame numérico; cobertura/replay limitado das versões antigas; agregação
independente por wave; estatística/ociosidade/série/DTO completos; textos
históricos integrais da curva; prova de geração, leitor/UX e F5. Teste de join
contra uma fixture estática não prova a cerca de concorrência desse futuro
contexto. Não misturar esses insumos com contexto lido posteriormente ao frame.

### Contextos no mesmo ponto e catálogo completo — schema 69, ainda privados

`console_completion_contexts.begin` e o frame numérico iniciam no mesmo Root
transaction/savepoint. Source e runtime_settings são congelados imediatamente;
se faltarem ou forem incompatíveis, nem um head numérico órfão é deixado.
Os seis tetos de IDs são finitos. O hook anterior à substituição da ledger
preserva a primeira imagem antiga/ausência de cada ID até esses tetos, mesmo
quando a geometria já selou e o contexto ainda congela dependências. Cada cópia
contém apenas o pacote de insumos tipado, nunca metadados arbitrários de provider.

O cursor de pertencimento não pode usar `console_read_facts`: esse índice omite
deliberadamente objetos intocados sem datas. Tampouco pode usar inventory.live,
que não inclui revisões antigas, ou posições da fila, que só cobrem itens ativos.
O catálogo novo `console_completion_membership` cobre os seis tipos, todos os
estados e revisões, e é atualizado na mesma transação Root de ledger/fatos.
Tem seeks por `(tenant,tipo,source,id)` e `(tenant,tipo,wave,id)`, mais índice
parcial para versões/owners inválidos. O predicado de protocolo é constante SQL
para continuar usando esse índice em planos preparados genéricos PostgreSQL.

Instalação/migração só criam cinco tabelas vazias: três de contexto e duas de
catálogo/cobertura. Nenhum backfill/flag/captura/GET é iniciado. No bootstrap
explicitamente autorizado e na criação do candidato, um namespace comprovadamente
vazio recebe seis certificados vazios; a baseline continua obrigatória e o Root
captura todas as entradas subsequentes. Namespace existente usa o comando explícito:

```sh
PYTHONPATH=/app python3 scripts/console-read-models.py prepare-completion-membership --confirm
```

Esse preparo não inicia frames nem promove leitores. Só congela tetos de seis
intervalos da ledger aplicada; não varre tabelas de domínio. O Root os continua
por cursor com páginas limitadas, sem aguardar outros produtores pararem. Até
EOF paga uma unidade. Respeita admissão de manutenção, exclusão de reconstrução
administrativa e o mesmo orçamento de entidades/prazo; batch-size 1 tem turno
reservado. Cursor/indexação são atômicos. Checkpoints futuros, geração diferente
e cursor inválido são preservados sem busy loop. Status lê seis chaves fixas e
não prepara nada. Certificado de pertencimento não prova a versão de todos os
pacotes: cada dependência selecionada ainda passa pela validação do contrato.

Contexto enumera a união do catálogo aplicado com seus before-images antigos,
pagando inclusive candidatos descartados por mudança de dono. Páginas do membro
congelado usam índice parcial. Após `close`, uma chave nunca congelada é
indisponibilidade, não consulta live. Ausência em cohort parcial não comprova
ausência física estrangeira; tombstone só pode descartar candidato no próprio
processo de enumeração. GC V22 inclui as cinco tabelas e desloca cinco posições
da cauda V21 conhecida em andamento, sem reinterpretar DONE/protocolo futuro.

Evidência inicial terminal: contextos **22 aprovados/43,49s**,
`.worktrees/test-env/completion-contexts-complete-membership.xml`; catálogo/Root
**21 aprovados, 1 ignorado/109,54s**, `.worktrees/test-env/completion-membership-and-root.xml`;
migrações focadas **5 aprovados/41,82s**, `.worktrees/test-env/completion-contexts-migration-final.xml`.
O skip é a variante SQLite do plano PostgreSQL. Essas coletas precedem os últimos
complementos de CLI/plano genérico. Regressões finais estão em acompanhamento,
não tratadas como aprovadas antecipadamente.

Coletas anteriores encerradas: Root básico/PG/fatos/frame real **75 aprovados/737,94s**
em `.worktrees/test-env/completion-inputs-root-regression.xml`, GC V21 integral
**164 aprovados/712,73s** em `.worktrees/test-env/completion-context-cleanup-v21-full.xml`.
Migração 69 inicial, ainda com três tabelas (antes do catálogo), terminou em
**59 aprovados/380,33s** em `.worktrees/test-env/completion-contexts-migrations.xml`.
Não são prova da configuração final com cinco tabelas/GC V22; coletas se sobrepõem.

**Limite do selo:** cobre pertencimento da source e as dependências PK que seu
dono pediu para congelar. Não certifica automaticamente fechamento de joins
cruzados entre owners, todo o DTO, estatística/restores/idle, série last-positive,
textos integrais, invalidações, retenção de contextos e gates de publicação.
Essas etapas e os leitores finais/UX/F5 permanecem obrigatórios. Nenhuma rota
foi substituída por um subconjunto silencioso, nem houve promoção à main/VM/cloud.

Complementos terminais: CLI/Root/manutenção/orçamento de uma entidade, mantendo
revisões antigas e objetos sem datas **28 aprovados/256,15s** em
`.worktrees/test-env/completion-contexts-admin-root.xml`; guards finais de
cobertura/diagnóstico e plano genérico PostgreSQL **15 aprovados, 1 ignorado/42,72s**
em `.worktrees/test-env/completion-contexts-final-guards.xml` (30 deselecionados).
O skip é a variante SQLite do EXPLAIN; PostgreSQL passou. Regressões integrais
de Root/rebuild e schema69/GC22 ainda em execução, acompanhadas separadamente.
Contratos/contextos/joins/pacotes: **124 aprovados, 1 ignorado/287,78s**,
`.worktrees/test-env/completion-contexts-contract-final.xml`; os quatro casos
adicionais de cobertura estão no complemento final de guards. Coletas
sobrepostas, não somar. Não é aceite de relatório completo ou F5.

Complemento sem DDL: `contexts.wave_objects` congela uma página de objetos pelo
pertencimento original à wave, não pelo owner/revisão atual. Isso mantém o
MIN(requested)/MAX(available) independente do relatório original, incluindo
histórico de outro owner. Usa união de seeks `(wave,id)` e before-images; paga
candidatos descartados, permite cursor retomável e reverte os dois lookups em
caso de deadline. O consumidor deve persistir seu fold/cursor nessa transação,
antes de `close`; a página sozinha não é uma prova de fechamento. Cohort parcial
é recusado por não provar ausência de membros estrangeiros. O catálogo de membros
da source não incorpora esses objetos estrangeiros indevidamente.

Dependências/rollback/seek por wave: **11 aprovados, 1 ignorado/27,44s** em
`.worktrees/test-env/completion-wave-dependencies.xml` (44 deselecionados; skip
SQLite de EXPLAIN PG). Fold/manifesto persistido e consumidor completo continuam
pendentes. Checkpoint schema69 `c3c6a8e` + merge estável `eb077f1` publicados
somente na feature. O merge do hotfix visual passou **2 testes Chromium/6,97s**;
main permaneceu em d3cce01, sem nenhum destes read models.
Regressão ampla Root/PG/reconstrução/contexto **90 aprovados/743,42s**,
`.worktrees/test-env/completion-contexts-root-rebuild-final.xml`, anterior ao
helper de dependências por wave (coberto pela coleta específica acima).
Migrações/GC V22 integrais continuam em execução.
Coleta integral posterior de contextos/catálogo **55 aprovados, 1 ignorado/83,89s**,
`.worktrees/test-env/completion-contexts-wave-full.xml`, incluindo dependências
por wave e guards finais. Sobrepõe a coleta específica. Próximo produtor deve
persistir fold/manifesto; idle exige fecho reverso segmento→fila no mesmo ponto,
inclusive histórico de outro owner. O catálogo atual não tem seek por queue_id:
não contornar isso com scan global nem lookup no domínio vivo. Estatística,
ociosidade, séries/textos, retenção/provas e leitor completo continuam pendentes.

Regressão integral schema69/GC22 terminou: **223 aprovados/1.240,07s**,
`.worktrees/test-env/completion-contexts-schema69-gc22-full.xml`. É anterior às
três tabelas de produtor abaixo; não prova a nova configuração GC V23.

### Produtor persistido de objetos e restores — schema 70, privado/incompleto

`console_source_completion_builds` mantém o cursor e o fold na transação Root.
Sua sequência atual é captura geométrica → pertencimento → objetos → waves →
união esperada de restore → união real → intervalos da lane →
**fecho reverso/classificação de lacunas ainda pendentes**.
Não é um segundo consolidador nem um novo serviço. Ainda não é acionado pelo
driver automático/CLI, não publica DTO, não habilita flags e não substitui GETs.
Chegar à fronteira implementada mantém BUILDING, nunca um falso disponível.

Contadores de objetos usam os membros congelados completos, distinguindo atual
e histórico, bytes exatos, OCI_ACCEPTED, VERIFIED e TRANSFERRED/VERIFIED. Não
adota presença OCI como timestamp de cópia. Cada wave possui extrema independente
de pedido/disponibilidade, incluindo objetos de outro owner e revisões antigas.
Ausência continua NULL. Planejamento preserva `planned_at or requested_at` e
previsão zero usa a mesma janela de serviço do código original. Inversões de
período são entregues ao mesmo kernel de união, não corrigidas arbitrariamente.

Ranges imutáveis por `(kind,start,end,id)` permitem união paginada na ordem do
relatório. O checkpoint de controle/resumo tem no máximo 8 KiB e não acumula
arrays de objetos/waves. Cada página e EOF paga orçamento; cursor, filho de wave,
contadores e união são atômicos, inclusive sob falha após escrita. Retomada PG
não depende de conexão ou estado Python. Cancelar trabalho privado conhecido
libera before-images mesmo após resumo ilegível ou falha numérica auxiliar;
identidade/protocolo futuros são protegidos. Cohort parcial é recusado no início.

Migração 70 cria builds/waves/ranges vazios e traduz a cauda GC V22 conhecida
três posições para V23. DONE/futuro/posição inválida não são reinterpretados.
Nenhuma ativação, enumeração de inventário ou novo agendamento no startup.

Evidência terminal inicial: **14 aprovados/42,93s**,
`.worktrees/test-env/source-completion-builds-initial.xml`; guards/retomada/rollback
**28 aprovados/67,78s**, `.worktrees/test-env/source-completion-builds-guards.xml`;
migração/allowlist/hash **7 aprovados/35,23s**,
`.worktrees/test-env/source-completion-builds-migration-gc.xml` (218 deselecionados).
Coletas se sobrepõem. Comparação contra SQL real do relatório e regressões
integrais de schema70/GC23 e Root/reconstrução seguem em execução.

Antes de iniciar/promover este produtor faltam fecho da lane (incluindo o seek
reverso segmento→fila no mesmo ponto), classificação de lacunas, série/textos,
telemetria, publicação/provas/retenção e leitor/UX completo. Abrir trabalho privado
e deixá-lo esperando essa integração manteria COW global desnecessário; não há
tal execução iniciada pela implementação na VM. Os ensaios de cancelamento
validam a liberação da captura; outras falhas ficam só nas bases isoladas de teste.
Comparação das fases implementadas com o SQL real do relatório, incluindo
mudanças aplicadas pelo Root normal: **2 aprovados/96,29s**,
`.worktrees/test-env/source-completion-builds-real-root.xml`. Confere contadores
e restauração, não todos os campos da saída. Os testes usam bases descartáveis
isoladas; nenhuma execução privada foi iniciada pela implementação na VM.

Complemento de lane: as páginas geométricas congeladas resolvem PKs de fila,
objeto e wave antes de avançar o fold. Preservam INNER JOIN de fila/wave e OUTER
JOIN de objeto, sem impor igualdade de owners/vínculos que não existe no SQL
original. Fim aberto/invertido usa elapsed positivo ou terminal da wave. Todos
os segmentos da source contam na telemetria, inclusive bytes zero, wave NULL
e fila ausente; só os que sobrevivem ao JOIN produzem duração. Cursor, união,
contadores e lacunas persistidas são atômicos. Lacunas ocupam linhas indexadas
`actual_lane_gap` no staging, nunca um array sem limite no checkpoint. Ainda
falta classificá-las com o fecho reverso segmento→fila do mesmo ponto.

Coleta complementar anterior à correção do teste de vazio:
**32 aprovados, 1 falha/113,93s**, `.worktrees/test-env/source-completion-builds-final.xml`.
Esperava-se previsão zero após esvaziar objetos, apesar do planejamento explícito
de uma wave. O produtor preservou os 12s corretamente; o teste foi corrigido,
sem transformar a source vazia em concluída. Nova coleta com lane está em curso.

Complementos terminais: joins estrangeiros/fallback/fila ausente/wave NULL
**2 aprovados/26,51s**, `.worktrees/test-env/source-completion-builds-foreign-lane.xml`;
DDL dos cursores finais de lane **2 aprovados/28,49s**,
`.worktrees/test-env/source-completion-builds-lane-ddl.xml` (61 deselecionados).
Regressão Root/PG/rebuild **88 aprovados/506,58s**,
`.worktrees/test-env/source-completion-builds-root-regression.xml`, iniciada antes
da extensão de lane, sem acionar o produtor privado. Coletas finais da lane e
migrações/GC V23 integrais continuam em acompanhamento, sem aprovação antecipada.
Coleta conjunta com lane: **41 aprovados, 1 ignorado/245,86s**,
`.worktrees/test-env/source-completion-builds-with-lane.xml`; antecede os dois
casos estrangeiros complementares acima. O skip é EXPLAIN PG na variante SQLite.
Comparação final com SQL nativo, duração positiva/fim aberto/lacuna persistida:
**2 aprovados/130,62s**, `.worktrees/test-env/source-completion-builds-real-lane-final.xml`.
São coletas sobrepostas. Migrações/GC V23 integrais continuam em execução.

Coleta integral schema70/GC23 encerrada: **225 aprovados/1.139,03s**,
`.worktrees/test-env/source-completion-builds-schema70-gc23-full.xml`. Checkpoint
`3bf9680` somente na feature; isso não prova o schema71/GC24 abaixo.

### Fecho reverso e ociosidade persistida — schema 71

`console_completion_queue_links` mantém só números e horários da geometria
aplicada, com validação contra o pacote exato da ledger. Pacote ausente/futuro,
ou horário não comprovado, é incompatibilidade — não EPOCH, zero ou ausência.
O espaço LIVE não é um snapshot. No início do build, um marker de ID reservado
zero certifica Root/generation/teto do contexto e habilita COW antes da troca
live. A união por `(queue,id do segmento)` inclui primeira imagem antiga e
ausência. Exclusão, reparenting e ID tardio não alteram a relação do ponto.
Não se fabrica marker retroativamente; contexto encerrado/controle futuro ou
marker ausente não podem buscar o estado live para preencher dependências.

Preparo explícito para namespaces existentes, sem ampliar o cohort:

```sh
PYTHONPATH=/app python3 scripts/console-read-models.py prepare-completion-queue-links --confirm
```

Só inicia cobertura finita da geometria/ledger **aplicadas**, já consolidadas;
não varre inventário nem espera todos os outros produtores pararem. Root paga
páginas/EOF no mesmo orçamento e reserva lote de uma entidade em turno próprio.
Manutenção, Root exclusivo e reconstrução administrativa são respeitados.
Namespaces realmente vazios podem receber certificado vazio no bootstrap e
na criação explícita do candidato; baseline/geometria ainda são obrigatórias.
Campos exatos ausentes em prototipagens antigas exigem enriquecimento ou
reconstrução explícita. Diagnóstico é limitado e não repara metadados nem inicia
replay. Nenhuma flag de leitor é promovida por esse comando.

O produtor privado v2 congela a fila da source em lotes e percorre vínculos em
blocos de até 64 pais, com cursor estável `(queue,segment)`. Não restringe owner,
wave nem bytes do segmento associado: o SQL original tampouco o faz. Máximo de
início por queue e máximo prefixado por `(available_at,id)` transformam o teste
de existência de pendência em um seek: último prefixo com disponibilidade até
o fim da janela anterior, cujo máximo alcance o início da próxima. NULLs ficam
fora do prefixo, empates usam ID, e uma queue sem segmentos ainda herda o máximo
das anteriores. Não há COUNT por lacuna nem array sem limite no checkpoint.

Cada lacuna paga uma unidade e usa a primeira decisão retomadora do frame
imutável, inclusive Batch sem wave. Preserva espera inicial e truncamento por
lacuna, não redistribui frações para fazer somas "fecharem", e mantém precedência
worker→throttle/retry→capacidade→dispatch, inclusive o fator zero com `or 1`.
Cursor/máximos/flags/counters/prefixos/classificação são transacionais. Recibo de
pai concluído é booleano explícito mais a linha do pai; não usa um sentinel que
colida com o maior ID BIGINT. Ainda não há acionamento automático de builds ou
leitor público: a fronteira privada agora é SERIES_INPUTS, ainda BUILDING.

Migração 71 cria links/replays/fila congelada vazios e acrescenta somente
progresso constante ao controle de build. Não reescreve jobs v1/futuros nem os
inicia; cancelar v1 conhecido libera COW sem interpretar seu resumo. GC V24
acrescenta três tabelas e desloca só a cauda V23 conhecida em andamento,
preservando cursores de namespace, DONE, futuro e posições inválidas.

Evidência terminal inicial, sobreposta:

- Pipeline/CLI **79 aprovados, 1 ignorado/213,71s**, `.worktrees/test-env/source-completion-idle-root-cli.xml`.
- Precedência com histórico estrangeiro e COW **12 aprovados/44,40s**, `.worktrees/test-env/source-completion-idle-precedence.xml`.
- Vínculos/rollback/protocolo/plano natural PG **17 aprovados, 1 ignorado/31,99s**, `.worktrees/test-env/source-completion-queue-links-guards.xml`.
- SQL real/manutenção/orçamento de uma entidade **4 aprovados/144,63s**, `.worktrees/test-env/source-completion-idle-real-root-final.xml`.
- Migração/allowlist/hash focados **7 aprovados/29,69s**, `.worktrees/test-env/source-completion-idle-migration-gc.xml`.

Essas coletas precedem o último recibo explícito de pai. Migração desse recibo:
**2 aprovados/17,74s**, `.worktrees/test-env/source-completion-idle-columns-final.xml`.
A primeira coleta contratual parou em **1 falha/2,46s**,
`.worktrees/test-env/source-completion-idle-contract-final.xml`: o SQLite tratava
o default booleano emitido como texto `'false'` como verdadeiro. Corrigido para
literal SQL e valor explícito no construtor, sem remover o guard. Contrato
posterior **76 aprovados, 2 ignorados/184,90s**,
`.worktrees/test-env/source-completion-idle-contract-corrected.xml`; instalação
nova/upgrade do default SQL **2 aprovados/17,17s**,
`.worktrees/test-env/source-completion-idle-ddl-boolean-final.xml` (61 deselecionados).
Skips são variantes SQLite de EXPLAIN PG; os casos PostgreSQL passaram. Coletas
integrais de Root e schema71/GC24 seguem em execução; não são aprovação final.

Antes de publicar faltam séries/textos integrais, telemetria restante, retenção,
provas/invalidação de dependências cruzadas (p.ex. segmento de outro owner que
passa a referenciar uma queue desta source), integração do driver/leitores e
UX/F5. Um ponto coerente antigo não pode ser certificado como fresco usando só
mudanças diretas da source; também não se deve esperar inatividade global para
publicar. Esses requisitos permanecem no gate, sem acesso à VM/cloud.

Proveniência das regressões: a coleta ampla anterior à correção terminou com
**88 aprovados, 1 falha/400,51s**, `.worktrees/test-env/source-completion-idle-root-regression.xml`,
no mesmo construtor SQLite com default antigo. Complemento posterior à correção
**40 aprovados/122,80s**, `.worktrees/test-env/source-completion-idle-native-cli-corrected.xml`,
incluindo SQL real, manutenção, orçamento e CLI. A coleta antiga não é toda verde.
Migração/schema71 e GC24 integrais encerrados: **227 aprovados/893,25s**,
`.worktrees/test-env/source-completion-idle-schema71-gc24-full.xml`. Essa coleta
iniciou antes da correção do default; os complementos DDL/contratuais posteriores
acima são a evidência específica da correção. Não é aceite dos leitores restantes.

### Série histórica integral da source — schema 72, ainda privada

`console_source_series` materializa o contrato numérico de
`source_throughput_samples` fora de requisições. Consome apenas um contexto
completo do mesmo ponto; não lê histórico original, não reabre configuração
atual e não introduz uma janela de seis horas no gráfico de toda a transferência.
O gráfico global de taxa atual continua sendo outro contrato.

Protocolo 1 usa cinco tabelas privadas: controle, últimos segmentos positivos
por fila, medições, acumuladores/pontos por bin e eventos de workers. Identidade
inclui `(tenant,generation,resolution)`, com resolução inteira de 24 a 360.
Não se troca silenciosamente um pedido de 24/360 por 180. Construção privada do
relatório de conclusão solicita 180; outras resoluções podem ser materializadas
explicitamente no mesmo contexto. Isso **não** resolve ainda a disponibilidade
contínua de todas as resoluções da rota pública de sources ativas: o driver e
seu gate devem resolver esse contrato antes da promoção, sem builds por GET
nem reconstrução integral periódica por heartbeat.

Fases duráveis: captura de segmentos, captura de medições, extrema/contagem dos
intervalos escolhidos, inicialização de bins, sobreposições, agregação medida,
picos de workers e selagem dos pontos. Cada página/cursor/acumulador é atômico.
Uma sobreposição consome uma unidade, inclusive a borda sem duração; eventos
são páginas por `(bin,at,delta,segment_id)`, com fins antes de inícios empatados.
Não há arrays crescentes no controle. Acúmulo inteiro de workers não passa por
float antes da média. Pontos têm checksum e limite individual; a leitura exige
todos os bins selados e lê no máximo 361 linhas, sem iniciar/reparar trabalho.

Filtros e aritmética preservados: último segmento positivo fechado por
`(started_at,id)` **antes** de excluir intervalos invertidos/zerados; segmento
aberto/zero bytes não suprime o anterior positivo. Integração proporcional,
borda arredondada em microssegundos, seleção de bin e ordem de soma seguem o
cálculo nativo. Medição positiva com workers positivos é autoritativa no bin;
só reconstrução recebe o teto congelado. Zero permanece sem limite. Gaps sem
evidência não viram pontos observados zero. Evento adjacente não cria um worker
extra. Resultado vazio mantém exatamente o formato legado vazio.

`console_source_completion_builds` agora avança SERIES_INPUTS pelo mesmo
orçamento pago, até COMPLETION_TELEMETRY, permanecendo BUILDING. Não há driver
automático público ou registro/promover de família nesse checkpoint. Retenção
por contexto, invalidação cruzada, provas completas, telemetria/curva com textos
integrais, integração de UX e F5 permanecem obrigatórios. O GC25 cobre as cinco
tabelas na limpeza de namespace; isso não substitui a retenção por contexto.
Schema 72 cria somente tabelas vazias e traduz apenas checkpoints GC24 conhecidos
PENDING/WORKING, sem tocar estados futuros/DONE, domínio ou ativação.

Proveniência inicial: uma comparação falhou por o helper de teste sobrescrever
o owner estrangeiro com o owner padrão (**1 falha/2,80s**,
`.worktrees/test-env/source-series-first.xml`); corrigido o helper, não o filtro
do produtor. Contrato inicial **46 aprovados/107,64s**,
`.worktrees/test-env/source-series-contract.xml`; extensão com resoluções
efetivamente distintas, microssegundos, reinício e orçamento **50 aprovados/184,92s**,
`.worktrees/test-env/source-series-contract-extended.xml`. Sobrepõem-se, não somar.
Comparação Root/SQL real, planos PG, integridade final, perda de cursor, migração
e regressões amplas estão em acompanhamento; não declarar o plano pronto.

Comparação integrada com produtor e SQL real: **63 aprovados, 1 ignorado/313,01s**,
`.worktrees/test-env/source-series-build-native-root.xml` (inclui core de
conclusão; não somente série). Coleta final inicial das séries: **50 aprovados
e 1 falha/200,21s**, `.worktrees/test-env/source-series-final-contract-plans.xml`;
o teste esperava número idêntico de SELECTs em uma transação que já tinha cache
de escopo. Corrigido para simular transações independentes; não remover cache.
Essa reexecução e os planos PG seguem em acompanhamento.

O ensaio adicional de GC encontrou defeito real: **1 aprovado e 1 falha/7,06s**,
`.worktrees/test-env/source-series-event-cleanup.xml`. Após JSON/reinício, o
timestamp da PK era inferido como VARCHAR no PostgreSQL. `_page` agora converte
timestamps e usa binds com os tipos exatos das colunas. Complemento corrigido:
**8 aprovados/30,47s**, `.worktrees/test-env/source-series-final-cursors-gc.xml`
(56 deselecionados), incluindo isolamento, timestamps fracionários empatados,
perda de insumo/bin parcial e cursor acima do ponto. A coleta integral de schema
foi iniciada antes dessa correção; uma regressão de GC posterior está em curso.

Coleta final corrigida: **61 aprovados, 1 ignorado/297,63s**,
`.worktrees/test-env/source-series-final-corrected.xml`, incluindo três resoluções
realmente distintas, aritmética nativa, integridade, leituras em transações
independentes, guardas finais e planos de execução naturais no PostgreSQL.
O ignorado é o EXPLAIN PG na variante SQLite; PostgreSQL passou. O ensaio de
GC temporal foi acrescentado depois dessa coleta e está no complemento de oito
casos acima; não somar os resultados como cenários independentes.
Regressão Root/PostgreSQL/reconstrução: **88 aprovados/528,09s**,
`.worktrees/test-env/source-series-root-rebuild-regression.xml`. Não aciona o
produtor completo nem substitui seus gates. Migração/GC integrais seguem vivos.

Coletas integrais encerradas: schema72/migração/GC25 **229 aprovados/1.166,22s**,
`.worktrees/test-env/source-series-schema72-gc25-full.xml`; esta coleta começou
antes da correção de tipagem do cursor. Regressão GC posterior à correção:
**164 aprovados/869,88s**, `.worktrees/test-env/source-series-gc25-typed-cursors-regression.xml`.
Checkpoint `e2749a5` publicado apenas na feature, sem promover rotas/VM/main.

### Telemetria numérica da conclusão — produtor privado v3

`console_completion_batch_stats` mantém, em controle de tamanho fixo, contagem
de decisões, amostras positivas de workers, soma inteira, pico e estatísticas
positivas da taxa agregada da lane. Não substitui essa taxa pela taxa por
objeto nem pela medição do gráfico. Páginas seguem `(started_at,id)`, com
NULL/zero/negativos da taxa excluídos como no SQL original; média/pico de workers
usam somente targets positivos. Entradas repetidas/fora de ordem, protocolos
futuros e valores incompatíveis não são convertidos em zeros.

O job privado sobe para protocolo 3, sem DDL adicional. Seus filhos numéricos
permanecem no protocolo 2 e mantêm índices/predicados. Jobs antigos não são
reinterpretados; cancelar v1/v2 conhecido libera a captura sem analisar summary
danificado. Futuros permanecem protegidos. A fase COMPLETION_TELEMETRY paga a
página congelada e persiste cursor/estatísticas juntos; a fronteira incompleta
agora é AUTOSCALE_CURVE. Continua BUILDING, sem DTO público parcial.

Depois de todas as dependências estrangeiras/filas/lacunas, o contexto é selado
atomicamente antes das séries. Só cópias congeladas são usadas dali em diante:
outra source pode capturar seu ponto, sem aguardar a materialização pesada da
primeira. Cancelar o contexto selado antigo não remove a captura da nova source.
Retomada de v3 privado que ainda mantinha captura faz a selagem em uma unidade
Root paga, nunca numa leitura. Perda de dependência após selagem não volta ao live.

Evidência inicial v3 **86 aprovados, 1 ignorado/552,43s**,
`.worktrees/test-env/source-completion-dispatch-stats-v3.xml`, antes da liberação
antecipada da captura. Complemento puro final **16 aprovados/7,24s**,
`.worktrees/test-env/source-completion-dispatch-stats-pure-final.xml`; comparação
SQL real com taxa/targets positivos e mutação posterior **2 aprovados/137,08s**,
`.worktrees/test-env/source-completion-dispatch-positive-real-root.xml`, também
anterior à selagem antecipada. Coleta conjunta com ciclo selado e duas sources
em andamento, sem tratar essas coletas sobrepostas como aprovação final global.

Próximos requisitos obrigatórios: curva completa (inclusive textos integrais
do ponto), contador de recuperação de leases com owner direto do evento,
construção/provas/frescor do documento completo, retenção e consumidores.
O contador legado usa `Event.source_id` direto; não usar `payload.s` inferido
da wave como substituto. Não preencher sua ausência com zero. A captura de
texto não pode buscar o texto operacional atual depois e chamá-lo de histórico
imutável; planejar versões/referências e leitura limitada, preservando NULL,
texto vazio e conteúdo integral. Sem nova infraestrutura/cloud automática.

Coleta conjunta final após selagem/liberação antecipada: **125 aprovados,
1 ignorado/595,78s**, `.worktrees/test-env/source-completion-dispatch-final-sealed-contexts.xml`.
Inclui estatísticas puras, pipeline, comparação com SQL real e contextos, com
duas sources em fases diferentes e cancelamento sem soltar captura alheia.
O ignorado continua sendo EXPLAIN PG na variante SQLite. Não é conclusão do
relatório/escopo global; a fronteira continua AUTOSCALE_CURVE.

### Textos históricos da conclusão — captura canônica, schema 73

`console_completion_texts` mantém quatro tabelas globais de insumo: controle de
rastreamento, epochs por batch, documentos canônicos e partes imutáveis. Somente
`host_capacity_reason` e `autoscale_reason` são conteúdo autorizado; não copiar
campos arbitrários, rotas, credenciais nem o restante do batch. NULL e string
vazia são distintos. Unicode e caudas longas são preservados integralmente,
serializados em JSON ASCII canônico com partes de até 8.192 caracteres, hash
de cada parte, encadeamento e assinatura do documento completo.

A instalação cria somente tabelas vazias, controle e triggers. Estes rotacionam
epochs em INSERT/DELETE e atribuições aos campos de texto/identidade; não fazem
cópia, parsing, comparação do corpo nem agregação. Uma atribuição sem mudança
de texto também invalida a revisão; atualizações só de progresso numérico não.
Reinstalação após lacuna rotaciona tracking, sem reabilitar trigger desativada
pelo operador ou substituir protocolo futuro.

A normalização é um writer explícito de **um batch**, admitido na barreira de
manutenção. Primeiro verifica identidade/revisão e tamanho UTF-8; somente após
admissão lê os dois Texts. Um lock compartilhado mantém essa linha estável
durante a transação, sem reservar objetos, alterar fila ou chamar cloud. Padrão
16 MiB de texto de entrada, com orçamento temporal; a serialização ASCII pode
ser maior que a entrada. Não interpretar esse limite como teto da informação
histórica: entrada maior retorna `ADMISSION_REQUIRED`, sem truncar. Um operador
pode admitir explicitamente recursos maiores até os limites físicos dos Texts.
Deadline/crash desfazem partes, documento e notificação juntos. Repetir uma
revisão concluída consulta apenas metadados.

Exemplo de administração **local, explícita e ainda não necessária na VM**:

```sh
PYTHONPATH=. python3 scripts/console-read-models.py normalize-completion-text \
  --batch-id 123 --max-text-bytes 16777216 --budget-seconds 20 --confirm
```

O comando não inicia um backfill global, não habilita leitor nem troca flags.
Exige um ID exato; não aceita projeto/source/`--all` como ampliação de escopo.
Após persistir o canônico, notifica a inbox estável de captura habilitada na
mesma transação. O Root continua sendo o único dono da ledger e dos contextos.
`status` expõe diagnóstico constante de preparação, sem contar documentos.

Na leitura de domínio do Root, números e protocolo/tracking/epoch são obtidos
no **mesmo SELECT**. Cada página faz uma única busca de metadados por chaves
compostas exatas e limite explícito (máximo 1.000 pontos), sem consulta por linha
nem busca de todas as revisões de um batch. A busca usa essa revisão exata,
não um head consultado mais
tarde: edição concorrente não mistura números antigos e texto novo. Referência
ausente permanece pendente. Contextos preservam o descritor do primeiro ponto,
inclusive ausência explícita; preparação posterior não reescreve o passado.
Descritores vinculam batch/source/wave, protocolo e hashes. Ler partes exige
autorização prévia do pai congelado; ID de artefato sozinho não autoriza acesso.
Leitura é por chave e tamanho limitado, com validação de checksum e de presença;
nunca carrega Text operacional nem dispara normalização.

Os artefatos sobrevivem à edição/exclusão do batch e à coleta de namespaces.
**Não há ainda coleta canônica por referências/retenção**, e o produtor da curva
e sua UX/leitor público ainda não estão completos. A normalização automática
admitida será integrada ao driver, não a um GET. A fronteira da conclusão segue
AUTOSCALE_CURVE; schema 73 não significa que o relatório ou F5 estão concluídos.

Validação desta unidade em andamento no PostgreSQL local, com variantes SQLite,
integração real do Root, captura concorrente, rollback, manutenção, paginação
imutável, planos de índice e migração. Sem VM/cloud/main.

Primeira coleta PostgreSQL/SQLite encerrada **25 aprovados/204,34s**,
`.worktrees/test-env/completion-texts-postgres-first.xml`, antes da expansão de
integridade/planos e do agrupamento de metadados por página. Não usar essa coleta
como prova da versão agrupada posterior nem somar casos sobrepostos.

Coletas encerradas desta unidade (sobrepostas, não somar):

- Integridade/planos antes do agrupamento: **53 aprovados, 1 ignorado/211,12s**,
  `.worktrees/test-env/completion-texts-final-contract-plans.xml`.
- Versão agrupada final: **55 aprovados, 1 ignorado/214,46s**,
  `.worktrees/test-env/completion-texts-batched-final-postgres.xml`. Inclui edição
  por outra transação PostgreSQL com o Root aberto, revisão exata por página,
  corpo completo, rollback, proteção de protocolos, leitura 1/10 e planos
  naturais de índice em histórico maior. Skip: EXPLAIN PG na variante SQLite.
- Migração/contextos/insumos/produtor, coleta iniciada antes do agrupamento:
  **167 aprovados/693,28s**,
  `.worktrees/test-env/completion-texts-schema73-context-regression.xml`.
- Root/insumos SQLite após agrupamento: **81 aprovados/23,51s**,
  `.worktrees/test-env/completion-texts-root-inputs-sqlite.xml`.
- Revisão final encontrou ID de advisory lock compartilhado com o comparador
  de relatórios. Separado para `818001662`, sem editar o comparador. Complemento
  final com manutenção, independência real de locks e migração73 nos dois bancos:
  **6 aprovados, 1 ignorado/25,62s**,
  `.worktrees/test-env/completion-texts-final-lock-schema73.xml`.
  Skip: advisory lock específico do PostgreSQL na variante SQLite.

Os resultados não são aceite de UX nem prova de prontidão global. Curva,
preparação automática admitida, contador de eventos com owner direto, retenção
e demais consumidores/gates do plano continuam pendentes, sem main/VM/cloud.

### Curva durável da conclusão — schema 74, produtor privado v4

`console_source_completion_curve` acrescenta duas tabelas derivadas por namespace
e contexto: jobs e pontos. O total vem da telemetria já dobrada no mesmo frame,
não de COUNT operacional. Páginas pagas seguem `(started_at,id)` no frame selado,
com checkpoints e pontos na mesma transação. A cada página, até as decisões não
selecionadas pagam orçamento. Não há OFFSET crescente nem cálculo iniciado por
requisição/startup. Outro source pode capturar enquanto esta curva materializa;
cancelar a antiga não libera o slot da nova.

Preserva o algoritmo legado: até 120 decisões, todas; acima disso,
stride `ceil(N/120)`, posições cronológicas e possível ponto final adicional.
O ponto final só é adicionado se a tupla de valores **originais** diferir da
última amostra. ID, wave e valores já arredondados não substituem a comparação.
NULL versus zero, NULL versus texto vazio e caudas diferentes dos textos
continuam distintos; `-0.0` e `0.0` continuam iguais numericamente. A identidade
dos dois textos completos usa a assinatura do JSON canônico imutável; os corpos
completos continuam preservados, não somente hashes/prévias.

Pontos guardam somente o pacote escalar e o descritor de texto, ambos limitados
e com checksum. O produtor verifica as referências canônicas das amostras e do
terminal, inclusive quando o terminal é suprimido por igualdade; ausência ou
protocolo futuro não vira NULL inventado. Texto não selecionado não é carregado
para materializar a curva. Preparação posterior não corrige um contexto antigo
sem referência: abortar trabalho privado conhecido e criar um novo ponto é o
caminho explícito, sem esperar a inbox global esvaziar.

`result` é privado e lê no máximo 122 linhas para validar até 121 pontos,
suas posições/ordem/checksums, os pacotes congelados por chaves e as referências
canônicas em lote. Campos de exibição mantêm os defaults e arredondamentos
legados (`host_capacity_factor=0` é exibido como 1). Os textos são descritores,
não strings arbitrariamente grandes embutidas no JSON. `text_part` valida um
ponto e seu pai congelado antes de ler até 8.192 caracteres do artefato exato.
O chamador ainda deve autorizar o pai/contexto: esses helpers não são uma rota
HTTP nem autorização por ID adivinhado. Nenhum dos leitores prepara/repara
dados nem consulta histórico operacional. Perda de ponto ou parte é erro
explícito, não fallback atual.

O pai sobe para protocolo 4, mantendo os filhos numéricos v2 e a série v1.
Trabalhos privados v1/v2/v3 não são reinterpretados; cancelamento conhecido
continua possível sem analisar summary inválido, e futuros permanecem protegidos.
Depois da curva, a fronteira é **COMPLETION_DOCUMENT**, ainda BUILDING. Não há
DTO final, promoção ou família pública nova; a rota legada de estatística final
da source e sua UX ainda não foram migradas por esta unidade.

Migração74 cria só as duas tabelas vazias. GC26 acrescenta seus nomes e traduz
somente posições GC25 conhecidas em andamento; DONE/futuro/corrompido fica
preservado. Os textos canônicos globais não entram na coleta de namespace.
Isso não encerra retenção por contexto/artefato nem coleta canônica por referências.

Evidência inicial: fixture com wave divergente foi recusada corretamente
(**1 aprovado, 2 falhas/7,25s**, `.worktrees/test-env/completion-curve-sqlite-first.xml`);
fixture corrigida sem afrouxar o vínculo. Contrato inicial SQLite **64 aprovados,
1 ignorado/91,37s**, `.worktrees/test-env/completion-curve-sqlite-contract.xml`,
incluindo produtor, antes dos novos checks de referências congeladas/canônicas.
Primeira coleta nos dois bancos, incluindo normalização admitida/Root/SQL nativo:
**58 aprovados/420,34s**, `.worktrees/test-env/completion-curve-postgres-first.xml`,
também anterior aos checks finais e novos casos de isolamento/planos/GC.
Complemento da troca de fase, após os checks finais: **2 aprovados/8,52s**,
`.worktrees/test-env/completion-curve-parent-atomic-phase.xml`. Não somar coletas
sobrepostas. Validações finais e regressões ainda em acompanhamento.

Pendências preservadas: contador de recuperação com owner direto do Event,
estimativas/fecho e publicação do documento completo, driver/preparação automática
admitida, leitor/UX da curva com acesso integral aos textos, frescor/retenção e
os demais consumidores/gates globais. Sem VM, cloud ou publicação na main.

Coletas finais da curva, sem somar sobreposições:

- **73 aprovados, 1 ignorado/459,61s**,
  `.worktrees/test-env/completion-curve-final-frozen-plans-gc.xml`: contrato
  final, pacotes congelados/referências canônicas, amostragem nativa, Source
  estrangeira não preparada, wave NULL, tempos fora da ordem de ID/empatados,
  retomada, corrupção, consulta 1/10, plano natural PG e GC das tabelas preenchidas
  com cursor JSON, vizinho e canônicos preservados. Skip: EXPLAIN PG no SQLite.
  A falha de troca de fase pai/última página foi acrescentada após essa coleta
  e está no complemento de dois casos acima.
- **81 aprovados, 1 ignorado/449,58s**,
  `.worktrees/test-env/completion-curve-parent-v4-root-regression.xml`:
  regressão do pai v4, pipeline e Root/SQL real, mais captura canônica real.
  Skip: EXPLAIN PG no SQLite.
- Migração/GC integrais iniciais: **228 aprovados, 2 falhas/966,97s**,
  `.worktrees/test-env/completion-curve-schema74-gc26-regression.xml`. A fixture
  que simula v37 chamava a cadeia apenas até a transição GC24→25; o guard GC26
  corretamente recusou seu cursor antigo. A migração74 de produção já chama
  GC25→26. A fixture foi completada, **sem relaxar o guard nem alterar código
  de produção**. Reteste **7 aprovados/26,65s**,
  `.worktrees/test-env/completion-curve-gc26-chain-corrected-tail.xml`: dois casos
  corrigidos, três casos finais não executados e dois de migração74 repetidos.
  Não apresentar a primeira coleta como verde integral.
- Comparação SQL/normalizador/Root final, com advisory key isolada por schema de
  teste e confirmação de NORMALIZED em cada batch selecionado: **2 aprovados /
  123,78s**, `.worktrees/test-env/completion-curve-real-root-isolated-final.xml`.
  Isolamento evita disputa artificial de chave global entre suítes do mesmo DB;
  não altera o lock de produção. Valores continuam iguais ao SQL nativo mesmo
  após edição/normalização posterior à captura.

A curva é uma construção privada validada, não aceite visual nem conclusão do
documento/família pública. Próxima dependência: recuperação de leases por owner
direto e congelado do Event, sem inferir source da wave nem preencher ausência
de cobertura com zero.

### Recuperações com owner direto — schema 75, produtor privado v5

`console_completion_events` acrescenta índice esparso, contador positivo por
source e controle de replay por namespace. O pacote pequeno captura `kind` e
`source_id` **originais**, no mesmo SELECT dos demais campos do Event e antes
de preencher `payload.s` pela wave. `source_id=NULL` é evidência válida de que
o evento não pertence diretamente a nenhuma source. Não substituir por `s`
inferido, nem copiar mensagem/configuração/credencial para este índice.

Só `CONTINUOUS_TRANSFER_LEASES_RECOVERED` contribui; não há janela de 24h/15min.
Contagem segue a evidência retida, como o SQL legado: troca de kind/owner e
exclusão compensam o valor. Repetição não duplica, e owner NULL não conta para
a source da wave. Atualização de índice, contador e recibos pertence ao flush
Root atômico. O índice guarda apenas recuperações e entradas incompatíveis,
com busca parcial de incompatibilidade e busca por source. Contadores vazios
são removidos; zero só é válido com cobertura e ausência de eventos indexados
daquela source. Contador ausente com índice presente é indisponível, não zero.

Instalação/migração não contam eventos, não criam intenção nem iniciam replay.
Na ativação explícita de namespace realmente vazio, `prepare_empty` certifica
esse ponto vazio, bloqueado para leitura até a baseline. Namespace existente
exige comando local explícito, **não executar automaticamente na VM**:

```sh
PYTHONPATH=. python3 scripts/console-read-models.py prepare-completion-events --confirm
```

O comando admite manutenção, recusa reconstrução concorrente e fixa um teto de
IDs da ledger aplicada. Root paga páginas por PK, enfileira os IDs exatos e
aguarda seus recibos (inclusive exclusão), não o esvaziamento da inbox. Mudança
posterior até do mesmo ID não reabre cobertura já concluída. Inserções novas,
inclusive abaixo do cursor, são mantidas normalmente pelo flush. Nenhum leitor
inicia/repara essa preparação. Um orçamento de uma entidade tem turno reservado
`version % 512 == 256`, sem gastar simultaneamente a unidade na inbox ocupada.

Dados auxiliares futuros/corrompidos são preservados. Protocolo/contador inválido
que impede delta seguro coloca este modelo auxiliar em quarentena do namespace,
sem busy loop e sem bloquear aplicação de outras famílias no Root. Não há reset
silencioso de contador; revisão/reconstrução explícita é necessária. Pacotes
inválidos conhecidos deixam índice incompatível e podem ser substituídos pela
aplicação normal de metadados válidos. Diagnóstico e leituras são limitados,
sem COUNT/SUM/histórico operacional.

O pai sobe para v5, sem reinterpretar v4 nem trabalhos antigos; cancelamento
privado conhecido continua possível. `lease_recovery_events` é lido **antes de
abrir o contexto**, com cobertura comprovada, e persistido no summary na mesma
transação Root do ponto escalar/geométrico. Novos eventos posteriores não mudam
esse valor. A fronteira continua COMPLETION_DOCUMENT/BUILDING, sem documento
final/família pública promovida. GC27 cobre as três tabelas e traduz somente
GC26 ativo conhecido. Textos canônicos e domínio permanecem fora dessa coleta.

Evidência inicial SQLite **56 aprovados, 1 ignorado/37,61s**,
`.worktrees/test-env/completion-events-sqlite-first.xml` (inclui pai, antes dos
casos adicionais e do guard de contador ausente). Primeira coleta conjunta
**36 aprovados, 2 falhas/276,83s**, `.worktrees/test-env/completion-events-postgres-first.xml`:
fixture de upgrade chamava `begin` sem orçamento Root admitido. A fixture foi
corrigida, sem afrouxar a barreira. Contrato corrigido SQLite **24 aprovados /
33,49s**, `.worktrees/test-env/completion-events-corrected-sqlite.xml`, anterior
à ampliação do guard de contador ausente/índice por source. Rodadas finais,
migração/GC e regressão do pai/reconstrução ainda em execução; não somar casos.

Progresso periódico registrado em 04/12/2026, 18:38 BRT: aproximadamente **80%**
do escopo integral, estimativa ampla de **18–32 horas técnicas mais homologação**.
Referência da tarefa: 177.755s; próximo resumo após 183.155s de trabalho acumulado.
Não é prontidão de atualização nem revisão de escopo. Sem main/VM/cloud.

Ampliação do contrato: **43 aprovados, 1 ignorado/258,53s**,
`.worktrees/test-env/completion-events-corrected-contract-plans.xml`, antes do
guard de contador ausente/índice por source. Depois desse guard, **52 aprovados,
1 falha, 1 ignorado/213,66s**, `.worktrees/test-env/completion-events-final-source-presence-plans.xml`:
o plano PG preferiu Seq Scan na busca sem ordenação `LIMIT 1` quando outro
namespace tinha muitas linhas incompatíveis. Diagnóstico isolado confirmou a
falha (**1 falha, 1 ignorado/3,40s**, `.worktrees/test-env/completion-events-plan-diagnostic.xml`).
Corrigida a busca de incompatibilidade para seek ordenado e constantes literais
de protocolo/zero, sem forçar índice. Diagnóstico corrigido **1 aprovado,
1 ignorado/2,63s**, `.worktrees/test-env/completion-events-ordered-plan-diagnostic.xml`.
Nova rodada inclui o plano preparado genérico; migração/GC e pai/reconstrução
ainda em andamento. Os ignorados são EXPLAIN específico PG no SQLite. Não
somar coletas nem tratar os resultados anteriores como validação dessa correção.

Validação terminal do checkpoint schema75/GC27/pai v5:

- Contrato final, Root, plano natural/preparado genérico, CLI e GC preenchido:
  **57 aprovados, 1 ignorado/270,37s**,
  `.worktrees/test-env/completion-events-final-ordered-generic-gc.xml`.
- Migrações e limpeza integrais: **235 aprovados/990,12s**,
  `.worktrees/test-env/completion-events-schema75-gc27-full.xml`.
- Pai v5, Root, curva e reconstrução: **191 aprovados, 2 ignorados/874,00s**,
  `.worktrees/test-env/completion-events-parent-v5-rebuild-regression.xml`.

Ignorados são verificações EXPLAIN exclusivas do PostgreSQL na variante SQLite.
Resultados são dos relatórios terminais, não apenas progresso de processo.
Não somar com rodadas anteriores sobrepostas. Próximo passo: documento completo
e suas provas/publicação; este checkpoint não ativa leitores nem encerra F4/F5.

### Documento privado completo de conclusão — schema 76

O último passo pago do produtor monta `console_source_completion_documents`
e confirma seu estado DONE na mesma transação/savepoint. A migração acrescenta
somente essa tabela vazia e traduz GC27 conhecido ativo para GC28. Não inicia
produtores, não enumera sources e não altera flags. Contexto selado e textos
canônicos permanecem independentes da presença posterior dos registros vivos.

O documento conserva todas as seções escalares do relatório legado:
estimativa/base histórica, transferência/uso do link/overhead, restore,
ociosidade por causa, fechamento/integridade/validação de destino, autoscaling,
telemetria de retries/leases/payload repetido e contagem de janelas/waves.
Arredondamentos/truncamentos são finais. `null` seleciona a configuração
congelada; limite zero continua sem teto e usa somente o modelo de planejamento
1100Mbps na ausência de previsão explícita. Uma estimativa persistida zero não
é substituída pelo modelo. Contadores/bytes são inteiros antes da apresentação.

O gate é o da rota completion-statistics: DISCOVERED, inventário atual não
vazio e todos VERIFIED ou todos TRANSFERRED/VERIFIED e OCI_ACCEPTED. Validação
de destino VALID, sozinha, não satisfaz esse gate, embora o resumo geral tenha
esse outro contrato. Incompleto e concluído sem waves conservam as razões
legadas de indisponibilidade, sem preencher números inexistentes com zero.

A curva conserva até121 referências de textos integrais, não prévias. O
documento privado ainda **não é o contrato HTTP**: faltam publicação/provas e
UX/rota de texto, para apresentar todos os campos e caudas completas sem
corpos ilimitados por GET. Seu teto deriva dos limites de entrada e de121
cápsulas da curva mais16KiB escalares (1.312.000 caracteres); comporta a base
de estimativa inteira aceita, inclusive o pior escape JSON, e descritores
limitados. Os textos históricos não são cortados por esse teto.

A leitura privada é somente leitura: duas chaves escalares congeladas, curva
e série com limites constantes e checksums. Verifica identidade Root/source,
versão/data do ponto, corpo e vínculo aos insumos selados. O checksum também
vincula as datas/identidade, impedindo redatar isoladamente computed_at; ainda
não substitui assinatura/frescor da futura publicação HTTP. Não consulta
objects/backlog/eventos originais, não inicia/repara trabalho nem usa dados
atuais para substituir insumo ausente/futuro. Partes de texto exigem primeiro
um documento legível/autorizado. Namespace aposentado coleta o documento por
PK/cursor JSON; não apaga canônicos ou evidência operacional.

Primeira coleta SQLite **62 aprovados, 2 falhas, 52 ignorados/90,72s**,
`.worktrees/test-env/completion-document-sqlite-first.xml`. As falhas eram da
fixture: Float zero não normalizado e alteração de escopo por UPDATE sem linha
inicial. Corrigidas as fixtures, sem relaxar guards de entrada/autorização.
Diagnóstico isolado anterior à correção: **5 aprovados, 2 falhas/3,20s**.
Coletas PostgreSQL/Root/SQL nativo/migração/GC em andamento, sem prontidão de
atualização nem publicação em main/VM. Retenção por artefato, driver, frescor,
publicação e leitores de toda a ferramenta continuam no escopo pendente.

Resultados terminais do documento, sem somar rodadas sobrepostas:

- Contrato conjunto inicial/curva/Root/SQL nativo: **117 aprovados,
  1 ignorado/562,42s**, `.worktrees/test-env/completion-document-contract-first.xml`.
  Anterior aos últimos guards de cabeçalho/versão e ampliação do limite.
- SQLite com comparação integral nativa: **33 aprovados, 21 ignorados/36,07s**,
  `.worktrees/test-env/completion-document-final-sqlite.xml`. Variantes PG foram
  ignoradas nessa execução sem URL de PG; não é prova de PG nem do último guard.
- Cabeçalho/checksum, contrato/SQL nativo, plano natural e migração76 selecionada:
  **60 aprovados, 1 ignorado, 66 desmarcados/238,09s**,
  `.worktrees/test-env/completion-document-final-point-metadata-plans.xml`.
- Complemento admissão/atomicidade/versão Root/plano/limite: **11 aprovados,
  1 ignorado, 42 desmarcados/40,76s**,
  `.worktrees/test-env/completion-document-final-root-version-guards.xml`.
- Limite derivado, base com65.000 emojis, guard Root e migração76 após o último
  ajuste: **6 aprovados, 121 desmarcados/40,31s**,
  `.worktrees/test-env/completion-document-bound-derived-final.xml`.

Nos conjuntos com PG configurado, o skip é EXPLAIN PG na variante SQLite.
Regressão integral de migração/GC continua em execução. Publicação HTTP/frescor,
driver admitido, UX/textos e retenção ainda não estão concluídos por essas provas.

Regressão integral schema76/GC28 encerrada: **237 aprovados/1060,78s**,
`.worktrees/test-env/completion-document-schema76-gc28-full.xml`. Inclui a
cadeia histórica, retomada e isolamento da limpeza. O ajuste final do teto
derivado e seu DDL foram verificados também no complemento de6 casos acima.
Checkpoint apto a publicação somente na feature; não é prontidão de atualização
nem aceite F5, nem autorização para mudar main/VM/cloud.

### Trabalhos de conclusão no Root — schema 77, GC29 (em validação)

`console_source_completion_driver` mantém um pedido explícito por source. Ele
não inscreve todo o inventário automaticamente nem habilita a rota HTTP. CLI
administrativa, **apenas em ambiente/janela autorizados**, com ID ilustrativo:

```sh
PYTHONPATH=. python3 scripts/console-read-models.py build-source-completion --source-id 1 --confirm
PYTHONPATH=. python3 scripts/console-read-models.py source-completion-status --source-id 1
PYTHONPATH=. python3 scripts/console-read-models.py cancel-source-completion --source-id 1 --confirm
```

O primeiro comando apenas enfileira. Exige cobertura global já preparada de
baseline/geometria/pertencimento/fila/eventos e passa pela manutenção/lock Root.
Não amplia o cohort. O tick/controller existente paga cada página, incluindo
EOF/transições. Uma unidade reservada `%1024=512` garante progresso mesmo com
orçamento1 e inbox ocupada; todos os consumidores dividem o mesmo limite. Fila
vazia/futura não carrega o catálogo de sources nem inicia trabalho. Status lê
somente metadados limitados, não corpo de relatório/textos ou histórico.

Fluxo durável: QUEUED → BUILDING → TEXT_SCAN. A preparação escolhe os mesmos
índices do stride da curva e também o terminal usado na comparação, até121
decisões; não normaliza todo o histórico. Para cada texto faltante, paga uma
unidade TEXT_NORMALIZE com limite padrão16MiB de UTF-8 original e o tempo
restante do Root. O limite pode ser admitido explicitamente por
`build-source-completion --source-id 1 --max-text-bytes 16777216 --confirm`;
não equivale a ignorar orçamento/locks/limite físico. Compartilha a chave de
serialização com o normalizador administrativo. Corpo só é lido após tamanho
e owner conferidos; remoção/mudança de owner não normaliza a outra source.

Canônico, refresh de metadados, recibo e cursor são atômicos. TEXT_RECEIPTS
aguarda os IDs selecionados, não o esvaziamento da inbox. Watermarks por ID
usam a ordem de commits do Root (writer único), não MAX de IDs operacionais.
O normalizador grava `after_version=V+1`; só aplicação posterior do mesmo ID
com versão maior confirma o recibo. Uma época posterior ainda sem texto é
recibo válido de aplicação, não motivo para espera infinita: o ponto velho é
abortado e um novo ponto é capturado/preparado. Esse protocolo não injeta um
canônico criado depois no contexto antigo. Ausência de recibo não vira sucesso.

Após DONE, o job conserva `last_generation`, sem chamar isso de publicação
HTTP atual. Um novo pedido preserva o ponto anterior enquanto prepara outro.
Insumos/orçamento indisponíveis têm retry30s e bloqueio após3 falhas; admissão
de texto insuficiente bloqueia imediatamente. Se ainda retém captura, uma
unidade RELEASING valida identidade/protocolo, aborta só esse ponto privado e
libera seus heads antes do bloqueio. Pontos futuros não são abortados por código
antigo. Cancelamento explícito também pode liberar controles conhecidos com
JSON danificado, sem alterar tasks/waves/backlog, pausas, AWS ou OCI. Novo pedido
após correção retoma checkpoint selado ou captura outro após um aborto seguro.

Migração77 cria somente jobs/recibos vazios e traduz GC28 ativo conhecido para
GC29. Root marca aplicação de metadados apenas em IDs já solicitados; não cria
recibos de todo o histórico. Protocolos/namespaces futuros são preservados.
Jobs conhecidos danificados entram em quarentena sem busy loop; erros auxiliares
conhecidos não desfazem outra entidade aplicada na mesma transação Root.

Não executar esse piloto grande na VM agora. **Permanecem pendentes**:
enrollment/invalidação relevante (incluindo dependências estrangeiras), heads
assinados/frescor/comparação e migração do HTTP/UX, séries24–360 para sources
ativas, clone de intenção no rebuild e retenção por geração/artefato. Contextos
velhos desta etapa privada só têm GC de namespace; retenção individual precisa
ser concluída antes do rollout amplo. Nenhum consumidor público foi promovido.

Evidências iniciais: SQLite2 falhas/1 skip/35,33s em
`.worktrees/test-env/source-completion-driver-first-sqlite.xml`; a montagem
de dicionário sobre CursorResult precisava `.all()` (correção de código).
Diagnóstico isolado confirmou1 falha/16,83s. Contrato seguinte10 aprovados/
2 falhas/483,18s: fixture esperava MAINTENANCE_HELD, mas o contrato existente
correto retorna PAUSED. Corrigida a fixture, sem alterar a barreira. Rodada
SQLite intermediária16 aprovados/1 falha/11 skips/140,34s carregou essa fixture
antes da correção, não constitui verde final.

Schema/GC inicial interrompido deliberadamente após a inclusão dos recibos:
101 aprovados/648,47s, `.worktrees/test-env/source-completion-driver-schema77-gc29-full.xml`;
não é regressão integral da versão final. Nova coleta final em andamento.
Complemento de isolamento de falha, recibo futuro e CLI:5 aprovados/169,95s,
`.worktrees/test-env/source-completion-driver-isolation-future-cli-final.xml`.
Plano inicial com10mil trabalhos futuros:1 aprovado/1 skip/64,53s,
`.worktrees/test-env/source-completion-driver-final-seek-plan.xml`, anterior à
seleção RELEASING. Coletas finais cobrem também essa transição; não somar rodadas.

Resumo periódico na referência183.214s de trabalho acumulado: aproximadamente
**81%**, **16–30 horas técnicas mais homologação**, estimativa ampla. Próximo
resumo após188.614s. Não autoriza main/VM nem representa prontidão do plano.

Coletas terminais adicionais, sem somar conjuntos sobrepostos:

- Fluxo Root/recibos/época posterior, antes da liberação RELEASING e últimos
  guards: **28 aprovados/969,09s**,
  `.worktrees/test-env/source-completion-driver-watermarks-final.xml`.
- Schema77/GC29 final com as duas tabelas: **239 aprovados/1019,01s**,
  `.worktrees/test-env/source-completion-driver-schema77-gc29-watermarks-final.xml`.
- Fila vazia não carrega cohort nem cria trabalho: **1 aprovado/1,99s**,
  `.worktrees/test-env/source-completion-driver-empty-queue-final.xml`.

Contrato final com liberação/cancelamento/plano e regressão do Root ainda em
execução. Sem publicação desta etapa e sem alterações de main/VM/cloud.

Regressão final do Root existente e complemento de liberação/plano, já com
seleção RELEASING e fila vazia otimizada: **52 aprovados, 1 ignorado,
33 desmarcados/431,21s**,
`.worktrees/test-env/source-completion-driver-root-regression-release-plan.xml`.
Skip é EXPLAIN PG na variante SQLite. A suíte ampliada completa do driver
continua em execução; não substituir seu resultado por esse recorte.

Terminal posterior da suíte ampliada do driver: **36 aprovados, 1 ignorado /
1445,12s**, `.worktrees/test-env/source-completion-driver-final-release-watermarks-plan.xml`.
Inclui as variantes SQLite/PostgreSQL e RELEASING/planos finais. O teste de fila
vazia adicionado após a coleta tem resultado separado acima; não somar suítes.
Código no checkpoint `aa4a581`, apenas na feature. A retenção por geração será
integrada antes da inscrição/publicação ampla; HTTP/UX e F5 não estão concluídos.

### Retenção individual de pontos de conclusão (schema78/GC30 da feature)

O driver registra aposentadoria ao cancelar um ponto não publicado, reiniciar
após preparação de textos ou substituir seu último documento completo. A
intenção e a mudança de ponteiro são atômicas. Após1h, o Root limpa uma página
de uma lista fixa de17 tabelas por unidade, com cursor PK tipado (inclusive
timestamps compostos). Não são limpos objetos, tarefas, filas operacionais,
singleton heads, reverse links LIVE ou textos canônicos. O catálogo de pontos
aposentados é removido ao terminar, não cresce como um histórico de GC.

Cada unidade revalida identidade Root/source e os ponteiros protegido/ativo/
último completo, inclusive depois de já ter removido uma página. Cabeçalhos
conhecidos ficam até os filhos terminarem; sua própria remoção é paga. Futuro é
preservado. Controle inválido/protegido entra em quarentena; orçamento/DB têm
retry30s e bloqueio após3 falhas. Uma falha pós-delete desfaz também o cursor e
a página; o restante da unidade Root não é desfeito por um erro auxiliar conhecido.
Status mostra até10 pontos, sem ler documentos nem iniciar produção/limpeza.

Validações anteriores aos últimos guards: contrato30 aprovados/28,00s; DDL5
aprovados/37,95s; Root7 aprovados/434,41s; migrações/GC completos241 aprovados/
1529,43s, em `.worktrees/test-env/source-retention-{first,schema78-first,root-first,
schema78-gc30-full}.xml`. Guards finais de orçamento/plano:36 aprovados,2 skips/
33,26s, `.worktrees/test-env/source-retention-final-budget-plans.xml`. Complemento
Root/DDL final em execução. Não somar conjuntos sobrepostos nem chamar isso de
aceite dos leitores públicos. TTL/pins de futuros acessos por partes precisam
respeitar a carência; a publicação pública ainda não foi habilitada.

O hotfix isolado de autenticação AWS `18ef5b6` (ainda sem autorização de main)
reserva schema20. Se for adotado, a integração desta feature deve preservar o
histórico da main e compatibilizar/renumerar suas revisões antes de promoção.

Terminal integrado:45 aprovados,2 ignorados/553,08s,
`.worktrees/test-env/source-retention-final-root-budget-ddl.xml`. Complemento
administrativo/CLI:47 aprovados,2 ignorados/38,65s,
`.worktrees/test-env/source-retention-final-admin-cli.xml`. Não somar os conjuntos.
Os últimos guards de metadados da retomada estão em complemento separado.

Depois de corrigir uma falha transitória, e somente em ambiente autorizado,
o administrador pode reenfileirar **um** checkpoint conhecido bloqueado. Exemplo
ilustrativo (substituir IDs pelo status real; não executar automaticamente):

```sh
PYTHONPATH=. python3 scripts/console-read-models.py retry-source-completion-retention --source-id 1 --point-generation aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa --confirm
```

A CLI apenas muda o estado para WORKING e limpa o contador de falhas; preserva
cursor/carência, heads, políticas e dados. Recusa ponto ativo/último completo,
manutenção, namespace/contrato futuro, cursor danificado ou source divergente.
O Root paga a continuação posteriormente. Não é um comando de DELETE nem uma
forma de forçar a liberação de proteção.

Complemento final dos guards atuais/compatibilidade CLI:20 aprovados,1 ignorado,
68 desmarcados/9,20s, `.worktrees/test-env/source-retention-cli-current-guards.xml`.
Etapa local de retenção concluída, não a entrega integral: inscrição/invalidação
por source, publicação/comparação, HTTP/UX, séries ativas e F5 permanecem abertos.

### Inscrição explícita e invalidação aplicada por source — schema79/GC31

Somente em ambiente autorizado e depois da preparação da cobertura global,
o administrador pode manter uma source inscrita no produtor privado. Exemplo
ilustrativo, sem execução automática na VM:

```sh
PYTHONPATH=. python3 scripts/console-read-models.py watch-source-completion --source-id 1 --confirm
PYTHONPATH=. python3 scripts/console-read-models.py source-completion-status --source-id 1
PYTHONPATH=. python3 scripts/console-read-models.py unwatch-source-completion --source-id 1 --confirm
```

`watch` apenas persiste intenção e admissão máxima de textos (opcional
`--max-text-bytes`, mesma semântica do pedido manual). Passa pela manutenção,
Root lock e cobertura, sem selecionar inventário nem alterar flags. `unwatch`
impede futuros pedidos automáticos; não cancela uma captura já admitida, não
apaga o último completo nem desfaz pausas de negócio. Cancelamento explícito
do job coloca a inscrição em bloqueio administrativo; um heartbeat não a retoma.
Reinscrição após corrigir a causa é explícita. Não existe inscrição por GET,
startup, criação de tabela ou leitura de status. O modo manual continua válido.
Se o próprio job do driver já estiver BLOCKED, reinscrever não contorna seu
bloqueio: após corrigir a causa, use também o pedido administrativo explícito
`build-source-completion` com a admissão de texto apropriada. O checkpoint é
preservado e só o Root o retoma; não se desbloqueia job por evento automático.

O estado `WAITING` significa que os contadores correntes aplicados ainda não
satisfazem o mesmo predicado da estatística final: status DISCOVERED, inventário
corrente não vazio e todos verificados, ou todos transferidos/verificados com
aceitação OCI de todos. Não usa somente validação do destino como atalho. Uma
leitura pequena e limitada dos cells da source faz essa checagem. Enquanto
incompleta, não repete o histórico a cada evento/heartbeat. Alterações relevantes
a deixam `DIRTY`; ao completar, uma unidade paga enfileira o job. O estado é
revalidado antes de começar um job automático já enfileirado. Pedidos manuais
de parciais continuam privados e não substituem o último completo da inscrição.

Durante `BUILDING`, alterações atualizam uma revisão desejada coalescida, sem
enfileirar vários históricos. O começo do novo ponto vincula essa revisão num
marcador por geração. Ao concluir, o job só marca `CURRENT` se o documento
congelado está disponível e nenhuma revisão relevante posterior está pendente.
`CURRENT` nesta etapa é estado privado, **não é promoção HTTP nem certificado
público**. A versão global Root não é confundida com revisão local dos insumos.

A invalidação acompanha a aplicação de inserts/updates/deletes no Root e usa
somente inputs tipados da conclusão, owners antes/depois e referências canônicas
das decisões. Heartbeats/aliases, eventos não relacionados e medições não
positivas não invalidam. Novos objetos estrangeiros vinculados às waves e novos
segmentos vinculados às filas também acordam o owner aplicado, antes de qualquer
snapshot anterior poder conhecer esses IDs. Não interpreta originais atuais
para adivinhar o que foi congelado.

Lookup efetivo de dependência durante CAPTURING registra interesse reverso
`(tenant,ponto,kind,id)`, inclusive quando o ID era ausente. Before-images
capturadas incidentalmente não registram interesses de outras sources. No
registro tardio compara o primeiro input congelado com o input aplicado atual:
se mudou antes do registro, a inscrição fica suja mesmo sem interesse anterior.
Lookup SEALED é somente leitura. Marcadores/dependências futuros não são
reparados; envelope reverso desconhecido provoca invalidação paginada conservadora.

Fanout por página tem limite compartilhado1000, não1000 por entidade. Overflow
ou mudança de configuração global inicia uma rodada paginada sobre inscrições
existentes, com ceiling/cursor estáveis e versão pendente coalescida. Novas
alterações não zeram o cursor em curso; depois do EOF uma nova rodada começa se
necessário. Status inclui pendência/incompatibilidade dessa rodada, para que o
futuro publicador não certifique ponto antigo durante a propagação. As unidades
compartilham orçamento/manutenção/fairness com driver e GC; falhas conhecidas têm
backoff30s e quarentena após3 tentativas. Cursores e invalidações são atômicos.

A migração79 instala3 tabelas vazias, sem enrollment, domínio, backfill ou flags.
GC31 acrescenta esses derivados ao namespace. Retenção individual contrato2
acrescenta dependências depois dos17 estágios anteriores, sem reinterpretar seus
cursores, e protege também o último completo inscrito. Essa referência só é
aposentada quando substituída por outro completo; uma saída manual parcial não
a torna elegível a GC. Textos canônicos continuam com sua política separada.
Só contratos conhecidos são traduzidos; versões futuras não são alteradas.
Não houve autorização de VM/main nem resolução do conflito futuro de schema20
com o hotfix AWS separado.

Evidências iniciais e não sobrepostas de escopo: contrato nativo44 aprovados/
14,62s (`source-watch-native-first.xml`), nova migração/guards10 aprovados/
44,60s (`source-watch-new-migration-diagnostic.xml`) e Root inicial9 aprovados/
37 desmarcados/453,37s (`source-watch-root-first.xml`), em
`.worktrees/test-env/`. São anteriores aos últimos guards e à proteção adicional
de parciais manuais; não somar suítes sobrepostas. Rodadas finais estão em
execução. A primeira rodada SQLite teve26 aprovados/1 falha/17 skips por fixture
com coluna de manutenção inexistente; corrigida sem relaxar a barreira. Outra
asserção SQL não reconhecia singleton por PK tenant (4 aprovados/2 falhas no
diagnóstico), corrigida mantendo proibição de histórico/catálogo sem limites.

Permanecem abertos publicação assinada/comparação/frescor HTTP e UX, tokens de
texto com TTL/pins, clone de inscrição ao reconstruir geração, séries ativas
24–360, consumidores restantes e F5. Esta etapa não torna a atualização pronta.
Resumo periódico188.614s: aproximadamente82%,16–28 horas técnicas mais
homologação; próximo194.014s. CSV/PAR consumidor permanece não iniciado.

Complementos terminais: contrato/retenção108 aprovados/3 skips/42,35s
(`source-watch-final-shared-fanout-protection.xml`), guards/CLI154 aprovados/
3 skips/47,25s (`source-watch-final-guards-cli-retention.xml`), Root6 aprovados/
351,40s (`source-watch-root-final.xml`) e contextos existentes40 aprovados/
174,49s (`source-watch-existing-context-regression.xml`). Não somar sobreposições.

Resultado indisponível estável, como source verificada sem waves, agora espera
mudança relevante em vez de reconstruir indefinidamente o mesmo histórico.
Alteração posterior à captura continua pendente e não é perdida. Complementos
mais recentes: contrato67 aprovados/1 skip/16,75s
(`source-watch-unavailable-contract-final.xml`); Root real sem busy loop e com
parcial manual4 aprovados/4 desmarcados/259,14s
(`source-watch-unavailable-no-spin-root.xml`). Cancelar mesmo antes de criar o
job bloqueia a inscrição pendente; complemento8 aprovados/58 desmarcados/3,56s
(`source-watch-last-cancel-guards.xml`). Skips são recortes específicos de backend.

Migração/GC inicial:157 aprovados/17 falhas/2 skips/2 desmarcados/503,14s
(`source-watch-schema79-gc31-first.xml`), por fixtures/asserções anteriores às
novas tabelas e ao novo deslocamento do tail. Corrigidas sem alterar checksums
históricos ou relaxar o guard de futuro. Regressão integral nova está ativa
(`source-watch-schema79-gc31-full.xml`) e carregou uma expectativa antiga do
allowlist de teste; esse caso foi corrigido e passou isoladamente1/2,50s
(`source-watch-gc-allowlist-final.xml`). Não apresentar esse recorte como verde
integral da execução ainda em andamento. Artefatos em `.worktrees/test-env/`.

### Pai HTTP assinado da conclusão e série final do mesmo ponto

`console_source_completion_publication` recebe o resultado privado já validado
pelo Root e publica um envelope em `console_read_snapshots`, scope
`ui/source-completion`. Não acrescenta DDL ou migração à revisão79. Estatística,
curva e série final180 vêm do mesmo contexto selado. O MAC vincula o corpo
inteiro (incluindo série), tenant/geração Root/source/ponto, revisão local de
insumos, versão de publicação, datas, checksum do documento e política de
assinatura. A chave persistente existente é reutilizada com purposes distintos
dos de wave, cursor e texto; nunca é emitida na API.

Família dedicada `source-completion`, fora do builder genérico. A rota
`GET /api/sources/{id}/completion-statistics` permanece legada com flag OFF.
Com flag promovida só lê1 corpo limitado (~2MiB derivados do contrato) e
metadados por PK; não chama `document.result`, produtor, serializer original,
inventário, série ou normalizador. Verifica MAC e cercas de leitura para não
misturar pai/chave/source alterados. Falta/corrupção é503/Retry-After, nunca
fallback pesado. Headers de proveniência existentes são preenchidos; root
heartbeat/lag e revisão local/broadcast determinam frescor, não uma comparação
ingênua com toda versão global posterior.

**A promoção exige prova independente integral corrente.** O gate acrescentado
na continuação «Fence original e promoção explícita da conclusão», abaixo,
substitui a recusa incondicional deste primeiro checkpoint. Sem closure raw,
comparação integral e pai exato ainda correntes, `validate-panel`/`promote-panel`
continuam recusados; `demote-panel` permite rollback. Flags em testes são
isoladas e não constituem autorização de ativação na VM ou por SQL. Isso não
completa os demais consumidores nem F4/F5.

Textos continuam integrais, sem colocar strings potencialmente gigantes no
JSON principal. Cada referência da curva recebe autorização pequena HMAC para
`GET /api/sources/{id}/completion-statistics/text?token=...&part=N`.
VIEWER e sessão normal são exigidos; token não autentica usuário. Vincula
source/ponto/referência exatos, política de assinatura e expiração de até15min,
menor que a carência de retenção. Se já existir aposentadoria do ponto, limita
também a renovação ao seu `not_before`; prazo passado/futuro incompatível não
emite autorização. Cada chamada lê somente cabeçalho privado pequeno, descriptor
canônico e a parte8KiB, sem corpo do relatório/curva/insumos originais. Tokens
antigos não são redirecionados para outro ponto; mudança/expiração dá409 e
ausência/incompatibilidade dá503. NULL/vazio, Unicode e caudas são preservados.
TTL não é política de GC global dos canônicos, que continua pendente.

O modal agora informa a consulta e as datas da publicação em vez de afirmar
“Calculando”. Aviso é estático no fluxo, com stale explícito e datas locais
(ISO original no title). Respostas atrasadas são descartadas/abortadas ao
trocar source/projeto, fechar por botão ou Escape, ou iniciar outra leitura.
SSE apenas oferece refresh; nunca recalcula/recarrega a versão aberta. Refresh
manual preserva detalhes abertos e conserva o corpo anterior se falhar. Textos
são navegáveis por partes sob clique, inseridas com textContent, não HTML.

O gráfico final promovido usa `throughput` já recebido no pai, sem outra API,
inventário ou referência temporal. Medições independentes permitem abrir o
gráfico mesmo sem samples positivos de dispatch. Legado continua com seu caminho
anterior quando a família está OFF. **Isso não conclui a série ativa geral e o
contrato24–360 de `/throughput-samples`**, que continuam no escopo pendente.

Evidências (não somar conjuntos sobrepostos):

- Publicação inicial34 aprovados/16,58s (`source-publication-first.xml`).
- Root inicial4 aprovados/4 desmarcados/328,56s (`source-publication-root-first.xml`);
  Root com série congelada4 aprovados/4 desmarcados/316,56s
  (`source-publication-frozen-series-root-final.xml`).
- HTTP inicialmente38 aprovados/2 falhas/26,70s
  (`source-publication-frozen-series-and-http.xml`), por SQLite não compartilhado
  entre threads e nome incorreto de helper de RBAC no teste. Complemento
  corrigido2 aprovados/38 desmarcados/4,78s (`source-publication-http-diagnostic.xml`).
- Fonte/gráfico/textos comparados com todos os campos nativos no Root real:
  **2 aprovados/157,83s**, `source-publication-native-all-fields-root-corrected.xml`.
  A primeira coleta teve2 falhas/96,26s porque chamada direta de teste precisava
  passar buckets=180, não o default FastAPI Query. Isso é prova de contrato local,
  não substituição do comparador administrativo independente ainda pendente.
- Chromium inicial interrompido1 aprovado/83,22s por espera circular da resposta
  simulada no teste; corrigido sem mudar produto. Coleta corrigida6 aprovados/
  6,35s (`source-publication-browser-corrected.xml`), final com regressão de wave
  **14 aprovados/13,04s**, `source-publication-final-browser-regression.xml`.
  Screenshot mobile inspecionado sem sobreposição; datas depois localizadas.
- Contrato/HTTP/fronteiras criptográficas e frontend atual:
  **254 aprovados/30,17s**, `source-publication-current-contract-frontend.xml`.
  Rodadas anteriores253/1 falha/24,29s e253/1falha/22,66s encontraram expectativas
  antigas do menu/tooltip (copyRetry já existia no HEAD anterior). Teste corrigido
  para o produto existente, sem remover ação ou modificar comportamento do menu.

Regressão histórica de schema79/GC31 anterior terminou240 aprovados/3 falhas/
1235,69s (`source-watch-schema79-gc31-full.xml`): fixture antiga de allowlist e
duas variantes do simulador de traduções não chamavam v30→v31. Complemento
**3 aprovados/161 desmarcados/11,38s**, `source-watch-gc31-validation-tail-final.xml`.
Não chamar aquela rodada de verde integral por essa correção isolada. Todos os
artefatos estão em `.worktrees/test-env/`; nenhuma flag/VM/cloud/main foi ativada.

Próxima integração obrigatória: referência original independente/paginada,
fence local de mudanças e promoção real; clone de intenção/publicação ao
reconstruir geração, escala/interferência e os demais consumidores. Ainda não
há aceite F5 ou autorização de atualização. CSV/PAR continua não iniciado.

### Referência da source: leitura independente dos originais (gate ainda fechado)

`console_source_completion_originals.Originals` é a fronteira de entrada do
comparador independente em implementação. Não chama o serializer/codec do Root,
não consulta projeções, não cria/avança jobs, não toca flags nem é chamada por
HTTP. Seu chamador administrativo terá de pagar e persistir a enumeração e os
folds antes de confrontar o pai publicado. Esse chamador/fence **ainda falta**;
o módulo sozinho não autoriza `validate-panel`/`promote-panel`.

O contrato mantém campos operacionais exatos, inclusive inteiros acima de2^53,
microssegundos, NULL/vazio, segmentos abertos/zerados e relações estrangeiras.
Somente os campos de domínio necessários são selecionados: nenhum object_key,
metadata de objeto, Secret, endpoint, mensagem de provider ou relacionamento ORM.
Até100 PKs por página, busca por ID crescente e fronteira finita por1 PK
descendente, sem COUNT/MAX, OFFSET crescente ou JOIN. Filtrar source antes de
LIMIT sem um índice adequado invalidaria esse limite de trabalho: por isso a
página pode conter proprietários diferentes, para o futuro fold descartar os
irrelevantes após pagar a página. É uma enumeração **global por categoria**,
não custo proporcional apenas à source; o comparador durável precisa contabilizar
isso e não reiniciar essa enumeração a cada heartbeat. Dependências reais são
resolvidas por conjuntos de até100 PKs, com ausência explícita em vez de fallback.

Batches retornam só os tamanhos em bytes das3 razões. Texto original é lido em
partes de até8192 caracteres com1 de lookahead, sem baixar a string completa
nem exigir length(Text) em cada parte. NULL e string vazia são distintos;
razões originais não são substituídas por previews ou por artefatos do Root.
O SQL retorna NULL em vez do fragmento se o batch for de outra source e a API
interna recusa a leitura estrangeira. Só metadados de uma source/settings são
lidos por PK; a base estimada pública tem envelope explícito, nunca truncamento
silencioso.

Uma unidade tem admissão cumulativa e conservadora de bytes **antes** das
consultas e deadline monotônico, limitado pelo restante do orçamento Root
envolvente quando existe. Guard de SELECT e statement_timeout por consulta não
abrem/encerram a transação do chamador. O guard é removido antes de persistir um
checkpoint e também funciona em transação PostgreSQL realmente read-only.

Chegar ao teto de IDs não certifica consistência: uma inclusão de ID menor,
exclusão, atualização ou reparenting pode acontecer entre páginas. Teste mantém
essa insuficiência explícita; o próximo driver precisa cercar os insumos locais
e estrangeiros, sem exigir ociosidade global, antes da aprovação final.
Não usar esse teto, hashes de projeção comparados consigo mesmos ou flags SQL
manuais como substitutos de uma referência original completa.

Evidência inicial corrigida:48 aprovados/1 skip/14,01s,
`.worktrees/test-env/source-completion-originals-bounds-and-plans.xml`. O skip é
o plano PG na variante SQLite. Consulta real sobre10000 objetos usa o planner
natural Limit→Index Scan(objects_pkey),5 linhas, sem Seq Scan/Sort/Aggregate.
Primeiras coletas tiveram erro na fixture executemany e depois uma asserção que
confundia octet_length com length; detalhes e evidências constam do plano.
Nenhuma migração, configuração operacional ou main foi alterada.

Coleta terminal com os contratos existentes de publicação/HTTP e invalidação:
**165 aprovados/2 skips/55,50s**,
`.worktrees/test-env/source-completion-originals-publication-watch-final.xml`.
Os2 skips são os planos PostgreSQL na variante SQLite (originais/watch).
Inclui texto estrangeiro recusado no SQL, transação read-only real e deadline
do Root herdado sem extensão. Não somar as coletas sobrepostas nem interpretar
esse resultado como aceite do comparador/fence ainda não implementados.

### Captura durável da referência original (schema80, GC32)

`console_source_completion_reference` passa a consumir a fronteira de originais
em unidades pagas do Root. Há três tabelas vazias na migração expansiva80:
controle por source, journal de registros/fragmentos e metadados da captura.
Nenhum backfill, inscrição automática, job de negócio, cloud ou flag de leitura
é criado na migração/instalação. Descrições/checksums1–79 são preservados.
GC32 acrescenta essas três tabelas ao fim da allowlist; move apenas cursores
ativos do contrato31 conhecido, mantendo o significado de cursores e tails.
Histórico DONE, políticas futuras e posições inválidas não são reinterpretados.

Administração explícita, ainda para desenvolvimento/validação da feature:

```sh
python3 scripts/console-read-models.py capture-source-completion-reference --source-id ID --confirm
python3 scripts/console-read-models.py source-completion-reference-status --source-id ID
python3 scripts/console-read-models.py cancel-source-completion-reference --source-id ID --confirm
```

ID precisa ser positivo e exato; não aceita projeto, ALL, wave ou expansão de
cohort. `--max-report-bytes` na captura configura a admissão **por unidade**, não
limita a extensão integral do histórico/texto a ser percorrido. Pedido só grava
metadados e fixa pai assinado, revisão local, versão e hash do corpo; não lê
inventário nem razões. Status é somente leitura, sem confirmação, e não avança
o trabalho. Pedido/cancelamento respeitam a barreira administrativa/manutenção.
Esses comandos não tornam a instalação pronta para atualização nem autorizam
operação na VM. A continuação «Fence original e promoção explícita da conclusão»
descreve os gates adicionais atuais de `validate-panel`/`promote-panel`.

O Root paga separadamente metadados, fronteiras por categoria, páginas de
originais, dependências estrangeiras e cada fragmento de decisão. O mesmo
savepoint confirma registro/fold/cursor. Falha reverte a página inteira; não
confirma cursor sem os dados nem precisa recomeçar o histórico após reiniciar.
Erros conhecidos entram em backoff e bloqueio limitado; protocolo futuro não é
selecionado/sobrescrito. O trabalho compartilha orçamento, admissão, fairness
last_served e escalonamento da família source, sem outro worker ou relógio cloud.

O fold independente de objetos já calcula contagens atuais, bytes, entregues,
verificados e aceitos, além de MIN(requested)/MAX(available) por wave da source.
Objetos de outra source vinculados à wave participam desse MIN/MAX, como no
relatório nativo. O journal não duplica o inventário inteiro de objetos:
mantém apenas dependências de objetos efetivamente referenciadas pela fila.
Fila, segmentos (inclusive de outro owner ligados à fila local), batches e
medições são capturados em páginas. Contadores de retry, segmentos vazios,
bytes acumulados de segmentos e eventos de recuperação contam apenas o proprietário direto
correto; ausência de queue/object/wave por PK continua explícita, sem fallback.

Textos originais das três razões são persistidos em partes integrais. Checksums
vinculam corpos a tenant, namespace, source, request, tipo, ID e offset; os
índices de proprietário/relações/data também são conferidos contra o corpo.
Leituras internas de metadados/fragmentos do journal são limitadas e não
substituem conteúdo corrompido pelo original vivo ou por um artefato do Root.
NULL, vazio, Unicode e caudas são preservados através de reinícios.

Um novo pedido retira os artefatos derivados do anterior em páginas antes de
capturar novamente. Cancelar/falhar durante CLEAR mantém o ponteiro do pedido
antigo, evitando órfãos. Protocolo/namespace/source/tipo de linha desconhecidos
são preservados e bloqueiam a limpeza, não viram alvo de DELETE genérico.
Não modifica objetos, waves, restores, fila de negócio ou pausas de operador.

**INPUTS_CAPTURED não é MATCH nem um snapshot original certificado.** O guard
atual cerca pai/namespace/chave e insumos **aplicados** da source, sem exigir
que versões globais do Root parem. Ainda falta o fence operacional independente
para alterações relevantes não aplicadas, especialmente relações estrangeiras,
e os folds de janelas/idle/telemetria/curva/série e comparação completa do pai.
`matches`, `promoted`, `original_fence_complete` e
`independent_comparison_complete` permanecem false; não há escrita de flag de
rota. Não usar teto de IDs ou o sucesso desta captura como substituto desse gate.

Evidências já terminais (coletas sobrepostas, não somar):

- Captura inicial22 aprovados/1 falha/39,48s
  (`source-reference-capture-first.xml`): fixture de manutenção usava runtime
  mínimo sem as duas colunas de política. Fixture corrigida, sem mudar produto.
- Captura/migração79–80:30 aprovados/77 desmarcados/74,16s,
  `source-reference-capture-and-upgrade-corrected.xml`.
- Contratos com leitores e watch:191 aprovados/2 skips/98,92s,
  `source-reference-capture-contract-final.xml`, anterior aos guards finais de
  índice e às novas variantes de corrupção/limpeza.
- Hashes/limpeza/migrações selecionadas:35 aprovados/116 desmarcados/76,72s,
  `source-reference-capture-hashes-retention-upgrade.xml`.
- Root inicial1 falha/20,97s e segunda coleta1 falha/20,07s: teste precisava
  esperar o estado PAUSED e usar resume/HELD dos participantes simulados, como
  exige a barreira real. Nenhum guard de manutenção foi relaxado.
- Root com tráfego de eventos contínuo, parada por manutenção e reinício de
  conexões:2 aprovados/145,94s,
  `source-reference-capture-root-live-inbox.xml`; sem flag alterada, inventário
  escrito ou exigência de fila global vazia.
- Root com os guards atuais de contrato/índices/checksums:
  **2 aprovados/136,75s**, `source-reference-capture-root-current-guards.xml`.

Artefatos em `.worktrees/test-env/`. A regressão ampla schema80/GC32 terminou:
**442 aprovados/2 skips/1589,80s**, `source-reference-schema80-gc32-full.xml`,
na revisão `eb92bbc`, antes das janelas independentes abaixo. Os skips são os
EXPLAIN exclusivos de PostgreSQL nas variantes SQLite. Não houve reinício da
suíte por timeout de observação. O ensaio Root anterior também já terminou.
O plano completo, rebuild/clone, demais consumidores, escala e aceite F5 seguem
abertos. A automação executiva/CSV/PAR não foi iniciada.

### Janelas independentes da referência original

`console_source_reference_windows` deriva as janelas exclusivamente do journal
de originais, sem usar o kernel de união do produtor, o ledger ou o serializador
do relatório como oráculo. Novos pedidos percorrem WAVE_WINDOWS, LANE_WINDOWS e
FOLD_WINDOWS em unidades pagas do mesmo Root, antes da captura dos textos.
Não há tabela, migração, inscrição automática ou endpoint novo; usa o journal
e o índice cronológico existentes no schema80.

As janelas previstas de restore respeitam planned/requested, duração gravada
ou janela de serviço compatível. As observadas usam MIN/MAX já derivados dos
objetos originais associados à wave, incluindo os de proprietário estrangeiro.
Intervalos sem timestamps ou não positivos são descartados. Na transferência,
reproduz os inner joins de queue/wave e o left join do objeto: proprietário
estrangeiro é válido, falta de queue/wave não; término ausente/inválido tenta
elapsed do objeto, depois marco terminal da wave correta do segmento.

A união independente percorre `(at, entity_id)` por keyset, com páginas de até
100 candidatos e checkpoint constante. Datas empatadas, sobreposição, intervalos
contíguos e frações atravessam páginas/reinícios sem truncamento por intervalo:
o inteiro é produzido apenas no resultado final. Gaps entre janelas de cópia
são preservados em registros separados para a classificação de idle posterior;
não conta setup nem período após o fim como idle. Registro de gap, checkpoint
e cursor/phase confirmam no mesmo savepoint, sem escrita no domínio.

`captured_windows` faz três leituras limitadas de checkpoints selados e valida
protocolo, checksum, escopo e índices. Não reconsulta o inventário vivo, não
recompõe um resultado parcial nem usa ausência como zero. Capturas antigas já
em TEXTS/DONE não recebem trabalho implícito: se não contêm os folds, a leitura
recusa; é necessário pedir nova captura explícita. A limpeza tipada do pedido
anterior conhece os novos artefatos; tipo/protocolo futuro continua preservado.
Também confere o protocolo **interno** dos checkpoints antes de retirar a
página, mesmo quando o envelope do journal e seu checksum ainda são válidos.

Evidência desta continuação (coletas sobrepostas, não somar): captura/janelas
46 aprovados/139,09s; Root, comparação nativa e plano natural
**49 aprovados/1 skip/332,75s**,
`source-reference-independent-windows-root-plan-final.xml`. Skip: EXPLAIN
PostgreSQL na variante SQLite. No PostgreSQL, massa de10000 intervalos: as
páginas inicial e keyset reais usam Limit→índice cronológico existente,5 linhas,
sem Seq Scan/Sort/Aggregate nem flags para forçar o planner. O Root real preserva
manutenção, flags e domínio sob tráfego contínuo de eventos irrelevantes, e os
sete totais de tempo/ociosidade/quantidade de janelas coincidem com o relatório
original. Esse ensaio antecede apenas o guard interno de limpeza, validado em
coleta própria posterior: **31 aprovados/1 skip/28 desmarcados/102,12s**,
`source-reference-windows-final-retirement-and-contracts.xml`, com todos os
casos de janelas e os pedidos/limpezas selecionados em SQLite/PostgreSQL. Skip:
somente EXPLAIN PostgreSQL na variante SQLite. Protocolo interno futuro, mesmo
com checksum válido, é preservado; corrupção/ausência não usa fallback.
Artefatos em `.worktrees/test-env/`. Nenhuma suíte desta etapa ficou pendente.

**Isso não completa o gate.** INPUTS_CAPTURED continua sem MATCH/flag. Ainda
faltam fence operacional, classificação independente de idle, folds de batches,
curva/série e comparação integral de campos e textos. O fence precisa detectar
alterações ainda não aplicadas e relações estrangeiras, inclusive transações
REPEATABLE READ iniciadas antes da inscrição do interesse; uma consulta a
interesses recém-criados dentro do snapshot antigo não comprova essa cobertura.
Não substituir isso por teto de IDs ou exigir inbox global ocioso.

### Classificação independente do idle original

`console_source_reference_idle` acrescenta unidades pagas após TEXTS, usando
somente o journal original já capturado. Não lê ORM de domínio, texto vivo,
ledger, classificador do produtor ou serializer do relatório. Não há DDL,
worker, inscrição automática, endpoint nem flag nova. A captura existente de
textos continua integral; o novo cálculo não a troca por previews.

As filas próprias com `available_at` formam os candidatos. Uma passagem pelos
segmentos capturados acumula por PK o maior `started_at` ligado a cada fila,
**incluindo segmentos de outro owner e sem depender da wave/objeto ou do
`transferred_at`**. Um prefixo cronológico persistido permite decidir pending
por uma única busca indexada: última disponibilidade <= fim da janela anterior,
com máximo de segmento >= começo da próxima. Não usa COUNT/JOIN ou varredura
de backlog por gap. Disponibilidade nula não vira um timestamp inventado.

Razões são processadas em partes, na ordem nativa autoscale/host/reason e com
um espaço somente entre campos não vazios. Mantém apenas12 caracteres de cauda
e flags de keywords, reconhecendo palavras partidas entre fragmentos ou o
`marginal gain` atravessando campos, sem juntar `re`/`try` indevidamente. Confere
offsets, IDs estritos, bytes UTF-8, EOF, NULL/vazio e metadados do batch. Cauda
ausente ou truncada, mesmo com checksum recalculado, bloqueia sem reler o texto
original vivo ou marcar a razão como completa. O texto integral permanece no
journal original para a comparação completa posterior.

Cada gap positivo usa a prioridade compatível com o relatório nativo: sem
pending é espera por restore; com pending, primeiro batch por `(at,id)` que
retoma depois do gap. Worker target<=0 vence; depois throttle/retry; depois
fator de capacidade ou marginal gain; caso contrário despacho/lease. Ausência
de batch é despacho, não prova de falta de worker. Fator zero conserva o
fallback nativo `or 1`. A classificação trunca **cada gap** antes de somar,
distintamente do total de idle geométrico, que trunca só a soma final. Não
distribui essa diferença artificialmente entre categorias.

Prefixo, progresso de texto, totais e cursores confirmam no mesmo savepoint.
Falhas retomam a unidade, com backoff/quarentena existentes; não repetem o que
foi confirmado. Sem janelas de cópia, o resultado nativo zero exige um controle
selado válido, não ausência de dados. `captured_idle` lê uma PK com checksum,
escopo e protocolo conhecidos; capturas antigas sem esse artefato não recebem
zero/fallback nem aprovação automática. A retirada do pedido anterior valida
também os protocolos internos de fila, razão e controle antes de apagar a
página; futuro/desconhecido permanece preservado.

Isso ainda **não é MATCH**. Faltam fence operacional independente, folds de
batches/curva/série e confronto integral do pai/textos, além dos demais gates e
consumidores do plano. `validate/promote` permanece fechado; main/VM/cloud não
foram alteradas por esta continuação.

Validação final:107 aprovados e2 skips em551,54s, registro
`.worktrees/test-env/source-reference-idle-complete-current.xml`. Engloba
SQLite/PostgreSQL, geometria, captura, Root e comparação com o relatório nativo,
incluindo plano natural dos dois probes sobre20 mil registros derivados. Os
skips correspondem somente às variantes SQLite de EXPLAIN PostgreSQL; as
variantes PostgreSQL passaram. O resultado terminal foi conferido no JUnit;
não há processo dessa bateria pendente e não é necessário reiniciá-la.

### Estatísticas independentes dos dispatches originais

`console_source_reference_batches` processa, após TEXTS e antes da curva/idle, páginas
cronológicas do journal original com cursor `(at,id)`. Mantém apenas contagens,
soma/pico de workers positivos e soma/extremos de taxas positivas; NULL, zero,
negativos e registros de outra source não entram nas respectivas amostras.
As médias são derivadas dos mesmos acumuladores com arredondamento compatível
com o relatório nativo. Não mede taxa por objeto nem usa heartbeat como evidência.

O controle fixo `original-batch-statistics` compartilha o journal existente,
com protocolo interno, checksum/escopo, estado de EOF e validação de tipos.
Controle ausente/incompatível não vira zero, e checkpoint só é legível depois
de selado. Um probe indexado para timestamps nulos impede que um registro
corrompido seja silenciosamente perdido pela continuação SQL por tupla.
Contadores e cursor confirmam no mesmo savepoint; falha no fim da unidade
reverte o lote inteiro. A limpeza valida o protocolo interno antes da exclusão.

Sem novo DDL, endpoint ou flag de leitura. O acumulador e serializer do produtor
não são chamados; `captured_batches` é somente insumo privado para o confronto
integral futuro. `INPUTS_CAPTURED` continua não significando MATCH. Ainda faltam
curva, série, comparação integral do pai/textos e fence operacional independente.

Validação ampliada terminal:69 aprovados,1 skip em353,67s,
`.worktrees/test-env/source-reference-batches-root-current.xml`. O Root real
compara médias, amostras, extremos e pico ao relatório nativo, além das janelas
e categorias de idle. O plano natural usa20 mil registros do journal sem
Seq Scan/Sort/Aggregate nos probes cronológico e de timestamps nulos. O único
skip é a variante SQLite do teste de plano; PostgreSQL executado. Não somar
essa bateria à coleta inicial SQLite, pois há sobreposição de casos.

### Curva independente sobre decisões originais

`console_source_reference_curve` seleciona por posição cronológica `(at,id)`,
com stride `ceil(total/120)` e até121 referências pequenas. O total e o cursor
terminal precisam coincidir com as estatísticas originais seladas. Tamanho
de página, EOF pago e probes de timestamp nulo impedem scans, OFFSET crescente
ou truncamento silencioso da continuação. Não cria tabelas ou outro worker.

A decisão terminal não amostrada é comparada ao último ponto selecionado pelo
tuple **original**, sem usar ID/wave, valores já arredondados ou defaults como
igualdade. Os dois textos participantes são `host_capacity_reason` e
`autoscale_reason`; o campo genérico `reason` não altera a seleção nativa.
Quando os escalares coincidem, pares de fragmentos completos são comparados
em unidades pagas, sem juntar strings ou usar a assinatura do produtor como
oráculo. NULL difere de vazio; corpos Unicode, comprimentos diferentes, EOF e
bytes de cada lado têm progresso próprio. Mesmo após encontrar diferença, a
comparação textual em curso valida os finais dos dois campos antes de selar.

Controle, posição e pontos confirmam no savepoint do Root. Prefixos de bytes,
flags de EOF, protocolo, total, ordinal e completude são validados; não é
permitido omitir a decisão terminal sem comparação completa de igualdade.
Falha reverte o lote, e artefatos de versão futura são preservados na retirada.
`captured_curve_page` retorna apenas uma página limitada de escalares e IDs
originais dos textos. O journal mantém os textos integrais para o confronto
posterior; não os substitui por previews nem os embute em um JSON ilimitado.

Essa curva ainda é insumo privado, não certificado: permanecem pendentes a
série independente, o confronto integral pai/textos e o fence operacional.
Nenhuma flag, endpoint público ou promoção de leitor é habilitada por ela.

Validação combinada:143 casos distintos aprovados e2 skips. A coleta
`source-reference-curve-root-current.xml` terminou com91 aprovados/2 skips e
52 erros exclusivamente de conexão ao PostgreSQL local parado. Após iniciar
somente esse container, os52 casos foram repetidos e passaram em316,62s em
`source-reference-curve-postgres-recovered.xml`. União por identidade de teste
conferida, sem erro restante e sem contar a repetição como cobertura adicional.
Os dois skips são variantes SQLite de EXPLAIN PostgreSQL; os planos reais sobre
20 mil registros passaram sem Seq Scan/Sort/Aggregate. Root SQLite/PostgreSQL
compara curva numérica e textos integrais ao relatório nativo, mantendo flags,
barreira de manutenção e orçamento. Nenhum handle desta validação segue ativo.

### Série temporal original independente

`console_source_reference_series` mantém candidatos por fila e escolhe o último
segmento próprio positivo e fechado por `(started_at,id)` **antes** de rejeitar
duração nula/invertida, como o endpoint nativo. Não exige join com fila/wave
existente e não usa o fallback de duração da estatística de conclusão. Medições
próprias positivas com workers positivos são a autoridade no bin; observações
descartadas não estendem a janela. O limite vem do estimate original capturado,
ou das configurações capturadas se ausente; zero continua sem limite.

Após captura e limites, o Root inicializa bins em páginas, distribui um overlap
por unidade retomável, acumula medições em ordem cronológica, varre eventos de
workers e sela pontos. A reconstrução preserva a ordem das operações, os dois
arredondamentos de timedelta na borda de cada bin e duração mínima de1ms; o
span mínimo de1s e pontos centrais são compatíveis inclusive em janelas mínimas.
Só reconstrução é limitada pelo link congelado, não uma medição direta.

Artefatos `original-series/<resolução>/...` reutilizam o journal; a resolução
24–360 é parte da identidade, nunca um fallback silencioso para180. A referência
de conclusão atual usa180, correspondente ao pai publicado atual. Isso não
encerra o gate futuro do leitor genérico/ativo24–360. Não houve DDL/schema/GC novo.

Cada bin separa streams de início/fim para permitir busca indexada antes do
LIMIT. A varredura mescla no máximo dois lotes, ordenados por tempo, delta e
segmento; fins precedem inícios no mesmo instante. Não faz COUNT, JOIN/scan de
backlog por bin nem usa ordenação global de eventos. Soma de workers permanece
inteira mesmo acima de2^53. Cursores, acumuladores e eventos são atômicos no
savepoint; falta de fim/início ou bin impede conclusão, sem inventar zero.

Corpos, identidade de PK, protocolo/resolução, bounds, totais de fase e EOF
são verificados antes de leitura, sobrescrita e retirada. Kinds dinâmicos têm
parser estrito; nomes/protocolos futuros são preservados. A página privada lê
somente bins selados, traz metadata estável e cursor físico mesmo em bins sem
ponto. Dados originais/ledger/produtor não são fallback. A referência ainda não
é MATCH: faltam confronto integral pai/textos e fence operacional independente,
além dos consumidores/gates restantes do plano.

### Confronto independente do pai, série, curva e textos completos

`console_source_reference_report` recompõe os campos do relatório de conclusão
usando somente metadata e folds do journal original. Não usa `compose` do
produtor, seus contadores/packets, configurações atuais ou um relatório nativo
como oráculo em runtime. Preserva o gate estrito de conclusão, distinção entre
source incompleta e sem waves, estimate congelado, basis JSON completo, link
inteiro na estatística versus float na série, truncamentos nativos, cobertura
OCI/auditoria, diferenças do destino, overhead, idle, autoscale e telemetria.

Depois do idle, `REPORT_METADATA/SERIES/CURVE/TEXT` executam no Root admitido. O
checkpoint pequeno contém resultados e cursores, nunca o documento crescente.
O candidato é o pai publicado assinado, com admissão de bytes **antes** da
leitura e verificação do hash exato registrado no pedido; mudar o candidato
não autoriza comparar com a nova versão silenciosamente. Assinatura é apenas
identidade/integridade: totais diferentes continuam sendo divergências.

O confronto de metadados remove **somente** a curva de ambos os lados; as fases
seguintes comparam a membership, todos os valores e textos dessa curva.
Os demais campos e chaves extras são comparados canonicamente. A série
é comparada em páginas físicas limitadas de bins, inclusive bins sem ponto;
metadata, valores de todos os pontos e EOF/tamanho final precisam coincidir.
Não aceita apenas amostras/prefixos. Progresso e resultado confirmam no mesmo
savepoint; a retomada não pula uma página. A limpeza valida o protocolo interno
antes de excluir e preserva versões futuras/incompatíveis.

A curva é percorrida uma posição por unidade e vinculada aos IDs originais de
batch/source/wave, não só ao número do ponto. Membership/tamanho diferentes,
inclusive ponto extra no candidato, não recebem cobertura textual completa.
Cada referência canônica precisa continuar apontando para seu documento
imutável exato; nenhuma busca no domínio vivo ou versão mais recente a substitui.

`console_source_reference_text_encoding` emite a codificação canônica original
em unidades de até512 caracteres Unicode/6144 ASCII. O progresso contém apenas
posição/modo/bytes, nunca a string acumulada. Preserva NULL/vazio, escapes,
combinações Unicode e a cauda inteira. Cada unidade compara no máximo duas
partes canônicas de8192 caracteres, verifica hashes de parte e mantém a cadeia
durável até comprimento, quantidade e checksum final do descriptor. Falha de
fragmento/checkpoint reverte a unidade, não inventa texto vazio ou sucesso.

A admissão inclui corpo candidato e os limites de entrada dos journals/partes
usados pela unidade. Isso não equivale a uma medição exata do heap Python.
Nenhum hashlib não serializável é persistido, e não se usa a assinatura do
produtor como substituto de comparar todos os bytes do texto original.

`captured_report_comparison` é privado, expõe separadamente igualdade/cobertura
de cada família e mantém `matches=False` e `original_fence_complete=False`.
Mesmo igualdade integral dos valores NÃO promove a família, habilita rotas ou
conclui o plano. Fence operacional independente, gate do gráfico genérico/ativo,
compatibilização de migrações e consumidores/gates restantes seguem obrigatórios.

Validação da revisão integrada:201 aprovados,2 skips/1020,46s em
`.worktrees/test-env/source-reference-full-value-root-final.xml`. O XML terminal
confirma zero falhas/erros. Inclui captura, codec, curvas/séries e Root real em
SQLite/PostgreSQL, comparação do DTO integral ao nativo, textos/cauda/NULL,
rollback/retomada, fragmento ausente, assinatura com valores incorretos,
membership extra e preservação de artefatos futuros. Os skips são somente
EXPLAIN PostgreSQL na variante SQLite; ambos os testes PostgreSQL passaram.
As rodadas anteriores sobrepostas não devem ser somadas a esse total.

O experimento isolado `test_console_raw_fence_mvcc_probe.py` teve4 aprovados
no PostgreSQL local, mas testa somente UPSERT/enrollment concorrente em uma
tabela descartável: não instala fence, trigger, schema da aplicação ou leitor.
Protocolo raw completo e seus impactos ainda precisam ser implementados e
validados. Nenhum processo dessas duas baterias continua ativo.

### Captura original V2 e preparação retomável no Root

O kernel privado `console_source_raw_epochs` registra mudanças por
`(source_id,kind,identity_id)`, com tracking, protocolo, cookie de transação e
sequência de agendamento. É uma sinalização de identidade, não uma cópia de
TEXTs nem um novo produtor de indicadores. O Root existente passa as identidades
pelo apply/compensação normal e só confirma os receipts depois dos syncs, na
mesma transação. Ledger, receipt e epoch confirmado revertem juntos.

Cada source tem diretório e ciclo finito próprio; sondagens, envelopes ruins,
duplicatas de fanout e tentativas de lock contam no orçamento compartilhado.
O limite físico é aplicado antes de tentar locks individuais por PK. Uma
source quente, bloqueada ou com corpo desconhecido não esconde outra source.
Receipts V2 conhecidos podem ficar HELD; corpos/versões desconhecidos são
preservados e, quando necessário, bloqueiam apenas o diretório próprio.
Source0 continua representando configurações globais, não um atalho para
confirmar cobertura de todas as sources.

Writers usam locks SHARE compatíveis nos registros de dependência, sem atualizar
um contador/epoch agregado exclusivo por source em cada objeto. O diretório já
aquecido não recebe lock/UPDATE do relógio de serviço pelos writers: o Root
é seu único dono. A ausência de uma dependência ainda exige UPSERT, inclusive
para um writer REPEATABLE READ antigo abortar em vez de perder um enrollment.
Isso evita serializar arquivos diferentes atrás de uma transação que ainda
esteja preparando clientes AWS/OCI; não elimina o custo físico dos sinais.

`console_source_raw_preparation` acrescenta somente um pedido durável explícito
de preparação. Não está registrado nas migrações/startup da aplicação nem é
iniciado por GET/modal. **Os comandos abaixo são administração privada para
ambiente autorizado, não instrução de ativação na VM de produção nesta fase.**

```bash
PYTHONPATH=. python3 scripts/console-read-models.py prepare-source-raw-tracking --all --confirm
PYTHONPATH=. python3 scripts/console-read-models.py source-raw-tracking-status
```

O primeiro comando exige captura global ativa, barreira administrativa e lock
do Root; cria somente metadata/pedido. Não enumera originais nem instala
gatilhos na requisição. O segundo é somente leitura: não calcula/repara nem
retenta trabalho. O mesmo Root executa posteriormente uma unidade paga por
vez, sob seus limites de entidades, tempo, locks e manutenção:

1. Instala o hook de sources; captura um teto de PK e aquece diretórios legados
   em páginas por PK, sem COUNT/global sort nem guardar IDs crescentes no controle.
2. Instala o hook de waves e aquece os grupos `wave-objects` até seu teto/EOF.
3. Instala o hook de filas e aquece `queue-segments` da mesma forma.
4. Instala os seis hooks restantes individualmente e verifica os contratos
   físicos, funções e gatilhos completos antes de registrar READY.

Hooks de pais precedem o teto e capturam novos pais/IDs baixos concorrentes.
Diretórios de sources precedem filas/filhos; grupos legados precedem hooks de
objetos/segmentos. Página, metadata aquecida e cursor confirmam atomicamente.
Um reinício não pula páginas. Instalação que encontre writer anterior cede após
10ms de espera por lock; não espera pela operação cloud terminar dentro do Root.

Falhas de uma unidade preservam fase/cursores e geram retry após30s; três
falhas consecutivas bloqueiam o pedido. Após corrigir a causa, repetir o pedido
explícito libera o mesmo checkpoint/execution_id, não reinicia silenciosamente
a preparação. Gatilhos desativados, contrato alterado, protocolo futuro,
tracking ou dono incompatível não são reparados/sobrescritos. JSON de controle
tem envelope limitado e rejeita duplicatas, excesso de profundidade e campos
incompatíveis; contadores de falha corrompidos não podem transbordar e derrubar
o Root inteiro. Manutenção suspende tanto pedido quanto execução.

Com orçamento mínimo de uma entidade, o turno `version % 8 == 7` é reservado
à captura/preparação explicitamente instalada; o financeiro conserva o turno
`version % 8 == 3`. Sem metadata raw, os turnos financeiros preexistentes não
mudam. Não é um segundo orçamento: a unidade inteira continua limitada a uma
entidade. Filas normais também conservam seus turnos. Sondagem vazia permanece
ociosa no pacing do worker; avanço real de preparo é trabalho ativo, mas não
força republicação global de projetos.

`READY/capture_ready` prova somente esta preparação e os guards atuais. Não
prova closure/enrollment completo, relay de mudanças anteriores ao enrollment,
snapshot original estável ou comparação final no mesmo ponto. `matches` e
`readers_enabled` continuam falsos; nenhum desses comandos promove rotas.
Retirada/GC de metadata canônica, reconciliação de migrações, carga representativa,
demais consumidores e aceite operacional F5 continuam gates obrigatórios.

Validação local desta etapa:134 aprovados/150,33s em
`source-raw-preparation-kernel-regression.xml`; duas medições WAL foram
deliberadamente desmarcadas para não disputar carga com outros testes.
Root PostgreSQL final:6 aprovados/264,95s em
`source-raw-preparation-root-financial-final.xml`, sem falhas/erros/skips.
Inclui rollback, manutenção, progresso genérico, disputa financeira simulada
com orçamento1, replay ordinário, pacing vazio e financeiro preexistente sem
metadata raw. Os testes anteriores sobrepostos não aumentam esses totais.
Compatibilidade SQLite:68 aprovados/35,949s,21 skips específicos de PostgreSQL.
Todos os processos dessas rodadas terminaram. Não houve teste/alteração na VM,
mudança em `main`, aceite de performance representativa ou promoção de leitores.

### Enrollment com dívida de replay anterior à inscrição

O helper privado `console_source_raw_epochs.enroll_and_replay` une, em um
savepoint, inscrição de uma página de dependências e emissão **incondicional**
de dívida de replay no mesmo input raw já consumido pelo Root. Não copia nem
confirma o sinal antigo de outra source: ele pode ter sido consumido antes da
inscrição. A nova dívida existe mesmo nesse caso e mesmo se o registro agora
estiver ausente; o apply normal do Root resolve valores atuais ou tombstone.

Objetos/waves/filas reaplicados são inscritos também por sua PK exata. Grupos
`wave-objects`/`queue-segments` continuam obrigação explícita do driver de
closure, não são inferidos de um corpo possivelmente antigo. O conjunto de
dependências explícitas e PKs automáticas cabe na mesma admissão de100 chaves;
há no máximo100 identidades nativas por chamada. Nenhum corpo original, texto,
credencial ou operação cloud é lido/executado por esse helper.

Somente protocolo/tracking/recibo e agendamento conhecidos podem ser
republicados. Um receipt HELD exige a liberação explícita já existente; o
enrollment não reverte a quarentena. Um vencedor futuro/incompatível inserido
depois da sondagem de ausência também é preservado pelo predicado do UPSERT.
Falha em qualquer identidade desfaz tanto as dívidas anteriores da página
quanto as novas inscrições. Sequências PostgreSQL podem ter gaps normais.

Cada chamada emite cookie novo e recoloca dívida anterior na cauda; ACK de
um receipt antigo não pode remover a nova obrigação. Configuração global só
usa `(source0,runtime_settings,1)`, nunca uma linha de settings por source.
O controle de linhagem é fixado por lock SHARE de metadata Root/admin; writers
nativos não leem/bloqueiam esse relógio e um arquivo não relacionado continua
avançando enquanto essa inscrição está aberta. Locks de dependências em uso
cedem em10ms, como o kernel existente, em vez de aguardar a rede do worker.

Essa operação **não prova closure/MATCH e não autoriza leitor**. A dívida
impede reutilizar um stamp original anterior à inscrição. O driver durável
ainda deve enumerar a closure original e os grupos completos, drenar o replay
pelo apply/ACK real, escolher um pai publicado coerente e verificar novamente
a cobertura original sem novas inscrições/replays dentro do intervalo que
pretende certificar. Só depois cabe o confronto independente no mesmo ponto.
Não adicionar inscrição/reparo oportunista em GET, startup ou comparação final.

Validação local:167 aprovados/197,84s em
`source-raw-enrollment-relay-kernel-final.xml`, incluindo os33 casos do novo
helper; dois benchmarks WAL desmarcados para não misturar cargas. Root real
PostgreSQL:2 aprovados/85,187s em
`source-raw-enrollment-relay-root-rollback.xml`. Cobrem dependência estrangeira
com alteração ou exclusão anterior à inscrição, compensação sem dupla contagem
e rollback dos dados/pendings após falha injetada depois do ACK. XMLs terminais
conferidos, zero falhas/erros/skips remanescentes nessas baterias. As rodadas
intermediárias sobrepostas não são casos adicionais. Nenhum novo schema,
startup/GET/CLI, leitor ou operação na VM/cloud foi ativado nesta etapa.

### Closure original durável em duas passagens

`console_source_raw_closure` registra, explicitamente, uma validação da
closure de uma source no Root existente. A entrada vem de páginas de PK dos
originais, **não** de ledger, contadores, codecs ou dependências deduzidas pelo
produtor. Lê somente IDs/owners/vínculos e o discriminador de eventos; não lê
keys S3, corpos de decisões, credenciais nem dados cloud.

O fluxo privado é `SEED → FRONTIERS → PAGES → FOREIGN_* → DRAIN`, seguido de
uma segunda passagem original. A primeira inscreve waves/filas próprias e seus
grupos, objetos próprios ou ligados a waves próprias, segmentos próprios ou
ligados a filas próprias, batches/medições/eventos de recovery próprios e as
referências estrangeiras de fila/objeto/wave. Ausências são registradas e
inscritas por PK, com replay de tombstone; não desaparecem do grafo.

A passagem1 usa o enrollment+replay atômico. Só depois do apply/ACK do Root,
sem pending da source ou de settings globais, registra o stamp raw. A
passagem2 percorre os originais novamente, confere os IDs contra a passagem1
e as inscrições exatas/de grupos, sem inscrever nem emitir novos replays.
Mudança durante esse intervalo ou nova dependência não inscrita resulta em
`STALE`, não em expansão oportunista dentro da prova. `COVERED/closure_complete`
certifica somente essa closure para a linhagem/geração/stamp registrados.
**Não é MATCH do relatório, original_fence_complete ou promoção de leitor.**

Tetos, páginas e EOF globais são pagos no mesmo orçamento; linhas não
relacionadas também contam. Parents são percorridos antes dos filhos; as
buscas estrangeiras usam somente pequenos conjuntos de PKs. Antes de consultar
originais, o driver valida PK única `id`, btree válida/viva/ready e opclass
padrão, para um LIMIT não virar sort de todo o histórico. Não cria/repara
índices. Diretórios raw incompatíveis impedem a prova e não causam spin ativo.

Há admissão explícita de membros por passagem: padrão1 milhão, teto100 milhões.
Esse número inclui ausências e, na primeira passagem, os dois seeds de
source/settings. O journal pode manter até duas passagens dessa admissão;
isso é custo de armazenamento a dimensionar, não autorização para carga na VM.
Exceder o limite bloqueia, sem truncar ou certificar um prefixo. Aumentar a
admissão exige novo pedido. Um reinício conserva a execução; novo pedido após
terminar/bloquear cancela a prova anterior e retira seu journal em páginas
antes de iniciar outra execução. Dados/protocolos futuros são preservados.

Falhas transitórias aguardam30s e após três tentativas ficam `BLOCKED`; uma
admissão insuficiente bloqueia imediatamente. Retry vencido tem turno próprio
para não ficar atrás de trabalho normal contínuo. O cancelamento é somente
metadata e continua possível se o guard de captura estiver quebrado. Todos
os escritores participam da manutenção e do lock único do Root.

Com orçamento1, fechamento usa `version%16==15` e replay raw conserva
`version%16==7`; os turnos financeiros anteriores continuam disponíveis.
Com orçamento maior, closure e replay alternam dentro da cota raw. Dívida
READY pendente mantém o worker ativo para o próximo apply; somente HELD/
incompatível mantém pacing ocioso. Não há segundo orçamento, worker ou
republicação global de projetos por percorrer páginas de metadata.

Comandos privados em ambiente autorizado, **ainda não para ativar na VM**:

```bash
PYTHONPATH=. python3 scripts/console-read-models.py prepare-source-raw-closure --source-id 1 --max-closure-members 100000 --confirm
PYTHONPATH=. python3 scripts/console-read-models.py source-raw-closure-status --source-id 1
PYTHONPATH=. python3 scripts/console-read-models.py cancel-source-raw-closure --source-id 1 --confirm
```

O pedido apenas cria metadata e verifica existência da source por PK. O status
é leitura constante, inclusive em transação READ ONLY; não reconta originais.
Nenhum GET/startup registra jobs. Desde a revisão local81 as tabelas são
instaladas vazias, sem captura/inscrição; a seção de ciclo de vida abaixo
descreve essa expansão. A seção seguinte descreve a integração
da prova à referência independente/pai coerente; migrações/GC, demais
consumidores e F5 permanecem pendentes. A automação CSV está fora desta etapa.

Validação integrada local:194 aprovados/451,25s, zero falhas/erros/skips,
`source-raw-closure-kernel-final.xml`, incluindo27 casos da closure. Dois
benchmarks WAL foram deliberadamente desmarcados para não misturar cargas.
Root PostgreSQL:2 aprovados/167,852s em `source-raw-closure-root-final.xml`,
com orçamento2s e coexistência de filas com orçamento1. SQLite:68 aprovados/
10,255s e16 skips específicos de PostgreSQL em
`source-raw-closure-sqlite-compatibility.xml`. XMLs terminais conferidos;
rodadas sobrepostas não são testes adicionais. Nada foi ativado na VM/main.

### Fence original e promoção explícita da conclusão

A referência independente pode obter `MATCH` somente com comparação integral
de metadados, série, curva e textos, além de uma closure original `COVERED`
ainda corrente. Um receipt pequeno fixa protocolo, source, geração Root,
proprietário da captura, execução da closure, tracking e cookies source/global.
Trocar a execução, mesmo antes de emitir novo replay, invalida a prova antiga.
Com metadata raw instalada, captura sem closure válida é recusada: não há
fallback para um fence mais fraco. Capturas diagnósticas anteriores/sem raw
podem comparar valores, mas permanecem `FENCE_REQUIRED`, nunca `MATCH`.

O pai assinado também fica vinculado ao `xmin` exato da tupla PostgreSQL.
Isso detecta inclusive UPDATE que preserva corpo, versão pública e datas.
Não usa hash de um prefixo nem aceita pai escrito pela própria transação de
captura. O Root verifica o ponto antes **e depois** de cada unidade de leitura;
mudança nesse intervalo reverte journal/folds/cursores da página e marca
`STALE/REFERENCE_RAW_FENCE_CHANGED`. Nenhum polling reconstrói a prova.

Status corrente verifica apenas artefatos de comparação já selados e metadata
limitada de guards/closure/pai; não percorre inventário, séries ou textos.
`INPUTS_CAPTURED` continua sendo o estado do job, não uma promessa de igualdade:
`comparison_state` distingue `MATCH`, `MISMATCH`, `INCOMPLETE`, `STALE` e
`FENCE_REQUIRED`. Os indicadores `matches`, `original_fence_complete` e
`independent_comparison_complete` explicitam as condições verificadas.

`validate-panel --panel source-completion --scope-id ID` apenas valida;
`promote-panel` exige essa prova inteira corrente para a source exata.
Ambos usam a barreira administrativa e o lock/deadline curto do Root. Promoção
reconfere o pai assinado integral limitado por bytes e o ponto após gravar a
flag, na mesma transação. Uma mudança concorrente desfaz a ativação. Não há
promoção global, automática, por GET ou decorrente do simples `MATCH`.
`demote-panel` continua disponível independentemente da prova.

Depois de promovido, o GET lê o mesmo pai limitado e metadata por chave.
Dívida original source/global pendente marca o último pai como `STALE` antes
do apply normal do Root, sem esconder dados nem chamar o comparador original.
Controle incompatível/indisponível também sinaliza desatualização. As duas
cercas da resposta comparam tanto política quanto motivos de frescor; mudança
durante a leitura recusa a resposta inconsistente, sem cálculo/reparo na API.

São mecanismos de implementação e testes locais, **não autorização de rollout
na VM**. Preparação/closure/captura/comparação continuam explícitas. Gate da
série ativa geral, reconciliação de migrações/GC, demais consumidores, escala,
UX e aceite F5 ainda precisam ser concluídos antes da atualização final.

Evidências locais desta etapa (conjuntos sobrepostos, não somar):

- `source-original-fence-current.xml`:11 aprovados/445,31s, PostgreSQL, sem
  falhas/erros/skips; assinatura válida com dados divergentes não passa.
- `source-original-fence-reader-guards.xml`:6 aprovados/6,50s, PostgreSQL;
  captura parcial/futura/tabela ausente preserva relatório e transação READ ONLY,
  dívida global/local invalida frescor e dívida de outra source não invalida.
- `source-original-fence-root-rollout-final.xml`:34 aprovados/537,72s,
  PostgreSQL; Root real até MATCH, promoção/rollback, leitura sem cálculos,
  manutenção/retomada e corridas durante leitura e ativação. Os dumps de
  diagnóstico aos90s observaram testes longos ativos, não erros ou reinícios.
- `source-original-fence-root-two-seconds.xml`:1 aprovado/257,46s,
  PostgreSQL; fluxo cercado com orçamento2s por rodada para preparo/closure e
  referência, terminando em MATCH, promoção, HTTP READ ONLY e demote.
- `source-original-fence-compatibility-final.xml`:82 aprovados/70,72s,
  SQLite;72 skips (66 fixtures PG sem URL e6 testes apenas PG), sem falhas/erros.
  Uma tentativa anterior restrita foi interrompida para diagnosticar espera
  assíncrona confirmada, não é evidência verde nem reinício por timeout de
  observação. A repetição com acesso local adequado terminou normalmente.

XMLs terminais conferidos, sintaxe e `git diff --check` válidos. Nenhuma VM,
operação cloud, configuração de produção ou implementação CSV foi alterada.

### Instalação inativa e ciclo de vida das provas originais (schema81, GC33)

A revisão local81 instala apenas as cinco tabelas do kernel raw, o controle de
preparo e as duas tabelas da closure. Não cria linhas, triggers/funções sobre
originais, captura, inscrição, replay, jobs de negócio ou flags. `rm.install`
também mantém o shell vazio, incluindo as três tabelas da referência que já
pertenciam à revisão80. História/checksums1–80 são preservados. Instalação e
repetição não representam autorização para ativação nem geram trabalho.

`raw.requested` distingue metadata vazia de controle/preparo explícito por
sondagens de PK. Sem pedido, o leitor diagnóstico não exige uma closure que
nunca foi solicitada e não pode obter MATCH; tampouco se perde a reserva
financeira de orçamento1. A ausência do controle **com recibo de preparo
remanescente** não vira opt-out: o relatório é STALE e a prova é recusada.
Formato futuro fica isolado em savepoint, preservando a transação READ ONLY.
Preparo vazio informa NOT_PREPARED, não INCOMPATIBLE.

Kernel raw e preparo têm proprietário canônico estável e não entram na lista
de remoção por namespace. Inscrições, diretórios, epochs, pendings e
controle sobrevivem à troca da geração. Apenas jobs/membros de **provas**
vinculados à geração substituída são aposentados. GC33 insere duas fases antes
de retirar o controle privado: membros da closure e depois seus controles.
Cancelar candidata pula essas fases, pois ela nunca é dona da captura/prova
canônica. As tabelas da referência de GC32 são resolvidas pelo metadata do
driver, que já inclui cópias dessas definições; a auditoria percorre todos os
nomes da allowlist. Declarações explícitas redundantes foram removidas após
conferir esse caminho, sem mudar o contrato nem a cobertura da limpeza.

A retirada usa índices iniciados em root_generation e seek completo de PK,
com LIMIT antes da validação. Cada membro ainda precisa de controle tipado do
mesmo proprietário, geração, execução/tracking e contrato. Membro/controle
futuro, desconhecido, corrompido ou esquema sem índice é preservado e bloqueia
a página, não é adivinhado. A transação confirma exclusões e cursor juntos;
falha reverte ambos. Nenhum original, controle de captura, subscription,
pending, pause ou restore é removido. Geração ativa nunca é alvo.

O hash GC32 e seus históricos DONE não mudam. Apenas checkpoints PENDING/
WORKING conhecidos recebem GC33: índices/cursores anteriores conservam seu
significado; o antigo estágio final, com cursor vazio, entra na nova cauda.
Posição posterior ao fim, estado/protocolo futuro e cursor não vazio nessa
cauda não são reinterpretados. A expansão de schema pode adicionar os dois
índices novos a metadata de laboratório preexistente; não substitui definições
existentes. Instalação normal não repara índice posteriormente removido.

Isso ainda é a revisão **da feature**. Reconciliar a numeração/história com
as migrações20/21 já publicadas na main antes de qualquer pacote final.
Validação/cutover dos pais de source entre gerações, demais consumidores,
escala, UX e F5 continuam obrigatórios; nenhum rollout em VM é autorizado aqui.

Regressões locais desta integração, sem somar casos sobrepostos:

- `raw-lifecycle-migrations-gc-cutover-current.xml`:321 aprovados/1637,21s,
  SQLite e PostgreSQL, zero falhas/erros/skips; história preservada, upgrade
  repetível, cursores, cancelamento, aposentadoria e gates de cutover existentes.
- `raw-lifecycle-kernel-current.xml`:185 aprovados/414,83s, zero falhas/erros/
  skips; preparo/relay/scheduler/closure/lifecycle. Dois cenários WAL foram
  desmarcados; os planos de seek usam naturalmente os índices de geração entre
  10mil controles e10mil membros não relacionados, sem Sort/Seq Scan nem planner forçado.
- `raw-lifecycle-root-admission-readers.xml`:26 aprovados/748,21s, zero
  falhas/erros/skips; Root real com orçamento2s, prova até MATCH, promoção/GET
  READ ONLY, manutenção/retomada e compartilhamento de orçamento1/pacing.
- `raw-lifecycle-readonly-readers-isolated.xml`:60 aprovados/28,92s e9 skips
  de casos apenas PG na variante SQLite. As variantes PG desses casos rodaram.
  A fixture PG também isola a chave advisory por teste, pois o lock é global ao
  banco, não ao schema. A aplicação conserva sua chave/semântica de bloqueio.
- `raw-lifecycle-inactive-one-entity-financial.xml`:1 aprovado/48,30s, zero
  falhas/erros/skips; teste isolado de16 rodadas com inbox contínua e orçamento1
  conserva ambas as reservas financeiras originais (version%8==3/7), progresso
  genérico e ausência de pedido/preparo implícito. Não estava no filtro da
  integração anterior e foi executado separadamente, sem afrouxar a asserção.

Tentativas iniciais incompletas não são suítes verdes: expectativa de migração
fixada em80 foi corrigida para a revisão corrente; uma colisão entre processos
de teste levou à correção da fixture; uma seleção de kernel foi interrompida
antes das medições para corrigir o filtro WAL (que também atingia nomes walk).
Nenhuma suíte foi reiniciada só por timeout de observação. Durações de carga
concorrente são validação funcional, não benchmark de produção nem aceite F5.

XMLs finais terminais conferidos. Sintaxe, manifesto e `git diff --check`
válidos; nenhum serviço/VM/cloud ou configuração de produção foi alterado.

### Insumos reversos imutáveis do relatório de source (feature, schema82)

A união COW anterior guardava before-images de alterações, mas não todos os
vínculos LIVE efetivamente consumidos. Isso bastava para produzir o relatório
na captura original, não para reconstruir o mesmo ponto em outra geração após
mudanças/discovery. Novos marcadores v2 agora materializam cada vínculo lido
na mesma transação paga da página e de seu cursor; before-images existentes
nunca são substituídos. As linhas de dados conservam protocolo v1.

Após fechar os contextos, a fase `LINK_CERTIFICATE` percorre somente os insumos
congelados, em seek de PK com LIMIT e prazo Root compartilhado. Seu manifesto
guarda fronteira, cursor, contagem e hash encadeado; página/checkpoint e avanço
do produtor são atômicos. O documento final vincula esse fingerprint à sua
assinatura. Nenhum cálculo ou escrita nova é executado pelo GET público.

Leitura reversa de contexto fechado exige manifesto SEALED, produtor DONE e
cobertura concluída de cada fila solicitada. Só consulta aquela geração;
não infere zero para uma fila externa e não consulta LIVE, replay ou ledger.
Também confere por PK que cada fila consta dos insumos próprios congelados;
uma flag derivada inserida indevidamente não amplia essa cobertura.
Pontos legados de marcador v1 preservam sua assinatura/leitura anterior, mas
não são reinterpretados como evidência densa apta a reconstrução histórica.

Migração82 instala apenas a tabela vazia de manifestos; não refaz pontos,
ativa captura ou cria jobs/flags. GC34 acrescenta a tabela ao namespace e
desloca a cauda conhecida de GC33 preservando seus cursores raw não vazios.
Retenção de pontos v3 acrescenta o manifesto ao fim e preserva cursores v2.
Essa retenção também diferencia corretamente o marcador reverso (root próprio)
das linhas de dados (root NULL), preservando protocolos/formato futuros.

Este é um pré-requisito, **não a conclusão da validação/cutover de source**.
Ainda falta reconstruir e comparar os pais entre gerações, mantendo o último
inventário completo separado do parcial; demais consumidores e F5 continuam
no escopo. A revisão82 é exclusiva da feature e ainda precisa reconciliar sua
história com as migrações já publicadas da main antes do pacote final.

Evidência local terminal, sem somar execuções sobrepostas (XMLs em
`.worktrees/test-env`, não versionados):

- `prm-link-manifest-final-closed-inputs.xml`:32 aprovados/107,23s, SQLite/PG,
  sem falhas/erros/skips; captura, rollback após escrita, READ ONLY, manifesto
  adulterado, cobertura própria e retenção com formatos futuros.
- `prm-link-manifest-postgres-and-sqlite.xml`:145 aprovados/249,60s e4 skips
  apenas PG na variante SQLite; regressão dos vínculos/documentos/retenção.
- `prm-link-manifest-upgrade-real-cursors-final.xml`:4 aprovados/15,56s,
  SQLite/PG, sem falhas/erros/skips; upgrade repetível com cursores antigos.
- `prm-link-manifest-migrations-gc-sqlite-final.xml`:169 aprovados/194,78s,
  13 skips dependentes de PG nessa rodada sem URL; histórico/GC/cutover.
- `prm-link-manifest-real-root-and-migration.xml`:17 aprovados/918,44s,
  1 skip de fence apenas PG na variante SQLite. Root PG com orçamento2s até
  MATCH, promoção/GET READ ONLY/demote, dados/textos/séries nativos e último
  completo preservado durante rediscovery com ponto parcial separado.
- `prm-link-manifest-producer-consumers-sqlite-final.xml`:120 aprovados/
  325,47s e11 skips de cenários/fixtures PG; produtores e HTTP sem fallback.

As duas expectativas de fluxo antigo foram atualizadas sem afrouxar rollback
nem proteção de metadados futuros. Uma tentativa restrita ficou em epoll/futex
indefinido; somente seu processo diagnosticado foi interrompido. A repetição
fora da restrição passou, com diagnóstico de stack habilitado; não houve
reinício só por timeout. Todos os handles finais estão terminais. Durações
concorrentes não são benchmark/aceite F5. Nenhuma VM/cloud/main foi modificada.

### Núcleo de reconstrução histórica de source (feature, schema83)

`console_source_completion_replay` reconstrói um ponto selado no namespace
candidato fixo. A admissão lê o documento original íntegro, exige os vínculos
densos e registra um pin antes de copiar. Não copia totais, folds, séries,
curvas ou documentos derivados: páginas de PK copiam apenas os insumos
congelados temporais, contextos (incluindo dependências estrangeiras/tombstones)
e vínculos reversos. Mantém before-images inválidos não membros sem promovê-los
a dados válidos. Formato/protocolo desconhecido interrompe sem avançar a página.

Cada página e cursor são atômicos. A leitura de texto é limitada no SQL e o
lote respeita também envelope de2MiB; o prazo é o mesmo da unidade Root. Ao
final da cópia, o manifesto reverso é recalculado e comparado ao original.
Só então o produtor existente recomeça seus folds do zero em contexto selado
autorizado, sem ledger, membros atuais ou domínio. O único escalar histórico
semeado é a contagem de eventos de recuperação, vinculada ao documento original
verificado; ela ainda não dispõe de diário por evento nesse ponto antigo.

O timestamp de amostragem original é preservado; o source_version é rebased
para a versão inicial da candidata, não usado como data dos dados. A comparação
final exige igualdade dos folds completos, documento e série, inclusive quando
o DTO está indisponível e esconderia diferenças numéricas. Resultado MATCH não
aprova sozinho um cutover nem ativa leitor, assinatura ou SourceWatch.

O pin é consultado por índice parcial que ignora tentativas liberadas e ainda
protege protocolos futuros. Retenção aguarda30s enquanto esse pin estiver ativo,
sem consumir o limite de falhas ou exigir retry manual depois da liberação.
Liberação/cancelamento são decisões explícitas do proprietário; não apagam
insumos nesta primitiva. GC35 inclui os recibos no namespace da candidata e
traduz apenas GC34 conhecido/inacabado, preservando os cursores de cauda raw.
Migração83 instala metadata vazia, sem hooks, jobs, flags ou captura automática.

Ainda falta conectar o núcleo ao agendamento/pareamento da validação de geração,
cercar a identidade do pai público/política durante todo o par e publicar o pai
candidato com o estado CURRENT/WAITING/STALE correto (último completo separado
do parcial). Cancelar um par obsoleto precisa integrar sua limpeza por ponto;
esta primitiva só libera o pin e o GC do namespace é o caminho de limpeza já
coberto. Nada disso autoriza promover a feature, iniciar CSV ou tocar a VM.

Evidências terminais locais (XMLs em `.worktrees/test-env`, sem somar casos
sobrepostos):

- `prm-source-replay-two-second-final.xml`:15 aprovados/1 skip/95,38s,
  SQLite/PG, núcleo com2s por unidade, limiar de1 registro, reconexão,
  MATCH/MISMATCH, rollback após escrita/deadline, protocolo futuro, pin e
  migração inativa. Skip é plano PG na variante SQLite; PG usa naturalmente
  índice parcial entre10mil tentativas liberadas, sem Seq Scan/Sort.
- `prm-source-replay-core-current.xml`:103 aprovados/2 skips/174,07s,
  contextos/retenção/lifecycle SQLite/PG; skips são planos apenas PG na variante SQLite.
- `prm-source-replay-migrations-gc-sqlite.xml`:167 aprovados/2 skips/
  181,60s,139 desmarcados; migrações/GC/cutover em SQLite, não aprovação PG
  dos dois casos dependentes de fixture/URL nessa execução.
- `prm-source-replay-producer-readers-root-current.xml`:89 aprovados/
  1 skip/513,37s, SQLite/PG, vínculos/documentos/produtor comum e Root real
  até último completo/rediscovery/parcial/retorno CURRENT. Skip é apenas PG
  na variante SQLite. Nenhuma falha/erro nos quatro grupos finais.

As primeiras tentativas detectaram fechamento repetido de contexto já selado
e mudança da mensagem de recusa sem autorização. Ambas foram corrigidas sem
retirar rollback nem liberar leituras LIVE. Não houve reinício por timeout.
Todos os processos finais terminaram. Durações concorrentes são funcionais,
não baseline de VM, autorização de rollout ou aceite F5.

### Pai completo público e empacotamento do replay por tipo

A política já guardava o último ponto completo, mas um pedido manual parcial
ainda podia substituir seu snapshot público por um DTO indisponível. A
publicação agora preserva o pai assinado se existe last_generation completo,
inclusive contra uma tentativa contraditória de usar o mesmo UUID. Quando
nunca houve completo, o primeiro indisponível continua sendo publicado sem
inventar sucesso/totais. O teste de rediscovery do Root confere agora bytes e
metadados do snapshot público, além dos documentos privados e da inscrição.

A cópia de contextos passou a buscar um tipo por página, com envelope SQL
específico. O pior caso do perfil de source (800mil caracteres) não reduz
mais a duas linhas todos os lotes de objetos pequenos. Mantém2MiB, prazo
compartilhado e limite de entidades; perfis grandes conservam o limite menor.
O cursor (tipo,ID) preserva seu significado e ordem, sem mudança de schema.

Evidências terminais em `.worktrees/test-env`, sem somar sobreposições:

- `prm-source-history-preservation-packing.xml`:17 aprovados/1 skip/
  105,68s, SQLite/PG. Cópia de100 objetos por unidade, envelopes, MATCH/
  MISMATCH, rollback/reconexão/pin e guarda inicial. Skip é plano PG na variante SQLite.
- `prm-source-publication-parent-guards-final.xml`:63 aprovados/9 skips/
  34,01s, SQLite/PG; inclui último completo versus primeiro indisponível,
  tokens, assinaturas, READ ONLY e corridas. Skips são casos apenas PG na variante SQLite.
- `prm-source-public-parent-preserved-root.xml`:2 aprovados/174,68s,
  SQLite/PG, sem falhas/erros/skips; Root preserva literalmente o pai completo
  durante pedido parcial manual e volta a CURRENT com um novo completo.

A integração automática da comparação/cutover ainda está pendente. Estes
testes não promovem leitores, não concluem F5 e não autorizam VM ou CSV.

### Comparação automática de sources no rebuild (feature, schema84/GC36)

O coordenador `console_source_generation` integra o replay ao scheduler Root.
A semeadura inclui inscrições sem publicação anterior. Cada par fixa execução,
source, pai público assinado e política derivada; copia somente insumos selados
e recalcula o resultado no namespace candidato. Copia os interesses reversos
por PK, inclusive objetos ausentes. Nenhum GET inicia esse trabalho nem enumera
inventário; a candidata não executa em paralelo o driver comum de conclusão.

São preservados CURRENT/WAITING/DISABLED/BLOCKED, habilitação, diagnóstico,
falhas e prazo de retentativa. Revisões são rebased para a candidata conservando
se o último completo e a revisão capturada estavam atrasados. O timestamp de
amostragem e o hash do conteúdo público precisam permanecer iguais. Assinatura
válida com conteúdo diferente não basta. Publicação, prova MATCH e liberação do
pin original confirmam juntos; deadline após escrita desfaz a unidade inteira.

Mudanças de snapshot/política invalidam o par correspondente; um reset de
tentativa aciona limpeza por ponto paginada antes do novo replay. O recibo e o
pin só são removidos ao terminar a limpeza. Metadata/protocolos desconhecidos
não autorizam apagamento. Produtor BUILDING/DIRTY e broadcast pendente aguardam
com backoff local, sem aprovar ausência de último completo como zero.

`SOURCE_TRACKING_PENDING` indica proteção derivada ausente/desabilitada;
`SOURCE_POLICY_PENDING` exige completar uma rodada paga de invalidação de
provas por mudança da chave de assinatura ou do tracking. Instalação não
reativa um trigger administrativamente desabilitado; reparar conscientemente
essa lacuna antes de promover. A mudança da identidade de tracking força nova
comparação, inclusive depois do reparo. O fence de promoção usa somente SELECT,
sem precisar de orçamento de escrita ou produzir reparos durante a consulta.

Schema84 instala apenas controles derivados/trigger da política, sem mudar
flags nem criar jobs de source. Reseed SOURCE_WATCHES somente na execução Root
ativa com política conhecida; históricos e políticas futuras são preservados.
GC36 acrescenta duas tabelas e traduz apenas checkpoints conhecidos em curso,
preservando cursores de cauda e contratos DONE. A história de migrações 1–83
permanece intacta na feature; reconciliá-la com main20/21 ainda é obrigatório
antes de montar o pacote final. Nenhuma implantação/promoção em VM foi feita.

MATCH histórico deste coordenador não é o gate original independente para
ativar `source-completion`. A promoção explícita do leitor continua exigindo
seu fence original corrente. Séries ativas gerais, exportações grandes,
consumidores restantes, escala/UX e aceite F5 continuam abertos. A automação
CSV/PAR só começa após esse aceite, não após a conclusão deste componente.

Evidências terminais locais em `.worktrees/test-env` (sem somar sobreposições):

- `prm-source-generation-latest.xml`:32 aprovados/315,78s, SQLite/PG,
  zero skips/falhas/erros. Lotes de1 com2s por unidade, quatro estados,
  dependências ausentes, invalidação/limpeza, assinatura/tracking, publicação
  divergente mesmo assinada, deadline após escrita e política futura na migração.
- `prm-source-generation-root-final.xml`:2 aprovados/258,09s, SQLite/PG,
  sem skips/falhas/erros; Root real até READY/cutover, pai completo preservado
  durante rediscovery e política WAITING na nova geração.
- `prm-source-generation-regressions-final.xml`:188 aprovados/3 skips/
  260,85s,155 desmarcados, migração/GC/comparação/cutover em SQLite.
  Os skips dependem de PG nessa rodada e não são evidência PG.

As durações incluem concorrência local entre suítes; não são baseline de VM.

Recusa de protocolo futuro no par é escopada à source: mantém seus metadados e
insumos intactos, grava ERROR na comparação e não interrompe as outras famílias.
`prm-source-generation-future-pair-final.xml`:4 aprovados/26,60s,26 desmarcados,
SQLite/PG, zero falhas/erros/skips; inclui repetição do tracking, não somar casos.

Compatibilidade final de publicação/leitores e driver/inscrição Root:
`prm-source-generation-publication-watch-final.xml`,73 aprovados/9 skips/
632,29s, SQLite/PG, sem falhas/erros. Skips são casos exclusivamente PG na
variante SQLite; nenhum teste foi reiniciado por observação expirada. Todos
os handles desta etapa terminaram; XMLs locais preservados. Nenhuma flag de
produção ou main foi alterada.

### Captura restrita de throughput para sources ativas (feature, schema85/GC37)

`console_source_series_inputs` congela somente pertencimento e pacotes de
`transfer_lane_segments` e `transfer_lane_measurements`, além do limite de rede
aplicado no instante da captura. Usa o índice de propriedade já mantido pelo
Root, duas fronteiras de PK e primeiras imagens antes da troca de ledger/índice.
Não percorre `objects`, waves, fila, batches de decisões ou inventário nativo.
Um selo específico de throughput não é um contexto completo de conclusão e
não pode ser consumido como tal. Capturas simultâneas desse protocolo aguardam
um único head por namespace; os pontos já selados permanecem imutáveis.

Páginas e cursores confirmam juntos; limite de entidades e envelope de2MiB
também se aplicam quando um chamador pede uma página maior. Mudanças de source,
exclusões, alterações de timestamps e inserções tardias abaixo da fronteira
conservam o ponto original. Before-image corrompida/admissão excedida aborta só
a captura, sem publicar aproximações nem impedir o processamento operacional.
Protocolos desconhecidos são preservados. Leitura selada não escreve/repara.

O kernel `console_source_series` passou a registrar `input_kind` explícito:
`completion` mantém o contrato antigo e é o default dos jobs já existentes;
`throughput` exige o selo restrito. Protocolo desconhecido ou tentativa de
reinterpretar um job existente é recusado. A aritmética permanece a mesma:
último segmento positivo por fila, intervalo válido, medidas como autoridade,
reconstrução identificada e cap somente na reconstrução. Zero continua sem
limite, inclusive no contrato congelado; histórico vazio legítimo não é erro.

Schema85 cria tabelas vazias e acrescenta a coluna com default constante; não
cria jobs/inscrições, flags, triggers operacionais nem inicia backfill. GC37
acrescenta as tabelas privadas e traduz apenas os cursores conhecidos em curso,
sem reinterpretar cauda raw nem modificar contratos DONE/história de versões.

Esta é a fundação do consumidor ativo, não sua entrega: ainda implementar
driver pago/coalescimento de invalidações, todas as resoluções do contrato
24–360, publicação/frescor/retenção e prova independente, integração HTTP/UX e
rebuild/rollback antes de promoção. Não reduzir a API a180, iniciar trabalho por
GET ou usar a ausência do novo pai como autorização de fallback pesado em uma
família promovida. O endpoint legado ainda não foi trocado neste checkpoint.
Demais consumidores, exportações grandes, escala e F5 continuam no escopo;
reconciliar a história privada com main20/21 antes do pacote final. Sem VM/cloud,
sem início da automação CSV/PAR e sem alteração da main.

Evidências finais locais, preservadas em `.worktrees/test-env` (não somar
casos sobrepostos entre rodadas):

- `prm-series-inputs-two-second-final.xml`:26 aprovados/105,49s, SQLite/PG,
  zero skips/falhas/erros. Captura e kernel em unidades de2s/lotes de1 com
  reconexão; mesma aritmética nativa em24/180/360, source DISCOVERING, mudanças
  concorrentes, prazo após escrita, selos imutáveis/leituras sem escrita,
  limite zero/histórico vazio e hook real do Root antes da troca do ledger.
- `prm-series-inputs-natural-plan.xml`:1 aprovado/1 skip/4,68s,
  24 desmarcados. EXPLAIN da consulta realmente emitida no PostgreSQL,
  entre10mil registros de outra source: índice natural de pertencimento,
  sem Seq Scan/Sort ou flags forçando índice. Skip é variante SQLite.
- `prm-series-inputs-and-kernel.xml`:77 aprovados/1 skip/214,88s, SQLite/PG,
  compatibilidade da série existente e primeiros casos do novo protocolo.
  Skip é evidência do planner PG na variante SQLite.
- `prm-series-inputs-migration.xml`:8 aprovados/54,09s, SQLite/PG, zero
  skips/falhas; história/flags/jobs antigos e futuros preservados, upgrade
  idempotente e tradução de cursores GC36/37 sem criar trabalho.
- `prm-series-inputs-regressions.xml`:167 aprovados/2 skips/216,79s,
  139 desmarcados, migração/GC/cutover SQLite. Skips exigem URL PG nessa rodada.
- `prm-series-inputs-root-regressions.xml`:49 aprovados/55,75s, SQLite,
  aplicação/integração ordinária do Root, zero skips/falhas.
- `prm-series-inputs-source-rebuild-compat.xml`:2 aprovados/265,55s,
  SQLite/PG, zero skips/falhas; rebuild/cutover mantém último completo e WAITING.

A primeira asserção de SQL confundia o ledger aplicado necessário com tabelas
operacionais: foi corrigida para inspecionar os tipos de entidade realmente
lidos e proibir os históricos/inventário originais, sem retirar cobertura de
concorrência nem recusar a inspeção SQL. Todos os handles finais terminaram,
sintaxe/manifesto/diff válidos. Durações concorrentes não são baseline de VM
ou aceite de escala/UX/F5. O endpoint público ainda não foi migrado.

### Produtor privado de throughput e continuação Root (feature, schema86/GC38)

A inscrição exata por source agora cria somente DIRTY; o Root captura os dois
históricos uma vez e continua todas as resoluções inteiras de24 a360, não só180.
Os intervalos/medidas normalizados de24 são compartilhados como insumo selado,
sem copiar pacotes para cada resolução. Com até24 evidências, os bins de todas
as resoluções são matematicamente iguais e podem ser referenciados; histórias
maiores continuam sendo rebinadas exatamente. Depois da publicação privada,
eventos temporários de varredura de workers são apagados em páginas antes de
avançar a resolução. Bins e insumos canônicos continuam disponíveis.

O produtor avança múltiplos passos pagos até gastar sua cota de entidades/prazo,
com cursor e efeitos atômicos por savepoint. Expiração após escrita reverte a
página, não aprova um pai parcial. Não repete um ponto em curso quando chegam
novas mudanças: agrega a revisão desejada e começa outro depois de concluir.
Alterações relevantes de ambos os owners invalidam a inscrição; fanout/config
global percorre uma rodada finita com cursor que não reinicia a cada mudança.

Há justiça entre captura, publicação, invalidação global e retenção. A reserva
de fontes usa um contador durável módulo3 em slots/8 quando este produtor tem
trabalho, deixando oportunidades para cada família antiga potência-de-dois;
alternância simples poderia roubar permanentemente o slot/16 de arquivos.
Conclusão e throughput alternam com contador próprio, não com a paridade fixa
do slot Root. A contabilidade devolve source_series_processed separado da
conclusão. Ambos continuam usando o orçamento e barreira de manutenção comuns.

Captura ocupada por outra source espera sem gastar falhas. Três falhas
consecutivas bloqueiam só a inscrição, preservando diagnóstico sanitizado e
últimos pais. Pausar libera sua captura aberta, não remove versões publicadas.
Pontos antigos aguardam carência e todos os ponteiros antes de coleta por PK;
geração ativa, último completo, pais e captura em curso protegem os insumos.
Protocolos futuros/bloqueios incompatíveis são preservados, nunca adivinhados.

Comandos ilustrativos **somente em ambiente local autorizado desta feature**;
não executar na VM como parte deste checkpoint:

```sh
PYTHONPATH=. python3 scripts/console-read-models.py watch-source-throughput --source-id 1 --confirm
PYTHONPATH=. python3 scripts/console-read-models.py source-throughput-status --source-id 1
PYTHONPATH=. python3 scripts/console-read-models.py unwatch-source-throughput --source-id 1 --confirm
```

Status é somente leitura e não calcula/inscreve; desabilitar não cancela cópia,
restore ou discovery. Diagnóstico global lista no máximo20 controles por
categoria, sem totais crescentes nem corpos de séries. Schema86 cria metadata
vazia e referência opcional de base nos jobs existentes, sem flags/jobs/hooks
operacionais automáticos. GC38 traduz somente checkpoints antigos conhecidos;
história anterior e protocolos futuros continuam intactos.

**Não é rollout do gráfico:** pais ainda são privados. Faltam envelope público
assinado, frescor, comparação independente corrente, ponte Root de geração,
controle de retry de broadcast/retenção bloqueados e integração HTTP/UX antes
de promoção. `SOURCE_SERIES_GENERATION_PENDING` impede substituir uma geração
com inscrições/pais privados enquanto a ponte não existe; não contornar apagando
controles para obter READY. Migração de geração deve reconstruir/parear o ponto
finito e transportar política, não copiar DTOs nem perder a intenção da source.
Escala/latência de toda a matriz exige ensaio representativo; testes locais não
são baseline. O endpoint legado permanece inalterado e não há família pública
promovível nesta etapa. Grandes exportações, demais consumidores, reconciliação
de schema com main20/21 e F5 continuam abertos; CSV continua após o gate.

Evidências terminais locais em `.worktrees/test-env`, sem somar sobreposições:

- `prm-series-driver-current-final.xml`:50 aprovados/387,61s, SQLite/PG,
  zero skips/falhas/erros. Matriz inteira24–360 comparada à aritmética nativa,
  Root real até CURRENT e novo ponto por alteração aplicada, compartilhamento/
  rebinning, pausa, coalescimento, broadcast contínuo, quota justa, limite entre
  páginas, isolamento de source, publicação atômica, coleta e migração/CLI.
- `prm-series-driver-metadata-readers.xml`:3 aprovados/7,07s,
  46 desmarcados, SQLite/PG e CLI. Casos adicionais de status/diagnóstico READ
  ONLY, sem corpos históricos, totais, escrita ou início do ponto enfileirado.
- `prm-series-driver-future-parent.xml`:2 aprovados/5,58s,28 desmarcados,
  SQLite/PG; pai de protocolo futuro preservado e inscrição bloqueada.
- `prm-series-shared-inputs-compat.xml`:88 aprovados/2 skips/233,49s,
  SQLite/PG; kernel/captura existentes. Skips são planos PG na variante SQLite.
- `prm-series-driver-core-latest.xml`:237 aprovados/3 skips/309,21s,
  155 desmarcados, Root/migração/GC/validação/cutover SQLite. Skips dependem
  de PG nessa rodada, não são evidência PG.
- `prm-series-driver-default-cutover-compat.xml`:2 aprovados/290,77s,
  SQLite/PG sem skips/falhas/erros, Root/rebuild de conclusão sem inscrições de
  throughput continua promovível. Com inscrição, teste READ ONLY recusa perda
  de política até a ponte; essa ponte continua tarefa obrigatória, não entregue.

A rodada anterior de quota múltipla detectou um deadline entre a checagem do
loop e a entrada da próxima página; agora encerra a cota preservando as páginas
anteriores, sem aumentar o prazo e sem escrever diagnóstico falso de falha.
Rollback após publicação continua coberto. O teste de pausa foi ajustado para
parar explicitamente uma captura aberta com lote1: com cota100 ela já podia
estar legitimamente selada e seu selo não deve ser desfeito. Não foi removida
a proteção de selos ou de prazo. Todos os handles finais terminaram e os XMLs
foram preservados; sintaxe/manifesto/diff válidos. Durações com concorrência são
evidência funcional, não baseline/aceite de escala. Sem main/VM/cloud/flags.

### Certificado denso e replay dos insumos de throughput (feature, schema87/GC39)

O checksum do gráfico não prova que todos os insumos congelados foram
preservados: uma medida de taxa zero, uma ausência ou uma imagem de outro owner
pode desaparecer sem alterar os pontos exibidos. `console_source_series_seals`
acrescenta uma cadeia SHA-256 sobre **todas** as linhas armazenadas e o cabeçalho
semântico (source, horário, fronteiras e limite). Namespace/revisão são
endereços do replay; a identidade do certificado os verifica separadamente.
Essa prova é de completude da cópia congelada, não comparação independente
contra tabelas nativas e não evidência de conclusão da source.

Após enumerar os dois históricos, a captura entra em `CERTIFYING` e libera sua
cabeça, permitindo que outra source congele seu ponto. A certificação usa seek
de PK, pacotes de até8192 bytes e páginas de até2MiB/256 entidades, respeitando
o prazo compartilhado. Publica `SEALED` no certificado e na captura na mesma
transação. Cancelar uma certificação não libera a cabeça de outro dono. Selos
legados `seal_version=0` continuam legíveis, sem certificação implícita por GET
ou startup; um replay não os aceita como prova densa.

`console_source_series_replay` admite apenas ponto original certificado,
registra um pin antes da cópia e transporta somente os insumos por páginas
pagas. Não copia bins, pais ou respostas. Na candidata, recalcula a cadeia e
exige igualdade de contagem, digest e cabeçalho semântico. Perda ou alteração
que não afeta o gráfico ainda resulta em `MISMATCH`; o ponto permanece
`ABORTED`, sem autorização ao kernel. `MATCH` permite reconstrução numérica
posterior, não promoção pública. Deadlines revertem página/cursor e a liberação
do pin; protocolo futuro é preservado e protege conservadoramente o original.
O índice parcial de pins exclui recibos conhecidos já liberados/cancelados.

A retenção por ponto inclui o certificado antes do cabeçalho e respeita pins.
O upgrade traduz apenas intents conhecidos inacabados: insere o certificado
antes do cabeçalho sem reinterpretar cursores. GC39 adiciona certificado/replay
à allowlist e desloca somente as posições conhecidas da cauda GC38, mantendo
cursores compostos. A migração87 é expand-only/inativa, preserva a história1–86,
os pontos legados e todos os controles/flags; não inscreve sources nem lê o
inventário para backfill.

Ainda obrigatórios: coordenar política/pais e todas as resoluções durante a
troca de geração (inclusive referências a pontos distintos), invalidar provas
por source, reconstruir/publicar e fazer rollback; substituir só então a guarda
temporária `SOURCE_SERIES_GENERATION_PENDING`. Permanecem assinatura/frescor,
prova nativa independente, recuperação administrativa, HTTP/UX, consumidores
restantes, artefatos grandes, reconciliação com main20/21, escala e aceite F5.
Não há promoção de leitor, atualização de VM ou início da automação CSV.

Evidências locais desta etapa (XMLs preservados em `.worktrees/test-env/`):

- `prm-series-seals-replay-coverage-final.xml`:35 aprovados/1 skip/58,68s,
  SQLite/PG; deleção/edição de insumos sem alteração numérica, rollback e pins.
  Skip é plano PG na variante SQLite; variante PG usa índice natural entre10mil
  recibos liberados, sem Seq Scan/Sort nem forçar planner.
- `prm-series-seal-migration-final.xml`:2 aprovados/17,61s, SQLite/PG,
  história1–86, controles inalterados, selos legados, GC/retention conhecido/futuro.
- `prm-series-dense-natural-plans.xml`:1 aprovado/1 skip/5,47s,22 desmarcados;
  cópia e certificação usam PK do ponto exato entre10mil imagens estrangeiras,
  plano PG natural sem Seq Scan/Sort; skip somente na variante SQLite.
- `prm-series-dense-generation-regressions.xml`:169 aprovados/1 skip/256,45s,
  143 desmarcados, migração/GC/validação/comparação de source em SQLite.
  Skip necessita PG para corrida de projeções; não atribuir cobertura PG.
- `prm-series-dense-driver-root-final.xml`:84 aprovados/1 skip/605,31s,
  SQLite/PG, produtor/captura, todas as resoluções24–360, Root real, CLI,
  upgrades85/86 até87, retenção, coalescimento, prazos e isolamento de fontes.
  Skip é plano PG na variante SQLite. Nenhuma falha ou erro nesses grupos.

Grupos preliminares sobrepostos não são somados; ensaios concorrentes não são
baseline de desempenho nem aceite operacional. Todos esses handles chegaram
a resultado terminal; sintaxe, manifesto e diff conferidos. Somente feature.

### Produtor da matriz histórica da candidata (feature, schema88/GC40)

`console_source_series_generation` mantém um par exato por source, referências
por resolução e um mapa de pontos. Sources desabilitadas ou bloqueadas podem
conservar pais de vários pontos: cada referência é reconstruída do respectivo
input certificado, sem usar um gráfico antigo como resposta candidata. O mapa
evita recapturar o mesmo ponto a cada resolução e transporta os ponteiros da
política. Ausência de pai não vira um gráfico zero; uma matriz `CURRENT`
incompleta é recusada. Todos os limites24–360 continuam contemplados.

As fases pagas são `WAITING`, `REFERENCES`, `INPUTS`, `MATRIX`, `POLICY`,
`VERIFY` e `RELEASE`; `CLEANUP` desfaz o par em páginas. A captura que já está
em execução precisa terminar antes de congelar a política. O replay denso é
reutilizado para os insumos; o kernel reconstitui a base24 e faz rebinning exato
nas demais resoluções. Intervalos/medições canônicos são compartilhados; os
eventos temporários da base e de cada resolução usam cursores duráveis na poda.
O pai candidato só é escrito após recomposição e igualdade de checksum/horário
com a referência congelada. Versões internas são rebaseadas preservando
captura ausente, lacuna de atualização e estado `DISABLED`/`BLOCKED`/`DIRTY`/
`CURRENT`; o pai nunca alega revisão maior que a de seus insumos candidatos.
Falhas, mensagem sanitizada e prazo de retomada da política são preservados.

O ponto de partida, a revisão candidata e o pin nascem na mesma transação;
publicação/poda/cursor também respeitam o prazo compartilhado. O cancelamento
remove somente os pais/política pertencentes ao par, libera cada pin e agenda
retenção do ponto candidato. Protocolos futuros são recusados e preservados.
GC40 inclui as três tabelas derivadas e traduz cursores conhecidos GC39 sem
alterar a história anterior. A expansão88 não cria pares/inscrições nem ativa
flags, leituras ou captura nativa. Também instala o índice do scheduler.

O Root não pode procurar um job saudável varrendo indefinidamente jobs retidos
ou em backoff. A seleção privada faz duas buscas indexadas para cada um dos
quatro estados: sem prazo e prazo vencido, cada uma com `LIMIT1`. O menor
`last_served` dos até oito candidatos recebe uma unidade. Progresso saudável
remove o backoff vencido e volta à rotação normal. Ao encontrar uma source
retida por um par da reconstrução atual, o Root apenas atualiza sua posição e
cede a vez; não inicia nova captura nem apaga seu histórico de falhas. Outras
sources e os pontos finitos já em curso não são globalmente suspensos.

**Gate ainda aberto:** este é o produtor privado, não o coordenador final de
validação. `SOURCE_SERIES_GENERATION_PENDING` permanece mesmo após seu `DONE`.
Faltam registro/seeding/serviço no validador Root, tracking por source com
invalidação de tentativas (inclusive reparo de tracking), publicação do MATCH
atômico e prova READ ONLY final de cutover/rollback. Pontos legados sem selo
denso e capturas `ABORTED` ainda exigem uma estratégia de recuperação/transportes
sem inventar prova; não foram liberados por este produtor. Ainda faltam envelope
público/frescor/prova nativa independente, HTTP/UX, controles administrativos,
demais consumidores/artefatos grandes, história main20/21, escala e aceite F5.

Evidências locais desta etapa (XMLs em `.worktrees/test-env/`): produtor e
migração24 aprovados/191,37s, `prm-series-matrix-producer-bounded-final.xml`;
rebase/admissão4 aprovados/13,82s, `prm-series-matrix-rebase-final.xml`;
rebinning com33 amostras2 aprovados/37,26s, `prm-series-matrix-rebin-final.xml`.
SQLite/PG, sem skips/falhas nesses grupos. Metadados/GC/migração SQLite:
133 aprovados/176,91s,112 desmarcados, `prm-series-matrix-metadata-regressions.xml`.
Regressão integrada final39 aprovados/1 skip/654,92s, SQLite/PG,
`prm-series-matrix-driver-root-final.xml`, incluindo Root real, novas capturas,
coalescimento, retenção, scheduler e upgrades; skip é planner PG na variante
SQLite. Plano natural final entre10mil jobs futuros e hold por source:
3 aprovados/1 skip/7,64s,56 desmarcados,
`prm-series-matrix-fast-scheduler-final.xml`, sem Seq Scan/Sort na variante PG.
Grupos preliminares e repetidos não são somados. Um ensaio amplo anterior
registrou NameError de fixture por asserção mal posicionada; corrigida e
revalidada na rodada final, sem remover a cobertura de coalescimento. Todos
esses handles terminaram; tempos concorrentes não são baseline operacional.

### Validação Root por source da matriz histórica (feature, schema89/GC41)

`console_source_series_validation` integra o produtor ao serviço já existente
de reconstrução. Um head por candidata pagina inscrições e referências de
pais dos dois namespaces por PK, sem inventário. A admissão registra provas no
inbox `ui/source-throughput`; até terminar essa cobertura e validar a política
de tracking, o gate permanece fechado. A cada três turnos de validação há uma
reserva para a família; as demais famílias continuam atendidas. A source
selecionada usa a cota restante em páginas com savepoint e prazo compartilhado.
Desse modo fases baratas não desperdiçam uma passagem inteira do Root.

Somente tabelas derivadas de inscrições/pais recebem triggers. Mudança de pai,
owner, configuração, captura ou frescor invalida a source exata com tentativa0.
Um incremento do contador desejado que mantém a mesma captura desatualizada
não força reconstrução do gráfico; heartbeat/cursor tampouco. A candidata pode
coalescer tráfego enquanto a matriz congelada é verificada: preserva-se a lacuna
sem atribuir revisão mais nova que seus inputs ao pai reconstruído. O rebase
conserva captura/estado/falhas/prazo, normalizando somente endereços de revisão
e cursores inertes de políticas que não executam PRUNING.

O coordenador bloqueia a linha scoped do inbox com `FOR UPDATE` **antes** das
escritas candidatas. Os triggers também invalidam essas próprias escritas;
somente a tentativa admitida é restaurada na mesma transação. Não há flag
persistente de bypass. Um escritor concorrente espera a conclusão da unidade
e depois invalida a prova, sem que essa alteração seja apagada pelo Root.
MATCH e DONE só se tornam duráveis juntos; deadline após a escrita reverte os
dois e mantém a tentativa anterior pendente. Reparo de trigger, mudança de
tracking/base ou da chave de assinatura troca o witness e reencaminha provas em
páginas finitas. Pares antigos são cancelados/retidos antes de um novo ciclo.

O serviço busca um único ID não confirmado no índice parcial
`ix_console_validation_unmatched` e só então inspeciona status/backoff. Não
filtra muitas linhas de outro status para achar trabalho. Cursor durável faz
rotação por source; estado futuro é preservado, contabiliza uma rotação e não
vira MATCH. O gate READ ONLY consulta o mesmo índice e fecha inclusive para
estados desconhecidos, sem carregar pais/inputs nem precisar de token escritor.
Pode liberar outras comparações enquanto a família trabalha, mas não cutover
final antes de todos os seus checks confirmarem. O helper conservador antigo
do produtor permanece diagnóstico privado; a entrada real de cutover passou
ao novo validador, não ignora inscrições existentes.

A migração89 instala metadados/índice e triggers derivados, não inscrições,
pares, flags ou captura nativa. GC41 inclui heads/tentativas de namespace;
tracking global/chaves permanecem fora da limpeza de namespace. Contratos e
cursores anteriores são traduzidos explicitamente; revisões1–88 preservadas.

**Não confundir os gates:** MATCH histórico prova reconstrução dos pontos já
congelados. Não autoriza o leitor público sem envelope/frescor e comparação
nativa independente. Ainda há recuperação/transporte de pontos legados sem
prova densa ou ABORTED, controles administrativos, HTTP/UX, consumidores e
artefatos grandes, reconciliação com main20/21, escala e aceite F5. Nenhuma VM
foi alterada e a automação CSV continua aguardando esse aceite.

Evidências finais locais (XMLs preservados em `.worktrees/test-env/`):

- `prm-series-scoped-validation-current-final.xml`:28 aprovados/2 skips/
  220,98s, SQLite/PG, validador/migração. Skips são lock e plano PG na variante
  SQLite; variantes PG aprovadas. Inclui repair/rotação, pause/freshness, erros
  futuros, owner antigo/novo, deadlines e preservação de tentativas.
- `prm-series-scoped-validation-root-compat-final.xml`:4 aprovados/559,57s,
  SQLite/PG sem skips/erros. Root real mantém resumos durante redescoberta e
  reconstrói matriz pausada; falha transacional reverte a troca e a promoção
  seguinte preserva dados/horários/política. Não foi provocado rollback em VM.
- `prm-series-scoped-validation-producer-compat.xml`:12 aprovados/263,82s,
  16 desmarcados, SQLite/PG;337 resoluções, pontos mistos, estados/rebinning/
  cancelamento após ajuste de coalescimento, sem skips/falhas.
- `prm-series-scoped-validation-fairness-key.xml`:4 aprovados/41,20s,
  28 desmarcados, SQLite/PG; outra source termina enquanto a primeira ainda
  reconstrói a matriz e rotação de chave exige witness novo.
- `prm-series-scoped-validation-index-locks-final.xml`:4 aprovados/2 skips/
  38,13s,22 desmarcados, SQLite/PG, planos naturais entre10mil provas e corrida
  real com unidades de2s. Sem Seq Scan/Sort; skips são exclusivamente PG.
- `prm-series-scoped-validation-regressions.xml`:188 aprovados/3 skips/
  412,09s,155 desmarcados, regressões SQLite de migração/GC/validação/cutover.
  Skips exigem PG para corridas; não atribuir essa cobertura a esta rodada.

Grupos parcialmente sobrepostos não são somados. O primeiro teste de repair
retornava cedo ao ver o MATCH antigo, antes do reset reservado: agora também
aguarda o fence sem pendências. O código da guarda não foi relaxado. A consulta
de serviço também foi simplificada após EXPLAIN real escolher o índice parcial,
em vez de forçar planner ou aceitar pós-filtro arbitrário por status. Handles
terminais e checks locais válidos; tempos concorrentes não são baseline F5.

### Pais assinados de throughput (feature, schema90/GC41)

O produtor contínuo e o reconstrutor histórico assinam o pai existente por
source/resolução, sem duplicar seu corpo. A assinatura inclui namespace,
geração Root, ponto congelado, revisão de entrada, datas, checksum do corpo,
versão publicada e época da chave. Somente a transação Root admitida pode
produzi-la. Na reconstrução, a assinatura usa o contexto candidato; publicação,
avanço da versão candidata e checkpoint permanecem na mesma unidade atômica.

O leitor interno faz uma busca exata pela PK e limita o texto no SQL antes de
validar MAC, checksum e formato. Não acessa insumos/histórico nem precisa de
token escritor. Chave rotacionada, assinatura ausente/incompleta/futura,
identidade adulterada ou versão à frente do Root são indisponibilidade, não
motivo para recalcular/reparar na leitura. O produtor preserva pais de protocolo
ou versão de assinatura futuros, em vez de sobrescrevê-los.

Migração90: quatro campos anuláveis na tabela existente, sem backfill,
assinatura retroativa, inscrições ou alteração das flags. Os triggers derivados
v2 passam a invalidar também mudanças de data e metadados de assinatura; a
troca da época exige reset paginado das provas anteriores. Somente os triggers
v1 conhecidos são aposentados. Tracking de protocolo desconhecido é preservado
e não recebe uma alegação de compatibilidade. Histórico1–89 não é reescrito.

**Ainda não é o leitor público:** o endpoint legado de throughput permanece
inalterado. Assinatura não prova igualdade nativa. Faltam a referência original
independente do mesmo ponto, o contrato de frescor e a integração HTTP/UX antes
da inscrição/promoção dessa família; demais pendências integrais e gate F5
continuam válidos. Não há autorização implícita de update da VM.

Evidências locais finais, preservadas em `.worktrees/test-env/`:

- `prm-series-signed-parents-migrations.xml`:44 aprovados/225,63s,
  SQLite/PG, leitura assinada e migrações86/89/90, inclusive tabela legada
  realmente sem os novos campos e tracking de protocolo futuro.
- `prm-series-signed-generation-validation-fixed.xml`:58 aprovados/2 skips/
  561,14s, SQLite/PG, matrizes históricas e validador scoped integrais.
- `prm-series-signed-driver-guards.xml`:35 aprovados/1 skip/531,68s,
  SQLite/PG, produtor contínuo, invalidação de prova por metadado assinado e
  manifesto. Skips dos dois grupos são locks/planos PG na variante SQLite;
  as variantes PostgreSQL passaram.
- `prm-series-signed-parents-real-root.xml`:4 aprovados/456,70s,
  SQLite/PG,337 resoluções, reconstrução pausada, rollback da troca e promoção
  seguinte com assinatura verificada por resolução.
- `prm-series-signed-future-parents.xml`:4 aprovados/27,39s, SQLite/PG;
  protocolo ou assinatura futura não são sobrescritos.
- `prm-series-signed-candidate-version-rollback.xml`:2 aprovados/13,44s,
  SQLite/PG; deadline reverte também a nova versão de publicação candidata.
- `prm-series-signed-native-shape-fixed.xml`:6 aprovados/3,27s,
  36 desmarcados; formato mantém a referência matemática nativa para dados
  vazios, intervalos degenerados/adjacentes, medições e bytes grandes.

Grupos sobrepostos não são somados; tempos concorrentes não são baseline F5.
A primeira execução de integração rejeitou corretamente o contexto ativo no
bind candidato: corrigido o contexto, sem relaxar a barreira de namespace.

### Comparação original e leitor de throughput (feature, schema91/GC42)

O produtor continua único, na lane Root existente. A migração91 acrescenta
somente a tabela vazia `console_source_series_references` e guards em tabelas
**derivadas** de inscrições/pais. Não instala captura de dados AWS/OCI, não
inscreve sources, não agenda comparações e não ativa leitores. A tradução GC41
para42 preserva cursores tipados conhecidos; contratos futuros permanecem
intactos. O tracking compartilhado muda quando um guard precisa de reparo,
invalidando provas anteriores, inclusive as scoped da reconstrução.

Depois de uma captura original completa, com sua closure operacional corrente,
o operador pode solicitar comparação explícita de uma source. O comparador
reutiliza o diário ORIGINAL; não utiliza inputs/bins/pais do produtor como
oráculo. Os337 valores de resolução24..360 precisam conferir integralmente,
inclusive metadados e intervalos vazios. A referência180 só é reutilizada se
a cardinalidade real couber nas duas resoluções; caso contrário o kernel
original independente reconstrói a resolução exata em páginas pagas. Resultado
MATCH depende da mesma requisição original, revisão/captura do produtor, chave
de assinatura e época dos guards durante todo o trabalho.

Comandos administrativos de laboratório (não executá-los na VM sem a janela
combinada; preparar a captura/closure original e a inscrição de throughput
pelos procedimentos anteriores primeiro):

```sh
PYTHONPATH=. python3 scripts/console-read-models.py compare-source-throughput --source-id ID --confirm
PYTHONPATH=. python3 scripts/console-read-models.py source-throughput-comparison-status --source-id ID
PYTHONPATH=. python3 scripts/console-read-models.py cancel-source-throughput-comparison --source-id ID --confirm
PYTHONPATH=. python3 scripts/console-read-models.py validate-panel --panel source-throughput --scope-id ID --confirm
PYTHONPATH=. python3 scripts/console-read-models.py promote-panel --panel source-throughput --scope-id ID --confirm
PYTHONPATH=. python3 scripts/console-read-models.py demote-panel --panel source-throughput --scope-id ID --confirm
```

As flags são exatas por source, sem promoção global. A admissão verifica MATCH
das337 resoluções e o fence original vivo duas vezes, sob lock/prazo curtos,
antes de confirmar a flag. Demotion dispensa prova. Não pausa transferências ou
solicita outra captura automaticamente para estabilizar uma referência.

O GET `/api/sources/{id}/throughput-samples?buckets=24..360` promovido lê apenas
um pai limitado em bytes e verifica sua assinatura. Lê ainda metadados fixos de
política, frescor e pendências originais. Não consulta histórico, inventário,
settings operacionais ou bins privados. Pai ausente/incompatível resulta em503
com Retry-After; não há fallback para o cálculo original após promoção. A
família desligada mantém o comportamento legado até a admissão explícita.

O contrato legado da série permanece, acrescido de `throughput_publication` e
`read_model`: ponto, revisão de inputs, observação, consolidação, versão e
motivos de desatualização. Mudança de política/dados conserva a publicação
anterior como STALE. Alteração concorrente de pai/chave/Root/escopo/flag impede
retornar uma resposta misturada. O GET não instala/repara guards nem avança
comparação ou consolidação. A extração do probe raw é compartilhada com o
leitor de conclusão existente, mantendo sua semântica de frescor.

O gráfico apresenta a referência temporal em aviso no fluxo, inclusive quando
a série validamente não tem amostras. Atualizar só relê uma publicação; falha
mantém o desenho aberto. Serial e cancelamento descartam respostas tardias.
SSE anuncia série nova sem substituir a aberta. A série embutida no relatório
final continua no ponto histórico do próprio relatório, sem segundo GET.

Validação encerrada nesta rodada: comparação/migrações26 aprovados/764,95s
(`prm-series-original-matrix-current-final.xml`); compatibilidade original109
aprovados/2 skips/293,58s (`prm-series-original-reference-kernel-compat.xml`);
HTTP/fences/planos24 aprovados/4 skips/15,94s
(`prm-series-http-fences-plans.xml`); Chromium8 aprovados/11,61s
(`prm-series-http-browser-correct-fixture.xml`). Skips são checks PostgreSQL
nas variantes SQLite. Fixtures matemáticas não provam o fence operacional;
integração Root real e regressões amplas seguem separadas. Tempos concorrentes
não são baseline F5. XMLs locais não são incluídos no artefato de produção.

Foi identificado no ensaio integrado um erro de composição de savepoints: um
burst interno inteiro podia ser desfeito pela verificação de prazo da página
externa, impedindo progresso durável. O driver agora admite uma página por
savepoint e continua o burst no nível próprio. Exaustão de prazo da captura
original também é yield, não falha de input/backoff. Testes determinísticos
SQLite/PG comprovam rollback apenas da página final e preservação das anteriores
(`prm-series-root-page-budget.xml`,2 aprovados/3,60s;
`prm-original-reference-deadline.xml`,2 aprovados/3,57s). A primeira tentativa
Root falhou antes da matriz; a diagnóstica foi interrompida após confirmar falta
de avanço decorrente do savepoint, não por simples expiração de observação.
Nova execução real está pendente; não confundir o leitor implementado com
aceite integrado, F5 ou autorização para publicar a feature em main.

Complemento final HTTP/diagnóstico:32 aprovados/4 skips/20,85s,
`prm-series-http-final-status.xml`, incluindo a rota ASGI real, cabeçalhos de
frescor/no-store, limites24..360, VIEWER e as duas regressões de prazo. O status
por source agora apresenta a flag real do leitor, independente da inscrição do
produtor; diagnóstico de20 sources faz um IN limitado nas suas flags, com
`readers_scope=DISPLAYED_SOURCES_ONLY`, sem sugerir um total global falso.
CLI de inscrição/comparação/promoção:48 aprovados/3,15s,
`prm-series-comparison-rollout-cli.xml`. Grupos parciais anteriores não são
somados. Integração Root atual e regressões amplas continuam sendo gates próprios.

Rodada integrada final encerrada: `prm-series-native-http-root-final.xml`,
1 aprovado/1 desmarcado/1058,69s, PostgreSQL real. Cobre todas337 resoluções,
fence original sem stub, promoção, leitura HTTP disponível, WRITE original
invalidando a prova antes de apply, STALE com série antiga preservada, ausência
de tarefas novas e despromoção. Não é benchmark nem aceite F5. A regressão ampla
parou com192 aprovações/1 skip/2 falhas; a fixture de upgrade manual de limpeza
precisava chamar a nova tradução GC41→42. Corrigida sem relaxar a guarda;
`prm-series-gc42-legacy-chain.xml`,5 aprovados/16,42s. O restante dos grupos
interrompidos permanece separado, sem alegação de suíte ampla integral verde.

### Encoder limitado para futuros jobs de exportação grande

`console_export_csv` codifica uma linha já congelada em unidades deterministas:
no máximo2048 caracteres lidos por passo,8192 bytes UTF-8 emitidos e64 campos
por linha. O checkpoint contém apenas comprimentos, ordinal, offset e fase;
texto do campo não fica em memória/controle por inteiro. O chamador precisa
verificar ownership/coerência/imutabilidade de cada parte e confirmar saída e
cursor atomicamente. Codec não é prova de snapshot nem produtor de inventário.

QUOTE_ALL conserva os valores CSV e a ordem, incluindo aspas, quebras de linha,
Unicode e inteiros. Campo vazio mantém a representação CSV de NULL; não há
conversão em texto "None" nem escape de fórmulas alterando o conteúdo. NUL e
Unicode inválido falham explicitamente. Os downloads/serializers atuais não
foram alterados; o CSV executivo público continua no contrato anterior.

Evidência: `prm-export-csv-codec-current.xml`,52 aprovados/16,01s. Referências
stdlib independentes comparam bytes e células, textos maiores que128KiB,
limites de partes, rollback/retry e retomada de controles JSON. Permanecem por
implementar os jobs/artefatos, captura coerente, publicação/limpeza e integração
HTTP/UX das grandes exportações. Não existe cron/PAR ou automação executiva
nesta etapa, e nenhum endpoint passou a afirmar que já dispõe de um artefato.

Preservação do leitor ao reconstruir: `prm-series-http-root-rebuild.xml`,
2 aprovados/214,09s, SQLite/PG. O teste semeia uma flag preexistente apenas para
exercitar sua preservação (a admissão nativa é validada no teste integrado
separado), reconstrói uma matriz histórica parcial/pausada, testa rollback do
cutover, repete a troca e lê os mesmos pontos por HTTP no novo namespace.
Assinatura e geração mudam, dados/frescor STALE e flag permanecem coerentes.

### Compatibilidade com a main21 — preflight, ainda sem upgrade aprovado

A main69dc6a2 utiliza20 para bloqueio de autenticação STS e21 para configurações
de ondas. As mesmas revisões da sequência experimental de read models têm
outros contratos. A feature atual **não deve atualizar esse banco**; não
reescrever descrições/checksums, ignorar a divergência ou apenas forçar a revisão.

`tests/fixtures/main21-{sqlite,postgresql}.sql` foram extraídas do ORM/migrador
aprovado em cópia local destacada de69dc6a2, não do ORM desta feature. Conservam
53 tabelas, journal1..21 e dados sintéticos mínimos de projeto, source, wave,
configuração e objeto. O teste verifica hashes/proveniência e a integridade do
journal. A cópia de referência é somente leitura; não altera a branch main.

Foi acrescentado `validate_existing_revision_history`: preflight sem escrita
antes de helpers/DDL. Divergência conhecida recusa cedo, inclusive no SQLite,
cujo modo legado pode confirmar DDL antes do rollback de uma transação. NULL ou
ausência antiga de checksum continua elegível para a normalização existente;
o preflight não preenche nem repara. Descrição/hash são lidos com limites SQL.

Evidência `prm-main21-preflight-final.xml`:9 aprovados/14,11s, SQLite/PG,
incluindo recusa antes de novas estruturas, preservação de journal/objetos,
READ ONLY, legado sem checksum, tampering, revisão futura e upgrade v2 válido.
É um teste de **recusa segura**, não prova de upgrade main21→feature. A próxima
integração precisa preservar o histórico canônico da main e reconciliar a
numeração privada, então substituir o gate negativo por upgrade positivo.

Antes desse preflight, a cobertura composta dos cinco arquivos de regressão
era415 casos coletados:404 aprovações e11 skips observados por node ID, sem
ausências. Duas fixtures/asserções antigas de GC41 foram corrigidas e seus casos
revalidados em GC42. Não confundir a composição com execução única, com a nova
integração upstream ou com o aceite de desempenho/F5. Resultados terminais e
falhas intermediárias permanecem preservados nos XMLs locais.

### Integração da main21 na feature — sequência canônica até94

Esta seção sucede o gate negativo acima; não reinterpreta sua evidência histórica.
A integração em andamento incorpora `origin/main`69dc6a2 **na feature**, sem
avançar main nem implantar a VM. O journal aprovado1..21 conserva descrições e
checksums byte a byte. As antigas revisões **privadas**20..91 da feature passam
a22..93, respectivamente. A revisão94 acrescenta somente os índices dos heads
sequenciais de pipelines. Protocolos de dados, contratos de GC e nomes de
helpers internos não recebem esse deslocamento; os rótulos históricos dos
ensaios anteriores também não são uma instrução de migração.

Não há alias, UPDATE do journal, reetiquetagem nem conversão automática de um
banco experimental com a numeração antiga. Seu histórico conflitante continua
sendo recusado no preflight. Os dois SQLs congelados da main21 não foram
editados para acomodar a feature. O upgrade positivo usa essas referências,
preserva todas as colunas/linhas originais e termina OFF, sem captura, baseline,
flags de leitores ou operações de domínio habilitadas.

`console_pipeline_order` resolve um detalhe da admissão sequencial introduzida
pela main: um run de recuperação pode herdar `queue_position` anterior ao seu
ID. O badge deve refletir o head ativo por posição efetiva, não o maior ID.
Somente o produtor de painéis consulta esse pequeno metadado operacional;
GET promovido permanece lendo o DTO persistido. Índices de ordenação e de
membros ativos evitam ordenar/percorrer uma cauda crescente de concluídos;
constantes da expressão/predicado são literais também em prepared plans
genéricos do PostgreSQL. Instalação idempotente usa `CREATE INDEX IF NOT EXISTS`
para não depender da reflexão incompleta de índices de expressão do SQLite.

Evidência local desta integração:

- `prm-pipeline-head-main21-upgrade.xml`:16 aprovados/25,13s, SQLite/PG;
  upgrade congelado21→94 repetido, histórico/domínio preservados e OFF;
  head por posição, isolamento por source, estados terminais, validação de
  argumentos antes de SQL e plano genérico real com20 mil runs históricos,
  sem Seq Scan/Sort e no máximo uma linha retornada pelo índice.
- `prm-source-catalog-sequential.xml`:2 aprovados/49 desmarcados/13,88s;
  posição herdada, atualização só de `queue_position` sem evento auxiliar,
  badge legado/publicado equivalente e GET promovido sem SELECT de pipelines
  ou inventário.
- A primeira rodada dos índices identificou duplicação no SQLite e uma
  expectativa incorreta da fixture para o último run por posição. Os dois
  casos foram corrigidos e repetidos no XML de16 aprovações; o primeiro XML
  `prm-pipeline-head-indexes.xml` conserva os resultados intermediários.

A regressão ampla de migrações/painéis, os controles upstream, o navegador e
a recusa explícita da numeração experimental estão sendo revalidados; esta
seção não os declara aprovados antecipadamente. O novo modal upstream de
configurações de ondas também entra na auditoria de leituras restantes: suas
contagens e elegibilidade em GET ainda precisam de tratamento compatível com
o plano, sem retirar a revalidação operacional das ações de editar/remover.
Exportações grandes ainda contam apenas com o encoder limitado: jobs,
artefatos, retomada, cancelamento e retenção continuam pendentes, assim como
os demais gates F4/F5. Nada disso inicia o plano de cron/PAR.

Complemento observado desta integração:

- `prm-main21-and-upstream-browser.xml`:11 aprovados/58,88s. Inclui recusa
  explícita do schema experimental20 sem DDL/DML de reparo e Chromium dos
  modais upstream de configurações de ondas e desbloqueio AWS.
- `prm-main-controls-integration.xml`:114 aprovados/2 skips/3 falhas antes de
  interromper. As falhas eram fixtures de migração que removiam somente20 de
  um journal agora terminado em94 ou ainda esperavam retorno21. Ajustadas
  para simular o prefixo canônico correto e exigir a revisão atual, sem mudar
  os migradores aprovados nem as validações operacionais.
- `prm-auth-canonical20-upgrade.xml`:2 aprovados/36 desmarcados/59,95s,
  SQLite/PG. `prm-main-controls-remaining.xml`:522 aprovados/4 skips/1 falha/
  94,45s; o caso restante exigia o HTML de carregamento antigo do gráfico.
- A revisão desse caso identificou também um defeito real: falha na primeira
  leitura da série retirava o único botão de carregar. O botão agora permanece,
  desabilitado somente enquanto lê; falhas repetidas substituem a mensagem
  anterior, sem acumular erros nem retirar os pontos já publicados. Texto de
  erro continua via `textContent`, sem HTML do provedor. O teste estático passou
  a exigir a preservação do botão, não uma atribuição antiga de `innerHTML`.
- `prm-upstream-chart-retry-browser-contract.xml`:216 aprovados/10,64s;
 207 contratos frontend e9 casos Chromium, incluindo duas falhas iniciais e
  recuperação no mesmo modal, séries vazias e preservação da série anterior.
  Auditoria composta por classname/nome dos9 arquivos upstream:644 casos,
  639 aprovados e5 skips de variantes SQLite que exigem PostgreSQL, nenhuma
  falha remanescente nesses arquivos. Não somar execuções sobrepostas nem
  confundir essa composição com a regressão PRM/migrações ainda em andamento.

O ensaio amplo encontrou duas falhas adicionais na antiga fixture de schema50:
ela proíbe DDL redundante. A inspeção isolada dos statements comprovou que94
emitia `CREATE INDEX IF NOT EXISTS` mesmo quando os índices já existiam.
Não foi relaxada a proibição: `install` agora verifica os dois nomes no catálogo
(consulta SQLite com limite2, sem reflexão de expressões; catálogo PostgreSQL)
e só emite DDL para um nome ausente. A cláusula IF NOT EXISTS permanece como
proteção de corrida. Novo teste exige instalação repetida sem nenhum DDL/DML
ou leitura de runs. A asserção antiga agora imprime os statements violadores
em vez de apenas True/False, mantendo a mesma proibição.

`prm-integration-index-ddl-and-upgrade.xml`:27 aprovados/74 desmarcados/61,09s,
SQLite/PG; inclui as duas variantes da fixture que falhou, os12 casos de índices/
heads e os8 casos da referência congelada main21. Os diagnósticos anteriores
ficam em `prm-integration-v50-{index,sql}-diagnostic.xml`. A regressão ampla
original continua, sem reinício; como carregou a implementação anterior, essas
duas falhas são preservadas no seu resultado e revalidadas pelo XML específico.
Os28 testes privados de migração restantes com referências renumeradas foram
selecionados por AST e iniciados separadamente; não considerados aprovados antes
do término. A integração ainda não está aprovada para publicação em main/VM.

O primeiro lote desses alvos terminou em2 aprovações/3 falhas
(`prm-canonical-renumber-migration-targets.xml`). Duas variantes ainda exigiam
retorno literal64 do migrador completo; agora exigem a revisão vigente, sem
alterar a história canônica. Outra fixture parava sua expectativa na tradução
GC15→GC16, embora o migrador avance até GC42. A expectativa passa a exigir
explicitamente o contrato vigente V42 e o deslocamento exato do tail por todas
as extensões conhecidas; hash histórico V15, cursor, checkpoints DONE e índices
desconhecidos continuam preservados. Não foram modificadas as traduções de GC
para fazer o teste passar. Nova execução
`prm-canonical-renumber-migration-targets-second.xml` em andamento; outros alvos
da seleção ainda não observados continuam pendentes de resultado terminal.

A execução ampla foi mantida até o término:
`prm-main-integration-migrations-panels.xml`,139 aprovações/2 falhas/1002,78s.
As únicas falhas foram as duas variantes de DDL redundante revalidadas acima.
Auditoria da coleta atual dos cinco arquivos contra os XMLs amplo, de correção
de índices e do novo caso de fila sequencial:142 casos exigidos,142 com aprovação
observada, sem ausências ou falhas remanescentes nesse conjunto. É evidência
**composta**, não execução única do código final; não inclui por presunção os
28 alvos de migração adicionais nem o aceite de performance/F5. A execução
adicional permanece viva; verificação READ ONLY no PostgreSQL local encontrou
trabalho ativo, sem wait de lock ou transação longa naquele instante.

### Auditoria dos CSVs remanescentes e dialeto retomável

Leitura dos serializers reais em `app/main.py`, sem executá-los contra cloud:

| Exportação atual | Crescimento/ordem atual | Particularidades a preservar |
| --- | --- | --- |
| Source `/inventory.csv` | Objetos atuais, `object_key` | 14 colunas; chaves/destino/version_id, datas ISO, evidência OCI, metadata_json e tags_json completos; LF |
| Projeto `/inventory.csv` | Objetos atuais, source_id e object_key | 14 colunas; nome do projeto/source, prefixos unidos por ponto e vírgula, rota e destino resolvido; LF |
| Source `/report.csv` | Uma linha por wave do relatório | 16 colunas e tempos/contadores da mesma publicação; **CRLF** no serializer atual |
| Wave `/manifest.csv` | Objetos por object_key | Sem cabeçalho; bucket, chave URL-encoded com slash preservado e terceira coluna somente quando há version_id; LF. SAVED é evidência preexistente, não recalcular |
| `/tasks.csv` | Histórico crescente, id ASC | 9 colunas; erro completo e datas ISO, nulos vazios; LF |
| `/events.csv` | Histórico crescente, created_at DESC/id DESC | 8 colunas; ownership por source explícita ou fallback da wave, mensagem completa; LF |
| Projeto `/executive-summary.csv` | Resumo gerencial já publicado | Manter o formato atual até o plano consumidor; não antecipar novos títulos/cron/PAR |

Os serializers grandes ainda usam StringIO e entregam um único conteúdo após
a consulta completa, mesmo quando a resposta tem o nome StreamingResponse.
Trocar somente por um gerador de páginas live reduziria memória, mas não
provaria coerência de ponto: updates, remoções, rediscovery e alterações de
ownership poderiam misturar versões. O mesmo vale para ler estado do ledger e
completar depois chaves/tags do objeto operacional. Os codecs atuais do Root
deliberadamente não congelam chaves/version_id/metadata/tags completos para
esses consumidores; uma revisão/digest não recupera o conteúdo antigo.
Artefatos novos precisam de insumos congelados verificados e checkpoint de
produção próprios. Manter esta lacuna explícita; ausência desses campos não
autoriza truncar, substituir por preview, inventar zero ou fazer fallback live.

O encoder de linhas agora tem protocolo2, com `line_ending` LF ou CRLF dentro
do checkpoint para que um reinício não troque silenciosamente o dialeto do
arquivo. Checkpoints protocolo1 continuam sendo consumidos com LF implícito,
sem conversão/relabel. Mantém os limites por passo, QUOTE_ALL, inteiros em texto,
Unicode e conteúdo integral de campos. Não serializa os serializers atuais
nem muda endpoints/cabeçalhos nesta alteração. Não inclui captura, jobs ou
artefatos prontos por si só.

`prm-export-csv-dialects.xml`:89 aprovados/24,22s, teste puro sem DB/cloud.
Comparação byte a byte com csv.writer(QUOTE_ALL) em ambos os terminadores,
linhas vazias, aspas, CR/LF embutidos, Unicode, campos maiores que um fragmento,
retentativa idêntica, reinício JSON e compatibilidade protocolo1. Checkpoints
com terminador inválido, chave omitida ou troca incoerente de protocolo são
recusados. A cobertura não equivale a validar os jobs ainda ausentes.

### Fechamento do checkpoint de integração (feature, schema94)

`prm-canonical-renumber-migration-targets-second.xml` terminou com49 aprovações/
645,78s, SQLite/PG. A seleção contém os28 testes privados (49 parametrizações)
cujas referências numéricas foram deslocadas, sem presumir aprovação dos
casos interrompidos na primeira execução. As correções limitaram-se às
asserções históricas64/GC16 descritas acima; não alteram hashes/traduções
históricas nem a política de captura.

Conflitos resolvidos, diff sem whitespace errors e compilação Python válida;
checkpoint preparado somente na feature. O conjunto upstream tem639 aprovações/
5 skips específicos de SQLite por auditoria composta, e os cinco arquivos de
regressão PRM têm142 casos com aprovação observada por auditoria composta.
Preservados XMLs terminais e diagnósticos em `.worktrees/test-env/` (não
versionar esse diretório). O encoder LF/CRLF foi incluído neste checkpoint,
com seus89 testes independentes; nenhum endpoint passa a usá-lo por inferência.

Isso fecha a integração técnica deste checkpoint, não os requisitos completos
de F4/F5. CSVs grandes/jobs, auditoria dos GETs novos de configurações de ondas,
leituras restantes, escala, custo da consolidação e homologação continuam no
escopo. Não publicar main/VM nem iniciar cron/PAR com base neste fechamento.

### Partes privadas de exportações geradas — infraestrutura, ainda sem jobs

Integração upstream publicada apenas na feature em `7badad4`; a main permaneceu
em69dc6a2, sem alteração da VM. O trabalho seguinte acrescenta
`console_export_store`, separando os bytes gerados de artefatos canônicos de
evidência. Não há configuração automática de diretório, chamada na importação,
mount novo, schema SQL novo, endpoint, job executável ou agendamento neste
componente. Uma aplicação sem essa configuração continua sem utilizá-lo.

Contrato implementado/testável:

- Diretório absoluto, dedicado, privado e marcado; inicialização é operação
  explícita de implantação/escritor. Não adota diretório com dados desconhecidos
  nem corrige permissões silenciosamente. Não segue symlinks, inclusive nos
  componentes intermediários; descritores de diretório ficam fixados.
- Nomes de jobs exclusivamente32 caracteres hex e nomes de partes por ordinal
  inteiro validado. Chaves S3, prefixos, nomes de arquivos ou strings da API não
  viram caminhos. Arquivos e marcadores publicados são readonly e privados.
- Parte binária de no máximo1MiB; admissão antes do I/O. O produtor futuro deve
  agrupar os fragmentos menores do encoder, não criar um arquivo por aspa/campo/
  fragmento de8KiB. O limite fixa a memória por unidade sem multiplicar inodes
  desnecessariamente em inventários grandes. Não é limite do CSV completo.
- Publicação sem substituição: temporário determinístico, fsync do conteúdo,
  hard-link no-replace, remoção do temporário e fsync do diretório. Repetir a
  mesma parte preserva inode/bytes; conteúdo divergente nunca sobrescreve a
  parte publicada. Erros de disco não retornam sucesso nem exibem paths/corpos.
- Lock de escritor por job não bloqueante; falha rápida se ocupado. Leitura
  continua independente. Processo morto libera o lock; a repetição recupera
  somente o temporário reservado exato, inclusive após publicar sem confirmar
  o checkpoint. Marcadores também têm publicação/recuperação atômica.
- Descritor de parte inclui ordinal, bytes e SHA256, todos verificados na
  leitura. Tamanho é conferido antes de trazer o corpo; FIFO, diretório, symlink,
  arquivo mutable, tamanho/hash incorreto ou alteração durante leitura falham.
- A primitiva de remoção é idempotente por **uma parte gerada exata** e exige
  descritor íntegro; nunca percorre/remove árvore, adota path arbitrário ou
  apaga conteúdo desconhecido/corrompido. Só poderá ser chamada por retenção que
  detenha o checkpoint/lease apropriado. Isso não implementa retenção automática
  e não autoriza remover evidência canônica.

Limites de autoridade: marcador, hash, diretório privado e lock de arquivo NÃO
provam coerência do inventário, autorização HTTP ou posse do lease lógico.
Faltam o modelo/controle durável dos jobs, insumos congelados consistentes,
admissão de espaço/quota, assinatura/ordem do artefato completo, integração com
o orçamento e manutenção do Root, pin/retirada de namespaces, retenção/cancelamento,
mount persistente no runtime, API autorizada e UX. Um download futuro não pode
confiar em um descritor fornecido livremente pelo cliente. O caminho de bytes
não deve aparecer no HTML como arquivo estático público.

Ensaios locais usam apenas diretórios temporários dos próprios testes, sem
credenciais, banco, cloud ou conteúdo da VM. Cobrem limites, idempotência,
conflito, symlinks/paths inválidos, FIFO, corrupção, leitura limitada, falhas
de escrita/fsync e ordem fsync-publicação. Morte real de processo é testada
durante escrita e após publicação, inclusive marcadores, seguida de retomada.
Não confundir morte de processo com teste de perda elétrica/reboot da VM.

Evidência final `prm-export-private-store-1mib-final.xml`:151 aprovados/26,44s
em uma execução do código final (62 do store e89 do encoder). As rodadas
anteriores estão preservadas, inclusive a de partes menores antes de fixar o
cap de1MiB. Nenhum teste é prova de captura/ponto, API ou jobs ainda ausentes.

### Núcleo transacional dos exports (schema95; integração de dados ainda pendente)

`console_export_jobs` acrescenta o diário de jobs e intenções de partes.
A revisão95 cria somente essas duas tabelas/índices vazios, sem admitir insumos,
criar arquivos, registrar consumidor no Root, ativar leitor, criar job ou fazer
operação cloud. Revisões1..94 não são reetiquetadas. Essas tabelas globais de
jobs não são entidades capturadas nem itens do GC de namespaces; o contrato
GC42 permanece intacto. Retenção própria ainda precisa ser implementada.

Fluxo privado implementado:

1. Pedido explícito PREPARING, idempotente por instalação/proprietário/chave.
   Escopo, família, admissão de bytes e retenção não podem ser trocados numa
   retentativa com a mesma chave; datas de pedido/expiração não são estendidas.
2. Executor adquire lease de30s e revisão CAS. Somente um verificador fornecido
   pelo produtor poderá vincular os insumos congelados e passar a BUILDING.
   Não há verificador padrão nem fallback para dados operacionais. O dono
   lógico é separado do namespace/geração/versão físicos do ponto, que ficam
   vinculados à assinatura; reconstrução não implica trocar o proprietário.
3. Antes de publicar uma parte, gravar intenção PLANNED com ordinal, bytes,
   SHA256 e próximo checkpoint e **confirmar a transação externa**. Liberação
   de savepoint não conta como commit. A confirmação seguinte recusa a própria
   transação que criou a intenção (txid PostgreSQL/tag de transação SQLite).
4. Outra unidade reproduz os bytes exatos, verifica o ponto e publica via
   Store. Só depois confirma parte, checkpoint, cadeia, contagem e bytes na
   mesma transação. Rollback após fsync deixa intenção durável recuperável,
   não um arquivo sem descritor esperado. Conteúdo/checkpoint divergentes não
   substituem a intenção; lease antigo não duplica bytes.
5. Conclusão exige verificador em modo EOF, sem intenção pendente. READY recebe
   HMAC vinculando dono, pedido, ponto, checkpoint final, tempo de conclusão,
   sequência/cadeia, quantidade e tamanho total. Datas de pedido, progresso,
   conclusão e referência dos dados têm significados separados.

Cada mutação usa savepoint sem confirmar a transação do chamador. No SQLite
legado, o helper inicia o BEGIN físico antes do seu primeiro savepoint. Assim
erro de CAS/expiração durante fsync desfaz o ACK mesmo quando o Root captura
a exceção e continua outra lane. Cancelamento/falha invalidam o executor e
preservam as intenções para retenção posterior; erro é código estável, não
texto livre de provedor. Checkpoints são admitidos antes de construir JSON
escapado, até16KiB, com tamanho/estrutura/Unicode controlados.

`get` faz apenas duas consultas de metadados indexadas, sem arquivo, original,
reparo, commit ou preparação. É uma função **privada**, não resposta pronta da
API: futura autorização/serialização deve excluir tokens e campos internos.
O iterador de saída lê uma parte por conexão curta, sem transação durante a
espera do cliente; verifica manifesto/parte/cadeia/tamanho e retém a última
parte até a validação completa. HTTP ainda precisa autorizar e verificar antes
dos headers, declarar Content-Length e deter/renovar lease de download.

Limites desta entrega: os testes usam **produtor/verificador sintéticos** com
entradas imutáveis explícitas. Isso não comprova insumos reais do Raijin nem
autoriza usar lambda True em produção. Faltam captura/versionamento completos
de inventário/Textos/metadados, produtores por família, quota/espaço agregados,
lanes/orçamento/manutenção do Root, pins, leases de download, retenção física,
mount persistente, API e UX. Nenhum CSV existente foi redirecionado para este
núcleo; os seis serializers grandes continuam na fila de migração.

Evidências locais:

- `prm-export-schema95-sealed-core.xml`:252 aprovados/2 skips/139,13s em uma
  execução, SQLite/PG; jobs/store/encoder, instalação95 (inclusive linhas de
  protocolo futuro preservadas), main21 congelada→95, manifest/baseline e
  proibição de DDL redundante. Skips são apenas as duas variantes SQLite de
  concorrência por row lock/unique key exercitadas no PostgreSQL.
- Cobre intenção não confirmada, savepoint sem commit, rollback após fsync,
  ACK expirado capturado pelo Root, reclaim/release, cancelamento, replay
  divergente, quota por job, proprietário/namespace, EOF insuficiente,
  assinatura adulterada, última parte/metadado ausente, status READ ONLY,
  tamanho do checkpoint admitido antes da alocação e ausência de transação
  durante backpressure. Produtor/verificador continuam **fixtures sintéticas**.
- `prm-export-schema95-main21-upgrade.xml`:17 aprovados/76 desmarcados/71,44s
  na rodada anterior. As rodadas intermediárias do núcleo e contratos foram
  preservadas em `.worktrees/test-env/`, sem somar aprovações sobrepostas nem
  transformar esse conjunto numa homologação do plano inteiro.

### Primeiro insumo/adapter nativo de exportação (schema96; ainda sem endpoint)

`console_export_inputs` liga o núcleo a uma publicação real `ui/source-report`.
`console_export_source_report` produz as partes do CSV consolidado a partir
desse insumo. Isso NÃO é a automação do executivo nem completa F4: inventários
de source/projeto, manifesto, tarefas e eventos ainda precisam dos seus
produtores completos; os seis endpoints legados não foram redirecionados.

Contrato privado implementado:

- Um frame por job, com dono lógico separado do namespace/geração/versão do
  Root. Captura exige unidade paga da transação atual, lease válido, Root
  SHADOW completo/captura ativa, lock e guardas íntegros. Não lê domínio nem
  executa o serializer legado. Um INSERT..SELECT copia corpo, versão e data
  de uma única publicação. Probe de tamanho é metadata-only; o INSERT repete
  a condição de admissão contra corrida entre statements. Retentar um job
  nunca substitui seus dados por publicação mais recente.
- O frame é independente do namespace depois da cópia; alteração/remoção da
  publicação e reconstrução do Root não mudam os bytes que serão exportados.
  `sampled_at` mantém a data da publicação, não a data do pedido/processamento.
- Normalização temporária admite até8MiB de corpo e16MiB lógicos por unidade,
  cobrando a releitura integral admitida a CADA unidade e as escritas. Não há
  json.loads do array/corpo crescente, nem substr com offset crescente sobre
  o TOAST. Fragmentos de8192 caracteres são persistidos antes de descartar o
  corpo temporário. Esse normalizador é limitado/temporário para o primeiro
  adapter: não prova desempenho de inventários/Textos grandes nem atendimento
  final a relatórios acima do teto. Não truncar nem fazer fallback ao ultrapassar
  admissão; completar o produtor escalável antes de trocar esses endpoints.
  O builder genérico atual de `ui/source-report` também monta a lista completa
  de waves: esta cópia congelada não torna esse builder paginado/orçado. Essa
  migração permanece necessária; não certificar a família inteira pela prova
  de captura/serialização do adapter.
- Indexação JSON reiniciável usa um fragmento fixo, checkpoint limitado e
  orçamento de nós/bytes/deadline. Verifica cadeia, bytes, cobertura dos nós,
  raiz, source proprietária, array de waves e EOF físico, inclusive whitespace
  após fechamento da raiz. Chaves JSON duplicadas falham por unique constraint;
  campo ausente/JSON truncado não vira zero. Guarda desabilitada falha fechada.
- Frames selados e todos os fragmentos/nós são imutáveis no banco. Schema96
  instala apenas tabelas/índices/guardas vazios; não cria pedidos/arquivos,
  captura publicações, inscreve lane ou muda flags. Protocolos futuros existentes
  são preservados. As tabelas pertencem à retenção dos jobs (a implementar),
  não ao GC42 de namespaces. RETIRING é reservado, sem coleta automática.
- O adapter faz apenas seeks de nós/escalares tipados e fragmentos fixos;
  cache de no máximo4 fragmentos. Preserva16 colunas, ordenação por wave.id,
  QUOTE_MINIMAL, CRLF, Unicode/quotes/newlines, NULL, inteiros exatos (inclusive
  SUM(bigint) acima de64bits) e datas UTC com a grafia do serializer atual.
- Plano/commit são unidades externas distintas. Replay usa o cursor final
  já planejado, não o orçamento novo: unidade maior não acrescenta linhas à
  mesma parte. Rollback após fsync reproduz a intenção original sem duplicar.
  EOF exige header emitido e todas as waves; fonte sem waves gera só o header.

Não há ativação implícita, config de armazenamento em runtime, GET que prepara
arquivo ou acesso AWS/OCI. O adapter é interno: pedido/status/download ainda
precisam de RBAC, quota/espaço agregados, lane justa sob orçamento/manutenção do
Root, renovação de lease, download leases, retenção física e UX. Não apresentar
esta etapa como feature utilizável/publicada em main ou aceite operacional.

Ensaios intermediários preservados: SQLite inicial27 aprovados/7,85s;
SQLite/PG inicial2 falhas/2 aprovados/3,93s por `rowcount` indeterminado no
INSERT..SELECT do psycopg, corrigido com RETURNING da identidade exata;
rodada seguinte54 aprovados/43,59s. Ampliação60 aprovados/1 falha/59,18s
encontrou erro apenas na coleta assíncrona do corpo esperado do teste real;
corrigido o helper para materializar a compreensão async. Rodada final e
upgrade main21→96 ainda não presumidos aprovados a partir dessas rodadas.

Complementos observados: `prm-native-source-report-and-schema96.xml`,69
aprovados/137,83s, incluindo o caminho real e migrações95/96;
`prm-export-native-schema96-sealed-final.xml`,321 aprovados/2 skips/244,64s,
regressão ampliada com main21 congelada→96, core/store/encoder e baseline.
Essa última antecede o endurecimento da ordem lock→estado do Root. O teste
da fronteira de mudança de política passou nas duas bases (2 aprovados/
65 desmarcados/2,92s, `prm-native-source-report-lock-order.xml`); a execução
única com o endurecimento ainda está em andamento. Os skips são variantes
SQLite de concorrência exercitadas no PostgreSQL, não gates ignorados de VM.
O ensaio domínio→Root→arquivo usa SQLite; as variantes PostgreSQL exercitam a
publicação real de `rm._store`, captura, índices e artefato, não o mesmo setup
completo de domínio. Isso não equivale a homologação na VM nem ensaio de escala.

Validação observada do checkpoint96:

- `prm-export-native-schema96-locked-final.xml`:323 aprovados/2 skips/245,72s
  em execução única após o fence lock→estado. Inclui migrações95/96,
  preservação integral da main21 congelada, baseline/manifest e guarda v50.
- Último endurecimento adicional limita também o SHA256 do fragmento com
  substr em SQL (VARCHAR não limita SQLite). O corpo já era limitado.
  `prm-export-native-final-driver-bounds.xml`:69 aprovados/65,99s, repetindo
  TODA a suíte nativa no código final, inclusive os2 novos casos de checksum
  corrompido. Não somar69 aos323 como se fossem testes diferentes.
- Auditoria por identidade dos casos: substituídos os67 casos nativos da
  execução maior pelos69 finais;327 casos no conjunto exigido,325 aprovações
  observadas/2 skips, sem ausências/falhas. Evidência COMPOSTA, não nova execução
  única de327 casos nem regressão de todo o repositório. Os demais caminhos
  não foram alterados pelo último substr. XMLs retidos em `.worktrees/test-env/`.
- Compilação/diff e hashes main21 conferidos. Nenhuma ativação/publicação em
  main/VM, migração de endpoint ou aceite F4/F5 decorre desses resultados.

### Admissão de recursos e executor no Root (schema97; rollout ainda bloqueado)

`console_export_resources` acrescenta contadores globais/por dono e uma
reserva durável por pedido. O singleton é bloqueado ANTES de job/dono; seis
admissões concorrentes no PostgreSQL não ultrapassam a quota. O pedido consulta
somente metadados indexados, sem SUM/COUNT da tabela de jobs, inventário, arquivo
ou preparação. Retry da mesma chave não duplica reserva nem estende retenção;
insumo/output/escopo/dono divergentes falham. Jobs antigos sem reserva NÃO são
adotados automaticamente. A instalação97 cria somente três tabelas/índices
vazios, preservando1..96, flags, outbox e protocolos futuros; GC42 não muda.

A política é explícita, numérica, versionada por revisão/hash e persistida.
Os limites globais/por dono cobrem número de jobs retidos, bytes de output e
admissão lógica dos insumos; prazo máximo e piso de espaço também são definidos.
Diminuir limites não apaga dados nem refaz a contabilidade; novas admissões
esperam espaço. READY, FAILED, CANCELLED e EXPIRED continuam ocupando reserva
enquanto houver dados a limpar. **Não há helper que simplesmente zere/libere
quota**: a confirmação da limpeza física ainda precisa ser implementada.

`console_export_runtime` é filho do consolidador existente, não novo daemon:

- Sem os dois envs `RAIJIN_CONSOLE_EXPORT_STORE` e
  `RAIJIN_CONSOLE_EXPORT_KEY_FILE`, não consulta o diretório de trabalho nem
  cria arquivos. Somente caminhos configurados também não bastam: exigem
  controle explicitamente habilitado com binding correspondente e Root ativo
  SHADOW/completo. Migração/startup/GET não configuram/habilitam esse controle.
- Configuração carrega uma vez por processo um arquivo regular privado de até
  512bytes, formato `protocol:1`, `generation:<32hex>`, `key:<64hex>`; recusa
  symlink final, arquivo público, JSON ambíguo/duplicado e versão desconhecida.
  Nunca mostra a chave em repr/erros. Binding liga path/geração/chave por hash;
  trocar binding com reservas pendentes é recusado. Não há rotação live/keyring
  nem provisionamento/mount no bootstrap ainda; não orientar ativação na VM.
- Diretório indexado por tenant/protocolo/estado/data/revisão é consultado com
  LIMIT1. Contador de serviço garante alternância mesmo com relógio congelado.
  Protocolo futuro não é reescrito/falhado; metadado incompatível para só essa
  família, sem reparo automático. Seleção não percorre histórico de domínio.
- Uma fase por transação externa do Root: captura, preparo/indexação, binding,
  plano, commit da parte, conclusão. Plano e commit não podem cair na mesma
  unidade, nem pela candidata de reconstrução nem por segunda chamada após
  timeout. Namespace candidato nunca executa essa lane global.
- Usa somente o restante do orçamento de entidades/deadline do Root, com
  teto privado de200 entidades e16MiB lógicos por fase. Slot prioritário a cada
  32 versões, reserva de uma entidade sob tráfego original contínuo e fallback
  quando há sobra. Contagens entram em `export_processed`/`export_due` e no
  consumo total; não forçam republicação de catálogos/projetos sem mudanças.
- Admissão de manutenção existente cobre o turno completo, inclusive fsync;
  sua entrada impede nova unidade. Falha/retry usa savepoints, preserva intenção
  já commitada e não expõe SQL/params. Até aquisição do lock de quota fica num
  savepoint: seu lock_timeout não aborta o trabalho já feito em outras famílias.
- Falta de espaço, insumo ainda indisponível, lease em disputa e falha transitória
  adiam só o job. Input excedendo a reserva desfaz a fase e falha o job, sem
  confirmar CSV truncado. Erro permanente não é reenviado como restore/cloud.
- Probe fstatvfs é O(1) e só no mount privado de artefatos, por turno; piso mais
  uma unidade são preservados. NÃO é telemetria de PostgreSQL em outro volume
  nem prova sobre bloat/páginas físicas. Estimativa de insumos é lógica e
  conservadora (corpo/fragmentos/nós), não contabilização física exata do banco.

Expiração/cancelamento aqui são apenas **fences de metadados**: invalidam
executor e põem a reserva em RETIRING, sem deletar parte, insumo ou reduzir
contadores. Isso não completa retenção. Antes de expor API/UX faltam cleanup
retomável comprovado, pins/leases de download e locks contra cliente lento,
identidade persistente do store/mount, monitoramento/espaço do banco, montagem e
provisionamento do runtime e RBAC. O único adapter é source-report, ainda com
normalização temporária de8MiB e builder de waves inteiro a migrar. Demais
cinco famílias e os seis endpoints legados continuam no escopo, sem redirecionar
ou fallback que finja insumos novos. Nenhuma automação executiva/cron/PAR inicia.

Evidência intermediária: SQLite inicial13 aprovados/2 falhas/1 skip/11,97s
(fixtures de contexto candidato e nome do método de manutenção corrigidas);
SQLite/PG29 aprovados/1 skip/40,45s; runtime+instalação97,36 aprovados/1 skip/
88,76s. Regressão ampla antes do último isolamento do lock:361 aprovados/
3 skips/325,77s, `prm-export-root-runtime-schema97-final.xml`, incluindo main21
congelada→97. Regressão default do consolidador/worker:49 aprovados/17,34s,
`prm-export-root-default-regression97.xml`. Isolamento de lock+migração:
37 aprovados/2 skips/82,73s, `prm-export-root-quota-lock-isolation97.xml`, antes
do ajuste final que consome o turno também quando falha a própria admissão.
Repetição final do runtime em andamento; não somar rodadas sobrepostas ou
declarar validação global/operacional a partir delas.

Fechamento deste checkpoint técnico: `prm-export-root-runtime-once-final97.xml`,
33 aprovados/2 skips/46,04s, repetindo todos os35 casos finais do runtime após
ambas as guardas de isolamento/turno. Auditoria por identidade substitui os33
casos do runtime na rodada maior pelos35 finais e acrescenta os49 da regressão
default, sem sobreposição:415 casos no conjunto,411 aprovações observadas/
4 skips, sem falhas/ausências. Evidência COMPOSTA, não uma execução única de415
nem prova de escala/VM/repositório inteiro. Os quatro skips são variantes SQLite
de concorrência/row-lock exercitadas no PostgreSQL. Migração não é alterada pela
última guarda. Compilação/diff/hashes main21 conferidos; XMLs preservados em
`.worktrees/test-env/`. Não fecha F4/F5 nem habilita API/limpeza física.

### Retenção física e leitores concorrentes (schema98; API ainda não exposta)

O checkpoint98 acrescenta dois diários vazios: intenções de retirada e pins de
download. A migração não configura storage, não admite pedidos nem remove dados.
Endurece somente o corpo conhecido e habilitado da guarda de DELETE96, exigindo
protocolo conhecido além de RETIRING. Guardas customizadas/desabilitadas não são
reparadas silenciosamente; histórico1..97, flags, outbox e GC42 não mudam.

- O store recebe identidade persistente explícita (`.identity`, UUID32),
  independente do path. Configuração privada protocolo2 inclui
  `storage_identity`, além de geração/chave. Inicialização/identidade exigem
  procedimento explícito; migração/startup/GET não criam nem adotam diretórios.
  O formato1 continua legível pelo runtime interno, mas não permite download
  ou coleta física sem identidade. Troca de binding com reservas existentes
  continua recusada. Provisionamento/mount e eventual adoção experimental
  permanecem pendentes; isto NÃO é instrução de ativação na VM.
- Download planeja e commita um pin antes do lock; depois obtém flock SH no
  job e revalida proprietário, reserva LIVE, validade e selo READY. O serviço
  prefaz a primeira parte antes de retornar ao futuro adaptador HTTP; verifica
  descritores/hashes no diretório aberto, sem reabrir um mount substituído.
  Cada yield ocorre sem conexão/transação SQL retida. Limites de pins globais,
  por dono e por job usam leitura limitada, não COUNT crescente.
- TTL de60s não prova morte do cliente: coleta de pin expirado precisa obter
  lock EX não bloqueante. Cliente parado além do TTL continua protegido e
  ocupando slot; cliente morto libera o flock pelo kernel, permitindo coleta.
  Heartbeat do leitor protegido não depende de nova admissão. O futuro HTTP
  deve fechar o serviço inclusive se falhar antes de começar a iteração.
- Retirada exige fence terminal, reserva RETIRING, ownership, binding, identidade
  e guardas conhecidas. Primeiro commita a intenção; depois remove uma parte
  conhecida por unidade. Arquivo final é validado; temporário parcial tem nome,
  formato e tamanho limitados. Arquivos desconhecidos/corrompidos são preservados
  e exigem revisão, sem liberar quota. Nunca usa rmtree ou varredura recursiva.
- Antes de remover o diretório, valida somente seus três metadados conhecidos
  e commita uma intenção própria. Retoma após crash entre unlink do marcador e
  rmdir. Exclui nós/fragmentos em páginas limitadas e, por último, o frame
  derivado. Apenas após comprovar ausência de diretório, pins, partes e insumos,
  devolve a reserva aos contadores global/por dono, uma única vez.
- Root alterna produção, retirada e pins usando o mesmo orçamento e barreira
  de manutenção, sem daemon adicional. Sem configuração, a lane permanece
  inativa. Jobs/reservas/tickets mínimos ficam como tombstones; política de
  retenção desses metadados ainda precisa ser fechada. Não exclui dados de
  domínio, evidências canônicas, waves ou restores nem faz chamadas cloud.

Evidência única no código deste checkpoint:
`prm-export-lifecycle-schema98-complete-regression.xml`:451 aprovados/4 skips/
507,86s, SQLite e PostgreSQL. Inclui quotas/runtime, encoder/store/jobs,
insumo/adapter nativo, migrações95–98, main21 congelada, baseline/manifest,
consolidador/worker default. Testa rollback após unlink/rmdir, troca de store,
protocolo futuro, corrupção pré-headers, cliente pausado e processos locais
encerrados durante download/remoção. Os quatro skips são variantes SQLite
de concorrência cobertas em PostgreSQL. Não é regressão do repositório inteiro,
prova de escala nem homologação visual/VM. XML retido em `.worktrees/test-env/`.

Continua faltando integrar API/RBAC/UX e provisionamento, migrar as seis famílias
públicas, substituir o builder source-report de array completo e o frame
temporário limitado a8MiB por insumos nativos escaláveis, além dos gates de
espaço físico do banco, escala e aceite operacional. Nenhum endpoint CSV foi
redirecionado; F4/F5 e o gate da automação executiva seguem abertos.

### Provisionamento explícito do storage de exportações (sem ativação)

`scripts/console-export-storage.py` oferece somente `initialize` e `check`.
Não importa `app.main`, não lê credenciais de banco nem configura recursos ou
Root. `initialize` exige `--confirm`, pais já existentes e diretório vazio/novo.
Usa lock não bloqueante no pai da chave, gera chave forte/geração/identidade,
grava e fsync uma chave pendente privada, inicializa o store e publica a chave
definitiva por hardlink sem substituição. Interrupções entre essas fases retomam
a mesma chave; pendência inválida fica preservada para revisão. Não gera chave
nova para store antigo, não adota jobs legados, não rotaciona configuração.

Depois da publicação definitiva, até `initialize` vira verificação do store:
volume ausente/substituído ou identidade removida NÃO são recriados. `check`
é estritamente de leitura, sem criar sequer o lock de setup; informa binding,
identidade, geração e espaço disponível, nunca a chave. Loader compartilhado
recusa também pais symlink; cache do runtime segue imutável por processo.

O launcher Podman só monta esse storage se existir o marcador vazio, privado e
root-owned `/etc/raijin-data-migration/console-export-storage.enabled`. Não
interpreta seu conteúdo como shell. Valida tipos/donos/modos e pais sem symlink;
faz `check` na imagem escolhida, com rede desativada e mounts read-only, antes de
subir os componentes. Store host fixo:
`/var/lib/raijin-data-migration/console-exports`; chave host separada:
`/etc/raijin-data-migration/console-exports/signing.json`. Não monta a pasta de
senhas existente. API recebe store/key read-only; somente controller recebe
store gravável. Outros workers e migração não recebem esses mounts/envs.
Ausência do marcador mantém o comportamento default, sem criar diretórios,
chaves ou enviar comando de preparação ao Podman. Falha de check aborta o
launcher; nunca oferece storage vazio de fallback.

Procedimento para uma futura janela autorizada de homologação — **não executado
na VM e ainda não habilita API/recursos nem substitui gates F4/F5**:

1. Em manutenção, conferir imagem/revisão, disco/inodes, backup e dono root.
   Criar explicitamente os dois diretórios vazios acima, modo0700. NÃO aplicar
   chmod/limpeza a dados existentes ou usar inicialização para recuperar mount.
2. Executar na imagem da revisão, sem rede/banco, montando o diretório do store
   em `/var/lib/raijin-console-exports` e APENAS a nova pasta de chave em
   `/run/export-signing`, ambos graváveis e com rótulo SELinux compartilhado.
   Comando a executar **dentro desse container explicitamente montado**:

   ```bash
   env PYTHONPATH=/app python3 scripts/console-export-storage.py initialize \
     --store /var/lib/raijin-console-exports \
     --key-file /run/export-signing/signing.json --confirm
   ```

3. Repetir com `check` e mounts read-only. Preservar chave e identidade em backup
   restrito junto com a configuração; perder a chave não autoriza regenerá-la
   para artefatos antigos. Não copiar a chave para chat, logs ou env.
4. Somente após conferir resultados, criar explicitamente o marcador vazio
   root-owned0600. O próximo launcher verifica e monta, mas **não** configura
   quotas, habilita recursos/Root ou inscreve jobs automaticamente. Essa
   administração/integração pública ainda é pendente neste checkpoint.

Para Compose, `docker-compose.console-exports.yml` é um override opt-in separado
do arquivo default; exige `RAIJIN_EXPORT_STORE_HOST` e `RAIJIN_EXPORT_KEY_HOST`
apontando a paths já inicializados. Usa bind `create_host_path:false`, chave
read-only e store read-only na API/RW no controller. Deve-se executar o mesmo
check read-only na imagem antes de subir o override. Não há volume anônimo nem
inicializador automático. Validação sintática/contratos locais não equivale à
montagem real com Podman/Compose/SELinux, que ainda precisa ser ensaiada.
A sintaxe de `create_host_path:false` e `bind.selinux:z` foi conferida na
[referência oficial de volumes do Compose](https://docs.docker.com/reference/compose-file/container-spec/#long-syntax);
opções Podman foram conferidas no manual local de `podman-run(1)`.

Evidências locais:

- `prm-export-setup-schema98-regression.xml`:705 aprovados/4 skips/515,45s,
  incluindo encoder/store/jobs/quotas/runtime/retirada, insumos nativos,
  migrações, main21 congelada, Root/worker, contratos frontend e orquestração
  inerte da manutenção. Não é suíte inteira do repositório nem ensaio de escala.
- Durante essa rodada, o path dedicado da chave e isolamento por componente
  foram ajustados após os testes iniciais de setup. Repetição do conjunto final
  de preparação/launcher/worker/manutenção:66 aprovados/2,66s,
  `prm-export-setup-final.xml`. Auditoria por identidade substitui esses66 casos
  na rodada maior:709 casos distintos,705 aprovações/4 skips, sem ausências ou
  falhas. Evidência COMPOSTA explicitamente, não soma705+66 nem uma nova rodada
  única após o último ajuste de shell.
- Os quatro skips são locks/concorrência SQLite exercitados em PostgreSQL.
  Hashes das fixtures main21, compilação e `bash -n`/diff conferidos; XMLs em
  `.worktrees/test-env/`. Preparação pode ser repetida com banco indisponível;
  teste em subprocesso usa URL de banco inválida e confirma ausência de acesso.
- Mounts reais/SELinux/Compose ainda não exercitados; sem VM/cloud, ativação,
  mudança de endpoint, API/RBAC/UX ou aceite F5. Quotas administrativas e demais
  insumos/adapters seguem no escopo. Schema permanece98, sem nova migração.

### Histórico — API e console dos jobs gerados (primeiro adapter)

Naquela etapa, `/api/console-exports` registrava pedidos explícitos; nenhum GET produzia CSV,
inicializa store, ativa Root ou percorre inventário. Sem configuração v2,
`/capabilities` retorna OFF antes de consultar os diários. Somente o adapter
`source-report` está admitido; declarar outro dos seis tipos não o implementa.
O novo modal intercepta o link consolidado apenas após conferir configuração.
OFF explícito mantém o download legado; falha/incerteza ou produtor indisponível
não disparam fallback pesado. Os seis URLs CSV legados do servidor ainda não
tinham sido migrados, incluindo acesso direto/nova aba/JavaScript desabilitado.
A integração posterior está no checkpoint ativo no início deste runbook.

- Pedidos recebem somente `kind`, `scope_id` e `request_key`32hex; dono vem da
  sessão autenticada, tenant do controle administrativo, nunca do payload.
  VIEWER pode exportar/remover os próprios artefatos, como já podia baixar CSV;
  isso não concede mutações de migração. CSRF continua obrigatório. ADMIN e
  OPERATOR não recebem acesso aos jobs de outro usuário. Sem autenticação,
  o dono0 representa a console local compartilhada; API/UX avisam esse modo.
- Corpos de metadados têm teto2KiB antes de JSON/admissão/SQL e tempo de leitura
  de5s; JSON não vazio exige Content-Type apropriado. Campos extras, bools e
  strings no lugar do ID inteiro são recusados. A source é validada por PK e
  pertencimento ao cohort congelado; não há ORM de inventário ou precheck AWS.
- Admissão usa as quotas já implementadas. Output por pedido é até1GiB ou
  quota do dono dividida pelo número máximo de jobs; input lógico até64MiB ou
  divisão equivalente. Retenção é até24h, limitada pela política explícita.
  Retry da mesma chave retorna o job original mesmo após mudar política/pausar
  Root/expirar, sem renovar retenção/reservar de novo. Job não gerenciado ou
  escopo divergente é recusado, não adotado automaticamente.
- Lista por índice de dono/data/UUID, máximo20+1, cursor limitado e sem COUNT;
  cursor não escolhe dono/tenant. DTO allowlist não publica chave, assinatura,
  lease, checkpoint, corpo, paths ou namespace físico. IDs/bytes/revisões em
  JSON público são strings exatas. Status individual inclui espera/retirada.
  GETs de metadados usam transações read-only com timeouts no PostgreSQL.
- GET de download verifica dono/manifesto, planeja pin, fixa diretório/lock e
  prefaz bytes antes dos cabeçalhos. Envia Content-Length exato e nome legado;
  corrupção inicial retorna JSON sem cabeçalhos CSV. Cada parte mantém cheque
  de hash/cadeia; interrupção posterior não confirma arquivo truncado. HEAD
  lê somente manifesto, sem pin/FS; Range é recusado. Sem conexão SQL entre
  yields. Fechamento protegido cobre término, erro e falha antes dos headers.
  Pins/heartbeat/close recebem timeout SQL2s/lock250ms para não esperar o
  controller indefinidamente; limite com lock real validado no PostgreSQL.
- POST/cancelamento/remoção passam pela barreira de manutenção; GET/status e
  download já congelado não iniciam trabalho operacional. Remoção só solicita
  retirada; quota não é devolvida no HTTP. Não altera objeto/task/wave/restore.

O modal **Configurações → Exportações CSV** abre somente por ação explícita.
Botão Atualizar é GET; polling5s somente com pedidos ativos, modal visível e
documento visível. Fecha/oculta aborta leituras e para o timer, não cancela job.
Cancelamento/remoção exigem confirmação; operações têm timeout de30s e não
são repetidas automaticamente. Intenção de criação é preservada em falha de
rede para retry idempotente; mensagem não desaparece no refresh de status.
Retry conhecido pode confirmar pedido anterior mesmo com Root pausado. Se ele
expirou, informa isso e exige outro clique explícito para uma nova exportação;
não promete futura conclusão desse pedido. Pedido incerto mais configuração
ausente NÃO aciona download legado silenciosamente.
IDs inteiros são enviados como token decimal JSON validado, sem Number().
Links/labels são construídos em DOM seguro, sem HTML dos dados, e download usa
o navegador, não Blob/StringIO inteiro na memória. Tabela e navegação são
limitadas; painel cabe no viewport e a tabela rola internamente.

Evidências intermediárias observadas: HTTP SQLite10 aprovados/35,06s; HTTP
SQLite/PG19 aprovados/91,90s; após corpo limitado/manutenção25 aprovados/140,60s.
Chromium14 aprovados/15,00s, com CSS da console, larguras1440/720/390, polling,
fechamento, rede incerta, bigint, paginação, XSS e download OFF. Screenshot dummy
`prm-export-modal-desktop.png` inspecionado localmente. Regressores de auth,
manutenção, contratos, jobs/runtime:379 aprovados/4 skips/281,68s antes do último
limite de corpo/timeout de pin e ajuste CSS. Não somar execuções sobrepostas.
Fechamento do checkpoint:

- `prm-export-http-pin-timeouts-final.xml`:58 aprovados/218,14s, SQLite/PG,
  repetindo HTTP e toda a suíte de retenção/pins após os timeouts. Inclui lock
  real de quota sem vazamento de slot e retorno503 limitado ao download.
- `prm-export-http-unmanaged-final.xml`:2 aprovados/10,35s, comprovando retry
  HTTP sem adoção de job interno sem reserva nem alteração de quota.
- `prm-export-ui-assets-idempotent-final.xml`:207 aprovados/1,05s, contratos
  finais da console. `prm-export-ui-idempotent-final.xml`:16 aprovados/16,16s,
  Chromium final, incluindo confirmação de pedido expirado/Root pausado e
  desaparecimento de configuração após erro de rede.
- Auditoria por identidade substitui23 HTTP anteriores pelos26 finais, inclui
  os32 casos de lifecycle e2 adicionais, substitui207 contratos pelos finais
  e acrescenta16 browser:436 casos distintos,432 aprovações observadas/4 skips,
  sem falhas/ausências. Evidência COMPOSTA, não soma de rodadas sobrepostas,
  execução única de436 ou regressão global do repositório. Os4 skips são
  variantes SQLite de concorrência cobertas no PostgreSQL.
- Compilação/diff e hashes main21 conferidos, XMLs e screenshot em
  `.worktrees/test-env/`. Dados HTTP são publicações Root de fixture e execução
  nativa real do job, não prova de escala/domínio completo nem aceite F5.

O primeiro TestClient travou no transporte ASGI do sandbox, reproduzido em
aplicação mínima sem banco; fora dessa restrição respondeu em0,37s. Execução
travada encerrada explicitamente e repetida com permissão local. Primeiro
ensaio browser não tinha dependências/path configurados; não tratar seus skips
como aceite. Dependências/Chromium locais existentes em `/tmp` foram usados,
sem downloads e com todas as URLs interceptadas. O teste com CSS encontrou e
permitiu corrigir painel maior que a tela; isso é validação de componente, não
da aplicação inteira na VM.

Ainda falta administração de quotas/ativação por CLI, demais produtores nativos
escaláveis e migração dos seis endpoints. O frame8MiB e builder source-report
de array inteiro continuam provisórios, NÃO solução final de escala. F4/F5,
telemetria, carga representativa e aceite operacional permanecem abertos.
Nenhuma VM/cloud, promoção em main ou automação executiva/cron/PAR nesta etapa.

### Insumos source-report sem documento inteiro — coordenador privado

`console_export_report_values.py` acrescenta ao ledger aplicado somente nome
da source e nome/status/previsão da wave, em packet versionado e allowlistado.
Aliases SQL privados limitam esses campos sem mudar campos de outros leitores.
Ledger antigo não é inventado: retorna necessidade de replay explícito. Ainda
falta instalar esse replay de metadados antes de ativar o produtor novo.
O limite de leitura do ledger da source respeita a completion basis já existente
(1MiB); isso não é leitura do relatório com todas as waves. Outros consumidores
do Root ainda selecionam campos próprios; aliases novos não provam limite físico
global dessas queries preexistentes.

`console_export_report_snapshot.py` implementa o coordenador COW privado:

- Uma captura ativa global, serializada pelo lock do Root; entradas seladas não
  ocupam a vaga. Tenant lógico do job e namespace físico são campos distintos.
- Header da source e fronteira de IDs são fixados no ponto aplicado inicial.
  Os três checkpoints de fatos necessários devem estar completos; cobertura
  ausente/em construção retorna preparação, nunca um relatório vazio.
  Membership combina duas buscas limitadas nos índices de source: fatos vivos
  e owners anteriores retidos. Ausência explícita exclui IDs baixos que chegam
  depois; remoção/reparent não fazem desaparecer waves do ponto congelado.
- Antes de sobrescrever ledger/células/fatos, `observe` preserva metadata e os
  cinco extremos temporais da wave, mais células `all:` alteradas. Extremos são
  top-one indexados, sem MIN/MAX do inventário. Célula ausente também é imagem.
  Tráfego de objetos de source estrangeira não consome sua quota de retenção.
- Fold percorre páginas das células derivadas por PK. Dimensões irrelevantes
  também avançam cursor pago; seus corpos não são lidos. Duas subqueries têm
  LIMIT antes do merge SQL, que ordena no mesmo collation do cursor. Não fazer
  UNION de duas coleções inteiras nem merge Python supondo collation ASCII.
- A fronteira de células fica fixa ao começar cada wave. Linhas concluídas
  deixam de exigir COW. Contadores são inteiros exatos até 127 bits; o codec de
  checkpoints bigint do journal não é usado para arredondar/restringir totais.
- Fases fonte/wave admitem um número fixo de PKs/extremos como uma entidade
  lógica, pagando bytes/deadline de cada leitura. Páginas pagam cada candidato.
  Start, avanço e leitura selada progridem também com uma entidade por unidade.
- Hashes, ordinais e cadeia terminada em EOF certificam as linhas nativas de
  16 campos; o leitor selado não depende de geração Root posterior. Falta ou
  corrupção é erro, nunca um arquivo truncado apresentado como concluído.
- Falha de orçamento/quota ao observar aborta só a captura privada em savepoint,
  não a escrita normal do Root. Retém inputs/quota para retirada posterior.
  Uso registrado é reserva lógica conservadora, não espaço físico/MVCC medido.

Limite deste checkpoint: tabelas desse coordenador existem apenas nos testes;
não há migração/instalação, guardas imutáveis nem hook/agendamento de produção.
O hook deverá ser colocado ANTES dos três conjuntos de escritas e ter overhead
reservado/contabilizado no orçamento real. Start precisará de uma fase quieta
ANTES do flush; chamar depois do flush com a versão anterior é incorreto.
Troca de namespace durante captura ainda exige integração de aborto/retirada.
Lease/reserva do job, adapter CSV, pin/retirada dessas tabelas e verificação de
guardas precisam ser conectados como um conjunto antes de expor o certificado.
O GC v42 não deve apagar esses inputs globais. Nenhum leitor público usa o novo
coordenador. O adapter8MiB atual e os seis endpoints CSV continuam inalterados.

Evidências locais observadas neste núcleo (SQLite e PostgreSQL em schemas
isolados; nenhuma VM/cloud): Root + integração + primeiros valores76 aprovados/
63,44s. As primeiras falhas foram tabelas ausentes/import de fixture nos testes,
corrigidas; não contar tentativas incompletas como aprovação. Durante a extensão,
o teste com total acima de bigint exigiu codec de valores nativos de127bits,
separado do codec de checkpoint. Metadados antigos/futuros, precisão Unicode,
NULLs/timestamps/CSV16 campos, 233 células com dimensões irrelevantes, rollback,
quota, owner estrangeiro, reparent, delete, ID baixo tardio, geração nova,
locks reais e SQL inválido real após before-image são exercitados.

- `prm-export-report-snapshot-quota-main21-final.xml`:80 aprovados/1 skip em
  81,51s, incluindo8 casos da referência main21; anterior ao probe adicional
  de EOF e repetido pelos novos módulos abaixo.
- `prm-export-report-snapshot-eof-final.xml`:74 aprovados/1 skip em32,54s,
  substitui a seleção dos dois módulos novos. Inclui orçamento mínimo de uma
  entidade e prova de EOF físico com página de1 linha: linha extra após o
  contador declarado também é erro, não conclusão. O único skip é a variante
  SQLite do lock advisory; concorrência real desse caso passou no PostgreSQL.
- Hashes main21 preservados; compilação/diff válidos; XMLs em
  `.worktrees/test-env/`. Evidência de componentes privados, não escala com
  milhões de objetos, ativação do novo adapter nem aceite operacional F5.
- Fechamento após exigir cobertura dos três índices:
  `prm-export-report-snapshot-coverage-final.xml`,78 aprovados/1 skip/34,11s,
  substitui os dois módulos novos da rodada de EOF. Novos casos recusam índice
  de waves ausente/incompleto antes de criar frame. Não somar as repetições.
- Regressão ampliada `prm-export-report-snapshot-regression.xml`:438 aprovados/
  4 skips/1109,31s em jobs, reservas, runtime, retenção, HTTP, Root e migrações;
  começou antes dos últimos ajustes dos módulos novos. Auditoria por identidade
  substitui seus61 casos pelos79 finais e acrescenta somente8 main21:468 casos
  distintos,463 aprovações/5 skips, sem falhas/ausências. Cobertura COMPOSTA,
  não execução única de468 nem suíte global. Os5 skips SQLite são variantes de
  concorrência/lock executadas com sucesso no PostgreSQL. Duração concorrente
  deste ensaio não é baseline de performance ou aceite F5. Nenhum teste vivo.

### Schema99 — integração do source-report incremental ao Root e aos jobs

Esta etapa substitui o limite de "coordenador somente em fixtures" do checkpoint
3082007 acima. O formato JSON96 permanece SOMENTE para jobs antigos/admitidos
nesse formato. Após schema99, um job novo de source-report usa linhas nativas
congeladas, sem copiar o relatório JSON inteiro e sem o teto raw8MiB desse
normalizador. O limite de input/output reservado do próprio job continua valendo.
Não há ativação automática de captura, flag de leitor, recursos ou storage.

- Migração99 cria tabelas/índices/guardas vazios e reseta somente checkpoints
  `sources`/`waves` das duas posições fixas do Root. O replay lê ledger em
  páginas e enfileira metadata sem a versão nova; pacotes atuais não são
  repetidos. Não enumera objects nem cria jobs, arquivos ou autorização.
  Descrições/checksums1–98 e fixtures main21 não são reescritos.
- `console_export_report_integrity.py` verifica shape, evento, estado e corpo
  das15 guardas. Leitura não instala/repara nada. Reinstalação preserva conjuntos
  parciais/custom/disabled; uma ausência SQLite com outras guardas presentes é
  tratada como possível desativação, não reparada silenciosamente. Guards/funções
  desconhecidos bloqueiam o uso. Contrato Root também integra o seed imutável.
- Guardas impedem edição dos inputs/linhas selados e abandono de captura ativa;
  retirada exige job terminal mais reserva RETIRING com dono/tenant/scope exatos.
  Frame não é apagado com filhos ou ponteiro ativo. Dados/protocolos futuros
  são preservados, não adotados nem liberados por suposição.
- `_flush` chama COW ANTES de células/ledger e do `facts.sync` posterior.
  São escritas derivadas do lote original já admitido, não outro worker/replay:
  até8*n+1 operações antes-imagem, teto1000, deadline do Root e16MiB lógico
  compartilhado com o filho de exportação na MESMA transação externa.
  `export_cow_processed` mede esse fanout separado das entidades originais;
  não somar essas duas unidades como se fossem objetos independentes.
- Se não couber orçamento/quota, aborta apenas a captura e mantém os inputs
  para retirada. Se nem o fence puder ser persistido (por exemplo, guarda
  custom bloqueando o aborto), a transação DERIVADA é revertida; estado/outbox
  originais e workers de transferência são independentes. Não permitir que
  uma futura reparação retome um snapshot que perdeu suas antes-imagens.
- Uma reserva real de job ainda sem ponto pode receber uma unidade quieta a
  cada32 versões: lote original vazio antes do início, mesmo sob tráfego
  contínuo. Unidades naturalmente vazias também são elegíveis. Essa fronteira
  é explícita e transacional; não rotular células já novas com versão antiga.
  Não exigir inbox global vazio: o ponto é aplicado, não o ORM mais recente.
  Metadata/checkpoints ainda em preparo aguardam; source recém-criada sem
  primeiro packet aguarda sua publicação, sem falhar/inventar relatório zero.
- `console_export_native_report.py` usa os mesmos intents/partes/manifesto
  assinados. Checkpoint privado v2 carrega cadeia do input, cursor e última wave.
  Reconstrução de parte usa exatamente o cursor planejado, inclusive se mudar
  o orçamento seguinte. Header/linhas progridem com uma entidade por unidade.
  CSV mantém16 campos, QUOTE_MINIMAL/CRLF, NULL vazio, UTC e inteiros exatos.
- Runtime não mistura os dois formatos de input. Jobs96 existentes usam seu
  adapter anterior; ausência de tabelas esperadas num banco99 não vira fallback
  JSON silencioso. Não adota job interno sem reserva. Nenhum caminho lê AWS/OCI.
- Retirada acrescenta fases ROWS/CELLS/WAVES/FRAME nativas, cada uma com páginas
  PK limitadas, incluindo chave composta das células. Não interpreta corpos
  JSON durante limpeza. Pins/locks de download e ausência física continuam
  obrigatórios; quota só sai após último arquivo, parte, input e ponteiro.
  Cancelados/falhos não são agendados para limpeza apenas na expiração futura.
  GC v42 continua imutável e não inclui esses dados globais.

Evidências intermediárias observadas: adapter assinado14 aprovados/16,05s;
guardas+adapter24/25,79s; runtime+guardas22/47,01s; Root real2/60,67s (SQLite/PG)
sob mudanças contínuas em objetos E nome da source, verificando CSV do ponto
anterior. Integração schema/runtime/guardas/adapter/Root42/137,34s; replay
seletivo8/4,79s; HTTP nativo autenticado2/14,33s, sem fallback para JSON e com
isolamento de dono. Falhas iniciais foram chamadas de fixture sem owner e uso
do serviço Download sem `chunks()`, corrigidas; não contar rodadas interrompidas.
Resultados se sobrepõem; não somar. Regressores finais são registrados abaixo.

Ainda NÃO encerra F4/F5. Permanecem builder/painel JSON source-report de array
inteiro, cinco outros adapters e seis URLs CSV diretas do servidor, administração
de quotas por CLI, medição de espaço/bloat do PostgreSQL, escala/UX geral e aceite
operacional. UI/jobs de exportação e mounts continuam opt-in. Main/VM/cloud
intactas; automação executiva/cron/PAR não iniciadas.

Fechamentos focados observados, ainda sem somar casos repetidos:

- `prm-export-native-admission-final.xml`:30 aprovados/121,80s, incluindo
  preparo de source nova, HTTP, Root e migração99/replay source/wave.
- `prm-export-native-fencing-final.xml`:24 aprovados/49,53s, todos os casos
  do runtime nativo. Guarda desativada invalida captura; guarda custom que
  impede fence reverte transação derivada. Protocolo futuro não é modificado
  nem adotado/automaticamente falhado. COW e produtor compartilham bytes.
- `prm-export-native-root-boundary-final.xml`:51 aprovados/111,44s, incluindo
  Root e integração geral após limpar marcador por unidade lógica.
- `prm-export-native-root-nested-final.xml`:2 aprovados/45,25s, substitui os
  dois Root reais anteriores. Além do tráfego contínuo, exige dentro de uma
  mesma transação que marcador de unidade vazia anterior NÃO permita capturar
  depois de um lote sujo novo; verifica defer explícito e ausência do frame.
- Fechamento ampliado `prm-export-native-schema99-regression.xml`:525 aprovados/
  5 skips/1443,96s em530 casos (Root/novos e antigos adapters/jobs/API/pins/
  retenção/migrações95–99/main21/canon). Começou antes dos ajustes finais de
  admissão/fence e marcador por unidade: auditoria por identidade aplica30
  de admissão (+12 novos),24 de fencing (+8 novos),51 de Root e os2 Root reais
  estendidos por último. Resultado COMPOSTO:550 casos distintos,545 aprovações/
  5 skips, sem falhas/ausências. Não é execução única de550 nem suíte global.
  Todos os skips são variantes SQLite de locks/concorrência aprovadas no PG.
  Não usar duração de testes concorrentes como baseline de performance/F5.
- Compilação/diff, manifesto99 e hashes main21 conferidos. XMLs preservados
  em `.worktrees/test-env/`; nenhum processo de teste permaneceu vivo. A única
  informação não rastreada prévia (`.worktrees/`) foi preservada. Sem VM/cloud,
  promoção main ou automação executiva nesta etapa.

### Administração explícita das exportações por CLI

`scripts/console-export-admin.py` administra somente recursos já instalados.
Executar no ambiente do controller com DATABASE_URL, senha e paths de exportação
já configurados; não chamar antes da janela/aceite do rollout. Não cria schema,
storage/chave, job, conexão cloud, flag pública ou backfill. Continua necessário
preparar o storage e seu mount opt-in pelo procedimento anterior.

Exemplos para a janela autorizada, NÃO executados em VM por este desenvolvimento:

```sh
sudo podman exec raijin-raikou-shin env PYTHONPATH=/app python3 scripts/console-export-admin.py status
sudo podman exec raijin-raikou-shin env PYTHONPATH=/app python3 scripts/console-export-admin.py configure --confirm --expected-revision 0 --global-jobs 16 --owner-jobs 4 --global-output-bytes 16GiB --owner-output-bytes 8GiB --global-input-bytes 4GiB --owner-input-bytes 1GiB --min-free-bytes 1GiB
sudo podman exec raijin-raikou-shin env PYTHONPATH=/app python3 scripts/console-export-admin.py status
# Usar a revisão corrente retornada acima; 1 é apenas exemplo de primeira configuração.
sudo podman exec raijin-raikou-shin env PYTHONPATH=/app python3 scripts/console-export-admin.py enable --confirm --expected-revision 1
sudo podman exec raijin-raikou-shin env PYTHONPATH=/app python3 scripts/console-export-admin.py disable --confirm
```

- `status` é somente leitura e não registra operação de manutenção. Mostra
  policy/counters O(1), revisão, Root, guardas, binding e prontidão do storage;
  não varre jobs/inventário nem imprime chave/URL do banco. Manutenção ativa,
  ausência de evidência ou share insuficiente não são anunciadas como admissão.
- Primeira `configure` deixa disabled. Alteração de policy existente preserva
  enabled, tenant, binding e contadores. `enable` é explícito e exige Root
  SHADOW completo, schema atual, storage/guardas válidos e share de input que
  comporte o frame. Não promove painéis nem inicia jobs.
- Quantidades aceitam inteiros exatos, com B/KiB/MiB/GiB/TiB nos campos bytes;
  não aceitar frações/float. Contagens/prazos são inteiros. `--expected-revision`
  é CAS opcional: se houver trabalho concorrente, buscar a revisão de novo.
- Escritas exigem `--confirm`, barreira de manutenção e ordem Root -> lock de
  configuração -> singleton de recursos; timeouts SQL/lock também cobrem a
  admissão/fechamento da barreira. Status não inicializa recursos; help e
  argumentos inválidos são tratados antes de carregar o engine.
- `disable` pausa admissão/processamento dos exports; não cancela jobs nem
  devolve quota. Funciona com mount/chave indisponível, preservando o binding.
  Inputs COW existentes continuam seguros/limitados; retomar exige corrigir
  storage e habilitar novamente. Limpeza também permanece pausada enquanto
  recursos estiverem desabilitados, não é uma forma de liberar espaço.
- Não há rotação/rebinding/reset de contadores por esta CLI. Binding divergente,
  guards inválidas e protocolos futuros exigem intervenção própria, sem
  sobrescrever materiais ou adotar dados. Policy menor que uso corrente não
  apaga o excedente: novos pedidos continuam sujeitos à quota real.

Uma reserva de input inválida menor que o frame agora falha somente o job,
sem ValueError escapar e suspender o Root. A CLI impede habilitar esse share;
o runtime permanece defensivo para configurações diretas/antigas.
Evidência CLI final:20 aprovados/1 skip/19,12s, incluindo contenção Root real
no PostgreSQL, protocolo futuro, ajuda sem engine, manutenção, confirmação e
preservação de quota. Integração runtime/API/storage:138 casos,136 aprovados e
2 skips/252,70s. Substituindo os16 casos CLI dessa integração pela revisão
final21, cobertura COMPOSTA de143 casos distintos:140 aprovados/3 skips, sem
falha/erro. Não é execução única/global nem aceite F5. Skips: contenção Root
e dois testes de locking/quota só exercitados de verdade no PostgreSQL.
XMLs `prm-export-admin-runtime-integration.xml` e
`prm-export-admin-readiness-final.xml` preservados em `.worktrees/test-env/`.

### URL direta do relatório CSV sem bypass do produtor assíncrono

`GET /api/sources/{id}/report.csv` agora responde303 para
`/?export=source-report&scope_id={id}` quando os paths privados de exportação
estão configurados OU o leitor `source-report` está promovido nesse escopo.
Não lê o corpo do snapshot, monta StringIO, admite job, enumera objetos/waves,
consulta cloud ou escreve arquivos. A existência da source é um PK de metadados.
Configuração quebrada, produtor desabilitado e storage ausente num escopo já
promovido não reabrem o caminho síncrono. IDs fora de int64 positivo retornam422
antes de binding/configuração. A resposta não contém caminhos, tokens ou chaves.
A barreira HTTP preexistente continua autoritativa: durante manutenção ela pode
responder423 antes do handler. Um303 encerra sua operação de admissão curta;
não há registro de execução de geração CSV nem enfraquecimento da barreira para
o caminho legado. O modal de pedidos/downloads continua com suas próprias regras.

A console espera a autenticação e abre o modal com um botão explícito **Gerar
relatório consolidado CSV**, identificando a source por seu ID exato. Navegar,
recarregar, atualizar estado ou repetir o evento de autenticação não faz POST.
O botão usa o mesmo fluxo owner-bound/idempotente já existente. Resposta perdida
preserva a chave do pedido; falha de configuração nunca redireciona essa entrada
de volta à URL antiga. O botão continua disponível para retentar a confirmação.
Parâmetros repetidos, outro kind e IDs inválidos não criam uma intenção.

Default-OFF, sem paths e sem promoção desse leitor, mantém os bytes/formato do
download anterior. Rollback síncrono exige essa combinação explícita; desabilitar
somente quotas não é um fallback. Referências administrativas internas continuam
podendo exercitar o CSV nativo, sem parâmetro público que habilite esse bypass.
Não houve nova flag automática, mudança de schema ou ação na VM.

Revisão final:Chromium32 testes/31,27s e API autenticada SQLite/PostgreSQL48
testes/215,23s, todos aprovados, sem skips/falhas/erros.80 casos distintos,
não suíte global/aceite F5. Confirmação verificada a1440/720/390px; captura móvel
inspecionada sem sobreposição ou botões fora do viewport. O browser usa fixtures
locais e a API somente bancos locais; sem contato cloud. Cobertos também falha
inicial de configuração e resposta obsoleta após fechar/reabrir o modal.
XMLs finais `prm-source-report-direct-csv-browser-accepted.xml` e
`prm-source-report-direct-csv-http-final.xml`, além da captura móvel,
preservados em `.worktrees/test-env/`. Rodada anterior teve2 falhas no teste
que consultava outro escopo não promovido; a revisão final substitui essa
evidência, não soma repetições. Compilação/diff conferidos; nenhum teste vivo.

Isso migra UMA das seis URLs grandes. Os cinco outros adapters/URLs e o builder
genérico de JSON source-report inteiro continuam pendentes; não confundir a
remoção do bypass HTTP com fechamento desse produtor ou de F4/F5.

### Relatório consolidado da source sem array integral — schema100

Esta continuação substitui o builder inteiro citado na pendência acima. O Root
publica somente metadados pequenos em `ui/source-report`, com `report_protocol:2`,
e uma linha por job interno `source-report-wave`. Esse job NÃO é outra flag de
leitor público. Cada linha inclui todos os campos anteriores da wave: contagens,
bytes, restore, previsão de serviço, intervalo de transferência e planejamento.
A publicação numérica lê apenas as células derivadas de dimensão `all:` (teto256
chaves, corpo4096 caracteres), metadados aplicados e extrema indexados. Não lê
inventário original nem enumera waves, tentativas ou histórico para produzir
uma linha. O header lê a source por PK e seus prefixos limitados em uma única
instrução SQL, evitando misturar duas versões em READ COMMITTED. Mantém o limite
existente de1000 prefixos de1024 caracteres, com admissão de8MiB para o header.
Snapshots desse relatório são serializados em UTF-8, com admissão de bytes
reais. Não expandir caracteres fora do BMP em pares ASCII `\\u`: esse detalhe
ultrapassaria8MiB no escopo máximo já permitido. Isso não aumenta o limite do
frame legado nem permite um array integral de inventário/waves dentro do header.

`GET /api/sources/{id}/report?limit=20&after=<cursor>` lê o header, até21 IDs de
membership derivados e no máximo20 snapshots de16KiB por página. Não faz
COUNT/SUM, lê células, waves originais ou inventário; não enfileira jobs nem
exportações. A seleção é keyset por ID de wave; cursor vinculado ao tenant,
geração e source. Cursor inválido/incompatível exige recomeçar (409); limite
fora de1..20 é422. Não há contagem global obrigatória. Snapshot ausente,
protocolo desconhecido ou corpo inválido é503/Retry-After, nunca um relatório
vazio inventado nem fallback para cálculo síncrono. Se há atualização pendente,
mantém a última linha publicada e indica STALE/REPORT_ROWS_PENDING.

O contrato é **LIVE_PUBLISHED_ROWS**, não um relatório congelado entre páginas.
`pagination.wave_points` identifica os pontos individuais; a versão/data do
envelope nunca parece mais nova que sua linha mais antiga. Inserções/remoções
podem ser observadas ao seguir as páginas. Quem precisa de um ponto único
imutável usa o CSV assíncrono COW, cujo layout de16 colunas não mudou. Um GET
neste JSON não cria esse ponto, não chama cloud nem altera estado operacional.
Default-OFF continua usando o relatório legado, sem paginação; passar `after`
sem promoção retorna409. A interface CSV já segue o modal de jobs explícitos.

Schema100 acrescenta somente `wave_cursor`/`waves_done` no pequeno controle de
bootstrap e reinicia os checkpoints de metadados de waves dos dois slots Root.
O preenchimento acontece em páginas pagas pelo mesmo tick, sem scan de inventário
no startup/migração. Planejamento é versionado no ledger; packet inválido
conhecido não causa replay infinito. Não há novas tabelas de dados, alteração
de GCv42, habilitação automática de flags ou execução de jobs no upgrade.

Uma aprovação antiga do JSON inteiro não aprova o protocolo2. A promoção exige
comparação completa da source na geração atual, com páginas de20 waves e SQL
nativo independente de referência por wave. Essa referência pode ler inventário:
é uma ação administrativa explícita, nunca um fallback de HTTP ou do Root. Há
lock Root, transação de referência consistente, barreira de manutenção e limites
de tempo/bytes. Exceder qualquer limite recusa a promoção completa; nenhum prefixo
é aprovado. A prova fica no journal de rotas existente (`sr2:` + UUID em base64,
26 caracteres), vinculada à geração. Regenerar Root exige outra prova; os registros
de prova antigos ainda não têm retirada específica, pendência de retenção de
metadados administrativos, não autorização para crescimento de snapshots CSV.

Comandos para uma futura janela autorizada, NÃO executados em VM:

```sh
python3 scripts/console-read-models.py validate-panel --panel source-report --scope-id 34 --confirm
python3 scripts/console-read-models.py promote-panel --panel source-report --scope-id 34 --confirm --max-report-bytes 134217728 --report-budget-seconds 120
python3 scripts/console-read-models.py demote-panel --panel source-report --scope-id 34 --confirm
```

Admissão padrão64MiB/30s; bytes8MiB..2GiB e tempo até120s. A CLI repassa os limites
ao gate, exige confirmação e não permite recursos para demote. O teto é orçamento
de comparação, não permissão para materializar um documento desse tamanho. Uma
source cuja referência completa não caiba nessa janela continua sem aprovação;
não elevar limites automaticamente nem alegar escala global comprovada.

A regressão de restore sem `restore_requested_at` confirmou a exclusão já
existente dos extrema/expiração, incluindo adicionar e remover o pedido depois
da primeira publicação. SQL nativo, linha JSON e primitiva temporal do CSV
concordam nos dois bancos. Não foi necessária alteração da regra operacional.
Uma execução intermediária falhou somente na comparação textual de UTC do
SQLite (com/sem offset), não nos contadores ou instantes; o teste compara agora
os instantes normalizados. Demote explícito também cria um OFF por source,
mesmo quando antes havia somente uma política global herdada, sem mudar outras
sources nem admitir jobs.

Evidência final COMPOSTA desta continuação:45 casos distintos aprovados de
API/Root/CLI source-report. A execução principal43 teve42 aprovações e1 falha
numa asserção nova que rejeitava o `OFFSET 0` implícito do LIMIT do SQLite;
não era leitura crescente. Os dois casos desse teste foram substituídos pelos
dois casos corrigidos do overlay, que também acrescenta dois casos de demote:
41+4=45 aprovados, sem falha pendente. Não apresentar o XML principal isolado
como uma execução toda verde. O overlay4 passou em79,24s; principal43 em603,52s.
Unicode1000x1024 e catálogo com2002 waves derivados estão cobertos, mas não
substituem uma baseline real de milhões de objetos ou multi-console.

Regressão atual de painéis/COW/CSV retido/API nativa:56 aprovados/334,91s.
Migrações e compatibilidade main21:91 aprovados/658,45s. CLI ampliada:56
aprovados/2,79s (9 já incluídos nos45 acima;47 complementares). Sem skips nessas
execuções, nem falhas de produto conhecidas neste recorte; não é suíte global
ou aceite F5. XMLs `prm-source-report-schema100-accepted.xml` (com a falha de
asserção substituída), `prm-source-report-schema100-overlay.xml`,
`prm-source-report-schema100-regression-accepted.xml`,
`prm-source-report-schema100.xml` e `prm-source-report-pages-cli.xml`
preservados em `.worktrees/test-env/`. Compilação/diff/história main21 conferidos;
nenhum processo de teste vivo ao fechar este registro.
Não encerra F4/F5: cinco adapters/URLs grandes, outros leitores de catálogos,
escala/telemetria, mounts reais e homologação continuam pendentes. Sem main/VM.

### Inventários grandes — revisão original e insumos escalares privados

`console_export_original_versions` e `console_export_inventory_values` iniciam
a preparação dos cinco adapters restantes. São primitivas privadas e ainda
NÃO estão ligadas ao Root, à migração/startup, a CLI pública, a uma URL ou a um
job. Schema de produção continua100. Importar, consultar prontidão ou instalar
as duas tabelas vazias NÃO cria controle de captura nem hooks nos originais.
Nenhum comando desta seção foi executado em VM.

Uma preparação explícita, com transação/orçamento do Root, pode instalar
marcadores baratos de revisão em oito categorias: objetos, sources, prefixos,
projetos, waves, tarefas, eventos e snapshot de recovery. Cada mutação relevante
troca somente um UUID por identidade; mudanças de PK invalidam também a antiga.
Exclusões deixam tombstone e reinserções/IDs baixos não podem reaproveitar o
marcoZERO. Antes de preparar guardas conhecidos, ZERO não é evidência válida de
estabilidade. Atualizações em campos não utilizados pelo CSV não alteram esse
marco. Triggers não copiam chaves, tags, metadata, erros, manifestos ou mensagens.
O próprio DML e a revisão confirmam/retrocedem na mesma transação.

Controle/protocolo desconhecido, definição customizada e guardas ausentes ou
desabilitados são recusados, não adotados/reparados. A validação PostgreSQL
confere corpo da função, linguagem, volatilidade, invocador, argumentos, eventos,
colunas observadas e estado do trigger. A comparação não colapsa espaços dentro
de literais/identificadores: dois schemas com nomes distintos continuam distintos.
SQLite confere a definição integral conhecida dos seus três triggers. Expandir
uma instalação íntegra preserva o UUID de tracking; não é uma operação de reset.
Todos os autores das mutações deverão ter privilégios necessários sobre esses
marcadores ANTES de uma ativação real; o módulo não concede permissões.

O header de um objeto faz um único SELECT por PK, incluindo o stamp e todos os
campos escalares dos dois CSVs de inventário. Identidade, revisão atual/histórica,
chaves de origem/destino, versão, bytes inteiros, tiers, estados e datas são
preservados, inclusive vazio/null. Para metadata/tags entram apenas seus tamanhos
em bytes, não os corpos. Strings VARCHAR têm substr limitado antes do driver;
valor incompatível é erro explícito, não truncamento. O packet é limitado64KiB.
Datas preservam o isoformat nativo usado no CSV legado; isto não cria outro
layout público ou um timestamp de transferência inferido.

Cada unidade paga entidades/bytes antes das leituras e compartilha o prazo do
chamador em TODAS as instruções. PostgreSQL recebe statement_timeout pelo tempo
restante e lock_timeout250ms. Prazo esgotado após DDL parcial desfaz o savepoint;
o callback é retirado antes da recuperação/fechamento da transação. Um writer
operacional ativo faz a preparação ceder, não esperar indefinidamente.

Limites importantes: stamp é somente um fence de linha. Header + tamanhos não
retêm textos e NÃO provam inventário completo, ordenação, ausência de phantoms,
snapshot por source/projeto ou EOF. Não registrar/promover adapter com essa
evidência. Ainda implementar, usando o mesmo produtor/lane e serviço de jobs:

- A ligação do stamp ao payload aplicado na mesma leitura do Root; original
  mais novo que a revisão aplicada não pode ser rotulado com o ponto antigo.
- Captura lossless, imutável e retomável dos textos, incluindo orçamento de
  buffers/TOAST, revisões concorrentes e admissão/retirada física dos insumos.
- Membership congelado e before-images de inserts/deletes/reparenting, com
  cursores indexados para milhões de chaves e ordem/valores do CSV anterior.
- Publicação de ponto/EOF, adaptação dos cinco layouts, replay exato dos parts,
  integração de quotas/retention/download pins e migração das cinco URLs.
- Migração metadata-only, preparação administrativa sob manutenção e política
  explícita para retirada dos epochs/tombstones globais, fora do GC de namespace.

Evidência final única:149 casos,146 aprovados/3 skips/50,56s, sem falhas/erros,
em `prm-export-inventory-originals-final.xml`. Os três skips são somente as
variantes SQLite de testes PostgreSQL (corpo da função ainda habilitada,
contenção DDL real e buffers/TOAST); as respectivas variantes PostgreSQL passaram.
Inclui os codecs CSV existentes, mas NÃO é teste end-to-end dos cinco adapters
ainda ausentes nem suíte global/F5. As execuções iniciais menores foram
substituídas: corrigidos o consumo de CursorResult no catálogo e um tipo errado
de fixture (`version_id` não é ID numérico), sem casts que ocultassem a diferença.

Um metadata JSON PostgreSQL de2MiB pouco compressível foi criado apenas no banco
local. O SELECT nativo real do header devolveu tamanho exato e seus buffers
ficaram dentro da margem fixa de16 blocos sobre o caso pequeno. Não extrapolar
essa evidência para captura de textos em blocos, rollout ou milhões de objetos:
esses caminhos ainda não existem neste recorte. Nenhum campo foi truncado para
fazer o teste passar. Compilação/diff conferidos e nenhum teste vivo no fechamento;
XML final preservado em `.worktrees/test-env/`.
Este recorte não ativa captura, não altera contadores/transferências e não
encerra F4/F5 ou a automação posterior.

### Blocos imutáveis de registros de inventário — estágio privado

`console_export_object_block` e `console_export_object_inputs` acrescentam
captura real de registros completos pequenos em blocos compactos, vinculados
ao job e à sua reserva. Continuam sem migração, import/hook do Root, adapter,
URL ou comando público: schema100 e os CSVs públicos permanecem como antes.
O job fica PREPARING e seu ponto continua ausente. Um bloco não é inventário
completo, membership congelado, COW de source/projeto ou EOF de exportação.

O acesso original agora oferece uma página de até64 PKs explícitos, com stamp,
todos os campos escalares e os dois textos no MESMO SELECT. Os textos entram
inteiros somente quando cada campo tem até32KiB; CASE aplica essa admissão no
banco antes do driver. Acima disso entram tamanho/stamp e o campo é marcado
para streaming, não substituído por vazio. IDs ausentes são retornados como
ausentes. Não há filtro que varra um prefixo até achar64 registros, COUNT/SUM,
OFFSET de catálogo ou busca crescente acionada pela console.

O codec compacto guarda nomes de campos uma vez no protocolo, não em cada
objeto. Blocos têm até1MiB e preservam Unicode, aspas, newlines, null, strings
vazias, inteiros e revisões históricas. Empacotamento é incremental: se o limite
atinge somente um prefixo da página, os IDs não consumidos retornam explicitamente.
Não serializar a página inteira num JSON crescente antes de testar seu tamanho.
O decoder verifica checksum, schema/protocolo, tipos/ordem, tracking e tamanhos;
chaves duplicadas, floats/inteiros enormes inesperados e dados malformados são
recusados. Não é novo layout do CSV: são insumos privados para seus serializers.

Um diretório pequeno por job controla ordinal e bytes imputados à reserva de
input existente. Append exige lease atual, PREPARING, source compatível,
recursos habilitados, orçamento e lock Root. O mesmo ordinal/pedido, após
resposta perdida, retorna o bloco ANTIGO sem reler originais nem cobrar outra
vez. Pedido divergente no mesmo ordinal é erro. Blocos permanecem legíveis
pela lease autorizada mesmo após alteração/exclusão do original, e outra lease
de outro job não adota esse bloco. Não há liberação contábil por ele ter sido
capturado: os inputs continuam cobrados até a retirada física.

O diretório declara input máximo e quota usada sem agregar a tabela de jobs ou
registros. O frame cobra4KiB; cada bloco cobra seu corpo real mais4KiB de
metadados. São limites lógicos conservadores, NÃO uma medida de bloat/RSS ou
garantia de espaço PostgreSQL. Campo/ordem/contagem/checksum do bloco são
imutáveis; guardas conhecidos recusam alteração e exclusão de inputs de job
vivo, protocolos futuros e customizações não são reparados. Scope inválido ou
quota excedida desfaz todo o append/savepoint. Quantum de uma entidade já pode
capturar uma linha ou retirar um bloco.

Retirada de input é paginada, apenas para source-inventory terminal e reserva
RETIRING compatível. Valida metadados/protocolo antes de excluir; remove o owner
somente após não restar bloco. Recursos desabilitados também pausam a retirada.
NÃO libera a reserva global, apaga outputs ou altera download pins: o dispatcher
de lifecycle ainda deverá provar e integrar o restante do protocolo antes de
habilitar esse adapter. Dados globais desses inputs não pertencem ao GC de
namespace; a verificação posterior dessa exclusão está registrada abaixo.
Migração/admissão pública e lifecycle próprio continuam pendentes.

Também há leitor privado de fragmento nativo por campo, mantendo o stamp e o
corpo no mesmo SELECT. Confere revisão, source, wave, flag de revisão e tamanho;
atualização, reparenting, exclusão/reinserção interrompem a captura antiga. EOF
retornado é só candidato: seu consumidor ainda deve verificar toda a sequência,
contagens e retenção. Não há atalho que aceite só o último fragmento como campo
completo. O caminho ainda não está conectado ao estágio durável de linhas grandes.

Para UTF-8, `substring` PostgreSQL pode buscar um prefixo desde o início, e a
conversão para saída binária não equivale a uma fatia barata do armazenamento.
Isso foi verificado no [código-fonte primário do PostgreSQL16](https://raw.githubusercontent.com/postgres/postgres/REL_16_STABLE/src/backend/utils/adt/varlena.c).
O leitor cobra conservadoramente dois tamanhos INTEIROS do campo mais output
antes do SQL, com deadline compartilhado. Ele recusa admissão maior que a unidade
Root, sem elevar o teto16MiB, truncar o texto, repetir eternamente uma operação
que nunca caberá ou fingir que8192 caracteres limitam o trabalho interno do banco.
Isso NÃO define um limite de negócio permanente: a política/estratégia para
células individuais de dezenas/centenas de MiB permanece pendente da decisão
solicitada ao operador e de um provedor adequadamente admitido. TB/PB por bucket
não implica células grandes. Banco não-UTF8 é recusado, evitando contagens de
bytes inconsistentes com o artefato UTF-8.

O acoplamento posterior ao stamp APLICADO do Root e o reaproveitamento da fila
durável estão registrados na seção seguinte. Ainda faltam membership/COW e índice por registro sobre
esses blocos, captura durável das linhas que exigem streaming, source/projeto
metadata congelados, adapters/renderização/point+EOF e integração completa do
lifecycle. Não ativar source-inventory com uma página parcial ou com WAITING:
MISSING/STREAM_REQUIRED. Os demais quatro adapters permanecem igualmente no
escopo; não trocar CSVs grandes por amostras nem aumentar o frame JSON antigo.

Execução final deste recorte:192 casos,189 aprovados/3 skips/80,43s, sem falhas
ou erros. Os skips são variantes SQLite de contratos exercitados no PostgreSQL.
Inclui rollback da transação externa após append, pausa de cleanup com recursos
desabilitados e recusa de retirar bloco de protocolo futuro, desfazendo também
as exclusões anteriores daquela unidade. Não é suíte global, validação de escala
ou aceite F5. XML `prm-export-object-inputs-final.xml` preservado localmente.
Sem main/VM/cloud/automação ou autorização de ativação.

### Revisões de exportação no ledger aplicado do Root — preparação explícita

Depois da preparação privada dos guardas de originais, o SELECT nativo do Root
inclui a revisão opaca no MESMO snapshot SQL dos seus campos numéricos/escalares.
O packet aplicado conserva `export_original_stamp`; não busca uma revisão mais
nova depois de ler a linha. Isso cobre as oito categorias do contrato privado,
inclusive campos usados apenas em exportações, como metadata/tags, error,
message e manifest. Não copiar esses corpos inteiros para o ledger numérico.

Não foi criada outra outbox ou outro consumidor: os triggers canônicos do Root
já capturam INSERT/UPDATE/DELETE dessas tabelas, inclusive alterações apenas de
texto. O clock privado continua sendo somente o fence transacional da revisão;
a notificação durável é a fila existente. Catálogos/rotas públicas e schema100
não mudam, e nada instala os novos guardas em startup ou por leitura HTTP.

Sem preparação, ou com guarda ausente/alterada/desabilitada, não há novo stamp
no packet. Uma próxima aplicação remove o stamp anterior sem impedir o avanço
numérico. O leitor de fences recusa a guarda inválida: não aceitar ZERO como se
o acompanhamento estivesse íntegro, reparar automaticamente ou usar o clock
mais recente para rebatizar um packet antigo. Linhas já aplicadas ANTES do
preparo continuam explicitamente sem stamp até passarem novamente pelo Root.

`read_applied` é um leitor privado pago de até32 PKs do ledger derivado, por
namespace/kind/identidade. Devolve só os stamps e os IDs ausentes, com referência
à geração/versão do controle. Packet antigo sem stamp é `None`, distinto de ID
ausente; nenhum dos dois vira zero/prova de cobertura. CASE aplica o limite de
64KiB em BYTES antes do driver; margem4x de trabalho, mesmo prazo SQL e contagem
de entidades são debitados antes da consulta. O parser retém apenas stamps,
recusa duplicatas, não finitos, tipo/identidade/protocolo incorretos e corpos
grandes. Não consulta originais, faz agregações, instala hooks ou enfileira trabalho.
Dentro de consume(), uma unidade suja ainda não pode usar a versão anterior do
controle como ponto do ledger novo: exige a fronteira quieta reconhecida pelo
próprio Root. Esse fence continua NÃO sendo um snapshot/point ou certificado EOF.

Próxima integração obrigatória: um stamp não permite recuperar um Text antigo
que mudou antes de sua captura. O coordenador deve conservar preimages completos
ou materializar/reconciliar todos os inputs ANTES de escolher a fronteira final,
acompanhando inclusões/exclusões/reparenting e IDs abaixo do cursor pela aplicação
Root. Não escolher o ponto primeiro e depois tratar a ausência do corpo antigo
como campo vazio, amostra ou linha omitida. Após selar, renderização e retomada
precisam usar somente inputs retidos, inclusive diante de exclusão/reinserção dos
originais. O aceite deverá simular a alteração ANTES da primeira leitura de
texto, não somente depois de um bloco já estar protegido.

O helper separado `request_applied_refresh` é uma solicitação EXPLÍCITA e paga,
de até32 identidades, para replay pela mesma fila/aplicação do Root. Usa o
namespace físico atual, sem mover a inbox canônica imutável dos produtores;
coalescência preserva escopo, bootstrap e queued_at preexistentes. Não enumera
originais, reseta baseline, cria outro driver ou devolve confirmação de captura.
O pedido e sua confirmação são transacionais, inclusive quando o prazo acaba
depois do INSERT. Não está ligado a GET, CLI ou admissão automática de exportação.

Proteção contra GC de geração conferida: os cinco novos metadados globais de
revisões/inputs não fazem parte da allowlist e `_table` os recusa. Não mudar o
contrato GC42 para acrescentar tabelas globais como se fossem namespaces. Isso
não fecha o lifecycle próprio de input/output, quotas, tombstones ou pins, nem
autoriza ativação/migração: esses trabalhos continuam pendentes.

Testes deste acoplamento incluem aplicação real, oito categorias, alteração só
de texto, concorrência depois do SELECT e rollback; leitores/replay também
cobrem orçamento, versão, contexto candidato, lock ocupado e prazo após SQL.
Confirmação final do acoplamento/leitor/replay:71 casos,70 aprovados/1 skip,
385,68s, sem falha/erro. Skip é a variante SQLite do lock advisory, coberto no
PostgreSQL. Coexistência com o source-report nativo/COW sob alterações contínuas:
2 aprovados/51,73s, em execução separada. Regressão ampliada:289 casos,
285 aprovados/4 skips/379,68s; inclui o ensaio local de100 mil objetos e dez
leitores sem SELECT do inventário nas leituras. Há48 casos de admissão comuns
às duas primeiras baterias; não somar repetições nem chamar isso de suíte global.

XMLs `prm-original-applied-final.xml`, `prm-original-report-coexistence.xml` e
`prm-original-root-regression-confirmed.xml` preservados em `.worktrees/test-env/`.
Compilação/diff conferidos, sem testes vivos. Rodadas anteriores substituídas:
ajustados a serialização de chaves tuple da fixture, o nome real da tabela
auditada, o contexto candidato do teste e a espera indevida por todos os clocks
futuros dos painéis. O teste de aplicação da inbox não equivale a declarar todos
os painéis quiescentes. Não é baseline de milhões, medição de bloat/espaço físico
ou aceite UX/F5. Sem promover main/VM ou começar o plano de automação.

### Inventário materializado antes da fronteira final — estágio privado

`console_export_inventory_snapshot` implementa agora o coordenador de inputs
completos da source, compartilhando lock, aplicação e orçamento do Root. Não
há outro consumidor, migração/startup que o ative, CLI, adapter registrado ou
rota CSV alterada por esse estágio. Schema100 e o contrato público permanecem.
O job ainda PREPARING não vira artefato READY por ter um snapshot SEALED.

O início exige lease/reserva reais, Source coberta, baseline/live membership
completos e guardas originais preparados. Guarda namespace, geração e contrato
Root; uma mudança antes do congelamento invalida a captura, sem rebatizá-la.
O inventário detalhado mantém a semântica de revisões atuais da rota legada;
isso não troca o resumo gerencial do último discovery completo pelo parcial.

Fases: seed finito pelo índice derivado source/object_id; captura em blocos;
conferência com o stamp aplicado; replay explícito quando o packet é anterior
ao preparo; congelamento na fronteira quieta; selagem ordenada com cadeia e EOF.
Durante o preparo, o hook antes do flush acompanha inclusões, exclusões,
reparenting e mudança de revisão, inclusive IDs abaixo do cursor. Não copia
Text/chaves no observador. Alterações puramente numéricas com stamp idêntico
não provocam recaptura. Revisão nova antes da primeira leitura de texto espera
o Root correspondente, em vez de fabricar um corpo antigo inexistente.

Somente seed concluído, todos os membros conferidos e ausência de pendentes
permitem escolher Root version/time. A partir de FROZEN, mapa e blocos não
podem mudar; a selagem é retomável em ordem de object_key/id e certifica todas
as linhas. SEAL não procura novamente os originais. Leitura usa ordinais,
blocos/checksums e stamps retidos: excluir originais ou trocar a geração Root
depois não muda os dados. O protocolo inteiro e a retirada admitem quantum1.

O diretório tem uma linha por identidade; os corpos continuam em blocos
compactos de até1MiB, normalmente até16 registros por captura paga, sem arquivo
por objeto/campo. A quota inclui frame, diretório, maior cobrança de chave já
observada e todos os blocos, inclusive versões substituídas. Guardas cruzados
impedem que o writer de blocos ignore a quota do mapa ou acrescente dados após
o freeze. Não aumentar quotas por conta própria: os defaults podem não admitir
sources com milhões de linhas; dimensionar por dados/overhead e espaço físico,
não pelo tamanho TB/PB dos objetos. Contabilidade lógica não mede bloat/RSS.

A fila pendente tem índice parcial ordenado com predicado literal, utilizável
também em plano preparado genérico. Índices/PKs/uniques, validade, método,
ordem, collation/opclasses e predicado conhecido são conferidos; ausência ou
customização não é reparada durante leitura/install repetido. Um ensaio local
PG com10k registros e um pendente confirmou esse índice sem Sort/Seq Scan.
A selagem usa frame numérico/ready/key/id, e a leitura usa job/ordinal; não há
COUNT/SUM, OFFSET nem varredura do inventário original no coordenador.

Só uma captura ativa: source-report nativo e esse preparo se excluem; entradas
já congeladas podem terminar depois. Fanout/bytes do observador compartilham
o orçamento existente. Falta de quota/prazo, término do job ou mudança Root
aborta apenas a captura conhecida e preserva inputs; a aplicação numérica pode
continuar. Protocolo desconhecido não é adotado nem consertado silenciosamente.

Retirada física privada é paginada: job terminal + reserva RETIRING compatível,
remover referências conhecidas, depois blocos/owner, por último frame. Não
apagar bloco ainda referenciado; recursos desabilitados pausam a retirada;
protocolo futuro mantém a unidade sem apagar seus inputs. Não libera quota
global nem outputs/pins. As três tabelas são globais e ficam fora do GC42.
Integração do lifecycle completo e de seu dispatcher ainda é obrigatória.

Limites ainda ABERTOS: os campos maiores que o inline continuam explicitamente
pendentes para provedor durável, sem truncamento ou ponto parcial. Não é limite
de negócio aprovado. Faltam serializers/adapters e URLs, spool de saída durável
para juntar muitas pequenas linhas em partes próximas de1MiB através de várias
unidades Root (não criar centenas de milhares de arquivos por orçamento),
lifecycle/publicação e demais quatro conjuntos de inputs. O CSV de projeto
exigirá roster/metadados congelados e UMA fronteira comum: juntar snapshots de
sources com versões distintas não fecha esse contrato. Escala de milhões,
montagens reais, baseline físico e UX/F5 permanecem pendentes.

Evidência final composta: confirmação do snapshot/Root45 casos,44 aprovados/
1 skip/178,00s; regressão de quotas/runtime/guardas/Root143 casos,142 aprovados/
1 skip/173,99s; integração/coexistência Root30 aprovados/535,40s. O skip é só
a variante SQLite do plano genérico PostgreSQL. Há37 casos de snapshot e6 de
integração sobrepostos às baterias; não somar repetições como uma suíte única.
A confirmação substitui esses casos anteriores após acrescentar o fence de
contrato. O contrato de índices PostgreSQL foi corrigido para comparar os
valores de collation independentemente do limite inferior dos arrays de catálogo.

XMLs `prm-inventory-materialization-confirmed.xml`,
`prm-inventory-materialization-regression-final.xml` e
`prm-inventory-materialization-root-final.xml` preservados em `.worktrees/test-env/`.
Compilação/diff conferidos, nenhum teste vivo. Isso não fecha a escala de
milhões, armazenamento físico, adapters/URLs ou F5. Não ativar na VM ou main.

### CSV privado de inventário com empacotamento durável de saída

`console_export_native_inventory` converte o inventário SEALED em um artefato
assinado pelo protocolo de jobs existente. Preserva as14 colunas, ordem,
valores, aspas mínimas, UTF-8 e LF do serializer legado de inventário. Retém
metadados/tags completos dentro da admissão inline atual, sem reler originais
depois do freeze. Valores inteiros de bytes não passam por float. Inventário
vazio completo deve produzir o cabeçalho, não um arquivo ausente ou ponto parcial.

O novo `console_export_spool` persiste o progresso entre unidades Root. Usa
blocos SQL de16KiB, imutáveis salvo a cauda append-only, e no máximo uma parte
de até1MiB em preparo por job. Assim não cria um arquivo por linha nem regrava
um BLOB de1MiB por pequena linha. `OPEN` acumula bytes/cursor atomicamente;
`PACKED` separa o fim da leitura da montagem/hash; a próxima unidade paga e
selagem muda para `SEALED`. Essa separação evita retentar indefinidamente um
último registro quando o leitor já gastou quase todo o orçamento de16MiB.

Somente parte cheia ou EOF comprovado admite um intent de saída. A escrita
física exige esse intent COMMITADO em transação anterior. Após fsync, confirmação
do journal, avanço do checkpoint e esvaziamento do acumulador são atômicos.
Rollback/resposta perdida deixa bytes e intent retomáveis, sem duplicar conteúdo.
Partes podem cortar uma linha/UTF-8 em qualquer byte; só sua concatenação binária
é o CSV, não arquivos de texto independentes. Não materializa o CSV inteiro.

O cursor inclui cabeçalho, número de registros completos, offset da linha e
cadeia dos inputs. READY requer EOF dos inputs e spool DONE vazio vinculado ao
mesmo produtor/ponto/checkpoint, além da assinatura existente. Sem completar
todas as linhas, não há artefato READY. Admissão de saída nunca trunca o CSV;
quota insuficiente é erro explícito. A quota de inputs reserva também o staging
inteiro antes do bind, somado aos mapas/blocos congelados. Essa é contabilidade
lógica; não mede disco PostgreSQL, MVCC/bloat, WAL ou RSS.

Guardas de banco impedem reescrever cauda, alterar parte selada, mudar vínculo,
apagar dados vivos ou continuar append após cancelamento. Leitura verifica
protocolo, diretório limitado, tamanho e hash. Guarda ausente/desabilitada não é
reparada implicitamente. Retirada privada aceita só job terminal com reserva
RETIRING, paga/exclui filhos conhecidos em páginas e por último o buffer. Não
libera quota global, inputs congelados, outputs ou pins. As três tabelas são
globais e estão fora da allowlist de GC por namespace.

Continua privado: sem migração, registro no dispatcher/ADAPTERS, URL, startup,
CLI de admissão ou ativação. Schema100 inalterado; `inventory.csv` público ainda
é legado. Faltam provedor de células grandes/encoder correspondente, integração
do lifecycle/dispatcher/URL, os outros quatro conjuntos/exportadores e aceite
global/escala/UX/F5. O teto de linha do encoder deriva exclusivamente do formato
inline já admitido; não estabelece limite permanente de negócio. Não iniciar
automação, atualizar main ou operar VM/cloud por este checkpoint.

Na regressão foram corrigidas duas fixtures antigas, sem mudar código produtivo
dos adapters já existentes: texto Unicode passou a exceder de fato dez partes
após normalização sem escapes ASCII; o ensaio Root/manutenção passou a preparar
o journal nativo que a migração99 instala. Um cabeçalho paginado de publicação
não é o corpo JSON histórico para exportação. O teste agora recusa imediatamente
job FAILED e inclui diagnóstico limitado, em vez de aguardar mais unidades sem
execução. Os casos focados foram confirmados, sem alteração produtiva legada.

Evidência do CSV:37 casos aprovados/188,76s; complemento final de admissão6
aprovados/26,06s (quatro repetem a comparação exata com quantum1/100); confronto
final com serializer REAL/Root2 aprovados/42,74s. Sem falhas/erros/skips nessas
baterias. XMLs `prm-inventory-csv-final.xml`, `prm-inventory-csv-admission.xml` e
`prm-inventory-csv-root-final.xml`. A confirmação anterior de40 casos é
complementar/sobreposta, não somar repetições nem alegar uma execução única.
Regressão final de snapshot, jobs, quotas/runtime, lifecycle/downloads, CSV de
source-report e HTTP:308 casos,303 aprovados/5 skips/467,60s, sem falhas/erros.
XML `prm-inventory-csv-regression-final.xml`; os cinco skips são variantes SQLite
de contratos específicos PostgreSQL. As duas falhas da primeira regressão
foram de fixtures legadas, explicadas acima, e a confirmação final as substitui.
XMLs preservados em `.worktrees/test-env/`; compilação/diff conferidos, nenhum
teste vivo. Evidência composta, não uma suíte global única. Não confundir testes
locais com baseline físico, aceite geral, escala de milhões ou produção.

### Lifecycle de inventário integrado ao mecanismo comum

`console_export_lifecycle` agora reconhece a retirada de jobs `source-inventory`
já explicitamente preparados. Depois dos intents de partes e da validação/
remoção do diretório, `SPOOL` retira o acumulador; `INVENTORY_INPUTS` retira o
mapa de referências, blocos/owner e frame congelado, em unidades paginadas.
Só então FINALIZE pode creditar a reserva. Não há segundo processo de GC,
deleção recursiva, descoberta de arquivos por prefixo ou consulta do domínio.
Guardas/protocolos/descritores conhecidos continuam obrigatórios; um input de
versão futura não pode ser apagado só porque o job ficou EXPIRED.

A proteção existente de downloads vale também para inventário: um pin vencido
não comprova que o cliente morreu. Antes de retirá-lo, o reaper prova ausência
do lock real do leitor. Enquanto houver pin, nenhuma parte, input ou quota é
removida. O intent de aposentadoria pode ser criado, mas a execução física
espera. Rollback após remover arquivo ou linhas derivadas preserva o mesmo
estágio/intent para replay; nunca repetir o crédito global.

Toda fase compartilha o prazo/byte budget da unidade Root e a ordem de locks
Root → recurso → job. Preflight confere guarda/owner/source/admissão e mistura
de formatos; sem copiar textos originais, ler corpos retidos de1MiB ou fazer
COUNT/SUM/OFFSET. O helper privado suporta cancelamento antes de existir um
snapshot, no meio da captura, já congelado ou durante staging/publicação.
Controle desabilitado pausa a limpeza; não reativar nem preparar por leitura.
Captura esperando célula grande, com owner e zero blocos, também é retirável.
A troca da geração/namespace ativo não invalida a retirada dos inputs globais
de um job antigo: autorização vem do job/reserva/vínculos retidos, não de uma
nova leitura do domínio ou da geração atual.

O finalizador comum verifica também as famílias opcionais dos novos inputs e
spool, inclusive ao liberar um relatório antigo. Um grupo deve estar ausente,
ou integralmente preparado com o protocolo/guardas conhecidos e sem registros
daquele job. Outros jobs são preservados; schema/guarda/versão desconhecidos
mantêm a quota, sem reparo/adoção. `object_inputs.ready` passou a conferir
colunas/PKs e tipo inteiro do protocolo, alinhado às outras famílias privadas.
Essa conferência é de catálogo fixo e PKs determinados, nunca de inventário.

A retirada terminal é executável pelo filho existente do Root, sem registrar
`source-inventory` em ADAPTERS para gerar jobs vivos. Não há migração/startup,
URL de inventário substituída, nova CLI, autoenrollment ou operação cloud.
Schema100 e flags existentes permanecem. O preparo das novas tabelas ainda é
explícito/privado. Streaming de células grandes, admissão/geração pública e
quatro outros exportadores, montagens reais/escala/UX/F5 continuam abertos.

Evidência final composta, SQLite/PostgreSQL locais: lifecycle/compatibilidade/
migração84 aprovados/462,74s; fronteiras de streaming pendente/troca de geração4
aprovados/28,55s; captura/snapshot/CSV104 casos,103 aprovados/1 skip/285,08s;
relatório nativo e HTTP28 aprovados/62,88s. Nenhuma falha/erro; skip somente
plano genérico PostgreSQL na variante SQLite. Ensaios iniciais34/40 casos e o
complemento anterior de streaming são sobrepostos/substituídos, não somar.

XMLs `prm-inventory-lifecycle-confirmed.xml`,
`prm-inventory-lifecycle-boundaries.xml`, `prm-inventory-lifecycle-inputs.xml` e
`prm-inventory-lifecycle-native-report.xml` preservados em `.worktrees/test-env/`.
Compilação/diff conferidos, nenhum teste vivo. Não é execução única/global,
baseline de performance/armazenamento físico, escala de milhões, UX ou F5;
não autoriza main/VM ou automação executiva.

### Geração privada de inventário na fila Root existente

`console_export_runtime` executa os jobs privados `source-inventory` através do
mesmo `_phase`/savepoint e da mesma fila de recursos. Claim/lease, uma fase por
unidade e liberação ao fim valem também para seed/captura, validação/replay,
freeze/selagem, bind e empacotamento/publicação/assinatura. Não há thread,
segundo consolidador ou geração pela requisição. O fluxo não precisa de um
operador chamando manualmente cada primitiva depois de criar o job de teste.

Essa integração não habilita o produto público: `ADAPTERS` segue somente com
source-report; `INTERNAL_ADAPTERS` não pode ser usado em capabilities/admissão
HTTP. O store precisa de identidade verificada e os schemas/guardas privados
precisam ter sido preparados explicitamente. Ausência/dano pausa com código
sanitizado e não instala nada. Inputs antigos JSON/COW com o mesmo ID são
conflito, não fallback. Protocolos futuros são preservados em quarentena.

Um novo Source PK ainda sem packet aplicado recebe espera de preparação, não
ZERO. A seleção/coerência é do Root aplicado; o PK nativo serve só à admissão.
Um registro que precisa do futuro provedor de textos fica PREPARING, sem ponto
ou arquivo, com `EXPORT_INVENTORY_STREAM_REQUIRED` e backoff visível. Depois de
uma revisão suportada pode retomar o mesmo job; pode também ser cancelado e
coletado pelo lifecycle integrado. Isso não substitui a implementação pendente
de streaming nem define um teto permanente de célula.

`quiet_turn_pending` inclui a captura/reconciliação de inventário, deixando de
reservar assim que os inputs são congelados. Corrigida uma interação real de
agendamento: aplicar backoff de segundos a uma fronteira lógica podia fazer o
job perder reiteradamente o turno reservado por versão, principalmente com
produtores rápidos. Somente `EXPORT_REPORT_BOUNDARY_PENDING`,
`EXPORT_INVENTORY_BOUNDARY_PENDING` e `EXPORT_ORIGINAL_APPLIED_BOUNDARY_PENDING`
permanecem imediatamente elegíveis. A fila justa e uma fase por unidade
continuam limitando tentativas. Erros de store, espaço, guardas, writer ocupado
e streaming não ganharam retry imediato. Orçamento e carga de reprodução foram
mantidos; não ajustar o teste só para deixar de observar a falha.

O teste de perda de resposta/rollback usa `projection_transaction`, como o Root
real: em SQLite, apenas `engine.begin()` antes de um SAVEPOINT externo permite
que o driver o confirme antecipadamente. O BEGIN físico é parte do contrato
produtivo, não um relaxamento da atomicidade da publicação.

Confirmação final de fila/inventário/Root real:24 aprovados/330,83s. Regressão
de relatório nativo, recursos/quotas e API:107 casos,105 aprovados/2 skips/
277,78s; skips apenas concorrência/lock PostgreSQL na variante SQLite. Nenhuma
falha/erro final. Os cinco casos focados da correção de fronteira são sobrepostos
e substituídos por essas confirmações, não somar como nova suíte.
XMLs `prm-inventory-runtime-final-confirmed.xml` e
`prm-inventory-runtime-regression-final.xml` preservados em `.worktrees/test-env/`.
Compilação/diff conferidos e nenhum teste vivo. As rodadas intermediárias que
reproduziram rollback/transação inadequada na fixture e a perda do turno lógico
estão explicadas acima; não ocultar a falha real de agendamento como flutuação.

Permanecem pendentes grandes textos/encoder, migração/preparo e admissão/URLs/UX
públicas, quotas dimensionáveis a milhões e outros quatro exportadores. Não
tratar geração privada de pequenas fixtures como baseline físico ou aceite F5,
nem atualizar main/VM ou iniciar automação executiva por este recorte.

### Decisão aprovada para a escala dos CSVs detalhados (2026-12-06)

A execução funcional não prova adequação ao volume real. Foi identificado um
limite estrutural no desenho privado atual: `_seed` enumera no máximo16 membros
por unidade (`console_export_inventory_snapshot.PAGE`), enquanto o controlador
espera pelo menos250ms entre unidades ativas (`console_read_worker._poll_delay`).
Para7.654.322 objetos, só esse seed exige ao menos478.396 unidades e119.599s,
aproximadamente33,2h, ANTES de captura/validação/selagem/serialização, SQL, I/O e
disputa de orçamento. É um piso teórico do código/defaults, não uma medição de
produção. Não aumentar cadência, limite Root ou quotas globalmente para escondê-lo.

Alternativas apresentadas ao operador:

- Recomendação: exportador dedicado SOMENTE LEITURA para os CSVs detalhados,
  com snapshot consistente nativo do PostgreSQL, uma concorrência/limites de
  CPU/I/O/memória próprios, artefatos/quotas/downloads e manutenção integrados.
  Não é outro consolidador de indicadores: executivo e automação futura seguem
  consumindo os modelos persistidos. Os CSVs detalhados passam a ter sua própria
  referência de snapshot do banco, que não pode ser rotulada como ponto Root.
  Perder esse snapshot em update/reboot/queda exige descartar/retirar a tentativa
  parcial e reiniciar a geração; arquivos já concluídos continuam preservados.
- Alternativa: manter somente a fila Root e reprojetar os lotes/estágios,
  persistência de textos e admissão para escala. Preserva a estratégia de
  checkpoints duráveis por unidade, mas a implementação privada atual não basta.

O operador aprovou "Exportador somente leitura separado (recomendado)".
A implementação seguirá essa opção para inventários de source/projeto,
manifesto, tarefas e eventos. A conexão de dados terá transação PostgreSQL
REPEATABLE READ READ ONLY; journal/quotas/artefatos serão controlados por outras
conexões. A proveniência identificará o snapshot nativo e a tentativa, nunca
um ponto Root aplicado fictício. Nenhum cursor parcial será reaproveitado após
perda da conexão/snapshot: retirar a tentativa anterior com fencing e accounting
antes de reiniciar do começo. READY e leitores vivos mantêm suas proteções.

Os componentes de artefatos, quotas, assinatura, proteção de downloads e cleanup
continuam úteis. O protótipo de inventário privado Root não será promovido como
solução de escala, nem serão ampliados globalmente seus limites para esse fim.
Executivo/automação continuam nos modelos persistidos; source-report nativo
existente não muda de produtor. A escolha resolve a pendência de arquitetura,
não comprova implementação ou escala. Não reduz o escopo da ferramenta inteira
nem libera os gates de UX/F5/automação. Trabalho restrito à feature, sem main/VM.

### Primitiva privada de snapshot dedicado e overflow de texto

`console_export_pg_snapshot.Snapshot` é uma fronteira de leitura, não um novo
dispatcher nem um produtor habilitado. Exige PostgreSQL/psycopg, usa uma única
transação REPEATABLE READ READ ONLY e nunca substitui sua conexão para retomar
um cursor. A proveniência identifica uma tentativa e o snapshot nativo por
hash, backend PID/início e horário observado, sem Root generation/version.
Não expõe a lista potencialmente grande de transações do snapshot no journal.

Uma operação de manutenção é registrada duravelmente, sob a linha de admissão,
antes da conexão de dados. Lotes verificam o controle fora do snapshot longo,
incluindo mudança de geração mesmo se uma manutenção entrou/saiu entre lotes.
Não há bootstrap ou reparo de evidência ausente. A confirmação só ocorre após
rollback e fechamento conhecidos da leitura. Se a conexão morre sem confirmação
ou o acknowledgement falha, a operação permanece registrada; o futuro supervisor
precisa provar o backend anterior encerrado antes de retirar/reiniciar a
tentativa. A primitiva não recupera órfãos por prazo/heartbeat.

Há limites locais de statement/lock/idle, duração total e linhas por fetch;
consulta paralela fica desabilitada e work_mem local em4MB. Não confundir esses
controles com limites globais de RAM/CPU/I/O ou benchmark. O cursor limita
quantidade de linhas, não o tamanho de um Text projetado. Os futuros provedores
devem usar projeções inline limitadas e `console_export_pg_cells` para overflow:
somente escalares de tamanho/quoting e substrings de8192 caracteres atravessam o
driver. O campo completo não é lido no Python. Isso NÃO impede PostgreSQL de
inspecionar/detoastar o original; UTF-8 substring não é acesso O(1) por bytes.

O overflow mantém QUOTE_MINIMAL, LF, vazios, aspas, vírgulas, CR e caracteres
multibyte do csv.writer legado para linhas com múltiplas colunas. Pode ler
fragmentos enquanto o cursor de linhas segue aberto, sem mudar o snapshot.
Não usar a preparação individual de overflow para cada célula comum de milhões
de linhas: a via rápida em lotes e os cinco provedores ainda são pendentes.

Confirmação local conjunta:74 aprovados/83,70s em snapshot, células e manutenção;
inclui um Text nativo acima de2MiB verificado por hash incremental sem reunir o
campo/CSV inteiro no Python. Quatro avisos FastAPI preexistentes; sem falhas/erros.
XML `prm-pg-snapshot-confirmed-final.xml` em `.worktrees/test-env/`. Rodadas58/45
anteriores são sobrepostas/substituídas. Uma rodada intermediária identificou
reutilização de id() de conexões coletadas no observador de SQL do teste; ele
agora retém/compara os objetos, sem permitir DML/commit da conexão de dados.
Compilação/diff conferidos, sem processos de teste vivos. Não é aceite F5 ou
baseline de milhões de linhas/armazenamento físico.

Pendentes: tentativas/journal/fencing e recuperação durável, publicação e quotas
dos parciais, reinício seguro com cleanup, cinco provedores, executor integrado,
preparo/migração/admissão pública, URLs/UX e escala/F5. Nada aqui habilita jobs ou
instala schema no startup/GET. Schema100 e capacidades públicas mantidos; o
executivo e os relatórios existentes não mudam de produtor. Feature somente.

### Journal privado de tentativas nativas e reaproveitamento de artefatos

`console_export_pg_attempts` mantém um job estável e uma tentativa identificada
por epoch/UUID. O preparo é explícito; não existe migração/startup/GET que crie
ou repare a família. Colunas/PKs/tipos e marker desconhecidos, metadados futuros
ou corrompidos mantêm arquivos e quota, sem adotar um formato novo.

O ponto protocol2 contém proveniência PostgreSQL própria. O envelope comum de
jobs e a cadeia/HMAC/parts protocol1 continuam os mesmos, preservando artefatos
Root existentes. Não há `root_version` ou `root_generation` fictícios. O ponto
nativo é imutável dentro da tentativa; o progresso não autoriza retomar um
cursor em outra conexão. O fim real do provedor ainda será responsabilidade dos
cinco adaptadores detalhados, não um agregado paralelo de indicadores.

A operação de manutenção e seu vínculo ao journal são confirmados juntos. O
snapshot mantém um advisory lock transacional derivado do job. Após obtê-lo,
precisa confirmar a proveniência sob a reserva/lease correta em outra conexão
antes de ficar disponível ao provedor. Uma abertura atrasada, ainda que já
tivesse registrado operação, não pode ler originais depois de ter sido cercada
e substituída. A conexão nunca inicia outra transação implicitamente para
continuar um cursor cujo snapshot acabou.

O verifier confere o ponto contra o testemunho mantido pelo leitor vivo e o lock
com PID/início do backend correspondente. Alterar os dois registros de
proveniência no banco, ainda que coerentemente, não muda o snapshot observado.
A limpeza só começa após fencing durável e obtenção daquele lock na conexão
de controle. Isso é prova de fim do snapshot anterior, mesmo em perda de rede;
não depender de TTL/heartbeat nem exigir que um backend ocioso já devolvido ao
pool deixe de existir. Registro de manutenção antigo só é retirado sob essa
prova. Fechamento tardio não afeta a operação de uma tentativa mais nova.

`PARTS → DIRECTORY_VALIDATE → DIRECTORY_REMOVE → RESET` remove no máximo uma
parte por chamada. O intento de fencing e as etapas de diretório devem vir de
transações confirmadas. Unlink/fsync e rollback SQL podem ser reexecutados sem
recriar/adotar bytes desconhecidos. Somente após ausência física do diretório e
das parts, o job ativo retorna PREPARING, sem ponto/checkpoint/chain anterior.
O accounting permanece integralmente reservado ao mesmo owner/job. Cancelado
ou expirado termina STOPPED, nunca reentra na fila. READY assinado não reinicia.

Pins, inclusive vencidos, e locks reais de leitores impedem limpar um arquivo
pronto expirado ainda em uso. Um artefato vazio também usa diretório e flock
verificados, sem parte artificial de zero bytes; o download aceita EOF vazio.
Entradas desconhecidas no diretório são preservadas. A reserva lógica mínima
de metadados não é medição de ocupação física ou um teto global de RAM/I/O.

O Root não captura/produz esses jobs nem lhes reserva turnos quietos. Sua
limpeza/finalização retém a quota enquanto existir journal nativo: a integração
de retirada terminal/crédito ainda falta. HTTP/UX já distinguem a origem nativa
e não anunciam download de adaptador não habilitado; isso não publica novos
tipos nem migra os cinco links legados ainda em uso.

Ainda faltam o executor/dispatcher de concorrência limitada e sua recuperação
automática, política operacional de recursos, liberação terminal integrada,
provedores em lotes, migração/CLI/admissão pública/URLs e escala/UX/F5. Nada
altera o produtor do executivo/futura automação ou autoriza main/VM/cloud.

Provas finais locais desta etapa (sobrepostas, não somar):

- Journal/armazenamento104 aprovados/77,91s;
  `prm-pg-attempts-journal-store-final.xml`.
- Nativo/snapshot/células/store/lifecycle/HTTP228 aprovados/538,51s;
  `prm-pg-attempts-final-confirmed.xml`.
- Jobs, recursos, lifecycle, inventário privado, HTTP e migrações260 casos,
  256 aprovados/4 skips/1038,56s; `prm-pg-attempts-shared-regression.xml`.
- Quatro casos explícitos de fronteira/agendamento Root4 aprovados/204,28s;
  `prm-pg-attempts-root-regression.xml`.
- Modal completo Chromium33 aprovados/39,33s;
  `prm-pg-attempts-browser-confirmed.xml`.
- Complemento do finalizador3 aprovados/10,61s;
  `prm-pg-attempts-finalizer-confirmed.xml`. Perder a linha do journal não é
  permissão para o Root creditar quota de um ponto nativo ainda não integrado.

XMLs em `.worktrees/test-env/`; skips apenas contratos PostgreSQL na variante
SQLite. Quatro avisos FastAPI preexistentes nas rodadas de backend. A primeira
execução Chromium sem pacote disponível só pulou os casos; a confirmação usou
as dependências locais existentes em `/tmp/raijin-prm-browser-deps` e
`/tmp/raijin-prm-browsers`. A primeira seleção -k de fronteiras só confirmou
nove casos nativos; os quatro nós explícitos posteriores cobrem o Root antigo.

Os ensaios intermediários de artefatos vazios identificaram/fixaram EOF sem parte
no download e o diretório marker-only anterior à primeira publicação: reconhecer
ausência de .writer exige verificar que NÃO existem partes/arquivos desconhecidos.
O storage não adota nem remove esses arquivos para permitir retry. Compilação/diff
conferidos; nenhum teste vivo. Não é validação de milhões de registros, limite
físico de armazenamento ou aceite operacional F5.

### Cinco provedores CSV e executor nativo privado

`console_export_pg_csv` implementa inventário de source/projeto, manifesto de
wave, tarefas e eventos no snapshot PostgreSQL aprovado. As colunas, ordenação,
nulls, datas, quoting e revisões seguem os serializadores legados reais; isso
não altera o formato público do resumo executivo nem antecipa sua automação.
Inventários usam revisões atuais; manifesto preserva todas as revisões da wave
ou o manifesto de recuperação gravado, sem reinterpretá-lo a partir do estado
vivo. Chaves de destino congeladas não são recalculadas por configuração nova.
Eventos preservam a source explícita, com fallback para a source da wave.

Projeções SQL textuais limitadas e cursor servidor fornecem até128 linhas por
lote, ou menos se o snapshot exigir. Células normais não fazem consulta individual;
Text grande usa o transporte de overflow no mesmo snapshot. Metadados do projeto
são lidos por source, sem lista de todas as sources/objetos no Python. Prefixos
seguem o trim Unicode/ordenação/deduplicação legados, inclusive o erro por
sobreposição. Lista de prefixos grande também é fragmentada. A implementação
importa projeções de leitura próprias, não `app.main` ou SDKs cloud; elas nunca
são DDL de instalação. Os tipos são comparados aos modelos reais nos testes.

`console_export_pg_worker.execute` executa UM job já admitido e inscrito no
journal, por chamada explícita. Um lock do slot de leitura na própria transação
de dados impede dois jobs de varrer os originais simultaneamente. A conexão
não é substituída em falha. O provedor só atesta EOF natural; o executor confere
contadores e empacota fragmentos de até64KiB em partes de até1MiB. A intenção
SQL deve estar confirmada antes da publicação física e a publicação assinada
READY ocorre somente com EOF/counters/lease/proveniência válidos. Manifesto
vazio é válido, sem parte de zero bytes. A confirmação de repouso vem depois
do fechamento da transação de leitura.

Há reserva de saída, verificação de identidade/headroom do volume antes de
iniciar e por parte, pacing independente de16MiB/s e esperas interrompíveis de
até50ms. A guarda local barata é checada por fragmento; a barreira completa é
mantida entre lotes/fragmentos SQL, antes das partes/EOF e ao menos a cada250ms
durante pacing/transporte ativo. Não há reflexão/lock de schema por linha CSV.
Isso não é limite físico de CPU/RAM/I/O do processo ou do PostgreSQL: o launcher
independente e suas restrições operacionais ainda precisam ser integrados.

Parciais interrompidos vão para RETIRING, com quota preservada e sem retry nesta
chamada. Só a limpeza comprovada do journal permite novo snapshot/epoch. Escopo
removido, prefixos inválidos ou quota de saída excedida são falhas terminais;
cancelamento não se transforma em READY ou reinício. Erros são códigos
sanitizados, não SQL, caminhos, credenciais ou conteúdo do CSV. O executor não
instala schema, não cria jobs, não registra handlers HTTP e não roda no Root.

Confirmação local conjunta:151 aprovados/296,01s, sem erros/skips, nos cinco
provedores, executor, snapshot, overflow e journal. XML
`.worktrees/test-env/prm-pg-providers-worker-confirmed.xml`; quatro avisos
FastAPI preexistentes. Há comparação byte a byte com as cinco rotas legadas,
partes de múltiplos MiB/linhas divididas, Text grande, pré-commit físico simulado,
manutenção, cancelamento, quota, concorrência por slot e orçamento de lote.
As rodadas90 e13 anteriores são sobrepostas, não somar como evidência distinta.
A rodada interrompida não tem resultado global; o único erro reproduzido foi
ID duplicado da fixture antes de executar o exportador, corrigido explicitando
IDs do lote sintético. Não é benchmark de milhões nem aceite F5.

Continuam pendentes integração terminal de retenção/crédito de quota, supervisor
e seleção automática de jobs, launcher/configuração/migração/admissão/URLs/UX,
medição representativa e gates operacionais. Schema100 e capabilities públicas
continuam inalterados. Somente feature; sem main/VM/cloud/cron/PAR.

### Retenção terminal privada dos artefatos PostgreSQL

`console_export_pg_retention.retire` executa uma única fase confirmada pelo
chamador. READY não é apagado por perda de heartbeat ou interrupção do processo:
somente cancelamento, falha, expiração ou remoção explícita já admitida pelo
lifecycle tornam o job elegível. Admissões desabilitadas não impedem retirar
dados terminais. Não há varredura do volume nem instalação/reparo de schema.

A reserva continua integralmente cobrada até a comprovação final. O ticket
compartilhado e o journal nativo conservam intenções entre transações: no máximo
uma parte de1MiB por chamada, validação do diretório vazio, intenção de remoção,
remoção e confirmação de ausência. O estado STOPPED e a etapa FINALIZE precedem
o crédito numa transação posterior. O tail SQL de contabilidade é compartilhado
com a retenção Root, mas o Root continua recusando pontos/journals nativos.

Antes da limpeza, validam-se proprietário/reserva/binding/identidade do volume,
protocolos, estrutura conhecida das tabelas e ausência de insumos conflitantes
Root/COW/spool. Não se selecionam Text/Binary desses insumos nem se adotam seus
registros como nativos. Protocolo futuro, schema parcial/customizado, hash de
parte divergente ou arquivo desconhecido conservam os dados/cotas necessários
à investigação. O comprovante DONE e o tombstone da tentativa são preservados;
repetir a chamada final não devolve quota outra vez.

A limpeza exige a guarda transacional do snapshot antigo, além de ausência de
pins e lock real de download. TTL não comprova morte de leitor. Queda depois de
unlink/rmdir, mas antes do commit, repete a intenção conhecida sem apagar dados
de outro job. Nenhum cursor nativo é retomado contra outro snapshot.

Cada fase tem deadline lógico próprio de2s, configurável privadamente entre
10ms e10s. Reflexão/SQL dividem o mesmo prazo decrescente, com timeout de statement
até2s e lock até250ms, e a confirmação final também verifica o prazo. Rollback
dos savepoints aninhados continua possível após esgotamento. O prazo não é
preempção física de filesystem/I/O: se o passo físico termina tarde, sua intenção
permanece para replay. Limites físicos e o processo independente continuam no
escopo do launcher/supervisor, ainda pendente.

Esta primitiva ainda não é seleção automática, CLI pública ou executor de
manutenção. A integração operacional do supervisor deve admitir cada fase no
protocolo de manutenção e recuperar sua própria operação em caso de queda.
Capabilities públicas, schema100 da feature e flags permanecem inalterados.
O caminho de upgrade da nova main22 também precisa ser compatibilizado antes
de qualquer promoção: sua revisão22 não pode ser confundida com a revisão
experimental22 desta branch, nem ter descrições/checksums relabelados.

Confirmação local:107 aprovados/387,25s em retenção/journal/executor, sem
erros/skips, e18 aprovados/113,37s na regressão selecionada dos finalizadores
Root de relatório/inventário (62 casos fora da seleção). Quatro avisos FastAPI
preexistentes por suíte. XMLs `.worktrees/test-env/prm-pg-retention-confirmed.xml`
e `prm-pg-retention-root-regression.xml`. Rodadas intermediárias29/39 são
sobrepostas; não somar como casos novos. Não comprovam escala física, ativação
pública, aceite de produção ou conclusão do plano integral.

### Convergência explícita main22 e acompanhamento histórico paginado

A base canônica `c18d36e` da main acrescentou a dispensa de waves concluídas,
com uma revisão22 diferente da antiga revisão privada desta feature. A
feature passa para v101, reconhecendo SOMENTE as duas descrições/checksums
exatos de22: conserva descrição, data e checksum de cada recibo existente.
Somente checksum legado nulo é normalizado com sua própria descrição conhecida.
Não adota experimentos em outro número, descrição desconhecida ou hash misto.
O preflight falha antes de DDL/normalização nesses casos e em tipo desconhecido
do novo campo. A declaração exata `TIMESTAMP WITH TIME ZONE` da main é aceita
no SQLite mesmo quando o driver a reflete como NUMERIC; isso não permite uma
coluna NUMERIC/INTEGER arbitrária. Em PostgreSQL exige timestamp com timezone.

O upgrade parte da main21 congelada independentemente e do delta main22 real,
não de um ORM da feature fingindo ser a produção antiga. A main22 recebe a
fundação antes das dependências de23; a antiga feature100 recebe o campo
aditivo e101. Domínio, dispensas e recibos são preservados. Instalação OFF
permanece OFF. Para gerações com captura já ativa,101 solicita a republicação
global da fila e reinicia apenas checkpoints de metadados de projetos/waves;
o Root enumera esses metadados em páginas. Não há replay de objetos, alteração
de flags, ativação de capture ou promoção para main/VM.

O DTO rico da fila agora inclui `failed_files/failed_bytes` já existentes nas
células. O novo acompanhamento histórico tem um ponto independente e limitado
por wave (`ui/restore-monitor-wave`), publicado pelo mesmo Root. GETs promovidos
leem até25 pontos e metadados de navegação; não agregam objetos/fila nem leem
células/ledger. Todos os estados, inclusive COMPLETED, preservam seus números.
Dispensa/reabertura/ações continuam decididas pelo banco operacional. Pontos
ausentes/futuros/corrompidos/owner divergente dão preparação, sem fallback caro;
dados pendentes retêm referência temporal e estado STALE. A interface preserva
a última página e mostra data/desatualização. A publicação notifica somente a
fila do projeto, após commit e respeitando sua flag de rollout.

O acompanhamento exige ainda comprovante próprio, vinculado sem perda à UUID
da geração no journal administrativo de rotas. Uma flag antiga da fila não
habilita automaticamente esse novo consumidor nem uma geração substituta.
Validar/promover `transfer-queue` compara também todas as waves históricas,
inclusive dispensadas, com agregação independente dos originais em páginas
de25. Somente essa comparação administrativa admite a leitura dos objetos;
não roda no Root, startup ou GET. Tempo/bytes lógicos de30s/16MiB e timeout SQL
limitam o ensaio; falha/divergência/limite excedido não certificam um prefixo.
Flag e comprovante são confirmados na mesma transação. A comparação da fila
registra operação na barreira de manutenção, inclusive no caminho de exceção.

Confirmações locais da integração:24 casos de upgrade/HTTP,252 de interface,
63 de painéis/fila,38 do monitor/gate/fila/HTTP e109 de relatórios/migrações.
Suítes sobrepostas, sem skips/erros; não somar como testes únicos. Testes
complementares confirmaram PostgreSQL READ ONLY/SSE, preservação do ponto,
limite SQL do corpo anterior e rollback por projeto sem flag exata preexistente.
O último revelou/corrigiu UPDATE sem efeito: o rollback agora faz upsert OFF
explícito, preservando os comprovantes existentes. Detalhes/XMLs/tempos estão
no diário do plano. Quatro avisos FastAPI preexistentes nas suítes de backend.
Não são baseline representativa, aprovação na VM ou encerramento do plano.

Essa integração também incorpora os patches de interface autorizados na main
(tooltips, feedback, descarte de rascunhos e animação) sem perder o modal de
exportações da feature. Nenhuma mudança PRM foi promovida à main. Permanecem
pendentes admissão/URLs/UX públicas dos cinco CSVs nativos,
medições representativas, auditoria final dos demais leitores e F2/F5/aceite
operacional. Não inicia a automação executiva, cron, PAR ou operações cloud.

### Serviço independente dos cinco CSVs e implantação inativa v103

A migração v103 instala os dois journals nativos vazios e seu recibo. Não
inscreve jobs, inicializa storage, muda quotas/capture ou promove leitores.
Família parcial/futura/incompatível impede a migração antes de reparos. Depois
de103, mesmo a perda das DUAS tabelas impede fallback para o Root: o recibo
continua tornando a família obrigatória. O serviço exige a revisão corrente
exata e o recibo103 íntegro, além do binding/storage e controles existentes.
Uma fixture privada sem recibo pode testar a biblioteca, mas não iniciar o
serviço de implantação. Import/`--help`/OFF não inicializam banco ou arquivos.

O launcher de produção mantém tudo OFF por padrão. O marcador root-owned,
privado e vazio `/etc/raijin-data-migration/console-export-native.enabled` é
um opt-in ADICIONAL ao `console-export-storage.enabled` e ao storage/chave já
inicializados pelo procedimento explícito. Não há criação automática desses
marcadores, diretórios ou chave. Opt-in nativo sem storage válido é recusado.
Não executar esse procedimento na VM antes da autorização/janela operacional.

Somente o startup FULL inicia `raijin-console-detailed-export`, com a mesma
imagem SHA dos demais componentes, sem portas ou mounts AWS/OCI: DB secret,
storage de exportação, chave de assinatura e diretório de heartbeat. Limites
do processo:1 CPU,512MiB,128 pids; a configuração Python conserva16MiB/s de
pacing,128 linhas por batch, snapshot de até6h, statement2s/lock250ms/idle30s,
fase de controle2s. CPU/memória do container NÃO limitam o backend do banco;
planos, carga/interferência e dimensionamento continuam pendentes de F4.
Esses defaults não autorizam diminuir validações para passar benchmarks.

Heartbeat privado/atômico a cada5s mantém prontidão durante snapshots longos,
sem certificar progresso nem encerramento. STARTING/RETRYING/STOPPED não são
READY. Revisão completa é obrigatória. Falha de escrita sinaliza interrupção
ao snapshot. A API exige esse heartbeat adicional somente quando o launcher
publica `RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED=1`; flag malformada bloqueia.
Os cinco participantes obrigatórios de manutenção continuam os mesmos; o
snapshot nativo participa pela operação durável, não por um sexto participante
incondicional. Nunca libera manutenção automaticamente.

Parada, bootstrap com falha/substituição, reinstalação e restore PostgreSQL
incluem o container opcional mesmo se o marcador for removido. Bootstrap
reconcilia presença do processo e requisito da API, evitando reaproveitar uma
instalação que ainda tenha o antigo opt-in. WEB-only não reinicia o exportador.
Testes de launcher usam shell fakes: não comprovam mounts/cgroups em uma VM.
Admissão pública e URLs/UX foram conectadas no fluxo ativo descrito no início
deste runbook. Mounts reais e escala ainda precisam fechar antes do gate
operacional; não há feature→main ou deploy.

Validação local deste fechamento:167 casos distintos,0 falhas/erros/skips nas
quatro suítes finais `prm-native-{schema103-service,supervisor-deployment,
upgrade-readiness,launcher-guards}-final.xml` em `.worktrees/test-env/`.
Inclui upgrade real main22/linhagem privada, recibos sem alteração, famílias
ausentes/futuras, recusa de int4 no PostgreSQL e serviço gerando CSV com
heartbeat READY durante a execução/STOPPED ao encerrar. Suítes sobrepostas
foram descontadas. Quatro avisos FastAPI preexistentes, sem relação com o patch.

## Marco E-CSV — CSV executivo manual e fundação,07/12/2026

**Atualização posterior, schema120:** foi autorizada preparação automática
para projetos ativos e validade mínima configurável, padrão2h. O procedimento
atual está no [runbook automático](executive-csv-automatic.md). O registro abaixo
descreve a entrega original8044262/schema119; a exigência manual de bootstrap
e promoção para o CSV foi substituída pela nova decisão.

Este marco tem autorização específica para publicação na main, incluindo a
fundação e migrações, sem esperar o aceite global dos demais leitores. As
referências históricas acima a “sem feature→main” descrevem os checkpoints
anteriores. Não autorizam nem comprovam implantação na VM. Agenda, Automation,
PAR e upload OCI não fazem parte desta entrega manual.

Código publicado na main em07/12: `80442620c78953886870dc52e547d1d40632f3c4`,
integrando as proteções da antiga ponta `00723cf`. Schema exigido119. Nenhuma
VM foi atualizada, nenhum leitor adicional foi promovido e nenhum bootstrap
ou serviço opcional foi habilitado nessa publicação.

### Uso e disponibilidade

No resumo executivo do projeto, o primeiro clique explícito em **Exportar CSV**
registra um pedido e abre o acompanhamento. **Gerar novo CSV** solicita outro;
reabrir um pedido confirmado, atualizar ou baixar não cria novo job.
O pedido persiste por usuário/projeto. **Tentar mesmo pedido** reutiliza a chave
se a resposta ao POST se perder, evitando duplicação. Fechar a tela interrompe
somente o acompanhamento; **Cancelar pedido** cancela um pedido ainda pendente.
O botão de download aparece apenas após persistir o corpo completo e sua
referência de geração/versão/data UTC. Um relatório anterior não é anunciado
como retrato atual e continua acessível caso uma nova tentativa falhe.

A geração é consumidora do resumo executivo publicado pelo consolidador
compartilhado. Não consulta inventários, não lista buckets, não chama STS,
não prepara/resume bootstrap nem cria discovery/restore/transferências.
Um turno de geração alterna com o trabalho do produtor; nenhum novo worker ou
participante obrigatório de manutenção é introduzido. A manutenção impede
admissão e geração; download pronto permanece disponível sem reter transação
durante a entrega. GETs de status/histórico leem apenas metadados pequenos.

**A migração não torna os dados prontos.** Em uma instalação nova da fundação,
Root/capture e leitores permanecem OFF. O administrador precisa preparar o
resumo em escopo explícito e validá-lo antes de promover somente `executive`
para o projeto. Usar o procedimento de bootstrap com orçamento/checkpoint
deste runbook e o CLI `scripts/console-read-models.py`; consultar `status` antes.
`promote-executive --project-id ID` requer o ponto completo e coerente;
`demote-executive --project-id ID` reverte esse leitor sem apagar artefatos.
Não executar `expand-bootstrap --all` nem promover outros painéis como efeito
colateral do CSV. Nenhum desses comandos foi executado na VM nesta entrega.

Enquanto não promovido/preparado, o job permanece WAITING com motivo explícito.
Inventário desconhecido, snapshot antigo/incompleto ou re-discovery em curso
também impedem criar um novo CSV “atual”. Não há fallback para o cálculo pesado
antigo nem arquivo vazio como substituto. Backoff5–60s, até360 tentativas;
esgotado esse limite, o pedido falha e o usuário pode solicitar outro após a
correção. O último arquivo válido não é removido por essa falha.

### Contrato público alterado

O antigo GET `/api/migration-projects/{id}/executive-summary.csv` passa a
redirecionar303 para o acompanhamento, sem criar um job via GET. Integrações
devem usar POST `/api/migration-projects/{id}/executive-exports` com
`{"request_key":"32-caracteres-hexadecimais"}`, acompanhar o ID retornado e
usar a URL autenticada de download quando READY. Mesma chave/usuário é
idempotente. RBAC/CSRF usuais continuam exigidos; os jobs e downloads são
restritos ao proprietário, não existe URL pública, e metadados não são cacheáveis.

O formato anterior de dois cabeçalhos foi substituído por um cabeçalho único,
UTF-8 com BOM, vírgula e12 colunas obrigatórias aprovadas, nesta ordem:

```csv
OCI_CONFIRMED_SIZE_PERCENT,AWS_ACCOUNT_ID,AWS_REGION,AWS_BUCKET_NAME,AWS_TIER_LIST,AWS_BUCKET_TOTAL_FILES,AWS_BUCKET_TOTAL_SIZE_GB,AWS_BUCKET_TOTAL_SIZE_DISPLAY,OCI_BUCKET_TOTAL_FILES,OCI_BUCKET_TOTAL_SIZE_GB,OCI_BUCKET_TOTAL_SIZE_DISPLAY,SOURCE_LAST_TRANSFER_UNIX_TIMESTAMP
```

Uma linha por source do projeto, ordenação estável. Percentual calculado dos
bytes exatos, até6 casas; GB decimal(base1000) até9 casas; DISPLAY SI até2,
HALF_UP, sem agrupadores ou zeros finais. Não há colunas opcionais. Account ID
é texto de12 dígitos: importar como texto em planilhas para preservar zeros
iniciais. Tiers ordenados/únicos separados por `|`. Timestamp da última cópia
bem-sucedida em segundos UTC; ausência é campo vazio, não epoch0. Adoção de
objeto preexistente confirma cobertura, mas não inventa timestamp de cópia.
Nomes são escapados e protegidos contra fórmulas de planilhas. Data de
referência e versão ficam na interface/metadados, sem novas colunas.

### Persistência, limites e migrações

Artefatos executivos pequenos ficam no PostgreSQL, sem novo volume. Migração118
converge apenas linhagens conhecidas main24/privada117, sem reescrever recibos
ou evidências de exclusão no import. Migração119 cria três tabelas executivas
vazias/controle com quota0; não altera flags ou inicia replay. Esquema receipted
ausente/parcial/incompatível bloqueia atualização antes de reparos automáticos.

Tetos:5.000 sources, snapshot16MiB, CSV8MiB, total64MiB,128 jobs e32 ativos.
Transações executivas: statement2s/lock250ms; um arquivo por transação, sem
corpo parcial publicado. Histórico ordinário7 dias com coleta limitada. Último
artefato por projeto e recibo proprietário sobrevivem à retenção; quotas
continuam finitas. Ao atingir limite, novos pedidos/geração mostram bloqueio,
sem apagar silenciosamente o último válido. Não remover tabelas ou recibos
manualmente para liberar espaço. CSVs detalhados de milhões de linhas usam
o armazenamento próprio descrito anteriormente, não esta família PostgreSQL.

Validação selecionada de publicação E-CSV:617 casos distintos aprovados,
incluindo100 de upgrade/main24,89 de backend CSV e regressões HTTP/Chromium,
concorrência PostgreSQL, rollback/reentrada e carga sintética de5.000 sources.
Pico rastreado do renderizador nessa carga até2.276.312 bytes; não é RSS total
nem medição em inventário físico de produção. As demais superfícies continuam
sem aceite global/F5; cgroups/mounts e preparação do produtor na VM exigem a
janela operacional própria. Detalhes e limites no plano consumidor.
