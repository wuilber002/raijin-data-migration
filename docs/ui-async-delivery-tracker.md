# UI assíncrona — entregas incrementais

## Integração dos candidatos pendentes — 29/12/2026

- Base: main `0ef0a4be`; branch `fix/validate-ui-async-pending`.
- `03c2b2f2` integrado como `b965a037`: preservar as traduções e os
  testes posteriores da main. A lista prepara apenas um rascunho local;
  permissão, revisão e elegibilidade continuam verificadas ao salvar.
- `d68efb3e` integrado como `d9dd9cf9`: preservar o limite e o prazo
  de 60 s de `StatisticsPending` já presentes na main. O recuo global
  entre amostragens não bloqueia as demais publicações do produtor.
- Regressão adicional: evidência pendente mantém o ponto anterior quando
  a identidade não muda, invalida o ponto após mudança de estado e mantém
  a próxima tentativa em 60 s; o resultado só retorna após a transação.
- Sem mudança de schema, promoção de leitores, alteração de prioridades
  P0 ou intervenção na VM. Após instalar, medir a abertura da configuração
  de sources grandes e os contadores `wave_samples_updated` /
  `wave_samples_deferred`; os testes locais não comprovam ganho na VDI.

## Retomada UI-ASYNC-01 — 27/12/2026, main 335943ef

Este é o quadro corrente. A auditoria de idioma e o [Express P0](express-continuous-pipeline-plan.md)
são independentes deste aceite. As anotações abaixo são históricas. Das oito
etapas originais, 1–3 e 5–7 têm evidência local; 4 e 8 seguem abertas.

| Entrega | Estado | Evidência necessária para encerrar |
| --- | --- | --- |
| A. Reconciliar inventário e implementação | Local | 150 rotas, 34 áreas. Após 49c37076: leitura de prontidão d22bb5d2, preparo das waves por turnos 6227652f, progresso por source d6ce49a2 e avisos de leitura 9728ca42. Não reaplicar protótipos antigos. |
| B. Estabilidade do Kei | Parcial | Amostrar espera e versão por painel, falhas, publicação, ocupação e entregas durante carga real. Comparar janelas equivalentes. |
| C. Transfer Queue | Em validação | Equivalência do domínio e de todas as páginas do monitor, escopos herdados, reversão e carga. Sem promoção automática. |
| D. Demais leitores | Equivalência local | Medir observability, discovery-queue, active-operations e deep-audits individualmente. Manter o caminho atual quando não houver ganho comprovado. |
| E. Source #24 e fontes grandes | Validada em cenário sintético | Medir cabeçalhos, totais, histórico e timeline na VDI. Confirmar exatidão e mudanças de contexto, inclusive páginas vazias. |
| F. Consultas síncronas residuais | Redução local | Medir prévias, custos, relatórios e encerramento por rota. Ainda há leituras explícitas de inventário e histórico; não confundir menos consultas com execução assíncrona. |
| G. Aceite VDI | Pendente | Executar o roteiro de aceite, comparar bundles e obter decisão do operador. Sem implantação ou alteração de rotas nesta retomada local. |

Validação local: o comando de comparação rejeita recibos incompletos ou
divergentes (04562b39). O diagnóstico delimita os projetos que herdariam
uma política global e trata a política do monitor separadamente. Passaram
26 testes do comparador, 5 de diagnóstico e 7 de monitor/reversão com
PostgreSQL disponível. No bundle abaixo, faltam regras individuais: conferir
os projetos 1–4 antes de alterar qualquer rota. Não houve promoção.

Kei: o par measure-panel-wait.sql / summarize-panel-wait.py verifica
cobertura, geração, prontidão, heartbeat, contrato e avanço do controle
sem exigir alteração do conteúdo de cada painel. Em 721916fd, 16 testes
passaram, inclusive a consulta de 14 colunas em transação somente leitura
no PostgreSQL 16 local. Ainda falta a série sob carga real.

### Redução de consultas e controle de regressões — 28/12

- 492e7ce8 e 3d759adb: uma leitura para saúde e atraso, inclusive quando
  ainda há duas filas após troca de geração. Passaram sete casos de captura
  e 16 de relatórios, sessões, monitoramento e waves. 10a5d539: fontes
  cobertas e configuração do piloto lidas juntas, com cache limitado à
  transação e geração. Passaram 29 testes locais e a seleção PostgreSQL
  incluindo os cenários de geração não executados em SQLite.
- 2bb76494: construir Discovery Queue global passou de 214 para 2 comandos
  em 102 sources e 20.200 jobs (3 comandos por projeto com sua validação).
  Plano PostgreSQL com índices nos fatos e jobs; mesmos cinco resultados
  globais e até 20 entradas de histórico por source. O trabalho no servidor
  ainda depende da quantidade de sources, não há uma ida ao banco por item.
- 56b06638: montar Active Operations por projeto com 20 tarefas e 20
  discoveries passou de 46 para 5 comandos. Testes SQLite e PostgreSQL
  com eventos de source e wave e mudança de proprietário antes da nova
  publicação. A contagem termina na montagem e não mede a drenagem.
- Ensaio de drenagem separado: o limite inicial de 200 ciclos de 10 itens
  não bastou para encerrar o preparo. Com PostgreSQL e orçamento padrão
  (200 itens, 2 s por ciclo), `test_active_backlog_publishes_global_panels_with_default_budget`
  exercitou 20 waves, 20 tarefas e 20 discoveries simultâneos. Os seis
  painéis globais estavam disponíveis no ciclo 48 (8,74 s), mesmo com
  171 trabalhos de painel ainda aguardando. Active Operations e Discovery
  coincidiram com a referência campo a campo. No ciclo 200 restavam 57
  trabalhos de painel; a fila de painéis esvaziou no ciclo 276 (42,21 s).
  Execução anterior: 58 e 276 ciclos. O teste chama o consumidor em laço,
  sem cadência do serviço ou entradas contínuas. Não comprova latência
  em produção nem que todas as filas internas do Kei foram esvaziadas.

Última repetição do teste abaixo, após as reduções. Máximos de SQL
persistido agora verificados pelo teste no cenário sintético. Outros
sete testes passaram em Chromium e HTTP, incluindo idiomas, mudança de
projeto, aviso de defasagem e espera na reversão.

| Painel | p95 legado → persistido (ms) | SQL persistido anterior → atual |
| --- | ---: | ---: |
| Operations | 41,04 → 23,72 | 13 → 11 |
| Transfer Queue | 77,02 → 19,62 | 12 → 10 |
| Active operations | 25,24 → 27,68 | 10 → 8 |
| Discovery queue | 8,02 → 12,64 | 9 → 7 |
| Deep audits | 17,86 → 11,47 | 12 → 10 |
| Observability | 27,68 → 13,31 | 13 → 11 |

O ganho no produtor não significa ganho na API. Discovery persistido
continuou mais lento no caso pequeno e Active Operations oscilou entre
rodadas. Não recomendar a troca desses leitores sem benefício real medido.
Sem mudança de política, publicação externa ou implantação.

### Comparação dos leitores — 28/12, somente local

Teste `test_dashboard_reader_switch_same_workload_and_rollback`
(eff73993, 3d3f0b37 e e013a854). PostgreSQL 16 isolado, carga sintética
igual, um aquecimento e 20 leituras por modo e painel em transações
separadas. Medição na aplicação, sem rede, navegador ou carga da VDI.
Comparamos o conteúdo funcional, excluindo disco e uptime. A troca e a
reversão ocorreram somente no banco descartável.

| Painel | p95 legado → persistido (ms) | Máximo SQL legado → persistido |
| --- | ---: | ---: |
| Operations | 45,25 → 26,69 | 15 → 13 |
| Transfer Queue | 57,50 → 23,76 | 33 → 12 |
| Active operations | 11,87 → 17,20 | 8 → 10 |
| Discovery queue | 5,97 → 9,24 | 4 → 9 |
| Deep audits | 20,52 → 13,86 | 11 → 12 |
| Observability | 44,84 → 19,51 | 18 → 13 |

Tempos variaram entre execuções, inclusive a direção do ganho em Deep
audits. O orçamento do núcleo de Operations abaixo não inclui as duas
consultas adicionais da rota completa. Investigar Transfer Queue primeiro,
depois Observability. Não promover pela simulação. O resultado funcional
coincidiu nos seis painéis, inclusive após reversão.

- 3d3f0b37: a verificação de pendências de mudança de projeto não emite
  consultas por source. Testada com 1.000 pendências de outro escopo.
- e013a854 e 01c5ad10: testes com publicação concorrente, reversão e
  troca de geração nos seis painéis. Uma mudança comprovada gera espera
  (202) para leituras gerenciadas. Versão incompatível sem confirmação
  permanece erro (503). A validação de histórico também passou.
- 0c9e6437: na expansão do piloto, ler no máximo o tamanho do grupo
  inicial mais um ID para verificar a cobertura de sources. Passaram 22
  testes SQLite e o teste PostgreSQL com 10.000 novas sources fora do
  grupo inicial. O projeto incompleto não teve totais liberados.

### Evidência local — 28/12

- f5bba315: comparação dos quatro leitores adicionais em PostgreSQL sem
  reter o bloqueio de escrita do Kei. Testados publicação sintética,
  herança, desativação por projeto e reversão global com a vaga ocupada.
  Seleção de 22 testes de navegador aprovada, incluindo invalidações,
  troca de contexto e medição da #24.
- 74c2940a: removida a divergência artificial por marcação P0 na Queue
  e em operações ativas. Teste com troca de leitor e reversão preservou
  as marcas. Divergência real de contagem continua impedindo a promoção.
- c4ec4371: uma falha antes da escolha do leitor conserva o escopo
  validado nos seis painéis; projetos não entram na série global.
  Referências antigas podem ter falhas sem escopo identificável.
- bdd17991: relatório de source legado com 101 waves em SQLite e
  PostgreSQL: 4 consultas de agregação (2 por lote) em vez de 303.
  Resultado comparado com a referência individual, incluindo waves
  vazias, entregas e expiração. Ainda é um relatório síncrono.
- a5502a87: Operations voltou ao orçamento de até 12 comandos do teste
  PostgreSQL; sem consulta ao total de projetos na visão individual.
  Cinco verificações selecionadas de Operations e Queue passaram.
- 31f27145: custos, relatórios de wave/source e prévia JSON de encerramento
  visíveis no comparador. Ausência de resumo de custo não vale como
  resposta rápida do cálculo. Passaram 55 testes de diagnóstico e comparação
  e 6 verificações HTTP e de contrato. O bundle antigo manteve os mesmos
  números dos seis painéis; não há dados dessas cinco rotas nele.

- PostgreSQL 16 isolado, dados sintéticos. As referências dos seis painéis
  coincidiram sem promover. Testes de exclusão mútua de Operations e Queue
  aprovados. Houve timeouts em DDL e no catálogo com carga de gravação
  concorrente; os casos passaram isoladamente. Não assumir que isto comprova
  estabilidade em produção. O cluster de teste teve fsync desativado para
  reduzir a espera de DDL; seus tempos não são uma referência operacional.
- #24: em 165.227 objetos, o agregado automático visitou 15.228 linhas
  (607 blocos contra 3.258), mesmos totais e wave vazia preservada. Sem
  consulta ao inventário na leitura publicada, no histórico ou ao desativar
  o leitor entre cabeçalhos e totais. O worker real incorporou 1.000 entregas
  adicionais (+256.000 bytes) no cenário de 1.003 objetos; 35 SQL no par
  waves + histórico antes e depois. Testes em test_ui_async_load_postgres.py.
- Kei: a6fb1fd3 evita inspecionar colunas por página global. O caminho
  restrito mantém seus filtros. Timeline: a5ee22a4 valida o replay de três
  tipos de checkpoint sem forjar uma migração de dados privados. Upgrade
  SQLite/PostgreSQL e consultas dos extremos por índice aprovados.
- Custos: 1401fa34 compartilha contagem e preços apenas no mesmo relatório,
  uma vez por source. Encerramento: 5a94b111 reaproveita totais de entrega,
  mantendo auditorias, validação OCI e o agregado separado por classe.
  52 testes de custos e 7 de encerramento/agrupamento passaram. Cinco
  cenários Chromium aprovados: seleção, edição, encerramento, duas abas
  autenticadas e backup em espera. Seleções parciais, não a suíte completa.

### Primeira coleta depois da atualização — 28/12, 6a654e6a

Bundle 20261228T110441Z-a32f363162cb, schema 174. A série da API começa às
11:00:49 UTC, manutenção liberada às 11:01:26, captura às 11:04:42. Sem
janela para aceite de dez minutos. Nos seis painéis globais: 50 HTTP 200,
11 esperas 202, nenhum erro. Operations persistida, demais legados. Os
quatro projetos e o monitor herdam a Queue. Não promover por esta coleta.

- HTTP_ACTIVITY deduplicado por processo e requisição: source #24,
  cabeçalhos 21,85 ms, histórico 14,47 ms, configurações 167,43 ms.
  Uma abertura, sem tempo de apresentação; timeline apenas global.
- Source #34 (7.654.322 objetos): início de configurações 11:03:15.466,
  sem fim no recorte de logs. PostgreSQL às 11:04:42: SELECT da API de
  86,56 s e do Shin de 104,81 s, ambos de 809 bytes, sem bloqueadores
  registrados. Mesmo comprimento da consulta de elegibilidade com lista
  de prefixos compilada localmente, sem comprovação do SQL na VM.
  Três novas consultas do modal receberam 202. Corrigir a leitura da
  lista não altera a seleção efetiva de arquivos no controlador.
- No processo novo, 14 timeouts da agregação de estatísticas de wave
  pelo Kei até o fim dos logs (11:04:33 UTC). Contar apenas os erros do
  processo principal, não as cópias dos workers paralelos. Captura em
  SHADOW, zero falhas consecutivas do controle não excluem essas perdas.

Correções candidatas, não instaladas:

- 03c2b2f2: lista com verificação de edição adiada até a gravação.
  85 testes passaram, 25 variantes sem PostgreSQL não executadas naquela
  bateria. Seleção posterior com PostgreSQL: seis passaram. Três casos
  de console integrado e quatro de catálogos passaram. Reabrir a lista
  da #34 na próxima coleta e verificar o fim da leitura e os 202; não
  salvar alterações apenas para testar.
- Amostragem de wave: manter o recuo já existente por wave. Se o Kei
  receber cancelamento SQL ou indisponibilidade de lock tratados na
  medição, aguardar 2, 4 e até 8 s após o término antes de medir outra.
  Sem dormir no produtor. Uma gravação bem-sucedida retorna ao intervalo
  normal de 2 s entre inícios. A atualização pode demorar mais sob carga.
  Conferir `wave_samples_updated` e `wave_samples_deferred` na telemetria
  de preparação (ausência não prova zero sem cobertura). 97 testes do
  worker e cinco das estatísticas passaram; cenário de timeout real
  executado em PostgreSQL e ignorado em SQLite.
- Resta investigar o caminho de materialização do Shin, verificar a
  frequência de totais defasados e medir o monitor de restore (quatro
  respostas HTTP 200 entre 1.496 e 2.129 ms) e timeline global (duas
  respostas entre 1.599 e 1.948 ms). Não atribuir a espera ao PostgreSQL
  sem correlação. Nenhuma mudança nas políticas dos leitores.

### Fechamento local da medição da source — 28/12

- 4373065a: a coleta opcional separa HTTP 200, 304 e respostas sem
  evidência do status final. O relatório mantém o percentil descritivo
  e exige cobertura temporal das respostas com corpo para comparação.
- 7e33645d: histórico, timeline e waves registram também a confirmação
  do painel. A página com totais incorporados informa os estados exibidos
  sem nomes, IDs ou conteúdo. Uma leitura cancelada antes de atualizar
  o painel não comprova a exibição. O relógio não mede pintura da tela.
- Passaram 30 casos do relatório e duas seleções Chromium (25 e 76 casos,
  com sobreposição). Nenhuma promoção. A coleta antiga não contém esses
  campos; não é necessário instalar a candidata para obter a referência.
  Ver [coleta na aba](ui-async-inventory.md) e roteiro abaixo.

Próxima decisão: coletar a referência na VDI antes de pedir publicação.
Não ativar leitores, não repetir cálculos integrais na VM sem autorização.
Ver o roteiro de aceite operacional abaixo.

Referência corrigida: bundle 20261227T223918Z-d5605f50d02c (8ca7e216).
A série dedicada dos seis painéis globais cobre 22:29:19–22:39:19 UTC,
sem HTTP 202 ou erros classificados nesses escopos. Operations persistida:
68 respostas 200, p95 29,04 ms. Legado: transfer-queue 21/1.123,55 ms,
observability 213/303,22 ms, active-operations 217/17,51 ms,
discovery-queue 21/12,39 ms, deep-audits 217/10,43 ms (respostas 200/p95).
A amostra geral só começa às 22:33:16; não há referência da #24. A primeira
leitura usou essa amostra curta para todos os painéis. Agora a comparação
normal e --global-panels concordam (45 testes com o Express). A fila
merece a primeira comparação; estes valores não provam ganho da candidata.

Na captura: SHADOW, baseline completa, versão 4074040, zero falhas
consecutivas e último erro LOCK_NOT_AVAILABLE às 18:42:24 UTC. Seis
snapshots globais com contrato e geração compatíveis. Esperas pontuais
de 0–12 s; isto não comprova avanço sustentado. Ver [procedimento de
validação e reversão](console-persisted-read-models.md#aceite-gradual-de-operações-e-queue).

## Kei — exclusões limitadas de fatos (23/12, base 5b9d4449)

No bundle 20261223T114720Z, o PostgreSQL cancelou 28 DELETEs de
console_read_facts do PID 45 desde as 03:00 de Brasília. O SQL registrado
usa um único tipo e busca lateral. O log não revela o tamanho do pacote
nem prova que a causa foi lock ou plano de execução.

Limite por comando PostgreSQL: 384 pares, 32 após uma falha e 8 a partir
da segunda, inclusive no caminho alternativo. Pacotes expandidos acima
de 8.192 são divididos antes da seleção do caminho. Sem commit parcial,
alteração de timeout, promoção ou mudança de schema. A tentativa com 128
pares excedeu o orçamento de parâmetros do ciclo integrado; 384 passou.
Em 100 mil fatos sintéticos, ambos os planos preparados usaram índice e
Tid Scan; quatro comandos com 384 IDs levaram 4,22–9,22 ms. Não medem a
transação inteira nem reproduziram o timeout de produção.

Após instalar, comparar em carga semelhante cancelamentos do Kei, intervalos
entre publicações e esperas dos seis painéis. Conferir a rota de operations
do projeto 1 e validar equivalência antes de ampliar as promoções.

## Integração do backup de 22/12 — 607ba244

- Incorporada a branch de reuso integrada até e03ebad0, sem reaplicar
  os módulos da branch inicial. 77 aprovações em cluster PostgreSQL 16
  exclusivo, com dump real, catálogo e WAL, host simulado e OCI em memória.
  Eventos de auditoria de um novo pedido na UI exigem novo dump.
  Ver docs/update-backup-reuse.md para condições e limites.
- Sem publicação desta integração. Na VM ainda é necessário conferir a
  disponibilidade de pg_waldump e observar a duração da leitura OCI.
  O aceite em VDI e a validação operacional F5 continuam separados.

## Confronto local de 22/12 — main 2cf1e77a

- Integração 93394d8c: recuperação e conclusão da UI são ancestrais.
  Retenção conjunta e previsão diferida vieram de 1dde8977 via 592c4be8.
  Não promover automaticamente os leitores privados nem executar F5 na VM.
- 248 aprovações (4 avisos, 37min23s) em SQLite e PostgreSQL 16:
  test_console_flight_{hierarchy_retention,queue_deferred,queue_frames,
  capacity_hierarchy,retention}.py e test_worker_log_redaction.py.
  Em execução anterior sob carga, o teste de três conflitos da hierarquia
  excedeu 2s; passou isolado e nesta rodada sem mudar o orçamento.
  Duração da suíte não representa tempo de resposta na produção.
- Os protótipos de âncora, leitores, orçamento executivo e convergência
  123/129 não são uma nova sequência de migrações. A árvore integrada já
  contém o armazenamento de épocas, as revisões 144–150, a barreira
  compartilhada de manutenção e o registro atômico dos participantes.
  Não importar laboratórios de rotação/reserva nem a ponte de rollback
  129–131 como autorização para o runtime atual.
- Comparação de bytes pela soma das células, sem exigir bytes por ponto
  vazio. 16 aprovações incluindo suporte: comparação de referência,
  tamanhos esparsos, telemetria no Chromium e inventário de rotas.
- Não reaplicar o handoff anterior a 2cf1e77a, a paginação por origem ou
  a entrega antiga de notas substituída pelas notas no commit (06f4de75).
  Manutenção manual e histórico recolhido integrados abaixo. Nenhuma
  branch de origem foi removida.

## Integração local de 22/12 — timeline e complementos

- 0f8e0731: histórico de falhas recolhido, mantendo o estado atual visível
  (39 testes); dfdecc4f: checklist de manutenção manual (41 testes).
- De 38611a5c, aproveitar apenas o limite da timeline: a paginação por
  origem já está na main. Padrão global de 10 waves ativas, limite 1–500;
  projeto, execução e origem mantêm histórico. Revisão 151 após a hierarquia
  150, sem substituir o recibo 144. Publicações globais antigas com lista
  ou indicação de truncamento divergente não podem servir a nova página.
- 74 testes passaram (SQLite, PostgreSQL 16 e Chromium): escopo, totais,
  configuração em Geral, hierarquia, manifesto e upgrade 150→151 com
  preservação dos recibos e valor personalizado. Mais 69 aprovações em
  publicações/leitor privados, composição do escopo e inventário de rotas.
  As duas rodadas incluem os testes auxiliares de redação de logs.

## Integração local de 22/12 — main 5cfc0728

- A recuperação 1f8265ec contém os três commits de ui-async-completion.
  Integrada uma vez, sem reintroduzir revisões experimentais 129/130.
  O conflito na matriz foi resolvido mantendo sugestões de prefixos e
  o POST gerenciado de totais: 149 rotas classificadas sem repetição.
- 74 aprovações na rodada de integração (inclui dois testes de suporte):
  test_ui_async_route_inventory, test_wave_configuration_totals,
  test_wave_configurations_http, test_wave_configurations_browser e
  test_wave_configurations_managed_integration_browser, PostgreSQL 16
  temporário e Chromium. Confirma retomada após contenção com API real
  autenticada local, não o aceite da VDI. Nenhum leitor promovido.

## Retomada de 21/12/2026 — base 692c6a6c

- [x] Timeline: manter a geração em REFERENCES durante checkpoints compatíveis.
  Não avançar uma lane já iniciada. 148 testes locais passaram (scope builds,
  panel routing e read worker); não equivale a medição sob carga na VDI.
- [x] Importação: prévia por lotes com snapshot somente leitura no PG,
  preservando autorização, ordem, totais e limites de 250 ms/12 s por
  lock/consulta. 19 testes direcionados passaram em SQLite e PostgreSQL 16,
  incluindo comparação de 24 permutações, concorrência e cancelamento.
  A lista inicial de chaves ainda é analisada em memória.
- [x] Orçamento da publicação executiva já incorporado (mesma suíte da
  feature/prm-executive-publication-budget, com instrumentação adicional).
  Armazenamento de evidências: impedir conclusão duplicada ou falha tardia
  de sobrescrever um resultado finalizado. 59 testes locais passaram nas
  duas suítes combinadas (SQLite e PostgreSQL 16). Ainda sem ativação HTTP.
- [x] Revisão 144 local: GET histórico e POST administrativo de validação
  por projeto (readiness) ou global (IAM). Migração preserva recibos 1–143.
  Rodadas direcionadas: 34 casos locais + os 14 restantes em PostgreSQL
  16.2; 5 no Chromium (incluindo troca de projeto e clique duplo);
  23 na rodada de manifesto, evidências e suporte. Nuvem simulada.
  Clientes externos devem migrar para POST para validar credenciais.
- [x] Amostragem de capacidade (feature/prm-main123-convergence): top 360
  positivo por horário e ID decrescentes, P25 comum à leitura nativa e à
  seleção privada por páginas. Rodada de 63 testes com PostgreSQL 16.2,
  incluindo empate no limite e comparação em snapshot somente leitura.
  O seletor privado não é um produtor nem autoriza publicação.
- [x] Âncoras de fechamento: a main já incorpora vínculo e descarte por
  execução (board_epoch e raw_closure). Revisão 145 instala apenas a
  tabela sem ativar hook. Não transplantar recibos 129/130 experimentais.
  10 testes direcionados do protocolo e 17 na rodada de migração, manifesto
  e suporte em SQLite/PostgreSQL 16.2. Tabela desconhecida preservada;
  controle de telemetria v129, rotas e dados compatíveis inalterados.
- [x] Revisão 146: produtor privado de capacidade por ponto congelado,
  com captura anterior à alteração e limpeza paginada. 104 testes na
  rodada de capacidade, migração e manifesto, incluindo SQLite e PG16;
  10 na rodada de compatibilidade de upgrade. Não ativa leitores.
- [x] Revisão 147: retenção por ponto e referência com validade limitada.
  A limpeza recusa lanes com filhos da timeline e protege o substituto.
  A primeira rodada passou pelos testes funcionais e falhou na ausência
  do recibo 146. Após corrigir a validação prévia, a rodada de migração
  passou (17 testes SQLite/PG16); 5 na rodada de limpeza e retomada.
- [x] Revisão 148: medições ao vivo por origem. Para uma instalação
  existente, a preparação explícita é `prepare-flight-live-inputs` no
  script de controle das leituras, com confirmação. Instalar não dispara
  replay e não ativa leitores. 86 testes na rodada de entradas, migração,
  manifesto e limpeza, incluindo retomada e plano de consulta PostgreSQL.
- [x] Configurações de waves: lista com totais persistidos e contagens
  agrupadas; POST separado com vaga compartilhada e espera para 429 de
  admissão. 138 testes passaram, incluindo HTTP autenticado, PostgreSQL
  e Chromium (contenção real 429 → 200, paginação, edição e remoção).
  O banner independente da prévia já consta na main; 8 casos no Chromium
  e 2 de suporte passaram. O recuo após cancelamento SQL e a recuperação
  com fila ocupada também já existem. Não incorporar os laboratórios.
- [x] Prefixos: novas capturas limitam as medições positivas a 360 por
  fluxo antes da combinação; o protocolo antigo continua legível.
  A rodada de prefixos, capacidade e retenção chegou a 200 aprovações
  antes de exceder o orçamento de 2 s na abertura de uma lane PostgreSQL
  no teste de liberação de vaga. Esse caso passou na repetição com o
  limite original; não é prova de latência sob carga na VDI.
- [x] Bases automáticas por origem (revisão 149), isolamento da calibração
  anterior e retorno sem SQL para publicação vazia. 139 testes na suíte
  principal, 6 complementares e 5 de publicação passaram. A repetição
  de retenção do lote anterior terminou com 38 aprovações.
- [x] Retenção por origem: preservar a última base válida, recusar
  vínculos alheios e liberar por páginas com rollback. 65 testes locais
  passaram incluindo PostgreSQL e compatibilidade de calibração.
- [x] Hierarquia na revisão 150 e limpeza v55: 64 testes em SQLite e
  PostgreSQL 16, incluindo migração, índices e precedência de capacidade
  (runtime, projeto, origem e limite configurado). Sem promoção pública.
- [x] Integrar retenção conjunta e previsão diferida. Proteger a leitura
  fixada, recusar titular incorreto e propagar a reserva de retirada
  ao perfil de runtime durante a limpeza paginada.
- [x] Inventário local: 148 rotas, incluindo o POST gerenciado de totais
  por configuração. Conferência da API, da matriz e de seus vínculos
  com os testes. A contagem anterior de 147 é histórica.
- [x] Backup em branch separada feature/update-backup-reuse-integration,
  e03ebad0 sobre 0804bc8a. 50 testes passaram com PostgreSQL 16 isolado,
  pg_dump, pg_restore --list, pg_waldump e cliente OCI em memória. Limites
  e validação antes da promoção em docs/update-backup-reuse.md nessa branch.
- [ ] Aceite do operador na VDI conforme o roteiro abaixo, separado dos
  testes locais. Não alterar serviços ou o banco de produção para medir.

## UI-ASYNC-01 — retomada integral (20/12/2026)

### Situação em 6eba6ab6 — somente local

| Quadro original | O que foi verificado | O que não foi demonstrado |
| --- | --- | --- |
| 0 — Kei | Falha SQL isolada, cessão na fila, checkpoint, captura e recibos em banco descartável | Recuperação e tempo até publicação com o backlog real |
| 1 — Resumos | Separação entre indisponível, pendente e leitura publicada; testes de resumo e contrato | Atualidade dos valores reais e equivalência por projeto |
| 2 — Console | Inventário HTTP completo na revisão testada; casos de SSE, autenticação, avisos, foco e cancelamento | Uso simultâneo e prolongado na VDI, incluindo downloads e operação administrativa |
| 3 — Timeline | Ver integração abaixo, incluindo revisão 143 e prova com quatro origens. Leitor privado não promovido | Linhagem, equivalência e custo de páginas no destino |
| 4 — Plano integral | Cruzamento das oito etapas e testes representativos de carga local | Comparação operacional, autorização e aceite |

Não confundir a fila de admissão com um produtor durável. Prévia de
encerramento, cálculo legado de resultado da source e outras prévias
sob demanda ainda podem manter uma consulta HTTP. Medir esses caminhos
separadamente de leituras publicadas. Em caso de espera elevada, registrar
rota, escopo e horário antes de decidir se é necessário materializá-los.
Os próximos passos assinalados dentro das entregas abaixo são históricos;
o controle corrente são as oito etapas e o roteiro de aceite.

- `cd708a3d`: mais 86 testes do roteamento, reconexão e visibilidade
  (rodadas sobrepostas). `8ae96957`: 231 testes de formulários e contratos.
  Reproduzidos e corrigidos dois caminhos de GET antigo após atualização
  do catálogo de buckets: compartilhado e com sinal do formulário. Um POST
  por confirmação. Nenhuma alteração no worker ou no banco.

### Aceite operacional pendente — não instalar a branch para coletar a referência

Para acompanhar o Kei no mesmo intervalo, usar a consulta somente leitura
[measure-panel-wait.sql](../scripts/measure-panel-wait.sql) desta branch,
sem atualizar o Raijin. A versão em 335943ef só traz oito colunas e não
comprova o avanço do controle. Se não for permitido levar o SQL até a
VDI, coletar o bundle e os tempos da aba mesmo assim e manter B em aberto.
Separar a saída do psql do bundle. Só compartilhar os metadados agregados
autorizados. O roteiro do PostgreSQL está em
[leituras persistidas](console-persisted-read-models.md).

1. Na VDI, anotar revisão, schema, horário/fuso, perfil de acesso, source e
   carga de transferência. Por dez minutos, em uso normal, abrir Queue,
   alternar projeto e origem em Migrações, voltar à Queue. Conferir que os
   painéis globais mantêm dados, página, foco e rolagem. Não reiniciar workers.
2. Na #24, comparar cabeçalhos, totais, histórico e timeline com a referência
   da mesma versão. Registrar horários, divergências e indicação de espera,
   sem gravar HAR, credenciais ou nomes de objetos. Se disponível, iniciar
   `RaijinPanelReads.sourceTimings.start(24)` antes de selecionar a origem;
   ao terminar, devolver `JSON.stringify(RaijinPanelReads.sourceTimings.stop())`.
   Sem suporte na instalação (caso de 393fdaec), se permitido, usar o
   observador opcional de ui-async-inventory.md, seção “Referência da #24
   sem instrumentação instalada”. Caso contrário, informar “indisponível”.
3. Gerar um bundle ao final. Após autorização específica e validação da
   linhagem 129→143, repetir na revisão candidata em janela equivalente.
   Usar `python3 scripts/compare_ui_reads.py anterior.zip posterior.zip --minutes 10`
   fora da VM. Não tratar delta nulo como igualdade. Exigir cobertura
   temporal, ≥20 HTTP 200 por rota, escopo e modo, e comparar separadamente
   202, falhas, ocupação e entregas/min sob carga similar. Não aceitar
   divergência de totais, mistura de contexto ou regressão sem investigação.
4. Referência parcial `20261221T003427Z-d8d6afea94b7`, janela 00:24:28–
   00:34:28 UTC: global LEGACY, operações 49 HTTP 200 p95 13.059,98 ms;
   fila 87 HTTP 200 p95 4.850,47 ms. Não cobre #24. Nenhum resultado
   operacional da candidata foi obtido. Não habilitar leitores para medir.

5. Referência adicional `20261221T024602Z-76bf63fe496c` (da374fdc, schema
   129), 02:36:03–02:46:03 UTC, ainda sem a candidata. Global LEGACY:
   operações 12 HTTP 200 p95 15.807,90 ms e fila 15 HTTP 200 p95 5.746,82 ms;
   três esperas em cada rota. Abaixo do mínimo de 20; não inferir regressão.
   Na #24, cinco HTTP 500 em /waves?managed_read=true (12,08–12,17 s):
   http-errors e log confirmam SQLSTATE 57014 por statement timeout na
   agregação waves/objects. Sem plano de execução real. Não somar cópias
   do journal e do Podman. No aceite repetir a seleção da #24, conferir
   totais e waves vazias e verificar também erros, não só o p95 dos sucessos.

### Evidências por entrega

- Referência c57f88191467, main 6cf1c3fc, v129: assinatura main24
  confirmada pelo operador (129 recibos distintos, sem divergências).
  03:38:23–03:48:23 UTC: LEGACY global, operações 21 OK p95 17.525,61 ms;
  fila 54 OK p95 2.177,77 ms. Oito HTTP 500 na #24 /waves. Desde
  03:25:51 UTC, 142 timeouts no SQL da próxima decisão opcional; investigar
  à parte. Kei SHADOW 2129172, 24 falhas seguidas. Log PostgreSQL: 23
  DELETE cancelados, 19 abaixo de 64, dos quais 16 com cinco pares.
  Estendida busca por pares a tentativas pequenas mistas. PostgreSQL 16:
  sem varredura sequencial nos planos preparados. Cinco pares, mediana em
  ms anterior→nova: genérico 4,70→5,38; personalizado 4,96→4,98. Sem ganho
  de tempo demonstrado nesse perfil local. 34 testes passaram, 4 pulados
  no SQLite e 2 de comparação longa não repetidos. Aceite pendente: confirmar
  avanço do Kei, queda dos cancelamentos e totais da #24 na candidata.

- Kei — referência 844b2569fbfe (main 6cf1c3fc, v129), somente 51 s
  após a atualização. Cancelamento às 03:26:26 UTC em DELETE de 225
  identidades/13 tipos. Na candidata, páginas mistas por pares (tipo, ID).
  PostgreSQL 16 sintético: medianas de quatro execuções por caminho,
  23,36→8,88 ms (modo genérico forçado), 35,41→9,68 ms (personalizado).
  Plano preparado sem varredura sequencial; suíte test_fact_write_pages:
  30 passaram, quatro casos exclusivos de PG ignorados em SQLite. Sem
  alteração de schema, timeout ou cursor. Confirmar avanço da versão,
  falhas consecutivas e cancelamentos na VDI após instalação autorizada.

- `d483ea77`: incorporados os quatro commits até main `6cf1c3fc` na
  candidata local. Conferidas as 267 notas contra ambos os pais. Regressão:
  88 passaram; um teste comparava segundos reais entre renders e foi
  corrigido com tempo fixo e asserção do marco da wave (3 passaram na
  repetição focada). Três pulados foram executados com sucesso no PG.
  Diálogo: 7 passaram incluindo fechamento do modal pai sem POST.
  Compatibilidade e waves: 7 passaram, incluindo migração 129→143 com
  segunda inicialização em SQLite e PG16, recibos anteriores e registro de
  backup preservados. Banco sintético encerrado. Bundle da main 6cf1c3fc
  é referência pré-candidata; etapas 4 e 8 dependem da VDI.

- #24 — totais automáticos: restringir também objects.wave_id no ON do
  LEFT JOIN, sem excluir waves vazias. PostgreSQL 16 descartável, 15.227
  objetos da origem e 150.000 de outra: resposta igual nos dois caminhos.
  Uma execução EXPLAIN ANALYZE da agregação manual vs automática: 279,759
  vs 70,415 ms; 3.258 vs 607 blocos compartilhados (hits + leituras).
  Não isola efeito de cache nem mede a versão instalada. Três testes PG
  passaram (incluindo criação concorrente e desativação do leitor); admissão,
  diagnóstico e inventário de rotas: 78 passaram, 25 pulados sem PG.
  Etapas 4 e 8: confirmar na VDI após autorização; sem promover leitores.

- Referência anterior à instalação: dois testes Chromium executaram o
  trecho do inventário (test_source24_reference_browser). Quatro rotas
  selecionadas; sem URLs no resultado, sem alteração de fetch, retenção
  de 200 registros e exclusão de outras origens e timelines por execução.
  Não confundir o tempo de recurso com tempos da fila ou do servidor.
  A coleta da VDI e o aceite das etapas 4 e 8 continuam pendentes.

- Candidata congelada `6eba6ab64cfcdfd0ff2811a996d774b5c8189852`:
  worktree limpa antes e depois. Conferência dos quatro JUnit por classe:
  **585 passaram, zero falhas, erros ou ignorados**. As 32 suítes da
  matriz estão representadas nas 34 áreas, sem somar rodadas anteriores.
  Divisão: deduplicar em ordem da tabela, separar SSE autenticado e distribuir
  o restante em três grupos alternados (224, 194 e 163); SSE autenticado
  em PostgreSQL 16 descartável (4). Não é prova de toda combinação de
  rota, perfil e estado de carga.
- Linhagem local: um processo com a árvore completa de `da374fdc` criou
  um schema sintético v129 exclusivo no PostgreSQL 16 descartável. Antes
  de trocar o processo, copiados todos os recibos, rotas e controle como
  referência; cursores de objetos em console_read_bootstrap e
  console_read_facts_bootstrap em 8888888 e 7777777, ambos incompletos.
  Outro processo importou a candidata e executou migrate duas vezes.
  Conferidos após cada chamada: 129 recibos idênticos incluindo data,
  somente 130–143 acrescentados, controle e rotas iguais e ambos os
  cursores e flags preservados. Os 143 recibos não mudaram na repetição.
  Banco encerrado. Não certifica uma instalação com outra linhagem, nem
  substitui os dados e o aceite do operador nas etapas 4 e 8.

- Etapa 4: em ccd1c30c, o histórico rejeita cursores vazios ou cíclicos
  antes de substituir a página. Chromium reproduziu a troca incorreta da
  página 2 e conferiu recuperação pelo mesmo cursor. 57 testes passaram.
  Na lista operacional de waves por projeto, reproduzido PAUSED aparecendo
  como TRANSFERRING por sobreposição de publicação antiga. O cabeçalho
  agora prevalece para paradas e encerramentos, preservando totais,
  SUPERSEDED e a cópia simultânea com RESTORING. 15 testes SQLite/Chromium
  passaram e dois de carga PostgreSQL 16 (muitas origens e publicações
  grandes). Não houve alteração em snapshots, cursores ou migrações.
  Na VDI comparar uma wave já pausada nas duas listas, sem pausá-la para
  o teste. Esta prova não mede custo ou cobertura da origem real.

- Etapa 4 — `python3 scripts/summarize_source_timings.py source24.json`
  resume a coleta opcional da aba (roteiro em ui-async-inventory.md).
  24 testes passaram em test_source_timings_report e nos cenários
  source_timings de test_console_panel_reads_browser, incluindo dados do
  Chromium com espera e coleta interrompida. O p95 é por painel, modo e
  fase. Não identifica uma source a partir do bundle global. Sem evidência
  da VDI, as etapas 4 e 8 continuam abertas.

- Matriz local: os relatórios JUnit registraram **574 aprovados** em 31
  suítes (671,36 s) e **4 aprovados** em test_ui_async_sse_authenticated
  (279,94 s), sem erro, falha ou caso ignorado. Conferidos os nomes das
  classes nos dois relatórios: 32 arquivos distintos da tabela abaixo,
  cobrindo as 34 áreas por amostragem. Para reproduzir, executar uma vez
  cada suíte da coluna de referência em Chromium com RAIJIN_TEST_BROWSER=1;
  separar SSE com PostgreSQL descartável. A rodada começou em 432b38c9,
  não é um teste integral de um único SHA. Os testes específicos posteriores
  (57 de interface, 20 de diagnóstico/inventário e 6 de notas/inventário)
  se sobrepõem; não somar aos 578. Antes da instalação conferir a revisão
  candidata congelada. A prova não mede a VM nem certifica cada uma das
  147 rotas em produção.

- Administração de sessões: atualização em segundo plano conserva o foco
  por ação e sessão, mesmo com duas sessões da mesma conta em ordem nova.
  Remover uma delas não transfere o foco para a outra. Paginação em
  Configurações preserva o botão ainda habilitado. 57 casos Chromium
  passaram (sessões, foco, memória e medição). Quatro testes autenticados
  de SSE passaram em 279,94 s com PostgreSQL 16 local descartável,
  encerrado após a prova. Sem promoção de leitores.

- Etapas 5 e 7: as marcações locais deste tracker distinguem o que foi
  exercitado de publicação e aceite. O comparador reconhece o 409
  TOTALS_SKIPPED tanto na prévia dinâmica quanto na lista de waves;
  escopos incompatíveis com a rota ficam como UNKNOWN, sem delta.
  Passaram 20 casos em test_compare_ui_reads, test_diagnostic_reader_paths
  e test_ui_async_route_inventory. Nenhuma alteração no formato do bundle.

- Source #24 — cobertura de coleta: cinco testes Chromium de
  `test_console_panel_reads_browser.py -k source_timings` passaram. Dois
  pedidos em transporte e um aguardando vaga constam como pendentes no
  encerramento; terminam sem contaminar a coleta seguinte. Testada também
  retenção de 200 entre 203 leituras. Não substitui o aceite da etapa 4.

- Após 6e1c80dc: 90 casos de discovery, consentimento, reservas e admissão
  passaram. Na entrega seguinte, teto local por comando de 12 s e por
  espera de lock de 250 ms somente na prévia gerenciada, sem ampliar
  valores menores do PostgreSQL. O custo inclui mais um comando:
  **13→8** para 1.288 objetos e **205** para 100 mil (200 lotes, 4,232 s
  nesta execução). Oito testes de admissão e erro, quatro de carga,
  equivalência e timeout e dez de navegador e contratos passaram.
  Contenção real: 503 sem retry, vaga reutilizável, nenhuma wave criada.
  Não há prazo total de 12 s nem preparação persistida para essa rota.

- Prévia de importação gerenciada: PostgreSQL local, 1.288 objetos,
  sem classe, 13→7 comandos SQL; confirmação com bloqueio e prévia
  coincidiram inclusive em digest, ordem, revisões, reservas e filtro
  GLACIER. HTTP OPERATOR: 202 sem calcular quando ocupado, 200 depois,
  três waves estimadas e nenhuma criada. Em PostgreSQL 16 somente leitura,
  test_managed_import_at_key_limit_uses_one_narrow_read_per_batch:
  100 mil chaves em 4,413 s, 200 lotes e quatro comandos adicionais
  (uma amostra sintética, sem garantia para a VM). Onze casos de
  navegador, seleção e inventário passaram. Sem mudança de limites do TXT,
  de consentimento, do relatório de ausentes ou da criação com locks.

- Etapa 6: o discovery aceitava como concluído o resultado de outro
  rascunho. A tela confere a identidade da página, cada item, sequência e
  avanço do cursor antes de revalidar o import. 21 testes HTTP/Chromium
  passaram (sem migração histórica); mais 24 de navegador, notas e
  inventário em rodada sobreposta. Quatro threads, 12 GETs de operador,
  205 chaves em três páginas, sem consultar objects; acesso de outra conta
  negado (404). SQLite local. Sem mudar recibos ou cursores no servidor.

- Etapa 6, relatórios agendados: atualização preserva rolagem e ação pelo
  ID após reordenação. Remoção não transfere o foco à linha seguinte.
  Catálogo e lista exibem estados independentes, com hora de recebimento
  da lista. 254 testes de navegador, contratos e inventário passaram.

- Etapa 6, discovery pontual: reproduzida perda de foco durante a troca
  automática dos 100 resultados. O controle correspondente recupera foco
  sem deslocar o modal; 39 testes de discovery e rascunho passaram. Não
  houve alteração em cursor, TTL, cancelamento ou criação de pipeline.

- Etapa 6, diagnóstico: dois cliques geravam dois GETs antes do pedido.
  Na página completa o fechamento descarta a resposta antiga antes do POST;
  depois do POST a reabertura não inicia outra coleta. 230 testes de
  navegador e contrato e seis de inventário/notas passaram. GET da PAR
  reclassificado de download para estado. Não houve envio real.

- Etapa 6, IAM OCI: o Chromium reproduziu dois GETs simultâneos. Depois do
  ajuste passaram 219 testes da console e contratos e três casos de IAM
  incluindo resposta tardia, resultado datado, erro temporário e 403.
  OCI simulado; não mede latência de rede nem concede permissões.

- Console completa e Queue global: 23 testes passaram, incluindo retorno à
  Queue, descarte de resposta tardia, manutenção dos totais parciais e
  distinção de classe desconhecida e zero. Cache, diagnóstico, inventário
  e notas: 21 passaram; 16 leituras do resumo com oito threads retornaram
  respostas iguais em transações somente leitura, sem varredura de objetos
  ou alterações de discovery. Sem evidência de latência da VM.

- Falha SQL real de 30 ms: antes, a retentativa vencida ultrapassava o
  painel já pronto. Agora o job cede a posição sem perder a versão,
  espera 5 s na primeira falha e mantém o limite de 300 s. 13 testes
  passaram em SQLite/PostgreSQL (incluindo invalidação concorrente, erro,
  rollback e turnos de custo). Outros dez de admissão passaram, incluindo
  20 solicitações simultâneas de catálogo com duas vagas e uma por família.
  Histórico de wave (2c): seis casos passaram; acesso autenticado ASGI
  em PostgreSQL e paginação Chromium são provas separadas.

- Perfil: 249 testes passaram (Chromium, integração autenticada e contrato).
  Edição bloqueada durante a leitura, resposta tardia descartada após
  fechamento e reabertura, falha visível e remoção de autenticador sem
  reabertura. Relógio controlado na prova de cancelamento da retentativa
  de rede para não depender da velocidade do driver.

- Cruzamento das 34 áreas com código e suítes: três testes de inventário
  passaram. 96 passaram em saúde, manutenção, atualização e navegação;
  130 em admissão, prioridade, worker, publicações privadas e notas.
  Oito no PostgreSQL cobriram concorrência, captura, commit tardio,
  interrupção com rollback, recibos, manutenção e retomada. Rodadas
  sobrepostas: não somar como testes únicos.

- Prévia de manutenção: o teste Chromium falhou com o sinal ainda ativo
  depois do fechamento. Com o ajuste, fechar a seção libera a leitura
  opcional, preserva o aviso e não interrompe a consulta global de estado.
  225 testes de manutenção, logs e contratos passaram.

- Logs administrativos: acompanhamento apenas de metadados durante a
  coleta, interrompido ao fechar, com retomada ao reabrir. Teste Chromium
  confirma descarte da leitura anterior, um POST e GET completo no final.
  227 testes de diagnóstico, navegador e contrato passaram. Sem mudança
  no coletor do host, no upload via PAR ou na operação de emergência.

- Histórico de pipeline: o Chromium reproduziu a espera de 300 s herdada
  por uma página em preparação. A espera agora pertence ao cursor e ao
  motivo da resposta parcial; reinicia em 60 s, cresce até 300 s e não
  duplica pedidos. 269 testes de navegador e contratos passaram. Sem
  alterar o cursor salvo pelo produtor ou a definição de contagem.

- CSV executivo manual: no Chromium, o prazo do POST atingia GETs e a
  atualização removia o foco da ação. Após separação, 231 testes de
  navegador e contrato passaram. As leituras usam as vagas e avisos comuns,
  preservam ação por ID e rolagem e são descartadas ao fechar; o pedido
  continua independente. Não confundir com o CSV agendado.

- Em `cd32e5a6`, integração local com main `da374fdc`: 246 notas conferidas
  contra os dois pais. Manifesto, revisão 143, DTO, rotas, notas, capacidade
  e previsão: 23 aprovados, duas variantes SQLite exclusivas de PostgreSQL
  ignoradas. Rodadas anteriores: 89 de leitura/cache/memória/comparador e
  114 de admissão, formulários, autenticação e SSE passaram.
- Encerramento: dois testes falharam antes do ajuste (link prematuro e PDF
  200 duplicando a avaliação em andamento). Após o ajuste, quatro testes
  de navegador/admissão e seis de contrato e emissão passaram. PostgreSQL
  real com avaliação simulada: zero varreduras sem vaga, uma ao liberar.
  A prévia continua sob demanda; não é uma projeção persistida.

- 26 testes de carga passaram em 499,30 s e cinco de SSE com autenticação
  ou recuperação PostgreSQL em 582,22 s (rodadas concorrentes). No teste
  `test_source_24_worker_publishes_waves_and_history_after_incremental_transfer`,
  a preparação inicial usou 80 ciclos e a incremental 35. As duas leituras
  juntas usaram 44 comandos SQL em cada fase (261,09 e 222,82 ms). São
  estados distintos em máquina compartilhada, não um ganho antes/depois.
  Reproduzir com `pytest tests/test_ui_async_load_postgres.py -o junit_family=legacy --junitxml=load.xml`
  apenas no ambiente de testes PostgreSQL descartável.

- Etapas 4–7: 101 testes passaram (produtor #24, admission, worker, notes).
  Origem sintética #24, duas waves, de 3 a 1.003 transferidos (+256.000 B),
  troca de conexão entre incrementos e leitura persistida sem varrer objetos
  nem a fila. O teste de prazo SQL distingue cancelamento de WAITING.
  Não é uma medição da VM.
- SSE: em Chromium três rajadas perderam tarefas ou recarregaram waves de
  outra seleção antes do ajuste. Agora o aviso guarda assunto, projeto e
  origem juntos até o consumo, sem filtrar a Queue global. Incluídos catálogo
  de outra origem no mesmo projeto e excesso de 256 contextos, com uma
  atualização de waves. 219 testes de contratos e rajadas passaram.

- Após `c55c03bf`: notas da instalação com cancelamento por fechamento e
  substituição, aviso compartilhado aos 2/5 minutos e descarte de catálogo
  tardio. 280 testes de notas, sessão de atualização e contratos passaram.
  Próxima prova: carga sintética #24, concorrência e retomada do produtor.

- Inventário HTTP: corrigidas ausências de transfer-file-history e notas da
  instalação. 147 entradas classificadas uma vez cada; 23 testes de contrato
  e Chromium passaram. Próximo: cancelamento e espera nas notas da instalação.

Fonte: operacional/plan/plan-ui-assincrona.md, Objetivo e contrato / Etapas.
O quadro 0–4 organiza as entregas; a verificação abaixo segue as oito etapas
originais. Evidência de um painel não certifica os demais.

1. [x] Contrato registrado: independência, avisos 2/5 min, dados anteriores,
   contexto, SSE, limites e proteção dos workers.
2. [x] Inventário local: API, matriz, entradas, SSE, projeção e limites.
   Ver quadro abaixo e distinção entre timeout do cliente e cancelamento SQL
   nas evidências. Não certifica execução de todos os caminhos em produção.
3. [x] Piloto local do histórico de bordo. Não encerra a preparação durável.
4. [ ] Histórico e waves #24: conferir cobertura, leituras concorrentes sem
   trabalho duplicado e custos por caminho; medir na VDI.
5. [x] Política central local: deduplicação, limites, prioridade, retomada
   por checkpoint e isolamento de falhas exercitados. Não estender a prova
   a rotas sem produtor persistido nem confundir com o aceite operacional.
6. [x] Demais painéis: auditoria local por área e testes representativos
   de abertura, foco, rolagem, estado anterior, contexto, autenticação e
   manutenção. Repetir os fluxos reais da VDI na etapa 8.
7. [x] Integração local: reconexão, SSE, carga sintética e comparador
   exercitados. A comparação de janelas reais equivalentes pertence a 8.
8. [ ] Aceite operacional: autorização, linhagem do banco, bundle posterior,
   equivalência e desempenho. Não promover automaticamente.

### Matriz de verificação por área

Ordem de ui-async-read-matrix.md. Entrada representativa em app/static
e suíte em tests, não uma certificação de cada rota. Para modalidade,
limites e pendências consultar ui-async-inventory.md e ui-async-panel-inventory.md.
O teste de inventário verifica os vínculos; não substitui executar as suítes.

| Área | Entrada | Suíte de referência | Critério ou limite |
| --- | --- | --- | --- |
| Arquivamento de projeto | index.html | test_async_project_catalog_browser.py | Congelar o projeto da prévia; nunca arquivar o substituto. |
| Queue global e Status | restore-monitor.js | test_queue_global_context_browser.py | Queue sem seleção herdada; verificar filtro de job à parte. |
| Atividade | transfer-history.js | test_transfer_history_browser.py | Histórico global por métrica, leitura ao abrir. |
| Detalhe operacional | console-observability-details.js | test_console_observability_details_browser.py | Detalhes por indicador, sem assumir publicação do texto. |
| Eventos e tarefas | notification-center.js | test_console_notification_center_browser.py | Agrupar avisos, recuperar após reconexão. |
| Canal operacional | index.html | test_ui_async_sse_authenticated.py | Reconsultar leitura afetada durante evento concorrente. |
| Administração de acesso | console-auth-ui.js | test_console_sessions_browser.py | Papéis, paginação e erros independentes. |
| Identidade | console-auth-ui.js | test_console_sessions_browser.py | Perfil por sessão; não guardar senha nem QR no cache. |
| Diagnóstico | console-auth-ui.js | test_diagnostics_browser.py | Separar coleta do host e leitura de estado. |
| Relatórios agendados | executive-automation.js | test_executive_automation_browser.py | Não reenviar mutação da agenda ao consultar. |
| Manutenção e atualização | maintenance-ui.js | test_maintenance_banner_independent_browser.py | Estado global independente de prévia e login. |
| Notas da instalação | console-auth-ui.js | test_update_release_notes_browser.py | Notas da instalação, não da versão disponível. |
| Canal da atualização | update-session.js | test_web_auth_core.py | Snapshot inicial e transições do host. |
| Infraestrutura | console-auth-ui.js | test_console_health_panels_browser.py | Saúde independente do formulário de rede. |
| Backup e OCI | backup-settings.js | test_backup_settings_browser.py | Histórico e configuração independentes de operações. |
| AWS | aws-region-catalog.js | test_aws_region_catalog_browser.py | Respeitar conta, região e edição em curso. |
| Permissões AWS | permission-watch.js | test_permission_watch_browser.py | Acompanhamento por trabalho e projeto. |
| Canais AWS | permission-watch.js | test_permission_watch_browser.py | Revalidar por consulta; stream não é recibo. |
| Relatório AWS | index.html | test_permission_report_async_browser.py | Distinguir execução atual e histórico. |
| Exportações | console-exports.js | test_console_exports_browser.py | Ler estado do job, sem novo pedido. |
| Encerramento | index.html | test_async_project_closure_browser.py | Prévia sob demanda e PDF com admissão comum. |
| Projetos e sources | index.html | test_async_source_project_browser.py | Invalidar ao trocar contexto, preservar seleção válida. |
| Executivo | index.html | test_executive_summary_view_browser.py | Exigir publicação, não calcular no GET. |
| Planejamento | index.html | test_project_waves_scroll_browser.py | Preservar página; grupos e decisões sem consumidor direto. |
| Timeline | console-flight-board.js | test_console_flight_board_browser.py | Exigir contexto e disponibilidade compatíveis. |
| Inventário | index.html | test_async_inventory_browser.py | Restringir página e seleção à origem. |
| Histórico e recuperação | console-pipeline-history.js | test_console_pipeline_history_browser.py | Manter cursor na retomada e limitar nova tentativa. |
| Resultado final | source-completion-publication.js | test_console_source_completion_publication_browser.py | Fallback síncrono sob demanda, medir custo na VDI. |
| Custos | console-cost-modal.js | test_console_cost_modal_browser.py | Custo desconhecido não equivale a zero. |
| Configuração de waves | wave-configurations.js | test_wave_configuration_wave_list_browser.py | Delimitar por configuração e cursor. |
| Prévia de waves | index.html | test_wave_configuration_draft_browser.py | Prévia não autoriza criação nem importação. |
| Prévia operacional | index.html | test_copy_retry_browser.py | Separar retentativa da prévia e da auditoria. |
| Relatório da wave | wave-report-publication.js | test_console_wave_report_publication_browser.py | Resumo publicado não garante páginas auxiliares. |
| Arquivos e downloads | console-exports.js | test_console_export_login_browser.py | Autenticação do artefato; não repetir geração. |

## Integração da timeline — escopo fechado em 20/12/2026

**Conclusão local — pronta para revisão, sem promoção.** A última rodada
com PostgreSQL 16 descartável passou nos dois casos antes reprovados
(`test_console_flight_board_composition.py -k 'real_root or four_sources'`,
1.237,19 s): referências reais sem substituição, recuperação de captura,
contenção de gravação, quatro origens na mesma previsão, limites distintos
e resultados de ociosidade por origem. Mais 17 testes de escopo, waves e
notas passaram. As contagens abaixo são por rodada e se sobrepõem.
Revisão final: `git diff --check` sem erros, main `fc56172a` incorporada;
o escopo local não inclui toda a suíte do repositório.

**Próximo passo, exclusivo do operador e mediante autorização:** verificar
a linhagem e recibos do banco de destino antes de atualizar; com a source
#24 comparar versão, waves e totais com a referência, medir latência e SQL
por página sob carga, simular reconexão do navegador e conferir RESYNC,
foco e isolamento entre telas. Coletar bundle posterior. Não promover
leitores em caso de divergência, erro ou falta de evidência.

- `1dcf4284`: convergência adicional com `fc56172a` (estatísticas dos dois
  gráficos), 22 testes aprovados. Nenhuma mudança da timeline publicada.
- `2072ae11`, nota `f4c76913`: após 134 aprovações e dois casos exclusivos
  do PostgreSQL omitidos no SQLite, a prova integrada encontrou tabelas
  ausentes na fixture antiga e depois falhou com versão divergente e grupo
  incompleto. A fixture usa a preparação atual do esquema de testes. O
  agendador filtra a versão na montagem e na verificação, aguarda os demais
  membros e conserva a conferência estrita antes de admitir o grupo. Não
  exclui registros nem reinicia cursores. Passaram 39 testes de entradas e
  pacotes e 43 de montagem/verificação/publicação privada.

- Quatro casos adicionais confirmam recusa de cursor ausente antes de DDL
  em SQLite e PostgreSQL. Sete casos de notas e sessão autenticada passaram,
  incluindo recebimento de publicação do histórico via SSE e recarga.
  Manifesto e código: 143, sem alteração em relação a `3270c451`. A prova
  local não migra a VM nem certifica upgrade direto de qualquer linhagem.

- `60b28466`: regressões dos gráficos; 313 testes de interface, históricos,
  contratos e atualização passaram na rodada de convergência.
- `5ed71696`: 4 casos das revisões 110/111 passaram nos dois bancos. A prova
  mede o cursor antes do replay de DTO da v131 e após as revisões até 143;
  o cursor de objetos não retrocede. Não houve edição das migrações.
- `be0f1bff`, nota `d3888c13`: Chromium reproduziu TRANSFERRING depois de
  receber PAUSED quando a publicação demorava. Cabeçalhos agora interrompem
  a indicação de cópia imediatamente, sem herdar autorização de exclusão,
  renovar o horário dos totais ou fazer outra consulta. 247 testes passaram
  (memória, modelos, contratos e shell). Próximo: fechar a revisão da timeline.

- `4fcfca57`: main integrada, sem commits faltantes. Admissão concorrente,
  históricos e armazenamento inativo: 17 aprovados, um caso SQLite de plano
  exclusivo do PostgreSQL ignorado (executado no PostgreSQL). A bateria
  seguinte mostrou expectativas antigas sobre cursores nas revisões 110/111.
- Dois testes adicionais aprovados: acesso VIEWER sob saturação e abertura
  dos dois gráficos no Chromium com catálogo pendente, troca de projeto,
  retorno de foco e ausência de project_id. Próximo: isolar o efeito do
  replay de metadados das revisões posteriores na prova de migração.

1. Convergir com main `393fdaec` sem perder o teste de waves (`3270c451`),
   notas, migrações, recibos ou cursores. Preservar 824209 para o histórico
   de arquivos e separar wave-report (824219), sob o mesmo limite global.
2. Validar os dois gráficos na Queue real, inclusive troca de projeto, foco,
   cancelamento e acesso autenticado; revisar transições de estado da wave
   durante leituras assíncronas e corrigir regressões da integração.
3. Fechar regressões locais da timeline, contratos, persistência e revisão
   de prontidão. Registrar evidências e separar o aceite operacional da #24.

Fora do escopo: promover leitores, publicar, alterar a VM ou converter outros
painéis do inventário. A conclusão local não autoriza ativação em produção.

## Retomada — estado operacional na lista de waves (20/12/2026)

- Ponto recuperado: `c0a7adda` + teste local em `tests/test_console_memory_safety_browser.py`.
  Reproduzido no Chromium: mesmo com o cabeçalho PAUSED, totais antigos
  exibiam TRANSFERRING. Correção local `9d3ff6de`: preservar contadores, mas
  respeitar parada, falha, conclusão e SUPERSEDED, sem reutilizar permissão
  de exclusão de outro estado. RESTORING ainda admite cópia simultânea.
- 53 testes passaram (5 fora do filtro) em Chromium, SQLite e PostgreSQL 16
  descartável: memória da console, navegação, páginas e modelos de leitura.
  A regressão preexistente passou sem alteração e continua no arquivo local.
  Não houve promoção, mudança de schema, recibos, cursores ou VM.
- Na retomada, 449 commits exclusivos desta integração e 19 da main
  (`393fdaec`); não equivale a 449 mudanças de produto. Próxima entrega:
  convergir o histórico de arquivos e o de Mbps em área isolada. Resolver
  a colisão da chave de admissão 824209 (transfer-file-history na main,
  wave-report aqui), manter chaves já implantadas e testar as duas leituras
  concomitantes, autenticação, foco e cancelamento. Não sobrescrever
  index.html, catálogo de notas ou migrações ao integrar as duas linhagens.
- Validação operacional ainda pendente: carga real da source #24, consultas
  por página, recuperação do stream e equivalência antes de promover leitores.
  Os testes locais não substituem a medição na VM.

## Histórico — paginação durante atualização (20/12/2026)

- 181b0a72 local. Reproduzida perda de foco ao desabilitar a paginação nativamente. Controles válidos agora usam aria-disabled e a guarda de navegação existente durante a leitura. Chromium confirmou foco com dados idênticos, alterados, falha e mudança voluntária de foco, sem consulta extra por Enter.
- 271 testes aprovados (histórico, integração de projeções e contratos de frontend). O caso PostgreSQL ignorado nessa rodada passou separadamente em 104,17 s: recuperação da página parcial com o produtor local e uma releitura por notificação injetada, sem testar transporte SSE nesse caso. Banco descartável encerrado. Duas verificações de notas aprovadas. A carga da source #24 na VM segue pendente.

## Disponibilidade da timeline por tela (20/12/2026)

- 3b13e04c local: a leitura de existência aguarda aba e tela visíveis, sem reservar vaga de leitura longa. Eventos durante a espera são agrupados antes da consulta; avisos de 2/5 min iniciam com o transporte. A troca de source cancela a espera anterior.
- 34 testes aprovados (timeline, saúde da console e versões de assets), incluindo duas vagas ocupadas e troca de source durante 310 s simulados. Sem mudança no SQL, promoção ou implantação.

## Timeline — renovação autenticada e medição por origem (20/12/2026)

- ba6bb8b7 local. Chromium autenticado manteve a mesma janela aberta no PostgreSQL 16 descartável: RESYNC e depois versão 145 → 324, um GET published_only para a substituição, totais por wave conferidos, foco preservado. Sessão revogada testada por HTTP (401). Três comparações por promoção com intervalos simulados no esquema de teste.
- 24 leituras (oito concorrentes), 696 SQL, máximo 395 ms, sem leitura direta das seis tabelas operacionais monitoradas. Construção 113 unidades/7.955 comandos, reconstrução 106/7.593 após 14 gravações (máximo 52 ms) e 177 ciclos compartilhados. Cenário aprovado em 429,19 s. Banco descartável encerrado.
- 7ecfd8bc: coleta opcional por origem sem consultas adicionais. 103 testes selecionados e dois de notas aprovados; verificação adicional no navegador separou 503 e recuperação PERSISTED. Pendente medir na VM com autorização e bundle posterior; não ativado em produção.

## Timeline — publicação global autenticada (20/12/2026)

- 85883aec. Cenário multi-wave no PostgreSQL 16 descartável com RAIJIN_TEST_BROWSER=1, três waves em duas sources. Três comparações válidas, promoção apenas no esquema do teste, sessão VIEWER, HTTP real e Chromium com o modal e o coordenador da console. RESYNC enviado via pg_notify com SSE aberto confirmou a mesma versão por um único GET published_only. Admissão legada proibida na etapa HTTP. Não simula troca por nova versão no navegador.
- 24 leituras diretas do leitor persistido, oito concorrentes: 696 SQL, máximo 330 ms, sem consulta direta às seis tabelas operacionais verificadas. Construção 114 unidades/7.955 comandos; após 14 gravações (máximo 74,1 ms) e 173 ciclos compartilhados, reconstrução 106 unidades/7.589 comandos, equivalente. Cenário passou em 411,51 s; regressão autenticada com reconexão e revogação passou em 104,91 s. Banco descartável encerrado.
- Não confundir com aprovação para produção: ainda falta verificar a VM com autorização e bundle posterior. O teste injeta componentes reais na página de teste e não mede a inicialização da console inteira.

## Timeline — foco e ressincronização (20/12/2026)

- c2e8acb0 local. Modal real em Chromium com 60 waves: atualização preserva foco, rolagem, janela superior e retorno ao botão de origem. Vinte eventos RESYNC simulados com SSE aberto geram uma releitura published_only quando a versão era persistida e nenhuma agregação automática na rota legada.
- 311 testes de interface e contratos passaram. Separadamente, cenário VIEWER autenticado com PostgreSQL, HTTP e Chromium passou (105,17 s): reconexão, avisos da timeline, leitura manual legada e revogação de sessão. Não testa publicação promovida ponta a ponta. PostgreSQL descartável encerrado. Sem alteração de ativação ou implantação.

## Timeline — previsão no fallback (20/12/2026)

- f7005286 local. Em SQLite e PostgreSQL, 12 execuções e 24 waves: 12 → 2 consultas com SUM(objects.size_bytes), incluindo progresso. Capacidade comparada à decisão individual. Sem cache entre requisições; teste com fila pronta e checkpoint confirmou uma consulta de perfil por requisição para a origem medida. Sem alteração de limites de admissão ou promoção.
- 82 testes passaram na bateria iniciada antes da reutilização da taxa. Na versão final, 11 focados e 61 de projeção, leitor e capacidade passaram com PostgreSQL disponível; em bateria sem PostgreSQL, 35 passaram e 27 foram ignorados. Grupos com sobreposição. Banco descartável encerrado. Não mede latência em produção nem elimina o cálculo legado.

## Agendas e configuração local AWS (20/12/2026)

- 294ceae4 local. Duas vagas por aba mantidas, sem nova fila. Prévia compartilhada pelos dois editores distingue HTTP 422 de indisponibilidade e descarta respostas substituídas. Leitor legado AWS coordenado e isolado por conexão; não está ligado aos botões atuais.
- 250 testes de AWS e contratos passaram. Bateria de automação e contratos: 258 passaram e dois falharam por métodos DOM ausentes no simulador QuickJS. Após ajustar o simulador, sete testes dos indicadores passaram. Quatro cenários de agenda passaram separadamente, incluindo fechamento antes da admissão. Sem implantação ou medição da VM.

## Preços públicos AWS (20/12/2026)

- 630d5d25 local. Consulta em um comando SQL, dois GET independentes compartilhados com formulários e painel visível, sem fila nova. Última lista preservada com aviso em falha. Atualização manual invalida leitura anterior e pede reabertura do modal de valores se estiver aberto.
- PostgreSQL descartável: 168 passaram. Chromium e contratos: 232 passaram antes da proteção contra atualização manual concorrente; 230 na bateria focada final incluindo esse caso. Duas verificações de notas passaram. Sem coleta real na AWS, implantação ou medição na VM.

## Configurações — leitura única e preservação de edição (20/12/2026)

- d0de1874 local. Um GET simultâneo por aba para os formulários operacionais e custos, avisos 2/5 min, sem retry automático. PUT sem repetição preserva edição posterior ao envio e rascunho da outra seção. Defaults atualizados no próximo reset de wave. Não resolve gravações concorrentes de outras abas ou usuários.
- Bateria ampla iniciada antes da separação dos botões: 337 passaram, nove ignorados. Após a separação: 247 passaram, nove ignorados; os nove de PostgreSQL passaram separadamente e o banco descartável foi encerrado. Inclui Chromium na página completa com PUT das duas seções pela API local e respostas atrasadas simuladas. Duas verificações de notas passaram. Sem teste em produção.

## Templates AWS — leitura coordenada (20/12/2026)

- 7b2fb842 local. Uma leitura por modal, cancelamento ao fechar ou trocar conexão, sem download de versão obsoleta. GET libera a transação antes do Vault e revalida conta e referência do Secret antes de carregar sources e relacionamentos em lotes.
- 249 casos passaram em Chromium, SQLite e contratos. Até seis comandos no cenário de 25 sources; Vault simulado, sem medir latência externa ou validar implantação. Sem nova fila, autorização de promoção ou alteração de permissões.

## Coordenação AWS e verificação integrada (20/12/2026)

- b43f81aa local. Limites e tarifas por conexão usam a fila da aba, abertura imediata, descarte por fechamento/substituição e gravação separada. Escape fecha só a janela superior. GET dos limites com um SELECT na sessão nova. Teste de cache agora compara o arquivo instalado integralmente, sem depender da assinatura antiga de resetDraft.
- 240 testes passaram após integrar os dois editores (incluindo Chromium, cache HTTP, contratos e inventário de rotas); dois de notas passaram. Os testes de formulários simulam transporte e verificam a fila de duas vagas, respostas tardias, dados inválidos, preços nulos e envio único.
- Carga da timeline iniciada em 9f6e7617: 1.338 leituras em 60,13 s com oito leitores (p50 341, p95 498, máximo 642 ms) contra 1.201 em 60,21 s (370/563/659 ms). 24 leituras/696 SQL. Construção e reconstrução: 7.993/7.593 comandos contra 7.968/7.595. Após 14 gravações (máximo 54 ms), recuperação em 173 turnos com equivalência. Cenário aprovado em 430,30 s. Sondagens e pendências em duas janelas: 13,30/12,41 s. Sem isolamento causal ou evidência da VM.
- Três cenários de waves/renovação passaram, inclusive source 24 sintética de 3 a 1.003 transferidos sem leitura direta de objetos/fila nas páginas publicadas. SSE, segurança e tarifas: 16/17 na bateria, incluindo reconexão autenticada; o teste isolado restante não declarava selectedSource e passou após corrigir a página simulada e verificar descarte após troca de source. Não foi reexecutada a bateria inteira após corrigir o teste. PostgreSQL descartável encerrado. Sem promoção ou publicação.

## Timeline — existência das oito tabelas por ciclo (20/12/2026)

- 9cfee664 local. PostgreSQL: oito buscas de existência reunidas em uma; validação conjunta completa passou de 14 para 7 comandos. Sem cache entre ciclos, sem slots adicionais. SQLite permanece com 46 comandos. A fase catalog_probes também mede pendências e enumeração; a redução não equivale à metade do tempo dessa fase.
- 34 testes de waves, backlog e migrações passaram em bateria iniciada antes do refinamento de exclusão de pg_catalog; sete específicos passaram também após o refinamento, inclusive ocultação por view temporária e rollback. Dois de notas passaram. PostgreSQL descartável encerrado. Falta repetir carga integral e validar na VM após autorização.

## Timeline — diagnóstico e carga local (20/12/2026)

- 49dfe00d local. Ramo e escopo anônimos no buffer existente e no comparador de bundles; sem SQL ou vagas adicionais. 32 testes HTTP/leitor/inventário/comparador e dois de notas passaram.
- Cenário multi-wave iniciado em 7dee7339 antes da instrumentação: PostgreSQL isolado, 24 leituras/696 SQL sem ler tabelas operacionais diretamente. Oito leitores com bloqueio do consolidador: 1.201 leituras em 60,21 s (p50 370, p95 563, máximo 659 ms). Após 14 gravações (máximo 55,1 ms), readmissão em 173 turnos e equivalência com o legado. Teste aprovado em 474,47 s; banco descartável encerrado.
- Construção/reconstrução: 7.968/7.595 SQL contra referência anterior de 8.006/7.606; diferenças pequenas em execuções distintas, não demonstram ganho de tempo. Investigar sondagens de catálogo (13,79 e 12,86 s em duas janelas de 60 s de recuperação). Não mede a VM; falta validar em bundles após implantação autorizada.

## Timeline — validação conjunta das cinco tabelas de referência (20/12/2026)

- 2d3bfd7e local. Quando as duas famílias estão sem validação, 6 → 3 comandos PostgreSQL para verificar os cinco esquemas. Provas vinculadas à transação ou savepoint, sem cache entre turnos. Sem mudança de migração, ativação ou concorrência.
- 69 cenários distintos passaram (incluindo manifesto, migração, leitura e verificação com DDL concorrente); sintaxe JS aprovada. PostgreSQL descartável encerrado. Não mede o tempo total da timeline ou a VM. A referência local origin/main é ancestral, sem consulta remota.

## Publicações — consulta de configuração por escopo (20/12/2026)

- d1d6c300 local. Consulta única para determinar titular e ativação, sem cache entre chamadas. Mantidas as verificações finais de waves e histórico e a política específica do relatório de wave.
- Nove cenários SQLite/PostgreSQL passaram. Projeto com 250 origens: 7 → 6 comandos sem publicação, 18 → 17 com publicação. Source 24 sintética: 47 → 44 SQL para waves e histórico; leituras antes e depois de mil transferências: 90,96 e 90,00 ms. Sem prova de ganho de latência na VM. PostgreSQL descartável encerrado.

## Waves — desativação concorrente e validação incremental (20/12/2026)

- 00b0a83a local. Antes, a desativação por origem após leitura do índice devolvia 100 linhas apesar da revogação. Agora a página gerenciada volta a aguardar (202), depois respeita OFF local sobre ON global. Verificação em lote inclui o projeto; 18 comandos SQL na página com 99 origens publicadas.
- PostgreSQL 16 descartável, teste test_source_24_worker_publishes_waves_and_history_after_incremental_transfer: source 24 sintética, 1.003 objetos, 2 waves, 2 pipelines, sem injeção de publicação. Comparações administrativas antes/depois coincidiram. Baseline 80 ciclos/32,53 s; mil transferências simuladas com conexão substituída após primeiro ciclo: 35 ciclos/18,35 s. Leitura conjunta somente leitura: 116,16 e 80,74 ms; 47 SQL contra 48 antes, sem leitura de objetos/fila. Amostras isoladas, não estimativas da VM.
- 11 cenários SQLite/PostgreSQL passaram, incluindo paginação, corrida e lotes grandes. Banco encerrado. Promoções apenas no teste descartável; pendentes autorização e validação na VM.

## Migrações — limite de waves na consulta automática (20/12/2026)

- e65cad1b local. Somente no fallback automático, após admissão, uma consulta adicional de até 101 IDs delimita a agregação a 100 waves ou dispensa o cálculo. O navegador valida totais antes de substituir a tabela e preserva a leitura se os cabeçalhos forem idênticos no mesmo contexto.
- Três testes PostgreSQL 16 descartável (inclusive criação concorrente da 101ª wave e source 24 sintética com 20 mil objetos) e 246 de interface, contratos e admissão passaram. Com 101 waves não houve leitura de objetos, tarefas ou fila. Não elimina o custo da agregação para inventários pequenos; nenhuma promoção, implantação ou medição na VM.

## Status — notificações e coordenação da aba (20/12/2026)

- 884c7ee6 local. Saída de Status cancela a leitura ativa ou enfileirada. Validação de identidade, data e conteúdo antes de trocar a lista ou avançar o cursor. Inventariados os consumidores de tarefas e eventos.
- 240 testes passaram: Chromium, contratos e inventário HTTP. Inclui transporte simulado que ignora cancelamento, fila cheia, cursor preservado e reconexão SSE. Sem alteração de SQL ou medição na VM.

## Projeções — falhas e contexto dos avisos (20/12/2026)

- a65c0490 local. O middleware transmite PANEL_BUILD_ERROR nas respostas de projeções com dados preservados, sem novo SQL ou requisição. Avisos distinguem falha, defasagem e horário desconhecido. Trocar a source preserva avisos do projeto e trocar o projeto preserva avisos globais.
- 234 testes locais passaram (contratos, navegador e metadados HTTP selecionados). Chromium com cabeçalhos simulados, incluindo 304, recuperação e troca de contexto sem fetch. Sem implantação ou medição na VM.

## Histórico — falha de consolidação por execução (20/12/2026)

- dbbdcb9b local. Uma consulta de tentativas por página, inclusive pontos ausentes, diferencia espera de falha. Mantém a publicação anterior com aviso ou informa indisponibilidade sem recalcular quando incompleta. Sem novo worker ou alteração de concorrência.
- Quatro testes de integração passaram, incluindo timeout real no PostgreSQL 16 descartável, classificação STATEMENT_CANCELED e recuperação. Mais 48 testes Chromium passaram. Banco descartável encerrado; validação na VM e promoção pendentes.

## Histórico — inspeção direta do índice por execução (20/12/2026)

- f9c31a91 local. De três comandos SQL para um na inspeção PostgreSQL do índice por pipeline_run_id. Sem cache entre leituras. Teste cobre criação e remoção e recusa de índices parciais, hash, por expressão e coluna apenas incluída.
- Cinco testes passaram, incluindo a origem sintética 24 com 20 mil objetos e zero consultas a objetos na leitura operacional do histórico. Limite de mil waves para contagens mantido. PostgreSQL 16 descartável encerrado. Sem medição na VM ou promoção.

## Histórico — admissão administrativa compartilhada (20/12/2026)

- 3b6bbac9 local. Antes da correção o histórico iniciava a referência em transação gravável mesmo sem vagas. Agora waves e histórico compartilham a política de admissão: diagnóstico PostgreSQL somente leitura e sem bloquear Root; promoção exige vaga e lock; desativação exige lock mas não vaga.
- Cinco testes SQLite e PostgreSQL 16 passaram em 147,47 s. Verificados concorrência, isolamento, desativação e recusa de evidência inválida. Banco descartável encerrado. Sem medição na origem 24, ativação real ou alteração do GET.

## Leitor compartilhado — horário de recebimento e notificações (20/12/2026)

- 9f18b50c local. Avisos de espera e erro em create() identificam a última resposta recebida no mesmo contexto, inclusive quando o conteúdo não mudou. Não equivale à data de cálculo. Notificações de domínio anteriores à falha não agendam repetição; publicações e política transitória permanecem independentes.
- Dois cenários falharam antes da correção. Chromium: 42 testes direcionados passaram e a rodada complementar com sobreposição passou em 35 casos, incluindo notificações a 1 s e 31 s, histórico, discovery, operações e auditoria. Sem novas consultas, sem mudança de vagas ou teste na VM.

## Prévia dinâmica — inventário conhecido e limitado (20/12/2026)

- 2e32ba1d local. Contagem consolidada em vez de inclusões do último discovery. Sem consulta automática para contagem desconhecida, discovery em curso ou mais de 100 mil. GET gerenciado rejeita excesso com sentinela, sem devolver previsão parcial. Criação independente.
- 15 testes direcionados passaram após distinguir desconhecido de zero na fixture HTTP. Chromium verificou o limite de 100 mil; PostgreSQL 16 descartável verificou admissão e excesso com limite reduzido. Banco encerrado. Não mede custo de ordenação, carga em produção ou GET legado.

## Waves — prévia de reprocessamento (20/12/2026)

- 2811ed83 local. Uma consulta para verificar as demais waves com EXISTS e leitura em lotes, inclusive na revalidação do POST. Prévia coordenada e cancelável; resposta incompatível não avança para aprovação. Nenhuma repetição automática do comando.
- Dez testes direcionados de API, contratos e rotas e um Chromium passaram. PostgreSQL 16 isolado: 205 waves, duas vagas ocupadas impedem contagem; após liberação, uma consulta com tarefas e duas com tentativas incluindo a wave alvo. Chromium com POST simulado: troca de tela, resposta incompleta e duplo clique. Banco encerrado, sem restore real ou medição de carga na VM.

## Arquivamento — prévia limitada por projeto (20/12/2026)

- bd07e79c local. GET dedicado lê até 101 nomes, informa excedente e evita o resumo completo. Uma tentativa por botão, com fila da aba, avisos e admissão SQL. Mudança de projeto cancela a prévia e impede confirmar outro ID. POST já enviado não é repetido nem limpa a seleção nova.
- 13 testes de catálogo Chromium e inventário de rotas, um HTTP SQLite e um de vagas PostgreSQL 16 passaram. Banco descartável encerrado. O POST foi simulado no navegador; nenhum projeto real arquivado.

## Backup — retomada autenticada sob contenção (20/12/2026)

- 7093bfac local. Dois testes com Chromium, ADMIN e PostgreSQL 16 isolado passaram em 24,70 s, incluindo regressão dos alertas de segurança em duas abas. Com as duas vagas ocupadas, configuração e buckets responderam 202 e status 200. Após liberação, uma nova leitura de cada retornou 200 e exibiu o histórico datado, sem tentativa de POST.
- Página reduzida com adaptador HTTP, sessão e execução sintéticas. Banco descartável encerrado. Não mede a VM nem valida o fluxo de criação de backups.

## Backup — histórico independente do salvamento (20/12/2026)

- f466ceb6 local. Chromium reproduziu a lista vazia após salvar. O POST de configuração não substitui mais execuções. Atualização periódica usa avisos 2/5 min e mantém dados e horário da consulta em falha. Nova abertura começa sem dados da sessão anterior.
- 32 testes de navegador e API passaram, incluindo resposta inválida com histórico aberto. Sintaxe JS conferida. Sem alteração de SQL, intervalo ou limite da aba. Não valida contenção autenticada na VM.

## Waves — comparação sem reserva do consolidador (20/12/2026)

- 7c5586bc local. Diagnóstico sem ativação usa REPEATABLE READ somente leitura no PostgreSQL e não reserva o lock do Root. Comparação e promoção compartilham as duas vagas globais e a exclusão por origem com a leitura gerenciada. Promoção e desativação mantêm o lock do Root; desativação não consome vaga.
- Três testes passaram. PostgreSQL 16 descartável confirmou lock livre durante a referência, rejeição de duplicata e promoção recusada com Root ocupado. SQLite cobriu índice e cabeçalhos. Sem promoção real ou alteração de GET. Continua necessária janela para o inventário; o diagnóstico não autoriza ativação posterior.

## Waves — conferência em lotes (20/12/2026)

- c19982b6 local. Conferência administrativa do índice em lotes de até 100 blocos e um único SHA-256 do documento no PostgreSQL. Sem mudar a coordenação das consultas da tela.
- 23 testes locais e dois em PostgreSQL 16 descartável passaram. Com 10 mil waves sintéticas, 100 blocos: de 203 para 4 consultas e de 1.711,439 para 65,745 ms em medições pontuais. Não mede abertura da tela nem produção. Banco de teste encerrado; sem promoção.

## Waves — cobertura da paginação antes da promoção (20/12/2026)

- 69db770e local. Índice sem página intermediária permitia promoção no teste com referência simulada. Agora a comparação administrativa confere o documento contra páginas de 100, incluindo última posição e entradas excedentes, antes da referência original. Sem reparo por GET ou mudança no custo SQL da tela. Documento legado sem índice decodificado uma vez com limite existente.
- 21 testes SQLite e um PostgreSQL 16 descartável passaram. Uma conferência somente leitura das 100 páginas da origem sintética 24 (10 mil waves) levou 1.711,439 ms. Orçamento de 5 s verificado entre blocos, não timeout absoluto. Não inclui a comparação com o inventário nem certifica a VM. Banco encerrado, sem promoção real.

## Histórico — comparação por origem e página (20/12/2026)

- bfb7a0c4 local. Cabeçalho de outra origem com mesmo total permitia promoção no teste antes da correção. Validação compartilhada com a API agora recusa o cabeçalho antes do inventário e rejeita divergências de cursor, presença de página seguinte, quantidade, origem, ordem/ID ou referência parcial/consolidada.
- Cinco testes SQLite/PostgreSQL 16 passaram, incluindo 43 execuções em três páginas no SQLite. Banco descartável encerrado. Sem ativação na VM; comparação administrativa ainda exige janela aprovada e não comprova cobertura real da origem 24.

## Pré-check — sessões curtas no servidor (20/12/2026)

- cec7d1ce local. Configuração regional em lote e sessões encerradas antes das sondagens. HTTP autenticado SQLite: uma conexão da aplicação ocupada durante as sondagens antes, zero depois. PostgreSQL 16 isolado: zero nas sondagens simuladas por projeto e globais; origens arquivadas excluídas. Não mede o teste separado de senha do PostgreSQL.
- Cinco testes de integração e contrato passaram. Banco descartável encerrado; nenhuma chamada real aos provedores. Não equivale a preparação durável ou validação na VM.

## Pré-check manual — escopo e fila da aba (20/12/2026)

- 6724682b local. Status e configurações compartilham uma tentativa por projeto. Avisos 2/5 min, resultado datado em falha, descarte ao trocar projeto, sem retry automático nem mudanças no servidor.
- Três testes Chromium com transporte simulado e 218 de contrato/inventário passaram. Com duas vagas ocupadas, a troca de projeto cancelou o pré-check antes da API. Não comprova interrupção de sondagens externas nem custo real na VM.

## Admissão — uma instrução por tentativa (20/12/2026)

- 6ca8df36 local. CASE ordenado, mesmos locks por contexto e duas vagas globais. Seis tentativas no histórico (incluindo duplicata, lotação, commit e rollback): 2/1/3/3/2/3 comandos antes e 1/1/1/1/1/1 depois. Conferência das vagas via pg_locks em conexões independentes.
- 89 testes de admissão passaram, inclusive disputa com 20 clientes. PostgreSQL 16 descartável encerrado. O resultado mede comandos de admissão, não latência total ou carga na VM.

## SSE — reconexão autenticada e medição da aba (20/12/2026)

- 917aac61 local, teste e inventário. Quatro casos de tests/test_ui_async_sse_authenticated.py passaram em Chromium, Uvicorn e PostgreSQL 16 descartável. Histórico VIEWER com cliente api real: OPERATIONAL → PERSISTED em duas leituras, retomada após ocultação e após interrupção do transporte com leitura em curso; revogação encerrou a assinatura e novos acessos foram recusados.
- Operações: duas leituras em cada caso (normal, erro 503 simulado no cliente, requisição independente pendente). Páginas reduzidas, sessões de teste e dados sintéticos; não valida implantação, promoção ou carga da source 24. Banco encerrado.

## SSE — sinal pendente e troca de conexão (20/12/2026)

- ed9c0234 local. RESYNC permanece marcado durante os cinco segundos de espaçamento mesmo seguido por READY comum. Eventos, erros e ready de EventSource substituído são descartados. Sem novos temporizadores ou vagas.
- Os dois casos falharam antes da correção. Após ajuste, 21 testes Chromium com eventos simulados e 216 contratos passaram. Não substituem teste de transporte autenticado na versão atual ou medição na VM.

## Source — tempos por caminho de leitura (20/12/2026)

- 87147476 local. Coleta opcional associa o modo da resposta final às esperas e tempos da aba sem nova consulta. HTTP 304 usa a evidência atual, não a da cópia. Sem identificação da origem; ausência de modo não prova fallback.
- 221 testes HTTP/contratos e cinco Chromium passaram. A classificação da origem 24 exige coleta na versão instalada; o modo não comprova cobertura ou atualidade. Procedimento em docs/ui-async-inventory.md.

## Histórico — desativação após o cabeçalho (20/12/2026)

- 8609ef5f local. A consulta final de geração também verifica ativação por origem antes da global. Sem nova ida ao banco. Em READ COMMITTED, desativação confirmada até essa consulta resulta em 202 na leitura operacional gerenciada, sem cálculo alternativo nessa tentativa. Não bloqueia alterações posteriores.
- PostgreSQL 16 descartável: reprodução com duas conexões falhou antes e passou depois. Cinco testes dirigidos SQLite/PostgreSQL e mais 11 SQLite passaram; dois casos PostgreSQL da bateria complementar não executados. Contêiner encerrado. Sem promoção nem evidência da VM.

## Histórico — última leitura por execução (20/12/2026)

- 592847e4 local. Apenas contagens e horário da observação no navegador por execução ainda presente na mesma página/contexto. Resposta idêntica confirma a hora sem redesenho; ausência não renova a hora. Sem novas leituras. Não indica data de publicação.
- 48 testes Chromium do histórico com transporte simulado e dois de inventário HTTP passaram. Não comprova cobertura persistida da source 24 nem latência em produção.

## Timeline — aviso com versão idêntica (20/12/2026)

- f9eb50fd local. Chromium: 50 avisos para a mesma versão STALE provocam uma leitura published_only, sem redesenhar o gráfico. Após AVAILABLE, novo aviso idêntico não consulta. Sem promoção nem alteração de admissão.

## Timeline manual — união durante leitura (20/12/2026)

- 82ea0d63 local. Cursor em ordem de início e ID, união incremental por origem e crédito da última tentativa positiva por item. Sem materializar o histórico bruto de segmentos. Ainda retém intervalos, participantes e índice por item até fechar a união. O cálculo legado continua na requisição; nenhuma promoção ou mudança de worker.
- 39 testes de totais, dois de retenção de linhas (600 segmentos SQLite/PostgreSQL 16) e nove de contrato passaram. Banco descartável encerrado. O teste mede vida das linhas entregues ao compositor, não memória total nem latência na VM.

## Ondas do projeto — retenção por coluna (20/12/2026)

- c064e504 local. Apenas contagem e tamanho anteriores para a mesma origem e wave na página confirmada (até 100). Horário da leitura mais antiga preservada, não do cálculo. Sem copiar estados/ações nem consultar a API adicionalmente. Filtro e navegação delimitam a retenção.
- 230 testes de contrato e Chromium com transporte simulado passaram, incluindo contagem ausente com tamanho zero, rejeição de negativos, troca de filtro e atualização de estado.

## Waves — evidência de cálculo evitado (20/12/2026)

- 2015e549 local. TOTALS_SKIPPED na amostra existente e totals_skipped na captura opcional da aba. Comparador preserva HTTP 409, distingue o modo e não o mistura no p95 de sucessos. Sem novos acessos SQL ou identificação da origem.
- 17 testes de diagnóstico, comparação e navegador passaram. A coleta na VM ainda é necessária para quantificar ocorrências reais.

## Waves — proteção contra catálogo antigo (20/12/2026)

- 2ac8bd8d local. A interface solicita automatic_totals=true para inventário pequeno. A API revalida a contagem persistida e recusa cálculo legado automático se desconhecida, negativa, ≥1 milhão ou discovery em fila/execução. Preserva cabeçalhos; promoção entre consultas lê até 100 totais publicados. Clientes antigos sem o parâmetro mantêm o contrato.
- 235 testes de contrato, navegador e admissão; sintaxe JS e teste PostgreSQL 16 com 20 mil objetos passaram. Zero consultas a objects no caminho automático sem contagem ou com publicação; agregação preservada para tamanho conhecido pequeno. Banco descartável encerrado. Não mede a VM nem impede alterações posteriores à leitura do cadastro.

## Histórico parcial — metadados por requisição (20/12/2026)

- 5584a6c9 local. Ausência de ponto consolidado: duas buscas de metadados da mesma página reproduzidas em SQLite; agora uma por página em SQLite e PostgreSQL 16, inclusive no cursor seguinte. Sem cache entre requisições. Admissão antes do fallback e tratamento de publicação concorrente preservados.
- Quatro testes de histórico/admissão e cinco de diagnóstico passaram. PostgreSQL descartável encerrado. A contagem SQL é específica da página, não mede o tempo total na VM.

## Histórico — reconexão autenticada durante fallback (20/12/2026)

- 1ec59341 local. Dois níveis de agrupamento podiam reter o aviso da reconexão atrás de uma leitura antiga. Após o início, o leitor do histórico agrupa os avisos; permanecem o espaçamento de inicialização e as demais famílias.
- Chromium, API autenticada local e PostgreSQL 16 descartável: cenário inicialmente falhou na espera pela reconexão; após ajuste passou em 112 s. Resposta antiga retida antes da renderização, interrupção do SSE local, mudança no banco, retorno com uma única releitura e estado atualizado. Nove testes direcionados, 216 contratos e sintaxe JS passaram. Banco de teste encerrado. Não mede a VM.

## Histórico — publicação durante leitura (20/12/2026)

- 662e7958 local. Reproduzida perda de publicação durante leitura. O histórico usa o agrupamento existente para uma releitura após publicação, reconexão ou estouro da fila de avisos. A conexão inicial sem publicação apenas compartilha a leitura ativa.
- Chromium com transporte simulado: 46 testes do histórico e 14 de roteamento em etapas; seis verificações finais sobrepostas, incluindo 257 notificações e publicação simultânea à reconexão. Sintaxe JS aprovada. Pendente prova com queda de conexão real da origem no ambiente operacional.

## Timeline — disponibilidade independente (20/12/2026)

- fe2a63a3 local. Queue não aguarda o botão da timeline. Leitura de existência com limite 1, sem timeout de cliente, avisos 2/5 min; troca de origem cancela a anterior no navegador. Resposta inválida não substitui disponibilidade confirmada no mesmo contexto.
- 54 testes Chromium de timeline e monitor com transporte simulado passaram, incluindo duas leituras de fila com timeline pendente. Sintaxe JS conferida. Não comprova cancelamento no servidor nem desempenho na VM.

## Compatibilidade da atualização (20/12/2026)

- b32574f8 local. Manifesto alinhado à revisão 143 já implementada. Teste com migrador anterior (129), backup de teste e duas inicializações da candidata verifica preservação dos recibos anteriores e do backup. Sem mudanças no migrador ou na coordenação das consultas.
- Nove testes passaram (manifesto, compatibilidade e migração de fechamento v2; SQLite e PostgreSQL 16 descartável, já encerrado). Sintaxe JavaScript validada. Não substitui a medição da source 24 no ambiente real.

## Fila e operações — contagens em lote (20/12/2026)

- 51d6e2ed local. PostgreSQL 16 descartável, 11 origens e 11 waves ativas, transação somente leitura e projeção desativada no teste. Fila 74 → 31 comandos (inclui SET TRANSACTION); operações 15 → 12. Mantidos escopos distintos por projeto do item e origem, tentativas vigentes e janelas de 15/300 s. Sem alteração de leases, despacho ou ativação de leitores.
- Baterias sobrepostas: 26 testes de operações/fila na versão intermediária, oito de contrato/carga e cinco direcionados na versão final (incluindo limites de tempo e tamanho). Banco encerrado. Ainda há agregação do inventário no modo legado. A redução de comandos não mede p95 nem carga real na VM.

## Diagnóstico — waves e comparação por modo (20/12/2026)

- 2e58a1e6 local. Cabeçalhos de waves e página do projeto classificados na amostra HTTP já existente, sem novas consultas. Comparador separa modos e recusa delta geral para HTTP 200 com modos misturados ou desconhecidos. Treze testes de diagnóstico/comparação e 16 de rotas e leitura SQLite/PostgreSQL passaram. Banco descartável encerrado.
- Bundle de 19/12 14:45 UTC: nos dez minutos finais só há operações e fila global entre as rotas comparadas. Não comprova desempenho da source 24. Pendente coleta autorizada de tempos da aba e bundle após implantação, conforme docs/ui-async-inventory.md.

## Coordenação — espera prolongada e cancelamento (20/12/2026)

- 0658c723 local. Cada tentativa e pausa descarta o próprio ouvinte. Testados 100 WAITING com relógio simulado e cancelamento simultâneo à resposta. Intervalo padrão de espera prolongada distribuído em 50–60 s, mantendo o mínimo solicitado. Duas vagas por aba, sem novos pedidos em paralelo.
- Baterias sobrepostas: 339 testes selecionados de interface e 11 de prioridade/admissão passaram. Outro grupo teve 28 aprovações e uma expectativa obsoleta de interrupção da prévia gerenciada aos 60 s. Substituída por verificações de espera, avisos aos 2/5 min, resposta tardia e erro 503 com revalidação manual. Três cenários integrados de prévia passaram. Não mede pressão real na VM.

## Migrações — rajadas de waves e reconexão (20/12/2026)

- 5a0bb49d local. Doze avisos simulados de origens do mesmo projeto passaram de 12 chamadas ao leitor do projeto para uma (não é medição de GETs). Uma chamada para a origem selecionada. READY_SYNC simultâneo reaproveita a atualização completa; durante leitura lenta as novas versões ficam agrupadas, sem bloquear o resumo da origem.
- 386 testes de navegador e contratos passaram. Cenário adicional autenticado em Chromium, API local e PostgreSQL 16: queda de transporte e alteração do nome de wave offline; tabela real de waves do projeto recuperou o nome na reconexão. Cenário com componentes isolados, não homologação da página inteira ou da VM. Banco descartável encerrado.

## Migrações — publicações indexadas entre origens (20/12/2026)

- 4de3a136 local. PostgreSQL 16 descartável, duas origens de 10.037 waves, índice (source_id,id), página de 100. Cruzando origens: 53 consultas e 182,88 ms antes; 23 e 92,01 ms depois. Dentro de uma origem: 26 consultas antes e depois (125,79 e 131,43 ms). Medianas de três leituras após aquecimento, sem garantia para a VM.
- Até duas publicações indexadas por lote, com conferência independente dos blocos. A substituição de ambas antes da leitura do primeiro corpo retornou os totais novos; não há garantia de atomicidade entre origens. Passaram 16 testes direcionados e o cenário com muitas origens pequenas. Banco descartável encerrado. Sem implantação.

## Migrações — totais publicados de múltiplas origens (20/12/2026)

- 6192f41b local. PostgreSQL 16 descartável, 250 origens, primeira página com 99 publicações pequenas habilitadas e uma desativada: 1.791 consultas e mediana de 3.765,43 ms antes; 19 e 80,00 ms depois (três leituras após aquecimento, limite de regressão 24 consultas). Sem totais: 8 consultas. Não extrapolar para a VM ou publicações grandes.
- Lote restrito à página e a 8.192 caracteres por publicação, sem cache entre requisições. Mantém leitor individual para grandes, indexadas ou sem correspondência. Testes de leitura PostgreSQL com cursor intermediário, desativação, origem anterior/atual e erro por origem passaram após preparar o checkpoint no fixture. Cinco testes de projeto e 20 de paginação/metadados passaram. Banco encerrado. Pendente carga com publicações grandes e validação em produção.

## Migrações — custo por página com muitas origens (20/12/2026)

- 30321f93 local. PostgreSQL 16 descartável, leitura sem escrita, 250 origens, 200 com uma wave, página de 100 sem totais publicados: 407 consultas e mediana de 803,48 ms antes, 8 consultas e 34,81 ms depois (20,33 ms na repetição; três leituras após aquecimento). Limite de regressão: 10 consultas nesse cenário.
- Seis testes selecionados passaram; teste ampliado repetido com segunda página e desativação específica sobre ativação global. Sem novas consultas do navegador. Banco descartável encerrado. Ainda medir muitas origens com totais publicados (validação individual preservada) e validar na VM.

## Migrações — waves do projeto em páginas (20/12/2026)

- 9501ffdf local. A tela solicita até 100 waves por página com cursor de origem e wave. Lê cabeçalhos com sentinela e blocos de totais das origens presentes, sem varredura do inventário. Preserva admissão, estados desconhecidos, filtro e página anterior após falha. API sem limite preservada. O catálogo do filtro cresce com o número de origens; ainda faltam medições de carga nessa dimensão.
- Cinco testes de painel SQLite/PostgreSQL 16 (incluindo transação somente leitura), nove de histórico/drenagem e 232 de navegador/contratos passaram. Banco descartável encerrado, sem promoção ou validação na VM.

## Projeto — acesso inicial e capacidade na troca de tela (20/12/2026)

- 9d4cba8b local. A saída de Migrações desassocia e aborta as leituras do resumo e das waves do projeto na aba, preservando o catálogo. Retorno com carregamento ativo retoma os painéis. URL inicial de Migrações é retomada após confirmação de ADMIN/OPERATOR se não houve nova navegação. Queue ignora publicações do catálogo de projetos, sem invalidar cache; substituído o teste do seletor removido em 6b6db858.
- Quatro testes na página completa (API local e respostas simuladas), 251 testes de navegador/contratos e 25 de catálogo/roteamento em grupos sobrepostos passaram. Regressão anterior com PostgreSQL 16 encerrada: 53 selecionados aprovados, 179 não selecionados (não equivale aos 58 ignorados na outra bateria); contêiner de teste encerrado. Sem validação na VM.

## Migrações — liberação de vaga e retorno à mesma origem (20/12/2026)

- 43a70984 local. Navegação encerra o resumo da source em fila, transporte ou espera 202, preservando o catálogo compartilhado e o DOM. Atualizar a mesma seleção não emite troca de source nem reinicia páginas. O botão de fila mantém o estado no mesmo projeto/source; controles de ciclo de vida seguem o catálogo atualizado. Não cancela SQL no servidor.
- Chromium e contratos em baterias sobrepostas: 21 de resumo e coordenação, 294 de navegação e contratos, 238 após o ajuste de controles, 51 de configurações, catálogo e histórico. Regressão anterior separada: 346 passaram, 58 ignorados em ambiente sem URL PostgreSQL. Sem medição da VM.

## Waves — respostas canceladas e cache condicional (20/12/2026)

- 0166ac89 local. Leituras canceladas durante transporte ou decodificação não substituem o modo de leitura, a data ou o cache condicional. A página publicada exige IDs crescentes após o cursor, limite de linhas, source compatível quando informada e métricas inteiras não negativas quando presentes. Bytes copiados desconhecidos não viram 0%.
- 104 testes direcionados Chromium/contratos passaram, incluindo 200 válido → página inválida → 304 com o ETag anterior e cancelamentos nos cabeçalhos e no corpo. Transporte simulado, sem observação da VM.

## Waves — foco e rolagem durante atualização (20/12/2026)

- faf763ff local. Preserva posição do painel e menu por ID da wave, sem mover foco entre sources nem iniciar nova leitura de custo ao recuperá-lo. Eventos atrasados de menus removidos não fecham o menu atual.
- 252 testes Chromium e contratos passaram, incluindo mudança de ordem e recriação repetida dos controles no mesmo ciclo. Cenário sintético com os componentes reais; sem implantação.

## Projeções inválidas e leitura de waves sem índice (20/12/2026)

- 161568c6 local. GET gerenciado distingue erro estável e preparação sem trabalho confirmado (503 sem Retry-After, no-store) de publicação concorrente verificada e preparação efetiva. Uma falha definitiva não dispara nova leitura de waves por notificações já acumuladas. Novas consultas independentes continuam possíveis.
- Sem offsets, a consulta limita a resposta SQL a 2.097.154 caracteres, incluindo sentinela de excesso, e verifica a ordem dos IDs. Documentos maiores exigem reconstrução do índice pelo worker; não há gravação nem agendamento no GET. Não limita o custo interno de descompressão do PostgreSQL.
- Validação direcionada: 14 testes SQLite, cinco HTTP e dois PostgreSQL 16 (10 mil waves sintéticas e corrida de publicação). Sem validação da VM ou promoção.

## Waves — reparo do índice e totais anteriores (20/12/2026)

- 784f5dcd local. O worker compara os offsets em páginas de 100 e uma sentinela final em vez de checar somente a existência do primeiro. Repara na próxima gravação idêntica, sem alterar versão ou emitir SSE, com revalidação da publicação concorrente. Trabalho proporcional aos blocos; não agenda jobs nem grava durante GET.
- Em resposta parcial, a tela retém somente quatro métricas por wave na página do mesmo projeto/source, com horário de observação. Ações usam o estado atual sem herdar totais antigos. Novas waves sem dados exibem traço.
- 236 testes de navegador, contratos e SQLite, mais dois PostgreSQL 16 descartável. Source sintética 24 com 10 mil waves: mediana de 51,601 ms para gravação idêntica, digest do corpo anterior de 32 bytes mais os offsets. Não comprova ganho na VM. Contêiner removido.

## Histórico — falhas após página parcial (20/12/2026)

- e130cbfc local. Seis reproduções no Chromium: falha após página parcial mantinha a sondagem antiga. Agora preserva a página, sem retry por corrupção ou timeout SQL e com uma única espera por falha transitória. API distingue publicação inválida de troca de leitor durante a leitura.
- 52 testes Chromium/SQLite e um cenário PostgreSQL 16 com troca de versão e desativação concorrente passaram. Sem nova consulta, temporizador ou mudança nas ativações. Banco descartável removido. Não mede carga real da source 24.

## Publicações — fila saturada e recuperação (20/12/2026)

- 8d2b7fce local. Duas falhas reproduzidas no Chromium: quatro leituras ocupadas retinham avisos sem consulta e o descarte de publicações acima de 256 chaves não sinalizava os modais.
- 303 testes de navegador e contratos passaram. Cinco famílias de avisos entregaram somente a versão mais alta sem iniciar a quinta leitura; 514 chaves em uma rajada geraram um RESYNC por modal testado. Sem novas vagas ou temporizadores. Eventos simulados, não uma medição da VM.

## Relatórios — transporte autenticado (20/12/2026)

- de906a9c local: um cenário integrado passou (126,96 s). PostgreSQL 16 descartável, NOTIFY transacional, API autenticada VIEWER, EventSource do Chromium e coordenador de produção. Três avisos confirmados (wave-report, source-completion, source-throughput), nenhum dos três revertidos, foco e detalhe aberto preservados, zero releituras dos relatórios.
- Evidência de transporte e apresentação com dados iniciais sintéticos e rotas de teste habilitadas. Não valida geração de relatórios, elegibilidade de promoção ou carga na VM. Banco descartável removido.

## Relatórios — avisos durante consultas (20/12/2026)

- 42a4ea34 local. Três reproduções em Chromium: avisos perdidos ao abrir relatório da wave e da source, e evento source-throughput ignorado pelo roteador. Encaminhamento e comparação de avisos por leitura, sem nova consulta nem temporizador.
- 28 cenários de navegador (relatórios, roteador e reconexão) e 216 contratos passaram. Inclui avisos fora de ordem durante atualização do gráfico. Transporte simulado; falta validar na VM.

## Custos — rotação da fila e publicações durante leitura (20/12/2026)

- 56ac849f local: COST_PENDING antes recebia dois turnos seguidos mesmo com resumo pronto. Agora cede a posição compartilhada na mesma gravação, mantendo a vez reservada e a versão solicitada. Nove testes SQLite/PostgreSQL 16 descartável passaram, incluindo relógio congelado, retrocesso e planos indexados da seleção financeira com 10 mil pedidos e 10 mil publicações.
- f32dfd02 local: avisos de versão e reconexão durante leitura financeira eram perdidos. Mantém no máximo um de cada por pedido, compara com a resposta e preserva a atualização manual. 238 testes de navegador/contratos e dois de notas passaram. Não mede carga da VM nem prova entrega SSE em produção.

## Timeline — confirmação de checkpoints por versão (20/12/2026)

- ab8e3961 local. Antes, um turno antigo podia remover o pedido mais recente (reproduzido em SQLite) ou mudar sua posição. Quatro preparadores e quatro replays compartilham a condição de versão da fila, sem SQL adicional.
- Seis testes de concorrência e publicação em SQLite e PostgreSQL 16 descartável e cinco de retomada e isolamento em SQLite passaram. Avanço simulado nos testes de substituição, com gravação concorrente real em PostgreSQL. Sem ativação em produção.

## Revalidar contexto antes do envio (20/12/2026)

- d3465136 local: leitores assíncronos de RaijinPanelReads.create verificam identidade e visibilidade após admissão e em cada retry WAITING. Sem temporizador ou consulta adicional; não cancela SQL já enviado.
- Quatro reproduções em Chromium enviavam uma chamada obsoleta cada; agora nenhuma, e a reabertura funciona. 363 testes de leitores e contratos passaram, mais 17 da Queue/preparação/projeções e um de recuperação da publicação em PostgreSQL 16 descartável. Não mede carga da VM.

## Matriz de contextos HTTP (20/12/2026)

- f80ab4ad local: 144 combinações de método e rota em 32 grupos em docs/ui-async-read-matrix.md. Dois testes passaram, incluindo cobertura exata sem duplicação. Sem mudança de execução ou novas consultas.
- Pendente confirmar por consumidor os limites específicos, fallback, cobertura de projeção e reconexão SSE. A classificação estática não encerra a validação operacional.

## Cancelamentos SQL e prazo do cliente (20/12/2026)

- a23299a6 local. GET gerenciado autenticado, PostgreSQL 16 descartável,
  consulta sintética com timeout local de 20 ms: antes 500; depois 503
  DATABASE_READ_TIMEOUT, registro correlacionado sem SQL e vaga liberada.
  Doze testes de API e contratos e nove de Chromium passaram. Dados anteriores
  preservados, sem retry por erro por 310 s simulados e recuperação manual.
  Não muda limites ou operações de escrita. Ver matriz no inventário de painéis.

## Histórico — vínculo dos parâmetros à publicação (20/12/2026)

- a34a56e3 local. Assinatura divergente com formato válido era
  aceita como AVAILABLE. Leitura compara os campos da página sem novo SQL,
  preserva totais com STALE e impede promoção divergente. Cinco testes
  direcionados passaram e o caso PostgreSQL 16 foi ampliado e repetido:
  alteração e consolidação de status em segunda conexão durante leitura
  read-only, resposta 202 sem cálculo alternativo e nova consulta AVAILABLE
  com o status novo. Sem promoção na VM nem validação de carga real.

## Waves — concorrência, duplicatas e rollback (20/12/2026)

- 41ef7a02 local, somente testes. PostgreSQL 16 isolado, seis VIEWER, duas
  vagas de cálculo ocupadas, 12 mil waves na origem sintética 24 e mil
  na 25. test_wave_heads_skew_and_viewer_burst com RAIJIN_TEST_WAVE_WRITER=1,
  RAIJIN_TEST_WAVE_ROLLBACK=1 e RAIJIN_TEST_WAVE_ROUNDS=30: 55,604 s,
  p95 2,369 s por rodada, 15 commits, 15 duplicatas e 15 rollbacks.
  P95 da gravação com commit 2.103,698 ms e da comparação sem commit
  92,537 ms (amostra pequena). 16 versões vistas incluindo inicial;
  4/270 totais da origem 24 retornaram 202. Nenhuma mistura entre
  cabeçalho e linhas; versão final recuperada, zero conexões retidas.
- Passaram também o cenário padrão e leitura cruzando blocos durante e
  após rollback (segunda conexão read-only, lock_timeout 500 ms). Índice
  composto apenas no esquema descartável. Não é benchmark da VM nem
  comparação direta com rodadas anteriores de duas páginas por sessão.

## Waves — custo da comparação de versões (20/12/2026)

- 739e7414 local. PostgreSQL 16 descartável, source sintética 24,
  10 mil waves. Valor anterior transferido 2.396.693 → 32 bytes (SHA-256).
  Medianas de cinco leituras após aquecimento na mesma execução:
  completa 68,200 ms, digest 8,166 ms. EXPLAIN ANALYZE 0,076 e 5,833 ms:
  o plano completo não contabiliza envio nem materialização para o cliente;
  a assinatura exige processar o JSON no servidor. Republicação idêntica
  98,53 ms antes e 56,437 ms na rodada final (execuções distintas).
- O worker ainda serializa a nova lista inteira. Oito testes dirigidos
  passaram, incluindo reconstrução de índice sem nova versão, mudança
  do último item, troca concorrente e desativação da rota. Não mede VM
  nem comprova custo sob carga simultânea. Sem publicação ou implantação.

## Rotação dos reparos de painéis (20/12/2026)

- d96d62f4 local. Reproduzida espera indefinida das últimas famílias
  sob oferta contínua de tarefas ou páginas. Alternância por tenant entre
  rotas explícitas, herdadas, resumo leve e pontos de histórico. Mantidos
  limite de uma tarefa, turno de custo e pausa após varredura vazia.
  Catálogos simulados 2/3/1/4: primeira rotação ingênua leu 48 páginas
  em 60 s; versão final leu 10. Dez testes dirigidos passaram incluindo
  fila ocupada em PostgreSQL 16 e SQLite. Não mede latência de produção.

## Retomada de reparos após rollback (20/12/2026)

- cb630965 local. Antes: após rollback da origem 2, a rota explícita
  passava à origem 3. Agora rotas explícitas, herdadas e resumo leve
  retomam antes da chave pronta até haver tarefa ou publicação. Cursores
  de navegação continuam locais, a fila é persistida. Sem nova varredura
  de objetos, timer ou tabela. Nove testes dirigidos passaram incluindo
  rollback SQLite e PostgreSQL 16, paginação e alternância; não substitui
  validação de reinício completo, carga sustentada ou produção.

## Acompanhamento AWS — leituras por aba (20/12/2026)

- b1615daa local. Em projeto PostgreSQL 16 com 41 origens e dois probes da
  mesma origem, a verificação de contexto caiu de 41 para 1 por leitura.
  Duas verificações de integração e cinco testes HTTP passaram. Chromium
  VIEWER com SSE real e visibilidade simulada: 401 anônimo, dois streams
  autenticados, sem POST ou GET adicional no acompanhamento. Após alteração
  do bucket durante a pausa, ambas as linhas exibiram evidência desatualizada
  em vez de PASSED. Sem AWS ou carga sustentada. Banco descartável removido.
- 8f46c349 local. 255 testes passaram (contratos, QuickJS e Chromium).
  Eventos simulados: 30 s sem GET paralelo; após erro, um GET em 20 s
  com resposta pendente. Três leituras sem stream ocupam duas vagas;
  fechamento, remoção do controle e troca de projeto descartam respostas.
  Sem chamadas AWS, sem ensaio de carga SSE real, sem publicação.

## Timeline — revalidação da captura (20/12/2026)

- 6ae44df7 local. Na primeira abertura, um 503 identificado do leitor
  consolidado restringe a tentativa automática a published_only, sem criar
  timer ou consulta adicional. Três regressões reproduzidas: rota desativada
  durante a espera levava à consulta comum. Após a correção, 409 aguarda
  ação manual. Chromium: 66 casos passaram e seis dirigidos passaram após
  ajuste do aviso, incluindo recuperação pelo cabeçalho HTTP simulado
  para versão 43. Sem validação de carga real ou implantação.
- d005212a local. Dois casos reproduzidos antes da correção: sinal
  vencido durante a leitura e cobertura reduzida. Consulta do tipo de ativação
  junto à política antes e depois, sem cache de membros ou novo polling.
  34 testes passaram, incluindo VIEWER em PostgreSQL 16, resposta fixa,
  alteração de escopo em outra conexão: 503 sem versão ou waves, retorno
  a 200 após restabelecimento da cobertura. Sem promoção ou implantação.

## Source — medição local e início coordenado (20/12/2026)

- bf78b44f local. A lista oculta não mantém uma espera por visibilidade
  durante a seleção inicial da URL. Histórico instalado antes da carga,
  iniciado junto com as waves. Chromium, página completa com cabeçalhos
  atrasados: uma leitura de histórico e outra de cabeçalhos. Oito cenários
  de coordenação e 241 testes de contrato, navegação, memória e notas.
- Captura opcional por source na aba (docs/ui-async-inventory.md), sem
  tráfego adicional, até 200 amostras; sem identificação nos resultados
  ou alteração da anonimização do bundle. Medição da source 24 na VM
  ainda pendente de versão implantada e acesso pela VDI.

## Waves — calibração sem releitura por tier (20/12/2026)

- 613472f1 local. Listagem legada reúne progresso, datas e amostras
  em uma consulta de objetos. PostgreSQL 16 sintético com dois tiers:
  contagens iguais à referência, inclusive com pedidos incompletos.
  O produtor persistido reutiliza datas de 101 waves e 20 mil fatos:
  uma leitura de metadados por source e duas consultas de datas por IDs.
- 15 testes operacionais, um de paridade e sete de PostgreSQL/paginação
  passaram. Sem mudança de ativação ou cálculo de previsão do planejador.
  Banco descartável removido. Ainda falta medir latência e cobertura reais
  da source 24; menor número de consultas não prova redução de tempo.

## Recuperação de resumo administrativo (20/12/2026)

- e51118ff local. Reproduzido 503 com resumo e job ausentes, rota habilitada
  e Root saudável. Leitor e reparo limitado do Root usam a mesma lista
  global: 202 sem gravação na leitura, uma tarefa persistida e republicação.
  Sem promoção, novo timer, autorização adicional ou eventos SSE públicos.
- 11 cenários de recuperação em SQLite/PostgreSQL 16, um de falha e sinal
  vencido e quatro de acesso/isolamento passaram. Cobertura parcial, rota
  desligada e jobs com erro não são reparados por essa via. Banco descartável
  removido. Sem medição na VM.

## Navegação e coordenação da aba (20/12/2026)

- 6dfcf92e local. Ao navegar, leitores coordenados com predicado de
  visibilidade suspendem esperas, tentativas 202 e requisições ocultas.
  Preserva resultado anterior e consultas ainda visíveis. Histórico de
  pipelines não inicia consulta direta fora de Migrações.
  355 testes dos leitores/contrato, 61 de histórico/saúde/manutenção
  e 6 de Queue na página completa aprovados. Resposta tardia simulada
  após sair e voltar descartada. Não cancela SQL já iniciado no servidor
  nem mede o efeito na VM.

## Histórico AWS — contenção e autenticação (20/12/2026)

- 2a39168b local. Chromium VIEWER e PostgreSQL 16 descartável: páginas de
  100 e 2 registros, execução de outro projeto rejeitada, anônimo 401.
  Com ambas as vagas de agregação ocupadas, seis GETs diretos concorrentes
  na mesma sessão responderam 200 em 83–124 ms (uma rodada local).
  Seis SELECTs da tabela histórica: só os dois detalhes leram report_json
  (marcador sintético de 256 KiB). Não mede carga sustentada ou produção.

## Histórico de permissões AWS (20/12/2026)

- a027015f local. Página e execução persistida usam a coordenação da aba,
  sem novo bloqueio no banco. Fechar e trocar projeto cancelam a espera;
  atualização automática tardia não substitui a escolha manual.
  237 testes passaram, incluindo Chromium com transporte simulado.
  Sem probes AWS, carga real ou publicação.

## Resumo executivo — SSE autenticado (20/12/2026)

- ddcefd1 local. PostgreSQL 16 descartável, Chromium e sessão VIEWER:
  acesso anônimo recusado, notificação do projeto promovido e atualização
  do resumo aberto; alteração feita com aba oculta recuperada ao voltar.
  Cenário integrado com histórico, reconexão e revogação aprovado (123 s).
  Não altera gates, timers ou consultas. Sem validação de carga na VM.

## Resumo executivo — reconexão e espera (20/12/2026)

- aaabd4c local. Uma leitura por vez e um único temporizador do modal.
  Publicação do projeto e reconexão compartilham a próxima leitura; mínimo
  de 5 s entre inícios por aviso, 30 s após falha. Avisos após 2/5 minutos
  contínuos em preparação e remoção de bloqueios mesmo na mesma versão.
- 249 testes de interface/contrato e seis de roteamento. Chromium com relógio
  controlado: 12 avisos durante uma leitura lenta geraram uma releitura;
  oito reconexões agrupadas, pausa em atualização e aba oculta. Transporte
  simulado, sem prova de latência na VM ou mudança na promoção do produtor.

## Gráfico final — memória do cálculo alternativo (20/12/2026)

- e1d66f2 local. Dois cursores PostgreSQL com lotes de 512, última tentativa
  positiva concluída por item, contadores por faixa e finais sobrepostos
  para o pico de workers. 1.008 intervalos e 1.100 medições: resposta igual
  à via não gerenciada em 180 faixas. 16 comparações com produtor persistido,
  três testes de integração/contrato e um de memória aprovados.
- tracemalloc no cálculo Python, 24 faixas e sobreposição dois: pico de
  21.506 bytes com mil intervalos e mil medições, 16.493 bytes com 30 mil
  de cada. Não mede driver, ordenação no banco ou latência da VM. Ainda há
  varredura do histórico no banco e dependência HTTP no fallback. PostgreSQL
  descartável removido; sem mudança nas ativações.

## Resultado final da source (20/12/2026)

- 6803e94 local. Relatório, gráfico e partes de texto usam a coordenação
  da aba. Relatório e série admitem cálculos legados nas mesmas duas vagas
  PostgreSQL; elegibilidade em uma consulta em vez de quatro.
- 228 testes de interface e inventário de rotas, cinco de banco e contratos
  operacionais. Sob contenção real em PostgreSQL 16, ambas as leituras
  gerenciadas aguardaram sem ler objetos ou segmentos e retomaram depois.
  PostgreSQL descartável removido. Sem medição na VM; os cálculos legados
  ainda dependem da requisição HTTP.

## Histórico — página e evidências de validação (20/12/2026)

- f3622f6 local. Montagem antes da troca de página, restauração do cursor
  confirmado em erro, validação das contagens e foco pela execução. Uma
  consulta de validação por lote de até 20 IDs, sem nova coordenação.
- SQLite e PostgreSQL 16: 20 execuções com uma consulta de validação,
  verificados vínculo e aceite. Cinco cenários aprovados após corrigir IDs
  sintéticos duplicados. Chromium: 174 aprovados na rodada geral, três
  expectativas de mensagem corrigidas e 12 direcionados aprovados incluindo
  esses três. Contratos de frontend: 216 aprovados. Sem implantação.

## Histórico — publicação concorrente (20/12/2026)

- 7ff51d6 local. A rota operacional gerenciada devolve 202 sem agregar nem
  reservar vaga quando a publicação avançou entre consultas. A confirmação
  adicional de versão só ocorre ao observar revisão à frente do controle.
  Metadados malformados e versão futura sem confirmação permanecem erros.
- PostgreSQL 16: leitor READ ONLY e outro escritor, avanço do cabeçalho e dos
  pontos, retomada, cliente legado e versão futura inválida; regressão de
  corrida na página de waves aprovada. Outros 40 testes de histórico em
  Chromium e SQLite aprovados. Banco descartável removido. Sem ativação na VM.

## Espera gerenciada de custos e alertas (20/12/2026)

- a685d1c local. Resumo de segurança e custo de wave usam a política central
  de preparação. Custo ausente só retorna 202 com tarefa correspondente sem
  falhas e consolidador saudável. A leitura não cria jobs nem ocupa vaga de
  cálculo legado enquanto aguarda. Clientes não gerenciados mantêm o contrato.
- 21 testes direcionados de API e bancos (SQLite e PostgreSQL 16), incluindo
  ausência, outra wave, COST_PENDING e falha; 48 de navegador para estimativas,
  sessões e alertas. Testes distintos, não uma prova conjunta na VM.
  PostgreSQL descartável removido. Sem promoção automática ou implantação.

## Fila global — redução de consultas no caminho LEGACY (20/12/2026)

- bc0716e local. Tempos de restore junto dos totais por wave, eventos restritos
  às transições, espera e reservas junto da prioridade, paradas derivadas
  das cópias ativas. Sem novos jobs, locks, timers ou alteração na admissão.
- PostgreSQL 16: 11 waves, uma consulta de tempos combinada com totais;
  mantidos escopos distintos por wave e prioridade. SQLite: 25 aprovados,
  dois ignorados. Cenário PostgreSQL aprovado após distinguir os dois escopos.
- Ainda medir p95 com bundle após implantação autorizada; o número de consultas
  não comprova ganho de latência. Promoção e implantação não realizadas.

## Leituras globais — avisos e referência de produção (20/12/2026)

- 4d3bc00 local. Últimos 10 min do bundle 20261219T144506Z-8d7c618d195a:
  operações 54 HTTP 200, p95 9.324,63 ms; transfer-queue 75 HTTP 200,
  p95 6.072,22 ms. Escopos globais LEGACY, sem 202, 304 ou erros.
  Não há evidência de qual evento disparou cada requisição.
- Chromium: cinco avisos de domínio geraram duas leituras por painel e
  reconexão imediata gerou a terceira. Janela de 30 s não adia publicação,
  reconexão nem leitura manual. Regressão inicial 352 testes; 75 cenários
  direcionados após ajuste da invalidação. Sete testes do comparador.
- Pendente: repetir com ZIP posterior em condições equivalentes conforme
  docs/ui-async-inventory.md. Não houve publicação, ativação ou implantação.

## Histórico da prévia dinâmica e diagnóstico (20/12/2026)

- c1319a8 local. Em PostgreSQL 16 descartável, 30.001 amostras sintéticas,
  seis rodadas alternadas após aquecimento: mediana de 202,12 ms no cálculo
  anterior e 38,18 ms agrupado (cinco linhas). P75 e plano iguais no cenário
  testado. Não mede transferência, tempo total do modal ou carga na VM.
- Inventário por cursor (5.000); fallback de segmentos por cursor (1.000),
  preservando última tentativa positiva e união das janelas. Três testes
  PostgreSQL de prévia passaram, incluindo mais de mil segmentos. Diagnóstico
  sem IDs em reader_paths para waves, histórico e estimativas. Seis testes de
  diagnóstico, rotas e ETag passaram. Sem mudança de política do despachante.
- Próxima validação: comparar bundles com períodos equivalentes e contexto
  isolado. A agregação ainda lê histórico no banco; verificar custo de
  ordenação e I/O antes de considerar promoção. Não implantado.

## Estimativas e confirmação de ondas (20/12/2026)

- 505c569 local. Automática e dinâmica compartilham a admissão por source;
  no formulário, somente GET idêntico ainda em andamento é compartilhado.
  Resultado anterior marcado com hora, apenas no mesmo contexto. Salvar
  pipeline dinâmico mantém o acompanhamento mesmo após ocultar o formulário.
- PostgreSQL descartável e inventário de rotas passaram: uma consulta de
  objetos na estimativa automática, 202 com vaga ocupada, planejamento em
  transação somente leitura. Passaram os cenários de rascunho e confirmação
  e, após atualizar o contrato de reset, 237 testes de contratos e modais.
- Ainda falta medir na VM e avaliar o custo do histórico da estimativa
  dinâmica. Sem promoção ou ativação de rotas em produção.

## Auditoria e recuperação (20/12/2026)

- 135911e local. Três prévias gerenciadas com 202 sem vaga. Cancelamento por
  contexto, confirmação separada, sem repetir POST. A avaliação compara as duas
  direções do vínculo em SQL, sem listas de objetos ou IDs no aplicativo. Até
  100 impedimentos individuais de itens não atribuídos e aviso de excedente.
- 227 testes de frontend/Chromium; 74 de admissão e inventário iniciados antes
  da refatoração SQL. Testes adicionais: três cenários HTTP autenticados,
  PostgreSQL com 2.000 itens (divergências, indisponibilidade, restore anterior,
  bytes e ausência de entidades carregadas), posição FIFO em SQLite e PostgreSQL.
  Banco descartável encerrado. Sem teste de carga da VM.
- Limites: a prévia ainda percorre waves e tarefas e a confirmação materializa
  os itens para criar a execução sucessora. Continuam pendentes os demais
  consumidores legados, comparação em produção e autorização para promoção.

## Início de pipeline e leitura com publicação concorrente (20/12/2026)

- f4f8c9b local. Acompanhamento da primeira wave por source e execução via
  fetchLong, somente com a tela visível. Sem consultar objetos, sem reexecutar
  criação. Índice ausente significa confirmação indisponível. Dois testes de
  banco (SQLite e PostgreSQL), quatro cenários Chromium e 235 testes de contratos,
  inventário e configuração passaram.
- PostgreSQL 16 descartável: test_wave_heads_skew_and_viewer_burst com
  RAIJIN_TEST_WAVE_WRITER=1 e RAIJIN_TEST_WAVE_ROUNDS=60. Seis leitores e
  duas vagas de cálculo ocupadas, 44 publicações, 44 versões distintas vistas,
  4 esperas em 360 leituras de totais da source em escrita. 73,59 s nas 60
  rodadas, p95 1,465 s/rodada. Nenhuma página misturou versões; após parar o
  escritor, leitores da source viram a publicação final. Sem conexões retidas.
  Não substitui medição prolongada da VM e do histórico sob carga real.

## Visibilidade e carga repetida (20/12/2026)

- ca1115f local. Chromium reproduziu quatro chamadas em vez de duas com a aba
  oculta. Agora a espera por vaga e o retry aguardam visibilidade mesmo sem
  predicado do painel. Limite de duas leituras por aba e cancelamento preservados.
  348 testes de navegador e contratos passaram.
- PostgreSQL 16 descartável: `RAIJIN_TEST_WAVE_ROUNDS=20` em
  `test_wave_heads_skew_and_viewer_burst`, seis sessões, dois slots ocupados.
  480 GET publicados (200), 120 sem vaga (202), 21,656 s nas 20 rodadas,
  p95 de 1,354 s por rodada, nenhuma conexão retida no pool.
  Carga sintética curta com índice opcional; não representa produção.
- Pendente: tráfego prolongado com escrita concorrente, comparação na VM da
  source 24 e histórico, cobertura dos consumidores legados e autorização
  antes de publicar ou ativar.

## Ondas — leitura durante publicação (20/12/2026)

- fb778bf local. Só uma mudança de publicação confirmada permite nova tentativa
  (202 coordenado, 409 direto). Índice inválido estável continua retornando 503.
  Sem consulta adicional em leituras bem-sucedidas.
- Sete testes de leitura e concorrência e 250 de interface e contratos passaram.
  No Chromium, a aba oculta preservou 30% e, após uma retomada, mostrou 80%.
  PostgreSQL sintético; não é uma medição em produção.

## Ondas — distribuição desigual e sessões simultâneas (20/12/2026)

- 4d97b9b local. PostgreSQL sintético, 12 mil waves anteriores de outra
  source e mil da selecionada. Sem índice composto, antes descartou 12 mil
  linhas (338 acessos a blocos); agora lê as mil da source (27 acessos).
  Com o índice opcional já preparado: 101 linhas e seis acessos. Não há
  criação automática de índice; sem ele o custo ainda cresce com a source.
- Quatro testes passaram. Seis sessões VIEWER, 30 GETs em 1,208 s:
  24 respostas 200 de páginas e seis 202 de cálculos sem vaga. Não é carga
  sustentada. Próximo: verificar concorrência com publicações sucessivas
  para não tratar uma troca de versão durante a leitura como corrupção.

## Ondas — extração de blocos contíguos (20/12/2026)

- 196c54f local. PostgreSQL descartável, 10 mil waves, JSON 2.504.990 B
  (348.107 B comprimido). Mediana de cinco leituras após aquecimento:
  página cruzando blocos 78,614 → 42,729 ms; três → dois comandos;
  EXPLAIN BUFFERS: 97 → 50 acessos compartilhados, não leituras físicas.
  Primeira página 10,259 → 7,333 ms, última alinhada 24,829 → 36,596 ms.
  Leitura completa 122,355 → 104,620 ms; há variação entre execuções.
- Substituição dos 100 registros do índice: mediana 10,052 ms sem commit,
  25.431 B de tuplas vivas, excluindo índices, WAL e versões antigas.
  Dois testes PostgreSQL e quatro locais passaram. Não extrapolar para a VM.
  Próximo: medir o plano dos cabeçalhos com distribuição desigual entre
  sources e verificar limites de consultas com usuários simultâneos.

## Ondas — leitura parcial de totais (20/12/2026)

- a231de8 local. Índice de posições na mesma transação do resumo; até
  dois trechos por página indexada. Validação de versão, geração, data,
  ordem e conteúdo. GET não grava nem consolida. Resumos legados são
  indexados na próxima publicação elegível, inclusive sem troca de versão.
- Sete testes passaram, incluindo PostgreSQL com 2 mil ondas por source,
  cinco leituras de trechos para quatro páginas, SSE e rollback. Não prova
  redução de I/O no banco. Próximo: medir extração PostgreSQL e escrita
  do índice, inclusive com JSON comprimido e cursores no fim da lista.

## Ondas — consolidação em lotes (20/12/2026)

- 26c7466 local. Lotes de até 100 waves para células e datas, com
  reutilização transacional na calibração. PostgreSQL sintético, 101 waves
  e 20 mil fatos: 808 datas por 2 comandos em 30,15 ms contra 808 comandos
  individuais em 1.674,75 ms; datas idênticas, 100 amostras válidas.
  EXPLAIN confirmou oito buscas indexadas por wave. Não mede produção.
- Um teste PostgreSQL, um de previsão e 19 de navegação/arquivo passaram;
  19 casos ignorados na execução sem PostgreSQL. O snapshot de totais
  ainda é decodificado inteiro. Avaliar leitura limitada com identidade
  de publicação e memória limitada sem duplicar a consolidação.

## Ondas — navegação limitada em Migrações (20/12/2026)

- bb13d4d local. Páginas de 100 ondas, uma linha adicional para detectar
  continuação, trilha de até 20 cursores e retorno ao início. Navegação
  não atualiza histórico. Ação coletiva continua abrangendo toda a source.
- 250 testes de interface/contratos e um PostgreSQL passaram. 4 mil waves
  sintéticas em duas sources: JSON de metadados de uma source (json.dumps)
  262.896 bytes completo e 13.332 bytes com 101 itens. Não mede rede real.
  Próximo: avaliar plano de acesso por (source_id,id) e custo do snapshot
  de totais, que ainda é decodificado inteiro no servidor.

## Waves — impedir recálculo após desativação (20/12/2026)

- f08a413 local. Após indicação de publicação, totais usam published_only
  inclusive em retomadas. Desativação devolve 409 específico e mantém a
  lista de metadados. 229 testes de navegador/contratos e um PostgreSQL passaram.
- Uma execução local sintética (ID 24, uma wave, 20 mil objetos): legado
  109,63 ms/4 consultas a objects; publicação 83,39 ms/0; desativação
  10,05 ms/0; base incompleta 23,18 ms/0; histórico operacional 87,58 ms/0.
  Medido apenas o leitor com cópia congelada do resultado legado, sem
  certificar o produtor, a source real ou latência sustentada. Próximo:
  avaliar custo e paginação dos cabeçalhos quando há muitas waves.

## PostgreSQL — detalhes de relatório sob contenção (20/12/2026)

- b56b2d8 local. Quatro cenários autenticados VIEWER passaram com
  publicações de teste. Histórico e trechos retornaram 200 com as duas
  vagas ocupadas; falhas, arquivo e motivos retornaram 202 sem cache,
  depois 200 com os mesmos itens e liberação da vaga.
- Repetido o caso de motivos no Chromium com transporte interceptado
  para ASGI autenticado: um clique, página preservada, mesmo cursor,
  duas chamadas (202 e 200). Não valida a rede da VM nem carga contínua.
  Próximo: medir custo e cobertura do histórico de bordo e das waves
  para source grande, sem habilitar rotas em produção.

## Migrações — paginação do relatório (20/12/2026)

- 7825a92 local. Histórico, diagnóstico e texto compartilham os avisos
  de 2/5 min. Falhas, motivos e arquivo aguardam visibilidade antes
  de iniciar leituras. Cancelar restaura a indicação anterior; retornar
  à página inicial limpa detalhes de outra página. Sem nova consulta SQL.
- 311 testes locais passaram e 50 da paginação foram revalidados após
  os últimos ajustes. Próximo: validar as rotas de detalhes com sessão
  autenticada e contenção no PostgreSQL descartável. Sem implantação.

## Migrações — relatório e amostra (20/12/2026)

- c430314 local. Modal imediato; amostra legada em segundo plano com
  limite 20, sem requisitar inventário se houver amostra incorporada.
  Validação de identidade e preservação da versão aberta em erro. A leitura
  preservada de arquivo precede a admissão de cálculo legado.
- 240 testes Chromium/contratos/inventário e três de admissão passaram,
  incluindo contenção real PostgreSQL e caminhos simulados. 59 rotas
  declaram managed_read. Sem prova de carga em produção ou cancelamento SQL.
  Revisar páginas auxiliares, inclusive histórico e trechos de texto.

## Queue — detalhes de restore (20/12/2026)

- 0f8f0df: modal imediato e leitores independentes da fila global e do
  relatório por wave. Admissão PostgreSQL opt-in somente para cálculo
  legado; relatório publicado não ocupa vaga de cálculo. 58 rotas com
  managed_read. Sem ampliação de concorrência nem polling próprio.
- Seis casos Chromium da Queue passaram; repetição do detalhe verificou
  ordem inversa, polling único, troca de wave e Escape. Contratos e
  admissão: 272 passaram, 16 ignorados sem PostgreSQL. Corrigido marcador
  de extração obsoleto da suíte Node (4 passaram na repetição). Dois
  casos direcionados com PostgreSQL configurado passaram, incluindo
  contenção de vagas reais. Não comprova cancelamento do SQL em andamento.

## Queue — recuperação autenticada e valores desconhecidos (20/12/2026)

- a4311de: Chromium com renderizador e coordenador reais em página de teste,
  sessão VIEWER, PostgreSQL 16 e SSE. Primeiro HTTP 503 injetado na rota da
  fila, retomada automática 200 e quatro waves preservadas. Uma leitura
  inicial do monitor; após NOTIFY, +1 sem nova leitura da fila pelo navegador.
  Leituras internas do consolidador não são pedidos do navegador.
- Catálogo: reproduzido timeout do teste ao avançar 1 ms entre prazo e
  agendamento. Agora exige 4.999 ms no retry HTTP e 5.000 ms no WAITING
  simulado. Sete testes passaram. Sem alteração dos prazos em produção.
- 1b6ccbc: contagens e volumes ausentes não geram zero ou percentual.
  284 verificações passaram e o cenário autenticado foi repetido com
  sucesso em 91,76 s. Não mede a carga da VM nem a página completa em rede.

## Queue — primeira abertura independente (20/12/2026)

- 813003b local. Monitor global iniciado na Queue visível pelo mesmo
  coordenador (duas vagas por aba). Nenhum polling adicional. Antes de
  chegar a primeira fila, só a tabela e a indicação de espera/falha são
  desenhadas, sem métricas fictícias, detalhes de workers ou drenagem.
- Chromium com página completa e respostas controladas: antes, timeout
  esperando #118; depois, cinco casos passaram. Uma leitura do monitor
  sem project_id na abertura com fila atrasada. A tabela sobreviveu a erro
  da fila. Outras 283 verificações de apresentação, escopo, contratos e
  inventário passaram. Não mede carga na VM nem substitui o teste SSE real.
- Próximo: validar a recuperação após erro da primeira fila no percurso
  autenticado e investigar a intermitência do catálogo OCI.

## Queue — recuperação independente na reconexão (20/12/2026)

- Integração local 492a167 com main 52cf632. Preservados o monitor
  independente e o painel lateral de 420 px. b82c75a: no resync global
  da Queue, o monitor já exibido recupera contagens mesmo se a leitura
  da lane ficar pendente. Usa a coordenação existente, sem timer novo.
- Página completa, SSE simulado: o caso com lane pendente excedeu 10 s
  antes da correção. Depois passaram os três casos (+3, até duas leituras
  sem project_id), 49 testes de publicação/reconexão e 219 contratos,
  inventário e notas. Monitor: 45 aprovados, incluindo SSE autenticado
  em Chromium com PostgreSQL 16 e renderizador real em página de teste.
- Suíte ampla iniciada antes do ajuste: 169 passaram e o catálogo OCI
  HTTP 503 excedeu 10 s esperando aviso. Ambos os casos de recuperação
  do catálogo passaram isolados. Intermitência não explicada. Sem
  implantação, sem prova de carga sustentada ou da primeira exibição
  quando a lane nunca respondeu.

## Timeline — leitura conjunta de referências (20/12/2026)

- Local `f2056f4`: snapshot de 11 para 8 comandos SQL. Identidades,
  diretórios, marcador de escrita e duas sondagens de pendências no
  mesmo SELECT. Sem cache entre verificações ou mudança de concorrência.
- PostgreSQL 16: 138 testes de épocas, cobertura e agendamento passaram;
  cenário multi-wave passou em 331,28 s. Contra ae4935f, referências
  iniciais 6.328 → 5.845 (14,199 → 14,875 s); reconstrução 6.155 → 5.690
  (18,414 → 13,053 s). Totais 8.491 → 8.006 e 8.072 → 7.606. Suítes em
  paralelo; tempos não demonstram aceleração consistente.
- 24 leituras diretas mantiveram 696 comandos (máx. 462 ms); 14 escritas
  até 49 ms e 172 ciclos de recuperação. Próximo: medir custo dos catálogos
  em condições comparáveis, sem dispensar verificação de alterações de DDL.

## Timeline — consolidação de sessão (20/12/2026)

- Local `ae4935f`: renovação ativa com horários progressivos, sem outra
  diferença, pode acompanhar progresso na fase CAPACITY antes de ler a lane.
  Após o avanço do Root, a publicação anterior permanece imutável e retorna
  503 STALE. A tela mantém os dados do mesmo contexto com aviso. Sem novas
  consultas, temporizadores ou fallback para cálculo na leitura.
- 124 testes de montagem/worker, 33 de leitura/publicação/sessão e 204 de
  Chromium passaram. PostgreSQL 16, duas sources e três waves: 1 cenário
  passou em 380,87 s após corrigir o relógio futuro da comparação simulada.
  24 leituras diretas, 696 comandos, máximo 371 ms. 14 escritas até 43 ms,
  recuperação em 173 ciclos e reconstrução equivalente. Referências:
  6.328/8.491 comandos iniciais e 6.155/8.072 na reconstrução.
- Ainda sem promoção automática. Investigar repetição de consultas de
  catálogo por unidade, mantendo os limites e a validação entre transações.

## Timeline — renovação de sessão (20/12/2026)

- Local `a3b5ef9`. Apenas a leitura de uma publicação existente exclui
  `console_sessions` das duas verificações de pendências, por faixas da
  chave primária. Não consome a captura, não ignora usuários, não altera
  autorização, ativação, promoção ou a exigência de versão exata do Root.
- 32 testes direcionados passaram. PostgreSQL 16 com middleware real,
  sessão renovada e objeto de resposta fixo: 200 com 10.001 mudanças de
  sessão pendentes, 503 ao entrar uma mudança da fila, 401 após revogação.
  Testes adicionais cobrem ambas as caixas de entrada e mudança durante
  a leitura. Não mede continuidade após o avanço de versão do Root.
- Próximo: medir a invalidação após consolidação de sessões, sem tratar
  alterações simultâneas de domínio como equivalentes ou perder a versão.

## Timeline e inventário HTTP (20/12/2026)

- `2576086`: PostgreSQL 16 descartável com RAIJIN_TEST_FLIGHT_PRESSURE=1,
  multi-wave, passou em 519 s. Anônimo e revogado: 401; consolidador com
  heartbeat vencido: 503. Oito leituras simultâneas VIEWER via ASGI com
  lock do produtor ocupado: mesma versão e conteúdo. Sessão consolidada
  antes da montagem, relógio fixo no primeiro minuto. Não prova disponibilidade
  durante renovação da sessão: mudanças de sessão pendentes ainda podem
  bloquear a leitura. Não foi usado servidor de rede nessa medição.
- Leitura direta sem HTTP: 24 leituras (696 comandos, máximo 339 ms).
  Com lock do produtor ocupado e oito leitores: 1.293 em 60,15 s, mediana
  354 ms, p95 532 ms, máximo 705 ms. Depois, 14 gravações (máx. 193 ms),
  172 ciclos compartilhados e reconstrução MATCH. Referências ainda
  concentraram 6.155 dos 8.074 comandos da reconstrução. Sem extrapolação
  para a VM. Investigar invalidações por sessão sem afrouxar as verificações.
- `c9b9592`: códigos limitados para falha da timeline, sem propagar mensagens
  internas. 27 testes direcionados de leitura, publicação e notas passaram.

- `6ed8b92`: contrato de 143 pares método/rota, 57 com parâmetro de
  leitura gerenciada. Um teste de inventário passou. Não comprova uso
  efetivo por cada painel, nem autorização do usuário para a rota.
- `24ec74d`: teste Chromium reproduziu uma terceira consulta desnecessária
  quando a segunda já devolvia a versão anunciada. Agora são duas.
  62 testes passaram, incluindo rajadas, versões misturadas, alterações
  da fila, reconexão e troca de contexto.
- `0d515d0`: após uma interrupção no cenário de três waves durante
  PANEL_PENDING, reproduzida a perda do crédito de um checkpoint anterior
  em ciclos compatíveis. Mantida uma única readmissão, sem renovar o
  limite de 128 etapas. 96 testes de worker passaram.

## Timeline — consultas de identidade (20/12/2026)

- Local `f20b717`. PostgreSQL 16 descartável: 12 → 10 comandos na
  verificação de identidade do gatilho e das funções, sem cache e sem
  alterar os bloqueios. 20 testes passaram, incluindo comparação com o
  formato anterior, desativação, substituição concorrente e recibo vencido.
- Não mede o ganho total da fase. Pendente repetir o cenário de três
  waves com carga sustentada e verificar a integração autenticada.

## Timeline — recuperação com três waves (20/12/2026)

- Locais `3e0b51e`, `988a003` e `740b10e`. Entrada opcional no Kei único;
  catálogo e recibo reutilizados apenas no turno validado. Uma nova admissão
  compartilhada após cancelamento SQL consome o limite da janela existente.
- 131 testes direcionados passaram. PostgreSQL 16 descartável, cenário
  multi-wave de test_console_flight_scope_real_postgres.py: 1 passou em
  566 s. Duas fontes, três waves, 24 leituras (máximo 371 ms, 29 comandos
  por leitura, sem tabelas operacionais). 14 reservas/conclusões simuladas,
  escrita máxima 54,5 ms, readmissão em 176 ciclos compartilhados.
- Montagem privada: 112 etapas, 37,962 s, 8.403 comandos. Reconstrução:
  106 etapas, 27,373 s, 8.176 comandos, MATCH com o legado; mudança
  posterior bloqueou promoção. Tempos de processamento privado, não totais
  ou comparativo antes/depois. Referências: 6.257 comandos na reconstrução.
- Próximo: reduzir custo das referências e testar carga sustentada.
  Sem habilitação pública, implantação ou validação de produção.

## Timeline — inspeção conjunta da fila e das waves

- Local `7b18e25`: a inspeção das oito tabelas usa 14 comandos no PostgreSQL
  contra 26 na inspeção em três grupos, ambos com metadados em lote.
  A gravação não reinspeciona projeções de waves em lotes sem sources ou
  waves. Exclusões continuam sincronizadas. Sem cache entre ciclos.
- Seis testes de catálogo (SQLite e PostgreSQL 16) e 133 testes de worker,
  fila e escopo passaram. Não representa a duração total em produção.

## Timeline — limite de tempo no ciclo compartilhado

- Local `4819382`. Uma execução com três waves registrou 2,77 s de entrada
  e estado INCOMPATIBLE para orçamento de 2 s. O diagnóstico não prova
  que a causa foi o prazo. A página de captura tratava esse caso como
  incompatibilidade. No handoff da timeline, agora propaga o erro e reverte
  a unidade. O worker desconta uma oportunidade e admite no máximo uma
  repetição, sem renovar o orçamento. Ciclo comum inalterado.
- 92 testes de worker e teste PostgreSQL de rollback da página passaram.
  Pendente: confirmar recuperação integral com a restrição final ao handoff,
  14 gravações e comparação completa. Não houve ativação do leitor público.

## Diagnóstico do consolidador

- Local `07c48e4`: cinco códigos explícitos de indisponibilidade da captura,
  sem registrar mensagens livres nem alterar decisões de retry. 90 testes do
  worker passaram. A execução anterior parou após 13 de 14 gravações com
  `Unavailable`; o código específico daquela execução não é recuperável.

## Timeline — leituras do catálogo em lote

- Local `ca06ee3`. PostgreSQL 16: validação das duas tabelas de execução
  16 → 8 comandos, três de escopo 24 → 9. SQLite: 13 → 12 e 21 → 19.
  Comparação com inspeção individual na mesma conexão. Sem cache entre
  chamadas; excluir um índice no banco descartável invalidou a próxima leitura.
- 12 testes de migração e catálogo e 36 de escopo e waves passaram.
  A redução de 57,5% refere-se apenas aos comandos dessas duas verificações
  no PostgreSQL, não à duração do ciclo ou à carga total do banco.

## Timeline — custo das referências em PostgreSQL 16

- `8ae41896e23809c4285cdb53ecde9c18c4c0b679`: no segundo passe, a mesma
  observação valida captura, diretórios, épocas e pendências. Não se guarda
  resultado entre chamadas. A leitura do controle inclui o contador quando
  o contrato físico já foi verificado. Uma alteração por outra conexão entre
  duas leituras invalidou o recibo. Medição por fase restrita ao teste.
- Duas fontes, 14 gravações intercaladas, comparação integral MATCH. Comandos
  da montagem: 7.580 → 6.528 (referências 5.612 → 4.573); processamento privado
  16,519 → 16,570 s. Reconstrução: 7.420 → 6.360 (referências 5.514 → 4.466);
  17,903 → 13,689 s. Recuperação: 166 → 176 ciclos compartilhados. O teste
  completo passou em 374,14 e 371,03 s respectivamente. Execuções locais
  sobrepostas com outros testes; não inferir ganho de tempo na VM.
- Regressão de captura: 142 passaram e um plano exigia nomes de índices
  antigos. Corrigida a expectativa para os dois índices v2; caso aprovado
  isoladamente com 20 mil linhas alheias, sem Seq Scan ou Sort. Banco
  temporário encerrado. Publicação automática e escala continuam pendentes.

## Timeline — última leitura durante atividade contínua

- `e177a5b41ce839d9424e6f5c0cba180768946d45`: na mesma visita, avisos e falhas
  identificam a leitura anterior sem reconstruir o gráfico. Retomada automática
  de uma leitura publicada exige identificação da resposta e usa published_only,
  mesmo após falha manual. A próxima publicação durante o intervalo de espera
  usa o temporizador do coordenador. Negação de acesso ou remoção do escopo
  descarta os dados e o título. Continua uma única cópia em memória.
- 61 testes Chromium selecionados (transporte simulado, incluindo a função api
  real com respostas controladas), 216 contratos de interface. Cem avisos de
  fila não dispararam nova consulta. Sem evidência de renovação no servidor
  sob gravações ininterruptas nem de capacidade da VM.

## Timeline — reservas e conclusões entre ciclos

- `dd35f77c0b8b56531de85f743f995397a94132ac`: uma gravação entre o último
  ciclo ocioso e a retomada devolve o controle ao produtor pelo saldo da
  mesma espera. Apenas na recuperação explícita, a verificação das fontes
  pode usar a cota existente de um ciclo par se as duas entradas estiverem
  vazias. Sem nova janela de tentativas ou relaxamento da publicação.
- PostgreSQL 16: antes da doação dos ciclos, 12 e depois 14 gravações
  esgotaram a espera de cobertura sem readmissão. Depois: 14 gravações
  (sete reservas e sete conclusões, dois slots, tamanhos nominais de
  1 KiB e 128 MiB; última reserva no intervalo de retomada), máximo 44 ms
  por transação do escritor, 13,993 s somados nos ciclos de aplicação.
  168 ciclos compartilhados no total nas duas esperas, 71 avanços de
  cobertura e uma readmissão; saldo da fonte zerado. Reconstrução em
  89 etapas privadas, 16,128 s de processamento, 7.420 comandos e MATCH.
  Leitura inicial: 24 leituras, oito concorrentes, máximo 284 ms.
- 173 casos direcionados, 38 de agendamento, três de cobertura e um
  cenário integrado (372,01 s) passaram. Banco de teste encerrado.
  Gravações intercaladas entre transações, sem tráfego OCI. Ainda não
  garante publicação sob escrita ininterrupta ou na escala da VM.

## Timeline — avisos READY durante o cálculo

- `50e6b2b7fc4574b5dd8e443883f352d7c6a5140c`: na preparação privada explícita,
  avisos com pacote READY completo, idêntico e do mesmo dono não invalidam
  todos os painéis em uma página mista. Conservam registro e confirmação.
  Última janela com avanço salvo pode usar a única retomada já prevista,
  sem renovar as 128 unidades. Publicação continua recusada até confirmar
  o último aviso e verificar a correspondência com a consulta anterior.
- Antes, a execução saiu após 31 turnos compartilhados em PANEL_PENDING,
  com nove trabalhos de painel restantes. O cenário injeta avisos repetidos
  inclusive na montagem e verificação da resposta, três avanços de cópia
  com renovação de tarefa e item durante calibração e, após publicação de
  teste, três reservas e conclusões fora de ordem.
- 170 testes direcionados, dois de concorrência de captura e dois das notas
  passaram. Integração PostgreSQL 16 final: 319,43 s. Montagem em 93 unidades
  privadas (15,565 s, 7.591 comandos SQL) e 24 turnos compartilhados; três
  comparações MATCH e 24 leituras com oito leitores (máximo 356 ms, 696
  comandos, sem consulta direta às tabelas operacionais). Recuperação em 143
  turnos compartilhados, depois 82 unidades privadas (15,194 s, 7.037 comandos)
  e MATCH. Banco temporário encerrado.
  Não comprova convergência sob mudanças materiais ininterruptas. A leitura
  experimental permanece desativada por padrão; sem implantação na VM.

## Timeline — atualização coordenada após publicação

- `17f43b20a18ab226bc8c6c3076a9c4ffd75981ab`: somente após resposta identificada como publicada,
  o modal reage a publicação do mesmo escopo, reconexão e retorno à aba.
  Agrupa avisos em 500 ms e conserva uma única atualização posterior
  durante leitura. Mudanças operacionais comuns mantêm apenas o aviso.
  A opção published_only recusa com 409 uma rota desativada em vez de
  recalcular o histórico. A atualização manual continua disponível.
- 51 testes Chromium do modal (transporte simulado), 228 de API e contratos,
  quatro de SSE autenticado com PostgreSQL 16 (incluindo reconexão da
  timeline legada e revogação). Banco temporário removido. Não demonstra
  publicação automática durante escritas contínuas nem habilita a rota.

## Timeline — renovação automática de cobertura

- `75fa52622e293faffa3c50b48cafac8054eb565b`: o produtor experimental pode solicitar uma vez
  a renovação de fontes previamente cobertas e alteradas. Preserva o limite
  de membros; não inicia fontes novas nem reativa cancelamentos. Duas
  esperas limitadas a 128 ciclos compartilhados cada, sem renovar a cota
  privada. Uma rotação vazia deixa a revisão avançar se houver cobertura
  pendente: a validação só recebe revisões ímpares no lote normal.
- 166 testes locais, três direcionados de cobertura e um integrado em
  PostgreSQL 16 aprovados. Antes do ajuste de rotação o teste encerrou
  sem readmissão. Depois, ROOT_PENDING → COVERAGE_REQUESTED → READMITTED
  em 141 ciclos compartilhados. O teste parou o worker nesse ponto e
  retomou a mesma geração em outro ciclo de execução: 82 passos privados,
  14,856 s de processamento privado, 7.039 comandos e MATCH. Cenário todo:
  323,27 s. Banco temporário removido.
- Foi uma sequência finita de transferências com duas fontes. Não prova
  convergência sob escrita contínua, escala da VM nem ativação pública.

## Timeline — retomada limitada do mesmo escopo

- `0afbcda364f1c91c5b120cc8b40780a8cc3f61f5`: o produtor privado pode aguardar até 128 ciclos
  compartilhados na cadência normal após mudança material. Ao observar
  um ciclo sem alterações, tenta substituir o ponto uma única vez, sem
  renovar os 128 passos privados. Exige a mesma composição, cobertura
  válida por fonte e orçamento suficiente. Não promove o leitor.
- 161 testes locais passaram, incluindo troca automática no worker com
  respostas simuladas, pausa, mudanças persistentes e quatro escopos.
  PostgreSQL 16: teste integrado em 309,38 s, com solicitação explícita
  de cobertura após três transferências, 114 ciclos compartilhados,
  substituição via consume e rejeição da geração antiga. Nova previsão:
  82 etapas, 14,650 s de processamento privado, 7.039 comandos; MATCH.
- Ainda falta integrar a renovação da cobertura com o produtor e testar
  a sequência completa sob escrita contínua. O cenário PostgreSQL chamou
  a readmissão diretamente, após a recuperação, e não simulou escala da VM.

## Timeline — substituição de previsão em preparo

- `b4861ba3275140d605dd60ae66f15ea6f0ce264d`: antes da correção, readmitir o mesmo escopo
  devolvia IDLE_COMPANION_BUSY tanto com a previsão em cálculo quanto
  com a previsão pronta e a ociosidade pendente. A substituição agora
  confere versão, waves, fontes e gerações privadas antes de liberar
  capturas incompletas. Preserva o resultado concluído e não altera leases.
- 121 testes de timeline em SQLite/PostgreSQL 16 (384,96 s), 125 de
  leitura e worker e dois de notas de versão aprovados. A regressão usa
  composição e capacidade simuladas, capturas reais e verifica rollback
  por interrupção e rejeição de vínculo com outra fonte.
- A retomada continua explícita. Não comprova convergência sob mudanças
  ininterruptas nem habilita publicação automática ou leitura pública.

## Timeline — sinais equivalentes em ciclos consecutivos

- `8eb4f2345d19d63abd0e5849f13d139f9e70369c`: a admissão privada compara até quatro avisos READY
  com o pacote integral anterior, sem bloquear nem confirmar a captura.
  Uma linha adicional detecta excesso; cada equivalente desconta uma
  unidade da cota. Identidade duplicada entre filas, bootstrap, alteração
  relevante ou dados incompletos cedem a vez ao produtor compartilhado.
  Não muda a autorização de publicação nem a verificação final de pendências.
- 146 testes locais e cenário PostgreSQL 16 de 320,15 s aprovados.
  Doze alterações consecutivas no motivo da fila durante a montagem,
  mais três checkpoints de progresso com renovação de tarefa e reserva.
  Primeira montagem: 93 unidades, 7.012 comandos privados. Após reservas
  e conclusões em duas vagas, recuperação em 114 ciclos compartilhados e
  montagem em 82 unidades, 7.037 comandos, comparação integral MATCH.
- A rodada prova avanço com avisos equivalentes, não convergência enquanto
  reservas e conclusões materiais continuam sem pausa. A preparação de
  uma nova geração ainda é explícita, sem leitura pública automática.

## Timeline — verificações de catálogo e pendências em lote

- `f6e3b04502c9966230e5e2704df9030dbb17fb31`: quatro comandos por família obrigatória PostgreSQL
  (montagem, verificação e ponteiro), sem compartilhar dados entre leituras.
  Pendências de fonte e globais usam duas verificações de existência em um
  comando. Ajustes de timeout permanecem locais à transação. O controle
  só inclui o contador na leitura inicial após validar o esquema físico.
- Mesmo cenário de três arquivos, uma rodada por versão em PostgreSQL 16:
  7.595 → 6.923 comandos privados iniciais, 7.707 → 7.037 na reconstrução
  de 82 etapas (16,984 → 15,374 s de processamento privado). Permaneceram
  114 ciclos de recuperação e 696 comandos em 24 leituras. MATCH após
  retomada, 324,43 s no teste completo. Sem extrapolação para produção.
- Também passaram 35 testes locais, dois de catálogo e 56 do mecanismo de
  captura em PostgreSQL (dois benchmarks de escrita não executados).
  Permanecem pendentes convergência sob escrita contínua, escala e VM.

## Timeline — transferências sucessivas e históricos curtos

- `a55322144023cd5b20879a78519b3ad885fa3308`: até três históricos por etapa, respeitando a cota
  compartilhada. Página cheia não prova fim; página vazia custa uma unidade.
  A verificação de vínculos usa lotes de até 100 chaves e as inserções dos
  membros já validados compartilham uma execução por lote.
- PostgreSQL 16 descartável, 330,20 s no teste integrado. Três objetos de
  7, 13 e 20 bytes em duas vagas, conclusão fora de ordem e reutilização da
  segunda vaga; saldo 40 → 27 → 20 → 0. O leitor recusou a previsão antiga.
  Após a sequência de escritas, 114 ciclos compartilhados recuperaram as
  entradas (143 antes, com um objeto; cenários diferentes). Montagem da
  versão 263: 82 etapas, 16 ciclos compartilhados, 7.707 comandos privados,
  16,984 s de processamento privado e comparação integral MATCH. Na primeira
  geração foram 24 leituras com oito leitores, 696 comandos e máximo 313 ms.
  Seis testes de limites, cobertura, mudança e rollback passaram em 92,37 s.
- A recuperação ainda começa explicitamente após as escritas. Não há prova
  de convergência sob tráfego ininterrupto nem de escala na VM. Custo de
  montagem e verificações de catálogo permanecem altos. Sem promoção.

## Timeline — retomada limitada após a última janela

- `a4744c0215b604530777415ba39beb3687e424d1`: na geração explicitamente admitida, um checkpoint
  produtivo ao fim das 32 janelas permite uma única readmissão de até
  32 janelas após trabalho compartilhado compatível e espera normal.
  Permanecem 128 unidades privadas no total e 2 s por janela padrão.
  O produtor volta a validar manutenção, recursos, geração e versão.
  Sem solicitação privada não há novas leituras. Pendência por si só
  não compra readmissão.
- 90 testes locais aprovados. PostgreSQL 16 isolado: 361,78 s para o
  cenário completo com duas fontes, oito leitores, reserva e conclusão.
  24 leituras, 696 comandos, máximo 289 ms. Após 143 ciclos de recuperação,
  o teste forçou o fim da admissão na montagem do DTO e comprovou passagem
  por um ciclo compartilhado sem renovar a cota. Versão 313, 81 etapas
  privadas, 15 compartilhadas, 7.650 comandos privados, resultado MATCH.
  Não prova convergência sob escrita contínua ou saturação real. Ainda
  pendentes: escala, custo, múltiplas transferências e validação na VM.

## Timeline — reconstrução após uma reserva e conclusão

- `0de5e435639d18db51505a8be32b0bc28c323cb6`: a retirada aceitava apenas históricos com inscrição
  individual, embora a timeline também produza históricos vinculados à
  cobertura da fonte. Agora reconhece os dois modos sem promover leitores.
  A retirada do manifesto também consome uma unidade de cota.
- PostgreSQL 16 isolado, 375,26 s para o teste completo: a reserva invalidou
  a previsão, a conclusão zerou o saldo da primeira fonte e a reconstrução
  por turnos compartilhados levou 143 ciclos (antes: 199). O teste solicita
  explicitamente o novo fechamento e a geração; não força ACK ou versão
  durante essa recuperação. Nova montagem: 81 etapas, 14 turnos compartilhados,
  7.626 comandos da timeline, 16,235 s de processamento privado; comparação
  integral MATCH sem reativar o leitor. Sete testes de reinício e retirada
  e 85 testes de produtor/escopo passaram. Ajuste posterior de cota para
  manifesto: dois testes passaram em 53,06 s, sem nova rodada integral.
- Pendente: sob concorrência de outros testes a montagem inicial não
  concluiu na última janela. Verificar retomada entre admissões, redução
  do custo, múltiplas reservas/conclusões contínuas e escala antes de
  habilitar qualquer agendamento ou publicação automática.

## Timeline — custo da recuperação após despacho

- `769a5711bf1ea349111bc7e1846ac71f37a0d26d`: as nove consultas de limite por chave primária de cada
  passagem passam a compartilhar uma etapa quando a cota permite. Cada
  consulta continua consumindo uma unidade. Uma cota de três guarda o
  cursor na terceira tabela; o ciclo seguinte lê as seis restantes sem
  iniciar a paginação. O prazo, limite de bytes e rollback são comuns ao grupo.
- Seis testes PostgreSQL 16 passaram em 87,24 s: cota e retomada, chave
  ausente, alteração na segunda passagem e três casos de troca de cobertura.
  Antes do agrupamento, recuperar as entradas de duas fontes após uma reserva
  e conclusão levou 199 turnos compartilhados; a previsão subsequente não
  terminou. A redução de ciclos de fronteira não comprova recuperação integral.
  Leitor e promoção automática continuam desativados.

## Retomada da integração durável da timeline — 19/12/2026

- Branch de integração `feature/ui-async-timeline-integration`, baseada na
  main `c120a69`. Recuperados seletivamente 20 arquivos da candidata privada
  `18354d7`: referências e checkpoints de objetos/tentativas, marcadores,
  replay, vínculo ao fechamento e testes. Não foram trazidos os arquivos
  antigos de backup, Raiju, frontend ou migração de banco.
- O schema público permanece inalterado. Os testes preparam suas próprias
  tabelas descartáveis; não há instalação automática de hooks nem promoção
  de leitores. Recuperar estes componentes não equivale a habilitar a
  timeline durável.
- Checkpoints privados de objetos e tentativas não entram na limpeza genérica
  por namespace: suas chaves são `(source_id, wave_id)`, e não uma chave
  iniciada por `tenant_id`. A preparação agora reconhece uma cadeia de uma
  geração Root anterior, valida integralmente as identidades conhecidas e a
  retira de forma atômica e limitada à wave antes de iniciar a geração atual.
  Orçamento insuficiente não altera linhas; dependências malformadas, futuras
  ou misturadas são preservadas e tornam a unidade indisponível. Cinco testes
  PostgreSQL de geração, troca de fechamento e paginação passaram em 135,61 s;
  o caso novo isolado passou em 23,89 s. Isso evita bloqueio permanente entre
  gerações privadas, mas não instala as tabelas nem autoriza leitor público.
- Antes de operar, cada unidade privada agora exige colunas, tipos, nulabilidade
  e chave primária exatamente conhecidos. Em PostgreSQL também exige tabela
  permanente e chave B-tree válida/pronta, mantendo `ACCESS SHARE` somente
  nessas tabelas até o fim da transação Root. Schema futuro é preservado e DDL
  concorrente não atravessa a verificação; leituras e escritas normais não são
  bloqueadas por esse modo. Dois testes de compatibilidade/DDL passaram em
  37,67 s, três regressões de objetos em 72,50 s e a passagem completa de
  tentativas em 73,28 s. A inspeção das tentativas só ocorre quando essa etapa
  é alcançada, preservando a cessão enquanto há replay ou objetos pendentes.
- Em `7fd2c0f`, uma referência independente percorre a chave primária original
  de tarefas em páginas limitadas e conserva somente a tarefa mais recente da
  wave. Ela não usa a projeção como oráculo, só pode avançar pelo residual Root
  depois de concluir a referência de objetos e participa da retirada ou do
  reinício atômico da cadeia privada. Troca de execução com orçamento
  insuficiente não altera o checkpoint; schema futuro ou identidade misturada
  é preservado como indisponível. Passaram três testes PostgreSQL do componente
  em 145,54 s, três de composição/regressão em 63,55 s e um teste unitário.
  A comparação direta continua explicitamente `TASK_HEAD_UNFENCED`, sem
  cobertura ou aprovação de leitor.
- Em `5e2b6d7`, foi acrescentado um hook de mutação de tarefas estritamente
  opt-in; nenhuma migração, startup ou scheduler o instala. Em `d7ef57e`, o
  checkpoint inscrito passou a registrar replay nativo por página e ganhou uma
  segunda passagem persistente, vinculada à mesma execução. O Root cede ao
  replay produzido pela própria página e retoma pela identidade dos
  checkpoints já vinculados, sem exigir uma closure global nova a cada ciclo.
  Reinício e retirada de geração validam e removem as duas passagens em ordem,
  com orçamento exato; schema futuro permanece preservado. A bateria final
  direcionada teve 9 aprovações em 313,31 s; o teste de composição Root/replay
  e o fluxo completo de mutação/segunda passagem também passaram. O resultado
  permanece `TASKS_TWO_PASS_EXPERIMENTAL`, sem instalação, cobertura histórica
  comprovada, cerca de commit ou aprovação de leitor. Próximos gates: compor
  lane/previsão e demonstrar cobertura integral/publicação protegida.
- Em `a9f0269`, a troca do fechamento reinicia os objetos e retira os
  checkpoints dependentes de tentativas na mesma transação. Conflitos
  preservam o estado anterior. A unidade privada consome no máximo uma página.
  PostgreSQL: 3 testes com `-k changed_closure` e, após integrar a unidade,
  2 com `-k 'object_unit or atomically_restarts'` (há sobreposição).
  Não há garantia de cobertura de mudanças sem troca do fechamento.
- Integração validada no laboratório: o Root aceita um alvo privado explícito
  `_board_target=(source_id, wave_id)` no ciclo compartilhado, depois do
  trabalho normal e dos painéis. Sem alvo, no rebuild ou com saldo menor que
  duas unidades, não roda. O fim da página e a comparação de horários/totais
  são ciclos distintos. Nenhum consumidor público solicita a leitura.
  PostgreSQL: três testes de checkpoint passaram; após acrescentar a mudança
  real de tamanho em outra transação, passou também o teste isolado
  `test_residual_turn_preserves_root_and_restores_timeouts`. Esse teste cobre
  orçamento abaixo de 10 ms, falha de escopo simulada, restauração de
  timeouts e recusa da referência alterada sem perder o checkpoint.
  Com o alvo explícito `(source_id, wave_id, 'attempts')`, a primeira
  passagem só começa após os objetos, debita o controle da referência e
  aguarda o replay do próprio Root. A segunda passagem compara os dados
  originais e o ponto projetado, sem liberar o leitor. Seis casos unitários
  passaram (alvos inválidos, saldo, replay pendente e limite de uma página).
  A integração PostgreSQL das tentativas passou em 76,64 s: replay prévio,
  orçamento insuficiente, primeira passagem, replay produzido por ela,
  segunda passagem e comparação final. O consumo residual pelo Root passou
  em 183,34 s e a regressão concentrada de checkpoints terminou com 8
  aprovados em 81,20 s. O PostgreSQL usado foi uma instância UTF-8 efêmera
  vinculada somente a 127.0.0.1.
  Ainda é preciso garantir cobertura integral e publicação protegida,
  retenção e compatibilidade entre
  versões antes de usar a projeção pública. Não substituir o fallback atual
  por uma comparação privada incompleta.
- Compatibilidade: passou o teste PostgreSQL com Root/replay reais, segunda
  passagem, recusa de mudanças, rollback e retomada após invalidação.
  A rodada sem PostgreSQL teve um aprovado e 31 ignorados (não validados).
  Na primeira rodada PostgreSQL das referências, houve timeout durante o
  bootstrap da fixture, antes do cenário; após um aprovado a rodada foi
  interrompida para diagnóstico. Regressão de checkpoints e marcadores
  repetida separadamente para não misturar esse erro com aprovação funcional.
- Após a interrupção da sessão, o identificador da regressão ampla deixou de
  existir e seu resultado final não foi recuperado. Ela permanece sem resultado
  conclusivo; pontos impressos durante a execução não contam como aprovação da
  suíte. A retomada começa pelos casos de atomicidade e preservação de identidade
  dos checkpoints, sem alterar os limites da aplicação.
- Na retomada, os dois casos PostgreSQL de atomicidade/rollback e preservação
  de identidade passaram sobre a main atual. A regressão completa dos dois
  módulos terminou com 30 aprovados e quatro avisos (358,73 s), sem falhas.
  Isso verifica checkpoints e marcadores em PostgreSQL local, não cobertura
  integral, publicação protegida ou custo na VM.
- Em `5058bd8`, o Root passou a carregar, na própria página limitada, somente
  os escalares de source, projeto, wave, run e configuração necessários ao
  futuro DTO privado. Textos são limitados antes do driver, valores são
  validados e o pacote antigo exige replay; não há leitura de inventário,
  fallback ao vivo, hook novo ou ativação do leitor. A revisão 131 apenas
  reinicia os cinco checkpoints escalares de owners já ativos. Passaram 14
  testes focados (cinco ignorados sem PostgreSQL) e 58 testes de migração e
  manifesto (31 ignorados sem PostgreSQL). O gate PostgreSQL continua pendente
  porque nenhuma instância local descartável estava ativa nesta sessão.
- Em `3c9d1d2`, foi definido o material canônico do DTO privado, sem banco,
  rota ou flag de reader. Ele vincula owner e IDs de source/projeto/run/wave,
  normaliza os agregados e marcos de objetos, cabeças de tarefa e tentativa,
  páginas seladas observadas e previstas, ociosidade e contrato de capacidade.
  Mistura de pontos, páginas incompletas, labels divergentes e marcos
  incoerentes falham fechados; o resultado é uma cópia JSON independente com
  SHA-256 determinístico e continua declarando `coverage_verified=false` e
  `reader_approved=false`. Passaram oito testes próprios e 138 testes dos
  kernels relacionados; 14 cenários PostgreSQL foram ignorados por ausência
  de instância local. Ainda faltam o produtor/persistência paginados desse
  material, equivalência do DTO público, publicação protegida e rollout.
- Em `51d5cac`, um adaptador limitado passou a montar cada material de wave
  exclusivamente do ledger aplicado pelo Root e dos checkpoints privados
  concluídos de objetos, tentativas e tarefas. São leituras por chave, sem
  `FOR UPDATE`, fallback vivo ou consulta às tabelas operacionais; pacote
  escalar antigo, referência incompleta e troca de owner falham fechados.
  Passaram 12 testes direcionados e a regressão concentrada terminou com 13
  aprovados e seis cenários PostgreSQL ignorados. Permanecem pendentes a
  persistência/retomada das páginas do DTO, os escalares de governança de
  restore exigidos pelo contrato público, equivalência e rollout protegido.
- Em `36d0297`, a revisão expand-only 132 passou a instalar três tabelas
  vazias para builds, waves e páginas do DTO privado. O produtor retoma por
  cursores, grava no máximo uma wave ou uma página de oito fases por chamada,
  mantém hash encadeado e só finaliza após manifestos cercados, lane/previsão
  seladas e companions de ociosidade completos. Não há reader ou trabalho
  admitido pela migração. A regressão de migração/manifesto teve 74 aprovações
  e 38 cenários PostgreSQL ignorados por ausência de instância local.
- Em `f37c3f6`, o produtor foi ligado apenas ao modo privado explícito já
  existente. Ele reutiliza o lock, transação, deadline e orçamento do Root,
  consome exatamente uma unidade por turno e só começa depois da composição
  cercada; não há thread, scheduler ou coordenador adicional. Passaram 19
  testes dos componentes novos e a regressão de composição terminou com 12
  aprovados e 69 cenários PostgreSQL ignorados. Ainda faltam verificação
  retomável do hash/filhos, insumos de governança de restore, equivalência do
  DTO público, gate PostgreSQL e rollout protegido.
- O produtor persistido também recusa qualquer avanço da versão Root após a
  lane ter sido selada, mesmo quando a geração física continua igual. Isso
  impede combinar escalares mais novos com waves e páginas do ponto anterior;
  o checkpoint é preservado e nenhum filho é gravado nessa condição.
- A revisão 135 instala um replay numérico retomável sobre o índice aplicado
  da fila. Ele une `queue_id` a `object_id`, compensa tamanho e progresso por
  source no mesmo commit Root e publica ao manifesto privado somente o total
  exato de bytes remanescentes após EOF e ausência de entradas incompatíveis.
  A migração agenda o replay sem enumerar objetos ou itens operacionais; o
  leitor público permanece desabilitado.
- A revisão 136 persiste a associação exata entre execução e wave depois que
  o ledger Root aceita cada pacote. O fechamento aguarda o replay limitado de
  waves e uma fila aplicada vazia; entradas incompatíveis bloqueiam a leitura
  privada. O modo privado cede ao Root enquanto esse replay ainda está em
  curso, evitando um coordenador paralelo ou starvation. A migração instala
  armazenamento vazio e reinicia somente os escalares de waves, sem consultar
  tabelas operacionais. Passaram 22 testes focados, 56 testes de migração e
  compatibilidade e 18 testes da composição; 35 cenários PostgreSQL foram
  ignorados por ausência do fixture descartável. O leitor público continua
  desabilitado.
- Em `e084bd0`, a ocupação por execução passou a ser calculada somente sobre
  ownership e células já aplicadas: waves ativas, submissões distintas, bytes
  ainda em restore e backlog convertido pela capacidade congelada. Em
  `fa6436e`, esses valores passaram a integrar o manifesto privado, e a
  verificação exige cobertura exata das execuções presentes nos filhos. A
  revisão 137 descarta e refaz apenas DTOs e verificações derivados para não
  aceitar o formato anterior; não consulta nem altera entidades operacionais.
  Passaram 29 testes focados e 69 testes ampliados de migração e contrato.
  O leitor público permanece desabilitado e o gate PostgreSQL continua
  pendente.
- Em `1058dac`, a revisão 138 acrescenta o índice aplicado de membership da
  timeline. Ele preserva separadamente source→projeto e wave→source/run,
  `planner_mode`, criação e estado; assim os cohorts global, por source,
  execução e projeto usam o mesmo filtro e limite de 500 do endpoint público
  sem ler tabelas operacionais nem fazer fan-out quando um projeto muda. O
  fechamento espera os replays escalares de source e wave e falha fechado em
  pacotes incompatíveis. Passaram 23 testes focados, 25 testes dos materiais
  privados e 56 testes gerais de migração; o gate PostgreSQL segue pendente.
- Em `1243ba5`, a composição integral de cada wave pública foi isolada em uma
  função pura que recebe somente material congelado, projeção e governança.
  O endpoint atual já usa esse renderer, mas continua fornecendo os dados pela
  consulta legada durante o gate de equivalência; nenhum reader privado foi
  habilitado. O renderer cobre agendamento e hold, restore observado, extensão,
  economia confirmada, retry com entrega preservada, transferência e
  imutabilidade. Passaram 16 testes focados; a regressão ampliada terminou com
  60 aprovações e 27 cenários PostgreSQL ignorados. Uma verificação textual
  antiga falhou por procurar `showFlightBoard` dentro do HTML depois da
  modularização já existente do JavaScript, sem falha funcional do DTO. Ainda
  faltam a composição do escopo e lane, equivalência do envelope completo,
  publicação protegida, gate PostgreSQL e rollout.
- Em `8b5790e`, um compositor puro passou a exigir a cobertura exata do escopo,
  ordenar as waves conforme o índice aplicado, reproduzir a projeção de slots
  por execução/source e calcular os limites da timeline sobre restores e lane.
  Ele rejeita material ausente, excedente ou duplicado e não consulta banco,
  relógio ou API. Passaram 25 testes focados combinando wave, escopo, material
  privado e membership. O módulo ainda não é leitor: faltam carregar e cercar
  cohorts verificados do mesmo ponto, consolidar a lane integral e publicar
  somente após cobertura protegida e gate PostgreSQL.
- Em `6c4e3c1`, foi criado o owner durável de um escopo inteiro. A admissão
  congela até 500 pares wave/source, na ordem exata global/source/run/projeto,
  sobre o índice aplicado e preserva builds anteriores quando o ponto muda.
  Não lê tabelas operacionais, não inicia lane, não agenda trabalho público e
  não aprova reader. Passaram 17 testes focados, incluindo isolamento das
  tabelas operacionais, reuso no mesmo ponto, preservação entre versões e
  falha fechada de storage/membership. A instalação ainda é explícita e
  privada; faltam conectar referências por wave, capacidade uma vez por source
  e o construtor de lane de 500 waves ao mesmo owner.
- Em `8a33892`, cada wave admitida ganhou um filho durável e ordenado. O owner
  avança objetos, tentativas, tarefas e a rechecagem final em turnos limitados,
  recusa troca da captura da source durante o trabalho e somente entra em
  `CAPACITY` depois que todos os filhos ficam prontos. Esse turno não inicia
  capacidade nem lane e continua sem agendamento ou leitor público. Passaram
  23 testes ampliados; seis cenários PostgreSQL foram ignorados porque o
  fixture descartável não está disponível. Ainda faltam compartilhar a
  capacidade uma vez por source, construir uma única lane do escopo e executar
  equivalência, publicação protegida e o gate PostgreSQL.
- Em `ddaf73b`, o owner passou a preparar capacidade uma única vez para cada
  source distinta do escopo, mesmo quando ela possui várias waves. Captura e
  calibração são retomáveis, cercadas pelo mesmo ponto e persistem limite,
  taxa efetiva, fundamento e instante; o estágio termina em `LANE`, mas não a
  inicia. Passaram 60 testes ampliados e 38 cenários PostgreSQL foram ignorados
  por falta do fixture descartável. Ainda faltam a lane única do cohort, a
  composição/verificação integral, publicação protegida e o gate PostgreSQL.
- Em `1a009c2`, o owner passou a admitir uma única lane para todo o cohort de
  até 500 waves e companions de ociosidade por source no mesmo ponto. Ele
  remove os jobs paralelos depois da admissão, avança ambos sob seu orçamento,
  valida o basis persistido e recalibra somente `ACTIVE_SNAPSHOT` com mais de
  30 segundos antes de iniciar. Passaram 65 testes ampliados e 48 cenários
  PostgreSQL foram ignorados por falta do fixture descartável. O leitor segue
  desabilitado; faltam compor/verificar o DTO integral, publicação protegida,
  equivalência e o gate PostgreSQL.
- Em `84c1033`, a lane do owner passou a alimentar o produtor persistente de
  DTO já existente. A admissão exige a mesma coorte e o mesmo ponto, resolve
  as execuções pelas linhas duráveis do escopo e mantém admissão e cada wave
  ou página em turnos separados. Assim são reutilizados manifestos, hashes e
  páginas já verificados, sem criar outro formato ou consultar entidades
  operacionais. Passaram 43 testes ampliados; três cenários PostgreSQL foram
  ignorados por falta do fixture descartável. Ainda faltam ligar a verificação
  independente, equivalência/publicação protegida e o gate PostgreSQL.
- Em `78035ce`, o owner passou a admitir e avançar o verificador independente
  do DTO em turnos separados. O verificador relê waves, páginas, manifesto e
  cadeia de hashes; o owner somente termina quando essa segunda passagem
  conclui. Passaram 27 testes combinados. Isso conclui a preparação privada de
  um escopo, mas não aprova o reader: ainda faltam equivalência do envelope,
  cobertura/publicação protegida e o gate PostgreSQL.
- Em `b8a9c3a`, foi criada a adaptação pura do manifesto privado verificado
  para o envelope público. Ela preserva a ordem do escopo, recompõe waves,
  lane, ociosidade e horizonte da source e rejeita alterações no membership,
  manifesto ou cadeia de páginas. Passaram 19 testes comparando diretamente
  com o compositor público. A camada não lê storage, não cria rota e não
  aprova reader; faltam o carregador protegido, comparação com o legado,
  publicação/cobertura e o gate PostgreSQL.
- Em `78d78dc`, o candidato público ganhou um carregador cercado. Ele exige
  owner e verificação concluídos, recanonicaliza todos os filhos, refaz a
  cadeia de digest e limita a 4.096 páginas antes de chamar a adaptação pura.
  O teste vigia o SQL e confirma ausência de leituras em `waves`, `objects` e
  `transfer_queue_items` operacionais. Passaram 32 testes combinados. Nenhuma
  rota ou aprovação foi criada; faltam comparação com o legado, publicação,
  cobertura e o gate PostgreSQL.
- Em `9005804`, a revisão 139 passou a instalar vazias as tabelas do owner de
  escopo, em modo expand-only. A migração não admite builds, não registra job,
  não liga hook ou reader e falha fechada diante de storage parcial. Passaram
  23 testes de migração das revisões 130–139; 15 cenários PostgreSQL foram
  ignorados por falta do fixture descartável. A instalação ainda não equivale
  ao gate PostgreSQL nem autoriza rollout.
- Em `21431fa`, foi acrescentado o recibo privado de equivalência integral.
  Sob a transação protegida do chamador, ele trava o owner exato, recarrega o
  candidato verificado, canonicaliza a resposta legada produzida com o mesmo
  relógio e persiste `MATCH` ou `MISMATCH`, hashes, tamanhos e o primeiro
  caminho divergente. O recibo é idempotente, limitado a 8 MiB e recusa troca
  do owner; não possui rota, scheduler, ponteiro de publicação ou aprovação de
  reader. Passaram 53 testes combinados, incluindo vigilância contra leituras
  nas tabelas operacionais. O storage ainda é apenas explícito em testes;
  faltam sua migração inativa, comparações reais repetidas, escopo vazio,
  publicação protegida e o gate PostgreSQL.
- Em `14ca568`, a revisão 140 passou a instalar vazio o storage desses recibos,
  em modo expand-only. A migração falha fechada diante de tabela ou índice
  incompatível, não admite comparações e não cria rota, scheduler, publicação
  ou reader. Passaram 24 testes da cadeia de migrações e 70 testes ampliados;
  17 e 31 cenários PostgreSQL, respectivamente, foram ignorados porque o
  fixture descartável não está disponível. Ainda faltam comparações reais
  repetidas, escopo vazio, publicação protegida e o gate PostgreSQL.
- Em `118599f`, o owner passou a congelar no ledger Root o rótulo necessário
  para scopes de source e projeto, inclusive ao reutilizar um owner anterior.
  A revisão 141 instala esse storage vazio e expand-only. Um scope sem waves
  agora reproduz exatamente o retorno mínimo legado, recusa truncamento
  impossível e usa a geração do owner como identidade material do recibo,
  pois não existe lane. Passaram 132 testes ampliados; 50 cenários PostgreSQL
  foram ignorados por falta do fixture descartável. Não foram criados rota,
  scheduler, publicação ou reader; ainda faltam equivalência real repetida,
  publicação protegida e o gate PostgreSQL.
- Em `deebf81`, a revisão 142 passou a instalar vazio o ponteiro privado de
  publicação. A promoção exige os três `MATCH` íntegros e distintos mais
  recentes do mesmo owner/material, cobrindo pelo menos 60 segundos, e recusa
  qualquer `MISMATCH`, mudança de owner, versão Root ou escopo ambíguo. O
  carregador relê ponteiro e owner depois de montar o candidato. Passaram 140
  testes ampliados; 52 cenários PostgreSQL foram ignorados por falta do
  fixture descartável. Não há rota, scheduler ou reader ativo; ainda faltam
  executar a equivalência real repetida, passar o gate PostgreSQL e realizar
  rollout explícito.
- Em `138e3209ecd4a7166770876ae856a5bd692034d5`, o escopo vazio de uma source
  real passou pelo compositor legado público em três observações distintas,
  espaçadas em 60 segundos. Os três envelopes coincidiram integralmente com o
  candidato privado, autorizaram o ponteiro protegido e foram relidos sem
  consultas a `waves`, `objects` ou `transfer_queue_items`. A regressão focada
  terminou com 73 aprovações em SQLite. Isso comprova o caminho vazio real,
  mas não o escopo preenchido, concorrência PostgreSQL ou rollout. Permanecem
  pendentes a equivalência real repetida de um escopo com waves, o gate
  PostgreSQL e a ativação explícita do reader.
- Em `75968b0fd71eb2ddf225b2a29155bd7cb2969c9f`, o gate do escopo preenchido
  foi codificado sobre a fixture PostgreSQL isolada. Ele prepara o fechamento
  original, duas waves reais, referências, capacidade, lane, DTO e verificação;
  depois exige três respostas idênticas ao compositor legado em 60 segundos e
  confirma que a leitura promovida não toca tabelas operacionais. A coleta e
  os 15 testes privados adjacentes passaram, mas o próprio gate foi ignorado
  porque `RAIJIN_TEST_POSTGRES_URL` não aponta para `maintenance_test` neste
  host. Portanto, o arquivo torna o gate reproduzível, mas ainda não constitui
  sua aprovação. Nenhum reader ou scheduler foi habilitado.
- Em `b758037d08dcd85478dfdbfb90f1d593dc26fc6f`, o gate foi corrigido para
  executar cada página privada no Root admitido e aquecer geometria e vínculos
  antes de congelar o owner. A fixture PostgreSQL 16 descartável manteve uma
  das duas waves elegível, com histórico real de objetos, e concluiu closure,
  referências, capacidade, lane, DTO e verificação. Três observações ao longo
  de 60 segundos coincidiram integralmente com o compositor legado, promoveram
  o ponteiro privado e foram relidas sem consultas a `waves`, `objects` ou
  `transfer_queue_items`. O gate isolado passou em 116,61 segundos; a regressão
  adjacente repetida terminou com 32 aprovações em 111,00 segundos. Forecasts
  READY móveis e dependências experimentais de attempts/tasks permanecem fora
  deste gate e exigem validação própria. Nenhum reader, rota ou scheduler foi
  habilitado.
- Em `2e82cffd1477f5f83ccdfe4f7dc5d03456608f34`, o candidato privado passou a
  reposicionar o forecast READY congelado no relógio de cada leitura, sem
  alterar ordem, duração, taxa ou evidência de expiração. Os limites
  `transfer_queue_projected_start_at` e `transfer_queue_projected_end_at`
  voltaram ao DTO da wave em uma única passagem linear pelas fases. O gate
  PostgreSQL com objeto `RESTORED` e item `READY` obteve três equivalências em
  60 segundos e passou em 114,16 segundos. A regressão ampliada terminou com
  96 aprovações e um cenário PostgreSQL ignorado nessa execução local. O caso
  ainda não cobre ocupação virtual já despachada ou múltiplas sources
  concorrentes. Nenhum reader, rota ou scheduler foi habilitado.
- Em `1a7535b1cbefe75d427b5106e1ab16ad4462ffcd`, o compositor passou a aceitar
  na etapa móvel somente forecasts `READY_BACKLOG_PROJECTION` planejados e
  vinculados à coorte. A antiga `DISPATCHED_VIRTUAL_OCCUPANCY` foi confirmada
  como representação exclusiva do Fujin removido: batches reais são evidência
  de decisão, não intervalos, e portanto não podem gerar barras artificiais.
  Um teste puro confirmou relógios READY independentes para duas sources; o
  gate PostgreSQL real confirmou três equivalências e ausência dessa fase
  aposentada em 111,47 segundos. A regressão ampliada passou com 117 casos e
  29 skips específicos de PostgreSQL; o gate PostgreSQL multissource ainda é
  separado. Nenhum reader, rota ou scheduler foi habilitado.
- Em `118e1b247ebe37c0e3be6512f9b2debc78cd02ef`, o gate PostgreSQL passou a
  admitir duas closures no mesmo ponto Root e validar um owner global com duas
  sources e dois backlogs READY independentes. A prova revelou e corrigiu uma
  divergência de ordenação: o membership continua congelado por recência, mas
  o DTO público volta a ordenar por início planejado (`NULLS LAST`) e ID, como
  o legado. Três comparações ao longo de 60 segundos, promoção e releitura
  protegida passaram em 165,61 segundos; 34 regressões focadas também passaram.
  Nenhum reader, rota ou scheduler foi habilitado.
- A primeira tentativa com históricos reais de `Task` e `RestoreAttempt`
  falhou fechada em `RAW_CLOSURE_INPUTS_CHANGED`. O pacote `e6a916b` resolveu
  essa pendência com a closure v2, sem aceitar recibo antigo nem ignorar a
  mudança; a evidência detalhada está registrada ao fim deste documento.

### Percurso integrado do monitor — 19/12/2026

- Recuperação na página completa: o Chromium carregou o HTML e os scripts
  reais do console. Após erro seguido de evento `ready` no stream simulado,
  o acompanhamento recuperou três transferências novas, embora a resposta
  da lane permanecesse idêntica. As leituras do monitor continuaram globais
  (sem `project_id`); não houve erro JavaScript. Cenário direcionado aprovado.
  Esse teste complementa, mas não substitui, o teste HTTP/SSE autenticado
  abaixo: aqui o transporte de eventos e as respostas da fila são simulados.
  Ainda falta medir carga e recuperação no ambiente operacional.
- A regressão do monitor e de abertura do modal de backup terminou com
  47 testes aprovados. O cenário adicional de aba oculta confirma que 20
  pedidos de atualização não iniciam leituras enquanto oculta e que a
  retomada recupera o contador com no máximo duas leituras adicionais.
  A visibilidade é simulada sobre a página completa. Na primeira execução,
  esse caso parou na inicialização da página (timeout de navegação da fixture,
  antes das asserções); na repetição isolada passou sem mudar os limites.
  Isso não certifica todas as interações de suspensão de um navegador real.
- Cadastradas as notas dos três commits de produto desta candidata. Os dois
  testes locais do catálogo passaram; as notas só aparecem para commits
  efetivamente presentes no intervalo da atualização.

- Correção complementar: avisos simultâneos da lane e do monitor não podem
  descartar o segundo presumindo que a consulta da lane terá sucesso. O caso
  falhou antes do ajuste; depois passaram dez cenários Chromium de roteamento
  e coalescência, incluindo lane com erro e lane pendente enquanto o monitor
  avança. O monitor mantém sua própria exclusão de leituras simultâneas.
  Consultas que terminam em momentos diferentes ainda podem provocar uma
  releitura sequencial; o teste não comprova frequência mínima sob carga.

- Passou um cenário com PostgreSQL descartável, Root real, NOTIFY/LISTEN,
  servidor HTTP local, SSE autenticado como VIEWER, roteador e renderizador
  reais no Chromium. A mudança confirmada de um objeto chegou à contagem
  exibida (+1), consultando apenas o endpoint global do monitor; a seleção
  de outro projeto não alterou o escopo.
- O teste usa uma página reduzida com os componentes de produção e uma
  resposta inicial de lane vazia controlada. Não equivale à página inteira,
  não mede carga sustentada e não valida todas as ordens de reconexão.
  Não houve implantação nem acesso à VM operacional.

## 2r — atualização independente do acompanhamento de waves

- Candidata local em `fix/async-restore-monitor-integrity`. A Queue global
  recebe uma invalidação própria para o monitor, sem depender do projeto
  selecionado ou de alteração na resposta da transferência. O sinal contém
  apenas metadados; a página continua sob a coordenação leve da aba e do
  servidor. Não promove leitores nem altera a política de fallback.
- Uma leitura bem-sucedida da fila com conteúdo idêntico permite recuperar
  o acompanhamento. Publicações do monitor durante uma leitura se unem em
  uma única releitura posterior. Não é necessário recarregar a lane para
  atender um aviso exclusivo do monitor.
- Antes da correção falharam dois testes PostgreSQL de notificação e dois de
  Chromium. Depois, os dois casos PostgreSQL passaram (política própria ou
  herdada, rollback, desativação) e passaram 278 testes de navegador/contratos
  com um ignorado, incluindo 20 avisos durante a mesma leitura. A verificação
  no navegador usa respostas controladas, não o transporte autenticado.
- Próximos passos: verificar o percurso conjunto da publicação até a tela com
  sessão autenticada, foco e rolagem em atualizações do monitor e medir a carga
  no ambiente operacional. Não constitui conclusão da timeline durável nem
  autorização para implantação.
- Continuação: reproduzida perda de foco do botão de remoção ao atualizar o
  monitor. A renderização agora restaura o controle equivalente e a rolagem
  das tabelas. Passaram 43 testes Chromium do monitor, incluindo a reprodução
  corrigida, com respostas simuladas. Isso não certifica todos os controles,
  transporte autenticado ou comportamento na VM.
- Verificação complementar: o teste PostgreSQL da política independente passou
  também pela rota HTTP real com sessão VIEWER. Sem cookie retornou 401;
  autenticado retornou a página global persistida; após desativar o usuário,
  retornou 401. O caso inclui NOTIFY confirmado, rollback e desativação do
  leitor (1 aprovado). Usa TestClient local e não comprova o percurso conjunto
  navegador/SSE nem carga sustentada.

O plano completo continua ativo. Para entregar valor sem aguardar a conclusão
de todas as telas, trabalhar em pacotes independentes a partir da `main`, com
critérios de aceite e evidências próprios. Não criar uma tarefa concorrente
para cada pacote: atualizar este quadro e o plano operacional local.

| Entrega | Escopo e aceite | Situação |
| --- | --- | --- |
| Queue — contexto global | Desvincular leituras, notificações e timeline globais da seleção de projeto/source de Migrações; preservar o último resultado enquanto atualiza. Manter dashboard e Migrações com seus respectivos escopos. | Publicada na `main` em `475b9ca`; instalação e carga operacional ainda precisam de observação. |
| Manutenção — estado independente da prévia | Atualizar estado e controles sem esperar a amostra administrativa; preservar amostra anterior do mesmo contexto, com espera, falha e limite de repetição. | Validação local em navegador com API simulada e contratos da interface; a prévia usa coordenação local da aba, sem admissão gerenciada no servidor. Carga e comportamento na VM não foram medidos. |
| Perfil regional AWS — prévia de alteração | Coordenar a primeira leitura de sources afetadas, suspender sua emissão em aba oculta e cancelá-la ao fechar, sem repetir a aplicação. | 15 testes Chromium, 216 contratos e dois testes HTTP passaram; dois cenários HTTP foram ignorados. O navegador usa coordenador real e respostas simuladas. A rota ainda não tem preparação durável nem admissão no servidor. A validação final e a aplicação continuam independentes; carga na VM não medida. |
| Diagnóstico — leitores globais | Incluir no bundle metadados limitados de políticas, versões e jobs para distinguir configuração de leitor e possível atraso, sem ler payloads ou inventário. | 52 testes passaram em SQLite e PostgreSQL descartável, incluindo falha de coleta, bloqueio e bundle em manutenção. São metadados observados em leituras independentes, não prova de cobertura nem de qual caminho atendeu cada requisição; a política específica do monitor de restore não é inferida. Custo na VM ainda não foi medido. |
| Diagnóstico — caminho efetivo | Identificar a ramificação escolhida nas leituras de operações e fila, com escopo global/projeto sem IDs e agrupamento de latência no buffer já existente. | 41 testes de regressão passaram e cinco foram ignorados sem PostgreSQL; manutenção teve 12 aprovados e três ignorados; quatro testes HTTP/ZIP passaram após os ajustes finais. A ramificação escolhida não prova sucesso, os dados são limitados por processo e reinicialização, e respostas sem evidência permanecem não classificadas. |
| 0 — recuperação do Kei | Reduzir lote após timeout mantendo checkpoint íntegro. | Publicada na `main` em `b1fb9e4`; instalação e observação no ambiente operacional pendentes. |
| Backup — Escape cancela leituras | Fechar o modal por Escape usa o mesmo cancelamento de leituras e temporizador do botão Fechar; respostas antigas não alteram uma reabertura. | 20 testes Chromium e 216 contratos passaram; navegador usa página sintética com o tratador real. O cancelamento no navegador não garante cancelamento do SQL no servidor. |
| Exportações — Escape preserva modal anterior | Escape fecha exportações e cancela sua leitura sem propagar o evento ao controlador de outros modais. | 275 testes de navegador e contratos passaram; o cenário de empilhamento usa página sintética com o tratador global real. Não cancela a geração de CSV no servidor. |
| 1 — resumos da source e executivo | Dados atualizados ou estado claro de preparação, preservando último resultado válido; leituras gerenciadas coordenadas para limitar cálculos simultâneos. | Publicada na `main` em `7b78269`. A recuperação integral depende também da observação do Kei em produção. |
| 2a — feedback da timeline na fila | Manter o último resultado do mesmo contexto durante atualização ou falha e informar possível desatualização após mudança ou reconexão. | Publicada na `main` em `db277c6`; não substitui a preparação durável. |
| Timeline — classificação de intervalos ociosos | Agrupar até 32 verificações por consulta, mantendo as regras de existência e decisão de despacho. | 95 testes SQLite/PostgreSQL passaram, inclusive equivalência, dados ausentes e contagem de chamadas. Em amostra PostgreSQL local de 69 intervalos, 214 ms antes e 44 ms agrupados; não é carga representativa. O banco ainda examina cada intervalo; plano e desempenho na VM não foram medidos. Não substitui a timeline durável. |
| Timeline — reutilizar união dos intervalos | Evitar reordenar e mesclar novamente a união já calculada para uma source. | 55 testes SQLite/PostgreSQL passaram, incluindo sobreposição e intervalos adjacentes. O histórico ainda é materializado, e memória e tempo da VM não foram medidos. |
| Timeline — amostra ampliada dos intervalos | Verificar equivalência e inspecionar o plano com histórico sintético maior. | PostgreSQL descartável com 2.000 itens e 69 intervalos, seis execuções alternadas: medianas de 230 ms individual e 65 ms em lotes; a primeira agrupada levou 283 ms. O plano agrupado usou índices de item de fila e segmento. Amostra local pequena, sem carga concorrente ou validade para a VM. |
| 2b — disponibilidade da timeline | Usar verificação de existência e compartilhar a leitura entre controles da mesma source, preservando a API legada e o contexto selecionado. | Publicada na `main` em `0121c1d`; não substitui a preparação durável. |
| 2c — histórico de relatório de wave | Coordenar leituras paginadas da aba, indicar espera e preservar a página anterior; suspender início em aba oculta e cancelar ao fechar. | Publicada na `main` em `648c751`. |
| 2d — reconexão do histórico de pipeline | Após reconexão, atualizar somente a source selecionada usando a coordenação existente. | Publicada na `main` em `5b565cc`. |
| 2e — segurança da sessão SSE | Revalidar periodicamente a sessão e interromper o fluxo quando a autorização deixar de ser válida, sem prolongar a sessão. | Publicada na `main` em `724d50b`; carga sustentada não medida. |
| 2f — alertas de segurança | Coordenar o fallback e preservar alertas existentes com indicação de espera ou falha. | Publicada na `main` em `fedf3fd`; carga sustentada não medida. |
| 2g — sessões e auditoria administrativa | Coordenar fallback das quatro rotas e preservar a leitura projetada sem consumir vaga legada. | Publicada na `main` em `8a3a3cf`. |
| 2h — catálogo de metadados de Secrets AWS | Coordenar leituras e preservar inventário anterior durante espera ou falha; invalidar a leitura antiga após atualização explícita. | Publicada na `main` em `675a11f`. |
| Custos — dicas de wave e source | Coordenar leituras disparadas por hover/foco e cancelar ao sair, abrir o detalhe, ocultar a aba ou mudar o contexto, sem repetir ações. | Publicada na `main` em `a1b6563`, com complemento de cancelamento no clique; 18 testes de navegador dos tooltips e modal e 216 contratos passaram. Os endpoints autenticados passaram por espera e retomada com vagas PostgreSQL reais, mas o transporte de navegador foi simulado e carga na VM não foi medida. |
| Permissões AWS — relatório atual | Coordenar a leitura e a prévia por projeto, preservando evidência histórica e sem repetir comandos de teste. | Publicada na `main` a partir de `d2a9af4`; cinco testes de navegador, 228 contratos/lógica JS, cinco testes HTTP de probes e certificação e teste HTTP com VIEWER e vagas PostgreSQL reais passaram. O teste PostgreSQL cobriu uma source e relatório antigo sem comprovação de escopo; carga e produção não foram medidas. |
| 2i — detalhe de operação ativa | Preservar o detalhe e sua consulta ao atualizar a lista da mesma tarefa, indicando possível desatualização; cancelar ao trocar contexto ou remover a tarefa. | Publicada na `main` em `7d9eadb`; não acrescenta consultas ou vagas. |
| 2j — integridade do histórico de taxa | Preservar gráfico anterior diante de resposta incompleta ou erro de renderização; não converter valores ausentes em zero. | Publicada na `main` em `71d528b`; conserva a coordenação existente. |
| Validação — paginação de waves | Exercitar páginas preenchidas, autenticação e espera por vaga PostgreSQL, incluindo cancelamento ao fechar. | Passou no ambiente descartável; carga na VM não medida. |
| 2k — demais painéis prioritários | Definir por tela, mantendo contexto e resultado anterior enquanto aguarda ou em falha. | Pendente; não bloqueia as entregas anteriores. |
| Observabilidade — contenção da captura | Medir limite superior da janela do lock de captura sem adicionar consultas ou alterar a transação. | Publicada na `main` em `615386f`, com cobertura ampliada em `ba7122d`; ainda não corrige a contenção. |
| Contenção — diagnósticos de retorno do Kei | Evitar consultas diagnósticas finais que o worker de produção não consome, mantendo checkpoint, publicação e contrato completo dos demais chamadores. | Publicada na `main` em `f39d92d`; impacto na VM não medido. |
| Contenção — publicação executiva sem mudanças relevantes | Evitar leitura do inventário de sources quando não há source nem projeto alterado e não é exigida publicação forçada. | Validada nesta entrega: 102 testes passaram e um foi ignorado em SQLite/PostgreSQL descartável; impacto na VM não medido. |
| Contenção — inventário executivo por projeto afetado | Restringir a leitura de membros aos projetos atingidos, preservando a resolução de source e membros numa única instrução. | 12 testes direcionados SQLite/PostgreSQL e 21 testes de integração passaram; plano e impacto na VM não medidos. |
| Contenção — plano de membros executivos | Unir os projetos afetados antes de buscar seus membros, preservando uma única instrução. | 12 testes funcionais e seis de integração passaram. Em PostgreSQL sintético com 10.004 sources e índice de projeto, o plano passou de varredura sequencial para busca por índice de 100 membros; sem garantia sobre o plano ou custo na VM. |
| Timeline — sondagem de intervalos ociosos | Verificar existência de um item pendente em vez de contar todos os candidatos de cada intervalo. | Publicada na `main` em `1fe5277`; plano da VM não medido. |
| Timeline — memória da fila pronta | Ler a fila em lotes e apenas os campos usados pela previsão, sem alterar a ordem. | Publicada na `main` em `e7f87f3`; previsão durável continua pendente. |
| Timeline — histórico de tarefas e tentativas | Materializar somente a tarefa mais recente e a tentativa mais recente por wave, preservando a contagem para identificar nova tentativa. | 46 testes SQLite/PostgreSQL e nove contratos passaram; a agregação ainda percorre histórico no banco e a projeção durável continua pendente. |
| Timeline — memória dos segmentos | Ler segmentos em lotes e somente com os campos usados pela união da timeline. | Publicada na `main` em `bc0474a`; histórico ainda materializado. |
| Timeline — pares intermediários dos segmentos | Guardar as linhas sem um par adicional por segmento e converter duração durante a união. | 49 testes SQLite/PostgreSQL passaram. Em experimento Python sintético de 100 mil referências, a lista de pares alocou cerca de 5,6 MB a mais que a lista simples; não representa a memória total ou a VM. Histórico continua materializado. |
| Timeline — liberação da deduplicação | Liberar o índice por item após a união dos segmentos e antes de percorrer a fila pronta. | 52 testes SQLite/PostgreSQL passaram, incluindo inspeção no início da consulta da fila; medição sintética não estima o ganho na VM. O histórico ainda é materializado. |
| Timeline — limites da escala | Calcular primeiro e último ponto em uma passagem, sem listas temporárias proporcionais aos intervalos. | 61 testes SQLite/PostgreSQL e contratos passaram; três casos foram repetidos após ajuste de formatação. Medição Python sintética mostrou menor alocação auxiliar, sem estimar impacto na VM; os próprios intervalos continuam materializados. |
| Timeline — união dos intervalos | Unir intervalos observados ordenados por source sem manter uma segunda lista completa por segmento. | Publicada na `main` em `f549611`; histórico e resposta ainda podem crescer. |
| Timeline — leituras de capacidade | Reutilizar perfil e backlog por source dentro de uma resposta, preservando decisões específicas por run. | Publicada na `main` em `4252713`; efeito na VM não medido. |
| Timeline — ocupação de restores | Agrupar por run as contagens de waves ativas e agendadas com envio pendente. | Publicada na `main` em `ffa2408`; plano de execução na VM não medido. |
| Discovery pontual de importação | Coordenar acompanhamento por source/draft/página e preservar resultado conhecido diante de falha ou resposta inválida. | Publicada na `main` em `d9e28b9`; transporte e carga reais não medidos. |
| Prévia de importação | Coordenar a leitura e bloquear criação até revalidação da prévia do mesmo contexto. | Publicada na `main` em `fc22f9a`; cálculo durável e carga na VM pendentes. |
| Catálogo OCI do backup | Coordenar a releitura após atualizar buckets, preservando a seleção e cancelando leitura ao fechar. | Validada em Chromium nesta entrega; carga na VM não medida. |
| CSV executivo — aba oculta | Suspender consultas periódicas de estado em aba oculta e retomar ao voltar, sem recriar pedido. | Validada em Chromium nesta entrega; transporte e carga na VM não medidos. |
| Automação executiva — lista inválida | Preservar a lista anterior ao receber coleção ausente, inválida ou excessiva e permitir recuperação por atualização. | 21 testes Chromium passaram com API simulada; não valida todos os campos individuais nem transporte real. |
| Automação executiva — renderização preservada | Construir a nova tabela antes de substituir a anterior e restaurar o estado se a renderização falhar. | 22 testes Chromium passaram com API simulada, incluindo item que causa erro e recuperação; não certifica todos os campos ou transporte real. |
| Inventário de leituras | Relacionar painéis e caminhos à coordenação observada e às lacunas ainda abertas. | Inventário parcial em `ui-async-inventory.md`; demais rotas, SSE e carga real ainda precisam de auditoria. |
| Resumo de source — resposta única | Reutilizar a resposta nas camadas de apresentação, sem depender da validade do cache curto e invalidando-a na troca de contexto. | 130 testes Chromium passaram na repetição; a primeira regressão teve uma falha intermitente no temporizador do catálogo OCI, que passou isolada e na repetição. Carga real não medida. |
| Inventário — classes de armazenamento | Coordenar a leitura auxiliar do modal e cancelá-la ao fechar ou mudar de contexto. | 20 testes direcionados de navegador, 14 contratos/página e um cenário adicional de página completa passaram; SQL já iniciado pode continuar, e carga real não foi medida. |
| Inventário — feedback das classes | Informar carregamento, espera e falha da leitura auxiliar sem ocultar objetos. | Sete testes do modal e 15 de contratos/página passaram; comportamento na VM não medido. |
| Detalhe de objeto | Abrir imediatamente, coordenar leitura por objeto e descartar resposta após troca de contexto ou fechamento, inclusive por Esc. | 226 testes de navegador/contrato, 22 cenários direcionados e dois casos adicionais de Esc passaram; rota direta por ID não tem admissão gerenciada no servidor. |
| Alterações do discovery | Abrir imediatamente, coordenar as leituras e vincular a confirmação de reprocessamento ao contexto revisado. | 230 testes de navegador/contrato, três cenários de página completa e seis testes finais do modal passaram; a rota da lista é direta, e carga na VM não foi medida. |
| Inventário — modal fechado | Evitar consultas de página que seriam descartadas quando o modal não está aberto; ao abrir, carregar normalmente. | 20 testes direcionados e dois cenários de criação na página completa passaram; carga na VM não medida. |
| Inventário — resposta e cursor | Validar IDs e cursor antes de substituir a página; preservar navegação anterior em falha. | 228 testes de navegador/contrato e dois cenários com API real em página completa passaram; não cobre todos os campos ou carga na VM. |
| Recuperação e invalidação dos painéis | Permitir reparo limitado com fila ocupada e enfileirar mudanças isoladas de wave/pipeline no escopo capturado. | Validada nesta entrega; não habilita leitores ainda não certificados. |
| 3 — timeline e previsão duráveis | Completar cobertura, consistência e desempenho antes de habilitar o leitor público. | Integração privada em `feature/ui-async-timeline-integration`: as revisões 132–143 instalam materiais, membership, owner, recibos, rótulos, ponteiros e closure v2 inativos; `1243ba5`/`8b5790e` isolam composição; `6c4e3c1`, `8a33892`, `ddaf73b` e `1a009c2` preparam escopo, referências, capacidade e lane; `84c1033`/`78035ce` persistem e verificam o DTO; `b8a9c3a`/`78d78dc` compõem e carregam o candidato público; `21431fa` registra comparação integral, `deebf81` protege a promoção repetida, `e6a916b` fecha tarefas/restores e `f711b4f` cerca o frescor. `73aa550` acrescenta rollout interno exato e reversível, ainda sem registro HTTP. `138e320`, `b758037`, `2e82cff`, `1a7535b` e `118e1b2` cobrem vazio, preenchido, forecast e múltiplas sources. Ainda faltam concorrência/carga e integração HTTP/UX explícita. Nenhum hook, rota ou reader público foi habilitado. |
| 4 — auditoria do plano completo | Conferir todos os requisitos, concorrência, reconexão, custo e comportamento no ambiente de uso. | Pendente; entregas parciais não equivalem à conclusão do plano. |

### Retomada da timeline durável

- A implementação experimental permanece separada em `feature/ui-async-recovery`;
  a integração `integration/ui-async-current-main` contém alterações locais
  não publicadas e não deve ser confundida com a `main`. A revisão instalada
  informada pelo operador está no schema 129. Não alterar recibos ou revisões
  já aplicados ao convergir as linhagens experimentais.
- Em 18/12, dois testes dirigidos da integração experimental passaram em
  SQLite em memória: rejeição de tabelas sem recibo e migração aditiva com
  preservação dos recibos e cursores existentes. Essa repetição usou a árvore
  de integração como encontrada, inclusive suas alterações locais; não é
  evidência do upgrade no PostgreSQL ou de compatibilidade com a `main` atual.
- Próximo gate: revisar a convergência a partir da `main` atual, testar os dois
  históricos em PostgreSQL descartável e comprovar o contrato e a carga da
  timeline antes de habilitar o leitor. Não instalar ou ativar na VM com base
  nessa verificação local.

Uma validação complementar executou o código real de leitura em página de
teste no Chromium, com sessão VIEWER, servidor HTTP e PostgreSQL descartável:
uma resposta de espera foi seguida de 404 para relatório ausente e da prévia
com permissão desconhecida após liberação de vaga. Não exercitou a página
completa, reconexão SSE, múltiplos usuários ou carga operacional.

Cada pacote deve delimitar escopo e exclusões, ser isolado sobre a `main`
atual, executar os testes pertinentes e registrar resultados e limitações.
Problemas que não impedem o aceite corrente ficam para uma entrega posterior.
Publicar somente com a autorização aplicável e acompanhar o ambiente após a
instalação; testes locais não comprovam desempenho ou recuperação em produção.

O teste do catálogo de backup cobre resposta de espera, preservação da seleção,
uma única solicitação de atualização e descarte de resposta após reabrir o
modal. Passaram 19 testes de navegador; não é uma medição de carga na VM nem
validação do inventário OCI real.

O acompanhamento de CSV executivo foi exercitado em 13 testes de navegador,
incluindo pausa com aba oculta, preservação do estado visível e retomada sem
novo POST de geração. Os dados de teste e as respostas da API eram locais.

## Evidências da entrega 1

- O resumo leve aguarda o bootstrap do escopo; tarefas com dependências
  pendentes cedem posição na fila. Atualizações concorrentes preservam a versão
  solicitada mais recente e impedem a publicação de uma preparação antiga.
- A primeira execução dos 16 cenários de concorrência teve 15 aprovações e uma
  expectativa incompatível com a preservação da solicitação nova. Após ajustar
  essa expectativa, o cenário falho passou em PostgreSQL; outros três testes de
  espera e resultado publicado passaram na mesma repetição.
- Quatro cenários adicionais passaram: bootstrap até publicação em SQLite e
  PostgreSQL, API autenticada e vagas compartilhadas PostgreSQL. Cinco testes
  Chromium verificaram apresentação de versões antigas e valores desconhecidos.
  Uma rajada local de 20 leituras de catálogos respeitou duas vagas globais; ela
  não é teste de carga sustentada nem representa a distribuição da VM.
- O hotfix do Kei já está na `main`. Este pacote não instala alterações na VM,
  não recria snapshots e não garante que todo atraso do resumo executivo será
  eliminado; é preciso observar a evolução e eventuais erros após instalação.

## Evidências da entrega 2a

- A timeline conserva somente o último resultado bem-sucedido do mesmo
  contexto; mudança relevante ou reconexão informa que ele pode estar antigo.
  O operador escolhe atualizar, sem disparar uma agregação pesada por evento.
- Passaram 35 testes de navegador e 216 testes de contrato da interface. As
  três falhas anteriores eram testes da entrada de projeto removida da fila;
  após alinhamento com a interface atual, a suíte completa foi repetida.
- A consulta de timeline existente ainda pode ser cara. Esta entrega não cria
  uma projeção durável, não prova carga sustentada e não altera a VM.

## Evidências da entrega 2b

- O modo opcional de disponibilidade usa uma consulta de existência com
  limite; a chamada legada mantém a contagem. Os botões compartilham a leitura
  em andamento, ignoram respostas de outra source e evitam releitura adiada
  enquanto a aba está oculta.
- Passaram dois testes da API em SQLite e PostgreSQL, 42 testes de navegador e
  216 testes de contratos da interface. Não são medição de carga sustentada,
  garantia do plano de execução na VM ou prova de que o cálculo integral da
  timeline seja leve.

## Evidências da entrega 2c

- As leituras paginadas usam as duas vagas existentes da aba; a página já
  carregada permanece visível e a espera é indicada. Uma leitura enfileirada
  aguarda a aba visível e é cancelada ao fechar ou trocar de seção.
- Passaram 118 testes Chromium do histórico e do coordenador. Quatro falhas da
  primeira execução foram reproduzidas na `main` e eram expectativas de uma
  fila filtrada por projeto; os testes foram alinhados à fila global existente
  e a suíte inteira foi repetida. Faltam integração autenticada ponta a ponta
  dessas rotas específicas e medição de carga sustentada em produção.

## Evidências da entrega 2d

- Após reconexão do fluxo de eventos, o histórico de pipeline da source
  selecionada é reconsultado pela mesma via coordenada. Sem source selecionada,
  essa releitura não é iniciada; eventos perdidos não são tratados como replay.
- Passaram 91 testes Chromium do coordenador e um cenário integrado local com
  sessão VIEWER, aplicação HTTP, PostgreSQL, SSE e publicação real; o cenário
  também simulou aba oculta e perda de rede. Não é medição de carga sustentada
  nem substitui a validação na VM.

## Evidências da entrega 2e

- A cada intervalo de 30 segundos o fluxo revalida a sessão, sem renovar sua
  expiração; sessão inválida ou erro na consulta encerram a conexão. O prazo
  efetivo também depende do tempo da consulta ao banco.
- Passaram dez testes de sessão e fluxo, um teste adicional verificando uma
  única consulta de leitura por revalidação e um cenário integrado com
  navegador autenticado e PostgreSQL que revogou uma sessão aberta.
- Cada conexão aberta gera uma consulta por intervalo. Não houve teste de
  carga sustentada ou medição da concorrência de abas na VM.

## Evidências da entrega 2f

- Leituras sobrepostas dos alertas de segurança compartilham a solicitação da
  aba; o fallback gerenciado aguarda as vagas globais PostgreSQL. Projeções já
  publicadas não ocupam a vaga legada. Alertas anteriores são preservados ao
  falhar, com aviso e horário de recebimento, não de geração dos dados.
- Um teste autenticado com PostgreSQL confirmou espera e retomada sob contenção;
  um cenário integrado adicional confirmou o comportamento em duas abas com
  HTTP real. A página de teste é sintética e injeta scripts com CSP desativada.
  Passaram também três testes de admissão, 121 testes de navegador e 216
  contratos de interface.
- O fallback ainda realiza a consulta durante a requisição; não se comprovou
  carga sustentada, custo da consulta em produção ou a página real completa.

## Evidências da entrega 2g

- As leituras gerenciadas de sessões, histórico, sessões ativas e auditoria
  aguardam as vagas globais PostgreSQL quando recorrem ao fallback; chamadas
  legadas sem esse parâmetro mantêm o contrato anterior. As três rotas com
  projeção de sessões não consomem vaga de fallback quando ela está disponível.
- Em PostgreSQL descartável, as quatro rotas e o resumo de segurança passaram
  pela espera e retomada com autenticação; sete testes de admissão passaram ao
  todo. Três testes HTTP adicionais verificaram a via de projeção em SQLite.
  Também passaram 30 testes de navegador e 216 contratos de interface.
- O fallback ainda executa a consulta no pedido; não foram medidos carga
  sustentada, custo em produção nem navegador autenticado ponta a ponta para
  todas as quatro rotas. A implantação no ambiente operacional é independente.

## Evidências da entrega 2h

- O catálogo de metadados é coordenado por aba e usa admissão PostgreSQL no
  modo gerenciado. Falha ou resposta incompleta preserva os dados anteriores;
  a atualização explícita não é repetida automaticamente e cancela apenas a
  leitura antiga deste catálogo. O contrato da rota legada permanece disponível.
- Passaram 105 testes de navegador, 216 contratos de interface e sete testes
  de admissão, incluindo o limite global no PostgreSQL descartável. Os testes
  de navegador simulam as respostas; não exercitam a integração real com OCI.
- O catálogo ainda é carregado integralmente. Cardinalidade, carga sustentada,
  integração autenticada completa e comportamento na VM não foram medidos.

## Detalhe de operação ativa

- A atualização da lista preserva a consulta ou o detalhe da mesma tarefa e
  mantém o foco no controle aberto; o detalhe é sinalizado como possivelmente
  desatualizado. Um novo clique é necessário para atualizá-lo. Ao sair do
  contexto ou retirar a tarefa da lista, a leitura pendente é cancelada.
  Não há novas chamadas automáticas nem alteração da admissão compartilhada.
- Passaram 95 testes Chromium do coordenador, sete testes direcionados repetidos
  após o último ajuste e 216 contratos de interface. As respostas dos testes de
  navegador são simuladas; não demonstram latência ou carga na VM.

## Integridade do histórico de taxa

- Resposta sem lista de amostras ou com metadados incompatíveis não é exibida
  como histórico vazio. Pontos inválidos são omitidos com aviso, sem converter
  valores ausentes em zero; zero numérico continua válido. A construção do
  gráfico é concluída fora da área visível antes de substituir o resultado
  anterior. A rota, as vagas e a política de atualização não foram alteradas.
- Passaram 16 testes Chromium do gráfico e 221 testes de contrato/API em
  SQLite; seis casos de PostgreSQL foram ignorados nessa execução. Respostas
  do navegador são simuladas e não comprovam carga ou latência na VM.

## Paginação de waves autenticada sob contenção

- Um navegador abriu 51 waves reais em duas páginas usando o coordenador da
  interface e uma sessão VIEWER validada pelo middleware da API. Com as duas
  vagas PostgreSQL ocupadas recebeu `202`, retomou após liberar uma vaga e
  recebeu duas páginas `200` sem duplicar a primeira. Uma segunda espera foi
  cancelada ao fechar o modal; também foram conferidos acesso anônimo e source
  incorreta. Os dados e as vagas eram do PostgreSQL descartável.
- O navegador usou transporte interceptado para encaminhar as requisições ao
  cliente ASGI autenticado, não uma conexão HTTP real nem a tela inteira em
  produção. O teste não comprova carga sustentada, custo na VM ou preparação
  durável da timeline; não altera a política de coordenação. Também passaram
  dez testes Chromium de paginação e 216 contratos de interface.

## Evidências da observabilidade da captura

- A métrica `capture_lock_upper_bound` agrega quantidade, soma e máximo por
  janela e tipo de preparação. Ela mede desde antes da primeira seleção geral
  ou prioritária que retorna registros bloqueados até o encerramento da
  transação, incluindo o tempo da seleção; não mede todos os locks nem a
  espera efetiva do Raiju. Outras fontes de lock, inclusive gravações no outbox,
  não são cobertas se nenhuma dessas seleções tiver retornado registros.
- Passaram 68 testes de worker/modelo SQLite e quatro cenários PostgreSQL de
  captura concorrente, commit tardio, medição e rollback. O consumidor real foi
  suspenso artificialmente em um teste; isso demonstra o mecanismo, não sua
  frequência ou duração em produção. Nenhuma alteração no bloqueio foi feita.
- Sem dados da VM não é possível atribuir os intervalos de despacho a este
  mecanismo. A decisão sobre reduzir transações exige outras medições e testes
  de captura, recuperação, consistência e impacto na transferência.

## Evidências da redução de diagnósticos finais

- O produtor Kei solicita retorno sem as verificações diagnósticas finais,
  explicitamente marcado `pending_checks_deferred`. Essas verificações não são
  usadas para selecionar ou executar trabalho; a captura, publicação e o
  checkpoint continuam na transação. Chamadores convencionais mantêm o retorno
  completo por padrão; omissão não significa que não há pendências.
- Passaram 87 testes de worker/modelo, um teste adicional de contrato do
  produtor após ajuste, 23 testes de telemetria/integração (quatro ignorados na
  execução SQLite), quatro cenários PostgreSQL de captura e publicação e três
  cenários de integração do worker em PostgreSQL descartável.
- A redução elimina as consultas da fase final para o produtor, mas outras
  operações ainda mantêm locks. Não há medição do efeito em produção nem
  garantia de recuperar a vazão: observar a telemetria e o Raiju após instalar.

## Evidências da sondagem de intervalos ociosos

- A classificação preserva a lógica existente, mas cada intervalo deixa de
  contar toda a junção quando basta encontrar uma correspondência. Ainda há
  uma consulta por intervalo; esta entrega não é uma timeline persistente.
- Passaram 40 testes de comportamento com PostgreSQL disponível. Um teste
  adicional com 50 mil itens e segmentos sintéticos comparou existência e
  contagem em casos com e sem correspondência e registrou os planos locais.
  No teste sem correspondência o plano usou índice de data; na VM a distribuição,
  os índices e o plano podem ser diferentes. Não houve teste de carga real.

## Evidências da leitura compacta da fila da timeline

- A leitura usa cursor em lotes de 256 e busca apenas wave, tamanho e expiração,
  mantendo o filtro e a ordenação SQL. O teste com 600 itens verificou totais
  e ausência de objetos ORM da fila; um caso intercalado verificou ordem entre
  waves e prioridades, em SQLite e PostgreSQL descartável.
- Passaram 48 testes de timeline com PostgreSQL disponível, além de três
  cenários direcionados de fila e ordenação. A previsão ainda percorre a fila
  inteira e pode formar muitos intervalos; não é projeção durável nem prova
  de memória limitada para a resposta, latência ou carga na VM.

## Evidências da leitura compacta dos segmentos

- A consulta busca apenas os campos usados pela união e usa lotes de 256,
  preservando ordenação, duração lógica e totais. Um cenário com 600 segmentos
  verificou que não foram materializadas entidades ORM dos segmentos e que os
  volumes e objetos da união foram preservados em SQLite e PostgreSQL.
- Passaram 51 testes de timeline com PostgreSQL disponível e nove cenários do
  contrato operacional. O histórico ainda é materializado em listas e a
  resposta pode crescer com os intervalos; não foi medida carga na VM.

## Evidências da união dos intervalos observados

- A união combina sequências ordenadas por source e início em vez de formar e
  ordenar outra lista com um dicionário por segmento. Casos de sobreposição,
  início igual, sources distintas e objeto retentado preservaram os totais.
- Passaram 54 testes de timeline com PostgreSQL disponível, e 21 cenários
  direcionados em SQLite (dez ignorados por exigirem PostgreSQL). Os dados
  originais por wave e os intervalos resultantes ainda são materializados;
  a solução não comprova memória limitada ou desempenho na VM.

## Evidências da reutilização de capacidade na timeline

- A resposta reaproveita o perfil e o backlog por source durante uma única
  consulta; leituras posteriores criam novo cache. Restantes dados e decisões
  continuam específicos da run. Isso não altera as chamadas do agendador.
- Passaram 34 testes direcionados com PostgreSQL disponível, incluindo duas
  runs com decisões diferentes, duas sources isoladas e duas requisições
  sucessivas. Alguns testes contam chamadas simuladas: não são medições da
  carga real, de consistência transacional global ou do desempenho na VM.

## Evidências das contagens agrupadas de restore

- Para as runs selecionadas pela timeline, duas consultas agrupadas substituem
  duas consultas por run. Waves agendadas com várias tarefas continuam contadas
  uma única vez; waves de outras runs não entram. As consultas consideram todas
  as waves da run, mantendo a semântica anterior, não apenas a página exibida.
- Passaram 37 testes direcionados com PostgreSQL disponível. Na primeira rodada,
  uma contagem de SQL do teste incluiu duas recargas ORM; após obter os IDs
  antes de contar, a suíte foi repetida. O plano e custo na distribuição da VM
  não foram medidos, e a mudança não altera o agendador de restores.

## Evidências do acompanhamento de discovery pontual

- O acompanhamento usa a coordenação por aba, descarta respostas ultrapassadas
  e mantém a última página válida em falha ou resposta incompatível, com horário
  local de recebimento. Esperas longas usam os avisos comuns de dois e cinco
  minutos; fechar ou trocar o contexto cancela a leitura. O coordenador não
  repete POST/DELETE; a liberação do draft ao fechar mantém o fluxo existente.
- Passaram 104 testes de navegador do componente e coordenador; após incluir
  o horário, os 13 cenários do componente foram repetidos. Também passaram três
  testes HTTP SQLite e 216 contratos de frontend. As respostas do navegador são
  simuladas; não houve teste autenticado ponta a ponta ou carga na VM.

## Prévia de importação coordenada

- A prévia adere às vagas compartilhadas no PostgreSQL e aguarda quando estão
  ocupadas. O navegador só repete o POST de prévia expressamente identificado
  após resposta `WAITING`; não repete criação nem confirmação.
- Durante revalidação ou erro, a última prévia do mesmo contexto pode continuar
  visível com horário de recebimento, mas não autoriza criação. Outra source,
  arquivo ou parâmetro não herda a prévia. Fechar ou trocar o contexto cancela
  a espera; aceite e relatório anterior são revogados em caso de falha.
- PostgreSQL descartável confirmou a disputa pelas vagas e o fluxo HTTP com
  operador, mas os cálculos foram simulados nesses testes. A coordenação limita
  concorrência, não torna a preparação durável nem comprova latência ou impacto
  sob carga na VM. A geração da prévia ainda pode ser custosa.
- Passaram três testes de admissão com PostgreSQL, 151 testes de navegador dos
  componentes e 43 da tela integrada. Também passaram 217 contratos locais
  (dois ignorados). Uma suíte adicional de servidor foi interrompida antes do
  término e não é considerada aprovação. Não houve validação na VM.

## Recuperação com fila ocupada e invalidação isolada

- A cada 32 versões há uma oportunidade de reparo no próprio turno ordinário
  do Root, respeitando o limitador temporal existente e sem consumir o turno
  reservado de custo. É uma oportunidade, não prazo garantido de recuperação:
  os turnos disponíveis e o avanço de versão também dependem da carga.
- Mudanças que chegam apenas como wave ou pipeline são enfileiradas para os
  pontos pertinentes quando pertencem ao escopo capturado. Não habilita
  leitores privados nem substitui validação e publicação independentes.
- Os testes focados exercitaram SQLite e PostgreSQL descartável, inclusive fila
  ocupada, prioridade reservada de custo e isolamento de source. A configuração
  do escopo no teste de isolamento foi simulada; a relação wave/pipeline/source
  foi consultada no banco real de teste. Não há medição de carga na VM.
- Passaram cinco cenários iniciais, dois de isolamento ampliado, seis de
  coalescência e concorrência e quatro de espera/publicação. Os dois testes de
  isolamento ampliado repetem cenários já incluídos entre os cinco iniciais.

## Base privada da referência da timeline

- Uma leitura independente percorre a chave primária original de objetos em
  páginas limitadas, inclusive registros de outras waves. O limite é aplicado
  antes de filtrar a wave, mas não garante o plano físico ou o I/O do banco.
  São retidos apenas agregados e marcos necessários, sem chaves ou credenciais.
- O checkpoint valida geração, execução, wave, progresso e tamanho; a leitura
  admitida compartilha o orçamento de tempo e bytes do Root. Isto prepara um
  componente reutilizável, mas ainda não agenda nem persiste a comparação.
- A fronteira de IDs não protege contra alterações, exclusões, reatribuições ou
  inserções com IDs anteriores. É obrigatória uma barreira de mudança completa
  antes de aceitar a comparação; esta entrega não habilita nenhum leitor ou
  promoção nem é um teste de carga da VM. Uma tabela muito grande pode exigir
  muitas páginas mesmo quando apenas uma wave é comparada.
- Passaram seis testes da referência, dois testes adicionais em transação
  somente leitura e quatro testes dos pontos existentes, com SQLite e
  PostgreSQL descartável. Não cobrem concorrência entre páginas nem o custo de
  percorrer o inventário completo em produção.

## Barreira opcional para campos adicionais da timeline

- O componente privado reconhece ou instala, apenas com orçamento explícito de
  transação e em PostgreSQL, um hook complementar para três timestamps de objetos
  ausentes do contrato anterior. Não há chamada automática, migração ou rota
  que instale o hook; esta entrega não altera o banco operacional.
- Dez testes PostgreSQL verificaram os três campos, isolamento entre sources,
  instalação idempotente, rejeição de hook desconhecido/desabilitado, ausência
  de admissão e rollback. Uma instalação tentou obter lock com outro escritor
  ativo, desistiu e depois foi executada no banco descartável sem contenção.
  Outros cinco testes cobriram o kernel de epochs existente.
- O hook não comprova cobertura de alterações anteriores à instalação, nem
  substitui ancoragem, inscrição, replay e fechamento completo. Seu custo por
  escrita e o efeito sobre Raiju não foram medidos: não ativar em produção até
  validar desempenho e o protocolo completo. Nenhum leitor foi promovido.

## Candidata à âncora da barreira

- O componente privado pode capturar a identidade do hook e da função antes
  de começar a inscrição de um fechamento. Depois, compara essa identidade e
  os identificadores da execução com um recibo real de fechamento inalterado.
  Hook substituído, função recriada, fechamento já iniciado, execução ou
  geração incompatível não devem validar a candidata anterior.
- A candidata ainda não é persistida nem vinculada atomicamente ao início do
  fechamento; uma candidata isolada não constitui prova, nem autoriza leitor
  ou promoção. Também não foi comprovado bloqueio de toda alteração concorrente
  da função após a verificação. Permanecem necessários a persistência segura,
  a cerca completa, validação da cobertura e medição de impacto operacional.
- Passaram 11 testes da barreira e 30 de fechamento no PostgreSQL descartável.
  Um dos cenários usa o fechamento real e altera um objeto depois do recibo;
  outro simula o estado do fechamento para exercitar identidades e substituição
  do hook e da função. Esses testes não cobrem carga nem certificam o leitor.

## Cache das publicações por projeto

- Uma publicação de operações, auditorias, operações ativas ou fila de
  discovery invalida apenas respostas concluídas do projeto correspondente;
  a visão global tem escopo próprio. Leituras em andamento continuam intactas.
  Os caches globais de transferência e observabilidade mantêm seu tratamento.
- A invalidação indevida de outro projeto foi reproduzida antes da correção.
  A regressão isolada sobre a main teve 317 aprovações e um skip em testes de
  navegador e contratos. Respostas de navegador são simuladas; o resultado não
  mede carga nem SSE no ambiente operacional. Nenhuma migração é necessária.

## Publicação durante leitura já iniciada

- Uma publicação adiada não atualiza o indicador de sincronização apenas por
  ter sido agendada. A confirmação ocorre após a leitura, desde que a aba e o
  contexto ainda correspondam. O erro foi reproduzido em navegador; passaram
  77 testes relacionados e 57 foram excluídos nessa seleção local.
- Os detalhes de resumo e waves do projeto também aguardam leituras
  compartilhadas anteriores antes de buscar a publicação nova, preservando a
  seleção. A regressão relacionada teve 76 aprovações e 56 exclusões em
  Chromium local, com respostas simuladas e sem medição de carga na VM.
- Após os ajustes de cache compartilhado, contexto e visibilidade, a regressão
  completa do arquivo de coordenação passou com 128 testes Chromium. Os dois
  cenários autenticados com PostgreSQL e SSE locais também passaram novamente,
  com e sem falha injetada no navegador. Eles não medem carga de produção e o
  snapshot do cenário SSE continua preparado diretamente pelo teste.
- Para operações, auditorias, operações ativas e discovery, uma publicação
  que encontre uma requisição compartilhada já em andamento aguarda seu fim
  sem ocupar uma vaga do despachante SSE. Então descarta somente essa entrada
  antiga e inicia uma leitura nova; eventos repetidos são agrupados e trocar
  de projeto impede leitura no contexto anterior. O cenário antigo foi
  reproduzido, e passaram testes de sucesso, falha, publicações sucessivas,
  mudança de projeto e independência de outro painel. A seleção de regressão
  teve 58 aprovações e 55 exclusões antes do último teste isolado adicional.
  Em seguida, o tratamento foi estendido a transferência e observabilidade
  globais, sem descartar a publicação quando muda o projeto selecionado.
  A espera também foi estendida a resumo, waves e histórico de pipeline por
  source, cancelando a releitura se a source ou o projeto mudar. Seis cenários
  reproduziram o problema e passaram após a correção; a regressão relacionada
  teve 66 aprovações e 56 exclusões em Chromium local. A seleção e as respostas
  foram simuladas, sem medir carga na VM.
- Publicações posteriores podem acrescentar consultas compartilhadas à mesma
  espera, sem iniciar a releitura antes de todas as consultas observadas
  terminarem. A corrida foi reproduzida antes da correção; 13 testes
  direcionados e 67 casos relacionados passaram, com 56 exclusões na última
  seleção. Não representa concorrência ou latência da VM.
- Uma troca de projeto ou source cancela a espera antiga mesmo se a seleção
  retornar ao valor anterior antes da consulta terminar. O teste reproduziu a
  falha; os painéis globais permanecem independentes da troca de projeto.
  A regressão relacionada passou com 69 testes e 56 exclusões no navegador.
- Essa correção foi incorporada à integração experimental; a seleção
  relacionada passou nela com 67 testes e 59 exclusões em Chromium local.
- Uma publicação adiada sobrevive à aba oculta e espera a volta da
  visibilidade, tanto se a consulta compartilhada termina enquanto oculta
  quanto depois da retomada. Troca de projeto durante essa espera a cancela.
  O problema foi reproduzido e corrigido; 70 testes relacionados passaram e
  59 foram excluídos em Chromium local. A carga na VM não foi medida.
- Uma publicação recebida durante uma leitura que falha não deve ser perdida:
  a releitura é agendada para depois do backoff, sem consulta paralela nem
  repetição imediata. O cenário foi reproduzido antes da correção e passou
  depois, assim como os testes direcionados de coalescência e cancelamento.
  O backoff e o evento foram simulados em navegador; a regressão completa do
  coordenador passou com 108 testes Chromium. Não é medição de carga na VM.
- Publicações recebidas após a falha, mas antes do término do backoff, também
  preservam uma única tentativa sem estender o temporizador. Reset cancela a
  espera; atualizações comuns não iniciam novos temporizadores. O problema foi
  reproduzido e corrigido, e 47 testes relacionados passaram no Chromium local;
  os 62 demais casos foram excluídos dessa repetição.
- Se outro componente preencher uma entrada concluída do cache durante o
  backoff, a tentativa agendada invalida novamente somente o escopo afetado;
  o callback é descartado ao resetar e preservado durante suspensão da aba.
  A corrida foi reproduzida em navegador e, após a correção, 54 testes de
  publicação, backoff, visibilidade e escopo passaram; 55 foram excluídos.

- Uma regressão adicional exercitou autenticação VIEWER, leitura persistida
  real de operações, publicação PostgreSQL e SSE até a releitura no Chromium.
  A primeira tentativa com o leitor real revelou que o cenário de teste criava
  uma versão futura inválida; depois de corrigir os dados da fixture, o teste
  passou. A tela é sintética e o snapshot é preparado diretamente pelo teste;
  isso não valida produção nem o gerador completo dos dados de operações.
- A mesma cadeia foi repetida com e sem falha transitória simulada depois da
  primeira resposta: os dois cenários passaram e a publicação levou à nova
  leitura após o backoff. O snapshot segue preparado pelo teste; o erro é
  injetado no navegador, não no servidor nem na rede real.
- Outro cenário confirmou que uma publicação recebida durante leitura
  compartilhada leva à consulta posterior da versão nova com autenticação,
  API, SSE e PostgreSQL locais. A entrada de cache e o snapshot foram
  preparados pelo teste; o cenário não mede carga nem valida o cache real do
  navegador de ponta a ponta.

- Nos painéis operacionais que usam o leitor compartilhado, uma publicação
  durante a leitura agenda uma única releitura posterior, após invalidar o
  cache do escopo, sem abrir consulta paralela. Reset, suspensão ou troca de
  contexto cancelam essa releitura.
- O cenário original foi reproduzido antes da correção. Sobre esta branch
  isolada, 20 testes direcionados passaram e um foi ignorado. Na integração,
  os mesmos dois arquivos de implementação foram exercitados na regressão de
  321 testes, com um skip; os navegadores usam respostas simuladas. Não há
  prova de entrega SSE, carga na VM ou cobertura dos demais consumidores.
- A regressão independente de pipeline também passou com Chromium, HTTP/SSE
  autenticados e PostgreSQL descartável, incluindo reconexão e revogação da
  sessão. Outro teste suspendeu a primeira resposta de operações, publicou um
  novo snapshot no PostgreSQL e confirmou que o SSE real levou a exatamente
  uma releitura posterior com o valor novo. Esse segundo usa HTTP local e uma
  rota de snapshot sintética, sem autenticação; não mede carga operacional.
- A mesma corrida também passou em Chromium contra a rota HTTP real de
  operações e SSE autenticado como VIEWER, com PostgreSQL descartável; a
  seleção do snapshot foi substituída por uma consulta de fixture ao banco.
  Isso não valida as regras completas de promoção da projeção nem carga na VM.
- O coordenador de contexto descarta releituras pendentes quando a chave mudou,
  sem transformá-las em consultas do projeto novo. Seis cenários de navegador
  e 216 contratos passaram nesta branch; o transporte foi simulado.
- A revisão dos outros dois consumidores do mesmo coordenador também cobriu
  mudança do filtro de tarefas e da source dos eventos. Seis cenários de
  contexto/coalescência passaram no Chromium com respostas simuladas.
- Após reunir as três correções na branch isolada, a regressão completa de
  navegador, contratos de frontend e escopo global teve 324 aprovações e um
  skip. Os testes de navegador usam respostas simuladas; a validação de SSE
  local descrita acima é complementar, não uma medição operacional.

## Ajuste da coordenação ao cache real

- Leituras com `AbortSignal` não compartilham `apiReadCache`: a espera por uma
  consulta independente foi retirada. A entrada antiga é invalidada ao terminar
  somente se não tiver sido substituída; a seleção é revalidada e o indicador
  só confirma dados concluídos no contexto atual.
- Na candidata independente passaram 130 testes de navegador e 246 contratos
  e testes de roteamento (cinco casos PostgreSQL não executados nessa rodada).
  O teste anterior de roteamento misturava progresso puro com mudança de tempo
  usada pelo relatório de conclusão; os cenários foram separados sem alterar
  as regras do backend. O fanout conservador ainda pode ser otimizado em outra
  entrega, preservando o consumidor de conclusão.
- A repetição posterior do arquivo de cache com PostgreSQL local habilitado
  passou nos 12 casos, incluindo os cinco que haviam sido ignorados.
- A validação autenticada com HTTP, SSE e PostgreSQL locais também passou usando
  a implementação real de `api`: uma resposta antiga ficou retida enquanto a
  publicação nova atualizou o painel. A retenção foi controlada pelo teste; não
  é uma medição de carga nem uma implantação em produção.

## Prévia da auditoria profunda por source

- A prévia usa a coordenação local de leituras longas e é cancelada ao mudar
  a source ou o projeto. A confirmação só pode enviar o POST para o contexto
  que produziu a prévia; alternar e voltar ao contexto também invalida a ação.
  Resposta de outra source é recusada e cliques simultâneos não repetem o POST.
- Passaram 352 testes de navegador e contratos, e o contrato de enfileiramento
  sequencial do backend passou separadamente. O navegador e respostas da prévia
  foram simulados nos cenários novos. A rota não tem admissão gerenciada no
  servidor; cancelar no navegador não garante interrupção do SQL em andamento.

## Confirmação da criação automática de waves

- A prévia e a confirmação guardam source, projeto, modo e parâmetros do
  formulário. Troca de contexto, mudança dos parâmetros ou alternância do
  método antes da confirmação impede o POST; pedidos simultâneos são coalescidos.
- Passaram 237 testes de contratos e navegador, mais três verificações
  direcionadas com o rascunho e o interceptador reais da tela. O transporte
  dos novos cenários foi simulado; não há medição de carga na VM.
- O contrato existente de registro das configurações de criação passou em
  oito cenários SQLite/PostgreSQL. A suíte HTTP mais ampla foi interrompida
  sem resultado e não deve ser considerada aprovada nesta entrega.
- A prévia ainda é uma consulta ao vivo e não congela o inventário de outros
  usuários. O servidor continua responsável por validar a criação ao recebê-la.

## Cancelamento coordenado das prévias de waves

- O interceptador de prévias preserva o cancelamento do leitor ao propagar seu
  sinal ao transporte, inclusive quando já cancelado. O reset do rascunho e o
  limite de tempo continuam independentes; operações que não são prévias não
  têm seu sinal substituído. A coordenação da aba libera sua vaga mesmo se o
  transporte não responder; isso não prova interrupção do SQL no servidor.
- Passaram 241 testes de navegador e contratos, além de três cenários dirigidos
  que combinam o interceptador e o coordenador reais. Respostas foram simuladas.
  Uma regressão adicional do modal de remoção falhou na montagem tanto na
  candidata quanto na `main`: o teste não carregava o coordenador exigido. Ao
  incluí-lo, outros cenários precisaram ser adaptados à nova política de retry;
  essa suíte não é considerada aprovada nesta entrega.

## Atualização da lista após alteração confirmada

- Após salvar ou remover uma configuração de wave, a leitura da lista tem
  prazo de 15 segundos, inclusive durante espera de admissão. Falhas não
  repetem a gravação confirmada: a tela informa o resultado, libera a
  atualização manual e mantém bloqueadas ações sobre a lista não confiável.
  As leituras comuns preservam a política existente de tentativas coordenadas.
- As suítes de navegador e contratos passaram em 269 cenários; duas verificações
  adicionais confirmaram o bloqueio de ações sobre a lista antiga. Os testes
  usam respostas simuladas e não comprovam cancelamento do SQL no servidor.
  Os testes anteriores do modal passaram a carregar o coordenador real.

## Integridade da lista de operações ativas — em validação

- A candidata recusa respostas sem lista válida, em vez de interpretá-las
  como ausência de operações; preserva o último resultado e seu detalhe no
  mesmo contexto. Uma lista vazia válida continua indicando ausência de trabalho.
- A mensagem de preservação só é exibida se o elemento que recebeu os dados
  anteriores ainda estiver conectado. Não acrescenta consultas ao backend.
- Onze cenários direcionados passaram em Chromium com respostas simuladas,
  incluindo uma resposta no limite atual de 20 tarefas e 20 pesquisas;
  218 contratos e verificações de escopo global passaram, com um skip. A
  regressão ampliada do coordenador e do contexto global passou em 143 testes
  de navegador. Esses testes não medem carga operacional nem comprovam a
  atualização dos dados na VM.
- A comparação local entre API e projeção persistida também passou com 30
  tarefas e 30 pesquisas na fixture, retornando no máximo 20 de cada tipo;
  o banco usado nesse teste foi SQLite descartável, não a VM operacional.

## Integridade da fila de discovery — em validação

- Respostas sem coleção válida, com mais de cinco itens ou com IDs de job ou
  source inválidos não substituem o último resultado conhecido. Uma coleção
  vazia válida continua representando fila vazia; o foco não altera o escopo
  global da consulta. Nenhuma leitura adicional é introduzida.
- O caso de ID inválido foi reproduzido antes da correção. Depois, 13 testes
  de navegador passaram com dados simulados, incluindo o limite de cinco jobs,
  o contexto global e o foco preservado; 218 contratos passaram e um foi ignorado. Os testes
  não certificam todos os campos ou carga na VM.
- A comparação do leitor de discovery com checkpoints, foco e histórico
  limitado passou em SQLite local; não representa volume ou carga operacional.

## Integridade da fila de auditorias — em validação

- A candidata verifica a coleção, o estado global de pausa e as identidades
  antes de apresentar a resposta. Em falha preserva a lista anterior e
  desabilita o botão de pausar/retomar até outra leitura válida, inclusive
  quando a resposta recuperada é idêntica à anterior. O texto inicial indica
  carregamento, não fila vazia. Não cria consultas extras.
- O botão ativo após uma leitura inválida foi reproduzido antes do ajuste;
  depois passaram 14 testes Chromium com respostas simuladas e 218 contratos,
  com um skip. Não é prova de atualização ou carga na VM.
- Três testes da projeção de auditorias passaram em SQLite descartável,
  incluindo comparação de resposta e preservação do snapshot; não validam
  concorrência ou desempenho no PostgreSQL operacional.
- A inicialização da página completa também passou no Chromium com respostas
  simuladas, incluindo o contrato correto da fila de auditorias.

## Fence nativo de tarefas e restores — em validação

- O commit técnico `e6a916be6461af6d8e9cfa16ef17eba2f715d045`
  instala na revisão 143 um namespace v2 vazio e expand-only para o fechamento
  por source. O namespace v1 permanece intocado; migração, startup e rotas não
  instalam hooks, não iniciam trabalho e não habilitam leitor ou scheduler.
- `tasks` e `restore_attempts` entram nas duas passagens originais com owner e
  wave revalidados individualmente. Sources da mesma geração usam somente uma
  consulta de coordenação nas tabelas pequenas de jobs/receipts antes de selar
  o epoch global; nenhuma tabela operacional é usada nessa barreira.
- O compositor privado reutiliza a cobertura v2 e não reenfileira as mesmas
  identidades por wave. O modo experimental anterior com replay explícito foi
  preservado e seus cinco testes PostgreSQL passaram em 366,64 s.
- O gate PostgreSQL global com duas sources, filas READY, quatro tentativas e
  três tarefas passou em 162,59 s, com três comparações contra o legado e sem
  promoção pública. O fence original passou em 14 cenários PostgreSQL
  (570,24 s); 72 testes adjacentes passaram com 23 skips PostgreSQL esperados;
  as migrações 142/143 passaram em oito cenários PostgreSQL (140,32 s).

## Frescor protegido da timeline privada — em validação

- O commit técnico `f711b4fc9b5000c83c6495bce5ac69d4dee1c702`
  impede promover ou carregar um ponto privado enquanto houver uma identidade
  nova aguardando aplicação pelo Root ou um sinal raw pendente nas sources do
  escopo. A verificação ocorre antes e depois da montagem; uma mudança que
  chega durante a leitura encerra o caminho como indisponível, sem devolver o
  envelope anterior como se ainda fosse atual.
- A coordenação continua limitada: cada verificação usa uma sondagem por
  prefixo de tenant no inbox Root e uma única sondagem raw com as sources
  congeladas, incluindo o owner global. Um teste com cem sources confirmou o
  mesmo número de consultas usado por uma source; não há consulta por source,
  varredura de tabela operacional ou reparo disparado pelo leitor.
- Trinta testes focados passaram em 2,89 s. A regressão adjacente terminou com
  50 aprovações e quatro skips PostgreSQL esperados em 19,90 s. O gate real
  PostgreSQL com duas sources, tarefas e tentativas passou novamente em
  174,43 s. Reader público, rota HTTP e scheduler continuam desabilitados; os
  próximos gates são rollout reversível e ensaio de concorrência/carga.

## Rollout interno reversível da timeline — em validação

- O commit técnico `73aa550dd3ab2490437cd46e233b186f389bdbdf`
  acrescenta um gate interno exato para os escopos global, source, execução e
  projeto. A política nasce OFF, não herda flags entre tipos de escopo e só
  ativa depois de reler o mesmo ponteiro, owner e material frescos dentro da
  transação administrativa curta.
- A leitura protegida revalida a política e a geração depois de montar o DTO;
  troca concorrente de flag ou prova termina como indisponível, sem resposta
  mista nem fallback legado. A despromoção grava o OFF exato sem depender de
  candidato, receipt ou material ainda legível, preservando rollback imediato.
- O módulo não foi registrado no catálogo genérico, na rota `/api/flight-board`
  ou no scheduler. Trinta e cinco testes focados passaram em 3,04 s; a
  regressão adjacente terminou com 55 aprovações e quatro skips PostgreSQL em
  23,56 s. O gate PostgreSQL global com duas sources executou promoção, leitura
  e rollback e passou em 168,71 s. Permanecem pendentes o ensaio de
  concorrência/carga e a integração HTTP/UX controlada.

## Timeline — concorrência fora da transação Root

- `36e656699637d9113d1d1584620edd840c987223`: o primeiro ensaio independente revelou que a
  leitura exigia admissão de escritor. A consulta de uma lane concluída da
  mesma versão agora valida o checkpoint sem essa admissão. A comparação
  final usa o ponteiro originalmente autorizado, sem redefinir a referência.
- PostgreSQL 16 descartável, duas sources: três rodadas de oito conexões
  READ ONLY retornaram o mesmo DTO do legado. Máximo observado de 538 ms
  no payload; 936 comandos SQL no total, incluindo configuração e leitura
  de estado. Outra conexão mudou o ponteiro após autorização e a leitura
  recusou o resultado. Ensaio completo: 174,42 s. Regressão: 102 passaram,
  20 ignorados. Faltam volume representativo, carga sustentada e HTTP/UX.
  Nenhum leitor público ativado.

## Timeline — orçamento de consultas

- `6187ded4effebc824126da948a6dcd1504bb8b5f`: reutilização do escopo autorizado e do manifesto
  validado somente dentro da leitura. Revalidação integral do owner ao final.
- PostgreSQL 16, mesmo cenário de 3 × 8 leituras: 792 comandos em vez de
  936 (33 contra 39 por leitura, incluindo preparação). Máximo de 490 ms
  contra 538 ms em um ensaio, sem inferir ganho sustentado. Teste completo:
  176,48 s. A verificação extra do tipo e ID do escopo foi adicionada após
  iniciar esse ensaio e coberta na regressão local (104 passaram, 20 skips).
  Rota pública inalterada.

## Timeline — pressão e integração HTTP opt-in

- `e98b4b009386c3771ef121eb360583ed1d4eaaba`: teste com RAIJIN_TEST_FLIGHT_PRESSURE=1 em PostgreSQL 16
  descartável, duas sources, oito leitores e lock consultivo Root ocupado:
  1.254 leituras em 60,22 s; p50 374 ms, p95 471 ms, máximo 800 ms.
  Desativação concorrente impediu a entrega. O teste completo levou 239,14 s.
  Essa medição antecede o filtro de divergência posterior e o adaptador HTTP.
- A rota usa a publicação somente com flag exata e captura ALL saudável.
  Sem promoção continua o fluxo legado; publicação ausente retorna 503.
  Regressão com HTTP em memória e DTO simulado: 137 passaram, 81 skips
  incluindo Chromium ausente. Pendentes: navegador, integração HTTP com
  publicação PostgreSQL real, escala representativa e operação do produtor.
  Nenhuma ativação automática ou publicação na main.

## Timeline — renovação de itens em cópia

- `c7c72856c03fdc146398928acf6aeddd568c9fa5`: antes de calcular a lane, validar a extensão
  isolada de prazo do item LEASED. Não ignorar captura nem congelar a revisão.
  A previsão ainda rejeita mudança de prioridade, tentativa, prazo do restore,
  identidade, estado ou evidência incompleta.
- 85 testes locais passaram. PostgreSQL 16 descartável: uma source READY,
  outra LEASED com três extensões e três avanços de cópia na mesma geração;
  24 turnos compartilhados, 92 etapas privadas, 16,029 s, 7.579 comandos.
  Comparação com legado e 24 leituras concorrentes (máximo 418 ms) passaram.
  Banco descartável removido. Não mede carga real nem cobre atualização
  conjunta da tarefa RUNNING, novas reservas ou conclusões com segmentos.

## Timeline — renovação conjunta de tarefa e item

- `29d364479f8016858509d3e39b87de81e01fe207`: uma extensão de tarefa TRANSFER_CONTINUOUS
  saudável atualiza o vencimento sem refazer o resumo da wave. Compara a
  representação persistida, incluindo a assinatura do relatório. Mantém
  atualizações de operações em andamento, observabilidade e alertas.
- Regressão: 118 aprovados e um ignorado. Teste de relógio verificou os
  dois vencimentos e ausência de recomposição do resumo. PostgreSQL 16
  descartável: três renovações conjuntas de tarefa, item e progresso da cópia
  na mesma geração. 24 ciclos compartilhados, 96 etapas privadas, 14,797 s
  e 7.601 comandos. Equivalência com legado e 24 leituras de até 371 ms.
  Banco descartável removido. Continuam pendentes novas reservas, conclusões
  com segmentos, carga real, autenticação e implantação.

## Timeline — data da previsão e recuperação no modal

- `e6e49de6f3682d667c9f8440a589b32618f26c7f`: metadados HTTP ligados à resposta exata, com
  versão, estado e data de publicação separados do relógio de renderização.
  A resposta legada usa generated_at. A reabertura do mesmo escopo preserva
  a origem do dado. Retomada e retry passam pelo controle do modal para
  manter o estado do botão, a deduplicação e os avisos de mudança.
- Chromium real com API simulada: 169 testes da timeline e do coordenador
  passaram, mais um teste com a função api real e cabeçalhos simulados.
  Não comprova SSE autenticado, novas reservas e conclusões sob carga ou
  implantação na VM. Não promove nenhum leitor.

## Timeline — publicação e reconexão autenticada

- `cea2ffd66c8261d55183850eb8faeee9f21e0ea1`: aviso transacional restrito ao leitor habilitado
  no escopo exato, sem atualização geral nem consulta automática da timeline.
  Quatro testes Chromium de escopo e ressincronização e 24 testes de
  publicação/leitura passaram.
- Chromium, PostgreSQL 16 e servidor HTTP locais: sessão VIEWER autenticada,
  interrupção de rede, mudança de wave durante desconexão, gráfico anterior
  preservado, dois pedidos manuais simultâneos atendidos por uma leitura.
  Revogação encerrou o fluxo e a API retornou 401. Sem aviso no rollback,
  para leitor desativado ou no modal de escopo diferente. Banco removido.
- A consulta autenticada usou o leitor legado; a emissão por escopo habilitado
  foi testada em separado, sem ativação automática. Faltam promoção com
  dados reais sob carga, novas reservas/conclusões e validação operacional.

## Timeline — carga e invalidação por despacho

- `a1d8f095f58db4d23039e4f222ebf9ce7d75b2d3`: PostgreSQL 16 descartável, duas sources e duas
  waves, 8 leitores por 60 s, transações somente leitura e lock consultivo
  do produtor ocupado. Antes/depois da validação em lote: 33 → 29 comandos
  por leitura (792 → 696 em 24 leituras); 1.491 em 60,19 s → 1.679 em
  60,15 s; p50 321 → 284 ms, p95 372 → 331 ms, máximo 435 → 423 ms.
  Contrato físico: quatro comandos, rejeita índice parcial, reordenado ou
  com coluna incluída em lugar de chave. Banco temporário encerrado.
- Após cada rodada, uma reserva e abertura de segmento em outra transação
  durante a montagem do DTO impediram devolver o ponto antigo. Saldo
  mantido na reserva (40 bytes), zerado após conclusão. Sem alteração
  da política de promoção. Estes testes não simulam tráfego contínuo de
  gravações durante o minuto de carga nem demonstram que a preparação
  converge sob novas reservas e conclusões sucessivas. Faltam escala e VM.

## Timeline — HTTP PostgreSQL e controles independentes

- `6e1a1fdd7455db0a419486f2db2810ebb4a37fc5`: PostgreSQL descartável,
  requisição ASGI com sessão de leitura injetada, sem autenticação real:
  controle com 90 s de atraso retorna 503 e Retry-After 5; após recuperação,
  200 com JSON integral, versão e no-store, sem admissão legada. Ensaio
  completo em 127,83 s, incluindo 24 leituras (máximo 335 ms, 792 comandos).
- Chromium: 15 testes de totais, disponibilidade e retomada passaram em
  9,13 s. Fila global e origem mantêm respostas distintas e agrupam uma
  rajada em uma consulta e uma atualização por contexto. Os testes usam
  trechos reais do HTML com API simulada. Faltam produtor automático,
  escala representativa e validação autenticada integrada.

## Timeline — avanço privado por unidade admitida

- `561e72e9389db8188855b4403901143aa76083f4`: aguardar um ciclo sem
  processamento compartilhado deixou a geração na admissão após 500 ciclos
  (515,91 s no ensaio completo). Em vez disso, um pedido interno explícito
  pode avançar uma única fase limitada pelo orçamento, com admissão de
  manutenção e tentativa não bloqueante do lock Root. Revisão divergente
  retorna STALE, geração substituída ou concluída retorna INACTIVE. Nenhum
  heartbeat artificial, alteração da revisão pública ou ativação automática.
- PostgreSQL 16 descartável: duas sources, lock ocupado retorna BUSY sem
  progresso, depois referências, capacidade, lane, DTO e verificação até
  DONE na mesma revisão. Comparação, publicação de teste e recuperação
  HTTP passaram. 24 leituras com oito leitores, máximo 499 ms, 792 comandos;
  teste completo 128,67 s. Regressão fora do sandbox: 153 passaram, 14
  ignorados em 117,75 s; a cópia presa no sandbox foi encerrada.
- A preparação inicial, o pedido de geração, as chamadas sucessivas,
  a comparação e a promoção ainda são conduzidos pelo teste. Falta
  coordenar isso com trabalho normal e invalidações frequentes, garantir
  progresso sem monopolizar o Root, medir em escala e validar autenticação
  integrada. Não ativado em produção.

## Timeline — janela do produtor

- `edcfe2b5d72aeaf9fee9f051f79104186d5153ea`: Kei aceita explicitamente
  uma geração privada já admitida, por até 128 transações e sem iniciar
  nova etapa após o orçamento. Uma transação já iniciada pode ultrapassá-lo.
  A cada unidade volta a verificar manutenção, recursos, revisão, pendências
  de entrada Root e lock. Ao ceder, não rearma a janela automaticamente.
  Sem geração informada não há sondagem adicional. 76 testes locais passaram,
  7 ignorados. PostgreSQL 16, duas waves, admissão de recursos simulada e
  preparação inicial externa: 10 s não bastaram. Em janela de 30 s, foram
  81 unidades em 19,82 s, 15,20 s e 7.972 comandos na fase flight_scope,
  0,13 s de agendamento. Oito leitores: 24 leituras, máximo 389 ms.
- Não aumentar o orçamento padrão de 2 s. Ainda falta permitir continuidade
  entre janelas mesmo com avanço de revisões não relacionadas, sem aprovar
  dados divergentes, reduzir o custo das referências e medir com carga real.
  Não há promoção ou agendamento automático em produção.

## Timeline — memória dos contratos de armazenamento

- `eb0f5c2934ec66dd7ff6a052145d5ceb977ef81e`: os caches de validação
  das referências de objetos, tentativas e tarefas retêm no máximo uma
  transação ou savepoint por conexão e cache. Testados rollback parcial,
  dez reutilizações e rejeição de coluna incompatível. Regressão local:
  87 aprovados, 35 ignorados. PostgreSQL descartável: 81 etapas, 20,41 s
  na janela de teste, 7.990 comandos da preparação (+18), 24 leituras,
  máximo 386 ms, mesmo resultado. Não é evidência de ganho de velocidade.

## Timeline — retomada com orçamento padrão

- `0078d8fab4c553c75bc7e61480515e46b6806021`: cinco ciclos comuns
  registraram só controle, operações de manutenção e rotação dos diretórios.
  Durante a passagem explícita para trabalho compartilhado, sondagens vazias
  preservam a revisão sem dispensar a contabilização ou o heartbeat. Fora
  desse caminho a rotação normal continua inalterada. Até 32 janelas, 128
  unidades privadas no total, retorno antecipado conforme custo observado.
  O limite de 2 s controla o início de etapas, não cancela uma etapa em curso.
- PostgreSQL descartável: 81 etapas intercaladas com 16 ciclos compartilhados
  na revisão 187, 37,49 s totais, 7.990 comandos privados, 24 leituras
  (máximo 1,028 s). Alterar uma source avançou a revisão e impediu promoção
  da versão antiga. Um sinal raw bloqueado não foi perdido e foi aplicado
  após liberação. Regressão local: 121 aprovações e 35 testes ignorados.
- Ainda sem agendamento público. A retomada cobre ciclos vazios, não
  progresso sob mutações contínuas; faltam invalidação seletiva comprovada,
  escala representativa, autenticação integrada e operação do produtor.

## Timeline — notificações equivalentes da fila

- `35cc32497393a6a9644f0412fd5f72b90d3057a3`: a janela privada cede ao Kei quando há entrada
  pendente. Somente páginas integralmente equivalentes de itens READY da
  mesma source, sem retry, bootstrap ou recibos raw, podem preservar a
  revisão. O pacote projetado inteiro é comparado, com reconhecimento,
  espelhamento e orçamento normais. As janelas continuam limitadas.
- PostgreSQL 16 descartável: três alterações de motivo entre transações,
  14 ciclos compartilhados, revisão 187 preservada e 83 etapas privadas
  (16,389 s de processamento, 7.992 comandos). 24 leituras, máximo 545 ms;
  alterações de source e prioridade avançaram a revisão. Regressão local:
  125 aprovados, 35 ignorados. Banco temporário encerrado.
- Não resolve mudanças contínuas de bytes, reservas ou conclusões.
  Ainda é preciso reduzir o custo de preparação e validar sob carga real
  antes de habilitar o processamento ou a leitura em produção.

## Timeline — contrato de referências em lote

- `0abb59b446c325fae8f5e9bdaa9c261b3edf303e`: três comandos PostgreSQL por grupo de tabelas
  privadas (presença, bloqueio, contrato físico). Reuso apenas na mesma
  transação ou savepoint. Testes de tipo, nulabilidade, colunas, ordem de
  chave, persistência, ausência e rollback passaram para ambos os grupos.
- Regressão local: 125 aprovações e 37 ignorados. Seis cenários PostgreSQL
  direcionados aprovados, incluindo concorrência com DDL e mudança real de
  tarefa após cobertura. Corrigido o cenário legado que não criava as
  tabelas nativas de tarefas e tentativas e esperava reinscrição redundante.
- Mesmo cenário privado de duas waves: 7.992 → 7.529 comandos (-5,8%),
  16,389 → 14,535 s de processamento privado (83 → 84 etapas). 13 ciclos
  compartilhados, 24 leituras com máximo de 349 ms, ainda 33 comandos por
  leitura. Uma execução local não comprova latência em produção.
  Faltam continuidade sob mutações reais, escala, autenticação e rollout.

## Timeline — progresso durante a calibração

- `291a99ede4d69a591ac7cc80e12946fa34fe6916`: na integração privada, após fechar referências
  e antes de iniciar a lane, o produtor acompanha a revisão aplicada quando
  só avançam bytes e tempo de cópia ou há processamento de painéis.
  Não muda a versão de uma lane já calculada. A atualização de tela se
  restringe aos consumidores de transferência e relatórios. A preparação
  cede a vez aos painéis devidos sem exceder as 32 janelas ou 128 etapas.
- PostgreSQL 16 descartável, duas execuções: três mudanças de motivo e
  três checkpoints reais na mesma geração. Saldo de 50 de 80 bytes,
  comparação com o legado e rejeição HTTP de versão vencida. Última rodada:
  24 turnos compartilhados, 94 etapas privadas (15,529 s, 7.582 comandos),
  24 leituras de até 430 ms. Banco temporário encerrado.
- Regressão local: 152 passaram e 37 ignorados. Após limitar a espera ao
  produtor e impedir repetição na última janela, 84 testes direcionados
  passaram. Ainda faltam mudanças durante as referências e após início da
  lane, reservas e conclusões contínuas, carga, autenticação e implantação.
  Nenhuma ativação automática ou publicação na main.
