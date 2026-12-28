# Inventário parcial — leituras assíncronas

Referência: `main` em `ee858fe`. Este documento relaciona caminhos observados
no código; não certifica cobertura completa, custo em produção ou que todas as
rotas tenham projeção persistida. O plano e os resultados de testes estão em
`ui-async-delivery-tracker.md`.

## Configurações de wave — revisão local

O modal envia `persisted_only=true&defer_editability=true` na lista. A página carrega os pipelines
em lote e agrupa as contagens de waves por pipeline ou configuração. Não
reconstrói totais nem consulta a existência de objetos elegíveis na lista.
O servidor só oferece preparo de alterações quando retorna `can_edit=null`
e `edit_check_on_save=true` para um pipeline contínuo aberto. O formulário
é um rascunho local, não uma autorização: o PUT continua a validar acesso,
source, revisão e existência de arquivos elegíveis sob bloqueio. A consulta
explícita ao salvar ainda pode ser cara. Clientes antigos mantêm o padrão.

Quando faltam totais, o modal solicita um POST por vez a `data-totals` com
`managed_read=true`, sujeito a autenticação, CSRF e manutenção. Só o 429
com `READ_ADMISSION_BUSY` agenda nova tentativa na mesma lista visível
(5, 10, 20, 40 e 60 segundos mais dispersão). Outros erros exigem nova
consulta após o intervalo de cinco minutos. A contagem histórica de uma
importação não comprova seu tamanho: não substituir um valor ausente por zero.

## Coordenação compartilhada

| Situação | Evidência | Comportamento |
| --- | --- | --- |
| Espera por vaga ou trabalho confirmado | 202, WAITING | Libera a vaga da aba durante a espera. |
| Prazo do cliente | API_READ_TIMEOUT | Padrão de 30 s na API comum, desativado em fetchLong. Não prova cancelamento SQL. |
| Cancelamento SQL não tratado em GET com managed_read ativo | 503, SQLSTATE 57014 no diagnóstico; DATABASE_READ_TIMEOUT apenas se a mensagem primária indica statement timeout, DATABASE_READ_CANCELED nos demais casos | Sem repetição por erro pelo coordenador. Atualização explícita, nova publicação e atualizações periódicas independentes continuam possíveis. |
| Trabalho persistido sem evidência de progresso | PROJECTION_PREPARATION_UNAVAILABLE | Falha visível, não é um 202. |

O tratamento central de 57014 não substitui tratamentos locais da rota,
não cobre gravações nem falhas após início de streaming e não altera
os limites do PostgreSQL. Avisos aos 2/5 minutos são apenas visuais.

O [inventário de rotas registradas](ui-async-routes.md) cobre GET e HEAD
da API e métodos adicionais com `managed_read`. O teste de contrato detecta
mudanças de rota, função, `managed_read` e `published_only` sem consultar
dados da aplicação. Não substitui o levantamento dos consumidores abaixo.

`app/static/console-panel-reads.js` admite até duas leituras longas por aba,
com prioridades e envelhecimento. Sinal de cancelamento libera a vaga local;
isso não garante cancelamento de SQL já iniciado no servidor. Quando uma
leitura gerenciada responde `WAITING`, ela libera a vaga antes de aguardar e
repetir. Com o mínimo padrão de 5 s, o intervalo cresce até variar entre
50 e 60 s. O mínimo informado pelo servidor prevalece até 60 s. Cada
etapa remove o próprio ouvinte de cancelamento, sem acumular callbacks em
uma promessa comum durante esperas longas. A aba oculta suspende o início de leituras e novas tentativas de
`fetchLong`, inclusive depois de esperar uma vaga. O painel pode restringir
também a visibilidade dentro da aba. Não há timer adicional para a retomada
nem coordenação entre abas diferentes.

`app/console_read_admission.py` fornece admissão transacional no PostgreSQL
para os fallbacks que a invocam. Uma instrução SQL tenta primeiro o contexto
(família e escopo) e, somente se o obteve, tenta a primeira das duas vagas
globais e depois a segunda se necessário. Os locks adquiridos, inclusive o
do contexto quando as vagas estão ocupadas, duram até o fim da transação.
Não é uma fila durável nem um cache entre
clientes. Projeção disponível, admissão e atualização por SSE são propriedades
de cada rota, não consequências automáticas de usar `fetchLong`.

Comparações administrativas de waves e histórico de pipeline disputam as
mesmas vagas e chaves por origem que os respectivos fallbacks. Se não houver
vaga, a comparação não começa. A transação de diagnóstico do PostgreSQL é
`REPEATABLE READ` somente leitura, sem reservar o consolidador; o resultado
vale apenas para aquele snapshot. A promoção compara novamente com o bloqueio
do consolidador. A desativação usa o bloqueio, mas dispensa vaga de leitura.
Essas operações não são iniciadas pela navegação e a comparação do inventário
continua exigindo janela operacional própria.

## Áreas verificadas

Resultado final da source: `completion-statistics` e `throughput-samples` usam
a fila da aba e avisos de 2/5 min. Relatório e gráfico usam admissão PostgreSQL
por source somente no fallback. Textos paginados usam apenas a fila da aba.
O modal cancela ao fechar ou trocar projeto/source. A série embutida evita
nova consulta. SSE sinaliza releitura manual; o fallback continua síncrono
na API. A consulta única de elegibilidade não limita o custo das estatísticas
posteriores nem da reconstrução histórica da série.

| Área | Entrada observada | Controle no cliente e limite da evidência |
| --- | --- | --- |
| Botões Waves timeline | `/api/flight-board/availability?existence_only=true` | Consulta pontual de existência (LIMIT 1), global na Queue e por source em Migrações, sem vaga longa nem SSE próprio. Invalidações antes da visibilidade são agrupadas; durante a leitura, no máximo uma releitura após sucesso. Cancelamento ao trocar source; falha preserva a última disponibilidade do mesmo contexto com aviso no título. |
| Estimativas automática, por prefixo e dinâmica | `/api/sources/{id}/waves/preview` e `/api/sources/{id}/waves/dynamic-preview` | Um GET em andamento por rascunho, compartilhado apenas com parâmetros idênticos; mesma vaga por source no servidor. Sem prazo artificial de 60 s. Uma estimativa anterior é informativa, não autoriza criação. A dinâmica ainda calcula o planejamento sob demanda para inventários menores. |
| Primeira onda | `/api/sources/{id}/pipeline-runs/{run_id}/launch` | Leitura pontual por execução com a aba e Migrações visíveis. Se não há índice utilizável, o estado da onda é desconhecido. |
| Auditoria profunda | `/api/waves/{id}/deep-audit-preview`, `/api/sources/{id}/deep-audit-preview` | Coordenação da aba e admissão por contexto no servidor. A prévia é atual, sem SSE; o custo de contar objetos ainda depende do volume. Cancelamento por contexto e, na wave, ao fechar a janela. |
| Reassimilação | `/api/pipeline-runs/{id}/recovery-preview` | Prévia sob demanda gerenciada, invalidada na mudança de projeto ou source inclusive durante a confirmação. O POST não é repetido automaticamente. |
| Resumo de source | `/api/sources/{id}/summary` | A leitura principal é gerenciada; as camadas de apresentação reutilizam a resposta do contexto, mesmo se o cache curto expirar. Projeção leve e fallback têm regras próprias; dados indisponíveis não são zero. |
| Histórico de pipeline | `/api/sources/{id}/pipeline-history` | Leitura gerenciada por source e página; SSE/reconexão podem invalidar o contexto atual. A disponibilidade da projeção depende da cobertura. |
| Timeline de waves | `/api/flight-board` | Leitura gerenciada por seleção, com resultado anterior do mesmo contexto. A atualização automática por publicação usa `published_only`: se o leitor perder a autorização, o servidor responde 409 sem iniciar a agregação legada. Em consulta manual o fallback admite por escopo, limita a seleção a 500 waves e ainda calcula durante a requisição. Timeline durável não aprovada para produção. |
| Operações e observabilidade | `/api/operations`, `/api/observability`, `/api/active-operations` | Leitores independentes gerenciados. Detalhe de tarefa também usa coordenação; cobertura e custo do fallback variam por rota. |
| Discovery | `/api/discovery-queue` | Leitura gerenciada; o foco opcional faz parte da consulta. Verificar cada transição e evento antes de presumir cobertura integral. |
| Alterações do discovery | `/api/sources/{id}/discovery-changes` e resumo operacional | Duas leituras independentes coordenadas por aba e pelas vagas globais do servidor quando gerenciadas; a lista é limitada a 100 itens na interface. Clientes legados não gerenciados mantêm o acesso direto. A confirmação de reprocessamento é vinculada ao contexto revisado. Essa admissão não cria preparação durável. |
| Tarefas e eventos recentes | `/api/tasks?limit=8`, `/api/events?limit=8` | Leituras gerenciadas quando a área está visível; o centro de notificações possui leitura própria de eventos. |
| Saúde do host | `/api/platform/status` | Leitor independente, explicitamente fora do limite de leituras longas da aba. Não equiparar snapshot antigo a estado atual. |
| Configuração operacional e estimativa de custo | `/api/settings` | Aberturas, atualização inicial e idioma compartilham GET em andamento na aba (prioridade 2, avisos 2/5 min). Global, sem SSE ou consulta periódica própria. PUT integral usa valores confirmados da outra seção, sem retry. A resposta atualiza campos não editados; falha bloqueia gravação até nova leitura. Não há controle de concorrência entre operadores. |
| Tarifas públicas AWS | `/api/global-aws-pricing`, `/api/settings` | Leituras simultâneas compartilhadas por rota na aba; um comando SQL para regiões e preços. O último leitor cancela o transporte ao fechar; gravações invalidam a leitura. |
| Histórico de vazão | `/api/transfer-throughput-history` | Leitura gerenciada enquanto o modal está visível; dados anteriores não são prova de vazão atual. |
| Objetos descobertos | `/api/sources/{id}/inventory` e resumo auxiliar | A página e as classes são leituras gerenciadas independentes; não se inicia a página com modal fechado e sua abertura consulta novamente. Fechar ou trocar contexto cancela no navegador, sem garantir cancelamento de SQL já iniciado. |
| Detalhe do objeto | `/api/objects/{id}` | A abertura é imediata; a leitura usa uma vaga da aba, com cancelamento e identidade de source/projeto/objeto. A rota usa consulta direta por ID e não implementa admissão gerenciada no servidor. |
| Retentativa de cópia | `/api/waves/{id}/copy-retry-preview` | Prévia paginada gerenciada; a mutação de retentativa é separada e não deve ser repetida automaticamente. |
| Configuração de backup | `/api/admin/postgres-backup/configuration`, `/buckets` | Leituras gerenciadas e independentes; fechar pelo botão ou Escape cancela leituras no navegador. Após atualizar inventário OCI, a releitura é coordenada. A operação de atualização não é repetida automaticamente. |
| Resumo executivo | `/api/migration-projects/{id}/executive-summary` | Somente publicação persistida, sem consulta de inventário. PostgreSQL: lock 250 ms e comando 2 s. Modal com um temporizador: 30 s normal ou falha, 10 s preparando; avisos SSE do projeto e reconexão antecipam a leitura respeitando 5 s entre inícios e o atraso de falha. Aba oculta e atualização da plataforma suspendem novas leituras. Avisos de 2/5 min por preparação contínua; troca de projeto ou fechamento cancela. |
| Configurações de relatório executivo | `/api/admin/executive-report-configurations` e `/projects` | Leituras gerenciadas independentes; cancelamento ao fechar. A lista anterior é preservada diante de coleção inválida ou falha ao construir tabela. |
| CSV executivo manual | `/api/migration-projects/{id}/executive-exports` | Pedido é mutação idempotente separada; polling de estado é interrompido com aba oculta. Não é o mesmo fluxo de relatório agendado. |
| Exportações da console | `/api/console-exports` e rotas de origem listadas em `console-exports.js` | Acompanhamento gerenciado no modal; Escape cancela a leitura sem fechar o modal anterior nem cancelar a geração. Verificar por tipo a preparação, a retenção e os limites antes de assumir equivalência. |
| Custos | Rotas em `console-cost-modal.js` | Leituras gerenciadas no modal, com famílias de invalidação específicas. Projeções financeiras não devem ser aproximadas por zero. |
| Prévia de alteração de perfil regional AWS | `/api/admin/aws-connections/{id}/regions/{id}/s3-endpoint-rollout` | A primeira prévia usa coordenação local por aba, espera com aba oculta e é descartada ao fechar o contexto. A rota não tem admissão gerenciada no servidor nem preparação durável. A revalidação imediatamente antes da alteração mantém prazo próprio; o POST não é repetido. |
| Limites de API e tarifas por conexão AWS | `/api/aws-connections/{id}/operational-limits` e `/cost-pricing` | GET pontual com vaga da aba, sem timeout artificial, sem SSE ou preparação durável. Abertura imediata, avisos 2/5 min, cancelamento ao fechar ou substituir a conexão. Resposta inválida não habilita edição. PUT independente, sem retry, não cancelado ao fechar. Tarifas ausentes continuam nulas. |
| Templates de permissões da conexão AWS | `/api/aws-connections/{id}/permission-template?role=…` | GET explícito em uma vaga da aba, sem SSE, retry automático ou prazo artificial. Espera pelo Vault fora da transação do GET; releitura da conexão, prefixos e perfis em lotes. Resposta anterior apenas na mesma função/conexão com horário e sem download. Download local do JSON confirmado. Não altera o relatório de projeto. |
| Agenda dos relatórios | `/api/admin/executive-automation/preview`, `/api/admin/executive-automation` | Prévia dos dois editores e leitura da automação anterior dentro das duas vagas da aba. Prévia calculada sem SQL de negócio, sem SSE, sem retry. Revalidação por mudança de cron ou fuso, cancelamento ao fechar. |

O leitor legado `viewAwsConnectionConfiguration` não é acionado pelos
botões atuais. Seu GET `/api/aws-connections/{id}/configuration` usa uma vaga
da aba, sem SSE. Dados anteriores restritos ao mesmo ID. Não confundir
com o formulário de perfis regionais ou o pré-check explícito.

## Pendências de auditoria

Para operações (Status e Queue) e fila de transferência, avisos comuns
de domínio via SSE são agrupados até 30 s desde o início da leitura anterior.
Há no máximo um temporizador de aviso por leitor; não há polling adicional.
Publicação, reconexão e atualização explícita não usam esse intervalo.
O intervalo não limita o tempo de consulta, nem substitui o backoff de falha.

Para medir antes/depois, execute na raiz do repositório:

```sh
python3 scripts/compare_ui_reads.py anterior.zip posterior.zip --minutes 10
```

Com um único ZIP, informa apenas a referência. Lê somente api-latency.json,
sem extrair arquivos nem acessar a VM. Compara a janela final de cada captura,
não o período solicitado para os logs. P95 apenas de HTTP 200, em milissegundos;
o campo `coverage` de cada rota identifica a janela usada. `global_windows`
representa os seis painéis em escopo global, usando a série dedicada quando
presente. `windows` permanece a amostra geral para projetos, sources, timeline
e escopos desconhecidos. As séries se sobrepõem e não devem ser somadas.
202, 304 e erros são contados separadamente. O delta (posterior menos anterior)
é nulo com escopo desconhecido, menos de 20 sucessos de um lado, ausência da
rota, amostra que não alcança o início da janela ou períodos sobrepostos.
O campo `by_mode` separa os modos de leitura usando a mesma janela e os
mesmos mínimos. Se os HTTP 200 misturam modos ou o modo muda entre
capturas, não há delta geral. Um modo desconhecido também não gera delta.
Confira volumes, erros e atividade equivalentes: a cobertura temporal
não detecta lacunas internas. O agrupamento por escopo não identifica projetos
ou sources individuais. A redução de consultas não implica redução de p95.

### Referência da #24 sem instrumentação instalada

A revisão 393fdaec não expõe `sourceTimings`. Se permitido na VDI, abra
o console do navegador na aba do Raijin. Antes de selecionar a #24,
execute o bloco abaixo. Use apenas navegação de leitura, sem criar waves
(o navegador não distingue o método neste registro). Repita também na
candidata se quiser comparar a mesma métrica. Não desative proteções do
navegador. Não é preciso instalar, enviar requisições extras ou gerar HAR.

<!-- source24-resource-observer -->
```js
(() => {
  if ('raijinStop24' in window) throw Error('Coleta já iniciada ou nome ocupado');
  const start = performance.now(), samples = [];
  let discarded = 0;
  function collect(entries) {
    for (const e of entries) {
      if (e.initiatorType !== 'fetch' || e.startTime < start) continue;
      const u = new URL(e.name);
      if (u.origin !== location.origin) continue;
      let panel = /^\/api\/sources\/24\/(waves(?:\/heads)?|pipeline-history)$/.exec(u.pathname)?.[1];
      if (u.pathname === '/api/flight-board' &&
          u.searchParams.get('source_id') === '24' &&
          u.searchParams.getAll('source_id').length === 1 &&
          [...u.searchParams.keys()].every(k => ['source_id','managed_read','published_only'].includes(k)))
        panel = 'flight-board';
      if (!panel) continue;
      if (samples.length === 200) { samples.shift(); discarded++; }
      samples.push({panel, ms: Math.round(e.duration), status: e.responseStatus || null});
    }
  }
  const observer = new PerformanceObserver(list => collect(list.getEntries()));
  observer.observe({type:'resource'});
  window.raijinStop24 = () => {
    collect(observer.takeRecords());
    observer.disconnect();
    delete window.raijinStop24;
    return JSON.stringify({durationMs: Math.round(performance.now()-start), discarded, samples});
  };
})();
```

Depois de dez minutos, execute `window.raijinStop24()` uma vez e envie
apenas o JSON resultante junto da revisão e do horário. Recarregar a aba
perde a coleta. O observador não altera fetch, cache nem o buffer compartilhado.
Só inclui recursos já encerrados. Status nulo é desconhecido. Não há
identificação do modo de leitura, espera por vaga, consultas em andamento
ou custo SQL. Use como referência auxiliar, não como entrada para
`summarize_source_timings.py`, nem como aceite isolado. Se o console não
estiver disponível, registre “indisponível” e prossiga com o bundle.

### Coleta detalhada com instrumentação instalada

Na versão com `sourceTimings`, abra o console do navegador na aba do Raijin.
Antes de selecionar a source de interesse, execute:

```js
RaijinPanelReads.sourceTimings.start(24)
```

Navegue normalmente em Migrações e aguarde a conclusão do carregamento.
Para incluir a timeline, abra Waves timeline na própria source selecionada.
Não use a timeline global da Queue para medir uma origem específica.
Para encerrar a coleta e obter o resultado, execute uma vez:

```js
JSON.stringify(RaijinPanelReads.sourceTimings.stop())
```

Só entram leituras coordenadas de `waves/heads`, `waves`, `pipeline-history`
e `flight-board` iniciadas e encerradas durante a coleta da source indicada.
A timeline requer o escopo exato `source_id`, com ou sem `published_only=true`.
Consultas globais, de projeto, de execução e de source + execução ficam fora.
Não dispara requisições, não envia ao servidor nem salva em disco. Reiniciar a coleta
ou recarregar a página perde as amostras. Mantém as últimas 200; `discarded`
conta as descartadas por capacidade. Nenhum nome, ID ou parâmetro no resultado.

Ao encerrar, confira a duração efetiva (`durationMs`) e o total iniciado
(`started`). `pending` conta por painel as leituras ainda abertas, inclusive
as que esperam vaga. Encerrar não as cancela. Confira que `started` é a soma
de `samples.length`, `discarded` e dos valores de `pending`. Se houver
pendências ou descarte, reporte a cobertura parcial junto com os tempos:
as leituras encerradas podem não representar as mais demoradas.

- `mode` (opcional): caminho confirmado pelo cabeçalho `X-Raijin-Reader-Mode`
  na resposta final 200 ou 304 da amostra bem-sucedida. `PERSISTED` indica
  publicação, `OPERATIONAL` página operacional, `LEGACY` leitura legada e
  `PROJECTED_ON_DEMAND` cálculo sob demanda. Sem campo, trate como desconhecido:
  não classifique como legado nem reutilize o modo da resposta anterior.
  Em 304, o modo identifica a consulta que confirmou o conteúdo em cache.
  Não comprova que a publicação esteja atualizada ou cubra outras páginas.
- `queueMs`: espera acumulada por vagas da aba. `requestMs`: tempo dentro
  do cliente da API, incluindo transporte, leitura do corpo e eventual cache;
  não equivale ao tempo SQL. `attempts` conta chamadas ao cliente da API.
- `waits` e `backoffMs`: quantidade e duração das esperas por respostas
  gerenciadas WAITING. `totalMs` inclui espera por visibilidade, mas não
  renderização ou atualizações iniciadas depois. Tempos arredondados em ms.
- `outcome`: ok, error, cancelled ou totals_skipped no leitor, não uma validação do conteúdo.
  `totals_skipped` identifica o 409 específico de totais automáticos recusados;
  a lista de cabeçalhos continua disponível se a leitura anterior teve sucesso.
  A ausência de totais pode ser normal quando a source é grande e não há
  leitura persistida habilitada. Não force um cálculo para gerar amostras.
  Compare a mesma source, navegação e carga; registre a revisão separadamente.
- `displayMs` vai do início da leitura à atualização ou confirmação do painel
  no navegador. Não inclui a pintura pelo navegador nem tarefas posteriores.
  Ausente se não houve confirmação na mesma captura. Para respostas 200,
  confira `displayed200`: o p95 de exibição exige confirmação de todas elas,
  além da cobertura temporal exigida para o p95 de leitura.
- Em `waves/heads`, `waveStates` conta os estados exibidos depois da validação
  dos totais incorporados. `{}` indica página vazia. Ausência indica que a
  coleta não comprovou o uso desse protocolo. Uma página atualizada várias
  vezes gera várias observações das mesmas waves. Não some como waves únicas.

Salve somente o JSON retornado (objeto sem aspas externas) em um arquivo
local. Fora da VM, execute:

```bash
python3 scripts/summarize_source_timings.py source24.json
```

O relatório separa os quatro painéis e os modos. Confira os resultados,
as tentativas e esperas, inclusive erros e cancelamentos. O p95 em ms usa
somente leituras bem-sucedidas por modo conhecido, pelo menos 20, com
janela de 10 minutos ou mais, sem descarte e sem pendência no painel.
Cada percentil é independente: não some as fases. `null` não significa
zero. Coletas antigas sem contadores finais só permitem análise descritiva.
O `p95_ms` descritivo da aba inclui respostas em cache. Para comparar
leituras com corpo, use `p95_200_ms` (20 respostas 200 por modo, sem
intervalos maiores que 60 s entre conclusões ou nas bordas da janela).
`endMs` é relativo ao início da coleta. Confira também `revalidated304`
e `unknown_status`; não gere leituras artificiais para alcançar a amostra.
Mesmo uma resposta 200 pode carregar dados antigos. Nada disso substitui o p95 HTTP do
bundle. A origem, a revisão e a carga precisam ser atestadas pelo operador:
o relatório não recebe identificadores nem verifica equivalência de dados.

O bundle pode registrar `async-read-metadata.json` com os flags globais,
versões e jobs de seis painéis. O arquivo não contém payload dos snapshots e
não comprova cobertura, estado de todos os escopos ou caminho HTTP efetivo;
o monitor de restore possui política própria. A captura é independente das
demais e pode falhar sem impedir o bundle.

Em `api-latency.json`, `reader_paths` resume apenas as amostras em memória do
processo para os seis painéis globais (operations, transfer-queue,
active-operations, discovery-queue, deep-audits e observability),
waves (incluindo cabeçalhos da source e lista
do projeto), timeline, histórico de pipeline e estimativas
automática/dinâmica: ramo escolhido, escopo global/projeto/source sem ID,
quantidade, erros, primeiro/último instante e latência. Espera de admissão é distinta de SQL legado;
requisições sem evidência permanecem não classificadas. O buffer é limitado,
reiniciar o processo apaga o histórico e o ramo escolhido não prova sucesso.
Se a consulta inicial falhar após validar o escopo, os seis painéis
registram o erro com o escopo correto e modo `UNCLASSIFIED`. Uma requisição
rejeitada antes dessa validação não comprova falha da visão global.

O comparador também cobre os relatórios e custos de source e wave
(`SOURCE` e `WAVE`) e a prévia JSON de encerramento (`PROJECT`).
Em custos, `SUMMARY_MISS` representa uma consulta somente à publicação
que devolveu HTTP 200 sem resumo, sem disparar o cálculo legado. Conta
em `requests` e `summary_misses`, mas não em `ok`, no p95 ou no mínimo
de 20 sucessos. Os tempos gerais da API incluem todas as requisições.
Bundles anteriores não distinguem esses modos. O detalhe de custo e o
resumo publicado podem ter tamanhos distintos: repetir o mesmo fluxo.

Em `/api/flight-board`, além dos escopos comuns, `RUN` representa execução e
`SOURCE_RUN` a interseção com origem, sem publicação própria. `PERSISTED`
inclui falha da leitura publicada (503); `DISABLED` identifica recusa de
leitura exclusivamente publicada (409); `WAITING` é espera por vaga (202);
`LEGACY` indica cálculo direto. Apenas respostas 200 entram no p95.

Para comparar bundles, agrupe por rota, escopo e modo, preservando a janela
de coleta. Nas rotas de source, `WAITING` inclui espera por vaga ou publicação;
`PERSISTED` indica leitura publicada; `OPERATIONAL` é a página operacional de
histórico ou os cabeçalhos paginados; `MANAGED_PREVIEW` é a prévia admitida.
Em `/api/sources/:id/waves`, `TOTALS_SKIPPED` indica que a API recusou o
cálculo automático antes da agregação por tamanho desconhecido, fora do
limite ou discovery pendente. Conta como HTTP 409 em `errors`, separado
em `by_mode`, sem entrar no p95 de sucessos do comparador. Não equivale a
uma medição do tempo poupado. Bundles antigos não permitem inferir esse
motivo apenas pelo status HTTP.
Nas waves do projeto, `OPERATIONAL` indica a consulta operacional, não a
disponibilidade dos totais de todas as origens. `WAITING` inclui disputa de
vaga ou mudança de publicação durante a leitura. O p95 mede a requisição
HTTP, não o tempo total das tentativas nem o tempo isolado de SQL. Para medir
uma source específica, isole a interação na coleta: o bundle não guarda IDs.

- Inventariar demais modais, rotas legadas e pontos que ainda iniciam HTTP sem
  preparação durável; registrar separadamente escrita, leitura e download.
- Confirmar por rota eventos SSE, reconexão, identidade de contexto, estados
  de falha e tratamento da última versão, incluindo autenticação real.
- Medir limites, latência e carga com dados e concorrência representativos;
  testes locais não estabelecem o plano SQL nem o comportamento da VM.
- Timeline: o cenário global multi-wave cobre a publicação promovida e RESYNC
  autenticado no PostgreSQL descartável (85883aec) e a renovação na mesma
  janela (ba6bb8b7). Falta medir em ambiente operacional. A validação
  local não autoriza ativação do leitor nem substitui o fallback.
