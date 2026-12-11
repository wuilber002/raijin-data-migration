# Raikō::Kei — candidata inicial e validação na VM

Esta entrega separa a produção de estatísticas do planejamento e das entregas
CSV/PAR. É uma candidata técnica para instalação controlada: os testes locais
não constituem aceite de desempenho com milhões de objetos na VM.

## Identificação e alcance

- Branch: `feature/raikou-kei`, baseada na main `8cc70ab`.
- Extração do processo: `ff111ea`. Plano inicial: `4c17414`.
- Consultas em lote, medição e regressões adicionais: `f90c729`.
- Schema permanece **123**, sem migração nova nesta entrega.
- Processo/container: `raikou-kei` / `raijin-raikou-kei`.
- Entrada: `python3 -m app.statistics_worker`.

A main remota foi conferida em 10/12/2026 antes da publicação e apontava para
`8cc70ab`, a mesma base testada. O operador autorizou o envio desta candidata
à main para teste controlado; esta entrega inclui a publicação, não a instalação
na VM. O ganho global PostgreSQL continua não demonstrado.
O [plano KEI-01](../operacional/plan/plan-raikou-kei-statistics-performance.md)
registra as decisões e etapas abertas. A [descrição técnica](raikou-kei.md)
detalha cadência, recursos e barreiras.

O Kei é o único produtor. O Shin passa a executar os consumidores de CSV/PAR,
além de suas responsabilidades de planejamento. Não iniciar somente o novo
container sobre um Shin antigo que ainda produza estatísticas.

Os checkpoints, contribuições, geração, captura de alterações e atualização
diferencial são reutilizados. Não executar rediscovery, reset ou reconstrução
integral para instalar o Kei. Leitores privados e agendas não são ativados por
esta entrega; cache CSV continua configurável, com o padrão aprovado de 10 min.

## Evidência local reproduzível

### Regravações auxiliares e consultas operacionais

O bundle `010827Z-5073a6510a19` confirmou `236f79f` instalada, 57 sources
publicadas, sete bloqueadas por discovery e netskope com 7.333.996 objetos
enumerados (36,37%). Static manteve sua geração publicada. Um timeout inicial
de lock foi recuperado; as 139 janelas completas seguintes não tiveram erros
de transação, reinícios do contêiner ou da preparação. As últimas 15 janelas
registraram 794 entradas/s contra 778 anteriormente, sem controle de carga
que permita atribuir essa diferença à atualização.

O PostgreSQL ocupava 155,1 GiB, próximo do teto de memória. Ledger, facts,
pertencimento e inventário vivo respondiam por parte importante das relações
auxiliares. As estimativas globais de linhas não equivalem ao progresso de
uma source. Esta etapa evita substituir tuplas quando todos os valores
derivados são idênticos, inclusive NULL; não pula a captura, os observadores,
aliases, checkpoints ou publicações. Conflitos ainda aguardam o lock normal
e podem produzir WAL. Novos objetos continuam exigindo armazenamento e os
arquivos existentes do PostgreSQL não diminuem automaticamente.

Operações reúne os contadores históricos de inventário e restore em uma
consulta de mesmo escopo, eliminando uma segunda passagem. O fallback ainda
pode ser pesado numa base grande. O monitor legado PostgreSQL agrega cada
uma das até cinco waves selecionadas numa única ida ao banco, sem agrupar
todo o inventário. SQLite e leitores persistidos promovidos mantêm seus
caminhos. Nenhuma promoção, migração ou remoção de índice foi introduzida.

Na prova de 30 mil objetos com waves intercaladas, o plano genérico antigo
fez Seq Scan e acessou 221 blocos; a candidata usou bitmap/index e acessou
15, agregando as mesmas cinco waves. O plano customizado antigo e ambos os
planos do cenário agrupado já usavam índice; ali a candidata acessou alguns
blocos a mais (18/15 contra 14/11). O teste não força índices nem muda custos
do planejador. Comprova a proteção para a distribuição ensaiada, não um ganho
universal de latência ou a eliminação de toda consulta pesada do monitor.

Na prova PostgreSQL de 300 facts idênticos, `EXPLAIN ANALYZE` com WAL mediu
272.552→16.431 bytes: 300 conflitos em ambas as variantes e 300 atualizações
filtradas na candidata. Os locks continuam sendo adquiridos. A redução de
cerca de 94% pertence apenas a essa repetição controlada, não ao WAL total
do banco ou à primeira inserção de milhões de objetos. Os ensaios de tempo do
Root têm resultados mistos e não comprovam aceleração global.

Dois testes de coortes maiores (29 waves e dez sources) excediam o limite de
100 turnos de preparação também com o writer de referência, ainda com
publicações legítimas pendentes. Somente esses testes admitem até 300 turnos;
mantêm todas as verificações de pendência, paginação, divergência e orçamento.
O padrão dos demais testes e os limites de produção não mudam. Referência e
candidata concluíram esses cenários com o novo teto finito de teste.

O host local apresentou pressão de CPU/memória e espera de disco
`jbd2_log_wait_commit`. Duas tentativas da regressão pararam na infraestrutura:
timeout de conexão e timeout de instalação de trigger, antes das verificações.
As rodadas finais usam arquivos SQLite temporários e um PostgreSQL 16 efêmero
em memória, sem mudar limites ou timeouts de produção. A comparação de tempos
nesse ambiente não é um ensaio de capacidade da VM. Os 24 testes Chromium
foram pulados porque Playwright não está instalado; esta etapa não altera UI.

Consolidado sem somar rodadas sobrepostas: **279 casos distintos aprovados**,
zero falhas pendentes. Onze skips SQLite correspondem a provas de plano,
concorrência e WAL executadas no PostgreSQL; os 24 Chromium permanecem fora
da cobertura. Os seis cenários do Root compararam o mesmo estado aplicado,
checkpoints e identidades ainda na fila, com rollback entre variantes.
O estresse de 100 mil objetos foi desmarcado; a regressão de inventário de
dez mil objetos foi exercitada. A
[evidência desta etapa](evidence/raikou-kei-auxiliary-writes.json) inclui todas
as amostras, planos customizados/genéricos, hashes e investigações anteriores,
inclusive as rodadas interrompidas por espera no disco local.

A limpeza de 49 backups foi executada separadamente pelo operador depois da
coleta, deixando 240 GiB livres e 56 GiB em backups. A indicação de pouca
folga para backup no bundle antecede essa limpeza e não descreve o estado
atual. Esta entrega não executa outra limpeza nem atualiza a VM.

### Remoção indexada de facts esparsos

O bundle `205954Z-6bbbccb617b2` confirmou `22a8a10` instalada, 57 sources
publicadas, sete bloqueadas e netskope em enumeração: 3.012.949 objetos,
14,94%. Static conservou a geração publicada. As 23 janelas completas após
a manutenção não tiveram novos erros; duas disputas iniciais de lock foram
recuperadas. A medição atribuiu 29,6% do tempo à fase de índices auxiliares
e 21,1% à gravação de contribuições. Não são medidas exclusivas de CPU.

A comparação das últimas janelas de 15 minutos mostrou 370→778 entradas/s
do consolidator, não objetos únicos. Lotes e carga variaram; esse crescimento
não isola o ganho de `22a8a10`. O PostgreSQL atingiu 99,7% do teto do contêiner,
com eventos `memory.events.max`, mas sem OOM. Esta etapa não aumenta limites,
concorrência ou lotes e não altera a configuração do PostgreSQL.

Ensaios de upsert por páginas e JSON não demonstraram ganho total consistente
no Root em ordem alternada. Foram descartados: o writer anterior permanece.
A otimização selecionada atua apenas nas exclusões auxiliares de facts já
identificados, sem varrer o inventário. Arrays limitados alimentam buscas pela
chave completa, protegidas por lock, e a remoção usa o local da tupla somente
dentro da mesma instrução. Uma versão simples com `ANY` também foi descartada
por não garantir todas as partes da chave no plano indexado.

No cenário de 1.000 objetos, 7.008 parâmetros da limpeza tornam-se 21,
distribuídos em sete instruções pequenas em vez de uma consulta expandida.
Isso não significa sete commits nem alteração do lote do Root. Os testes
comparam o mesmo estado após rollback, aliases, mudanças de propriedade,
exclusões, passagem para estado esparso e preservação de outros tenants.
Planos normal/genérico exigem buscas indexadas completas e exclusão por TID,
sem Seq Scan. Falha na segunda página ou disputa de lock desfaz toda a unidade;
nenhuma identidade bloqueada é ignorada ou tratada como concluída.

Na rodada final com nove amostras por variante em ordem alternada, a mediana
local PostgreSQL do Root caiu de 1,617 s para 1,299 s (19,7% menos tempo) e a
fase de índices de 0,345 s para 0,174 s. Todas as amostras, inclusive uma de
2,830 s na candidata, foram preservadas. Rodadas anteriores com três amostras
não confirmaram ganho total; não somá-las nem omiti-las para prometer uma taxa
na VM. O SQLite manteve o caminho anterior.

Regressão consolidada: **184 casos distintos aprovados**, zero falhas nas
rodadas concluídas e três skips esperados de provas PostgreSQL-exclusivas
no SQLite, exercitadas no PostgreSQL local. O teste de estresse de 100 mil
objetos foi desmarcado nesta rodada. A
[evidência desta etapa](evidence/raikou-kei-sparse-facts.json) registra planos,
hashes, ensaios desfavoráveis e verificações finais da implementação exata.

O ganho local não constitui aceite de desempenho da VM. K3 permanece aberto;
a próxima janela deve comparar `input_indexes`,
vazão útil e pressão do PostgreSQL, preservando os checkpoints existentes.

### Medição das fases e consultas finais do turno compartilhado

O bundle `192913Z-e067bf9edb96` confirmou `bf592d6` instalada, static publicada
com a geração preservada e netskope em enumeração, com 1.697.811 objetos
(8,42%). São 57 sources publicadas e sete bloqueadas por discovery. Nas 26
janelas completas após a manutenção, cerca de 92% do tempo ficou dentro da
consolidação/SQL e 4,6% no intervalo entre turnos. Não houve pausa por recursos,
reinício ou OOM do Kei. Esses tempos não distinguem CPU de espera de consulta.

Esta etapa mede fases exclusivas e chamadas SQL por turno, sem registrar SQL
ou dados de objetos. Corrige também a ausência dos tempos agregados de entrada
e publicação no retorno `SHARED`. Os totais antigos têm cobertura parcial;
subtraí-los do tempo total não identifica sozinho o custo dos auxiliares.

A otimização adia somente checagens globais do retorno diagnóstico quando a
construção inicial executiva ainda é comprovadamente `BUILDING`. O trabalho
auxiliar, a publicação, o checkpoint, a indicação de passagem vazia e os
contadores de trabalho são preservados. A conclusão `SHADOW` e o caminho
privado mantêm suas checagens completas. A comparação local usa o mesmo estado
inicial com rollback entre variantes, conta consultas e confere igualdade de
contribuições, células e inventário aplicado. Redução de chamadas não equivale
a ganho de vazão comprovado na VM.

No cenário de 40 entradas, o mesmo turno compartilhado passou de 224 para
202 chamadas SQL em SQLite e de 207 para 185 em PostgreSQL: 22 checagens
diagnósticas a menos em ambos, com o mesmo estado aplicado. Os testes também
exigem o retorno completo de pendências ao concluir a baseline, nos turnos
compartilhados e de entrada. Falhas preservam a exceção original e registram
somente contagens e tempos da tentativa, sem anunciar objetos confirmados.

Uma regressão antiga exigia que a publicação derivada coubesse no lote de
entradas. A falha foi reproduzida também sobre o código de `bf592d6`: a cópia
de dois membros com lote de entrada de um já era permitida pelo orçamento
próprio de páginas. O teste agora exige esse orçamento explícito e zero
entradas de domínio no turno de publicação; os turnos comuns continuam
limitados pelo lote original. Os testes de prazo e rollback permanecem iguais.
O ensaio de justiça com flush artificialmente lento usa agora o mesmo relógio
simulado para Root e cópia derivada; comparar o relógio congelado de um com
o relógio real do outro podia provocar uma expiração alheia ao cenário.

Regressão consolidada: **243 casos distintos aprovados**, zero falhas, erros
ou skips nas rodadas finais. Inclui SQLite, PostgreSQL real, manutenção,
recuperação de lotes, equidade, compensação diferencial e publicação. A
[evidência desta etapa](evidence/raikou-kei-shared-phases.json) registra hashes,
comparações e tentativas anteriores que falharam, sem somar rodadas sobrepostas.

Schema permanece 123; não há alteração de limites, checkpoints, leitores,
PAR, cron ou intervenção na VM. A próxima leitura operacional deve usar as
novas fases para selecionar o trecho dominante antes de uma reescrita SQL
maior. Consultas lentas da API e o HTTP 404 da PAR continuam separados.

### Publicação inicial com alterações e liberação por source

O bundle `172246Z-2b05dc361b36` confirmou `ce18aef` instalada, sem reinícios
ou OOM do Kei: 56 sources publicadas, sete bloqueadas por discovery, netskope
em enumeração (1.218.856 de 20.162.408 objetos) e static em publicação derivada
(4.979.252 de 7.654.322). O checkpoint da static foi preservado. As 18 janelas
completas registraram 68.385 cópias em 1.098,69 s, mas somente no caminho
exclusivo de publicação. Os turnos compartilhados e de entradas também copiavam
linhas sem somá-las nesses contadores. **62/s contra 179/s não demonstra
regressão da vazão total**; ambos os recortes antigos têm cobertura incompleta.

Esta correção permite avançar a cópia privada sob alterações capturadas, mas
mantém a barreira de conciliação antes de ativar a publicação. A compensação
diferencial e as cercas de geração/discovery permanecem. Contadores unificados
recebem `publication_metrics_scope=ALL_EXECUTIVE_PATHS_V1`; versões antigas não
devem ser comparadas diretamente com esse novo escopo. Linhas copiadas não
equivalem a objetos únicos, e passos pagos podem incluir finalização sem cópia.

A liberação de restores no Shin passa a encerrar a transação por source,
revalidando estado, ocupação e concessões em cada unidade. As configurações da
mesma source conservam projeção e slots compartilhados, sem misturar listas
nas waves. O teto por projeto não se renova a cada source e o saldo global
limita toda liberação. Controladores concorrentes serializam a admissão sem
espera bloqueante: se a trava estiver ocupada, a tentativa cede a oportunidade.
Falha desfaz a unidade corrente; as tarefas anteriores já confirmadas continuam
duráveis. Não há commit em `finally` nem commit de alterações alheias ao controller.

A amostra do banco mostrou o Shin em `restore-release`, mas nenhuma aresta de
bloqueio. Isso não identifica o dono dos skips observados no Kei. Os testes
locais reproduzem a retenção da cerca e sua liberação entre unidades; não
atribuem toda a lentidão da VM a esse caminho. O custo das novas revalidações
deve ser acompanhado após instalar.

A [evidência desta rodada](evidence/raikou-kei-live-publication.json) registra
**366 casos distintos aprovados**, zero falhas e 13 skips de provas exclusivas
de PostgreSQL no SQLite, executadas no PostgreSQL local. Casos sobrepostos não
são somados. Inclui captura real, ledger e recibos: alteração, exclusão,
inclusão e mudança de source preservam a geração e chegam aos totais
independentes esperados. A liberação inclui concorrência, rollback, recarga de
capacidade, concessão por projeto e alocador real. Os tempos locais de regressão
concorrente não são benchmark de vazão na VM.

Schema continua 123, sem reset de checkpoints, mudança de orçamento ou retirada
de proteções. Instalar pelo fluxo completo,
pois produtor e controller mudaram. Comparar dois bundles separados por pelo
menos 15 minutos úteis fora da manutenção: progresso por source, contadores
no novo escopo, esperas, custo da admissão e saúde das transferências.
O HTTP 404 da PAR e as consultas lentas da API continuam frentes separadas.

### Estabilidade de I/O e identificação de bloqueadores

O bundle `150455Z-b7ef92db31df` confirmou `28892cb` instalada e a recuperação
dos lotes, mas também oscilações repetidas para um registro e contenção na
netskope. Nove janelas completas copiaram 97.280 registros derivados em
543,55 s: 179/s e 21,79 registros/página, contra 56/s e 5,38 na janela anterior.
Essa comparação operacional não controlada não mede transferências S3/OCI
e conta apenas o caminho exclusivo de publicação, não a vazão total do Kei.

A rodada seguinte estabiliza somente a redução por I/O moderado: exige três
segundos sustentados e espaça cortes por cinco segundos. Memória, carga alta,
pressão forte de I/O, quotas, prazos e manutenção mantêm proteção imediata.
As decisões passam a aparecer na telemetria. Também acrescenta componente e
etapa fixos ao grafo PostgreSQL, com testes reais de espera, rollback, commit,
reutilização de conexões e rejeição de rótulos livres. Schema continua 123.

Validação local consolidada: **358 casos distintos aprovados**, zero falhas e
11 skips de provas exclusivas de PostgreSQL no SQLite, executadas no PostgreSQL.
Inclui a interrupção da janela durante pausa/rollback/manutenção, preservação
de totais, processo, runtime, diagnóstico em manutenção, atualização e rodízio.
A [evidência permanente](evidence/raikou-kei-io-stability.json) registra hashes,
recortes e resultados medidos; execuções sobrepostas não são somadas. O ambiente
local sofreu carga concorrente de CPU/I/O; os tempos não demonstram ganho na VM.

Esta rodada não altera fronteiras de commit/rollback ou travas de domínio:
a origem da contenção na VM ainda exige correlação. Depois de instalar pelo fluxo completo,
coletar dois bundles separados por 15 minutos úteis, fora da manutenção.
Comparar `IO_OBSERVING`/`IO_BACKOFF`, lotes, registros/página, progresso de cada
source, esperas identificadas e saúde das transferências. Uma queda de lote sob
pressão sustentada é comportamento esperado, não motivo para aumentar limites.

Para repetir os novos testes locais, usar as variáveis do PostgreSQL isolado
descritas abaixo e executar `tests/test_statistics_io_stability.py`,
`tests/test_database_activity.py` e
`tests/test_controller_source_lock_boundaries.py`. Os ensaios de publicação
preservam tempo real e totais independentes; quantidade fixa de transações não
é critério de aprovação, pois o prazo real pode limitar páginas sob carga.

Os resultados RC1 abaixo pertencem à candidata publicada em `b3fd97b`, antes
da correção de recuperação dos lotes. Não são medições do código corrigido.
A rodada seguinte está em [recuperação dos lotes](evidence/raikou-kei-batch-recovery.json).

### Correção após a primeira validação na VM

O bundle `raijin-diagnostic-20261210T140611Z-6f896b30d050.zip` confirmou a RC1
instalada, sem reinícios/OOM do Kei, mas ainda com publicação em páginas de um
registro e contenção na `varstation-netskope-bucket`. As 15 janelas completas
pós-manutenção mediram 50.589 cópias de registros derivados em 904,71 s,
aproximadamente 56/s; não são transferências S3/OCI nem prova de objetos únicos.
Os acumuladores por source incluem períodos anteriores à atualização.

A correção recupera gradualmente o lote até a base após pressão temporária,
com duas publicações rápidas e produtivas por passo, sem depender de entradas
novas. Não muda orçamento, prazos, teto de memória/CPU ou o algoritmo de contagem.
Turnos de metadados não criam crescimento artificial. O bundle passa a mostrar
limites dos lotes e extremos de carga, I/O wait e folga de memória.

Também encerra transações de materialização vazias/recusadas no controller antes
da próxima source ou etapa global. O teste com duas conexões PostgreSQL prova
que a cerca permanece durante a admissão e é liberada depois da tentativa;
falha continua sendo rollback, não commit em `finally`. Isso reduz um caminho
de retenção comprovado, não prova que toda a contenção observada veio dele.
Replanejamento e liberação globais ainda mantêm suas próprias transações.

Regressão final desta correção: **320 casos distintos aprovados**, zero falhas,
11 skips de provas concorrentes exclusivas de PostgreSQL no SQLite (executadas
no PostgreSQL). Inclui manutenção, processo, runtime, publicação, rodízio,
configurações, pool de importação e horizonte de waves. Não somar aos casos RC1,
pois há sobreposição. Compilação Python e `git diff --check` também conferidos.

No cenário pequeno de publicação, ambas as séries locais chegaram aos mesmos
100 + 100 registros. A série dirigida PostgreSQL passou de 16 para oito unidades
confirmadas e de 5.786 para 2.512 consultas; na regressão final, de 28 para nove
unidades e de 5.870 para 2.267 consultas. A regressão final rodou junto da suíte
de planejamento, em schemas isolados; seus tempos não são benchmark isolado.
As duas séries completas estão preservadas no JSON, sem escolher a mais rápida.

Não há migração nova: schema 123, checkpoints, geração e publicações existentes
preservados. Instalar pelo fluxo completo, pois produtor e controller mudaram.
Os timeouts dos leitores de API e o HTTP 404 histórico da PAR não fazem parte
desse ajuste; não alterar credenciais ou limites para aceitar o teste.

Após atualizar e liberar a manutenção, comparar 10–15 minutos úteis. Conferir
se `adaptive_batch.requested_max` e `next_limit` se recuperam quando a pressão
cessa, se aumenta a quantidade de registros por página e se a netskope recebe
mais oportunidades. Não exigir lote 200 sob pressão real. Se persistir
contenção, identificar o escritor/etapa antes de modificar qualquer trava.

### Medições da candidata inicial

A evidência permanente fica em
[raikou-kei-rc1.json](evidence/raikou-kei-rc1.json). O ensaio compara o scheduler
`combined` mantido no código com o `producer`, usando o mesmo Root e a mesma
otimização de captura em ambos. **Não é uma execução da imagem antiga**.

São duas repetições por variante/backend, em ordem AB/BA, com SQLite e
PostgreSQL locais, inventários sintéticos de 1.000 e 2 objetos, lote de 200 e
orçamento de 2 s. A conclusão exige a publicação real dos dois projetos e
verificação independente dos totais, não apenas avanço de um cursor. As esperas
são reais. Não há consumidores cloud nem carga de transferência em nenhum lado.
O perfil de admissão é uma amostra fixa de teste, não um limite de container.

### Resultado e limite para promoção

Medianas de publicação dos mesmos 1.002 objetos, em segundos:

| Série local | Referência `combined` | Kei `producer` | Leitura |
| --- | ---: | ---: | --- |
| SQLite, um processo pytest | 15,30 | 11,22 | Menor tempo nesta série pequena. |
| PostgreSQL, um processo pytest | 18,90 | 23,45 | Kei mais lento; resultado preservado. |
| PostgreSQL, processo novo por caso | 12,86 | 13,43 | Não confirmou aceleração total. |

Na repetição PostgreSQL, a espera entre turnos caiu de 3,02 s para 0,60 s,
mas o custo total ainda inclui processamento, publicação e confirmação segura
da manutenção. Não retirar essas confirmações para melhorar o benchmark.
Houve variação entre casos inclusive com processos novos; a causa dessa
variação não foi comprovada. Não descartar a primeira série, escolher só os
melhores casos ou agrupar silenciosamente métodos distintos.

**Conclusão:** aquisição em lote e redução de espera foram demonstradas;
aceleração global PostgreSQL não foi. A candidata é funcional, para validação
controlada, não uma liberação por aceite de desempenho. Publicá-la para esse
teste exige autorização ciente dessa limitação. K3 e o aceite na VM seguem
abertos; não há promessa de resolver a demora de horas nesta entrega.

Uma segunda comparação mede a aquisição de mudanças capturadas: para 200
objetos, a referência por chave faz **201 consultas** e o lote faz **2**.
Testes adicionais cobrem mudanças concorrentes, exclusão, rollback, namespaces
e prefixos ocupados sem exceder o orçamento. Os planos PostgreSQL literal e
genérico preparado devem usar buscas indexadas. O acesso correlacionado
`VALUES`/`LATERAL` evita o Seq Scan observado no protótipo com `IN`, preservando
os locks por chave e `SKIP LOCKED`.

A seleção das mudanças não as confirma: confirmação, ledger e cursor continuam
na transação existente. As cercas da linha de source não foram removidas.
Referência de semântica SQL: [PostgreSQL 16 — SELECT](https://www.postgresql.org/docs/16/sql-select.html).

### Reexecutar sem dados de produção

Usar somente o PostgreSQL **local de testes**, banco `maintenance_test`, com o
fixture que isola cada teste em schema descartável. Não apontar estas variáveis
para o banco do Raijin em produção. O servidor local deve estar previamente
disponível; os comandos abaixo não o criam nem acessam AWS/OCI.

Para reproduzir especificamente a correção pós-instalação, usar o mesmo banco
local isolado, sem cloud:

```sh
env DATABASE_URL=sqlite+pysqlite:///:memory: \
  POSTGRES_PASSWORD_FILE=/tmp/raijin-maintenance-test-password \
  RAIJIN_TEST_POSTGRES_URL='postgresql+psycopg://migration:local-tests-only@127.0.0.1:55439/maintenance_test?connect_timeout=5' \
  python3 -m pytest -q tests/test_statistics_batch_recovery.py \
  tests/test_controller_source_lock_boundaries.py \
  --disable-warnings --maxfail=1 \
  --junitxml=/tmp/raijin-kei-recovery.xml
```

Os casos de publicação registram a propriedade JUnit `kei_publication_recovery`,
com totais, transações, consultas e tempo real. O cenário tem somente 200
registros derivados em duas sources, com a mesma amostra saudável fixa após
pressão nas duas variantes. Não mede enumeração inicial nem vazão na VM.
SQLite ignora a prova concorrente de locks; PostgreSQL deve executá-la.

Para reproduzir as medições históricas RC1, na raiz da worktree, com as
dependências de teste instaladas:

```sh
env DATABASE_URL=sqlite+pysqlite:///:memory: \
  POSTGRES_PASSWORD_FILE=/tmp/raijin-maintenance-test-password \
  RAIJIN_TEST_POSTGRES_URL='postgresql+psycopg://migration:local-tests-only@127.0.0.1:55439/maintenance_test?connect_timeout=5' \
  RAIJIN_KEI_BENCHMARK=1 \
  python3 -m pytest -q -s \
  tests/test_statistics_benchmark.py tests/test_executive_input_batches.py \
  --disable-warnings --maxfail=1 \
  --junitxml=/tmp/raijin-kei-measurements.xml

python3 scripts/kei_benchmark_report.py /tmp/raijin-kei-measurements.xml
```

Para repetir apenas a comparação PostgreSQL com um processo novo por caso,
mantendo o mesmo código e a ordem AB/BA, executar separadamente da primeira
série. Os testes de entrada geram um XML próprio, sem duplicar as medições de
publicação passadas ao agregador:

```sh
raijin_kei_results="$(mktemp -d /tmp/raijin-kei-isolated.XXXXXX)"
for raijin_kei_case in AB1-combined AB2-producer BA1-producer BA2-combined; do
  env DATABASE_URL=sqlite+pysqlite:///:memory: \
    POSTGRES_PASSWORD_FILE=/tmp/raijin-maintenance-test-password \
    RAIJIN_TEST_POSTGRES_URL='postgresql+psycopg://migration:local-tests-only@127.0.0.1:55439/maintenance_test?connect_timeout=5' \
    RAIJIN_KEI_BENCHMARK=1 \
    python3 -m pytest -q -s \
    "tests/test_statistics_benchmark.py::test_initial_executive_publication[postgresql-${raijin_kei_case}]" \
    --disable-warnings --maxfail=1 \
    "--junitxml=${raijin_kei_results}/${raijin_kei_case}.xml" || break
done

env DATABASE_URL=sqlite+pysqlite:///:memory: \
  POSTGRES_PASSWORD_FILE=/tmp/raijin-maintenance-test-password \
  RAIJIN_TEST_POSTGRES_URL='postgresql+psycopg://migration:local-tests-only@127.0.0.1:55439/maintenance_test?connect_timeout=5' \
  python3 -m pytest -q tests/test_executive_input_batches.py \
  --disable-warnings --maxfail=1 "--junitxml=${raijin_kei_results}/inputs.xml"

python3 scripts/kei_benchmark_report.py \
  "${raijin_kei_results}/AB1-combined.xml" \
  "${raijin_kei_results}/AB2-producer.xml" \
  "${raijin_kei_results}/BA1-producer.xml" \
  "${raijin_kei_results}/BA2-combined.xml" "${raijin_kei_results}/inputs.xml"
```

Não reutilizar XMLs de uma tentativa anterior se algum comando falhar. O
agregador verifica conteúdo, não prova sozinho que todos os arquivos pertencem
à tentativa que o operador acabou de executar.

Executar sem outras suítes concorrentes. O relatório recusa comparação
incompleta, falhas nos casos de medição, hashes diferentes ou totais distintos.
Tempo de CPU e RSS também são registrados, mas RSS é o máximo do processo
pytest inteiro, incluindo setup; não representa pico isolado do container Kei.
Consultas de observação da conclusão entram no tempo e na contagem SQL.

A regressão desta rodada também exercita processo Python real, fragmentos do
launcher com comandos inertes, PostgreSQL local e Chromium. Não houve build e
boot de uma nova imagem de produção nesta rodada, nem instalação na VM. Esses
ensaios não substituem as conferências operacionais abaixo.

## Procedimento de instalação após autorização

1. Publicar a revisão revisada e testada na main somente com autorização.
   Confirmar qual revisão exata será instalada e guardar a anterior para rollback.
2. Usar o fluxo normal de atualização completa da plataforma, com manutenção,
   checkpoints seguros, backup do PostgreSQL, instalação e validação. A primeira
   instalação do Kei não é rollout exclusivo do controller.
3. Preservar pausas, drenagens e backlog existentes. Não fazer prune de imagens,
   limpeza de checkpoints, alteração de PAR ou execução manual de jobs junto
   com esta instalação; isso prejudicaria recuperação e comparação.
4. Antes de sair da manutenção, conferir revisão e saúde da API, banco e dos
   seis executores, incluindo Kei. Em manutenção, o participante do Kei no
   banco deve reconhecer `HELD`; o heartbeat de saúde pode continuar `READY`.
   O fluxo só aceita a versão nova com heartbeat recente na revisão esperada.
5. Revisar o resultado e encerrar a manutenção pelo procedimento normal.
   A atualização não deve liberar automaticamente a trava administrativa.

Se a atualização parar por uma operação sem confirmação, recolher diagnóstico
e identificar o dono. Heartbeat vencido ou idade da operação não provam morte.
Não apagar registros nem executar recuperação de export HTTP para uma operação
do Kei. A candidata não introduz expiração automática de operações desconhecidas.

### Conferências somente de leitura no host

```sh
sudo podman ps -a --filter name=raijin \
  --format '{{.Names}}\t{{.Status}}\t{{.Image}}'

sudo podman inspect \
  --format 'Inicio={{.State.StartedAt}} OOM={{.State.OOMKilled}} Reinicios={{.RestartCount}} Memoria={{.HostConfig.Memory}}' \
  raijin-raikou-kei

sudo podman stats --no-stream \
  raijin-raikou-kei raijin-raikou-shin raijin-transfer-worker raijin-postgres

sudo cat /run/raijin-data-migration/raikou-kei.json

sudo podman exec raijin-app env PYTHONPATH=/app \
  python3 scripts/maintenance-control.py status
```

Os comandos não liberam a manutenção. Não compartilhar configuração completa
dos containers, URLs de conexão, arquivos de credenciais ou a PAR. Preferir o
bundle sanitizado para enviar evidência.

## Janela de validação operacional

Após a liberação autorizada, observar pelo menos **10–15 minutos úteis**, fora
de atualização/manutenção. Colher bundles no início e no fim, com intervalo e
revisão identificados. Para comparar com a versão anterior, usar janelas e carga
semelhantes; o bundle imediatamente após um restart não é baseline estável.

Conferir:

- Logs do Kei com `worker_mode=producer` e do Shin com `worker_mode=consumers`;
  um único produtor, heartbeat recente e ausência de reinícios/OOM repetidos.
- Progresso por source: objetos confirmados no intervalo, vazão por tempo de
  relógio, tempo em trabalho/espera, fase, último avanço e skips por contenção.
  ID do checkpoint não é contagem. Vazão em trabalho sozinha não prova ganho.
- Sources pequenas recebem turnos; bloqueadas por discovery têm motivo próprio
  e não impedem as demais. Sources já prontas e sem mudanças não recomeçam a
  enumeração. Alterações reais seguem o diferencial.
- Totais, percentuais, arquivos e bytes OCI mantêm consistência. Desconhecidos
  ficam vazios; totais parciais não são anunciados como o projeto inteiro.
- CPU, memória, I/O e latência do banco, além da vazão/erros das transferências.
  Acelerar estatísticas à custa de degradar transferências não é aceite.
- Executivo mantém a posição de rolagem, exibe progresso real e último avanço.
  CSV local pode ficar pronto mesmo com erro de envio PAR, sem confundir os
  dois estados nem ativar agenda para testar.

Se não houver avanço repetidamente, registrar a fase e a causa antes de subir
limites. Se houver erro de integridade, perda de checkpoint, OOM/restarts,
contenção contínua ou regressão de transferência, interromper o aceite, coletar
bundle e usar o fluxo controlado de manutenção/rollback quando necessário.
Não mudar tags ou reiniciar parte dos executores como substituto do rollback.
Preservar a última publicação válida e as evidências.

## O que permanece aberto

Esta entrega não promete tempo para concluir milhões de objetos. A contenção
da linha de source e otimizações adicionais da enumeração inicial continuam em
K3, dependendo de medição representativa. O benchmark não mede disputa real
com transferências nem uma base antiga integral. Recuperação de propriedade
desconhecida continua conservadora; não há limpeza por timeout como atalho.

Aceite operacional, publicação e instalação são marcos separados da conclusão
da candidata local. Nenhum deles encerra os planos globais PRM ou E-CSV.
