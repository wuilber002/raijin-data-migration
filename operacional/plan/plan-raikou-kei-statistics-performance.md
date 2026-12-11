# Plano de implementação e desempenho das estatísticas com Raikō::Kei

Criado em 09/12/2026, fuso America/Sao_Paulo.

## Continuação autorizada — gravações e leitores persistidos

Em 11/12 o operador autorizou implementar o que falta em M2 e M3 e pediu uma
tarefa interna para acompanhar a continuação. Tarefa interna criada e ativa,
com base em `7ca8780`; a worktree começa limpa. A entrega anterior já está
publicada na main, mas seu aceite na VM continua pendente de bundle posterior
à instalação. Não tratar a autorização anterior de publicação como autorização
para publicar esta nova etapa ou ativar leitores na VM.

| Ordem | Trabalho pendente | Estado e critério de aceite |
| --- | --- | --- |
| P1 | Detalhar custo das gravações do Kei | Em análise. Separar observadores, células, ledger e índices auxiliares na medição, com nomes fixos, sem SQL nem dados sensíveis; preservar a interpretação dos tempos e a distinção entre chamadas e linhas. |
| P2 | Reduzir trabalho de gravação comprovadamente redundante | Em análise. Avaliar células agregadas regravadas com valores idênticos e outras oportunidades apontadas pela medição. Comparar processamento completo sobre o mesmo estado, incluindo carga inicial, replay, alterações e exclusões. Não incorporar hipótese apenas por ganho em uma instrução isolada; preservar locks, deltas, observadores e checkpoints. |
| P3 | Desacoplar validação do monitor persistido | Em análise. O leitor atual depende da promoção de transfer-queue. Avaliar um gate independente com comparação completa, cobertura de geração/escopo e rollback explícito, sem ativação implícita nem cálculos de inventário nos GETs. Preservar políticas já configuradas. |
| P4 | Integração e evidências | Pendente. Exercitar ausência/corrupção de publicação, escopo incompleto, mudança de geração, estados parciais/desatualizados e recusa sem zeros inventados; regressão SQLite/PostgreSQL, plano de rollout e resultados favoráveis ou desfavoráveis preservados. |

Somente análise e desenvolvimento local estão em andamento. As oportunidades
acima não são ganhos demonstrados nem novos leitores ativos. Não recriar waves,
resetar preparação, aumentar recursos, executar operações cloud ou atualizar a
VM. Publicação desta continuação exige autorização específica. A confirmação
do ganho operacional depende de janela útil e bundle novo do operador.

**Intercorrência operacional, bundle 064011Z:** o operador informou que a
atualização parece travada e pediu diagnóstico prioritário. SHA256 do ZIP:
`7ca9ec8835f91b5bb3b94b7ff6045c29e36a724f34dac5b4b46876ac207cce04`;
captura 11/12 às 03:40:11 BRT. Ainda está em `68f9c24`, schema 123, alvo
`7ca8780`, DRAINING/15% desde 03:28:55. Os seis participantes atuais estão
HELD na geração 50; há mais de 100 operações (a amostra de 100 é toda do Sei,
geração 49). Sei registra OOM e 573 reinícios, último start 03:28:49 BRT.
Tarefa 3639, wave 118, continua RUNNING/573 tentativas, lease até 03:33:41;
waves 118/119 não têm job AWS registrado. Banco sem bloqueadores na captura.
O código exige ausência de operações e tarefas RUNNING para repouso e não
reconcilia automaticamente operações de workers mortos. A correção de OOM
publicada não pode executar antes da instalação e não remove esses registros
legados. Não liberar por idade nem usar a recuperação exclusiva de HTTP para
workers. Recuperação exige evidência atual do dono e revalidação do trabalho;
nenhuma mutação na VM ou implementação de recuperação autorizada nesta análise.

**Autorização posterior de recuperação:** o operador aprovou implementar a
recuperação assistida específica com prévia e confirmação. A consulta atual
confirmou exatamente 573 operações antigas do Sei e somente a tarefa 3639
(wave 118/source 31) RUNNING. O reinício do container às 03:28:49 BRT é posterior
ao último registro, às 03:28:41. O atualizador encerrou; uma nova tentativa
`d071fee9a7208eaff82c1ee2e52cd6e5` voltou a DRAINING com PID 63714 e a mesma
manutenção ERROR_PAUSED. Não considerar o resultado AVAILABLE de uma consulta
posterior como sucesso da instalação.

Ferramenta individual, mantida fora da distribuição, compatível
com a revisão legada instalada, sem exigir implantação prévia. Ela usa o mesmo
lock do atualizador, inspeciona o único Sei local, exige todos os participantes
HELD/frescos e a mesma manutenção encerrada, recusa operações desconhecidas,
dono atual, tarefas/leases/discovery ativos e evidências já registradas de
restore. SHA256 fecha o plano; revalidação, recuperação de ownership da mesma
tarefa, remoção apenas dos tokens selecionados e auditoria completa em Event
ocorrem na mesma transação. A manutenção permanece ativa, waves/objetos não
são alterados e nenhuma chamada cloud é feita. Ausência de job registrado
continua explicitamente `UNKNOWN_NO_RECORDED_JOB`, não prova de ausência AWS.
O cancelamento auxiliar escreve somente o pedido cooperativo do request exato
em DRAINING; nunca envia sinais ou interrompe a migração. Instalar `7ca8780`
pelo fluxo normal antes de sair da manutenção.

Validação da ferramenta: 61 testes locais aprovados em SQLite/PostgreSQL,
incluindo rollback após DELETE, mudança entre prévia/confirmação, recusa de
trabalho ativo, isolamento de credenciais e 573 tokens com modelos completos.
Tentativas anteriores incluíram duas falhas de fixtures de teste, corrigidas
antes da rodada final. Nenhuma recuperação foi executada na VM. A entrega do
arquivo e sua prévia são uma intercorrência operacional separada; P1–P4 e a
tarefa interna original continuam abertos.

P1/P2 têm alterações locais ainda experimentais: detalhamento subordinado aos
tempos existentes e guarda de igualdade das células. Primeira rodada: 19 testes
de telemetria aprovados, quatro desmarcados; não comprova Root completo nem
ganho de desempenho e não libera publicação. Prioridade momentânea é responder
à análise operacional solicitada; a tarefa de implementação permanece ativa.

**Comparativo P2:** a guarda que evita UPDATE físico de células idênticas foi
testada no Root completo com 300 objetos, ABBA duas vezes, inserção, replay,
alteração e exclusão, nos dois bancos; oito cenários preservaram dados e
checkpoints. No PostgreSQL as medianas referência → candidata foram 0,599 →
0,593 s, 0,550 → 0,604 s, 0,563 → 0,558 s e 0,584 → 0,593 s. Não há ganho
consistente e a candidata foi retirada do código de produção. Resultado local
não representa throughput da VM. A evidência é
`docs/evidence/kei-cell-guard-root-20261211.json`; P2 continua aberto para uma
alternativa comprovada. A instrumentação detalhada P1 continua experimental.

Uma segunda candidata reutilizou métricas por objeto entre dimensões. O Root
preservou estado nos oito cenários, mas no PostgreSQL o replay passou de
0,665 para 0,772 s e a exclusão de 0,621 para 0,660 s; carga inicial e mudança
variaram na direção oposta. A candidata foi retirada; amostras e limites em
`docs/evidence/kei-metrics-once-root-20261211.json`. P2 continua aberto.
A série coincidiu com outra regressão local; a carga compartilhada impede
atribuir as diferenças exclusivamente à candidata.

**P1/P3, regressão local:** instrumentação de subfases com nomes fixos e sem
dados privados, e gate independente `restore-monitor`, implementados na
worktree. A aprovação compara todo o histórico e exige captura ALL, baseline,
saúde e ausência de pendências; falha ou dados ausentes não viram zero. OFF
específico sobrepõe ON global, sem alterar a política de transfer-queue. O GET
promovido não consulta inventário. Uma rodada concluída aprovou 38 testes em
SQLite e PostgreSQL, inclusive o gate independente em transação somente de
leitura. Estas alterações não foram publicadas ou ativadas na VM. P2 permanece
aberto.

A regressão complementar terminou: 62 testes aprovados, com sobreposição à
rodada de 38; não somar os totais. O detalhamento adicional do custo foi
revalidado em três testes. Em uma amostra local de 40 objetos, `cost_units`
fez 11 chamadas PostgreSQL, ante cinco de publicações de custo; a amostra
não demonstra o perfil da VM e não justifica isoladamente uma otimização.
As medições da VM posteriores à instalação ainda são necessárias.

**Terceira candidata P2:** remoção de uma leitura repetida de metadados de
custos com geração READY. O Root completo preservou estado, com seis amostras
ABBA por variante. Em PostgreSQL a mediana passou de 0,716 para 0,665 s na
primeira série, mas de 0,662 para 0,678 s na repetição isolada. Uma execução
SQL a menos foi confirmada; o ganho final não se repetiu, então o código foi
retirado. Evidência: `docs/evidence/kei-cost-head-root-20261211.json`.

## Tarefa ativa de três melhorias em 11 de dezembro

Prioridade adicional autorizada pelo operador: corrigir os reinícios por OOM
do Sei antes da publicação conjunta. O bundle `20261211T045450Z-966ea2e768e7`
(SHA256 `966ea2e768e7ca3a862e57bff58737a1e034ee4795b7a0540f112cf26c027b40`)
registra 32 reinícios e `oom_killed=true`, limite de 1.326.448.640 bytes.
A wave 118 tem 267.880 objetos e a 119, 62.760; tarefa 3639 reclamada
37 vezes, sem job AWS registrado. Os dois slots ficam reservados pelas tarefas;
não são dois restores externos comprovados. O carregamento integral de ORM,
manifesto e resultados é o principal suspeito de alocação; o bundle não mede
a alocação exata. A correção S1 está implementada nesta entrega e validada
localmente para a publicação autorizada. A VM não foi alterada.

Escopo adicional: preparação paginada com checkpoints duráveis, manifesto e
relatórios em streaming, retomada com o mesmo pedido/token AWS após resposta
ambígua, revalidação de pausa/ownership, heartbeat e evidência limitada no
bundle. Não ampliar memória/concorrência nem resetar tarefas/checkpoints na VM.
O operador também aprovou incluir o ajuste visual do modal “Configurar onda”
na mesma publicação, após testes de comportamento e layout no navegador.

O operador autorizou implementar as três entregas abaixo e publicá-las na main
depois dos testes. Tarefa interna ativa associada a este plano; a base é
`68f9c24`. Instalação na VM continua a cargo do operador. Não publicar somente
o planejamento como se as implementações estivessem concluídas.

Referência operacional: bundle `20261211T035419Z-a483872c0ec6`, revisão
`68f9c24`, coletado em 11/12 às 00:54 BRT. Em 15 janelas antes/depois, o
consolidador passou de 926 para 1.141 entradas/s e os índices auxiliares de
288 para 191 ms por mil entradas. Carga e lotes variaram: não é comparação
controlada nem taxa de objetos únicos. Netskope: 10.852.508/20.162.408,
53,82%, sem reinício da preparação. Static conserva a geração publicada.
Sem falhas de transação do Kei na janela pós-liberação; memória do PostgreSQL
chega ao teto sem OOM. Operações e monitor tiveram amostras de 36,8 s e 10,5 s.
Na captura, Shin em replanejamento bloqueava um INSERT do Raijū; isso não
identifica sozinho a linha das sources puladas pelo Kei.

| Entrega | Estado | Implementação e condição de conclusão |
| --- | --- | --- |
| M1 Transações do Shin | Implementado; provas locais aprovadas | Reconciliação e replanejamento por source, incluindo commit no no-op, releitura de configurações e preservação do prefixo confirmado se a unidade seguinte falhar. Testes com conexões PostgreSQL concorrentes comprovaram liberação das cercas entre unidades. |
| M2 Gravações do Kei | Medido e validado localmente | Experimentos VALUES/UNNEST não foram incorporados por regressão no Root completo. A alteração adotada agrupa seis leituras de cobertura em uma, sem memoização nem alteração dos upserts. Comparação ABBA sobre os mesmos 300 objetos, incluindo replay e timestamps, confere dados, inbox e checkpoints. Tempos mistos estão preservados abaixo; não há alegação de aceleração geral. |
| M3 Consultas operacionais | Implementado e validado localmente | Operações usa agregados correlacionados por wave ativa no PostgreSQL, preservando a taxa por propriedade do objeto nos projetos e gates dos leitores persistidos. O monitor já tinha sua consulta de cinco waves otimizada na base; não há nova mudança nesse algoritmo, apenas regressão de totais, paginação e provas de leitura. |
| S1 Sei / OOM | Implementado e validado localmente | Páginas de até 500, manifesto em spool de 1 MiB, relatório em streaming e recibo compacto por tarefa (migração 124, aditiva). Pedido e token ficam estáveis após publicação do manifesto. Testes de reinício, timeout ambíguo, pausa durante CreateJob, resultados incompletos e entrypoint dedicado aprovados. Ensaio de 267.880 linhas: pico Python de 1.312.721 bytes no caminho do manifesto, não RSS completo do worker/SDK. |
| U1 Configurar onda | Implementado e validado | Layout compacto conforme referência, cinco grupos no desktop e quebra responsiva. 41 testes Chromium aprovados para layout, criação, edição, rascunhos, erros, remoção e proteção do botão salvar. |
| M4 Integração e publicação | Validação concluída nesta revisão | 839 casos distintos aprovados e 12 omissões justificadas de provas específicas por backend; revalidações não são somadas duas vezes. Código, evidências e plano integram esta entrega autorizada para a main. Instalação e aceite operacional continuam a cargo do operador. |

Evidências: [relatório consolidado](evidencias-kei-01-sei-20261211.json).
Os relatórios preservam tentativas anteriores que falharam, a correção de dois
testes dependentes da carga real do host e a revalidação por caso. O ensaio
histórico completo de migrações foi interrompido; o upgrade 123→124, baseline,
idempotência, histórico/checksums e recusa de schema incompatível foram
validados de forma direcionada. Não se declara execução da suíte inteira do
repositório nem teste integral de restauração do banco.

No PostgreSQL local, medianas do Root completo (referência → alteração,
segundos): inserção inicial 5,386 → 4,508; replay idêntico 6,302 → 5,695;
replay com timestamps 5,020 → 5,128. No SQLite os resultados também variaram,
incluindo piora na inserção inicial. O ganho estrutural comprovado é de cinco
chamadas SQL a menos nesse trecho; não se extrapola uma taxa geral para a VM.
Planos sintéticos de Operações leram 17 blocos contra 290 na agregação anterior,
com buscas por wave em planos customizados e genéricos; não é benchmark de
latência do endpoint em produção.

Próximo aceite: atualização completa pelo fluxo normal, seguida de bundle após
10–15 minutos úteis. Verificar reinícios/OOM e avanço dos checkpoints do Sei,
IDs dos jobs AWS, pausas preservadas, progresso do Kei, contenção do banco e
saúde das transferências. Não recriar waves nem resetar preparação. K3 continua
aberto para o aceite de desempenho em produção. A inclusão de um recibo por
tarefa é aditiva e não faz backfill nem varredura de objetos na migração.

Trabalhar na worktree isolada, preservando os conflitos/alterações da árvore
original. Não aumentar workers, memória, lotes máximos ou concorrência da VM;
não executar rediscovery/reset, operações cloud, alterações de PAR ou limpeza.
As falhas anteriores de envio PAR são uma tarefa separada.

Cada entrega deve comparar dados e trabalho confirmado, não só duração.
Mudanças de semântica/cobertura, recursos ou persistência além das três entregas
exigem nova decisão. A validação operacional posterior deve acompanhar avanço
da Netskope, contenção, latência, WAL/pressão do banco e saúde das transferências,
sem confundir contadores cumulativos ou entradas reaplicadas com arquivos novos.

## Histórico das entregas anteriores

**Etapa após o bundle 010827Z em 10/12/2026:** `236f79f` instalada,
57 sources publicadas, sete bloqueadas por discovery e netskope com 7.333.996
objetos (36,37%). As últimas 15 janelas registraram 794 entradas/s contra
778 na coleta anterior, sem comparação controlada de carga. O Kei retomou
sozinho após um timeout inicial de lock e não reiniciou a preparação.
O PostgreSQL chegou a 155,1 GiB e permaneceu próximo do limite de memória.
O operador concluiu a limpeza separada de 49 backups legados, com 240 GiB
livres no volume; a coleta anterior à limpeza não representa essa folga.

Desenvolvimento autorizado para reduzir regravações idênticas em quatro
estruturas derivadas e leituras pesadas. O conflito continua bloqueando a
linha, mas só executa UPDATE quando algum valor realmente difere, inclusive
NULL. Ledger, facts, pertencimento e inventário vivo continuam recebendo
o mesmo pacote na mesma transação; notificações, aliases, deletes, versões,
checkpoints e publicações não são omitidos. O caminho de operações reúne
contadores históricos de mesmo escopo em uma leitura; o monitor legado
PostgreSQL correlaciona a agregação a cada uma das cinco waves paginadas.
Não há nova migração, remoção de dados/índices, promoção de leitores, aumento
de recursos, mudança de PAR/cron ou intervenção na VM. O operador autorizou
publicar esta etapa na main após os testes, sem atualizar a VM.

Validação local concluída: **279 casos distintos aprovados**, sem falhas
pendentes após as correções documentadas; 11 skips SQLite de provas exercitadas
no PostgreSQL e 24 testes Chromium não executados por falta de Playwright.
A repetição de 300 facts idênticos reduziu WAL de 272.552 para 16.431 bytes.
No monitor com waves intercaladas, o plano genérico passou de Seq Scan e
221 blocos para bitmap/index e 15 blocos, com os mesmos totais. Os cenários
agrupados não demonstram esse ganho. Os seis cenários do Root preservaram
dados/checkpoints, mas seus tempos foram mistos sob carga local; não há
comprovação de maior vazão inicial na VM. A
[evidência da etapa](../../docs/evidence/raikou-kei-auxiliary-writes.json)
preserva amostras, planos, falhas de infraestrutura e ajustes de testes.
K3 e o aceite operacional continuam abertos; instalação é um marco separado.

**Etapa após o bundle 205954Z em 10/12/2026:** `22a8a10` instalada, 57 sources
publicadas, sete bloqueadas e netskope com 3.012.949 objetos (14,94%). Os
índices auxiliares ocupam 29,6% do tempo medido. O operador autorizou melhorar
e publicar na main após validação, sem atualizar a VM.

O recorte escolhido substitui milhares de parâmetros das exclusões de facts
esparsos por páginas limitadas de buscas pela chave completa. Preserva tenant,
tipo, identidade, aliases, rollback integral, locks e checkpoints. SQLite e
pacotes não elegíveis continuam no caminho anterior. Upserts JSON e uma
variante com `ANY` não atenderam aos critérios de desempenho/plano e foram
descartados. Não elevar recursos ou concorrência: o PostgreSQL já atingiu seu
teto de memória, sem OOM. O ganho total do Root/VM continua sujeito a medição;
K3 e o aceite operacional permanecem abertos.

Validação desta etapa concluída: **184 casos distintos aprovados**, sem falhas
nas rodadas concluídas; três skips SQLite de provas verificadas no PostgreSQL.
Planos normal/genérico usam a chave completa e TID; locks não são ignorados.
A comparação final de nove amostras por variante reduziu a mediana local do
Root de 1,617 s para 1,299 s, sem mudar os dados. Ensaios anteriores sem ganho
total e o outlier da candidata permanecem na
[evidência da etapa](../../docs/evidence/raikou-kei-sparse-facts.json).
O teste de 100 mil objetos foi desmarcado; o resultado não aceita escala da VM.
A publicação está autorizada; instalação e janela operacional são do operador.

**Próxima etapa após o bundle 192913Z em 10/12/2026:** `bf592d6` instalada,
static publicada na mesma geração e netskope em enumeração (1.697.811 objetos,
8,42%). São 57 sources prontas e sete bloqueadas. A espera entre turnos ocupou
4,6% das 26 janelas completas; consolidação/SQL, cerca de 92%. Não atribuir
esse tempo exclusivamente à CPU nem aos auxiliares: os tempos agregados antigos
não cobriam integralmente `SHARED`.

O operador autorizou seguir o desenvolvimento. Esta etapa acrescenta medição
exclusiva de fases e chamadas SQL, com cobertura explícita por turno, e testa
o adiamento de consultas diagnósticas finais em turnos iniciais ainda
`BUILDING`. Preserva trabalho auxiliar, counters, passagem vazia, checkpoint e
validação completa ao chegar a `SHADOW`; não aplica o novo atalho ao rebuild
privado. Comparar o mesmo estado com rollback entre variantes e conferir
resultados, não apenas tempo. Schema, limites, leitores, PAR e cron continuam
iguais. O operador autorizou publicar esta etapa na main após os testes, sem
atualizar a VM. A instalação continua sendo um marco separado.

Implementação e regressão concluídas: **243 casos distintos aprovados**, sem
falhas nas rodadas finais em SQLite e PostgreSQL. No cenário de 40 entradas,
o turno compartilhado eliminou 22 consultas de retorno, com o mesmo estado
aplicado: 224→202 no SQLite e 207→185 no PostgreSQL. Isso não comprova ganho de
vazão na VM. A [evidência da etapa](../../docs/evidence/raikou-kei-shared-phases.json)
preserva também as tentativas que falharam e o ajuste do teste legado ao
orçamento de cópia já existente. K3 e o aceite operacional continuam abertos.

**Correções após o bundle 172246Z em 10/12/2026:** `ce18aef` instalada,
56 sources publicadas, sete bloqueadas por discovery e duas em preparação,
sem reinícios/OOM do Kei. Netskope chegou a 1.218.856 objetos enumerados;
static a 4.979.252 membros derivados copiados, preservando sua geração.
Os antigos contadores de cópia cobriam apenas o turno exclusivo de publicação,
não os turnos de entrada/compartilhados. A comparação de 62/s com 179/s não
prova regressão de vazão total. O novo escopo unificado é identificado nas
janelas, sem reinterpretar os resultados históricos como medição completa.

O operador autorizou corrigir e publicar na main após os testes. A cópia
inicial privada avança sob alterações capturadas, mantendo conciliação e
cercas antes da ativação. O Shin confirma a liberação por source, revalida
admissão e preserva limites globais e concessões da passagem. Configurações
da mesma source continuam na mesma unidade, sem misturar listas de arquivos.
As provas e limitações ficam na
[evidência da rodada](../../docs/evidence/raikou-kei-live-publication.json).
Não há mudança de schema, recursos, precisão, PAR/cron ou intervenção na VM.
Regressão consolidada: **366 casos distintos aprovados**, zero falhas e 13
skips de provas PostgreSQL-exclusivas no SQLite, executadas no PostgreSQL local.
Inclui captura e compensação reais, cerca de ativação, última publicação,
rollback, concorrência e revalidação das concessões. Não somar às rodadas
históricas nem usar o tempo de regressão concorrente como benchmark da VM.
K3 e o aceite operacional permanecem abertos; a próxima ação é instalar pelo
fluxo completo e medir dois bundles separados por 15 minutos úteis.

**Continuação após o bundle 150455Z em 10/12/2026:** `28892cb` instalada,
56 sources publicadas, sete bloqueadas por discovery e duas em preparação.
A cópia de registros derivados passou de 56/s para 179/s nas janelas observadas,
sem comparação controlada; netskope ainda sofre contenção e lotes oscilam.
O operador autorizou os próximos passos: estabilizar I/O moderado e identificar
componente/etapa das esperas antes de mudar transações ou travas adicionais.
A redução moderada exige três segundos sustentados e intervalo de cinco
segundos entre cortes; memória, carga e admissão por pressão alta permanecem.
O diagnóstico aceita somente rótulos fixos e transacionais, sem SQL, valores
de parâmetros ou nomes livres de aplicação. A próxima validação requer dois
bundles separados por 15 minutos úteis após update completo. Não há nova
migração, reset de checkpoint, alteração de PAR/cron ou intervenção na VM.

Validação local desta continuação: **358 casos distintos aprovados**, zero
falhas e 11 skips PostgreSQL-exclusivos no SQLite, executados no PostgreSQL.
Hashes, recortes, medições e limites estão na
[evidência de estabilidade](../../docs/evidence/raikou-kei-io-stability.json).
Os testes reais preservam prazo e totais; uma expectativa fixa de transações
foi substituída por registro de medição, pois o banco local estava sob carga.
Não há aceite de ganho na VM. A origem da retenção adicional deve ser
identificada na nova janela antes de alterar qualquer outra transação.

**Rodada pós-instalação em 10/12/2026:** o bundle `140611Z-6f896b30d050`
confirmou a main `b3fd97b` instalada, mas revelou publicação com páginas de um
registro. O operador autorizou corrigir e publicar novamente, sem intervenção
na VM. Esta entrega recupera gradualmente os lotes após pressão, encurta
transações de materialização sem novas waves no controller e amplia a
telemetria dos lotes. A [evidência desta correção](../../docs/evidence/raikou-kei-batch-recovery.json)
é separada da RC1; o aceite de desempenho na VM continua aberto.

Regressão final desta rodada: **320 casos distintos aprovados**, zero falhas e
11 skips exclusivos de PostgreSQL no SQLite, executados no PostgreSQL local.
Inclui a liberação de locks entre sources, rollback, publicação com totais
independentes, manutenção, runtime e regressões de cadastro/formação de waves.
As duas séries pequenas de publicação estão registradas sem seleção de melhor
tempo; a regressão final concorreu com a suíte de planejamento. Não é benchmark
isolado nem aceite de vazão na VM. Não somar aos 482 casos históricos da RC1.

**Marco da candidata inicial em 10/12/2026:** primeira candidata **funcional para validação
controlada**, preparada na branch `feature/raikou-kei`, commits de implementação
`ff111ea` e `f90c729`. Leitura em lote das mudanças capturadas e regressões
validadas; 482 casos distintos aprovados nesta rodada, cinco skips esperados.
As duas séries PostgreSQL não demonstraram menor mediana de publicação total.
Não é aceite de desempenho nem promessa de resolver a demora de horas.
O operador autorizou publicar esta candidata na main para teste controlado,
e a publicação integra esta entrega. Instalação e aceite na VM permanecem
separados; nenhuma intervenção na VM foi executada.

## Objetivo e relação com os planos existentes

Entregar um processo dedicado que consolide as estatísticas com maior vazão
efetiva, sem perder correção, checkpoints ou isolamento entre sources. A carga
inicial deve aproveitar lotes eficientes no banco; depois da primeira publicação,
as alterações devem seguir o caminho diferencial existente. Interface e CSV
consomem os mesmos pontos persistidos, sem recalcular inventários por requisição.

Este é um recorte prioritário do
[plano de modelos persistidos](plan-console-persisted-read-models.md), com efeitos
no [plano de CSV e automação executiva](plan-executive-summary-export-automation.md).
Não substitui o restante desses planos nem declara seu aceite global. O detalhe
da primeira implementação está em [Raikō::Kei](../../docs/raikou-kei.md).
O [roteiro da candidata](../../docs/raikou-kei-validation.md) reúne instalação,
medição, riscos e [evidência permanente](../../docs/evidence/raikou-kei-rc1.json).

Os incidentes anteriores de manutenção, importação, diagnóstico e exportação
entram como requisitos de regressão e de segurança. Não reabrem automaticamente
frentes independentes já entregues, como limpeza do backlog de imagens ou
alteração da regra de formação das waves.

## Tarefa de acompanhamento e continuidade

**Referência de trabalho:** KEI-01 — produtor dedicado e desempenho das estatísticas.

O operador pediu continuidade autônoma até concluir o desenvolvimento ou precisar
de uma decisão material. Isso permite inspeção, implementação, testes locais,
medição, documentação e commits na branch isolada, preservando os contratos abaixo.
Não exige nova confirmação para cada lote de testes ou ajuste técnico reversível.

**Tarefa interna da candidata criada em 10/12/2026:** após a autorização para
preparar a primeira versão, a criação foi aceita pelo executor. O marco local
foi finalizado com medição, correção comprovada, regressão e documentação; a
tarefa foi encerrada na entrega local desta candidata, não como aceite de K3–K9.
A tentativa de 09/12 havia sido recusada por uma tarefa anterior pausada;
esse impedimento não persiste.

O marco atual é a candidata técnica, não o aceite de toda a escala/VM nem o
encerramento dos planos globais. A publicação desta candidata na main foi
autorizada em 10/12; operar a VM continua sendo uma decisão separada.
Novos trabalhos locais de K3 podem prosseguir sem essas
autorizações, mas não fazem parte da conclusão da candidata funcional. O histórico
antigo sobre aguardar o aceite global antes do CSV deve ser interpretado com a
exceção E-CSV aprovada em 07/12, já registrada nos dois planos relacionados.

## Decisões consolidadas

### Processo e propriedade das estatísticas

- Nome na interface: **Raikō::Kei**.
- Identificador: `raikou-kei`.
- Container de produção: `raijin-raikou-kei`.
- Entrada implementada: `python3 -m app.statistics_worker`.
- Kei substitui o produtor antes hospedado no Shin; não acrescenta outro
  consolidador concorrente. Mantém a trava de escritor único no PostgreSQL.
- Shin continua com planejamento e consumidores de CSV/PAR. Falha ou lentidão
  de entrega não ocupa o processo de estatísticas.
- Não introduzir outro banco, Redis ou uma segunda contagem paralela.
- A extração não autoriza promover os demais leitores privados da console.

### Atualização e justiça entre sources

- Ativação automática dos projetos elegíveis, sem liberação administrativa
  individual para gerar o primeiro executivo.
- Construção inicial em lotes limitados e retomáveis, sem segurar uma source
  inteira até o fim antes de dar oportunidade às demais.
- Rodízio persistente igual entre sources elegíveis. Concluídas deixam a fila
  inicial; sources maiores aproveitam a capacidade liberada.
- Ajustar adaptativamente o trabalho por turno conforme recursos e latência,
  sem apagar o progresso anterior ou tornar memória/tempo ilimitados.
- Depois da publicação inicial, aplicar somente mudanças capturadas dos objetos
  e metadados pertinentes; não recontar a source inteira a cada transferência.
- A indicação operacional de que somente `varstation-static` e
  `varstation-netskope-bucket` transferiam arquivos não é uma regra fixa do código.
  As demais não devem ser relidas sem mudança relevante; mudanças reais de
  discovery, associação, evidência ou configuração continuam sendo tratadas.
- Uma source com erro ou informação ausente fica bloqueada individualmente,
  com motivo específico. As demais continuam progredindo e sendo publicadas.
- Inventário desconhecido nunca significa inventário vazio. Só mostrar zero
  com evidência suficiente; preservar a última versão válida quando aplicável.

### Executivo e CSV

- CSV executivo v2 com 14 colunas: as 12 originais, situação e motivo. Números
  desconhecidos permanecem vazios. Não alterar novamente o contrato sem decisão.
- Resumos parciais listam todas as sources e identificam os totais disponíveis
  como parciais, sem apresentá-los como totais completos do projeto.
- Reutilização do CSV configurável, com padrão aprovado de **10 minutos**, sem
  sobrescrever configurações personalizadas. Não voltar para duas horas.
- O prazo do CSV não determina a frequência de consolidação das estatísticas.
- Geração manual independente da agenda e da PAR; erro no upload não invalida
  um arquivo local pronto. Rotinas de envio têm tentativas limitadas.
- Preservar as configurações independentes de Automation: projetos selecionados,
  um CSV combinado por configuração, nome de arquivo estável, agenda e PAR própria.
- Agenda exige PAR configurada. Não ativar agendas ao melhorar as estatísticas.
- Preservar mínimo de 15 minutos entre execuções da agenda, fuso inicial
  America/Sao_Paulo e recuperação coalescida dos horários perdidos.
- Nome estável no OCI, substituindo o relatório anterior, sem criar histórico
  de corpos por timestamp. Não remover objetos antigos nem alterar versionamento
  do bucket como consequência implícita desta tarefa.
- Descrições amigáveis devem respeitar a semântica real do cron: `0 1 * * *`
  significa diariamente à 01h; execução horária é `0 * * * *`.

### Interface e diagnóstico

Durante a preparação, preservar a posição de rolagem da lista e usar as três
linhas de progresso solicitadas, com valores reais e formatação pt-BR:

```text
Leitura processada: ≥ 10,38% (34.351/330.640 objs)
Último avanço registrado: 09/12/2026, 02:11:02.
Vazão em trabalho: 800,986 objetos/s
```

Os números acima são exemplos de apresentação, não metas nem valores fixos.
Não usar o ID do checkpoint como quantidade processada ou percentual. Sem
denominador confiável, indicar progresso desconhecido, sem inventar precisão.

Os bundles devem distinguir trabalho, espera, contenção, admissão, publicação,
reinícios reais da preparação, revisão instalada e identidade do processo.
Vazão em trabalho não substitui a vazão efetiva por tempo de relógio. Preservar
o canal de diagnóstico disponível durante manutenção, sem desligar autenticação,
expor PAR/segredos ou remover a proteção de outras operações.

## Ponto de partida e evidências

### Diagnóstico operacional anterior à instalação do Kei

Referência: bundle `raijin-diagnostic-20261209T182225Z-62ae07026d7b.zip`, da revisão
`8cc70ab`, anterior ao commit do Kei. O recorte analisado indicava:

- 56 sources publicadas, 7 bloqueadas por discovery e 2 em enumeração.
- `varstation-netskope-bucket`: 312.474 de 20.162.408 objetos; vazão em trabalho
  aproximadamente 521 objetos/s e efetiva aproximadamente 6,38 objetos/s.
- `varstation-static`: 2.433.955 de 7.654.322 objetos; vazão em trabalho
  aproximadamente 600 objetos/s e efetiva aproximadamente 50,11 objetos/s.
- Muitas admissões puladas por linha ocupada e tempo de espera muito maior
  que o de processamento. Isso não prova que toda espera era lock: rodízio,
  outras fases, manutenção e polling também participavam.
- A captura ocorreu logo após manutenção/reinício; não constitui uma janela
  estável de comparação de desempenho do Kei.
- Geração de CSV concluía enquanto a entrega por PAR apresentava HTTP 404.
  Tratar entrega e produção de estatísticas separadamente.

Esses números orientam a investigação, mas não são um benchmark controlado
antes/depois nem uma medição recente da VM após a nova implementação.

### Extração inicial

Commit `ff111ea`, sobre a base `8cc70ab`, schema 123, sem nova migração:

- Processo dedicado, pool PostgreSQL de duas conexões sem overflow, identificação
  `raikou-kei`, conexão/consultas com prazo padrão de 5 s e lock de 1 s. Unidades
  mantêm os limites locais mais restritivos.
- Consumidores separados do produtor; erro de um consumidor também não fixa
  eternamente o ponteiro que dá oportunidade aos demais consumidores.
- Turnos produtivos com intervalo de 50 ms e até duas passagens rápidas por
  fases intermediárias vazias; sem progresso, volta à espera ociosa configurada.
- Checkpoints, geração, ledger, recibos, deltas e publicação existentes mantidos.
- Integração com manutenção, heartbeat, update completo, bootstrap, restore,
  diagnóstico, interface e retenção de imagens.
- Limites redistribuídos mantendo soma máxima de 90% e os tetos de banco e
  transferência. Perfil inicial descrito no documento técnico do Kei.
- 578 casos distintos aprovados nos recortes selecionados, com 77 ignorados
  por configuração. Inclui PostgreSQL local, SQLite, processo real e 14 casos
  Chromium. Não é suíte integral nem aceite operacional na VM.

Referências temporárias de teste em `/tmp/`: `raijin-kei-acceptance.xml`,
`raijin-kei-classification-final.xml`, `raijin-kei-platform-final.xml`,
`raijin-kei-regression-final.xml`, `raijin-kei-retention-final.xml`,
`raijin-kei-chromium.xml`, `raijin-kei-postgres.xml` e
`raijin-kei-postgres-final.xml`. Para o mesmo caso, considerar o resultado final:
expectativas antigas de cinco executores foram corrigidas e revalidadas com Kei.
Esses arquivos são evidência local temporária, não artefatos permanentes de CI.

### Candidata funcional KEI-01-RC1

Implementação adicional em `f90c729`, sobre a mesma base, sem nova migração:

- Aquisição em lote das mudanças capturadas: referência independente com 201
  consultas versus duas para as mesmas 200 chaves. Mantém revalidação, limite,
  namespaces, compensação e tratamento de linhas ocupadas/excluídas.
- Um protótipo com `IN` usou Seq Scan. A versão final usa `VALUES`/`LATERAL`
  com buscas na chave primária; EXPLAIN literal e genérico preparado confirmados
  sobre inbox sintético de 10 mil linhas, sem desligar Seq Scan globalmente.
- Testes de diferenciais confirmam que cópia não republica projeto inativo e
  reassociação não exige nova leitura de todos os objetos. Rollback e mudanças
  durante enumeração continuam cobertos; restart do Kei não zera checkpoint.
- Nesta rodada, 482 casos distintos aprovados, cinco skips esperados em SQLite,
  zero falhas finais. Inclui 31 casos Chromium, PostgreSQL local, processo real,
  shell com comandos inertes, recursos, retenção, manutenção, parcial e CSV.
  Não somar aos 578 da extração: há sobreposição, não uma suíte global de 1.060.
- Compilação Python, sintaxe dos scripts shell e `git diff --check` verificados.
  Não houve build/boot da imagem de produção, publicação na main, VM ou cloud.

As medições usam o mesmo Root atual nas duas variantes, sem consumidores cloud,
não uma execução da imagem antiga. Medianas em segundos:

| Série | `combined` | `producer` | Conclusão local |
| --- | ---: | ---: | --- |
| SQLite, um processo pytest | 15,30 | 11,22 | Menor tempo nesta série pequena. |
| PostgreSQL, um processo pytest | 18,90 | 23,45 | Kei mais lento; série preservada. |
| PostgreSQL, processo novo por caso | 12,86 | 13,43 | Não confirmou aceleração total. |

A repetição não alterou código, orçamento ou barreiras. No PostgreSQL isolado,
a espera caiu de 3,02 s para 0,60 s, mas isso não bastou para menor tempo total.
O Root e as confirmações de manutenção continuam tendo custo. A causa da
variação por caso não foi comprovada; não atribuir tudo a GC, lock ou host.
As duas séries e seus limites estão no JSON permanente, sem selecionar só os
melhores casos ou agregar silenciosamente métodos distintos.

**Escopo da publicação autorizada em 10/12:** somente candidata funcional para
validação controlada, com ciência de que ganho global PostgreSQL permanece
não demonstrado.
Não recomendar promoção por desempenho com base no microbenchmark. A contenção
da linha de source e otimizações adicionais da enumeração continuam em K3;
esta entrega não é uma reescrita set-based de toda a construção inicial.

## Etapas de desenvolvimento e aceite

A validação do primeiro bundle após instalação não encerrou K3 ou K9. Foram
reproduzidos dois caminhos corrigíveis sem retirar cercas de segurança:

- Após redução por pressão, `PUBLICATION` ignorava feedback de recuperação.
  O lote podia ficar em um registro mesmo com publicações rápidas e memória
  disponível. Agora duas publicações produtivas e saudáveis permitem cada passo
  de recuperação, somente até a base. Metadados não fazem o lote crescer.
- O controller mantinha a trava adquirida por `admit_run` quando a admissão
  era recusada ou a materialização não criava wave. Agora encerra a transação
  dessa tentativa antes de outra source ou da próxima etapa global. Falha de
  planejamento continua sendo rollback; não há commit em `finally`.

Testes com duas conexões PostgreSQL verificam cerca mantida durante a admissão,
liberação depois do no-op, isolamento da próxima source e rollback em falha,
com expiração de ORM ligada e desligada. O ordenamento e os validadores de
configuração permanecem iguais. Isso não prova que toda a contenção do bundle
venha desse caminho: replanejamento e liberação globais continuam tendo locks.
Os timeouts de API e o HTTP 404 histórico da PAR não integram este ajuste.

| Etapa | Estado | Entrega e condição de conclusão |
| --- | --- | --- |
| K0 Decisões e referência | Registrada | Plano e tarefa interna da candidata; conclusão do marco local não encerra o plano integral. |
| K1 Extração do Kei | Validada localmente | Commit `ff111ea`; produtor único, consumidores separados, manutenção, runtime e diagnóstico integrados. Não equivale a publicação ou ganho de escala comprovado. |
| K2 Medição reproduzível | Recorte local entregue | Séries AB/BA com esperas reais e totais iguais, repetição PG por processo e comparação de captura. Evidência permanente inclui resultados desfavoráveis. Escala representativa e ganho global permanecem abertos. |
| K3 Contenção e carga inicial | Parcial | Captura por chaves admitidas em lote; recuperação do lote de publicação abaixo da base; transações de materialização vazias encerradas antes da próxima source/etapa. Cerca de source, SKIP LOCKED e quotas preservados. Contenção global e escala ainda abertas. |
| K4 Diferencial e rodízio | Validado no recorte local | Justiça, deltas sem republicar projeto inativo, reassociação sem rescan, checkpoints, rollback e mudanças durante bootstrap cobertos. Carga concorrente representativa da VM ainda não validada. |
| K5 Recuperação e diagnóstico | Parcial | Janelas mostram lote, decisões, crescimento e extremos de recursos. O grafo identifica componente/etapa por lista fixa, sem nomes livres/SQL/PAR. Feedback não atravessa pausa/rollback/manutenção. Recuperação operacional ampla ainda não aceita. |
| K6 Regressão e documentação | Candidata funcional validada localmente | 482 casos distintos aprovados, cinco skips esperados; roteiro e duas séries permanentes. Não houve build/boot de imagem nem aceite de desempenho. |
| K7 Publicação na main | Entrega para teste controlado | Publicação desta candidata autorizada pelo operador em 10/12 e incluída nesta entrega; sem promover outros leitores, instalar a VM ou declarar ganho global PG. |
| K8 Instalação e medição na VM | Duas revisões analisadas | Bundles 140611 e 150455 confirmam `b3fd97b` e `28892cb` instaladas pelo operador. Recuperação e vazão melhoraram, mas oscilação de I/O e contenção persistem. Estabilização/diagnóstico exigem nova janela útil. |
| K9 Aceite do recorte | Pendente | Correção, desempenho e regressões comprovados; registrar pendências fora do recorte sem declarar os planos globais concluídos. |

### K2 Medição reproduzível

- [ ] Criar ensaio repetível de enumeração, aplicação e publicação, incluindo
  sources de escala representativa, bloqueadas e já cobertas com deltas no mesmo
  cenário de carga. O ensaio local de 1.000 + 2 objetos já foi entregue.
- [x] Registrar revisão, configuração, cardinalidade, índices, recursos, janela
  de medição e critérios de comparação. Usar dados sintéticos locais.
- [ ] Medir objetos confirmados/s de relógio e em trabalho, SQLs/objeto,
  tempo por fase, espera, memória e impacto no fluxo de transferência simulado.
- [ ] Comparar com a base sem usar manutenção/reinício como parte da janela útil.
- [x] Preservar resultados reproduzíveis fora de arquivos temporários quando
  forem necessários para aceitar uma otimização futura.

### K3 Contenção e carga inicial

- [ ] Identificar locks e consultas dominantes com PostgreSQL real, EXPLAIN e
  número de consultas, sem inferir causa somente do uso baixo de CPU.
- [ ] Reduzir tempo segurando linhas de source e metadados. Qualquer alteração
  de trava precisa manter validação de geração/discovery, atomicidade e captura
  das mudanças concorrentes; não apenas remover `FOR SHARE`.
- [ ] Evitar hidratação por objeto quando um lote SQL puder produzir o mesmo
  resultado. Reutilizar a publicação derivada em lote que já existe.
- [ ] Preservar ledger/contribuições/recibos e compensação para retries,
  exclusões, mudanças de associação e alterações durante a enumeração.
- [ ] Confirmar plano indexado de paginação e limites de memória, linhas e tempo.
- [ ] Não sacrificar correção ou reiniciar preparações para demonstrar ganho.

### K4 Diferencial e rodízio

- [ ] Validar que só sources e projetos afetados são republicados.
- [ ] Cobrir duplicação, ordem de eventos, alteração/exclusão de objeto e
  confirmação OCI sem dupla contagem de arquivos ou bytes.
- [ ] Cobrir re-discovery/invalidação real sem confundir restart do processo
  com reinício da preparação, nem publicar mistura de gerações.
- [ ] Confirmar que sources concluídas liberam turnos e deltas reais continuam
  recebendo oportunidades durante a construção inicial das demais.
- [ ] Validar aumento/redução adaptativos sem estourar recursos, bloquear as
  menores ou entrar em polling acelerado permanente por lock/ausência de trabalho.

### K5 Recuperação e diagnóstico

- [ ] Ampliar testes de queda antes/depois do commit, falha de confirmação,
  perda de conexão, timeout, contenção e reinício da aplicação/Kei.
- [ ] Retomar automaticamente somente quando a propriedade e o estado durável
  permitirem comprovar segurança. Heartbeat vencido não prova morte do executor.
- [ ] Nunca apagar operações desconhecidas nem liberar manutenção só por idade.
  Quando não houver prova segura, manter pausa e indicar causa e procedimento.
- [ ] Confirmar que o bundle identifica o dono da espera, revisão, fase,
  checkpoint, último avanço, taxa efetiva e reinícios relevantes.
- [ ] Validar disponibilidade do diagnóstico em manutenção/falha, respeitando
  dependências reais de banco, espaço, rede e validade da PAR.
- [ ] Garantir os textos de progresso e preservação de rolagem ao atualizar a tela.

## Critérios de conclusão técnica

Uma otimização só fica concluída quando produzir o mesmo resultado de uma
referência independente, sem consultas de inventário nos GETs, sem reset de
checkpoints e sem regressão nas barreiras de manutenção. Também deve demonstrar
ganho reproduzível no gargalo a que se destina, com limites explícitos e sem
transferir a demora para outra fase ou prejudicar a transferência de arquivos.

Não há SLA numérico de produção aprovado neste recorte. Não prometer conclusão
de milhões de objetos em segundos com base em testes pequenos. Se o ganho
necessário exigir mudar contrato, precisão, orçamento global ou arquitetura,
apresentar medições, alternativas e impacto ao operador antes da mudança.

Para o aceite operacional, usar pelo menos dez minutos úteis fora de manutenção
e preferir janelas comparáveis. Conferir progresso confirmado, espera, locks,
reinícios, CPU, RAM, I/O e saúde das transferências. O operador fornece a
instalação e o bundle; este plano não autoriza intervenção direta na VM.

## Limites de autonomia e decisões que interrompem o trabalho

Pode prosseguir sem nova confirmação: análise, reprodução local, implementação
reversível na branch isolada, testes, ajustes de consultas que preservem semântica,
diagnóstico sem dados sensíveis, documentação e commits locais. Ajustar o perfil
experimental somente no ensaio, registrando-o, sem alterar limites da VM.

A autorização de 10/12 cobria a candidata anterior. Em 11/12 o operador
autorizou publicar M1–M4, incluir o ajuste visual U1 após os testes e priorizar
a correção S1 do Sei antes da publicação. Não autoriza intervenção na VM,
ativação de agendas/leitores ou operações cloud. Pedir decisão antes de:

1. Publicar alterações além desta candidata, instalar na VM ou usar uma janela real.
2. Alterar precisão, colunas/contrato CSV, semântica de completude, fontes
   incluídas, política de reutilização ou exigência de PAR da agenda.
3. Mudar substancialmente recursos de banco/transferência, arquitetura,
   persistência ou cobertura de leitores além do recorte executivo aprovado.
4. Executar DDL destrutivo, descartar checkpoints/históricos, limpar dados ou
   remover imagens fora da retenção já aprovada.
5. Fazer chamadas reais AWS/OCI, usar/substituir/revogar PAR, ativar cron,
   criar restores/discoveries ou alterar permissões/versionamento do bucket.
6. Resolver sobreposição com alterações do operador na árvore original.

Se faltar dado externo indispensável ou uma capacidade do executor, registrar
o impedimento e esgotar alternativas locais úteis. Não inventar aceite nem
trabalho em segundo plano para contornar uma tarefa interna pausada.

## Diário e próxima ação

| Data | Registro | Próxima ação |
| --- | --- | --- |
| 10/12/2026 | Bundle 205954Z identificou maior custo em índices auxiliares. Upserts experimentais sem ganho total foram descartados; remoção de facts esparsos recebeu páginas com buscas completas, proteção de tenant/tabela e rollback integral. 184 casos distintos aprovados. Publicação na main autorizada. | Instalar pelo fluxo normal, sem reset de checkpoints; comparar 15 minutos úteis de vazão, input_indexes e pressão do PostgreSQL. K3 permanece aberto. |
| 10/12/2026 | Bundle 192913Z confirmou static publicada e netskope em enumeração. Medição de fases, falhas e chamadas SQL implementada; consultas diagnósticas finais adiadas nos turnos iniciais compartilhados, sem alterar trabalho ou barreiras. 243 casos distintos aprovados. Operador autorizou publicar na main após os testes, sem atualizar a VM. | Instalar pelo fluxo completo, preservar checkpoints e coletar nova janela de 15 minutos úteis. Usar as fases para escolher a próxima otimização de K3. |
| 09/12/2026 | Nome aprovado; primeira extração implementada em `ff111ea`, com validação local e sem publicação/deploy. | Preservar a base e preparar comparação de desempenho. |
| 09/12/2026 | Operador solicitou plano e tarefa interna para continuidade autônoma. Referência KEI-01 registrada; criação de novo executor recusada por tarefa anterior pausada e não concluída. | Retomar a tarefa existente na aplicação para habilitar continuação automática. |
| 10/12/2026 | Operador autorizou preparar a primeira versão para implantação e validação; nova tarefa interna criada com sucesso. | Concluir ensaio comparativo, regressão e roteiro operacional da candidata. |
| 10/12/2026 | Identificada leitura com uma consulta de lock por mudança capturada. Implementada aquisição em lote; um protótipo IN revelou Seq Scan e foi substituído por buscas correlacionadas nas chaves primárias. | Confirmar planos normal/genérico, concorrência, rollback e resultados executivos antes do aceite técnico. |
| 10/12/2026 | Planos, concorrência e regressões confirmados. Candidata funcional com 482 casos distintos aprovados; duas séries PG não confirmaram aceleração total, apesar de menor espera. | Preservar resultados desfavoráveis e pedir decisão sobre publicação para validação controlada ou continuidade prévia de K3. |
| 10/12/2026 | Operador autorizou enviar a candidata à main para teste controlado. Rechecagem de publicação: 77 casos aprovados e cinco skips esperados, sobrepostos à rodada anterior. Publicação inclui a implementação e suas evidências, preservando os limites de desempenho. | Operador instala pelo fluxo completo e fornece bundle de janela útil; K3, K8 e K9 permanecem abertos. |
| 10/12/2026 | Bundle 140611 após instalação confirmou 56 sources publicadas, sete bloqueadas e duas em preparação. Quinze janelas completas mostraram aproximadamente 56 cópias derivadas/s; acumuladores por source incluem revisões anteriores. | Reproduzir e corrigir o lote que não se recupera, sem aumentar tetos ou ignorar locks. |
| 10/12/2026 | Operador autorizou corrigir e publicar. Recuperação gradual e encerramento de transações vazias do controller implementados, com provas locais e telemetria adicional. | Publicar após regressão; operador atualiza e envia nova janela útil, sem reset de checkpoints. |
| 10/12/2026 | Bundle 172246Z confirmou avanço sem reinícios, mas expôs contagem incompleta das cópias na telemetria. Operador autorizou corrigir e publicar: métricas unificadas, cópia privada sob alterações e liberação de restores por source. Regressão concluída com 366 casos distintos aprovados e limites preservados. | Publicação autorizada nesta rodada; operador instala pelo fluxo completo e fornece dois bundles separados por 15 minutos úteis. K3 permanece aberto. |

**Próxima etapa operacional:** após a publicação autorizada, o operador pode
instalar pelo fluxo completo e seguir o roteiro de validação, sem reset dos
checkpoints. Coletar bundle de 10–15 minutos úteis fora da manutenção para
avaliar progresso e saúde. Não anunciar ganho operacional antes desse aceite;
o trabalho de escala de K3 não está concluído.

Atualizar estado, evidência, commit e próxima ação ao concluir cada marco.
Não marcar K3 a K9 concluídas por ter entregue apenas o novo container.

### Continuação local — 11/12, após recuperação assistida

- Operações: o indicador de atualidade acompanha mudanças de disponibilidade mesmo
  quando os dados dos cartões não mudam; ao trocar de projeto é removido. O teste
  real em Chromium cobre disponível, desatualizado, data ausente e troca de
  projeto: 4 testes de operações aprovados. Nenhum leitor foi ativado.
- Monitor: uma comparação local de 27 waves ultrapassou o limite de 25 por
  página e recusou a promoção depois de uma divergência na última wave. O
  teste confirma que não se aprova apenas a primeira página, sem alterar flags.
  A regressão conjunta de monitor e métricas concluiu com 39 casos aprovados,
  incluindo PostgreSQL temporário local.
  Um teste adicional confirmou que uma promoção por projeto continua válida
  quando o monitor global é desativado, sem ativar a fila de transferências.
  Esgotar o orçamento de tempo ou de bytes na comparação também foi testado:
  nenhum dos dois casos publica flag ou prova parcial, nem deixa operação aberta.
- Uma nova rodada da suíte de custo e equivalência passou em 32 casos, incluindo
  SQLite e PostgreSQL. Como houve outras cargas locais concorrentes, seus tempos
  não são prova de ganho; permanece válida a decisão anterior de não incorporar
  o cache de cabeça sem ganho reproduzível no Root completo.
- A instrumentação detalhada aponta `flush_membership`, `flush_ledger`,
  `flush_auxiliary` e `indexes_cost_units` como candidatos para investigação.
  A alteração de relógios de custo abaixo passou em séries isoladas do Root e
  em verificações adicionais; outras candidatas sem ganho comprovado foram
  descartadas. Isso não encerra a investigação global de carga e contenção.
- Um experimento de conflito protegido para membership eliminou uma leitura
  por lote e passou nos quatro cenários sintéticos em SQLite e PostgreSQL. Duas
  séries mostraram resultados mistos no Root completo: alteração e exclusão
  pioraram na primeira série. A candidata permanece somente no teste e não foi
  incorporada; faltam também testes de concorrência e protocolos desconhecidos.
  Evidência: `docs/evidence/kei-membership-guard-root-20261211.json`.
- Relógios de restore de custo: Root sintético de 300 objetos arquivados abertos
  fazia 300 gravações SQL individuais. Candidata local agrupa somente o pacote
  limitado de entrada, antes das células e publicações, mantendo a transação.
  Em PostgreSQL, a mediana do Root inicial passou de 1,72 s para 0,73 s na
  comparação da implementação real; alterações e exclusões também foram
  comparadas. Casos de rollback, identidades repetidas e isolamento entre
  tenants passaram em SQLite e PostgreSQL. Ensaio sintético não garante ganho na
  VM; os cenários sintéticos não substituem validação operacional.
  Evidência: `docs/evidence/kei-archive-clock-batch-root-20261211.json`.
- Falha depois de gravar os relógios em lote: teste no Root confirmou que o
  savepoint desfaz a gravação auxiliar, preserva a atualização principal,
  invalida a geração afetada e reconstrói o relógio; aprovado em SQLite e
  PostgreSQL local (2 casos).
- Comparação ampliada das estruturas auxiliares: seis casos passaram em SQLite
  e PostgreSQL, cobrindo construção inicial, fechamento e exclusão. Além das
  projeções antes comparadas, foram conferidos cabeças, checkpoints, gerações e
  membros do inventário, quadros e publicações de custo. Outros testes locais
  rodavam simultaneamente; os tempos desta rodada não são prova de desempenho.
- Isolamento entre gerações e tenants: o mesmo lote removeu um relógio da
  geração ativa e atualizou a substituta, sem tocar outro tenant. O teste também
  confirmou rollback e rejeição de identidade duplicada nos dois bancos locais.
- O bundle 071726Z confirma atualização para `7ca8780` e manutenção encerrada;
  a wave 118 parou no preflight por divergência de região. Isso não valida a
  vazão do Kei nem autoriza alterar a source ou executar operações AWS.
- Bundle 074900Z: reprocessamento da wave #118 excedeu 65.535 parâmetros;
  a source já estava corrigida e o pipeline permaneceu `NEEDS_ATTENTION`.
  A candidata local pagina 500 objetos por vez em uma única transação e inclui
  diagnóstico correlacionado, sem SQL ou parâmetros. Teste PostgreSQL com
  267.880 objetos passou; duração/pressão em produção não foram validadas.
  Não há checkpoints intermediários: um erro antes do commit desfaz as páginas.
  Evidência: `docs/evidence/wave-reprocess-bounded-20261211.json`.
- Seleção de sources concluídas: no mesmo bundle houve cancelamento por prazo
  da consulta de seleção do Kei. Um ensaio PostgreSQL sintético com 500 mil
  alterações mostrou varreduras repetidas da fila no plano correlacionado;
  buscas pontuais tiveram plano diferente. Isso não comprova o plano da VM.
  Nenhuma substituição foi incorporada: ainda é necessário comprovar rodízio,
  ausência de inanição e equivalência com grande número de sources.
- Continuação após bundle 173409Z: seleção candidata lê até 16 sources por
  oportunidade, verifica alterações por chaves diretas e avança o cursor mesmo
  em páginas ociosas, na transação do Root. Reparentamento, bootstrap coalescido,
  retorno circular e rollback foram testados. Em PostgreSQL local, fila sintética
  de 500 mil chaves: consulta correlacionada 592,639 ms; seleção limitada
  70,615 ms em um ensaio, com timeout de instrução de 3 s. As consultas não
  fazem exatamente o mesmo percurso: a candidata inclui retorno circular até
  uma source com trabalho. Não é benchmark da VM;
  a validação sob tráfego real continua necessária. A suíte focada aprovou
  21 testes (um skip SQLite específico de plano PostgreSQL); o ensaio denso
  final e isolamento de namespaces aprovaram mais três (um skip). A regressão
  integrada ampla foi interrompida por lentidão de disco após 27 aprovados;
  a repetição em banco descartável também foi interrompida. Nenhuma dessas duas
  rodadas incompletas deve ser apresentada como regressão ampla concluída.
  Uma terceira rodada foi concluída: 93 testes integrados aprovados em SQLite
  e PostgreSQL temporário em memória, com fsync desativado somente no banco
  descartável. Os testes anteriores de fila densa e rollback usaram PostgreSQL
  local com gravação normal; nenhuma rodada mede desempenho ou durabilidade da VM.
- Poll de restore com liberação parcial: conjuntos de 1.000 a 50.000 objetos
  pendentes usam intervalo de 10 minutos; abaixo de 1.000 mantêm 5 minutos.
  Sem disponibilidade parcial e demais políticas preservam a regra anterior.
  A mudança reduz a frequência nessa faixa, com até 5 minutos adicionais para
  observar novos objetos; não altera jobs ou cópias já em andamento.
  Oito testes direcionados de polling passaram.
- Repetição integrada de reprocessamento, custo, monitor e interface: 31 casos
  aprovados antes da interrupção manual aos 497 s; ela não constitui regressão
  completa. Os resultados das suítes específicas anteriores continuam
  registrados separadamente; a regressão subsequente é registrada abaixo.
- Nova regressão de custo, monitor e instrumentação concluída: 82 aprovados,
  incluindo PostgreSQL local; 22 casos de navegador ficaram desabilitados nessa
  execução e passaram em execução separada com Chromium local (22 aprovados).
  Os testes adicionais de isolamento e rollback passaram separadamente nos dois
  bancos; os seis cenários de equivalência ampliada também passaram. Suítes
  sobrepostas: não somar os números como casos únicos. Nenhum leitor foi ativado.
