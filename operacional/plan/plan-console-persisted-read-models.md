# Plano — console leve e resumos persistidos do Raijin

**Criado em:** 01/12/2026.

**Recorte de desempenho em 09/12/2026:** o desenvolvimento do produtor dedicado
Raikō::Kei e das melhorias de preparação/diferencial passa a ser acompanhado no
[plano KEI-01](plan-raikou-kei-statistics-performance.md). A primeira extração
está validada localmente em `ff111ea`; não encerra este plano, não promove outros
leitores e não autoriza publicação/deploy. Em 10/12 o operador autorizou preparar
a primeira candidata para implantação/validação e a tarefa interna foi criada
com sucesso. O plano KEI-01 acompanha as medições e os gates desse recorte;
não há mais impedimento de tarefa anterior pausada para esse desenvolvimento.

**Candidata KEI-01-RC1 em 10/12:** funcional e validada localmente, com aquisição
de mudanças em lote (`f90c729`) e 482 casos distintos aprovados nesta rodada.
Duas séries PostgreSQL não demonstraram menor mediana total; desempenho e K3
continuam abertos. O operador autorizou publicar esta candidata na main para
teste controlado, e a publicação integra esta entrega. Essa exceção KEI-01
não promove outros leitores, não instala a VM nem encerra este plano.

**Status:** EM IMPLEMENTAÇÃO — fundação, reconstrução integral/CLI, executivo, navegação, filas, atividade e observabilidade testados localmente; leitores restantes, custos/séries/artefatos e promoção/aceite na VM ainda pendentes.

**Limite de publicação confirmado em 03/12/2026:** desenvolver e publicar este
plano exclusivamente em `feature/console-persisted-read-models`. A autorização
anterior de enviar diretamente à `main` foi substituída para esta refatoração.
Não promover/mesclar em `main` nem atualizar VM sem nova autorização específica.
Os registros abaixo que citam commits históricos na `main` descrevem a situação
anterior à separação; não são a política atual de publicação.

**Exceção específica aprovada em07/12/2026:** para entregar o marco executivo,
o operador autorizou validar e publicar na main a fundação compartilhada com
suas migrações e o CSV manual, por aceite focado E-CSV, sem esperar F5 global.
Os demais leitores ficam desativados por padrão. Isso não encerra este plano,
não promove os outros painéis nem autoriza atualizar VM, bootstrap em produção
ou chamadas cloud. O plano consumidor registra a execução deste marco.

**Rodada atual:** R01/D01 aprovada — último inventário completo e parcial separado; piloto em projeto pequeno concluído. F1–F4 em implementação e validação local; F5/aceite operacional pendente, sem janela de produção autorizada.

**Correção de contenção aprovada em09/12, validada localmente:** o bundle065241
da main741b94d mostrou75% do tempo das janelas em admissão/finalização da
manutenção, não em cálculo. Cercas normais compartilham a trava do controle;
entrada/marcação/saída permanecem exclusivas, sem ignorar operações ou leases.
Status em NORMAL não segura a barreira durante inspeções do domínio. Tokens,
gerações, recuperação comprovada de snapshots e limites Root permanecem iguais.
Sem novo schema, replay, ativação de leitores, VM/cloud ou aceite F4/F5.
170 casos distintos selecionados aprovados, sem skips/falhas finais, com
concorrência/Root/PostgreSQL/HTTP/exportação e Chromium. Evidências no runbook
de manutenção; não é suíte global nem ganho sustentado já medido na VM.

**Publicação executiva aprovada em09/12, validada em recorte local:** o bundle120041 ainda
executava741b94d, sem a cerca compartilhada. Sete sources avançavam, sem reinício
de preparação; cinco esperavam mais de99,6% do tempo na fase de publicação.
Adicionada faixa paga de cópia derivada no mesmo Root/lock/transação: até16
páginas/16.000 linhas/8 sources, rodízio após cada página, janela cooperativa
de0,75s dentro do prazo Root e rollback integral. Entrada de domínio mantém seu
teto; snapshots, cobertura, token e deltas permanecem os existentes. Métricas
separam páginas/objetos copiados de entradas e de espera da manutenção. Sem
novo schema, outro produtor, reset de checkpoint, VM/cloud ou liberação global
de leitores. A autorização atual permite publicar estas correções isoladas na
main; não inclui a fundação privada posterior ao schema123 nem encerra F4/F5.
Na main candidata/schema123,281 casos distintos aprovados,1 skip esperado no
SQLite (contrato de trava aprovado em PostgreSQL), sem falhas nos cinco recortes
finais. A correção privada a02a871 foi reaplicada isoladamente como4ec4da6;
publicação paga em778aa68/e4281f1. Sem aceite de escala/VM/F4/F5. Contrato,
limites, medições e evidências na documentação dos modelos persistidos.

**Rodízio executivo R09 aprovado em08/12:** turnos iguais por source na carga
inicial, alternância persistida para deltas e publicação rotativa, preservando
checkpoints e orçamento. Último turno separado do avanço na tela/bundle. Sem
nova migração (schema122), outro produtor, promoção de leitores/F5 ou VM/cloud.
Validação registrada no plano consumidor e no runbook executivo; não encerra
o plano global nem amplia a exceção E-CSV.

**Ajuste executivo aprovado em08/12, validado localmente:** isolamento por source;
discovery falho/informação ausente não retém as demais. Totais integrais continuam
desconhecidos quando faltar cobertura; subtotais disponíveis são rotulados
parciais. CSV v2 aprovado com situação/motivo em duas novas colunas (14 ao todo),
preservando todas as sources e deixando números desconhecidos vazios. Usa os
mesmos pontos/cobertura, sem inventário no HTTP ou novo produtor. Não libera
outros leitores nem substitui F5. Ver o runbook executivo e a rodada R06 do
plano consumidor.439 casos distintos selecionados aprovados/0 skips/falhas
pendentes; não é regressão integral nem aceite F5. Sem VM/cloud.

**Decisão do bordo em08/12:** operador aprovou ordenar amostras por data DESC e,
no empate, maior ID primeiro no limite360. A implementação/validação desse
desempate permanece pendente enquanto se prioriza o incidente executivo;
não altera os gates ou constitui aceite do pipeline de capacidade completo.

**Eficiência executiva em08/12 — R07 do plano consumidor:** publicação apenas
dos projetos afetados, rotação das sources já cobertas com alterações capturadas
e progresso por source na tela/bundle, sem inventário no HTTP ou novo produtor.
383 casos distintos selecionados aprovados/0 skips ou falhas finais, em
SQLite/PostgreSQL locais e Chromium. Checkpoints anteriores/rollback preservados,
schema121 e política de reutilização do CSV mantidos. Não conclui este plano,
não libera os demais leitores/F5 nem autoriza VM/cloud. Ver runbook executivo.

**Abrangência confirmada em 02/12/2026:** aplicar à ferramenta inteira. O executivo
é o primeiro consumidor, não o limite da entrega. Catálogos, fila rica, status,
métricas, gráficos, relatórios, custos/previsões e exportações permanecem no escopo.
Isso não transforma autorização de implementação local em promoção global da VM.

**Sequenciamento planejado em 02/12/2026:** implementar e aceitar este plano
antes da [automação do resumo executivo](plan-executive-summary-export-automation.md),
que consumirá os mesmos modelos de leitura, sem outro consolidador.

**CSV detalhado — decisão aprovada em 06/12/2026:** inventários de source/projeto,
manifesto, tarefas e eventos terão exportador separado somente leitura, com
snapshot PostgreSQL e limites próprios, sem geração na requisição. Perda do
snapshot reinicia apenas a tentativa parcial, após retirada segura dos parciais;
arquivos concluídos são preservados. Executivo/automação permanecem nos modelos
persistidos, sem outro consolidador. Essa decisão substitui o desenho privado
de inventário na fila Root como solução de escala, não os gates nem o escopo.

**Responsáveis:** operador/proprietário do produto nas decisões; implementação e validação técnica pelo desenvolvimento.

## Execução priorizada — ajuste aprovado em 06/12/2026

O operador aprovou acelerar a execução sem reduzir escopo ou segurança.
A estimativa anterior de aproximadamente 90% deixa de ser a medida de entrega;
acompanhar os fluxos aceitos abaixo. Não há ETA integral confiável neste ponto.

**Prioridade reforçada pelo operador em07/12:** disponibilizar o necessário
para implementar o plano consumidor de exportação automática do RESUMO
EXECUTIVO. Os cinco CSVs detalhados e o fechamento do flight board não são
dependências de dados desse consumidor. Auditar/fechar primeiro o contrato de
projeto/source, totais exatos, cobertura OCI, tiers, conta, última cópia UTC e
referência coerente. Não iniciar outra estrutura do bordo enquanto se resolve
esse sequenciamento. O escopo integral desta refatoração permanece aberto.
O operador APROVOU substituir o gate F5 GLOBAL, somente como dependência do
próximo plano, pelo aceite específico do contrato executivo (E-CSV). A aprovação
do sequenciamento não comprova os critérios desse aceite nem autoriza deploy
ou execução cloud. O restante da refatoração continua sujeito ao F5 integral.

**Retomada após os patches de interface de07/12:** os ajustes solicitados
separadamente já estão na main até `b3f216e`. A feature continua em117 e ainda
precisa incorporar os novos totais, consentimento auditável de import e modais.
O recibo24 canônico da main é diferente do recibo24 privado: a próxima
convergência deve reconhecer apenas descrições/hashes conhecidos, preservar os
recibos e recusar combinações incompatíveis antes de DDL. Não basta mudar o
número de versão. O operador também confirmou PostgreSQL com limites/retenção
para os CSVs executivos; essa escolha não bloqueia mais ECSV-01 e não modifica
o exportador detalhado separado. O gate E-CSV permanece atendido; integração,
entrega manual executiva, demais leitores e F5 não são declarados concluídos.

1. **Integração main → feature — CONCLUÍDA LOCALMENTE.** Incorporados os patches
   da main até `60a7f0c`, preservando leitores persistidos, comportamento da
   interface e recibos de migração. Monitor persistido adaptado às mesmas regras
   de elegibilidade, prioridade e páginas de cinco waves. Isso NÃO é promoção
   feature → main nem aceite operacional.
   Hotfix de contexto incorporado com 24 testes Chromium aprovados, inclusive
   indicação de publicação persistida antiga/em preparação.
   Nova integração até `d125027` FECHADA LOCALMENTE: discovery pontual e controles da
   atualização preservados. Recibos23 distintos de main/feature convergem pelo
   schema108 sem reescrever histórico, rascunhos ou reservas; família receitada
   ausente/incompatível é recusada antes de DDL.590 casos distintos aprovados,
   0 skips:218 backend,107 regressão vizinha e265 Chromium/contratos frontend.
   Os62 casos aprovados antes da interrupção foram reutilizados; os156 falhos/
   pendentes passaram na retomada, após corrigir duas expectativas antigas do
   replay105. Captura pontual alimenta a outbox/Root existentes e mantém o último
   completo separado do inventário vivo; cancelar não apaga os metadados.
   Guardas de perda integral receitada e quatro casos de captura são subconjuntos,
   não somas adicionais. Nenhum teste vivo; sem prova em milhões/F4/F5.
   Não é publicação/ativação na main ou VM; detalhes no runbook, convergência108.
2. **CSV ponta a ponta — FLUXO LOCAL FECHADO; escala/homologação pendentes.**
   Solicitação/autorização na interface, admissão, supervisor/inicialização,
   configuração, snapshot somente leitura, geração limitada, download e
   retenção/limpeza estão integrados nos cinco formatos, usando os mesmos
   provedores e journals. Não é promoção ou aceite operacional.
   Supervisor e CLI privada já conectam os cinco provedores, recuperação e
   retenção aos journals compartilhados, fora do Root. Migração103 inativa,
   preflight do recibo, launcher/mounts opcionais, limites físicos e readiness
   estão implementados e validados localmente.
   Admissão/URLs/UX públicas dos cinco formatos estão conectadas e testadas
   localmente, inclusive HTTP→CLI em outro processo→download com storage/chave
   provisionados, chamadas SDK AWS/OCI proibidas e bytes iguais aos serializers
   atuais. Reserva e inscrição são atômicas; mesma intenção concorrente não
   duplica quota. Todos os seis URLs CSV opt-in impedem fallback síncrono.
   Links salvos preservam tipo/ID após login/MFA/troca de senha, sem destino
   livre de redirecionamento nem geração automática. Arquivos prontos mantêm
   download com novas admissões desabilitadas e em manutenção. O limite de
   output nativo é dimensionável pela política, sem o teto fixo anterior de1GiB.
   Fechamento do fluxo:331 casos distintos aprovados, sem somar aos167 abaixo.
   Artefatos `prm-detailed-*.xml` e descrições no checkpoint ativo do runbook;
   os7 casos Chrome inicialmente opt-out em Auth têm aprovação na suíte
   dedicada de atualização. Uma sobreposição do fluxo HTTP foi descontada.
   Ainda faltam mounts/cgroups reais, carga representativa e aceite completo.
   Configuração OFF por padrão; nenhum job/serviço habilitado na VM.
   Validação desta integração: 51 casos distintos aprovados, sem skips,
   incluindo PostgreSQL real e regressão do Root/retenção/downloads. Artefatos
   `prm-native-supervisor-{final,ready-guards,phase-budget,neighbor-regression}.xml`
   em `.worktrees/test-env/`. O profiling com prazo estendido foi somente
   diagnóstico; a aceitação usou o limite original de 2s por fase. Antes da
   admissão pública, migração/preflight agora impedem fallback do Root quando o
   journal nativo obrigatório estiver ausente ou incompatível, mesmo perdendo
   ambas as tabelas. O startup FULL adiciona o serviço somente com opt-in de
   host validado; a prontidão passa a exigi-lo sem alterar os cinco participantes
   obrigatórios da manutenção. Detalhes no runbook, seção de implantação v103.
   Fechamento da implantação local:167 casos distintos aprovados/0 skips, em
   SQLite/PostgreSQL real e launcher simulado. XMLs locais
   `prm-native-{schema103-service,supervisor-deployment,upgrade-readiness,launcher-guards}-final.xml`
   em `.worktrees/test-env/`. Uma sobreposição entre as suítes foi descontada;
   não somar esse número aos51 anteriores. Corrigidos teste de espaço livre
   volátil e equivalência INTEGER64 do SQLite, mantendo recusa de int4 no PG.
   Não é prova de mounts/cgroups, escala representativa ou aceite na VM.
3. **Auditoria dos leitores — EM IMPLEMENTAÇÃO.** Conferir matriz de rotas e usos reais
   da interface; comprovar leituras limitadas, estados ausente/antigo, ações,
   permissões e isolamento. Nenhuma consulta pesada como fallback silencioso.
   Matriz residual confirmada em06/12 no runbook: histórico de pipelines,
   flight board, detalhes de observabilidade, grupos, previews, objetos de wave,
   sessões e GETs de validação cloud. Distinguida de legados corretamente atrás
   de flags OFF; não é auditoria integral nem prova de planos/carga.
   Consumidor de histórico de pipelines migrado localmente: uma resposta
   paginada de20 execuções para tabela e ações, com cancelamento por
   source/projeto, descarte de respostas antigas, preservação em erro e
   backoff do coordenador existente. Leitor opt-in usa pontos persistidos;
   GET não atualiza lifecycle/commit. O controller assume os manuais sem
   duplicar o refresh dos agendados nem liberar gates NEEDS_ATTENTION.
   Recorte validado em252 casos distintos (33 Chromium,210 contratos frontend,
   9 bordo/validação isolada),0 skips. XMLs `prm-pipeline-*` no diretório de
   evidências; não somar às rodadas anteriores nem considerar aceite F4/F5.
   Backend de pipelines: insumos privados no Root, com contadores compensáveis
   por execução e pontos de tempos por wave limitados a2KiB, sem tabelas ou
   consolidador adicional. Schema104 solicita somente replay/paginação de
   metadados ativos; manifesto de atualização alinhado. Não ativa leitores nem
   muda o GET nessa revisão104. A revisão105 conecta pai, navegação,
   lifecycle operacional e gate independente de comparação/rollback por source.
   Insumos validados em248 casos distintos,0 skips (descontadas sobreposições):
   captura/compensação/replay, isolamento de falha do job, gerações, CSVs,
   prontidão e migrações. PostgreSQL readonly e EXPLAIN com20mil fatos
   sintéticos comprovaram os dois seeks; não é prova de escala integral/F5.
   XMLs `prm-pipeline-*` e discriminação no runbook. Nenhuma mudança na VM.
   Integração105: edges de pertencimento/tempos, contadores compensáveis do
   conjunto publicado e guardas antiga/nova execução são atômicos com o ponto
   da wave. Publicação avança sob tráfego contínuo de waves irmãs, mantendo
   STALE enquanto houver pendência; primeira cobertura incompleta responde503.
   Parâmetros/estado também geram atualização dirigida, sem depender de mudança
   nas contagens. Migração somente de metadados e GC V42→V43; política de
   comparação2 inclui execuções ausentes nos dois namespaces. Flags OFF por
   padrão e nenhuma ativação na VM. O contrato antigo SEM `limit` ainda
   devolve lista completa por compatibilidade: pendência explícita de
   crescimento de clientes antigos antes do aceite integral, não fallback
   do consumidor paginado. Demais leitores, escala/interferência e F5 abertos.
   Validação da integração105:595 casos distintos aprovados, sem opt-outs
   pendentes, descontadas sobreposições (60 backend,176 GC,65 operacional/HTTP,
   15 migrações,33 prontidão,246 frontend). XMLs `prm-pipeline-history-*` e
   discriminação no runbook; não somar aos checkpoints anteriores. Primeira
   página e cursor ensaiados com20mil execuções por índice composto; PG readonly,
   notificação dirigida real e histórico vazio após upgrade confirmados. Não
   equivale a regressão integral, carga representativa ou aceite operacional.
   Detalhes de observabilidade: consumidor único conectado aos nove indicadores,
   sem releitura para inserir links de tarefas. Cancelamento por navegação/visita,
   preservação em erro, retry explícito e no-op do relógio legado validados em257
   casos distintos,0 skips; XMLs `prm-observability-details-*` e ressalvas no
   runbook. As seis categorias históricas ainda consultam histórico/inventário
   no GET: seleção derivada e textos extensos continuam pendentes. Não houve
   redução do escopo nem ativação de leitor por essa alteração de interface.
   Seleção backend privada de observabilidade integrada ao Root no schema106:
   seis categorias esparsas, compensação da última tarefa/exclusões/relógios,
   visibilidade antes do LIMIT e reclassificação limitada por source. Reparo
   por IDs/tombstones com backoff, sem bloquear leitores existentes; reserva de
   turno distinta dos custos e crédito por entidade. Paginação keyset privada,
   com datas nulas separadas e cursor por categoria/namespace/geração. Migração
   vazia, preflight estrito e GC V43→V44, sem flag ou VM. Faltam DTO/GET público,
   comparação independente, controles de páginas e chunks de texto; o GET das
   seis categorias ainda é legado. Replay compacto pode percorrer milhões de
   entradas e ainda exige medição F4. Não é aceite integral nem corte de escopo.
   Suíte central:79 casos distintos aprovados (30 novos e49 Root/base),0 skips;
   complemento de upgrade/GC:17 aprovados,0 skips. XMLs
   `prm-observability-navigation-*` e discriminação no runbook, sem somar
   complementos sobrepostos. PG READ ONLY/EXPLAIN com20mil entradas invisíveis
   e20mil retries futuros confirma seeks; não é carga integral. Regressão
   ampliada da fundação28a4260 Root/painéis/GC/gerações concluída:316 aprovados,
   0 skips, em `prm-observability-navigation-root-regression.xml`; esse processo
   estava carregado antes da integração pública posterior, não a valida.
   Leitor público de detalhes conectado localmente aos nove indicadores, com
   flag global independente `observability-details` e prova por geração. As
   seis seleções usam navegação persistida + PKs da página; riscos preservam o
   pai publicado/teto anterior de20, agora limitado a128KiB, sem fallback do
   painel pai OFF. Previews2048 e chunks operacionais compartilhados de8192,
   tarefa/erro completo e navegação anterior/próxima integrados ao coordenador.
   Comparação original independente de todas as páginas/lookahead,30s/16MiB,
   PG READ ONLY, sem Root lock durante scan; gravação final curta valida mesma
   geração/revisão. Manutenção, rollback independente e503 sem prova/cobertura
   implementados. Snapshot HTTP PG REPEATABLE READ/READ ONLY aceita publicação
   concorrente sem misturar revisões; OFF preserva o legado e transação herdada
   alterada responde503. Flags OFF e nenhuma mudança main/VM. Validação:358
   casos distintos/0 skips (41 backend/HTTP/CLI/chunks,52 Chromium,210 frontend,
   6 operacionais e49 de observabilidade/navegação Root), sem somar sobreposições.
   Nenhum teste vivo. Artefatos `prm-observability-details-*` e limites no runbook. Ainda
   não é aceite integral, referência em escala real nem encerramento F4/F5.
   Sessões administrativas conectadas localmente aos três endpoints e aos dois
   consumidores, com flag global independente `console-sessions` e prova por
   geração. Quatro categorias anônimas no índice compartilhado do Root, células
   compensáveis e relógios existentes; nenhuma tabela/consolidador adicional.
   Schema107 adiciona somente um índice de prontidão na tabela de reparos e
   solicita replay de metadados de sessão, sem varredura de domínio/startup ou
   ativação. HTTP paginado lê células/índices/PKs da página; histórico preserva
   dez páginas de5, modal20 e administração5. Login/permissão/CSRF/revogação
   permanecem autoritativos; revogação bloqueia o token antes da consolidação.
   PostgreSQL comprova snapshot REPEATABLE READ/READ ONLY sob publicação
   concorrente e comparação original sem monopolizar o Root, com fence final
   de revisão. Gate30s/16MiB, rollback independente, erro503 sem fallback e
   cursores incompatíveis explícitos; novos controles traduzidos pt-BR/en-US.
   Contrato externo sem `limit` conserva array completo em ON até100; acima
   disso exige paginação com409, sem truncamento. Confirmar clientes externos
   antes da promoção. OFF mantém o legado; não é autorização de rollout.
   Fechamento em407 casos distintos aprovados, sem somar rodadas sobrepostas;
   discriminação e ressalvas no runbook. Plano PG com20mil reparos concluídos
   e20mil de outra família confirma seeks sem varredura/linhas descartadas.
   Sem ordenar pelo índice, o otimizador ainda escolhia scan: o caso foi
   corrigido e aprovado isoladamente, sem forçar o otimizador. Os cinco
   contratos finais de leitura/HTTP/reparo foram reaprovados após a ordenação,
   sem somar sobreposições. Nenhum teste vivo neste fechamento; promoção
   main/VM/F4/F5 pendentes.
   Corrigida hidratação excedente de snapshots no legado/rollback: os seis
   consumidores agora selecionam só os campos usados, preservando relatórios,
   arquivos e bloqueio de exclusão.26 casos distintos aprovados/0 skips,14 novos
   SQLite/PostgreSQL e12 de regressão Root/recuperação; XMLs
   `prm-snapshot-projection{,-neighbors}.xml` e limites no runbook. É correção
   de leitura comprovada, não causa única confirmada da memória em produção.
   Corpos necessários ainda extensos e agregados legados continuam na auditoria;
   nenhuma promoção main, ativação de flags ou mudança na VM.
   Objetos históricos: rota existente conectada ao índice do Root quando o
   relatório salvo está promovido, mantendo ordem, campos completos e contrato
   limit/offset. Pai atestado limitado, transação PG readonly/repeatable-read,
   limites físicos e recusa explícita sem fallback.39 casos distintos aprovados,
   sem skips; XMLs `prm-archive-objects-{full,parent-final,neighbors-final}.xml` e
   discriminação no runbook. Inclui HTTP/RBAC, gate real, rollback e seek PG com
   20mil nós de outro pai. Objetos correntes/legado OFF, carga representativa e
   F4/F5 continuam pendentes. Nenhuma mudança main/VM ou ativação de flags.
   Consumidor do bordo: fechamento durante resposta pendente reproduzia
   reabertura indevida no Chromium. Leitura por visita/contexto agora usa o
   coordenador comum, coalescência, prazo45s e cancelamento que também encerra
   a espera quando o transporte ignora abort. Último gráfico preservado em
   erro, backoff existente e nenhuma reconsulta por decoração. Retirados
   renderers antigos já sobrescritos (não contar como tráfego duplicado
   comprovado). Backend/availability ainda requerem migração aos insumos
   persistidos; não é encerramento de flight board, escala ou F4/F5.
   Validação deste recorte:322 casos distintos aprovados,0 skips, nos XMLs
   `/tmp/raijin-flight-board-{consumer-final,final-neighbors,english,assets-final}.xml`.
   Inclui Chromium real, coordenador compartilhado, contratos frontend,
   nove contratos operacionais e cache/versionamento. Rodadas anteriores
   sobrepostas e o ensaio de assets cancelado no sandbox não foram somados.
   Nenhuma publicação main, mudança na VM ou ativação de flags.
   Insumos do bordo: Root publica ponto privado por wave de até2KiB com
   contagens por timestamp e marcos completos, incluindo disponibilidade sem
   pedido de restore e revisões históricas. Reutiliza packet de completion,
   célula compensável e aliases esparsos; não muda o relatório filtrado.
   Schema110 acrescenta dois campos ao controle de preparação existente e
   solicita replay limitado na fila Root, sem reabrir facts.ready() ou criar
   outro consolidador. Cursor/inscrição atômicos, posição cedida por jobs em
   preparação e backoff isolado. Não ativa GET/flag nem encerra a timeline:
   lane/fila, previsões, tarefas/tentativas, availability, gates e paginação
   seguem pendentes, assim como custo/interferência da passagem de milhões/F4/F5.
   Fechamento local83 casos distintos/0 skips, em
   `/tmp/raijin-flight-board-inputs-{final,neighbors,root-final,inherited,membership-final}.xml`.
   Caso final de membership substitui o anterior; não somar a sobreposição nem
   as rodadas antigas. Inclui readonly PG, retomada/repetição, coexistência de
   publicação/erro e três EXPLAIN com20mil fatos, além de main23→110/recibos.
   Não é medição de carga representativa ou aceite; sem main/VM/flags/cloud.
   Evolução111: o mesmo ponto privado inclui última tarefa (maior ID),
   contagem/última tentativa de restore (maior data, desempate por ID), sem
   ler corpos históricos. Reutiliza índices existentes e célula compensável;
   contador de requests inválido não apaga data válida de retry. O relatório
   mantém sua ordem pública por ID. Dois campos de preparação independentes
   no mesmo controle/fila Root preservam cursor/protocolo dos objetos e
   facts.ready(); nenhuma nova passagem pelo inventário é solicitada para
   esses metadados. Lane/fila/previsões, composição pública/gates/availability
   e F4/F5 permanecem pendentes. Sem main/VM/flags/cloud nesta evolução.
   Fechamento111 em159 casos distintos aprovados, com a variante SQLite de
   plano exclusivo PostgreSQL não aplicável e seu equivalente PG aprovado.
   XMLs `/tmp/raijin-flight-metadata-{regression,local-final,plans-exact,migration,main23}.xml`
   e dois heads válidos reutilizados das rodadas diagnósticas, sem contar seus
   casos falhos.160 aprovações brutas menos uma sobreposição; regressão128+1NA
   em3291,40s. SQL exato com20mil entradas por wave e outra wave concorrente,
   índices naturais7/4 blocos sem Sort/Seq Scan. Preparo desse ensaio reduzido
   de75,381s para5,20s sem substituir testes funcionais full-model. Demais
   etapas públicas/F4/F5 continuam pendentes; não é autorização de rollout.
   Evolução112: cobertura compensável e head positivo por wave/fila, ordenado
   por data/ID, no mesmo Root. Tabela derivada mínima criada vazia evita índice
   síncrono no histórico; replay só dos segmentos preserva cursores/protocolos
   de objetos/tentativas e checkpoint global. DTO3, preflight estrito e GC45,
   sem GET/flag público. União/inner join/CONTROL/dedup entre waves, fila pronta,
   capacidade, idle, composição/gates/páginas e F4/F5 continuam pendentes.
   Fechamento112:86 casos distintos/0 skips,93 aprovações brutas menos7
   sobreposições nos XMLs `/tmp/raijin-flight-lane-{local,selector-pg,root-pg,
   migration-replay,readonly-final,regression-final,compatibility,empty-guard-final}.xml`.
   Três guardas finais substituem aprovações anteriores; GC EOF corrigiu uma
   expectativa do teste, não o coletor. Root SQLite/PG, readonly, replay/retomada,
   main23→112, migração vazia, recibos, GC e seek natural20mil+20mil aprovados.
   Nenhum teste vivo/erro pendente; não é suíte global ou escala representativa.
   Somente feature; nenhuma mudança main/VM/cloud ou ativação.
   Continuação da lane: kernel privado preserva términos/CONTROL/eventos
   instantâneos, dedup pela ordem dos grupos e união por source com uma janela
   aberta. Páginas físicas de8 pelo índice temporal existente, dependências
   por PK no ledger, ausência explícita e contador/cursor cercado por geração.
   Sem tabela/migração/serviço adicional.89 casos distintos/0 skips nos XMLs
   `/tmp/raijin-flight-lane-{windows-final,pages,pages-root-final,original-regression}.xml`
   (49+27+4+9), incluindo Root SQLite/PG e comparação com o cálculo original
   inalterado, quatro partições e30mil janelas com estado constante no ensaio.
   Seek PG20mil+20mil/4 blocos, sem scan/sort/filtro descartado. A expiração
   naive do legado SQLite é normalizada só no teste; nenhum código legado mudou.
   Ainda faltam coordenador de ponto congelado/ordenação/publicação, fila
   pronta/previsões/capacidade/idle, composição HTTP/gates/páginas e F4/F5.
   Não apresentar kernel/página como snapshot ou timeline pública concluída.
   Nenhum teste vivo, main/VM/cloud/flags ou automação por esta entrega.
   Coordenador observado113: coorte de pontos privados sem publicação pendente,
   relógio/fronteiras fixos, captura por primeiras imagens antes do flush Root,
   pertencimento por IDs e joins estrangeiros preservados. FIRST/RESOLVE/UNION
   persistem saída/cursor juntos em turnos de8; só DONE admite páginas privadas.
   Quatro journals vazios/três índices, sem outro serviço ou ativação. Cobertura
   de expiração independente e replay só dos segmentos bloqueiam primeiro início
   prematuro; objetos/tentativas mantêm protocolo/cursor. Preflight113/GC46 sem
   reparo silencioso ou reescrita de políticas antigas.93 casos distintos/0 skips
   nos XMLs `/tmp/raijin-flight-coherent-{acceptance,migration,neighbors}.xml`
   (40+11+42), substituindo rodadas sobrepostas. Inclui fila Root real SQLite/PG,
   alterações concorrentes com igualdade ao cálculo original, rollback de saída,
   suspensão/retomada, EOF/corrupção/readonly, recibos e GC composto. Quatro seeks
   PG7/4/23/4 blocos sem scan/sort/filtro descartado, em40mil entradas/500 heads.
   Não é medição de milhões/F4/F5. Ainda faltam metadados/coorte pública, fila
   pronta/previsões/capacidade/idle, admissão/retenção por build, HTTP/UX/gates/
   paginação e aceite operacional. GET continua legado; somente feature, sem
   main/VM/cloud/flags/automação. Evidências e limites no runbook dos modelos.
   Fila congelada114: protocolo2 do mesmo coordenador Root captura metadados
   e pertencimento da fila por primeiras imagens e produz previsões em páginas
   de8. Elegibilidade AVAILABLE/READY/MULTIPART_RESUME/RETRY_WAIT vencido,
   prioridade global/NULLS LAST, ceil por objeto, relógios por source e fusão
   apenas de runs globalmente adjacentes preservam o cálculo original. Taxas
   são entradas explícitas do MESMO ponto Root: o produtor exato de capacidade
   continua PENDENTE, sem fallback ou consulta no GET. Uma tabela vazia/dois
   índices, cursor independente de replay só da fila e GC47; sem reiniciar
   inventário/tentativas/segmentos ou admitir builds na migração. EOF exige
   cobertura capturada e elegível completa; saída/cursor atômicos e páginas
   privadas só DONE.144 casos distintos aprovados/0 skips/falhas pendentes em
   /tmp/raijin-flight-queue-{final-targets,migration,neighbors,root-plans-final,
   recovery-final,replay-final,upgrade-compatibility}.xml;147 observações brutas
   menos3 substituições após corrigir preparação dos testes. Root SQLite/PG,
   concorrência/original inalterado, retomada/replay/GC/readonly e3 seeks naturais
   de4 blocos sem scan/sort aprovados. Não é escala/F4/F5. Capacidade/idle,
   coorte pública/admissão/retenção/HTTP/UX/gates/páginas e demais leitores ainda
   abertos; somente feature, sem main/VM/cloud/flags/automação.
   Calibração de source115: componente privado na MESMA fila Root, com fases
   CAPTURE/UNION de8 linhas. Revalida hash/cobertura densa da captura congelada;
   escolhe último positivo INCLUINDO abertos antes de validar largura, sem join
   ou filtro por wave. União indexada preserva bytes/segundos e fallback original
   histórico → taxa ativa → limite/cold start. Limite/taxa ativa são entradas
   obrigatórias do MESMO ponto; faltam seus produtores automáticos e a hierarquia
   runtime/projeto, não considerar capacidade integral concluída. Dois journals
   vazios/dois índices, sem replay/ativação; recibo estrito/GC48.127 casos distintos
   aprovados/0 skips/falhas pendentes nos XMLs /tmp/raijin-flight-source-capacity-
   {initial,migration,root,guards-final,budget,order-final,neighbors}.xml,141
   observações menos14 sobreposições/substituições. Root SQLite/PG com mudanças
   concorrentes, original exato, selo/EOF, suspensão/retomada, prazo/rollback,
   readonly/GC e seek natural60mil/4 blocos, sem scan/sort. Não é escala/F4/F5.
   Commit anterior1b5c8df e esta evolução permanecem LOCAIS: controle de segurança
   recusou o push; confirmação explícita do operador solicitada. Não contornar
   recusa. Nenhuma mudança main/VM/cloud/flag/automação. Capacidade completa/idle,
   coorte pública/admissão/retenção/HTTP/UX/gates/páginas e demais leitores abertos.
   Insumos de capacidade116: captura positiva runtime/source e vínculo aplicado
   source→projeto incondicional no Root, sem dependência do financeiro. Trocar
   projeto muda uma linha, sem reparentar histórico; índices esparsos/guardas
   recusam desconhecido/futuro/inválido em vez de inventar0. São páginas privadas
   APLICADAS, ainda não taxas finais/congeladas da mesma coorte. Três tabelas
   vazias/quatro índices, recibo estrito/GC49. Captura/replay de metadados
   independentes preservam cursores de objetos/painéis e SHADOW de baseline
   completa; inicial/expansão de inventário continuam bloqueantes. ACK/cursor/
   pedidos atômicos, namespace candidata próprio, até4 comandos por lote.
   Upgrade usa instalador RESTRITO ao runtime, sem reinstalar guards namespace/
   Batch.116 casos distintos aprovados/0 skips/falhas pendentes,161 observações
   menos45 sobreposições/substituições nos XMLs /tmp/raijin-flight-capacity-inputs-
   {local,root,migration,upgrade,neighbors,guards-final,bulk-final,migration-final,
   compatibility-final,installation-final,install-guards-final}.xml. As5 falhas
   iniciais do upgrade foram substituídas após isolar o instalador e admitir
   nos contratos legados somente DDLs extras conhecidos do trigger de runtime.
   Root SQLite/PG, gerações/replay/ACK/readonly/GC, manutenção da baseline e
   Três seeks naturais4/7/3 blocos, sem scan/sort, em60mil observações/40mil owners.
   Nenhum teste vivo. Não é escala/F4/F5 nem capacidade integral: faltam
   congelamento/seleção/mescla das360 amostras, comparação/empates na fronteira,
   bases global/ativa e integração à mesma coorte, idle/HTTP/UX/gates/retenção
   e demais leitores/ensaios. Tudo LOCAL, sem push/main/VM/cloud/flags/automação.
   Diagnóstico da fronteira360: cálculo ORIGINAL confirmado ambíguo no PG
   isolado com361 datas iguais/taxas1..361. Os mesmos dados deram P25=91Mbps
   em Index Scan Backward e90Mbps em Seq Scan/Sort. Não é oscilação medida
   na VM nem prova de impacto real. Três diagnósticos aprovados/3,18s em
   /tmp/raijin-flight-capacity-tie-boundary.xml. Candidatos data DESC + ID DESC/
   ASC são estáveis (91/90, respectivamente), mantendo360. Recomendado ID
   maior primeiro; política ainda depende de decisão do operador, sem alterar
   a consulta produtiva ou aprovar equivalência silenciosa nessa fronteira.
   Schema116 e app intactos; somente teste/registro local, sem push/VM/cloud.
   Ociosidade do bordo: núcleo puro incremental com binding de ponto explícito,
   sete totais/último término e até100 janelas/página. Reutiliza classificador
   exato, preservando truncamento POR gap e fator0/or1. Probes devem usar toda
   a source/filas (inclusive pausadas) e links globais por ID, não só waves
   selecionadas ou segmentos do mesmo source_id.109 casos distintos aprovados/
   0 skips/falhas em /tmp/raijin-flight-idle-{kernel,neighbors,math-regression}.xml
   (36+1+72), incluindo SQL original SQLite/PG, quatro partições, links
   estrangeiros/abertos/zero bytes e razões completas64KiB.10mil janelas com
   checkpoint<1500bytes; corrupção/falta/probe de outro ponto recusados.
   NÃO é produtor ou snapshot pronto: captura/probes/prefixo/EOF da mesma
   coorte e persistência/retomada Root ainda faltam, além de HTTP/UX/gates e
   demais leitores/ensaios. Nenhum schema/consulta produtiva/flag/main/VM/cloud
   alterados; somente local. Decisões de desempate e publicação ainda pendentes.
   Coordenador privado de idle117: integrado à MESMA fila Root e geração do
   observado, sem inventário/discovery. Captura queues/decisões de toda a source
   e vínculos globais em turnos de8; COW continua até fechar os vínculos.
   Prefixo por disponibilidade, primeiro batch por tempo/ID e EOF de janelas
   preservam SQL original inclusive fila pausada e segmento estrangeiro/aberto/
   zero bytes. Reutiliza journals tipados sem forjar frames de conclusão; um
   controle vazio/índice e GC50, sem replay/mudança de flags na migração117.
   DONE lê somente controle próprio/Root.95 casos distintos aprovados/0 skips/
   falhas pendentes em /tmp/raijin-flight-idle-builds-{initial,postgres-ready,
   guards-root-migration,plans,root-ready,neighbors}.xml:6 SQLite iniciais+6 PG
   recuperados+17 guardas/migração+1 planos+2 Root real+63 regressão/COW tardio.
   Os6 erros iniciais de conexão eram container LOCAL parado;2 falhas de
   admissão Root foram substituídas após preparar replay geométrico explícito,
   sem afrouxar a recusa produtiva. Root SQLite/PG comparou ao cálculo nativo
   INALTERADO com mutações concorrentes;5 seeks naturais7/4/4/4/4 blocos em
   históricos concorrentes20mil+20mil, sem scan/sort/filtro. Compilação/diff
   conferidos; nenhum teste vivo. Não é escala/F4/F5. Ainda faltam capacidade
   integral/coorte/admissão/retenção/HTTP/UX/gates e demais leitores. Tudo LOCAL,
   sem push/main/VM/cloud/ativação; sem encerrar o objetivo integral.
   Configuração AWS: GET consulta cadastro e quatro colunas de compatibilidade
   persistida por chave única, sem ler Secret/probe cloud ou escrever. Interface
   distingue origem local, último refresh e validação atual NÃO realizada;
   cache ausente/incompatível/divergente não provoca fallback. Metadados
   congelados, parâmetros e ADMIN preservados. Consulta liberada em manutenção,
   ações POST continuam com admissão/CSRF e bloqueio normal. Não é fechamento
   dos catálogos/regiões em crescimento nem dos demais GETs de validação cloud.
   Validação:290 casos distintos aprovados/0 skips, sem sobreposições, nos
   XMLs `/tmp/raijin-aws-config-local-{backend,flow,neighbors}.xml`.
   Inclui PostgreSQL readonly, HTTP, Chromium pt-BR/en-US e regressão vizinha.
   Nenhuma chamada cloud, alteração de schema/flag, publicação main ou VM.
4. **Escala/falhas/retomada — PENDENTE.** Medir carga representativa e interferência;
   exercitar falhas nas fronteiras, reinício, manutenção, quotas e downloads.
   Testes pequenos verdes não substituem esses critérios.
5. **Aceite operacional e promoção — NÃO AUTORIZADOS.** Preparar runbook e
   evidências; solicitar decisão/janela específicas antes de atuar na VM ou
   promover esta refatoração para main. Automação executiva continua após F5.

### Prioridade adicional autorizada em07/12 — segurança do re-discovery

O operador autorizou implementar as seis proteções abaixo após o incidente de
memória. O processo observado com29,6GiB era a API; simultaneidade com discovery
não comprova que o worker foi a causa única. Essa entrega não reduz o escopo
dos leitores nem autoriza produção/main. Manter commits isolados e validação
local, sem chamadas AWS/OCI reais nem intervenção na VM.

- Limites físicos de CPU/RAM por serviço, com reserva para PostgreSQL/OS/SSH:
  código local conectado ao bootstrap/launcher, incluindo leitura dos limites
  reais do PID após startup; prova em host com controladores efetivos pendente.
  O Podman local recusou o contêiner isolado por falta do controlador CPU.
  Perfil padrão calculado por capacidade (mínimo8GiB), sem fallback ilimitado.
- Pausa por pressão/telemetria indisponível, histerese e retomada do checkpoint:
  ensaios SQLite/PG aprovados, incluindo cancelamento concorrente.
- Lotes menores e transações com prazo: uma página S3/1000 linhas CSV por
  checkpoint, timeouts SDK locais, SQL5s/lock500ms/idle60s, orçamento cooperativo
  de escrita15s (sem contar SDK), backoff cooperativo e
  SIGTERM conectado ao hold; ensaios funcionais SQLite/PG aprovados.
- Eliminar a agregação integral no encerramento, preservando totais exatos:
  código local dos executores REMOTE_LIST/S3_INVENTORY_MANIFEST usa recibos
  schema109 e deltas atômicos com os cursores. Baseline legado paginado de500
  linhas físicas antes da listagem, retomável; cache antigo não é prova.
  Escritores numéricos independentes excluídos enquanto jobREADY/RUNNING e
  invalidam recibos após alterações. Tamanho histórico de wave preservado.
  CSV manual síncrono ainda mantém agregado legado fora desses executores.
- Atualização segura: pré-check local antes do backup/build e build limitado
  conectados localmente; falhas/limites efetivos e primeiro rollout supervisionado
  ainda precisam de validação. A manutenção existente continua obrigatória.
- Console leve: seleção de colunas e páginas históricas já publicadas na feature;
  demais leitores continuam no escopo. Não ativar flags por essa correção.

Aceite adicional requer interrupção/retomada, pressão sintética, quotas efetivas
e carga representativa. Uma listagem simulada de64mil chaves comprova o tamanho
do lote, não performance com7milhões nem ausência de interferência na VM.
As proteções adicionais NÃO estão fechadas/prontas para rollout neste registro.
Detalhes e limites no [runbook de atualização segura](../../docs/maintenance-and-safe-update-runbook.md).

Fechamento da implementação privada:233 casos distintos aprovados,0 skips,
reutilizando os casos ainda válidos e substituindo somente os alterados nas
rodadas `/tmp/raijin-resource-{closed-flow,statistics-pg,final-targets,
final-checkpoints,final-neighbors}.xml`. Inclui20mil linhas físicas por banco
com baseline retomável e teto de12MiB de alocações Python no trecho medido,
EXPLAIN PostgreSQL com seek natural, pressão/timeout/cancelamento/flag de encerramento,
rede lenta sem falso prazo de escrita, esquema109 vazio/recusa antes de DDL,
linhagens main23/privada e vizinhos de importação/manutenção. Os resultados
iniciais de preflight/asserção do harness foram substituídos pelos casos finais
aprovados; não somar rodadas sobrepostas. A prova Podman real confirmou somente
a recusa por controlador CPU indisponível (contêiner temporário removido).
Não houve chamadas AWS/OCI, alteração na VM/main, ativação de flags nem aceite F4/F5.

Cadência técnica: testes direcionados durante cada alteração, uma regressão
ampliada ao fechar cada fluxo e regressão integral antes da promoção proposta.
Reutilizar resultados válidos da mesma revisão; não somar rodadas sobrepostas
como testes distintos. Falhas de ambiente/skips não são validação concluída.
Executar testes independentes em paralelo apenas quando não disputarem recursos
ou comprometerem a interpretação das medições.
Selecionar a regressão ampliada pelos contratos afetados, não automaticamente
por módulos inteiros: um módulo de históricos compartilha fixtures que
reconstroem o Root e se multiplicam por banco. Registrar casos/parametrizações
e duração no JUnit, reaproveitando as provas dos contratos não alterados.
A rodada de129 casos do bordo/históricos terminou em3291,40s:128 aprovados e
1 variante de plano PG não aplicável ao SQLite, com equivalente PG aprovado;
o mesmo processo foi acompanhado até o término, sem relançamento por demora.
Usar essa evidência de custo para dimensionar as seleções seguintes, sem dispensar
equivalência funcional, PostgreSQL real ou a regressão integral pré-promoção.

Documentação: atualizar este checklist e o runbook ao fechar entregas. Guardar
detalhes de execução nos artefatos de testes; evitar novo diário por microetapa.
Manter informes curtos de entrega, evidência e pendência, distinguindo código
local, publicação na feature e aceite operacional.

Evidência do fechamento da integração: 392 casos distintos aprovados nas rodadas
direcionadas/ampliadas, descontadas sobreposições; 12 variantes opcionais de
PostgreSQL não executadas na rodada de estatísticas/timeline. Migração das duas
linhagens conhecidas, prontidão da atualização e monitor foram validados também
em PostgreSQL real local. Chromium real cobre acompanhamento, cancelamento de
rascunhos, feedback de save, bloqueio de atualização e cabeçalho fixo. Artefatos
JUnit `prm-main26-*`, `prm-monitor-*`, `prm-panel-recovery.xml`,
`prm-navigation-neighbor-regression.xml` e `prm-wave-*-browser-integration.xml`
em `.worktrees/test-env/`; resultados iniciais com falha de ambiente/teste foram
substituídos pelos casos corrigidos, não contados como aprovação. Não é regressão
integral nem prova de escala. Próxima frente de desenvolvimento: auditoria dos
leitores (item3), mantendo escala/falhas e aceite como gates pendentes.

**Referência inicial:** conversa sobre calcular fora da requisição e servir dados persistidos, retomada em 01/12/2026.

## 1. Objetivo e limites desta entrega

Retirar das requisições da console os cálculos que varrem inventário, backlog,
histórico ou grandes conjuntos de objetos. Abrir uma tela, trocar a seleção ou
conectar outro navegador deve apenas consultar resultados previamente publicados,
metadados pequenos ou páginas indexadas e limitadas.

Este arquivo é o registro central de escopo, decisões, tarefas e evidências.
Em 02/12/2026 o operador autorizou implementar este plano autonomamente até a
conclusão ou necessidade de decisão material e, depois de seu aceite, implementar
o plano de automação. Foi criada tarefa interna ativa para o primeiro plano.
Em07/12, o operador antecipou a liberação do consumidor pelo gate E-CSV abaixo,
sem exigir o encerramento dos demais leitores e sem retirar seu escopo.
Essa autorização substitui a restrição anterior de somente planejamento, mas
não autoriza intervir na VM nem submeter operações cloud reais. Confirmar a
janela operacional e o estado do teste de restore antes de promoção na VM.

Em 02/12/2026, o operador propôs executar os modelos de leitura antes da
automação de relatórios. Essa ordem foi substituída em07/12 APENAS para a entrada
do plano consumidor: ele terá tarefa interna depois do gate executivo E-CSV,
sem esperar o F5 global. Backfill e mudança de produção continuam dependendo
da janela e dos gates registrados abaixo; não ativar cron/PAR real por isso.

### 1.1. Entrega compartilhada e limites entre os planos

Este plano é o único produtor/consolidador dos indicadores de source/projeto.
Seu contrato deve atender à console e à futura exportação: totais AWS por
source, cobertura OCI confirmada sem dupla contagem, classes, identidade AWS,
última transferência, coerência de geração e referência temporal.

A automação acrescentará serialização CSV, artefatos, cron, PAR e o modal
Automation. Ela não implementará outra outbox, backfill, atualização de totais
ou reconciliação do inventário. Uma falha ou ausência de campo no contrato deve
ser corrigida no produtor compartilhado, não por uma query pesada no exportador.

Priorizar o resumo executivo de source/projeto entre os consumidores piloto,
sem retirar do escopo seletores, fila rica e demais painéis deste plano. A
ordem dos painéis ainda exige os gates R01–R05. Desde a decisão de07/12, o gate
para começar a automação é E-CSV, não o encerramento global F5 nem apenas a
existência de tabelas. Não antecipar cron/PAR ou mudar o layout público do CSV nesta fundação: migrar
as leituras do resumo/CSV atual para dados persistidos preservando seus contratos
até a implementação autorizada do plano consumidor.

### 1.2. Gate executivo E-CSV — prioridade aprovada em07/12

Libera somente a implementação do plano consumidor, sem declarar concluída a
refatoração inteira. Não depende de CSVs detalhados, flight board, previsões ou
da migração de todos os outros leitores. Não aprova implantação na VM, migração
produtiva, agenda real ou uploads OCI. Critérios de entrada:

- [x] Comprovar o contrato por projeto/source: totais AWS e OCI em inteiros
  exatos, cobertura sem dupla contagem, tiers ordenados, conta AWS textual,
  região/bucket e última cópia em segundos UTC, inclusive ausência explícita.
- [x] Comprovar inventário completo vazio versus desconhecido/parcial, último
  completo durante re-discovery e preservação da evidência de cópia ao reprocessar.
- [x] Comprovar consumo coerente por geração/versão/data, leitura somente leitura,
  ausência/erro/desatualização explícitos e nenhum fallback para inventário/cloud.
- [x] Registrar provas locais SQLite/PostgreSQL do fluxo promovido, comparação,
  manutenção/retomada e rollback, reutilizando evidências válidas do produtor.
- [x] Registrar o aceite focado e abrir a tarefa do plano consumidor, com as
  pendências globais/F4/F5 mantidas e limitações de escala/deploy explícitas.

As doze colunas novas e sua serialização/artefatos/agenda/PAR pertencem ao plano
consumidor; não precisam ser reimplementadas na fundação para liberar sua entrada.

**Aceite técnico local E-CSV registrado em07/12; entrada do consumidor liberada.**
Dois fluxos completos (SQLite e PostgreSQL) cobrem as quatro situações do mesmo
projeto: entradas exatas/READ ONLY/CSV atual, re-discovery/reprocessamento,
inventário desconhecido e ponto suspenso/ausente/corrompido/outra geração. Mais
seis casos vizinhos aprovados: publicação atômica source/projeto, disputa com
discovery, evidências fora de ordem/epoch0/adoção nos dois bancos, rollback do
leitor e barreira dos cinco participantes.8 casos distintos/0 skips/falhas nos
XMLs /tmp/raijin-executive-consumer-{acceptance-final,neighbors}.xml.
O primeiro ensaio encontrou timezone perdido pela própria fixture SQLite;
ela agora persiste UTC como o domínio exige, mantendo a verificação do epoch
de um instante +05:30. Não houve alteração em cálculo produtivo para fazê-lo
passar. O gate não é prova de escala de milhões, F5 integral, publicação remota
ou aceite da VM. Tarefa interna ECSV-01 aberta no plano consumidor; os demais
leitores permanecem pendentes neste objetivo. Nenhum cron/PAR real habilitado.

## 2. Contexto e restrições já estabelecidas

- A operação relatou CPU elevada, seletores demorando dezenas de segundos ou
  minutos, timeouts e listas de waves que não terminavam de carregar.
- A redução anterior da fila a uma tabela simplificada foi uma regressão
  funcional. A fila detalhada foi restaurada no commit `3c945d4`.
- A alteração `329b47e` compactou os IDs das waves e atualizou os contadores no
  navegador. Preservar esse comportamento, sem consultar o banco a cada segundo.
- No último relato disponível, a wave #64 tinha a tentativa #15 aceita pela AWS;
  conclusão do restore e entrega OCI ainda não foram comprovadas nesta discussão.
- Há backlog grande mesmo com a drenagem global ativada. Parar as transferências
  não significa que os cálculos da console ou do controller deixaram de consumir CPU.
- Preservar totais, progresso, Raijus, decisões de despacho, detalhes Batch,
  expiração, relatórios, controles de drenagem e isolamento por projeto/source.
- Presença preexistente confirmada no OCI não pode desaparecer do resumo nem ser
  confundida com bytes efetivamente transferidos pelo Raijin.

Referência de arquitetura no repositório:

- [Arquitetura — pendência dos resumos persistidos](../../docs/architecture.md#pendência-resumos-persistidos-da-console).

Referências complementares na cópia local de `operacional/plan` (não versionadas
nesta revisão): `plan-raijin-product-evolution.md`,
`plan-distributed-control-plane-evolution.md` e
`plan-multi-source-migration-project.md`. Incorporar aqui as decisões relevantes
para que o acompanhamento deste plano não dependa desses arquivos locais.

## 3. Requisitos de aceitação do desenho

- Nenhum endpoint de cards, seletores, resumos ou progresso agregado executará
  varreduras de `objects`, `transfer_queue_items` ou histórico crescente para montar a resposta.
- A ausência de resumo será `Preparando informações`/indisponível, nunca um zero inventado.
- Um resumo antigo será preservado e identificado como desatualizado, com sua data.
- O botão Atualizar relerá a versão publicada. Não iniciará cálculo nem backfill.
- Ler a console não chamará AWS/OCI nem iniciará restore, discovery ou auditoria.
- Operações continuarão validando o estado operacional real, independentemente do resumo.
- Alterações financeiras e de segurança, como novos restores e liberação de waves,
  continuarão exigindo suas validações e confirmações atuais.
- Não introduzir Redis, outro banco, Kubernetes ou migração distribuída nesta fase.
- Não esconder informações existentes para atingir metas de latência.

## 4. Arquitetura proposta para deliberação

```text
Discovery / Restore / Transferência / Auditoria / Configuração
                           |
        Estado operacional + mudança durável na mesma transação
                           |
              Consolidador interno com orçamento limitado
                           |
       Resumos de wave / source / projeto + amostras temporais
                           |
          Publicação de versão -> API leve -> painéis da console
```

Um componente lógico será responsável pelas definições e consolidação dos
indicadores, ainda que existam projeções distintas. A fundação local usa uma
lane em thread do controller existente, com conexão própria e operação admitida
pela barreira de manutenção; não cria outro container. Não colocar cálculos
pesados no startup da API nem em uma thread acionada por cada navegador.

Proposta inicial: tabelas incrementais no PostgreSQL, com fila transacional de
mudanças (outbox), consumo em lotes, checkpoints e controle de concorrência.
Não adotar um refresh global recorrente como substituto dessas projeções.

O cache em memória e os ETags podem continuar reduzindo tráfego, mas não serão
a fonte de verdade nem a proteção principal contra cálculos caros.

### 4.1. Famílias de dados

Modelo físico da fundação e matriz inicial de leitores registrados em
[desenho técnico e runbook](../../docs/console-persisted-read-models.md).
Não confundir implantação OFF com aprovação de ativação/promoção.

| Informação | Origem e manutenção propostas | Consulta pela console |
| --- | --- | --- |
| Projetos e sources dos seletores | Metadados e estado resumido persistido | Lista pequena ou paginação indexada, sem juntar inventário |
| Inventário AWS: objetos, bytes, classes | Checkpoints e conclusão da geração de discovery | Última geração completa; parcial identificado separadamente |
| Presença confirmada no OCI | Cópias concluídas e adoções/validações persistidas | Contadores separados e cobertura consolidada sem dupla contagem |
| Última transferência da source | Último sucesso de cópia persistido por evento, com backfill histórico controlado | Timestamp UTC/Unix em segundos, nulo sem evidência; não consultar MAX do inventário ao ler |
| Waves e progresso | Mudanças de pertencimento, restore e entrega | Projeção por wave, incluindo timestamps dos contadores |
| Sources e projeto | Mudanças consolidadas das projeções-filhas | Totais versionados, com geração/coerência identificáveis |
| Batch, disponibilidade e expiração | Evidência já persistida pelo worker | Resumo da tentativa atual e referências para os detalhes |
| Atividade, taxas e gráficos | Amostras periódicas limitadas | Séries com janela e resolução definidas |
| Custos e previsões | Mudança de parâmetros, preços ou evidências relevantes | Último cálculo, versão dos insumos e data |
| Inventários, eventos e tarefas detalhadas | Registros operacionais indexados | Páginas por cursor, sem contagem global obrigatória |
| Exportações grandes | Job assíncrono explícito | Estado do job e artefato pronto para download |

### 4.2. Contrato mínimo dos resumos

- Identidade e escopo: projeto, source, wave/execução quando aplicável.
- Respeitar a diretriz de evolução distribuída: definir a identidade de tenant e
  a versão dos contratos antes do DDL, sem ativar multi-tenancy neste trabalho.
- Versão do schema da projeção, geração de inventário e revisão publicada.
- `computed_at`, referência temporal dos dados observados e atraso de consolidação.
- Estado explícito: preparando, disponível, desatualizado ou erro; completude
  separada para inventário parcial e reconstrução em andamento.
- Contadores inteiros de objetos e bytes; percentuais derivados dos mesmos
  numerador e denominador, sem armazenar arredondamentos como fonte de verdade.
- Checkpoint/versão de origem para rastrear a evidência e permitir reconciliação.
- Último erro sanitizado e identificação da reconstrução, quando houver.

### 4.2.1. Contrato consumidor do resumo executivo

Garantir campos versionados por source e snapshot coerente por projeto para:

- Identidade da source/projeto, conta AWS aplicável, região e bucket AWS.
- Lista ordenada/deduplicada de tiers presentes no inventário da source.
- Objetos e bytes exatos do inventário AWS, com estado de completude explícito.
- Objetos e bytes confirmados em OCI, separando cópia Raijin e presença
  preexistente na proveniência, sem dupla contagem na cobertura.
- Última transferência concluída com sucesso por source em UTC, exportável como
  `SOURCE_LAST_TRANSFER_UNIX_TIMESTAMP`, inteiro epoch em segundos. Ausência de
  cópia conhecida é `null`; adoção, auditoria, geração do CSV e heartbeat não
  criam esse marco. Preservar máximo conhecido diante de eventos atrasados e
  reprocessamentos, sem transformá-lo em prova isolada de source completa.
- Geração/versão, data observada, `computed_at`, atraso e disponibilidade, para
  consumidor não misturar versões nem apresentar ausência como zero.

Armazenar bytes inteiros como fonte de verdade. A aprovação de apresentação no
CSV é **GB decimal numérico + DISPLAY com unidade legível para AWS e OCI**.
Essa formatação será do serializador comum do plano consumidor, não outro total
persistido sujeito a divergência. Calcular percentuais a partir dos bytes antes
de arredondar apresentação. Respeitar a definição aprovada abaixo.

### 4.3. Consistência, correções e idempotência

- Gravar a mudança de domínio e sua notificação durável na mesma transação.
  Falhar entre esses passos não pode perder progresso para a consolidação.
- Deduplicar por identidade/versão do evento. Aplicar os ajustes e registrar o
  consumo atomicamente; entrega repetida não pode somar os valores novamente.
- Não usar apenas `MAX(id)` como garantia de consumo: IDs podem ser reservados
  antes de outra transação concluir. Definir claim/ack ou protocolo equivalente
  que não ignore commits tardios.
- Definir ordenação por entidade e tratamento de eventos atrasados. Reprocessar,
  remover ou invalidar evidência deve gerar compensação, não só incrementos positivos.
- Uma identidade lógica/revisão de objeto não pode contribuir duas vezes por
  aparecer em mais de uma tentativa, wave histórica ou fila reutilizada.
- Hierarquias wave/source/projeto precisam publicar versões coerentes ou declarar
  a defasagem; não apresentar uma soma parcialmente atualizada como snapshot exato.
- Descoberta nova, source arquivada, mudança de escopo e reassociação exigem regras
  explícitas para retirar contribuições antigas e publicar as novas.
- Backfill precisa de snapshot/generation e fronteira de mudanças compatíveis
  com escrita concorrente. Provar que não há perda nem dupla aplicação na virada.
- Reconciliação completa será excepcional, assíncrona, retomável e limitada por
  escopo. Não recontar todos os objetos a cada ciclo do consolidador.

### 4.4. Definição compartilhada dos indicadores

Registrar e aprovar na R01, antes de codificar:

- Total AWS: última geração completa ou parcial? Como representar exclusões e revisões?
- Copiado pelo Raijin: objetos e bytes com entrega confirmada, sem incluir apenas
  bytes em trânsito ou partes multipart ainda não finalizadas.
- Preexistente/adotado: evidência confirmada em destino, com tratamento separado
  para `PRESENT_IN_DESTINATION`, revisão, proveniência e invalidação.
- Total OCI: união das entregas e presenças confirmadas, sem duplicidade; não
  significa inventário em tempo real de todo o bucket de destino.
- Decisão do operador em 02/12/2026 para o resumo executivo/CSV: **Entregue/confirmado
  no OCI (%)** mede cobertura por bytes, incluindo presença preexistente confirmada.
  Não chamá-la de volume exclusivamente copiado pelo Raijin; preservar este
  último como indicador separado. Tela, tooltip e CSV devem usar o mesmo contrato.
- Percentual por bytes e percentual por objetos serão indicadores distintos.
  Denominador zero/ausente não comprova conclusão; definir apresentação específica.
- Restore aceito pela AWS, objeto restaurado disponível e objeto entregue no OCI
  continuam sendo marcos diferentes.
- Auditoria explícita, transferência concluída e status administrativo não se
  substituem; falha de auditoria não apaga automaticamente uma entrega histórica.

## 5. Inventário técnico inicial — a confirmar na R01

Pontos de entrada atuais em `app/main.py`, identificados por função para evitar
dependência de números de linha:

- `operations_overview` e `transfer_queue`.
- `list_migration_projects`, `migration_project_summary`,
  `migration_project_metrics` e `migration_project_executive_summary`.
- `list_sources`, `source_summary`, `list_waves` e relatórios associados.
- Gráficos, métricas, custos, exportações e fallback de endpoints compactos/detalhados.
- `app/read_pressure.py`: cache de curta duração que ainda pode executar o cálculo
  novamente quando vence; não considerar esse cache uma projeção persistida.
- `app/static/index.html` e mecanismos SSE/refresh: mapear dependências por painel.
- Controller e demais workers: mapear consultas independentes da interface em
  trilha própria, sem atribuir automaticamente toda CPU alta à console.

Para cada leitura registrar: painel, rota/função, tabelas consultadas, cardinalidade,
agregações, índices, frequência, cache, orçamento e projeção substituta proposta.
Usar diagnósticos existentes e medições seguras; `EXPLAIN ANALYZE` executa a consulta
e não deve ser disparado indiscriminadamente na produção saturada.

## 6. Fases e acompanhamento da implementação

Marcar uma tarefa apenas com evidência. Código publicado, implantado e validado
na VM são estados diferentes e devem constar no registro de execução.

### F0 — diagnóstico e contratos

- [ ] Confirmar estado da entrega gerencial e do teste #64 antes de definir janela.
- [ ] Inventariar todas as leituras e atualizações automáticas da console.
- [ ] Registrar baseline: latência, consultas, CPU, I/O e impacto de 1 e 10 consoles.
- [ ] Aprovar dicionário dos indicadores, estados de disponibilidade e coerência.
- [x] Registrar definição de cobertura OCI, última transferência e contrato para o consumidor de exportação; GB + DISPLAY aprovados pelo operador em 02/12/2026.
- [ ] Aprovar R01 e R02, incluindo escopo do primeiro piloto.

### F1 — fundação durável, inicialmente sem trocar a console

- [x] Definir migração aditiva, índices e estratégia online para dados existentes: schemas 20/21 aditivos, OFF por padrão, sem backfill na migração; ativação explícita com barreira breve e timeout. Janela real ainda R03.
- [x] Implementar contratos de mudança, outbox, consumo idempotente e checkpoints: fundação local testada em SQLite e PostgreSQL; geração/reconstrução paralela ainda pendente na tarefa própria abaixo.
- [ ] Capturar todos os caminhos que alteram contribuições, inclusive invalidações.
- [x] Persistir totais/tier/identidade e última transferência necessários ao contrato executivo, sem duplicar fonte de verdade: totais/identidade e pertencimento de geração implementados; schema 35 registra evidência transitória de cópia na transação produtora e retém máximo histórico por source. Validação local abaixo; sem promoção ou aceite da VM implícitos.
- [x] Implementar orçamento de execução, concorrência limitada e observabilidade: lote padrão 200, um consumidor, timeout SQL/lock, erro sanitizado e suspensão/retomada; medição de interferência real ainda F2/R03.
- [x] Integrar o consolidador ao protocolo de manutenção já aceito, com reconhecimento de repouso/checkpoint e sem worker escritor fora da barreira: token console-consolidator e join antes de shutdown; validação local, aceite na VM pendente.
- [x] Implementar carga inicial/reconstrução em lotes com retomada e cancelamento seguro: geração gerencial, preparo/espelhamento, validação, cancelamento/GC, troca atômica e CLI testados localmente. Suspensão preserva captura/checkpoint inicial; cancelamento da candidata preserva ativa/domínio. Escala representativa e aceite na VM continuam em F2/F5/R03.
- [ ] Validar consistência com operações concorrentes e falha em cada fronteira: pertencimento/publicação gerencial com testes locais; expandir aos demais consumidores e à carga representativa.
- [ ] Aprovar R03 antes de backfill em produção.

### F2 — piloto e comparação em paralelo

- [ ] Consolidar uma source/projeto piloto sem substituir suas informações atuais: delimitação de bootstrap/captura implementada no schema 24 e testada localmente; falta escolher ID/janela e executar/aceitar na VM. Promoção por projeto não substitui essa carga delimitada.
- [ ] Comparar resultados por escopo e versão com referência calculada fora da requisição.
- [ ] Cobrir cópia, adoção OCI, reprocessamento, falha, redescoberta e restore em andamento.
- [ ] Medir custo da própria consolidação e interferência nos workers.
- [ ] Aprovar R04; divergências bloqueiam a troca da leitura daquele escopo.

### F3 — migrar leituras mais frequentes

- [ ] Seletores de projetos e sources, com carregamento independente dos detalhes: catálogos completos opt-in e leitores metadata-only disponíveis/testados; integração final da navegação e promoção ainda pendentes.
- [ ] Cards, dashboard, resumo executivo e listas de waves: DTOs completos opt-in de executivo/waves/operações/observabilidade e indicadores de segurança implementados/testados; inicialização progressiva e integração dos cards publicadas, aceite integral/promoção ainda pendentes.
- [ ] Fila detalhada: preservar todos os dados e ações existentes, usando projeções
  e páginas pequenas para detalhes, sem varreduras implícitas.
- [ ] Exibir versão, data, preparação e desatualização; manter último resultado válido: executivo e leitores migrados cobertos em Chromium; ampliar a todos os painéis.
- [ ] SSE publicado após commit da nova versão; invalidar apenas os painéis afetados: protocolo implementado/testado para leitores promovidos; completar roteamento por família e retirar invalidações caras restantes.
- [ ] Debounce, cancelamento de requisições obsoletas e polling de contingência limitado.
- [ ] Contadores temporais no navegador, sem consultas extras por segundo.
- [ ] Nenhum fallback silencioso para consulta pesada quando faltar um resumo.

### F4 — relatórios, gráficos e retirada dos caminhos caros

- [ ] Séries temporais amostradas, custos e previsões acionados por mudanças relevantes.
- [ ] Relatórios resumidos versionados; detalhes e históricos com paginação indexada: relatório completo de wave CURRENT/SAVED e conclusão de source com referências independentes, fence original, invalidação e CLI opt-in implementados localmente; demais consumidores e integração final ainda pendentes. Registro/MATCH não promovem flags automaticamente nem substituem F5.
- [x] Migrar resumo executivo e leitura do CSV atual para snapshots coerentes, preservando formato público até o plano de automação: opt-in, último completo/OCI pela mesma revisão, testes locais; promoção/aceite na VM continuam em F5.
- [x] Publicar contrato e testes para o futuro exportador: ausência, atraso, versão, cobertura, tiers, conta e timestamp em segundos; produtor compartilhado, sem iniciar cron/PAR.
- [ ] Exportações grandes como jobs assíncronos, com artefatos e retenção definida.
- [ ] Remover agregações antigas das requisições migradas e testar sua ausência.
- [ ] Revisar reconciliações do controller em entrega separável, sem mudar a política
  de admissão de waves como efeito colateral desta otimização.

### F5 — promoção, operação e encerramento

- [ ] Ensaio de escala, falhas, retomada, autorização e regressão visual.
- [ ] Aprovar R05 e promover por painel/escopo com rollback documentado.
- [ ] Validar na VM e registrar revisão, schema, duração, métricas e limitações.
- [ ] Documentar runbook de atraso, erro, reconstrução e retenção da outbox.
- [ ] Atualizar arquitetura e este plano; mover para `ok/` somente após aceite final.
- [ ] Registrar separadamente o gate executivo E-CSV e o aceite integral F5; liberar o plano consumidor por E-CSV conforme decisão de07/12, sem acionar cron/PAR reais nem declarar esta refatoração concluída.

## 7. Metas propostas e provas de aceite

Valores abaixo são propostas para a R02, não resultados medidos nem compromissos
já aprovados. Fixar volume de dados, hardware e condições do ensaio no baseline.

| Critério | Proposta / evidência exigida |
| --- | --- |
| Seletores | p95 da API até 300 ms, sem depender de totais do inventário |
| Cards/resumos/listas iniciais | p95 da API até 1 s, com tamanho de resposta limitado |
| Atualização com trabalho ativo | atraso alvo até 15 s; consolidar em lotes, não por frame |
| Console sem mudanças | não recalcular agregados; SSE/ETag evitam respostas repetidas |
| 1 versus 10 consoles | mesmo número de aplicações de mudanças no consolidador; medir crescimento apenas das leituras leves |
| Correção | contagens e bytes exatos para a mesma geração/versão, incluindo OCI preexistente |
| Disponibilidade | parar o consolidador mantém a última versão e mostra sua idade |
| Segurança | leituras não autorizam comandos nem geram chamadas cloud |
| Regressão funcional | fila rica, ações, relatórios e contadores preservados em navegador |

Testes obrigatórios: evento duplicado e fora de ordem; commit tardio; falha entre
mudança e consumo; rollback transacional; reinício no meio de lote; troca de geração
durante backfill; exclusão/invalidação; tentativas históricas; rediscovery; adoção OCI;
restore parcial; isolamento por projeto; resumo ausente/antigo; reconexão SSE.
Cobrir ainda timestamp de última transferência nulo/fora de ordem/reprocessado,
tiers e conta AWS por source, snapshot exportável consistente e proibição de
queries de inventário nos futuros consumidores de resumo. A apresentação em
GB/DISPLAY não altera os totais exatos de referência desses testes.

Adicionar testes de contrato de consultas para impedir que rotas de resumo voltem
a acessar as tabelas grandes. Validar planos e carga em PostgreSQL com dados
representativos: testes SQLite e inspeção textual, sozinhos, não provam desempenho.

## 8. Implantação, limites de recursos e rollback

- Fundação aditiva e worker inicialmente desativado/limitado; bootstrap não fará
  backfill completo dentro do prazo de saúde da API.
- Proposta inicial: uma execução consolidadora concorrente, lotes curtos e
  configuráveis, limites de conexões/tempo e recuo sob pressão. Calibrar na R02.
- Medir backlog, idade da mudança mais antiga, latência, falhas, retries,
  deduplicações, divergências e custo de CPU/I/O; evitar labels de alta cardinalidade.
- Separar orçamento do consolidador, API e workers; não aumentar globalmente
  memória/paralelismo do PostgreSQL sem medir o conjunto.
- Falta de resumo não dispara reconstrução por acesso. Backfill terá comando
  administrativo explícito, status, checkpoint e autorização própria.
- Só podar mudanças após checkpoint seguro de todos os consumidores aplicáveis,
  com janela de replay e retenção aprovadas; backup não substitui essa regra.
- Rollback por painel/feature flag e versão de projeção. Não apagar tabelas de
  domínio, evidências cloud ou histórico; preservar schema aditivo compatível.
- Retorno temporário ao leitor antigo, se necessário, será decisão operacional
  explícita e limitada — nunca fallback automático provocado por cada navegador.
- Não parar containers, remover filas, alterar drenagem ou liberar restore como
  parte deste planejamento. Qualquer implantação seguirá o runbook e janela aprovada.

## 9. Rodadas de decisão

Estados permitidos: **aberta**, **em análise**, **decidida** ou **reaberta**.
Recomendação técnica não equivale a aprovação. Cada fechamento deve registrar
quem decidiu, data, alternativa escolhida, consequências e evidências.

| Rodada | Estado inicial | Decisões a fechar | Saída esperada |
| --- | --- | --- | --- |
| R00 — retomada | Decidida em 01/12/2026 | Registrar o plano e acompanhar implementação/decisões | Este documento; nenhuma implantação autorizada |
| R01 — semântica e escopo | Parcialmente decidida | Último completo + parcial separado e piloto pequeno concluído aprovados; concluir matriz de painéis/aceite operacional | Dicionário e matriz de leituras aprovados |
| R02 — arquitetura e orçamento | Aberta | Modelo físico, contratos, processo/container, hierarquia, latência e limites de recursos | Desenho técnico e metas aprovados |
| R03 — carga inicial | Aberta | Snapshot/fronteira de mudanças, convivência com escrita, janela, retenção e rollback | Runbook e testes de backfill aprovados |
| R04 — troca das leituras | Aberta | Resultado do piloto, diferenças toleráveis de idade, ordem das telas e preservação funcional | Liberação explícita por painel/escopo |
| R05 — aceite operacional | Aberta | Evidências de escala, falha e VM; pendências e operação contínua | Aceite ou plano de correção |

### Sequenciamento entre planos e decisões já fechadas — 02/12/2026

- **Proposta do operador/recomendação técnica:** este plano primeiro, automação
  de exportação depois do aceite. Nenhuma implementação foi iniciada por esta
  decisão de planejamento.
- **Definição aprovada:** cobertura no OCI por tamanho inclui cópia e presença
  preexistente confirmada, sem duplicar evidência; rótulo "Entregue/confirmado no OCI (%)".
- **Apresentação aprovada para o CSV futuro:** GB decimal numérico e DISPLAY
  para ambas as clouds, com cabeçalhos normalizados em inglês/UPPERCASE.
- **Campo obrigatório:** Unix timestamp da última transferência concluída da
  source em segundos UTC, sem fabricar valor quando não houve cópia conhecida.
- **Ainda em aberto:** dicionário restante,
  referência temporal, bootstrap, processo/container, orçamentos e piloto.
  A aprovação dessas definições pontuais não fecha automaticamente a R01/R02.

### Registro inicial — R00

- **Data:** 01/12/2026.
- **Solicitante/decisor:** usuário responsável pela operação.
- **Decisão:** retomar a discussão e criar um arquivo em `operacional/plan`
  para acompanhar implementação e rodadas de decisão.
- **Limite:** não equivale a aprovar automaticamente todos os detalhes propostos,
  nem a iniciar a mudança do modelo em produção.
- **Situação do plano:** estrutura criada; F0–F5 ainda pendentes.

### R01/D01 — geração publicada durante rediscovery (aprovada em 02/12/2026)

- **Evidência técnica:** `ObjectRecord` mantém `is_current_revision`,
  `previous_object_id` e evidência histórica, mas não uma associação completa
  de cada objeto a cada geração publicada. A fundação schema 20 acompanha revisões
  atuais e identifica parciais; isso ainda não implementa um inventário gerencial
  congelado por geração completa.
- **Decisão aprovada:** manter o último inventário completo no resumo gerencial
  e apresentar progresso parcial em separado. Exige fronteira e pertencimento
  de geração na projeção para que a cobertura OCI use o mesmo conjunto do
  denominador AWS. Copiar somente o total antigo e somar entregas da revisão
  atual não é uma solução coerente.
- **Alternativa:** trocar os totais pelo inventário parcial explicitamente
  identificado enquanto o discovery avança. É mais simples, mas denominadores
  e percentuais gerenciais podem oscilar durante a execução.
- **Confirmação do operador:** “Manter o último completo; parcial separado”.
  Sem geração completa conhecida, apresentar indisponível/preparando, não promover
  o parcial a um inventário completo nem inventar histórico anterior à ativação.
- **Primeiro piloto:** projeto pequeno concluído, conforme escolha do operador.
  ID do projeto e janela de ativação na VM serão combinados antes da carga e
  promoção; a escolha não autoriza operação em produção nesta rodada.
- **Consequência:** a escolha orienta reconstrução paralela por geração e os
  contratos dos consumidores seguintes. A escolha do projeto piloto é um gate
  operacional distinto e não impede trabalho local independente desta decisão.

### Modelo para registrar cada decisão

```text
Rodada / decisão: Rxx / Dxx
Data e estado:
Pergunta e escopo:
Alternativas avaliadas:
Recomendação e justificativa:
Decisão do responsável:
Consequências / riscos / reversão:
Tarefas afetadas:
Evidências (teste, medição, relatório ou commit):
Questões restantes / próxima revisão:
```

## 10. Diário de execução e próxima ação

### Cadência de acompanhamento solicitada em 02/12/2026

- Enviar nesta conversa um resumo curto a cada **1h30 de trabalho ativo**:
  percentual aproximado do primeiro plano, estimativa de tempo restante,
  frente atual e bloqueios. Separar implementação local, publicação e aceite
  operacional; não apresentar conclusão parcial como prontidão da VM.
- Retomada de 03/12/2026: houve interrupção para investigar/atualizar a operação
  e publicar isoladamente a correção de throughput. Não contar esse atendimento
  como avanço dos modelos de leitura; reancorar os informes no tempo ativo desta
  retomada. A política de branch acima prevalece sobre o objetivo histórico da
  tarefa interna que ainda menciona publicação em `main`.
- Percentual é estimativa técnica do escopo inteiro, não razão de testes verdes
  nem contagem bruta de checkboxes. Última estimativa comunicada: **aproximadamente 90%** do primeiro
  plano; automação CSV/PAR ainda não iniciada. Sem prazo confiável, informar a
  incerteza explicitamente em vez de inventar um horário.
- Conferir o tempo acumulado da tarefa interna durante a execução e ao retomar
  contexto. Referência do último informe periódico: `timeUsedSeconds=275397`;
  próximo checkpoint em aproximadamente `280797` segundos acumulados. Houve
  também resposta de status solicitada pelo operador em `273674` segundos.
  **Sem estimativa de prazo confiável no momento**; não repetir as faixas antigas
  de horas como se ainda fossem previsões válidas. A comparação financeira entre
  gerações e os leitores ainda não migrados ampliaram a incerteza. Custos pais, séries,
  exportações grandes e relatórios concentram a incerteza. Revisão
  do prazo considera publicação coerente por partes e os consumidores ainda
  não migrados; não ocultar a revisão apenas para manter a previsão anterior.
  Evidência transitória de cópia, captura estável, preparo/espelhamento,
  orçamento compartilhado, cancelamento/GC, flags, validação/cutover e CLI
  avançaram; custos e consumidores restantes ainda concentram a incerteza.
  Atualizar a referência após enviar cada resumo.
- Nenhum agendamento externo foi criado: a sessão não oferece a ferramenta
  nativa de automações. A cadência vale enquanto a tarefa estiver executando,
  sem garantia de notificação com sessão interrompida. Não criar cron no host,
  mensagens em outros aplicativos nem outra tarefa implementadora para simular
  esse acompanhamento.

| Data | Rodada/fase | Registro | Evidência e pendências |
| --- | --- | --- | --- |
| 01/12/2026 | R00 / planejamento | Plano criado a pedido do operador, a partir da discussão retomada | Sem código funcional novo, backfill ou alteração da VM |
| 02/12/2026 | R01 / integração de planos | Operador aprovou GB + DISPLAY e propôs realizar os modelos de leitura antes da automação | Sequenciamento planejado e contrato consumidor registrados nos dois planos; sem implementação, alteração de VM ou envio OCI |
| 02/12/2026 | Autorização / F1 | Operador autorizou implementar ambos os planos sequencialmente e criar tarefas internas; tarefa do primeiro plano criada e ativa | Não iniciar segundo plano antes do aceite F5; nenhuma operação na VM/cloud autorizada por esta entrega |
| 02/12/2026 | F0/F1 / fundação e piloto | Outbox transacional coalescida, ledger compensável, células, bootstrap retomável e snapshots source/wave/projeto; leitor executivo/CSV opt-in e comparação explícita; processo sob manutenção | Schema 20 OFF, sem carga automática. Matriz e runbook em docs/console-persisted-read-models.md; demais leitores ainda legados |
| 02/12/2026 | F1/F2 / ensaios locais | Testes de commit tardio, bloqueio produtor/consumidor, rollback, adoção, precisão e dez leitores; Chromium cobre seis cards/ausência/STALE | 100 mil objetos: bootstrap 132,543s; um leitor 10,4ms; máximo dez leitores 62,8ms. Ensaio sintético, não baseline da VM nem aceite F5 |
| 02/12/2026 | F1/F2 / repetição e regressão | Suíte integrada final com PostgreSQL e Chromium habilitados: 775 aprovados/0 ignorados em 271,54s; quatro avisos FastAPI preexistentes; sintaxe de 20 scripts inline e assets válida | Repetição 100 mil: 110,680s/12,6ms/102,8ms; variação local, sem extrapolar para produção. Barreira aguarda console-consolidator mesmo com cinco executores HELD |
| 02/12/2026 | R01/R03 / decisão solicitada | Confirmar último inventário completo versus parcial durante rediscovery; escolher primeiro projeto piloto e combinar janela antes de ativação | Recomendado último completo com parcial separado e piloto pequeno concluído. Não promover casos de rediscovery com a semântica ainda aberta |
| 02/12/2026 | F1 / continuidade independente de R01 | Diagnóstico ADMIN/CLI limitado por amostras, atraso e checkpoints sem COUNT global; limites de lote/cadência configuráveis no controller e no tick; leitor recusa contrato/geração/JSON incompatível sem fallback | Não muda totais, geração de discovery ou promoção. Defaults mantidos, schema 20 preservado; ajuste do booleano inicial do adaptador SQLite, sem alteração semântica do PostgreSQL. Testes locais e publicação acompanhados nesta rodada |
| 02/12/2026 | F1 / evidência da continuidade | Suíte integrada local: 807 aprovados, nenhum ignorado, 274,63s; PostgreSQL/Chromium habilitados; quatro avisos FastAPI já existentes | ADMIN/401/403, ausência de queries de inventário no diagnóstico, lote/cadência, compatibilidade e ETag estável verificados. Bash, YAML de Compose e JavaScript também validados; nenhuma intervenção na VM |
| 02/12/2026 | R01/D01 e piloto / decisão recebida | Operador escolheu “Manter o último completo; parcial separado” e “Projeto pequeno concluído” | Decisão de semântica fechada. ID/janela reais ainda serão combinados; não autoriza carga, promoção ou operações cloud nesta rodada |
| 02/12/2026 | F1 / pertencimento de geração | Schema 21 aditivo e contrato 2: índice live derivado, pertencimento congelado, OCI pela mesma revisão/hash, parcial separado, candidato retomável e troca atômica; reconstrução/cancelamento por source, GC em lotes e orçamento compartilhado | Permanece OFF/opt-in. Sem geração completa conhecida, UNKNOWN; sem backfill no startup, sem query de inventário no GET. Aceite em escala/VM e migração dos demais painéis continuam pendentes |
| 02/12/2026 | F1 / validação da geração | Suíte final: 842 aprovados, 0 ignorados, 497,56s, PostgreSQL/Chromium habilitados; quatro avisos FastAPI preexistentes. Teste de geração completa com 10.004 objetos verifica publicação indivisível e teto compartilhado de 400 por unidade; teste total 32,211s | Falha/retomada/cancelamento, commit tardio abaixo do cursor, hash/UTC, precisão >2^53 e CLI explícita validados. JavaScript válido. Nenhuma VM/cloud acessada; banco local descartável encerrado |
| 02/12/2026 | F1/F2 / custo local e gate do piloto | Fundação + índice live de 100 mil objetos: 212,774s; leitor 8,7ms, máximo de dez leitores 73,7ms. Este ensaio não possui geração gerencial completa; o ensaio de 10 mil cobre esse pertencimento | Construção maior que o ensaio anterior schema 20 (110,680s), com mais estado derivado; não isola custo nem é baseline/p95 de produção. `start-bootstrap` continua global: implementar limite por projeto antes do piloto pequeno aprovado |

Para novas entregas registrar também: commit, testes, métricas, implantação
pendente/concluída, validação na VM e divergências conhecidas. Não marcar como
validado apenas porque o código foi enviado à `main`.

### Continuidade — abrangência integral e navegação (schema 22)

- Pedido recebido: “vamos aplicar o plano a ferramenta toda”. Preservado o
  sequenciamento: primeiro este plano integral; automação/PAR só depois de F5.
- Acrescentados fatos indexados derivados e fila persistida/coalescida de painéis.
  Catálogos de projetos/sources, resumo operacional da source, resumo sem custos
  do projeto e lista completa de waves passam a ter leitores opt-in de snapshots.
  Agregação por projeto reutiliza o leitor de waves por source.
- Reutilizados os serializadores, substituindo as consultas de inventário pelos
  mesmos contadores incrementais. Não removidos controles, flags/permissões,
  timing ou métricas para obter resposta mais rápida. Comandos continuam reais.
- Builders rejeitam acesso ao inventário/backlog e escrita de domínio. Trabalho
  em erro preserva o snapshot anterior, faz recuo e não impede o ack da outbox.
  Fatos antigos são atualizados via páginas/IDs e a mesma captura, fora do GET.
  Expiração é revisitada com orçamento; atraso/erro fica explícito no contrato.
- CLI permite comparação administrativa e promoção/reversão por painel/escopo.
  Comparação pode ler inventário legado de propósito, somente na janela aprovada;
  não é fallback da tela, não corrige/reseta domínio nem ativa automaticamente.
- Permanecem **pendentes**: fila rica, status/métricas e séries, relatórios finais,
  custos e suas variantes, jobs de exportação grande, indicação visual de idade
  nos novos leitores e carga limitada ao piloto. Não considerar F1–F5 concluídas
  nem promover a ferramenta inteira com esta fatia. Nenhuma VM/cloud acessada.
- Ensaio local separado de 100 mil objetos aprovado: 154,51s para o teste todo,
  incluindo fixture/construção e dez leitores sem consultar inventário/backlog.
  Não é tempo isolado do bootstrap, p95 da VM ou geração completa de 100 mil.
  Mantidos timeouts; reduzidos binds repetidos nas leituras/acks e upserts e
  evitadas linhas temporais vazias para inventário intocado. Evidência da
  regressão integrada: 866 aprovados/1 ensaio de escala separado, 1196,28s,
  PostgreSQL/Chromium habilitados; quatro avisos FastAPI preexistentes. A guarda
  adicional contra source removida teve dois casos focados aprovados.
- Continuação: fila de discovery global/por projeto com snapshots, checkpoints e
  ETA preservados; foco em job histórico por PK, histórico limitado a vinte
  entradas por source. Não varre mais todo o histórico para depois cortá-lo.
  Suíte de painéis: 30 aprovados/69,26s; regressão legada selecionada anterior:
  32 aprovados/88,86s. A próxima regressão integrada deve incluir a continuação.
- Instrução operacional recebida: concluir toda a implementação antes de
  recomendar atualizar o Raijin. Validação visual de UX e análise de logs serão
  feitas depois da atualização combinada. Publicar código intermediário na
  main não significa que a ferramenta inteira esteja pronta para atualização.

**Próxima ação:** concluir os consumidores restantes e delimitar a carga/captura ao projeto pequeno antes do piloto; prosseguir
com os demais contratos/leitores da matriz F1–F5,
preservando a fila rica; não ativar backfill/promoção na
VM sem janela. O primeiro plano e sua tarefa continuam abertos. A automação está
autorizada sequencialmente, mas ainda não iniciada nem liberada pelo gate F5.

### Continuidade — relatório da source e publicação observável (schema 23)

- Relatório consolidado da source e seu CSV passam a consumir o mesmo snapshot
  opt-in. Totais usam células existentes; intervalos com payload usam extremos
  indexados dos segmentos capturados, compensando correções/remoções. Reservas
  sem bytes não criam tempo de transferência.
- Expansão de captura com a projeção já ativa registra checkpoints sem executá-los
  no startup, preserva o progresso existente e volta a semear os painéis por lotes.
- Publicações habilitadas enviam um aviso SSE pequeno apenas após commit; rollback,
  shadow e payload sem alteração não geram aviso. Não envia dados/evidências/PAR.
- Cabeçalhos de leitura preservam versão, referência temporal e atraso/erro nos
  contratos de lista. A console mostra indicação inline, sem sobreposição nem
  notificações repetidas; atualizar o tempo exibido não executa requests.
- Não é conclusão da ferramenta inteira. Fila rica, status/séries, custos,
  relatórios finais/exports grandes e limite do piloto continuam pendentes.
- Evidência: 70 testes conjuntos aprovados/87,25s com PostgreSQL/Chromium locais,
  um ensaio de escala excluído desse conjunto e registrado separadamente. CSV
  manual preservado, rollback/idempotência do SSE e observador por request
  verificados. Sintaxe JavaScript válida; sem acesso à VM/cloud.

### Continuidade — piloto delimitado (schema 24, em validação)

- Ativação explícita por projeto ou source, com coorte congelado e captura física
  restrita ao inventário correspondente. Novas sources não entram silenciosamente.
  Agregados sem cobertura integral são recusados, sem zero inventado/fallback.
- Paginação inicial de objetos/fila usa os índices de chave existentes, com
  checkpoints retomáveis; ausência do índice recusa a ativação, sem criar índice
  de inventário no startup. Configuração global pequena continua compartilhada.
- Escritores REPEATABLE READ anteriores à ativação não dependem de enxergar a
  configuração nova para serem capturados. Entrada/saída de ownership compensa
  contribuições anteriores. Caso PostgreSQL focado aprovado (4,60s), com plano
  indexado viável e sem Sort no cursor de objetos.
- `expand-bootstrap --all --confirm` é separado, explícito e exige outra janela
  operacional. Preserva ledger e evidências, reaplica em lotes sem duplicar e
  mantém dados já cobertos como STALE enquanto prepara os scopes novos.
- Testes SQLite focados do piloto: 11 aprovados/13,25s; regressão integrada com
  PostgreSQL, Chromium e escala concluída: **900 aprovados, nenhum ignorado,
  1233,41s**; quatro avisos FastAPI preexistentes. Escopo/CLI/migrações: 36
  aprovados/23,79s; guarda de namespace adicional: 1 aprovado/7,54s em separado.
  Não marcar como conclusão de todos os leitores ou liberação da VM.

### Continuidade — auditorias e atividade (schema 25, validação focada concluída)

- Auditorias profundas: totais, progresso, erros, taxa e extremos incrementais,
  preservando o contrato completo e o limite de 25 últimas auditorias por wave.
  Falhas/reprocessamento compensam as métricas; erro de auditoria não inventa uma
  cópia nem apaga evidência de entrega por mero cálculo de apresentação.
- Atividade: snapshot completo de até vinte tarefas e vinte pesquisas RUNNING;
  índices esparsos somente de itens RUNNING mantêm esse teto sem percorrer histórico. Últimos
  eventos de pesquisa excluem eventos com wave, como no contrato anterior.
- Captura de eventos com source nula resolve ownership pela wave; detalhes novos
  têm versão própria e replay retomável. Não há contagem/backfill no startup.
- Configuração operacional inexistente/não normalizada não é corrigida no
  builder: snapshot anterior fica preservado com diagnóstico, sem escrita oculta.
- UI passa a usar totais publicados também em sources grandes, sem alternar a
  tabela já carregada para placeholders a cada refresh. Heads novos ainda sem
  estatísticas permanecem visíveis com `—`, nunca um total zero inventado.
- Seletor de projetos consulta somente metadados, sem perder projeto criado
  antes da próxima publicação. JSON NaN/Infinity é recusado no produtor/leitor.
- Evidências atuais: **155 testes focados/165,36s** com PostgreSQL/Chromium;
  inclui a integração das waves grandes. Escala fora dessa rodada. Ainda executar
  regressão integrada da continuação completa; não representa entrega total.
- Repetição local após renovação do ambiente: 133 SQLite/129,95s e 22
  PostgreSQL/Chromium/38,30s, sem o ensaio de 100 mil. Seletor isolado: 1/4,63s.
  Sintaxe de 20 scripts inline/assets aprovada. Execução presa em espera
  assíncrona no sandbox foi interrompida e repetida integralmente fora dessa
  restrição, sem ser contada como aprovada.

### Continuidade — fila rica (schema 26)

- Adaptador e snapshot da fila detalhada preservam o DTO completo anterior,
  sem substituí-lo por uma tabela de metadados. Comparação cobre restore/Batch,
  Raijus, reconciliação, reserva, stalled, prioridades, look-ahead, autoscale,
  decisões e drenagem por escopo, inclusive source arquivada/projeto reassociado.
- Posições numéricas derivadas e buscas indexadas substituem agregações do
  backlog no builder; GET lê apenas a publicação. Metadados textuais necessários
  vêm de PKs limitadas e campos permitidos, sem liberar scan/DML no guard.
- Retry e stall têm prazos persistidos consumidos com orçamento; vencimentos
  duplicados do mesmo objeto coalescem antes do ON CONFLICT em PostgreSQL.
- Migração aditiva 26 prepara replay retomável, sem contagem/backfill no startup;
  captura de decisões, amostras e controle global apenas invalida o snapshot.
- Controles usam o project_id durável da fila, não o projeto atual da source.
  Promoção da fila exige captura ALL; um cohort por source não cobre todos esses
  proprietários. Não ampliar piloto/VM silenciosamente. Ownership source/wave
  inconsistente preserva o painel anterior como STALE com erro explícito.
- Limites de 512 detalhes e mil eventos de estado preservam o último snapshot
  ao saturar, sem omissão silenciosa. Completar paginação/artefatos e validação
  de saturação antes de declarar a frente inteira concluída.
- Evidências parciais: 252 testes/51,32s de frontend/fila/escopo/migrações;
  24 PostgreSQL/Chromium/49,37s (escala fora); upgrade/expansão 8/33,69s;
  ownership inconsistente 1/5,73s. Regressão schema 25 teve 924 aprovados e um
  teste estático antigo que exigia zeros para desconhecidos; corrigido, mas essa
  execução não é uma suíte verde nem prova de schema 26 integral.
- Rodada posterior: 142 testes de modelos/navegação/fila/escopo/upgrade/185,29s
  e 234 de frontend/fila/migração/30,08s, com sobreposição entre grupos. Projeto
  inválido não pode acessar a fila global. EXPLAIN da consulta exata e prazos
  coalescidos: 2 casos PostgreSQL/5,13s. Falta regressão congelada da revisão.
- Regressão congelada do commit `56e0e4e`, schema 26: **940 aprovados, nenhum
  ignorado, 496,91s**, PostgreSQL/Chromium/100 mil habilitados. Quatro avisos
  FastAPI preexistentes. Não representa conclusão dos leitores ainda pendentes.

### Continuidade — waves agregadas e estabilidade visual

- Variante operacional do projeto usa estatísticas já publicadas por source;
  sem flag conserva heads sem disparar a agregação antiga. Heads novos ainda
  sem estatísticas aparecem com `—` e sources em preparação ficam identificadas.
- Refresh mantém a tabela; resposta igual não reconstrói o DOM. Timeout preserva
  dados e controles com um único aviso inline; guard de projeto/filtro continua
  descartando respostas obsoletas. Estado/progresso publicado permanecem da mesma
  versão; nome e identidade atuais vêm dos metadados.
- Evidência: 257 casos conjuntos/59,62s com Chromium e 5 contratos operacionais
  adicionais/2,90s. Uma asserção estática antiga foi ajustada e a suíte repetida.
  A barreira para denominadores de waves em materialização continua pendente.

### Continuidade — denominadores de waves em materialização (schema 27)

- Marca durável por identidade na mesma transação da outbox, somente para
  pertencimento/tamanho que afete waves. Ack e compensação removem-na juntos;
  progresso/estado simples não mantêm o bloqueio. Source atual/anterior têm
  buscas indexadas, sem varrer inventário ou criar índice pesado no original.
- Waves, relatório, auditoria e fila preservam seu último snapshot durante
  aplicação parcial. Leitor indica STALE/MEMBERSHIP_CHANGES_PENDING; painel
  ausente continua em preparação. Recheck normal não usa backoff exponencial;
  último ack desperta apenas scopes liberados, preservando recuo de erros reais.
- Upgrade enrola outbox anterior por PK/lotes depois de startup; checkpoint e
  marca desconhecida impedem confiar em totais intermediários. Migração cria só
  tabelas derivadas vazias e atualiza captura com lock/SQL timeout. Diagnóstico
  ADMIN/CLI tem checkpoint e amostra de até vinte marcas mais sentinela.
- Provas locais: 144 casos/175,96s e 94/130,29s (grupos sobrepostos);
  upgrade/barreira/migrações 22/17,08s; diagnóstico 4/6,93s. PostgreSQL: 16
  corridas/31,61s, membership/commit tardio 2/6,11s e escritor REPEATABLE READ
  anterior à instalação 1/4,04s. Despertar seletivo foi corrigido após teste que
  aguardava relógio congelado; três casos de preparo/backoff real passaram.
- Regressão congelada de `cfd2a83`: **949 aprovados, nenhum ignorado,
  710,48s**, PostgreSQL/Chromium/100 mil habilitados. Interferência real e
  aceite na VM continuam pendentes; não representa conclusão do plano inteiro.
- Rodada conjunta posterior: 255 aprovados/63,55s com PostgreSQL/Chromium,
  escala fora da execução. Não somar aos grupos sobrepostos anteriores.

### Próxima frente técnica — fechamento da fila e métricas compartilhadas

- Persistir posição/eligibilidade e metadados numéricos da fila em índice derivado;
  próximo item e extremos devem usar seeks por wave/estado, não revarrer backlog.
- Manter índice esparso de leases com estado/progresso conhecido do objeto para
  workers, reconciliação e stalled, compartilhado entre Queue, Status e alertas.
  Não assumir lease como prova de bytes em cópia. Detalhe textual só por PK/lote
  limitado; saturação deve ser explícita, sem truncar um total como se fosse exato.
- Reutilizar pertencimento por tentativa já capturado para excluir tentativas
  históricas do progresso Batch, sem EXISTS no inventário a cada painel.
- Preservar a fila detalhada e distinguir admissões globais/projeto/source; a
  leitura não muda prioridades, expiração, restores ou política de liberação.
- Barreira de materialização implementada localmente; fechar ensaios de
  escala/falha e reconstrução dos demais modelos. Executivo mantém último completo.
- Reduzir invalidações de navegação quando só bytes/taxa/elapsed do mesmo objeto
  mudarem; atividade, auditoria e fila devem receber apenas seus insumos relevantes.
- Integração agregada com snapshots concluída localmente; continuar paginação,
  barreira de completude, controle de invalidação e validação no conjunto da UI.

### Continuidade — invalidações por insumo

- Alterações exclusivamente de bytes/taxa/elapsed/progresso de cópia ou heartbeat
  de lease agendam a fila; progresso de auditoria agenda auditorias. Alterações
  mistas agendam ambos. Campos desconhecidos, inserções, exclusões, mudanças de
  revisão, estado, pertencimento ou evidência mantêm o caminho conservador.
- Progresso não regrava pertencimento live/congelado nem o mesmo high-water de
  última transferência; os totais continuam sendo compensados pelo ledger.
- Testes focados: **142 aprovados, nenhum ignorado, 208,25s**. Verificam famílias
  realmente modificadas, ausência de DML no pertencimento/high-water e retomada
  da atualização gerencial após conclusão real. Não substituem a regressão
  congelada anterior nem encerram o roteamento SSE no navegador.

### Continuidade — atualização independente dos painéis na interface

- Publicações atualizam só sua família/escopo; hints de projetos/sources distintos
  não têm seus filtros misturados. Eventos de domínio aguardam a publicação de
  painéis já promovidos. Rollback por leitura legada remove essa supressão;
  reconexão força releitura dos visíveis e conserva o fallback de conectividade.
- Fila, auditorias e operações têm leitores independentes, serializados por
  projeto, cancelamento de contexto, recuo de erro e aviso único inline. Último
  conteúdo válido permanece durante falha; troca de projeto mostra preparação.
  No-op preserva DOM/foco/detalhes, e relógios de operações avançam localmente.
- Saúde core não executa a cadeia inteira de recarga da fila. Seus próprios
  cálculos legados continuam pendentes, assim como as demais frentes F4/F5.
- **226 testes aprovados, nenhum ignorado, 21,28s**, Chromium/contratos da fila e
  interface; sintaxe dos 20 scripts inline/assets aprovada. Uma execução do teste
  novo ficou aguardando a própria Promise de teste, foi interrompida e corrigida;
  somente a repetição completa concluída conta como evidência. Nenhuma operação
  na VM/cloud nem ativação de modelos por esta alteração.

### Continuidade — alertas operacionais e tarefas atuais (schema 28)

- Regressão congelada anterior `4abe672`: **970 aprovados, nenhum ignorado,
  823,80s**, PostgreSQL/Chromium/100 mil habilitados. Não somar aos grupos
  focados sobrepostos; não constitui aceite operacional ou fechamento do plano.
- Ticker global passa a consumir snapshot opt-in. Consolidação mantém a tarefa
  atual por wave e contadores compensáveis de falhas, retries e leases; commits
  antigos não substituem a tarefa mais nova. Arquivamento/reassociação respeitam
  o proprietário atual da wave sem reescrever histórico.
- Lease vencido e stall atualizam sem navegador; testes incluem igualdade exata
  com o prazo, exclusão, retry, rollback antes do ack e commit fora de ordem.
  Corrigido despertar que poderia ser consumido no instante exato do stall.
- Migração 27→28 reinicia checkpoints derivados pequenos; replay passa pela
  outbox com orçamento, sem scan de domínio no startup nem promoção automática.
- Publicações globais de alertas atualizam somente o ticker, sem recarga da
  saúde. Status/observabilidade/séries e demais frentes continuam pendentes.
- Validação final: **109 aprovados, nenhum ignorado, 394,39s** com PostgreSQL,
  Chromium e 100 mil objetos; quatro avisos FastAPI preexistentes. O grupo
  frontend/publicação teve 214/12,05s, sobreposto aos testes acima. Sintaxe dos
  vinte scripts inline/assets e `git diff --check` aprovados. Nenhuma alteração
  na VM nem promoção automática dos leitores.

### Continuidade — insumos temporais de atividade (schema 29)

- Implementados contadores compensáveis das janelas de conclusão/restore e
  taxa fresca; inteiros exatos para bytes, dois eixos source/wave e checkpoint
  multipart somente booleano. Um relógio esparso guarda o próximo prazo de
  cada objeto recente; o consumidor compartilhado avança sem navegador.
- Predicados de igualdade, revisões históricas e archive/subtier preservam o
  contrato anterior. Replay de upgrade é por ledger/outbox no mesmo orçamento,
  sem scan ou recálculo de inventário no startup.
- Esta é a fundação dos insumos, não o fechamento de Status/observabilidade:
  os endpoints e séries restantes ainda precisam migrar para esses contadores.
  Não promover leitores nem anunciar prontidão da atualização por esse avanço.
- Evidência ampliada: **147 aprovados, nenhum ignorado, 235,69s**, PostgreSQL e
  Chromium habilitados; quatro avisos FastAPI preexistentes. Primeira rodada
  de 56/72,70s é sobreposta. Regressão congelada do checkpoint anterior
  `2ff35aa` segue separada; não atribuir seu resultado à implementação seguinte.

### Continuidade — Status/atividade persistidos (schema 30)

- `/api/operations` global/projeto usa os mesmos contadores, atividade temporal
  e heads de tarefas, preservando o DTO completo. Envelope barato de disco e
  presença continua atual, sem entrar no cálculo do inventário. Promoção requer
  ALL; pertencimento parcial/saturação mantêm o último painel completo.
- Heartbeat sem mudança de números não altera versão/data; expiração de janela
  avança no consumidor. Upgrade só semeia painéis, não revarre objetos. GET
  ausente devolve preparação/503, sem recontagem ou criação de tarefas/config.
- Publicação atualiza cards independentemente da cadeia de saúde, com host
  publicado, abort de contexto e aviso único. Séries diárias, observabilidade,
  inicialização/manual e demais consumidores ainda precisam migrar seus cálculos.
- Regressão congelada **do checkpoint anterior `2ff35aa`** concluída: 980
  aprovados, nenhum ignorado, 885,78s, PostgreSQL/Chromium/100 mil habilitados.
  Não atribuir esse resultado ao schema 30 ainda em validação.
- Validação final do schema 30: **331 aprovados, nenhum ignorado, 174,01s**,
  Chromium/PostgreSQL habilitados, quatro avisos FastAPI preexistentes. Inclui
  preload em lote (onze sources, uma leitura de células), cobertura ALL,
  saturação explícita, upgrade sem replay, ausência de agregação de inventário
  no GET e respostas antigas de projeto/host descartadas. JavaScript e diff
  validados. As execuções intermediárias com falhas de expectativa não contam
  como suítes verdes; nenhuma operação na VM/cloud ou promoção de leitor.

### Próxima frente — observabilidade sem histórico recontado

- Reutilizar `latest-task` e atividade para falhas/retries/leases/multipart.
  Preservar a distinção atual: ticker conta leases sem progresso, enquanto
  observabilidade conta objetos sem progresso, mesmo sem lease.
- Eventos recentes exigem contribuição compensável global (inclusive evento
  sem source), categoria fechada de retry e clock de 24h; não copiar mensagem
  para o ledger. Recuperação depende da data/estado da última tarefa da wave.
  Uma mudança desse corte deve reinscrever eventos recentes por identidade em
  lotes/retomada, com barreira que preserve o último painel até aplicar todos;
  não recontar o histórico inteiro a cada progresso ou navegador.
- Forecast global deve usar contadores de bytes/checkpoint e mínimo de expiração
  em índice derivado esparso; validade de restore não pressupõe vínculo ao pedido
  quando a definição anterior usava o campo bruto. Avançar riscos/deadlines pelo
  relógio sem navegador. Variante projetada somente no builder; preflight de
  admissão/restore continua validando o estado operacional autoritativo.
- Depois migrar detalhes paginados, sinais de autenticação de `/metrics` e a
  cadeia de saúde inicial/manual. `loadDaily` é um feed limitado de tarefas e
  eventos, não uma série de bytes; revisar seeks por projeto vazio/arquivado,
  não presumir que `LIMIT 8` sozinho impede varrer histórico.

### Continuidade — insumos globais de eventos recentes (schema 31)

- Codec numérico de falhas/retries em 24h, inclusive sem proprietário. Prefixo
  de categoria fechado é buscado por PK; mensagem inteira não entra no ledger.
  Eventos irrelevantes não duplicam datas/flags de janela sem utilidade.
- Corte de recuperação vem da última tarefa aplicada. Jobs/marcas duráveis
  reinscrevem somente IDs recentes em lotes, alternam waves e compartilham
  orçamento/ack com a outbox. Mudança de corte, exclusão, commit atrasado,
  rollback, igualdade do prazo e origem nula têm testes locais.
- Consumidor dependente preserva o último snapshot até aplicar a tarefa e todos
  os eventos afetados; preparação usa `EVENT_RECOVERY_PENDING`, sem tratá-la
  como falha. Último ack desperta a publicação sem esperar o relógio avançar.
- Upgrade usa tabelas vazias/checkpoints pequenos, sem scan de domínio no
  startup. Diagnóstico tem amostras, não contagens globais. Endpoint de
  observabilidade/riscos ainda não foi trocado; não representa conclusão dele.
- Regressão congelada **anterior**, `5ef7cbc`: 1014 aprovados, nenhum ignorado,
  821,09s, PostgreSQL/Chromium/100 mil habilitados. Não atribuir ao schema 31.
- Protocolo focado passou em 35/97,39s; rodada ampliada anterior teve
  137/251,09s e a rodada final com corte conhecido ainda não aplicado teve
  **138 aprovados, nenhum ignorado, 261,36s**, PostgreSQL habilitado e quatro
  avisos FastAPI preexistentes. Grupos sobrepostos; não somar como casos únicos.
  Uma asserção de migração antiga foi corrigida: migrar até a revisão atual pode
  exigir replay adicional; continua comprovada a ausência de scan no startup.

### Continuidade — observabilidade e risco global (schema 32)

- Integração do DTO completo global de observabilidade aos insumos compartilhados
  de tarefas/atividade/eventos. O HTTP promovido lê snapshot + disco local;
  ausência é indisponibilidade explícita, sem zero nem fallback de inventário.
- Forecast usa bytes/checkpoints compensáveis por wave e referência esparsa da
  expiração bruta; preserva taxa global, propriedade cruzada e os predicados do
  legado. Preflight operacional continua autoritativo, sem usar o resumo visual.
- Clocks por wave acordam risco/expiração/deadline sem navegador. Inscrição na
  outbox e marca do clock one-shot são atômicas. Pertencimento e recuperação de
  eventos mantêm o último painel completo até aplicar todas as identidades.
- Leitor global independente na UI, com foco/detalhes preservados, contexto que
  não muda por projeto e aviso único/recuo. Não refaz cadeia de saúde por uma
  publicação de observabilidade. Inicialização/manual ainda é frente pendente.
- Upgrade 31→32 somente reinicia checkpoints/semeadura; reaplicação limitada
  acontece depois, não por requisição ou startup. Nenhuma ativação na VM.
- Regressão congelada da revisão anterior `6f1645b`: **1034 aprovados, nenhum
  ignorado, 939,17s**, PostgreSQL/Chromium/100 mil habilitados; quatro avisos
  FastAPI preexistentes. Não atribuir esta evidência ao schema 32.
- Primeira integração de UI/forecast: **37 aprovados em 50,39s**. Upgrade e
  clocks/rollback: **30 aprovados em 50,44s**, PostgreSQL habilitado. São grupos
  sobrepostos; a regressão ampliada final está em execução. Um teste inicial
  consultava o snapshot genérico em vez da resposta API com sinalização de erro;
  corrigido para verificar STALE no leitor efetivo e a retenção do DTO inteiro.
- Não encerra F3/F4/F5: evidências paginadas, autenticação de `/metrics`, séries,
  custos, artefatos, reconstrução integral por geração e gates operacionais
  continuam pendentes. Cron/PAR não iniciado. Próxima frente: retirar agregados
  de autenticação e fechar a cadeia de saúde, antes de relatórios/custos/exports.
- Inspeção da próxima frente: `ConsoleSession`/`ConsoleAuthAuditEvent` têm PK
  inteira; sessões não são todas podadas no heartbeat. Não presumir que o COUNT
  delas em `/metrics` seja sempre pequeno. Segurança ADMIN agrega também
  `ConsoleLoginAttempt` por identidade; persistir contadores anônimos, manter
  enforcement de autenticação autoritativo e nunca duplicar token/hash de sessão
  ou mensagens no snapshot. Atualizada a matriz para não omitir esses leitores.
- `/api/oci/buckets` e `/api/aws-secrets` já leem cache local; refresh cloud é
  comando POST separado. Não mudar essa separação. Já o GET de `/cost-pricing`
  ainda pode seedar/commitar: sua remoção está na trilha de custos, não resolvida
  pelo forecast observacional desta rodada.
- A regressão ampliada detectou duas expectativas de teste que usavam ID de
  source para a nova família global. Corrigido o escopo esperado para zero,
  preservando a validação estrita e repetindo promoção/semeadura. Não considerar
  aquela execução (207 aprovados/2 falhas) uma rodada verde.
- Busca de expiração agora é uma consulta em lote com subqueries correlacionadas
  de seek ordenado, não uma ida ao banco por wave. Verificação PostgreSQL com
  10 mil fatos confirmou `ix_console_facts_wave_expires_at`, sem agregado/scan
  do inventário. Dois casos PG aprovados em 5,06s; 28 de forecast/observabilidade
  em 53,39s antes do último caso PG. Não é medição de p95 nem baseline da VM.
- Repetição final dos painéis, upgrade e forecast em lote: **74 aprovados,
  nenhum ignorado, 187,54s**, incluindo os dois casos PostgreSQL. Contratos
  operacionais existentes: **311 aprovados, 48,14s** em grupo separado. Sintaxe
  dos vinte scripts inline/assets aprovada. Os grupos anteriores se sobrepõem;
  não somar contagens como prova da suíte completa desta revisão.

### Continuidade — indicadores de autenticação (schema 33)

- DTO privado compartilhado por segurança ADMIN e Prometheus; contadores de
  sessões válidas, auditoria em 15 min e limiares por identidade em 15 min/60s.
  Contribuições compensáveis e clocks saem da mesma lane. GET promovido não
  conta histórico nem agrupa tentativas; builder lê duas células por PK.
- Preservado `max(hard,soft)` dos lockouts. Nenhum token/hash de sessão, senha,
  username, origem ou mensagem é replicado. Agrupamento derivado não é exposto
  em API/labels; publicação/cadência de segurança não vai ao SSE compartilhado.
- Configuração local de bootstrap fica em envelope barato da API, independente
  do ambiente do controller. Login, throttling, CSRF e autorização permanecem
  autoritativos. Caso HTTP prova revogação imediata com telemetria ainda antiga.
- Prometheus ganha séries de disponibilidade/idade/referência por família, sem
  apresentar valores retidos como coleta atual. Aviso inline de segurança usa
  o leitor comum; nenhuma atualização de schema é ativada na VM nesta etapa.
- Migração instala só triggers/checkpoints pequenos, sem leitura de histórico.
  Bootstrap apenas de segurança preserva cards completos de inventário com
  STALE explícito; expansão de cohort/inventário conserva sua barreira própria.
  Guard de escrita agora reconhece tabelas derivadas, não só prefixo `console_`.
- Primeira rodada teve duas expectativas incorretas (relógio de teste que não
  respeitava a referência de promoção e classificação de DELETE pelo guard),
  depois uma string antiga de métrica no teste. Repetição: **21 aprovados,
  21,90s**, incluindo rollback PostgreSQL e RBAC HTTP. Não contar rodadas com
  falha como verdes. A rodada integrada posterior passou em **396/76,19s**,
  sem ignorados e com quatro avisos FastAPI preexistentes; leitores/navegador e
  caso adicional de threshold PostgreSQL estão em validação separada.
- Leitores/HTTP/Chromium e caso adicional de threshold/commit tardio PostgreSQL:
  **72 aprovados, nenhum ignorado, 110,95s**. Regressão de autenticação,
  configuração e shell: **39/41,38s**. Sintaxe dos vinte scripts inline/assets
  aprovada; quatro avisos FastAPI preexistentes. Grupos sobrepostos, não somar.
- Regressão congelada **anterior**, `75cbd0a`/schema 32: **1066 aprovados, nenhum
  ignorado, 809,20s**, PostgreSQL/Chromium/100 mil habilitados. Não atribuir esta
  execução à segurança do schema 33 nem ao aceite completo da ferramenta.
- Continuação da UI: removida a cadeia de saúde inicial/manual. Operações,
  observabilidade, host e discovery são independentes; catálogo lento não impede
  cards. Sem informação do host, mostrar desconhecido, não zero/parado. DOM
  idêntico, foco por identidade, detalhes de backup/discovery e rolagem ficam
  preservados; falhas retêm dados, com aviso único/recuo por painel.
- Testes focados finais dessa integração: **569 aprovados, nenhum ignorado, 85,03s**,
  PostgreSQL/Chromium habilitados. Inclui smoke da página completa, que verifica
  assets/bootstrap real com catálogo deliberadamente pendente. Sintaxe de 20
  scripts inline e assets válida. Alerta de backup exige duas amostras distintas
  do host, não dois renders; rodapé preservado. Não é regressão integral nem
  aceite da VM. Quatro avisos FastAPI preexistentes.
- Regressão congelada da segurança `82a0794`: **1090 aprovados, nenhum ignorado,
  758,22s**, PostgreSQL/Chromium/100 mil habilitados. Não atribuir a execução à UI
  posterior; grupos focados sobrepostos não se somam ao total.
- Frentes seguintes ainda em aberto: feeds/detalhes/cursores (inclusive segurança)
  e central de notificações, relatórios, séries/custos/artefatos, reconstrução
  integral e gates da VM. Cron/PAR não iniciado.

### Continuação F3 — notificações e primeira regressão congelada da UI

- Publicado `0574aa4` em main: inicialização/health/discovery independentes,
  estado desconhecido do host distinto de zero, renderização estável, confirmação
  de backup por amostras reais e 569 testes focados aprovados. Regressão integral
  congelada concluída: **1113 aprovados, nenhum ignorado, 825,22s**, PostgreSQL,
  Chromium e 100 mil habilitados, quatro avisos FastAPI preexistentes. Não cobre
  as notificações de `8de0125` nem a alteração de tarifas posterior.
- Central de notificações passa a preservar artigos/foco/rolagem durante refresh
  e falhas, com coalescência, cancelamento por contexto, descarte de resposta
  tardia, backoff, retry manual e aviso único. Histórico aberto manualmente não
  é apagado pelo polling. Oculto não lê histórico; cursor repetido não duplica
  eventos. Links/filtros continuam disponíveis.
- Sem migração de schema nem alteração da captura neste passo. Revisão dos
  filtros/índices de eventos/tarefas no backend continua pendente; estabilidade
  da interface não é prova de custo limitado da consulta.
- Rodapé recebe falhas conhecidas mesmo antes de a amostra do host chegar;
  estados desconhecidos/em transição não são tratados como serviços parados.
  Integração final: **582 aprovados, nenhum ignorado, 97,23s**, incluindo doze
  testes Chromium da central; quatro avisos FastAPI preexistentes. Sintaxe dos
  vinte scripts inline e assets válida. Sem VM/cloud/restore real nesta entrega.

### Continuação F4 — separar consulta e persistência de tarifas

- Removida criação/flush/commit implícitos do GET de tarifas e da obtenção de
  preços dentro da estimativa. Sem configuração salva, retornar defaults
  validados, taxas `null` e data de alteração desconhecida, não um registro
  artificialmente criado pela visita. PUT preserva persistência/auditoria/unidades.
- **536 testes/52,25s** de contratos/custos/probe e **8/3,18s** de SQLite e
  PostgreSQL (grupos sobrepostos). Dez leitores concorrentes, configurado e
  não configurado, executam dois SELECTs cada em transações `READ ONLY`, sem
  commit nem seed. Quatro avisos FastAPI preexistentes; sem operação cloud.
- A estimativa legada ainda enumera objetos. Permanecem pendentes o produtor
  persistido de custos, versionamento/invalidação de seus insumos e retirada
  dessas agregações do HTTP. Esta etapa não conclui F4 nem autoriza atualização
  da VM ou promoção.

### Continuação F1 — reconstrução integral, isolamento privado em preparação

- Primitiva interna separa o controle ativo (slot fixo 1) do candidato (slot
  fixo 2), com contexto local à execução. Não há tenant/slot selecionável por
  HTTP nem criação automática de candidato no startup. Sem alteração de schema
  nesta primitiva; isso ainda **não** é o protocolo completo de reconstrução.
- Consumo, relógios e diagnóstico privados não alteram o controle/snapshot
  ativo; falha registra somente o tipo no candidato. Cache de cohort inclui
  contexto e transação. Candidato não emite SSE e não pode instalar captura,
  promover leitores, suspender ou alterar flags administrativas públicas.
- **9 testes aprovados/6,79s**, nenhum ignorado, incluindo SQLite/PostgreSQL,
  exceção/rollback, isolamento de tarefas/threads e o mesmo lock global entre
  ativo e candidato. Regressão de modelos/escopo/painéis/integração:
  **122 aprovados, nenhum ignorado, 127,72s**. Grupos sobrepostos, não somar;
  quatro avisos FastAPI preexistentes. Não cobrem protocolo online/cutover.
- Próximo passo obrigatório: protocolo durável de captura/encaminhamento para
  ambas as gerações antes do ack, mantendo estável a identidade da outbox de
  produtores inclusive para escritores REPEATABLE READ antigos. Trocar apenas
  `tenant_id` do controle e deixar produtores antigos vendo o anterior perderia
  mudanças; não usar esse atalho.
- Reconstruir contribuições/células/fatos, não apenas repetir serializers sobre
  células possivelmente incorretas. Preservar explicitamente evidência histórica
  retida (último sucesso de cópia e pertencimento do último discovery completo),
  inclusive quando não puder ser inferida do inventário corrente. Sem inventar
  dados históricos ausentes ou promover inventário parcial.
- Ainda implementar compartilhamento justo do orçamento, retomada/cancelamento,
  cópia histórica e limpeza em lotes, validação de completude e troca atômica
  da geração ativa. Nenhuma entrada de reconstrução/virada está liberada na API,
  CLI, worker ou VM por esta primitiva. F1 permanece aberto.

### Continuação F1 — inbox estável, schema 34 e evidência transitória

- Produtor usa `capture_tenant_id` imutável; consumidor ativo pode trocar de
  namespace físico sem perder commits de escritores antigos. Captura de objetos
  e barreiras usam a identidade estável, protegida contra retarget/NULL no banco.
  Consumidor privado não drena o inbox do ativo nem publica SSE.
- Consumo ativo combina duas filas por páginas limitadas, com atendimento justo
  de trabalho interno. Duplicatas são aplicadas uma vez; ack exclui só linhas
  selecionadas. Falha após exclusão faz rollback de filas, células e publicação.
  Guardas de inventário/eventos, atraso, promoção e diagnóstico incluem a fila
  canônica. Controle permanece aditivo; nenhuma varredura do inventário no upgrade.
- Validação encontrou DROP TRIGGER desnecessário no controle: esperava pelo lock
  de um leitor antigo. Corrigido para instalação única/idempotente do guard;
  repetição dos dois cenários antigos passou em **5,80s**. A rodada anterior de
  PostgreSQL com 100 mil terminou com 64 aprovados/2 falhas desse lock; não contar
  como suíte verde. Novos contratos/concorrência/migração: **43/34,79s**, nenhum
  ignorado; integração anterior da base: **247/420,01s**. Grupos sobrepostos e
  revisões distintas; validação posterior do conjunto acompanha esta entrega.
- Reaberto o item de evidência da última cópia após reprodução local:
  TRANSFERRED com timestamp seguido de DELETE antes do consumo retornou `null`
  (esperado `1796250987`). O max já aplicado continua preservado; falta registrar
  o sucesso transitório de maneira durável na transação produtora. Não trocar
  por horário da geração/discovery/adoção. Resolver antes de liberar esse contrato.
- Regressores congelados anteriores: `27c3411` passou **1134/791,28s**, nenhum
  ignorado, PostgreSQL/Chromium/100 mil habilitados. Não cobre schema 34.
- Repetição PostgreSQL após correção do guard passou **66/106,21s**, nenhum
  ignorado e um ensaio 100 mil explicitamente não selecionado. API/operação/
  manutenção/tarifas: **346/95,57s**. Contratos finais (incluem snapshot anterior
  à adição da coluna): **43/34,79s**. Grupos sobrepostos, não somar; quatro
  avisos FastAPI já existentes. Regressão integral da nova revisão segue distinta.
- Ainda não existe comando online de reconstrução/cutover. Encaminhamento ao
  candidato antes de ack, evidência histórica, pins/cópia/GC e promoção atômica
  permanecem obrigatórios. Nenhuma ação na VM/cloud foi executada.

### Próxima unidade — registrar sucesso antes de ele desaparecer

- Implementar recibo compacto por sucesso de cópia, na mesma transação do
  produtor: source/objeto/timestamp, sem chave de objeto, credencial ou payload.
  Somente estados de cópia concluída com data conhecida; adoção não cria data.
- Evitar atualização de uma linha compartilhada por source no produtor. Um
  journal de recibos independentes evita novo hotspot/serialização entre cópias
  e escritores REPEATABLE READ. Estado/arquivo pode desaparecer depois do commit;
  a evidência pendente não pode desaparecer junto.
- Consolidar máximos em lote no consumidor único, com ack e retirada de recibos
  atômicos. Histórico compacto por source é evidência retida, não cache a apagar
  numa reconstrução. Mudança nesse histórico deve invalidar a source mesmo
  quando a imagem atual do objeto já não existir.
- Candidato privado não dobra/apaga recibos compartilhados nem muda esse
  histórico. Reaproveitar o encaminhamento durável de identidade da fonte de
  histórico para manter seu resumo atualizado. Não guardar ledger ilimitado de
  recibos já consumidos nem adicionar worker/processo cloud.
- Cobrir rollback, exclusão/reprocessamento antes do consumo, ordem invertida,
  duplicata, timestamps UTC/subsegundo e escritores antigos. Preservar também
  máximos já conhecidos antes do novo journal, em bootstrap retomável/limitado;
  não varrer inventário no startup nem inventar histórico indisponível.

### Continuação F1 — evidência de cópia retida (schema 35)

- Implementado journal transacional compacto de recibos, sem contador de source
  compartilhado no produtor. Preserva sucesso seguido de DELETE/limpeza da data,
  inclusive antes da primeira enumeração; duplicata/ordem não alteram o máximo.
  Captura a data anterior antes de substituição/reassociação, sem inventar data
  por adoção. OFF permanece sem captura; escopo piloto não inclui outra source.
- Consolidador ativo dobra máximos e apaga recibos com o ack na mesma transação.
  Recibos consumidos não ocupam ledger/fatos. Histórico compacto por source é
  evidência protegida e deve sobreviver ao GC/rebuild; sua mudança desperta a
  source mesmo sem objeto atual. Candidato privado não o altera nem apaga recibos.
- Migração cria só tabelas/checkpoints e atualiza captura. Importação de máximos
  anteriores é limitada/retomável na lane existente; preserva baseline completo
  com STALE explícito. Corrigido limite de uma entidade ao compartilhar importação
  e outros trabalhos auxiliares. Nenhuma varredura no startup/GET.
- Contratos, captura, contexto e migrações: **74 aprovados/78,28s**, PostgreSQL
  habilitado, nenhum ignorado e quatro avisos FastAPI preexistentes. Inclui
  rollback, ID de recibo com commit tardio, dois produtores REPEATABLE READ na
  mesma source sem hotspot e escritor com snapshot anterior à criação da tabela.
  A primeira rodada encontrou erro de adaptação de Result e duas fixtures;
  corrigidos e repetidos, não contar a rodada inicial como aprovada.
- Regressão integral congelada **anterior**, `147272a`/schema 34:
  **1160 aprovados/1105,68s**, nenhum ignorado, PostgreSQL/Chromium/100 mil
  habilitados. Não prova a integração posterior do schema 35. Rodada ampliada
  dessa alteração: **170/275,01s** de modelos/painéis/inventário/fila;
  **51/86,96s** de recibos/corridas PostgreSQL (um ensaio 100 mil não selecionado);
  **8/11,52s** de asserções finais de limpeza/guard. Nenhum ignorado;
  quatro avisos FastAPI preexistentes. Grupos sobrepostos não se somam.
- Plano inteiro permanece em andamento: encaminhamento ao candidato antes do
  ack, cópia/pins de inventário completo, cancelamento/GC/promoção atômica e
  consumidores restantes continuam obrigatórios. Não houve VM/cloud, restore
  real nem início da automação CSV/PAR.

### Continuação F1 — preparo e acompanhamento da candidata (schema 36)

- Regressão congelada da revisão anterior `9b80714`, schema 35:
  **1193 aprovados/944,06s**, nenhum ignorado, PostgreSQL/Chromium/100 mil
  habilitados, quatro avisos FastAPI existentes. Não atribuir à candidata posterior.
- Preparação interna sem start público: solicitação/checkpoints não leem
  inventário/backlog; coorte e último completo são copiados por páginas. Pins
  bloqueiam GC antes da enumeração e durante a cópia. Totais recalculados de
  membros preservados, inclusive quando o original já desapareceu ou há parcial.
- Identidades aplicadas no ativo são espelhadas antes do ack, atomicamente.
  Rollback conserva ambos os lados; duplicatas coalescem. Candidata acompanha
  mudanças e commits tardios, sem publicar suas leituras para o usuário.
- Um lock/token/transação e orçamento compartilhado; atendimento rotativo da
  preparação/candidata evita fome por backlog ou publicação ativa cara. Falha
  privada, inclusive no preparo, volta ao savepoint e recebe recuo sem descartar o commit ativo.
  Manutenção congela as duas lanes. Nenhum segundo worker ou ação cloud.
- A primeira rodada de preparo passou em **18/34,53s**; integração inicial do
  agendamento/contexto passou em **35/57,48s**. A rodada seguinte identificou
  fixture mínima sem `runtime_settings`, corrigida e repetida. Não contar aquela
  rodada com falhas como verde. Commit tardio/barreira/lote unitário corrigidos:
  **5/8,57s**. Rodada corrigida de contratos: **113/144,24s**, nenhum ignorado.
  Isolamento final adicional do preparo: **35/68,89s**, erros SQL reais em
  savepoints PostgreSQL **2/5,69s**; modelos/painéis/inventário/fila
  **170/310,47s**. Quatro avisos FastAPI preexistentes. Grupos/revisões
  sucessivos e sobrepostos, não somar como regressão integral.
- Ainda pendentes cancelamento/limpeza em lotes dos namespaces, preservação das
  flags administrativas e validação completa/promoção atômica monotônica. Não
  há CLI/API de start/cutover e F1 não está fechado. Consumidores restantes,
  F2–F5 e aceite operacional permanecem no escopo integral; automação não iniciou.

### Continuação F1 — cancelamento/GC e flags lógicas (schema 37)

- Intenção de cancelar usa execução exata, para não atingir uma candidata mais
  nova. Espelhamento para, origem/ativo continuam. Limpeza por lista explícita de
  tabelas e PK composta, checkpoint/exclusão atômicos; volta ao mesmo ponto após
  falha. Nenhum DELETE de objetos/fila/histórico protegido ou cascade.
- Alvo ativo, alias canônico indevido e controle privado de outra geração são
  rejeitados. Ao coletar um namespace canônico aposentado, preserva inbox,
  barreiras e flags; teste sintético prova consumo posterior do commit preservado.
  Esse ensaio de GC não é prova de um cutover real ainda inexistente.
- GC compartilha orçamento/token/lock, recuo e pausa de manutenção. Reutiliza
  slot só depois de terminar; mantém vinte resultados pequenos. Não executa
  carga/limpeza por GET nem no startup. Erro privado não descarta commit ativo.
- Checkpoint inclui hash versionado da lista/ordem e da proteção de tabelas.
  Upgrade que alterar o contrato deve migrar o cursor explicitamente; contrato
  desconhecido recusa exclusões e preserva o ponto de retomada.
- Promoção/reversão fica no namespace lógico estável. Migração normaliza uma
  vez flags físicos legados; reinstall/GET não normalizam nem desfazem `False`
  explícito. Comandos de execução e autenticação continuam autoritativos.
- Evidência inicial de limpeza **21/67,81s**; contratos com preparo/migração
  **80/149,76s**; limpeza/flags/migração **52/79,96s**. Seek real PostgreSQL em
  10 mil células + erro SQL/savepoint **2/4,72s**, nenhum ignorado, quatro avisos
  FastAPI existentes. Grupos sobrepostos. Corrigidas expectativas de teste para
  OFFSET 0 do SQLite e escopo da reversão; rodadas com falha não contam como verdes.
- Integração ampliada passou em **317/495,19s**, nenhum ignorado, PostgreSQL
  habilitado; anterior ao fence adicional do GC coberto pelo grupo de 54 abaixo.
  Não é uma regressão congelada completa nem aceite F5. Ainda implementar validação completa,
  promoção atômica e resync antes de expor start/cutover. F1 e plano inteiro
  continuam abertos; consumidores restantes/F2–F5 e automação posterior mantidos.
- Contratos finais com o fence de versão do GC: **54/99,93s**, nenhum ignorado,
  PostgreSQL habilitado, quatro avisos preexistentes; grupo sobreposto. Regressão
  congelada **anterior**, `c6b0c36`/schema 36: **1230/1042,53s**, nenhum
  ignorado, PostgreSQL/Chromium/100 mil habilitados. Não atribuir ao schema 37.

### Continuação F1 — provas retomáveis de comparação (schema 38)

- Fila por execução/escopo inclui união paginada dos snapshots e flags ativos
  sem snapshot. Banco ordena a união das páginas limitadas, sem depender da
  collation de Python nem usar OFFSET crescente. Mutação confirmada de snapshot
  invalida a prova atomicamente, inclusive a identidade anterior em reassociação;
  flags canônicos reiniciam a enumeração. Outro namespace/rollback não interfere.
- Compara builders no mesmo instante, mantendo inteiros/bytes exatos; normaliza
  somente UUID interno de inventário e zeros esparsos conhecidos. Identidades,
  timestamps de domínio, status, contagens e campos obrigatórios permanecem no
  contrato. Política versionada e contador de mutação impedem aceitar prova
  antiga. Erro/divergência recebem recuo, não promoção.
- Não declara READY com entrada/geração/pertencimento/fato pendente, painel em
  recuo futuro, relógio vencido ou histórico incompleto. Comparação e publicação
  privada usam savepoint; uma falha SQL não aborta trabalho ativo anterior.
  Mantém orçamento/token/lock, suspensão/manutenção e ausência de SSE privado.
- Somente escritores derivados usam READ COMMITTED no PostgreSQL para não
  perder metadados novos após o advisory lock; Engine/produtores não mudam.
  Teste revelou BEGIN diferido no pysqlite: adaptador agora abre a transação
  externa antes de savepoints, e a repetição prova rollback da publicação/prova.
- Contrato de GC v2 acrescenta limpeza limitada das provas antes da remoção do
  controle privado, preservando só resultado pequeno e até vinte históricos.
  Cursores v1 conhecidos migram explicitamente; posições/contratos desconhecidos
  e históricos DONE não são reinterpretados. Migração sem varredura/carga.
- Evidência focada: comparação/falhas/retomada/seek de duas páginas em 20 mil
  snapshots **36/62,16s**; upgrade/GC **16/17,01s**, PostgreSQL habilitado,
  nenhum ignorado, quatro avisos preexistentes. Rodadas falhas intermediárias
  excluídas. Integração final ampliada registrada quando terminar.
- A comparação executiva não usa snapshots antigos de source como referência,
  para poder reconstruir mesmo com esse cache danificado. Repetição final com
  esse caso e barreira sem DML/inventário bruto: **37/80,69s**, nenhum ignorado,
  PostgreSQL habilitado e quatro avisos existentes; sobrepõe os 36 anteriores.
- Upgrade v37→v38 isolado **1/3,17s**: preserva snapshots/cursor conhecido,
  mantém captura OFF e metadados de validação vazios, sem reconstrução implícita.
  Integração ampliada **260/546,42s**, nenhum ignorado, PostgreSQL/100 mil
  habilitados, quatro avisos existentes; anterior à independência executiva
  final, coberta pelos 37 acima. Não somar grupos sobrepostos. Revisão
  `e278fd7` publicada em main, com regressão completa congelada iniciada
  separadamente e ainda sem resultado final registrado aqui.
- Regressão congelada da revisão anterior `112dcd5`/schema 37:
  **1266/1121,58s**, nenhum ignorado, PostgreSQL/Chromium/100 mil habilitados;
  não atribuir esse resultado ao schema 38.
- Ainda implementar troca atômica/revisão monotônica/resync/retirada segura e
  comandos explícitos antes de disponibilizar reconstrução online. F1–F5
  permanecem abertos, com consumidores restantes, custos/séries/artefatos e
  aceite operacional. Automação cron/PAR não começou. Nenhuma VM/cloud acessada.

### Continuação F1 — troca atômica, comandos e diagnósticos (schema 38)

- Comandos CLI confirmados preservam o coorte: iniciar reconstrução integral,
  consultar status, cancelar candidata pela execução exata ou promover após
  prova completa. Não escolhem namespaces nem promovem flags de leitores.
  Solicitação/cancelamento/promoção participam da barreira de manutenção.
- Promoção sob advisory lock revalida schema, identidades, provas, metadados dos
  snapshots, heartbeat recente, ausência de erro corrente e filas/fatos/relógios.
  Histórico de erro recuperado é retido, sem bloqueio indevido. Ponteiro,
  revisão monotônica, retirada do slot privado e aposentadoria são atômicos.
- Inbox/flags canônicos permanecem. Commit durante a troca e produtor RR antigo
  após GC não perdem wakeups; leitor RR preserva sua visão. Inventário completo
  congelado e máximo de cópia sobrevivem mesmo sem objetos brutos remanescentes.
  Tarefas, leases, drenagens/pausas e restores AWS não são alterados/reiniciados.
- Graça padrão 300s, ajustável 60–86400s, seguida do mesmo GC limitado. Repetição
  não troca duas vezes nem reinicia a graça. Após promover, não se cancela nem
  retorna a um namespace obsoleto: flags explícitos ou reconstrução futura.
  Importação limitada do histórico físico novo expõe STALE até acabar, sem
  zeros inventados nem varredura de objetos.
- RESYNC público somente após commit; rollback/repetição e leitor só ADMIN de
  segurança são silenciosos. Diagnóstico ADMIN/CLI limitado a vinte amostras
  por estado, sem COUNT ou trabalho disparado pelo GET. Runbook técnico inclui
  fluxo e alternativas, ainda sem autorização de executar na VM.
- Reparo de cache não ignora revisão inválida só porque o conteúdo é idêntico;
  também substitui JSON antigo inválido de painéis temporais. Cursores de GC
  v38 usam constantes históricas V1/V2, imunes a extensão futura da allowlist.
- Rodadas focadas: **27/104,57s**, **41/125,79s**, **34/76,19s** e
  **4/10,37s**, grupos sobrepostos, nenhum ignorado, PostgreSQL habilitado,
  quatro avisos existentes. A primeira integração encontrou expectativa antiga
  que proibia também DELETE do token de manutenção: ajustada para permitir só
  esse DELETE e continuar proibindo exclusão de domínio/projeção no cancelamento.
  Rodada falha não é evidência verde. Integração final: **276/426,97s**, nenhum
  ignorado, PostgreSQL habilitado e quatro avisos existentes; inclui comandos,
  captura/validação/limpeza, reparos, flags, leitores e migrações.
- Revisão congelada anterior `e278fd7`: **1320/1260,36s**, nenhum ignorado,
  PostgreSQL/Chromium/100 mil habilitados, quatro avisos existentes. Não cobre
  esta etapa de cutover posterior. F1–F5 e automação sequencial permanecem abertos.
- Regressão congelada de cutover/CLI `6bc1a4d`: **1386/1426,61s**, nenhum
  ignorado, PostgreSQL/Chromium/100 mil habilitados, quatro avisos existentes.
  Não cobre a extração posterior do núcleo de quantidades/custos.

### Próximas frentes locais, sem alteração de política financeira

- Migrar custos sem substituir o cálculo por simples bytes/contagem: o código
  atual inclui operações multipart por tamanho/part size e permanência restaurada
  ponderada por bytes/timestamps. Preservar esses termos e os campos públicos.
- Versionar insumos; mudança de preço pode republicar quantidades prontas,
  enquanto mudança de parâmetro que altera quantidades precisa de reconstrução
  limitada. Manter último resultado identificado como antigo durante a preparação.
- Avaliar deltas/células de custo calculados dos payloads já aplicados do ledger,
  com cursor serializado pelo mesmo escritor, para evitar um segundo cache por
  objeto. Campos históricos ainda ausentes (expiração e precisão temporal de
  custo) exigem upgrade/backfill limitado e barreiras, nunca query pelo GET.
- Relatórios/feed/cursores, séries, previews, artefatos assíncronos e retenção
  continuam no escopo. Não mudar admissão de waves nem iniciar automação cron/PAR.

### Continuação F4 — núcleo compartilhado de quantidades de custo

- Extraído núcleo puro e aditivo, sem preço/SQL/cloud/admissão. O estimador
  existente passa a usar as mesmas quantidades que alimentarão a projeção.
  Bytes, contagens, divisões multipart e momentos byte×microssegundo usam inteiros;
  conversão para GiB-mês acontece só ao montar o resultado. Datas UTC/epoch zero
  e microssegundos são preservados.
- Mantida precedência legada do custo observado: transferência, senão expiração
  conhecida (mesmo futura), senão referência comum. Não mudar retenção ou política
  financeira incidentalmente. Intervalos negativos fechados são limitados por
  objeto; abertos usam coeficientes e um limite de início ativo verificado.
  Recuo do relógio sem reconciliação é recusado, não tratado por clamp agregado.
- Primeira rodada **21/5,14s**, nenhum ignorado, quatro avisos existentes:
  comparação independente das fórmulas anteriores, seis configurações multipart,
  dados aleatórios, fronteiras, bytes >2^53, UTC/epoch, clock e saída completa com
  preços configurados. Integração ampliada **344/71,26s**, nenhum ignorado,
  PostgreSQL habilitado e quatro avisos existentes; anterior à extensão dos
  hints temporais exatos. Depois dos hints: **375/72,16s**; captura/histórico/
  inventário/preços PostgreSQL **56/98,37s**; contratos finais de coeficientes
  **20/5,04s**, nenhum ignorado, quatro avisos existentes. Grupos sucessivos e
  sobrepostos: não somar nem chamar de regressão completa congelada.
- Somente datas legadas de objeto restaurado sem pedido recebem hint adicional
  de precisão. Datas ISO normais são reutilizadas; conteúdo malformado/coluna
  ausente não inventa evidência. O consumidor de custo exige upgrade limitado
  quando faltar precisão, sem substituir por epoch truncado ou horário atual.
  Fatos operacionais `fact_restored_at`/`fact_expires_at` mantêm a regra anterior.
- **Ainda não migra GETs de custo para snapshots.** Produtor durável, versão de
  parâmetros, clocks, publicação e leitores permanecem nesta frente antes de
  considerá-la entregue. Não confundir extração do núcleo com prontidão da VM.

Hipótese técnica para a próxima etapa, ainda a implementar/testar:

- Células de quantidades por geração/configuração, sem um segundo cache completo
  por objeto. Ler o ledger já aplicado em páginas e combinar seu cursor com os
  deltas do mesmo escritor serializado: abaixo do cursor compensa; acima dele
  o bootstrap lerá o valor mais novo. Não é MAX(id) dos produtores concorrentes.
- Part size novo exige geração candidata de quantidades e mantém a anterior
  identificada como antiga até terminar; preço novo só republica quantidades.
  Clocks indexados são necessários apenas para restaurações abertas sem fim
  conhecido, incluindo ativação futura e reversão após recuo do relógio.
- Reutilizar timestamps ISO completos já presentes nos fatos do ledger. Casos
  legados sem pedido de restore têm timestamps filtrados ou apenas em segundos:
  completar somente a evidência necessária por PK, em lotes, sem combinar estado
  bruto novo com contribuição antiga. Divergência pede replay e não atravessa o
  cursor; jamais corrigir isso por consulta no GET. Preservar semântica de todos
  os campos de custo e não alterar a política de admissão de waves.

### Continuação F4 — produtor versionado de quantidades, schema 39

- Implementadas quatro tabelas derivadas vazias no upgrade; cursor no ledger
  aplicado, compensação antes/atrás da fronteira, part size/versionamento,
  relógios esparsos reversíveis, invalidação e reconstrução com recuo e GC
  independente. Sem varrer inventário original, duplicar todo objeto, mudar
  custos/retenção/admissão ou adicionar processo por navegador.
- Reaproveita replay normal quando falta precisão histórica; não passa pelo
  buraco nem mistura versões de evidência. Snapshot parcial de baseline não
  pode ser lido como quantidade completa. Configuração inválida não transforma
  custo desconhecido em zero e não provoca tentativa cara contínua.
- Mesma barreira de manutenção, transação e orçamento compartilhado. Reserva
  periódica para lote 1 impede starvation sob entradas contínuas; falha SQL
  auxiliar real é isolada por savepoint, Root preserva sua própria aplicação.
- Allowlist de GC V3 e tradução explícita de cursores V2 conhecidos; tabelas
  de domínio, inbox canônica e evidência histórica permanecem protegidas.
  Diagnóstico é somente leitura e limitado; publicação dos GETs de custo e
  versionamento de preços continuam pendentes, não alegar F4 entregue.
- Regressão congelada do núcleo anterior `77bd1bc`: **1406/1375,97s**, nenhum
  ignorado, PostgreSQL/Chromium/100 mil habilitados, quatro avisos existentes.
  Essa suíte não cobre as alterações posteriores do produtor/schema 39.
- Produtor/GC/migrações: **113/171,26s**, nenhum ignorado. Índices/upgrade
  final: **3/7,70s**; reforço do prefixo booleano do índice: **1/4,62s**;
  reconstrução/cutover com custos habilitados: **2/8,87s**. PostgreSQL habilitado,
  quatro avisos existentes, grupos sobrepostos: não somar. EXPLAIN com 10 mil
  linhas e 100 sources verifica seek, sem sort/seqscan, inclusive clocks sem
  vencimento e busca do início ativo mais recente. Testes intermediários falhos
  levaram à correção da reserva de orçamento e configuração inválida; não são
  registrados como verdes. Regressão congelada integral desta revisão é uma
  prova posterior; nenhuma mudança na VM ou chamada cloud real foi executada.

### Continuação F4 — adaptador financeiro e próximo fechamento de custos

- Construtor existente de custo monetário de wave passa a consumir as células
  persistidas, sem listar objetos/contar inventário nesse contexto. Source usa
  a célula de quantidades sem wave; projeto reutiliza o mesmo cálculo por wave.
  Comparação integral preserva campos, arredondamentos e regras financeiras.
- Contexto privado fixa instante, preços e configuração durante a publicação;
  a próxima construção relê os metadados pequenos. Ausência/incompatibilidade
  não faz fallback bruto. Proteção adicional recusa a mistura de quantidades
  e configuração após commit concorrente de part size em READ COMMITTED.
- Integração **105/264,97s**, nenhum ignorado, PostgreSQL habilitado e quatro
  avisos existentes; a regressão congelada anterior `a4e5d9b` continua sendo
  evidência separada, não inclui o adaptador. Não iniciar segundo plano.
- Próximo fechamento local de custos: captura/versionamento de insumos de preço
  com whitelist e assinaturas dos campos financeiros (não serializar settings
  com PAR/segredos); invalidação durável e coalescida por escopo; publicação
  limitada e clocks indexados somente quando o valor observado varia com o tempo.
  Reaproveitar o consolidador/job de painel, sem cálculo por GET ou consumidor
  concorrente. Não transformar um timer futuro em bloqueio permanente de cutover.
- Famílias de wave/source/projeto deverão manter o último resultado identificado
  como antigo durante reconstrução/falha, validar à mesma referência temporal,
  emitir SSE só depois do commit e só se promovidas. Pais devem respeitar o
  orçamento/paginação dos metadados, sem recolocar varreduras de objetos ou
  substituir o contrato rico por totais simplificados. GETs de custo continuam
  legados até essa publicação/leitura estar concluída e validada explicitamente.
- Reforço PostgreSQL de commit concorrente de configuração: **1/17,54s**,
  nenhum ignorado, quatro avisos existentes. JavaScript validado em vinte
  scripts/ativos. Não altera schema 39, configuração da VM ou leitor público.

### Continuação F4 — captura e versões financeiras, schema 40

- Acrescentadas tarifas contratuais e cache público regional à captura durável
  existente, sem outro produtor/outbox/worker. Upgrade instala somente dois
  checkpoints/triggers de metadados, mantendo baseline completo e snapshots.
- Assinaturas por whitelist de preço, conexão, source, wave e parâmetros;
  Root retém digest/versão/propriedade, não settings/PARs/credenciais nem texto
  de preço duplicado. Versão composta dos insumos está disponível ao construtor,
  com normalização UTC/booleanos e distinção entre ausência e dado completo.
- CASE/length limita cache público inesperado antes do fetch; erro/truncamento
  não vira null conhecido e não derruba quantidades saudáveis. Teste verifica
  paridade da lista de rates com o contrato público, rollback da captura e hashes
  iguais entre ledger e construtor. Leitura fora da cobertura do piloto é recusada.
- Invalidação financeira coalescida não deve fazer fanout síncrono por source
  ou reconstruir inventário/fila/segurança. Quantidades permanecem prontas após
  preço mudar. Publicação de snapshots financeiros, timers e leitores HTTP
  continuam sendo a próxima entrega; esta captura não fecha a migração de custos.
- Regressão congelada `a4e5d9b`: **1455/1560,25s**, nenhum ignorado,
  PostgreSQL/Chromium/100 mil habilitados, quatro avisos existentes. Não cobre
  o adaptador posterior de `703be4e` nem o schema 40.
- Integração inicial **51/178,57s**, final de insumos/cobertura/upgrade/roteamento
  **74/247,92s**, reforço de upgrade/não fanout **3/21,30s**, nenhum ignorado,
  PostgreSQL habilitado, quatro avisos existentes. Grupos sucessivos e sobrepostos,
  não somar. Otimização final sem consulta de sources é revalidada separadamente.
  Nenhuma intervenção na VM ou operação cloud real foi feita.
- Reforço de roteamento sem consultar sources, quantidades e cutover:
  **95/273,48s**. Enriquecimento legado reabre somente checkpoints financeiros
  de metadados e usa replay limitado por PK, sem reenumerar objetos:
  **23/24,86s**. JSON inválido/profundamente aninhado: **8/2,95s**. Nenhum
  ignorado, quatro avisos existentes; grupos sucessivos/sobrepostos. A suíte
  integral congelada combinada desta etapa será uma evidência posterior.
- Barreira antes da publicação financeira: compara por PK as assinaturas da
  versão utilizada com o ledger aplicado, exige captura/replay de metadados
  completos e recusa metadata pendente/antiga/corrompida. Não exige inbox de
  objetos vazia: o pipeline pode continuar copiando. Não há escrita, cálculo
  de inventário ou fallback nesse teste de prontidão.
- Contratos da barreira: **37/254,23s**; EXPLAIN com 10 mil itens de objetos
  na inbox: **1/13,51s**, sem seqscan/sort/aggregate ou linhas removidas por
  filtro. Nenhum ignorado, PostgreSQL habilitado, quatro avisos existentes.
  Grupos sobrepostos/separados, não somar. Não declara pronto o consumidor HTTP
  de custo nem o plano inteiro; a publicação persistida continua próxima ação.

### Continuação F4 — custo de wave publicado, schema 41

- DTO `wave-cost` opt-in usa o mesmo estimador financeiro sobre quantidades
  persistidas; hash dos insumos, geração/revisão/política e part size acompanham
  a publicação atomicamente. GET promovido lê snapshot/metadados indexados;
  não consulta inventário, fila ou tarifas, não cria trabalho nem faz fallback.
  Ausência/contrato inválido é 503; mudanças/erros preservam a versão anterior
  com sinalização STALE. Desabilitação e 404 mantêm a semântica anterior.
- Invalidação financeira tem cursor de waves por PK e versões coalescidas,
  sem reiniciar a caminhada com pedidos concorrentes nem fanout síncrono por
  todo o inventário. Contexto de contagem da source também invalida waves irmãs.
  Um objeto que muda de wave pode invalidar dois IDs, em páginas de até 1000.
- Timer esparso de 15s só para retenção observada aberta; publicação marca
  refresh pendente, inclusive após recuo do relógio, sem loop de reenfileiramento.
  FIFO lógico/retries limitados evitam inanição sob lote 1/relógio congelado.
  Mesmo escritor, admissão e orçamento; não muda política operacional do pipeline.
- Migração aditiva: tabelas vazias de broadcast/proveniência, coluna nullable
  e índices na fila de painéis, sem backfill de custos no startup. GC V4 traduz
  somente checkpoints V3 conhecidos e protege contratos históricos; reconstrução,
  comparação no mesmo instante, cutover e retirada da antiga geração incluem custos.
- Modal conserva os campos anteriores e a versão aberta, oferece atualização
  manual em aviso inline único, mantém dados em falha e cancela/ignora respostas
  obsoletas/fechadas. SSE só após commit identifica a wave; aviso não dispara HTTP
  nem recarga de catálogos. Atualização da idade é local, sem polling de custo.
- Evidências sucessivas/sobrepostas, não somar: **125/401,79s** leitores iniciais,
  limpeza/migrações; **7/256,75s** reconstrução/cutover/clocks/backoff/índices;
  **2/6,12s** upgrade real SQLite/PostgreSQL; **4/49,71s** fanout/retirada;
  **2/40,65s** dez leitores somente-leitura e SSE; **1/21,89s** índices com 10 mil
  registros sem forçar planner; **232/18,55s** Chromium/contratos de UI.
  Nenhum ignorado; quatro avisos FastAPI existentes nos grupos de backend.
  Fechamento financeiro/migrações: **66/590,28s**; consumidores centrais e
  protocolos de geração: **150/266,04s**; painéis/custo opcional/configuração
  inválida e recuperação: **49/134,20s**. Contexto de source/fanout/reconstrução:
  **8/240,74s**. Mesmas ressalvas; regressão integral congelada da revisão
  publicada ainda precisa ser registrada. Erro de parâmetro financeiro não
  bloqueia ack operacional e correção respeita o backoff do produtor existente.
- Suíte integral da revisão anterior `0a11e1d`: **1496/1888,11s**, nenhum
  ignorado, PostgreSQL/Chromium/100 mil habilitados, quatro avisos existentes.
  Não cobre barreira posterior de `b290854` nem schema 41. Sem operação na VM/cloud.
- **Próxima frente:** publicação limitada dos custos agregados de source/projeto,
  seguida dos relatórios/previews/séries, históricos e artefatos ainda pendentes
  na matriz. Não declarar a console inteira migrada nem iniciar automação CSV/PAR.

### Continuação F4 — contratos incrementais dos custos pais (em preparação)

- Núcleo puro `cost_aggregates` transforma o DTO financeiro existente de cada
  wave em contribuição de forma fixa e compensável. Não estima tarifas nem
  guarda referência textual/preço bruto, provider payload, objeto ou settings.
  Usa as casas decimais públicas já definidas (6 para dinheiro, 9 para GiB-mês
  observado), em inteiros, para que remover/substituir uma parcela não perca
  valores pequenos após somas grandes. Contagens continuam inteiras exatas.
- Preservar diferenças do contrato legado: source sem waves tem totais
  desconhecidos e não está completa; projeto vazio tem soma zero e está completo.
  Tarifa ausente, incompletude e objetos sem wave são condições distintas.
  Também não fazer conversão implícita de moedas: o rótulo continua o da primeira
  wave por ID, como no contrato atual. Não apresentar agregação multi-moeda como
  uma nova conversão financeira; eventual correção dessa regra é outra decisão.
- Identidade de política inclui namespace/escopo, época dos metadados financeiros,
  geração/política de quantidades e part size. **Não inclui** contador crescente
  de progresso de objetos: reiniciar uma construção a cada cópia impediria que
  sources grandes terminassem de publicar durante o pipeline contínuo.
- Esta unidade é preparação testável, não o leitor HTTP de source/projeto.
  Estes ainda usam o caminho anterior; nenhuma flag nova é promovida, migração,
  processo cloud ou agendamento de exportação é iniciado pelo núcleo.
- Evidência local: **39/46,68s**, nenhum ignorado, quatro avisos existentes,
  PostgreSQL habilitado. Comparação independente com os contratos legados de
  source/projeto com/sem tarifas; vazio/null/moedas, precisão/compensação e hash
  de base. Não prova a futura publicação HTTP. Regressão congelada de `d53a5ee`
  segue em execução, sem incluir esse núcleo posterior.

#### Próxima unidade técnica — publicação paginada sem exigir pipeline quieto

1. Reutilizar o único escritor/orçamento/manutenção para construir documentos de
   source/projeto por cursor de metadados de waves, sem reler objetos/fila.
   Referência temporal fica fixa na construção; época financeira e geração de
   quantidades mudadas invalidam somente a candidata, não a versão publicada.
2. Usar um frame por documento em construção, selecionado de fila justa de
   sources/projetos afetados, sem reprecificar globalmente a cada cópia. Mudanças
   posteriores ao ponto de corte pedem a próxima versão; coeficientes e
   pertencimento anteriores precisam ser preservados antes de suas mutações.
   Não somar estado vivo posterior usando uma referência antiga. Não reiniciar
   por progresso, exigir inbox de objetos vazia ou pausar transferências.
   Objetos sem wave também invalidam o contexto da source.
3. Separar cabeçalho/totais e linhas persistidas de detalhes. A versão concluída
   é imutável; trocar seu ponteiro somente após EOF, insumos coerentes e barreiras.
   Manter formato público completo de `wave_estimates`, sem retirar campos,
   truncar silenciosamente ou reconstruir listas de domínio em cada GET.
4. Comparação/promoção, recuperação, namespace privado, cutover, TTL/GC limitado
   e diagnóstico devem tratar essas gerações/partes como um documento coerente.
   Não confundir fonte em andamento com ausência de dados. Projeto precisa
   respeitar alterações de pertencimento de source, além das tarifas.
5. Integrar o custo publicado à variante `include_costs=true`, preservar o resumo
   sem custos, e completar versão/STALE/503/SSE no modal. Só então marcar esses
   leitores migrados. A prova integral/aceite da ferramenta continua posterior.

### Continuação F4 — staging privado de documentos financeiros pais

- Gerações/partes e correções duráveis em `console_cost_parent_builds`, sem
  registro no startup/migração de produção, coordenador ou leitor HTTP ainda.
  Escritor admitido fornece parcelas precificadas por wave e base financeira
  verificada. Cursor, totais, partes e ack de correções commitam/revertem juntos.
- Alterações atrás do cursor coalescem; acima serão vistas na próxima página,
  salvo depois do EOF: nessa janela qualquer ID novo também vira correção.
  EOF vazio cobra uma unidade. Candidata selada fica imutável; preparar outra
  não muda os dados anteriores. `SEALED` não significa publicada/visível.
- Escrita recusa namespace/base obsoletos, suspensão e baseline incompleto;
  páginas de partes seladas são somente leitura, com cursor de PK, sem custo
  recalculado. Corrupção não vira um total plausível nem aciona fallback.
- Evidência local: grupo combinado **95/104,73s** e final de staging/índices
  **57/72,43s**, nenhum ignorado, quatro avisos existentes. PostgreSQL/SQLite,
  rollback/EOF/reparentamento, isolamento privado e leitura somente-leitura;
  10 mil partes com seek natural de PK sem sort/seqscan/agregação/descarte amplo.
  Grupos sobrepostos, não somar nem apresentar como leitor pai implementado.
- Próximo: ligar a primitiva ao supervisor/driver do único consolidador e à
  captura de mudanças, com savepoints/backoff e epoch de preço/pertencimento.
  Expansão/incompletude do baseline deve invalidar a candidata: não ignorar
  deltas silenciosamente enquanto ela não pode ser alterada. Deadline permite
  avançar só o prefixo realmente processado da página selecionada, sem pular
  waves que ainda faltam precificar. Arquitetura do cabeçalho/partes e leitor
  coerente (inclusive cutover/GC), publicação, retenção/GC, migração e promoção
  continuam pendentes antes de disponibilizar source/projeto pela nova família.

#### Gate técnico antes de ligar o driver de custos pais

- Atualização schema 42: o congelamento copy-on-write dos coeficientes e de seu
  bound de clock foi implementado com hooks anteriores às mutações. O restante
  deste gate continua exigindo metadados/tarifas coerentes, driver e leitores;
  não considerar a família pai entregue apenas por esses hooks.
- Não usar ingenuamente `View.cost_quantities` vivo com uma referência antiga:
  o produtor reconcilia classes dos clocks no instante atual. Uma restauração
  iniciada depois do começo de uma construção longa fica ativa no modelo vivo,
  mas ainda era futura naquela referência; `CostClockPending` pode então impedir
  a conclusão indefinidamente. Esse ponto foi identificado na leitura de
  `cost_quantities.observed_byte_us` e `console_cost_units.quantities`; ainda é
  uma restrição de implementação, não uma solução de runtime já testada.
- O documento precisa de quantidades/metadados coerentes no mesmo ponto de
  corte, sem revarrer objetos. Avaliar congelamento copy-on-write dos pequenos
  insumos por wave (antes da primeira mutação do escopo), com parâmetros/preços
  verificados e partes imutáveis, ou mecanismo equivalente que prove a mesma
  propriedade. Nunca contornar o guard dos clocks passando um bound fictício.
- Testes obrigatórios do driver: início de restore depois da referência,
  transferência/expiração e novas waves durante a construção; recuo do relógio,
  mudança de preço/parâmetro/pertencimento, falha e retomada; nenhuma repetição
  de bootstrap por progresso normal nem dependência de a fila de objetos parar.
- Leitor e validação também precisam desse ponto de corte: cabeçalho/partes
  não podem misturar gerações durante cutover/GC. Promoção continua exigindo
  comparação explícita; mera ausência de divergência em um teste pequeno não
  substitui essa prova temporal e concorrente.

### Regressão integral e compatibilidade dos defaults financeiros

- Execução congelada `d53a5ee` terminou com **1 falha /1477 aprovações,
  2809,17s**, interrompida no primeiro erro. Não é evidência verde: o consumidor
  legado de grupos lógicos de waves calculava custos sem `RuntimeSettings`
  salvo, usando os defaults anteriores; o leitor novo estava recusando esse caso.
- Correção mantém quatro defaults financeiros iguais aos do modelo, em objeto
  transitório sem id/timestamp inventados. Não reinstala INSERT/commit no GET.
  A API pública de custo permanece 409/desabilitada sem configuração; grupos
  lógicos mantêm o comportamento anterior. PostgreSQL READ ONLY cobre o caso.
- Revalidação completa de contratos operacionais, preços/defaults e componentes
  de custos pais: **417/147,96s**, nenhum ignorado, quatro avisos existentes.
  Regressão integral congelada da revisão corrigida ainda precisa ser executada;
  publicação do código não equivale à ferramenta toda pronta nem ao aceite da VM.

### Continuação F4 — estimador financeiro único sobre insumos explícitos

- Fórmula monetária extraída para `cost_estimator`, sem SQL, ORM, provedor ou
  relógio. O adaptador existente continua escolhendo as quantidades e tarifas;
  os futuros documentos pais poderão fornecer insumos congelados à mesma
  fórmula. Não criar um segundo estimador para o caminho assíncrono.
- Componentes, ordem, quantidades, tarifas ausentes, overrides, conversões
  GB/GiB, arredondamentos e campos públicos são preservados. O whitelist de
  tarifas passa a ser compartilhado também pela assinatura financeira.
  Configuração explícita incompleta é recusada; defaults continuam sendo
  responsabilidade do adaptador. O resultado não compartilha referências
  mutáveis com os insumos congelados fornecidos pelo chamador.
- Oráculo de teste independente conserva a fórmula anterior de `56d6076`,
  inclusive conversões de unidades, sem importar o estimador novo. Comparação
  integral de DTO, matriz de cenários e 160 vetores aleatórios grandes:
  **80/0,30s**, nenhum ignorado. Não confundir a quantidade de testes com a
  quantidade de vetores verificados dentro deles.
- Integração de contratos operacionais, adaptador financeiro, staging e
  defaults/tarifas: **510/261,89s**. Captura/assinaturas financeiras:
  **38/261,38s**. Nenhum ignorado, quatro avisos preexistentes por grupo;
  PostgreSQL habilitado. Os 80 testes puros estão incluídos no grupo de 510.
  Publicação/modal Chromium: **49/673,11s**, nenhum ignorado, quatro avisos
  existentes. Cobre leitor promovido somente-leitura, invalidação, backoff,
  orçamento mínimo, clocks, rollback/cutover/GC e comportamento do modal.
  Regressão integral congelada de `56d6076` terminou posteriormente com
  **1675/3010,72s**, sem ignorados; não inclui esta extração posterior.
  Grupos focados não substituem a regressão integral
  final nem a aceitação operacional.
- Sem mudança de schema/ativação de leitores pais. O gate temporal descrito
  acima permanece aberto: a extração da fórmula não resolve, por si só, o
  congelamento consistente das quantidades durante um restore concorrente.

### Continuação F4 — congelamento de insumos de quantidade, schema 42

- `console_cost_frames`: um frame em captura por namespace, referência fixa,
  geração/política de quantidades e hash da base. Sem dados por objeto, settings,
  PAR ou credenciais. O escritor congela somente os pequenos vetores de
  wave/source e o bound real de clock antes de alterá-los; vazio anterior tem
  sentinela durável, não fallback para a nova célula.
- Hooks antes do sync de objetos e avanço de clocks, inclusive ativação futura
  e recuo do relógio. Falha de cópia reverte suas escritas e aborta apenas o
  frame privado; quantidade saudável e ack de domínio permanecem válidos.
  Troca/retirada da geração invalida frames em captura, preservando os selados.
- Leitura por PK, somente dos insumos já congelados, funciona READ ONLY e recusa
  pacote/bound corrompido ou escopo não congelado. `SEALED` não é prova de
  completude/publicação de relatório e não ativa rotas HTTP ou rollout.
- Schema/manifesto 42 registram seis tabelas vazias de frames/staging e política
  de limpeza V5. Cursores V4 conhecidos são traduzidos sem redefinir seu hash;
  DONE/desconhecidos/corrompidos não são reinterpretados. Nenhuma enumeração de
  inventário, preenchimento, frame ou operação cloud começa na migração.
- O teste de não escrever no Root revelou UPDATE antigo sem efeito no guard do
  dono de captura. Instalação já configurada passa a usar somente o seek de PK
  nesse guard; upgrade legado nulo mantém o UPDATE condicional necessário.
- Evidência inicial: **22/40,45s**. Fechamento de frames/limpeza/migrações:
  **160/271,01s**; captura canônica/quantidades/staging:
  **103/141,16s**. Nenhum ignorado, quatro avisos existentes por grupo,
  SQLite/PostgreSQL. O ensaio de 20 mil vetores e 10 mil clocks usa buscas
  naturais de PK/top-one, sem seqscan, sort, aggregate ou linhas descartadas por
  filtro; não força o planner. Inclui READ ONLY, falha depois de gravar cópias,
  isolamento/limpeza de namespace privado e upgrade real SQLite/PostgreSQL.
  As falhas intermediárias de preparação do banco de índices, manifesto
  desatualizado e UPDATE sem efeito foram corrigidas, não contadas como verde.
- A regressão integral congelada de `56d6076` terminou com **1675/3010,72s**,
  nenhum ignorado, quatro avisos existentes, PostgreSQL/Chromium habilitados.
  Não contém as unidades posteriores. Nova regressão congelada de `873c86e`
  terminou com **1808/3145,18s**, nenhum ignorado, quatro avisos existentes,
  PostgreSQL/Chromium habilitados. Ela não inclui schema 43 ou o driver pai
  posterior. Grupos focados não substituem a regressão final, a
  promoção explícita nem o aceite da VM. Nenhuma intervenção na VM nesta rodada.
- Próxima unidade: captura reversível de pertencimento/metadados de wave,
  contexto financeiro verificado, fila justa e driver por source/projeto,
  cabeçalho/partes e leitor RR coerentes, comparação/promoção e retenção por
  documento. Não substituir essa implementação por refresh global periódico.

### Continuação F4 — política/pertencimento reversível de waves, schema 43

- Pacote mínimo de source/tier/dias, versão e assinatura; nenhum nome livre,
  manifesto, job cloud ou configuração sensível copiado. Metadados desconhecidos
  pedem replay; entradas atuais inválidas não viram zeros/defaults nem loop
  infinito de upgrade. Versões booleanas/float/string não são aceitas como 1.
- Cabeçalho captura fronteira de IDs aplicados, mas não confia só nela:
  antes-imagens guardam ausência de ID baixo que confirmou depois do frame.
  Deleção/reparentamento preservam a política e o dono anteriores; apenas
  status/poll não geram cópia nem reinício. Hooks usam o before/after exato do
  lote de ledger, na transação do ack, e isolam falhas auxiliares.
- Cursor de source mescla páginas limitadas de fatos do dono atual e cópias do
  dono anterior. Candidato excluído também consome orçamento e avança. Waves
  visitadas são congeladas explicitamente; leitura selada só por PK/READ ONLY,
  sem inventário, fila, preço ou fallback vivo. Projeto ainda terá cursor próprio
  de source/wave, preservando a regra da moeda da menor wave por ID.
- Schema/manifesto 43: tabela de cópias e duas colunas nullable; checkpoints de
  metadados de waves ativos/privados pedem replay em lotes, sem carga no startup
  ou enumeração de objetos. Quantidades saudáveis não são reconstruídas. Selo
  legado sem política de pertencimento continua desconhecido para waves; seus
  coeficientes de quantidade selados permanecem legíveis e intactos.
- Limpeza V6 acrescenta uma tabela sem redefinir V5. Traduz somente cursores
  conhecidos; histórico DONE, desconhecido ou corrompido permanece protegido.
- Evidência inicial de codec/integração **29/165,51s**. Grupo ampliado com
  quantidades **77/442,08s**, nenhum ignorado, quatro avisos existentes,
  SQLite/PostgreSQL: commits tardios, reparent/delete, assinatura, rollback,
  namespace privado/GC e reprodução integral do DTO financeiro pré-mudança.
  Migrações/limpeza iniciais **151/223,57s**; fechamento de compatibilidade,
  migrações/limpeza/assinaturas e adaptador financeiro **202/745,59s**, nenhum
  ignorado, quatro avisos existentes, PostgreSQL habilitado. Inclui preservar
  progresso de replay concluído numa nova execução do migrador e os coeficientes
  selados do cabeçalho antigo. Números sobrepostos, não somar.
- Ensaio de 20 mil metadados mantém seek de dono em páginas não vazias; EOF
  comprovadamente vazio pode usar PK com zero linhas/descarte e footprint fixo
  de buffers. Sem forçar planner ou admitir seqscan/sort/agregação. Falhas de
  preparação do fixture e assert de índice excessivamente específico foram
  diagnosticadas; só a execução final corrigida é evidência verde.
- Próximo: contexto financeiro/época de política e fila justa por escopo;
  driver e partes/cabeçalho, leitor RR, validação/promoção e retenção. Não
  apresentar essas primitivas como família source/projeto concluída ou pronta
  para atualizar/promover a VM. Nenhum cron/PAR ou operação cloud nesta rodada.

### Continuação F4 — produtor de documentos financeiros por escopo, schema 44

- Contexto mínimo de labels, flags, taxas e provas contra o ledger aplicado.
  Metadados ausentes legítimos usam defaults sem INSERT; valores desconhecidos
  ou divergentes aguardam aplicação. Referência livre, URL/erro de provedor,
  settings completos, PAR e credenciais não são copiados para o documento.
- Índice de fontes/projetos por metadados, replay e sweep retomáveis. Fila por
  escopo coalesce a nova solicitação sem reiniciar o frame em andamento a cada
  cópia. Época de política, backoff e ordem lógica evitam misturar preços e
  preservam o último resultado. Status/heartbeat irrelevante não reprecifica.
- Driver integrado ao orçamento do Root, inclusive limite de uma unidade e
  deadline. Cursor de projeto é source/wave, com moeda da menor wave por ID;
  candidato excluído no novo dono não remove a contribuição já congelada no
  antigo. Cabeçalho/partes/ponteiro trocam juntos, não por listas parciais.
- Demanda interna de quantidades não ativa a opção pública de custos e seu
  cache não atravessa namespaces ativo/privado. O produtor começa desabilitado,
  não é configurado por um GET nem calcula/preenche tabelas durante startup.
- Clock esparso só para custo temporário aberto. Retirada usa grace de 60s,
  checkpoints por tabela e orçamento proporcional à geração de partes/vetores;
  construção e retries continuam com oportunidades de progresso. Falha auxiliar
  preserva a geração saudável de quantidades e o ack do domínio.
- A captura de frames pais é limitada às sources/waves de seu escopo, inclusive
  pelo dono anterior após reparentamento. Mudanças em projetos alheios não
  multiplicam vetores temporários de um relatório pequeno; IDs novos abaixo
  da fronteira conservam sua ausência. Frames standalone continuam globais.
- Leitura interna usa snapshot MVCC somente-leitura e partes paginadas com
  prova, limitando JSON no SELECT. Namespace/cabeçalho/partes permanecem da
  mesma versão mesmo se outro escritor publicar e coletar a antiga. HTTP,
  flags, SSE por publicação, composição com grupos lógicos/métricas e os gates
  de comparação/promoção de custos pais continuam pendentes, sem regressão
  intencional das rotas atuais.
- Schema 44: seis tabelas vazias e prova nullable nas partes privadas antigas,
  sem preencher ou presumir confiáveis as antigas. Limpeza V7 preserva contratos
  anteriores e só traduz posições V6 conhecidas, sem reinterpretar DONE ou
  registros desconhecidos/corrompidos.
- Evidência inicial: **12/180,13s**, ampliada **24/379,91s**; compatibilidade
  inicial **194/490,15s**, fechada **206/481,49s** com SQLite/PostgreSQL.
  Concorrência/índice inicial **11/156,56s**; divisão de orçamento, tráfego
  contínuo, falhas e coleta **10/152,15s**; leitura/provas/MVCC **9/144,64s**.
  Grupo completo de driver/staging: **100/732,14s**, antes dos ajustes finais
  de retenção por escopo; isolamento de captura/reparentamento/tráfego:
  **10/172,54s**, IDs tardios **2/34,00s**, desligar/retomar com exclusões
  pendentes **4/85,39s**. Nenhum ignorado, quatro avisos existentes por grupo.
  Números sobrepostos, não somar; regressão ampliada de frames/driver em curso.
  Falhas de preparação dos testes (nome do campo legado e reconstrução do
  layout antigo no fixture errado) foram corrigidas e não contam como verde.
- Próximo: ativar o consumo financeiro pai sem reconstruir em GET, compor
  métricas/grupos lógicos preservando os campos, validar no mesmo ponto de
  referência/namespace e integrar publicação/comparação/promoção. Seguem no
  escopo séries, relatórios/artefatos e demais leitores da matriz, regressão
  integral atualizada e aceite operacional F5. Nenhuma VM/cloud foi acessada;
  automação CSV/PAR permanece não iniciada.

### Continuação F4 — consumidor financeiro de source e paginação manual

- Adaptador HTTP lê o cabeçalho/partes selados, preservando o contrato financeiro,
  sem estimador, preços, inventário ou gravações na leitura promovida. Ausência,
  corrupção ou versão incompatível retornam indisponibilidade, sem fallback.
  A sessão da rota abre RR somente-leitura antes da primeira consulta; a opção
  visual de custos usa apenas seu booleano, não hidrata settings/PAR completos.
- O modal pede páginas por ID, fixadas pelo UUID do documento. Carregar mais
  acrescenta linhas sem reconstruir tabela/cards; troca de documento recusa
  misturar páginas, mantém o já exibido e oferece atualização explícita. Hover
  pede só o cabeçalho, coalesce solicitações e não reaproveita tooltip de outra
  source. Chamadas explícitas compatíveis sem cursor ainda recebem as partes
  persistidas completas; não são usadas pelo modal nem recalculam valores.
- Publicação de custo pai notifica só depois de trocar o ponteiro, na transação
  do commit; progresso privado não emite essa notificação. O evento da source
  oferece uma única mensagem inline, sem novo GET nem refresh de outros painéis.
- Diagnóstico ADMIN amostrado não lê JSON de relatórios ou inventário. CLI
  `enable-cost-documents`/`disable-cost-documents --confirm` controla somente o
  produtor da coorte já configurada, exige baseline e admissão de manutenção,
  recusa opções de escopo e não promove leitores. Projeto fora da cobertura do
  piloto não recebe um relatório financeiro com zero presumidamente completo.
- Evidência inicial do leitor: **18/237,06s**; diagnóstico/configuração/leitor e
  política ADMIN: **23/320,69s**; navegador: **5/4,71s**, incluindo append real,
  foco/linhas preservados, recusa de outra versão e ausência de toast/SSE-GET.
  Guarda de coorte parcial **1/5,28s**. Fechamento do leitor/HTTP/preços e
  navegador **40/314,95s**; compatibilidade HTTP/wave **51/831,46s**;
  navegador final **6/4,32s** (também recusa total divergente sob o mesmo UUID);
  proteções CLI **15/1,86s**. Nenhum ignorado; quatro avisos existentes nos
  grupos com API. JavaScript dos dois assets e dos 20 scripts inline válido.
  Grupos se sobrepõem, não somar. Fixture HTTP sem região obrigatória foi
  corrigido antes do fechamento, não é falha de produção nem evidência verde.
- A regressão ampliada anterior de frames terminou com **107 aprovados e uma
  falha**, **1394,75s**: carregara o teste antes da correção de FK do fixture de
  IDs tardios. O SQL que falhou era DELETE de wave ainda referenciada; o fixture
  corrigido já passou em **2/34,00s** e está na revisão publicada `9e0fd6a`.
  Não contar essa execução como regressão verde. A regressão integral congelada
  de `9e0fd6a` terminou: **1944 aprovados/4974,82s**, nenhum ignorado e quatro
  avisos FastAPI preexistentes. Inclui o produtor schema 44, mas não o adaptador
  HTTP posterior de `776e90f` nem a comparação financeira schema 45.
- **Não ativado e não promovível pela CLI de painéis nesta etapa.** Flags do
  adaptador foram exercitadas somente em testes locais. Ainda implementar a
  comparação financeira no mesmo ponto, sua integração na substituição de
  namespace, promoção/flags e composição de projeto/grupos lógicos sem retirar
  campos. Não apresentar o leitor testado como conclusão dos custos ou do plano.

### Continuação F1/F4 — comparação financeira durável no mesmo ponto, schema 45

- A reconstrução explícita replica a intenção mínima do produtor, não seus
  totais, para a candidata. Coordenador persiste reserva dos dois produtores,
  documentos/frames fixados e cursor. Frames correntes terminam; o par novo
  começa em uma só referência após alinhar os insumos aplicados. Não bloqueia
  deltas/filas de negócio nem exige silêncio durante toda a construção.
- Páginas comparam contextos/provas mínimos, coeficientes de quantidade,
  clocks, políticas de wave, contribuições e DTOs. Tarifas ausentes podem manter
  o valor público em zero/incompleto ou custo observado desconhecido; isso não
  pode mascarar divergência de bytes. Só zeros esparsos declarados são
  normalizados; moeda, completude, nulls e identidade semântica permanecem.
- Pins/reservas protegem as gerações da coleta/substituição; cancelamento/erro
  libera apenas a reserva privada. Nenhum restore AWS é cancelado/repetido.
  Páginas e EOF compartilham o orçamento Root. Reserva ociosa não consome turns
  fictícios, e limite global de uma unidade recebe oportunidade de validação.
- Publicação grava manifesto mínimo no Root para inscrição/invalidação da
  prova transacional. Não usa cabeçalho com lista de waves artificialmente
  vazia. Diagnóstico ADMIN não lê corpos. SSE de custo pai informa geração e
  versão de documento, sem ignorar versão 1 depois da 20 de outro namespace;
  paginação também recusa geração diferente.
- Schema 45 adiciona checkpoint privado por execução e reserva nullable, sem
  backfill/cálculo no startup ou GET. Histórico é limitado com as limpezas.
- Evidência inicial SQLite: **4/61,33s**, cobrindo reconstrução real no novo
  instante, mudanças contínuas de objetos, corrupção dos insumos e cancelamento.
  Chromium: **8/7,14s**, incluindo geração nova com versão menor e páginas
  inconsistentes. São grupos focados, não regressão completa ou aceite da VM.
  Comparação de insumos e migrações: **41/332,29s**, SQLite/PostgreSQL, nenhum
  ignorado. Leitura/HTTP/CLI/UX: **48/293,20s**. Quatro avisos existentes por
  grupo com API; grupos se sobrepõem, não somar. Coordenador ampliado:
  **10/410,48s**; cutover financeiro/reseed real/RESYNC: **5/181,32s**;
  navegador final/guarda de GC: **10/8,39s**; reconstrução/captura final:
  **39/186,03s**. Sem ignorados; casos não selecionados por `-k` são declarados
  apenas nos grupos focados, não contados como testes executados.
- A regressão ampliada inicial terminou com **108 aprovados e uma falha** em
  **586,92s**: o checkpoint global de comparação fora agrupado incorretamente
  com as tabelas de namespace. Foi separado em metadados por execução, com
  limpeza junto do histórico de provas; não foi adicionado indevidamente à
  allowlist tenant/PK e o teste não foi enfraquecido. Revalidação de
  limpeza/migrações/RESYNC transacional: **166 aprovados/271,83s**, nenhum
  ignorado. A guarda também recusa explicitamente o checkpoint por execução
  como alvo de coleta de namespace.
- Dois ensaios do teste de tarifa ausente reprovaram por premissa incorreta do
  fixture: primeiro tinha tarifas explícitas, depois esperava null na soma de
  componentes conhecidos. O teste foi ajustado à regra legada (zero/incompleto
  e custo observado desconhecido), sem mudar a semântica financeira do produto.
- Continuam pendentes promoção administrativa com referência, composição de
  custos de projeto/grupos, demais leitores/séries/relatórios, regressão integral
  atualizada e F5. Automação CSV/PAR não iniciada. Nenhuma VM/cloud acessada.

### Continuação F2/F4 — referência original paginada e composição de projeto, schema 46

- Referência administrativa compara fontes/waves originais e vetores de objetos
  pelo índice source/key/id existente, em páginas do Root, não por um cálculo
  síncrono em `validate-panel` nem por um GET. Contextos, política, contagens,
  bytes, clocks, contribuições e cabeçalho devem conferir; dinheiro igual ou
  tarifa ausente não substitui a prova quantitativa.
- Checkpoint/revisão por escopo, scratch quantitativo e reserva do documento
  permitem reinício entre unidades. Mudanças financeiras próprias invalidam a
  prova; mudanças de objetos em outra source não invalidam a source quieta.
  Enqueue/refresh do clock não finge mutação de insumos. Desligar o produtor de
  documentos não perde revisões das quantidades ainda mantidas. Manutenção
  segura o cursor; não há outro worker, Redis ou operação cloud.
- `source-cost`/`project-cost` entram nas escolhas administrativas de leitores,
  separadas dos builders genéricos de uma unidade. `promote-panel` pode solicitar
  conferência+promoção: retorna SCANNING e só habilita o flag no MATCH final.
  Validação sem promoção, reaproveitamento da mesma prova/documento, cancelamento
  e demote explícitos preservam o fluxo de decisão. Projeto exige `project-summary`
  previamente promovido. Nenhum comando foi executado na VM.
- A API de projeto compõe resumo operacional e custo publicados em uma sessão
  RR somente-leitura. Datas de cabeçalhos são UTC; versões do corpo financeiro
  continuam locais ao documento e as do cabeçalho composto usam o Root aplicado.
  Rollout leve explicita custo PREPARING/DISABLED sem cálculo; cliente estrito
  recebe 503. A navegação deixa de descartar include_costs, preserva moeda real
  e só atualiza o projeto notificado. Totais conhecidos de waves não são mais
  apagados por observer; valores desconhecidos permanecem “—”.
- Schema 46: dois conjuntos privados vazios e revisão nullable em jobs/docs,
  sem backfill ou índices de domínio no startup. Documentos antigos sem revisão
  não são presumidos verificados. GC V8 preserva as versões históricas e só
  traduz posições V7 conhecidas; scratch é um último conjunto por escopo,
  limpo em páginas na próxima solicitação e na retirada do namespace.
- Evidência inicial: SQLite **8/45,04s**; referência/composição **22/361,18s**
  com SQLite/PostgreSQL; isolamento com backlog em outra source e manutenção
  **4/121,48s**, incluindo plano de índice local sem seqscan/sort; grupo ampliado
  de referência/CLI **47/596,10s**. Sem ignorados, quatro avisos preexistentes por
  grupo com API. As seleções por `-k` declaram casos não executados; não somar
  grupos sobrepostos nem confundir ensaio local com aceite da VM.
- Revalidação de migrações/GC: **167/259,21s**. A primeira execução teve
  **162 aprovados e uma falha/253,32s**: o fixture de transição desde V1 parava
  em V7 e faltava chamar a nova etapa para V8; a cadeia do migrador real já a
  chamava. O fixture foi atualizado sem relaxar a guarda de contrato.
- O ensaio HTTP inicial teve **20 aprovados e uma falha/39,74s** por datas UTC
  aware/naive misturadas na composição. A normalização foi corrigida. Um ensaio
  subsequente carregara a asserção de USD fixo antes da troca para a moeda do
  documento: **155 aprovados e uma falha/39,18s**. O fechamento atual de
  HTTP/CLI/UX/contratos passou em **261/49,54s**, incluindo moeda, disponibilidade,
  publicação por projeto, preservação de totais e cabeçalhos coerentes.
- O fechamento de UX foi repetido após preservar o DOM dos cards quando só
  versão/data mudam: **261 aprovados/46,28s**, nenhum ignorado, quatro avisos
  preexistentes. Chromium verifica foco/identidade preservados sem mudança
  visual e atualização efetiva quando valor/moeda mudam. Os grupos se sobrepõem;
  não somar suas contagens. Os 20 scripts inline também passaram na sintaxe JS.
- Regressão específica SQLite/PostgreSQL: **2 aprovados/35,62s**, 32 não
  selecionados, quatro avisos preexistentes. Entregar um objeto STANDARD e
  mudar apenas status operacionais não avança a revisão financeira, não
  reinicia a referência e não impede seu MATCH/promoção. Não foi necessário
  mudar a produção: a filtragem de deltas financeiros nulos já existia.
- Compatibilidade fechada: referência/leitura financeira, coordenador de
  comparação e reconstrução por gerações passaram em **103 testes/1590,59s**,
  SQLite/PostgreSQL, nenhum ignorado, quatro avisos preexistentes. Os dois
  casos operacionais adicionados depois da coleta desse grupo passaram na
  execução específica descrita acima; não foram presumidos incluídos nos 103.
- Publicada em `main` como `a1e38af`; regressão integral congelada atualizada
  ainda pendente. A execução integral de `2832c23` foi encerrada sem reinício
  por lentidão (resultado no registro seguinte); não é cobertura do schema 46.
  Custos/grupos lógicos, séries, demais relatórios/artefatos/leitores, ensaios
  representativos e F5 seguem pendentes. Automação CSV/PAR não iniciada.

### Auditoria intermediária F4 — consumidores ainda não migrados

Inspeção do código em 03/12/2026, posterior aos leitores financeiros de projeto.
Esta lista é um recorte confirmado, não a afirmação de inventário F0 completo.
As rotas abaixo ainda impedem declarar a ferramenta inteira pronta:

| Consumidor atual | Trabalho ainda encontrado na requisição | Próxima prova necessária |
| --- | --- | --- |
| `migration-projects/{id}/wave-groups` | Histórico de tarefas por wave, estimador por wave e contagem de objetos do grupo. | DTOs/grupos publicados e referência fora do GET, mantendo custos e ações. |
| `sources/{id}/completion-statistics` | Contagens de objetos antes de montar o diagnóstico final. | Resumo de conclusão persistido, sem mudar os critérios de entrega/integridade. |
| `sources/{id}/throughput-samples` | Todo o histórico de medições/segmentos e reconstrução de buckets no GET. | Série consolidada e limitada, preservando proveniência e contrato de link congelado. |
| `waves/{id}/report` | Agregações do inventário e contadores de segmentos/lotes; histórico de tentativas/tarefas. | Cabeçalho publicado e históricos paginados; manter o snapshot imutável de waves substituídas. |
| `flight-board` | Agregações e projeções temporais em escopos de source/run/projeto. | Linha do tempo persistida, sem suprimir fases, previsões, tooltip ou ações existentes. |
| Inventários CSV e `waves/{id}/manifest.csv` | Materialização de todos os objetos em `StringIO` antes de responder. | Jobs/artefatos limitados e retomáveis, retenção, autorização e compatibilidade do download. |

Também rever previews/pacotes de encerramento, feeds, paginação/contagem de
objetos e caminhos estritos legados. A geração oficial de um documento ou uma
operação de controle continua validando o estado real; isso não autoriza usar
uma abertura de modal como cálculo síncrono pesado. Não confundir essas tarefas
com a automação CSV/PAR do segundo plano, que continua aguardando o gate F5.

### Continuação F4 — insumos compensáveis de histórico para relatórios, schema 47

- Iniciada a retirada das agregações de segmentos/lotes e chamadas de restore:
  vetores numéricos na captura/ledger existente e células derivadas por wave;
  source é mantida apenas onde a entidade tem source_id próprio. Tentativas
  pertencem à wave; futuras somas de source serão dobradas pelas waves atuais
  durante a construção paginada, sem um atalho de pertencimento antigo.
- Contagem de segmentos inclui vazios. Bytes são inteiros exatos; troca,
  correção, exclusão e rollback usam o mesmo replace do Root. Marcador explícito
  de contador inválido isola o relatório sem travar os demais indicadores.
- Schema 47 não cria tabelas nem índices de domínio: só reinicia os três
  checkpoints de metadados nos namespaces existentes. Replay percorre ledger
  em páginas e aplica identidades pelo caminho normal. Não reposiciona objetos,
  não executa soma/varredura de histórico no startup e não inicia trabalho em GET.
- Migração real SQLite/PostgreSQL: **35 aprovados/51,95s**, nenhum ignorado,
  quatro avisos preexistentes. Verifica controles/checksums anteriores, ativa
  e candidata, ausência de consultas de domínio e idempotência.
- Primeiro grupo de contadores: **8 aprovados e uma falha/8,70s** na
  materialização do resultado SQL da cobertura. Corrigido sem relaxar a prova.
  Revalidação inicial: **18 aprovados/217,56s**, nenhum ignorado, quatro avisos
  preexistentes. Foram acrescentadas guardas contra campos desconhecidos,
  célula corrompida/excessiva, pai desnormalizado de tentativa e rollback;
  revalidação ampliada com Root/escopos/roteamento/barreira fechou em
  **134 aprovados/593,40s**, nenhum ignorado, quatro avisos preexistentes.
  Inclui o ensaio PostgreSQL de 100 mil objetos e dez leitores persistidos.
  As contagens dos grupos se sobrepõem; não somar. Publicar esta base sem
  promover/afirmar pronto o endpoint completo de relatório.
- Esta unidade é insumo, não o relatório inteiro. Cabeçalho publicado,
  integridade exata, diagnóstico das evidências e paginação dos históricos
  permanecem pendentes; não criar um builder que apenas chame o cálculo pesado
  legado em outra thread/unidade. A referência deve manter todo o contrato.
- A regressão congelada de `2832c23` terminou em **2.011 testes/6079,67s**, sem
  ignorados, quatro avisos preexistentes. O aviso de
  stack após dois minutos no ensaio de 100 mil objetos foi diagnóstico, não
  término: o processo voltou a imprimir progresso. Não reiniciado, nem usado
  como evidência dos schemas 46/47. Publicado o schema 47 em `main` como
  `cc4aea8`; iniciada nova regressão integral congelada dessa revisão, em cópia
  separada, apenas depois do término da anterior. Sem VM/cloud ou CSV/PAR.
- Próxima unidade confirmada pelo código: o cabeçalho de wave precisa contar
  `integrity_verified_at` independentemente do estado, inclusive quando existe
  também `integrity_error`. Não inferir verificados por subtração de checks e
  falhas. Seu arquivo/bytes de restore segue o predicado SQL legado
  `archive_object_filter`, que não normaliza maiúsculas/hífens como o helper
  Python financeiro; não mudar essa semântica incidentalmente. Preparar esses
  vetores a partir do ledger em geração paginada e compensável, no orçamento
  Root, independente de a UI de custos estar habilitada. Não forçar re-leitura
  integral de objetos de domínio nem uma soma dentro do serializer.

### Continuação F4 — núcleo quantitativo exato do cabeçalho (captura, sem novo schema)

- Criado núcleo puro de seis contadores inteiros sobre o pacote aplicado:
  objetos/bytes, archive/bytes, verificação por timestamp e erro não nulo.
  Cobre revisões antigas, zero bytes, classes/status legados sem normalização
  incidental e presença simultânea de verificação e falha.
- A captura existente passa a registrar a versão pequena `report_v` e somente
  o booleano `report_error` quando o erro é não nulo, inclusive vazio. Não copia
  erro livre, chaves ou credenciais. Campos antigos ausentes continuam
  desconhecidos; o núcleo solicita replay, não cria zero/completude fictícios.
- Auditoria mantém seu contrato truthy anterior. Alteração apenas do marcador
  é classificada como `report`, sem recalcular navegação ou quantidades de
  custos; alterações reais continuam seguindo as invalidações já existentes.
- Grupo inicial SQLite/PostgreSQL: **56 aprovados/53,66s**, nenhum ignorado,
  quatro avisos preexistentes. Compara os vetores ao SQL original e preserva
  o comportamento de auditoria. Acrescentado teste real de replay isolado do
  marcador sem republicação da navegação/custos; revalidação ampliada:
  **82 aprovados/366,79s**, nenhum ignorado, quatro avisos preexistentes.
  Compatibilidade de comparação/cutover: **100/322,26s**, SQLite/PostgreSQL,
  nenhum ignorado, quatro avisos preexistentes. Não somar grupos sobrepostos
  nem apresentar como integral da revisão. A integral de `cc4aea8` segue no
  mesmo processo e exclui esta captura posterior.
- Ainda não há produtor dessa geração, endpoint migrado ou novo schema.
  A próxima unidade deve usar gerações ativa/em construção e cursor no ledger,
  compensando somente a parte já contabilizada. Diante de um pacote antigo,
  enfileirar o replay normal em lote e não atravessar o buraco. Reservar avanço
  no orçamento Root, inclusive limite 1, sem impedir a aplicação desse replay.
  Erro privado não pode interromper o ack/Root saudável nem publicar zero.
- Produção da geração deve independer da UI de custos, ter controle explícito,
  coleta limitada, isolamento por namespace e cópia somente da intenção durante
  reconstrução. Não obter esses dados chamando o relatório pesado em outra
  thread nem fazendo backfill/soma no startup/GET. Cabeçalho/diagnósticos e
  paginação continuam no escopo, sem promoção antecipada.

### Continuação F4 — geração de vetores de cabeçalho (schema 48)

- Implementada geração explícita sobre o ledger aplicado, independente da
  opção de custos: cabeçalho privado, gerações ativa/em construção e células
  pequenas por source/wave. Não duplica objetos nem cria outro worker.
- Cursor de bootstrap e compensação de inserção/exclusão/mudança de wave/size
  usam a mesma transação do Root. Pacote antigo solicita replay normal em lote
  sem atravessar o primeiro buraco. Limites incluem checkpoints, EOF e
  tentativas revertidas; reserva de uma unidade não impede aplicar o replay.
- Política de classificação é congelada e assinada por geração. Política
  anterior não é silenciosamente reinterpretada. Coleta tem cursor e erro
  separados, sem invalidar uma geração ativa saudável. Leitura usa um JOIN
  único de cabeçalho/geração/célula, evitando lacuna entre ponteiro e GC.
- Schema 48 cria três tabelas derivadas vazias e traduz somente posições V8
  conhecidas da coleta para V9. Não há índice/varredura de domínio, população
  de vetores ou promoção no startup. CLI exige confirmação e mantém o cohort;
  reconstruir não habilita implicitamente um produtor que estava desligado.
- Núcleo inicial integrado: **14 aprovados/305,25s**, SQLite/PostgreSQL,
  nenhum ignorado, quatro avisos preexistentes. Limite 1, replay, compensação,
  desligar/mudar/religar, prazo de manutenção e READ ONLY cobertos. Ampliação
  para falhas SQL/coleta/política, versão, prazo e tráfego contínuo em andamento.
- Migração/GC: **171 aprovados/445,47s**, nenhum ignorado, quatro avisos
  preexistentes. Primeiro ensaio: **37 aprovados e uma falha/87,43s** porque
  o catálogo esperado do teste não incluía o novo metadata derivado; atualizado
  explicitamente, sem afrouxar a proibição de domínio/evidência. CLI (inclui
  regressão dos comandos financeiros): **52/4,24s**, sem ignorados, mesmos
  quatro avisos. Não somar grupos sobrepostos nem alegar integral desta revisão.
- Clone/retomada entre namespaces e regressão ampliada fechados localmente;
  ainda integrar o relatório inteiro. Não há leitor wave-report
  promovível, diagnóstico completo ou histórico novo sendo escondido. A
  integral congelada de `cc4aea8` continua no mesmo processo e exclui schema 48
  e os marcadores de captura posteriores. Nenhuma ação na VM/cloud.
- Ampliação de vetores fechada: **26 aprovados/644,20s**, nenhum ignorado,
  quatro avisos preexistentes; falha SQL real isolada, GC, políticas/versão,
  prazo e idempotência incluídos. Tráfego contínuo/limite 1: **2/80,88s**, 26
  não selecionados. Clone apenas de intenção, reconstrução independente,
  descarte da candidata e proibição de reenable implícito: **4/141,16s**, 28
  não selecionados. São execuções focadas distintas; o grupo inicial de 14
  se sobrepõe, não somar. Regressão ampliada do Root/leitores/cutover em andamento.
- Ajuste final de prazo: o avanço reservado de vetores antecede os demais
  trabalhos privados; se consumir o deadline, não inicia outro trabalho de
  fundo naquele turno. Revalidação do prazo, replay com buraco e equidade sob
  tráfego contínuo: **6 aprovados/111,49s**, SQLite/PostgreSQL, nenhum ignorado,
  quatro avisos preexistentes. XML local:
  `/tmp/raijin-report-vectors-final-budget-48.xml`. Esse grupo foi executado
  após o ajuste de prazo e se sobrepõe às execuções focadas anteriores.
- Regressão ampliada Root/leitores/escopo/barreira de pertencimento/comparação
  e cutover: **215 aprovados/646,60s**, nenhum ignorado, quatro avisos
  preexistentes; inclui PostgreSQL com 100 mil objetos e dez leitores.
  `/tmp/raijin-report-vectors-root-compatibility-48.xml`. Essa execução já
  estava carregada antes do último ajuste de prazo; a condição alterada foi
  coberta depois pelo grupo de seis acima. Não alegar uma integral da revisão.

### Continuação F4 — composição privada do relatório e uma resposta por abertura

- Schema 48 publicado em `main`: `9a022d28e7efe05268daefbb37d8274d4e4540d1`;
  conferido também em `refs/heads/main`. Sem execução de comandos na VM/cloud.
- Adaptador do cabeçalho integrado somente ao contexto privado do serializer:
  vetores, células numéricas, extremos indexados, polling Batch e reaprovação.
  Não registra família/promove leitor antes de migrar o documento inteiro.
- Faixas de PK excluem dimensões crescentes de tentativas. O primeiro ensaio
  de otimização terminou com **3 aprovados e uma falha/67,41s**: a collation
  PostgreSQL `en_US.utf8` não respeita o limite de pontuação usado no SQLite.
  O vetor incoerente foi recusado, não publicado como zero. Corrigido para
  limite de letras e prefixo exato; revalidação em andamento.
- Núcleo anterior à otimização: **12 aprovados/280,33s**; composição do DTO
  completo sem evidências Batch importadas e reaprovação: **4/103,40s**,
  SQLite/PostgreSQL. Grupos se sobrepõem, não somar; não são a validação final
  do intervalo corrigido nem do futuro diagnóstico completo.
- Amostra preexistente de até mil falhas selecionada pelo índice derivado,
  detalhe em lotes de até 512, sem varrer backlog. Agrupamento e ordem mantidos.
  Navegador passa a compartilhar uma resposta do relatório entre seus blocos,
  eliminando duas consultas repetidas por abertura. Chromium, amostra e
  controles existentes: **23 aprovados/61,60s**, nenhum ignorado, quatro
  avisos preexistentes; inclui testes locais READ ONLY PostgreSQL.
- Ainda pendentes neste relatório: diagnóstico Batch consolidado, histórico
  paginado acessível sem perda de informação, timeline sem agregação histórica,
  driver/publicação/comparação/leitor e ativação explícita. O GET completo ainda
  é legado; não apresentar esta composição privada como migração encerrada.
- Seeks com dez mil dimensões de tentativas e lotes de até 512 IDs:
  **3 aprovados/53,74s**, 23 não selecionados, nenhum ignorado, quatro avisos
  preexistentes. Planner PostgreSQL natural, sem Seq Scan/Sort/Aggregate ou
  descarte amplo por filtro. XML:
  `/tmp/raijin-wave-report-header-indexes-and-batches-48.xml`.
- Revalidação completa do cabeçalho após corrigir a collation:
  **22 aprovados/540,61s**, nenhum ignorado, quatro avisos preexistentes,
  SQLite/PostgreSQL. XML `/tmp/raijin-wave-report-header-collation-fixed-48.xml`.
  Inclui DTO misto/vazio/revisão antiga, leitura somente derivada, divergência,
  corrupção, excesso de envelope e integração privada do relatório/reaprovação.
- Renderizadores reais Chromium usando a resposta única:
  **3 aprovados/4,85s**, nenhum ignorado. Timeline, status, resumo, diagnóstico,
  tentativas, tarefas, amostra e link JSON preservados. XML
  `/tmp/raijin-wave-report-real-renderers-48.xml`.
- Regressão operacional ampliada encontrou incompatibilidade preexistente do
  observador HTTP: **318 aprovados e uma falha/96,18s**, `computed_at` ausente.
  Normalização agora conserva ausência/null, não inventa data e emite ISO
  ao comparar instantes UTC. Ajustado também o import de datetime no novo teste
  de fusos (ensaio curto: duas aprovações e uma falha/8,21s). Revalidação HTTP:
  **5 aprovados/7,35s**, 45 não selecionados, nenhum ignorado, quatro avisos
  preexistentes. A regressão ampliada está sendo repetida; não converter os
  ensaios anteriores com falha em aprovações.
- Preparação do diagnóstico Batch: `real_worker.import_completion_report`
  atualiza resultados inicialmente PENDING; o comentário de imutabilidade no
  modelo não é prova de dados append-only. A consolidação futura precisa
  invalidar correções/exclusões/reimportações e não reconstruir toda a evidência
  a cada DescribeJob. Não alterar a aceitação operacional nem reenviar restores.

### Retomada isolada — compatibilidade estável e diagnóstico Batch (03/12/2026)

- Retomada autorizada exclusivamente em `feature/console-persisted-read-models`.
  `main` permanece na correção isolada `74e6633`; o merge `97e868d` trouxe essa
  revisão **para a feature**, sem promover a refatoração. O conflito de UI foi
  resolvido preservando o modal financeiro refatorado, sem restaurar o cálculo
  legado em abertura/hover.
- Os leitores privados de atividade e risco ainda truncavam em zero quando
  `max_throughput_mbps=0`. Agora compartilham a política da versão estável:
  observações sem truncamento, estimativa inicial explicitamente identificada
  sem confundi-la com limitação física e card “sem limite”. Sete novos cenários
  de equivalência/ausência de consultas ao inventário: **7 aprovados/25,92s**,
  40 não selecionados, quatro avisos preexistentes. XML:
  `/tmp/raijin-feature-unlimited-read-models.xml`. Chromium e regressão ampliada
  da integração em validação; não extrapolar sete cenários para aceite global.
- A regressão congelada antiga de `cc4aea8` **terminou com falha**, não ficou
  indefinidamente em execução: XML com 726 testes, 1 falha e 0 ignorados,
  6486,418s. Falhou a asserção de orçamento de tentativa da candidata em
  `test_candidate_failure_keeps_active_commit_and_records_only_sanitized_diagnostic[engine]`.
  O teste misturava injeção de falha com o prazo real de dois segundos: se a
  unidade ativa consumisse o prazo, não havia tentativa candidata para falhar.
  O relógio desse cenário passou a ser determinístico; um cenário distinto
  comprova que prazo esgotado adia a candidata, conserva a outbox e não grava
  uma falha fictícia. Não foi relaxado o deadline de produção.
  **4 aprovados/11,46s**, SQLite/PostgreSQL, 35 não selecionados, quatro avisos
  preexistentes; `/tmp/raijin-resume-candidate-deadline.xml`.
- Núcleo compartilhado `app/restore_diagnostics.py`: contribuição substituível
  por resultado, identidade limitada do agrupamento e composição do diagnóstico.
  O chamador operacional continua usando os registros autoritativos, com a
  mesma ordenação, amostras, contagens, mensagens e política de aceitação.
  O resultado PENDING é mutável; correção, reimportação e exclusão exigem
  subtrair o anterior e adicionar o novo, não incrementar como evento imutável.
- Primeiro grupo do núcleo/semântica AWS: **15 aprovados/5,54s**, incluindo
  referência independente da lógica estável, 1.260 combinações de campos,
  mil substituições/exclusões e atualização autoritativa SQLite/PostgreSQL.
  XML `/tmp/raijin-batch-diagnostics-kernel.xml`. Cinco cenários adicionais de
  fronteira de truncamento foram acrescentados depois e estão na regressão
  ampliada, não presumidos incluídos nos quinze.
- Ainda não há captura de `restore_object_results`, página derivada de motivos,
  histórico paginado/publicação integral do relatório ou promoção desse leitor.
  O fold legado continua pesado e **não** deve ser usado como fallback HTTP
  do futuro leitor. Próxima etapa: captura transacional e compensação por
  identidade, índices de motivos/amostras e geração/coverage sob os mesmos
  limites do Root, seguida de comparação/driver e migração do documento todo.
- Cadência continua por trabalho ativo: referência preservada do último informe
  em `76383`, próxima em aproximadamente `81783` segundos da tarefa. Nesta
  retomada, observados `79069` segundos em `2026-12-03T17:29:00Z`; não contar
  pausas nem atendimento do hotfix como avanço percentual do plano. Estimativa
  global anterior (73%, baixa confiança) não foi reavaliada como conclusão.
- Fechamento focado do núcleo atual e UX de saúde: **33 aprovados/28,15s**,
  nenhum ignorado, quatro avisos preexistentes; inclui as cinco fronteiras de
  mensagem, o card sem limite, DOM/foco e inicialização real da console.
  `/tmp/raijin-batch-kernel-and-health-browser.xml`. Sobrepõe-se ao grupo de
  quinze, não somar. Sintaxe: 21 scripts inline e assets próprios aprovados.
  Regressão ampliada desta retomada em execução, com XML de destino
  `/tmp/raijin-feature-resume-compatibility.xml`; não presumir resultado antes
  de verificar a conclusão do processo.
- Regressão ampliada concluída: **673 aprovados/435,68s**, nenhum ignorado,
  quatro avisos preexistentes; `/tmp/raijin-feature-resume-compatibility.xml`.
  Cobre os adaptadores de atividade/risco, reconstrução e seus deadlines,
  núcleo Batch, semântica AWS, contratos operacionais/frontend, Chromium de
  saúde/relatório, política de throughput e amostra de falhas do relatório.
  Sobrepõe-se aos grupos focados. Não é a integral de todos os testes do
  repositório, não cobre a captura Batch ainda ausente e não substitui F5.
- Atenção para a próxima captura: `restore_object_results` não tem `source_id`
  nem `wave_id`. O caminho genérico atual da enumeração o trataria como
  metadado global pequeno, o que seria incorreto. Implementar dono transitivo
  tentativa→wave→source e seeks por tentativa/ID, com cursor de descoberta de
  donos; não enumerar milhões de resultados de sources fora do piloto.
  O trigger também precisa respeitar o dono anterior/novo sem inserir na
  outbox toda a carga de projetos não selecionados. Mudanças de dono no pai
  precisam invalidação durável/paginada, não um fan-out ilimitado no trigger.
  Provar isso em PostgreSQL com volume fora do piloto, além dos gates de
  resultado mutável e limpeza já registrados.

### 03/12/2026 — captura física e recuperação limitada dos resultados Batch

- Preparadas as primitivas `console_batch_capture.py` e
  `console_batch_recovery.py`. Continuam privadas/inativas: nenhum endpoint,
  startup, migração ou lane do Root as chama. Schema 48 mantido; não habilitar
  o trigger manualmente antes dos gates de consumidor/lifecycle abaixo.
- Captura usa predicados físicos constantes da coorte e inbox canônica. Para
  source externa/desconhecida, um aviso por tentativa coalesce a carga, sem
  enfileirar todos os resultados. Esse custo de metadados não é zero: ele
  preserva commits de transações antigas que ainda enxergam o dono anterior.
  Não confiar em `source_id` da outbox como prova da cobertura atual.
- SQL dos pais gera um aviso para ownership/identidade/delete, sem fan-out;
  DescribeJob ordinário não pede replay. Integração futura deve aproveitar
  os triggers já protegidos do Root, não instalar outro writer autônomo.
- Jobs duráveis fazem passagem por resultado atual e por referência aplicada;
  a segunda encontra exclusões e saídas do dono. Donos externos sem referências
  terminam por consultas pontuais; com referências não percorrem resultados
  externos. Páginas de até 512 unidades, EOF cobrado, alternância e deadline.
  Um teto de ID finito e duas versões de solicitação evitam reinício infinito
  sob tráfego. Cursor e trabalho emitido têm o mesmo rollback.
- Bootstrap descobre waves por source/ID na coorte ou PK em ALL e agenda os
  mesmos jobs, sem ler globalmente resultados. Preparação é idempotente;
  futura expansão deve resetar explicitamente esse checkpoint. Término da
  descoberta não comprova aplicação dos resultados nem prontidão do relatório.
- Índices compostos do domínio são pré-requisitos explícitos, não construídos
  pelo tick. Validação rejeita índice parcial/INCLUDE inadequado ou não B-tree. A futura
  migração deve aprovar/instalar os seeks de resultado por tentativa/ID,
  tentativa por wave/ID e wave por source/ID antes de habilitar captura.
- Evidência inicial concluída de captura/núcleo/namespace/coorte:
  **84 aprovados, 7 ignorados, 125,10s**, quatro avisos preexistentes;
  `/tmp/raijin-batch-capture-scopes-regression.xml`. Os ignorados são variantes
  SQLite de sete invariantes PostgreSQL efetivamente executadas/aprovadas.
  Não inclui as primitivas de recuperação/bootstrap acrescentadas depois.
- Recuperação antes do bootstrap: **26 aprovados/44,38s**, sem ignorados,
  `/tmp/raijin-batch-owner-recovery-fixtures-fixed.xml`. Com candidata e replay
  de insert/delete tardios: **30 aprovados, 2 ignorados, 53,05s**,
  `/tmp/raijin-batch-owner-recovery-candidate-late.xml`; os dois são variantes
  SQLite dos casos RR PostgreSQL. Grupos sobrepostos, não somar.
- As primeiras rodadas encontraram fixtures inválidas de FK/source, corrigidas
  sem relaxar os gates. Uma checagem posterior confundiu inspeção de catálogo
  de índice com leitura de linhas; foi ajustada para proibir o SELECT de
  resultados e permitir a inspeção explícita do catálogo. A rodada conjunta
  abaixo verifica o resultado após esse ajuste, incluindo bootstrap e EXPLAIN.
- Rodada conjunta concluída: **88 aprovados, 10 ignorados, 131,46s**, quatro
  avisos preexistentes; `/tmp/raijin-batch-capture-recovery-bootstrap-indexes.xml`.
  Inclui captura, recuperação, bootstrap e núcleo diagnóstico. Os dez ignorados
  são variantes SQLite de testes exclusivos de PostgreSQL, todos executados
  nesse provedor. EXPLAIN natural em transação READ ONLY, com dez mil linhas
  fora do dono: seeks de página/teto/EOF e bootstrap sem Seq Scan/Sort/Aggregate,
  sem descarte amplo e com buffers limitados. Não cobre a integração ao Root
  nem representa a regressão integral/F5; grupos anteriores se sobrepõem.
- Fechamento com contratos existentes de namespace/coorte: **125 aprovados,
  10 ignorados, 214,13s**, quatro avisos preexistentes;
  `/tmp/raijin-batch-capture-recovery-final.xml`. A fixture do projeto agora
  congela ambas as sources antes da instalação, sem alterar a coorte no teste.
  Ajuste final para rejeitar também BRIN/INCLUDE/parciais: **6 aprovados/7,87s**,
  38 não selecionados, nenhum ignorado;
  `/tmp/raijin-batch-index-preflight-final.xml`. Esse ajuste posterior não foi
  presumido incluído nos 125; os grupos se sobrepõem, não somar.
- Próxima integração: codec de resultado com dono atual e texto limitado,
  compensação ledger/células/referências na mesma transação, comandos de aviso
  no consumidor/espelhamento da candidata, bootstrap/expansão, reserva de
  orçamento e readiness completo. Acrescentar nova política V10 de GC e
  registro/migração próprios, preservando o contrato V9; só então instalar a
  captura no Root. Motivos/amostras, históricos paginados e composição integral
  do relatório continuam pendentes. Não iniciar CSV/cron/PAR nem promover main.
- Checkpoint publicado somente na feature: `dfe06fa`. `main` e `origin/main`
  permanecem em `74e6633`; a PAR/script local de download de bundles foi
  atendida separadamente em arquivos ignorados, sem entrar nesse commit.
- Informe periódico em `81848` segundos de trabalho: estimativa global
  mantida em aproximadamente **73%**, baixa confiança, **12–24 horas ativas**
  restantes. Próxima referência de 90 minutos: aproximadamente `87248`.
  O checkpoint Batch não fecha um leitor; não aumentar o percentual só pelo
  número de testes. Nenhuma intervenção na VM ou chamada cloud foi executada.

### 03/12/2026 — pacote limitado e compensação Batch nos hooks do Root

- `console_batch_results.py` fornece páginas pontuais de até 512 resultados,
  resolvendo o dono atual por tentativa/wave e preservando o join de existência
  do objeto. A source/wave do objeto legado pode ser diferente e não determina
  a cobertura da tentativa. Nenhuma chave do objeto entra no pacote/consulta.
- A mensagem é cortada no SQL a 512 caracteres, não bytes, conservando o
  delimitador ` (Service:` quando começa antes da fronteira de 500. O núcleo
  operacional compartilhado ainda decide sucesso/equivalente/falha/pendência.
  Pacote versionado estrito, motivo exato e hash conferido; inconsistência ou
  política antiga não são silenciosamente reinterpretadas como contribuição zero.
- Hooks `_payloads`/`_contributions`/`_apply`/`_flush` reconhecem o tipo privado.
  Ledger, quatro contadores por tentativa e referência aplicada são substituídos
  atomicamente. Global privado não publica snapshot de inventário; roteamento
  exclusivo de relatório, sem invalidar fila/segurança/cards. O índice geral
  de fatos não duplica resultados sem timestamp. Um lote Root de mil entradas
  atualiza as referências em duas páginas de no máximo 512.
- Primeiro grupo de codec/Root: **20 aprovados/21,83s**, nenhum ignorado, quatro
  avisos preexistentes; `/tmp/raijin-batch-packets-root-counters.xml`. Inclui
  fronteiras Unicode, corpo grande limitado no SQL, dono legado misto,
  compensação update/reparent/delete/reimport, idempotência e rollback real.
  Alterações posteriores de adapter/facts, limites de HTTP e EXPLAIN não estão
  presumidas nesse grupo inicial; validar separadamente e registrar abaixo.
- Captura/bootstrap ainda **não registrados/ativados** no Root; schema 48
  permanece. Não fechar F4 nem o plano por esses hooks. Próximo: índices de
  motivos/amostras reaproveitando referências aplicadas, consumo durável dos
  avisos e reserva de orçamento/ready/expansão, lifecycle V10 e migração.
  Histórico/timeline paginados e publicação/comparação do relatório inteiro
  continuam necessários antes de habilitar o leitor. Nenhum fallback HTTP.
- Adapter pontual/facts e EXPLAIN real: **21 aprovados, 1 ignorado, 28,10s**,
  quatro avisos preexistentes;
  `/tmp/raijin-batch-point-adapter-and-root-final.xml`. O ignorado é a variante
  SQLite da prova específica de PostgreSQL, efetivamente aprovada nesse banco.
  Com dez mil resultados/objetos fora da seleção, a consulta real do adapter
  executada em READ ONLY usa seeks nos dois domínios grandes, sem SORT/agregação,
  descarte amplo ou muitos buffers. Não mede uma população de produção/F5.
- Regressão intermediária dos hooks: **125 aprovados/565,44s**, nenhum ignorado,
  quatro avisos preexistentes; `/tmp/raijin-batch-root-hooks-regression.xml`.
  Cobre Root SQLite/PostgreSQL, segurança, roteamento e contadores existentes.
  Rodada final incluindo dispatch/facts e a divisão de mil IDs em dois SELECTs:
  **128 aprovados, 1 ignorado, 596,98s**, quatro avisos preexistentes;
  `/tmp/raijin-batch-root-hooks-final-regression.xml`. O ignorado é a variante
  SQLite da prova READ ONLY/EXPLAIN executada com sucesso em PostgreSQL.
  Processo encerrado com código zero. Grupos sobrepostos, não somar.

### 03/12/2026 — motivos Batch compensáveis e amostras persistidas

- Continuação na `feature/console-persisted-read-models`; checkpoint anterior
  `96863b7` publicado nessa branch. `main` permanece fora desta implementação.
- `console_batch_reasons` integra no flush privado do Root a compensação dos
  motivos, reaproveitando as referências aplicadas com objeto/motivo. Contador,
  ledger, referências, contagem do motivo e três amostras compartilham rollback.
- Ordem exata por contagem decrescente/código/primeiro ID; collation C em PG.
  Leitura derivada usa seek (máximo cem), sem fold do domínio ou OFFSET. Hash
  identifica tupla conferida, não substitui evidência nem ordenação legada.
- Atualização do escritor busca somente três membros por motivo afetado em
  seeks correlacionados LIMIT 3 (até 64 chaves materializadas em PG; UNION
  no caminho SQLite), depois chaves de objeto por PKs limitadas a 512.
  As amostras já persistidas são as únicas usadas pelo leitor.
  Não cria um segundo consolidador nem calcula motivos durante um GET.
- SQLite inicial: **11 aprovados, 13 ignorados/6,17s**, quatro avisos
  preexistentes; `/tmp/raijin-batch-reasons-sqlite.xml`. Ignorados incluem as
  variantes PostgreSQL sem URL configurada e o EXPLAIN específico desse banco.
  Provas densas de PG, validação adicional e caso de insert tardio adicionados
  depois exigem a rodada final, sem presumir cobertura pelo grupo inicial.
- Grupo intermediário com PostgreSQL: **87 aprovados, 5 ignorados/186,60s**,
  quatro avisos preexistentes; `/tmp/raijin-batch-reasons-postgres.xml`. Inclui
  comparação independente com o legado, ordenação Unicode/empates, compensação,
  rollback e os planos pontuais iniciais. A rodada final acrescenta captura,
  dez mil membros no mesmo motivo e substituição das amostras após insert
  tardio abaixo do cursor. Rodada final, após corrigir a prova densa:
  **125 aprovados, 12 ignorados/232,91s**, quatro avisos preexistentes;
  `/tmp/raijin-batch-reasons-final-regression.xml`, processo encerrado com
  código zero. Ignorados são variantes específicas de banco/isolamento;
  provas READ ONLY/EXPLAIN foram executadas em PostgreSQL. Grupos sobrepostos,
  não somar. Isso ainda não cobre o driver/lifecycle futuros nem F5.
- A primeira prova densa recusou a consulta de constantes: PG preferiu a PK
  curta e filtrou demais antes do LIMIT. Ajuste: CTE MATERIALIZED só das chaves
  selecionadas (no máximo 64), seguida de buscas LATERAL correlacionadas,
  sem hints/SET enable_* nem materialização do histórico. Prova corrigida:
  **1 aprovado, 1 ignorado, 24 não selecionados/11,42s**, quatro avisos
  preexistentes; `/tmp/raijin-batch-dense-reason-explain.xml`. PG aprovado em
  READ ONLY, índice composto, três linhas, sem SORT/agregação/Seq Scan e
  menos de cem buffers. Ignorado é a variante SQLite dessa prova PG.
  A tentativa densa anterior terminou com falha e foi corrigida, não ocultada.
- Sem ativação/instalador/schema novo. Pendências continuam: captura e driver
  sob orçamento compartilhado, reparo de dependências de objetos/amostras,
  clone/candidata/prova/GC V10, migração explícita, histórico/timeline e relatório
  completo. Não publicar dados sem coverage fence nem encerrar F4/F5 com isso.

### Continuação F4 — instalação dos índices Batch e lifecycle V10, schema 49

- Hotfixes operacionais 1/2 publicados separadamente em `main` no commit
  `0210d2e`, base estável schema 19; nenhum insumo desta refatoração entrou
  naquela publicação. Esta continuação permanece na branch de desenvolvimento.
- Schema/manifest 49 instalam apenas metadados derivados vazios: referências,
  jobs de donos, bootstrap de donos e motivos. `install` do Root reconhece os
  metadados; registry de captura, triggers e agendamento Batch continuam fora.
  Não criar índices de histórico operacional nem executar backfill no startup.
- GC V10 acrescenta as quatro tabelas à allowlist. Contrato V9 preservado;
  tradução explícita apenas de cursores reconhecidos e inacabados, mantendo
  sua PK e deslocando o tail em quatro posições. DONE/cursores desconhecidos
  ficam intocados. As revisões antigas não apontam implicitamente para V10.
- Novas provas: migração SQLite/PG idempotente sem ler inventário/resultados,
  sem ativar captura nem modificar controles ativa/candidata/histórico anterior;
  cancelamento da candidata em páginas de duas linhas preservando a ativa;
  rollback de página/checkpoint e limites de tradução do cursor histórico.
- Validação encerrada sobre a implementação atual: **291 aprovados, 3 ignorados,
  nenhum erro, 857,03s**, `/tmp/raijin-schema49-root-lifecycle-final.xml`;
  migrações, lifecycle Batch, GC e integração Root em SQLite/PostgreSQL.
  Os três ignorados são variantes sem aplicação àquele backend; não é aceite
  operacional nem regressão integral. Os grupos anteriores se sobrepõem:
  `/tmp/raijin-batch-schema49-cleanup-smoke.xml` e
  `/tmp/raijin-batch-schema49-lifecycle-postgres.xml`, não somar suas contagens.
- Continuam pendentes driver Root/orçamento/coverage/clone, dependências de
  amostras, publicação integral e históricos/timeline/exportações pesadas.
  Nenhuma ativação, operação cloud ou alteração de VM foi realizada.

- Interrupção pontual encerrada: gráfico global de throughput das últimas 6h
  publicado separadamente na `main` em `00daa30`, sobre `0210d2e`, schema 19.
  Consulta limitada às amostras persistidas; não incluiu esta refatoração.
  Retomada na feature: registrar o checkpoint 49 e avançar o driver Batch
  dentro da transação e do orçamento compartilhados do Root.

### Continuação F4 — execução Batch no ciclo admitido do Root

- Root agora consome bootstrap e jobs de donos em namespaces explicitamente
  preparados. As páginas e EOF debitam o mesmo orçamento global; deadline
  compartilhado, no máximo 512 IDs por página e alternância entre as duas lanes.
  Um orçamento de uma entidade reserva a recuperação uma vez a cada oito
  versões, evitando starvation sob mudanças contínuas de objetos.
- Hints de donos não se tornam ledger/facts. Job/cursor/ack/compensação usam a
  transação admitida pela manutenção. Espelhamento inclui resultados e hints;
  candidata clona apenas a intenção e começa cursores próprios. Nenhum outro
  processo/thread/connection consolidadora foi adicionado.
- A recuperação é privada: nenhum comando de ativação foi exposto. Diagnóstico
  limitado aos metadados e 20 donos, sempre `publication_ready=false`.
  Checkpoint Batch bloqueia explicitamente a prova/troca com
  `BATCH_COMPARISON_PENDING`, até existir comparação completa dessas evidências.
- Código atual: **80 aprovados/130,30s**, nenhum ignorado,
  `/tmp/raijin-batch-driver-frozen-root.xml`; driver (32 casos SQLite/PG), Root e
  concorrência PostgreSQL. Não selecionado explicitamente o ensaio de 100 mil
  objetos, cuja prova anterior não substitui uma medição atual de escala.
  Primeira integração **151 aprovados, 12 ignorados/275,86s**,
  `/tmp/raijin-batch-driver-postgres-integration.xml`, anterior aos últimos
  ajustes de justiça/pendência; grupos se sobrepõem, não somar. Regressão
  ampliada da primeira integração: **236 aprovados/635,77s**, nenhum ignorado,
  `/tmp/raijin-batch-driver-root-lifecycle-regression.xml`; reconstrução,
  validação, cutover, lifecycle Batch e migrações. Os 80 cobrem os ajustes
  posteriores de driver; isso não constitui regressão integral nem aceite F5.
- Sincronização dos hotfixes estáveis na feature: **124 aprovados, 6 ignorados,
  257,04s**, `/tmp/raijin-feature-stable-transfer-sync.xml`; testes PostgreSQL e
  Chromium, sem publicar a refatoração na main.
- Não fecha F4: faltam dependências de amostras, instalação física/expansão e
  índices online, comparação Batch, publicação integral e históricos/timeline.
  Leitores restantes/artefatos e F5/aceite operacional permanecem no escopo.
- Informe periódico em aproximadamente `87250` segundos: **~73%**, baixa
  confiança; previsão técnica revista para **16–32 horas ativas**, além da
  janela de aceite. Não aumentar o percentual pela quantidade de testes nem
  confundir integração privada com fechamento de um leitor público.
  Próxima referência de 90 minutos: aproximadamente `92650` segundos.
- O gráfico global de seis horas trazido de `00daa30` já atende à restrição
  de leitura leve: janela fixa, índice temporal, limite defensivo explícito e
  sem reconstrução do inventário. Séries históricas por source continuam na
  lista de consumidores a migrar; não confundir os dois endpoints.

### Continuação F4 — dependências de amostras e índices explícitos

- Dependência durável de chave/ID/exclusão de objeto, inclusive quando o
  resultado selecionado aponta para um objeto de outra source legada.
  Progresso/bytes não geram hints. A recuperação percorre apenas referências
  aplicadas; não introduz lookup/varredura de resultados pelo objeto.
- Objeto como novo dono derivado compartilha orçamento, deadline, ack e mirror
  do Root; re-hints preservam o cursor e solicitam uma próxima passagem finita.
- Exclusões grandes não travam a primeira página de compensação: amostras
  temporariamente ausentes ficam explicitamente pendentes, sem zerar contagem
  ou publicar listas encurtadas. O reparo durável converge nas páginas seguintes.
- `prepare-console-batch-indexes.py check|prepare --confirm` inspeciona/prepara
  somente quatro índices fixos, com DDL concorrente fora de transação,
  timeout e barreira de manutenção. Sem ativação, baseline, DROP automático
  ou build implícito em startup/tick/HTTP. Catálogo real valid/ready/live;
  índice inválido de tentativa interrompida é recusado e preservado.
  Schema permanece 49: tabela nova vazia recebe índice; tabela existente
  depende de preparo explícito. Nenhum comando foi executado na VM.
- A ampliação da prova de plano encontrou uma varredura no probe de existência
  para objetos densos. Existência/teto/página derivados agora usam seletor
  materializado de uma linha + LATERAL LIMIT, nunca membros materializados.
  Prova natural READ ONLY em ambas as extremidades com 25 mil referências:
  **2 aprovados, 2 ignorados/12,76s**,
  `/tmp/raijin-batch-object-seek-fixed.xml`. Cada seek retorna no máximo duas
  linhas pelo índice completo, sem descarte por filtro e com menos de cem blocos.
- Primeiro grupo focado, anterior à ampliação/reparo do probe: **38 aprovados,
  5 ignorados/79,77s**, `/tmp/raijin-batch-dependencies-indexes.xml`.
  Inclui exclusão de 600 resultados e build concorrente interrompido real.
  São grupos sobrepostos; não somar nem representar como regressão integral.
- F4 permanece aberto: instalação/ativação física e expansão, comparação
  privada entre gerações, composição integral do relatório e os demais
  consumidores/artefatos listados no plano. F5 depende de janela/aceite.
  Todo este desenvolvimento continua somente na branch feature.
- Validação do código final em recuperação/driver/objetos/índices:
  **112 aprovados, 9 ignorados/218,68s**,
  `/tmp/raijin-batch-object-final-driver.xml`. Primeira regressão ampliada
  falhou por lock timeout de DDL concorrente com outra suíte no mesmo banco
  (182 aprovados, 14 ignorados, 1 falha); não é prova verde. Limite operacional
  de 1s mantido, sem retry cego ou DROP.
- Matriz adicional de cardinalidade sobre os seeks atuais: **4 aprovados,
  4 ignorados/19,59s**, `/tmp/raijin-batch-object-cardinality-plans.xml`;
  duas ou milhares de identidades distintas e ambas as extremidades do índice.
  Grupo sobreposto, não acrescentar ao total de outros ensaios.
- Regressão final Batch encerrada: **224 aprovados, 18 ignorados, nenhuma
  falha/392,39s**, `/tmp/raijin-batch-dependencies-final-regression.xml`;
  captura/resultados/recuperação/motivos/Root/dependências/índices/lifecycle
  em SQLite/PostgreSQL. DDL sem outra suíte concorrente. A coleção foi
  complementada pela matriz de cardinalidade e pelo teste dos seeks atuais
  por tentativa/wave: **1 aprovado, 1 ignorado/8,34s**,
  `/tmp/raijin-batch-owner-seek-current.xml`. Não somar grupos sobrepostos;
  quatro avisos FastAPI preexistentes. Não é regressão integral nem aceite F5.

### Continuação F4 — ativação física e recuperação de órfãos (schema 50)

- Controle físico global separado de gerações: opt-in explícito por CLI,
  protocolo/hash do cohort/canônico, sem ativação em migração ou leitura.
  A migração instala apenas tabela vazia e três campos pequenos de checkpoint;
  mantém controles ativa/candidata, histórico de revisões e GC V10 intactos.
- Ativação/desativação participa da manutenção e do lock do Root. Barreira
  física em objetos/tentativas/resultados/waves, lock timeout 1s; concorrência
  com produtor aborta a unidade, não perde seu commit nem ativa parcialmente.
  CLI recusa redirecionar cohort; não é comando para parar restore/transfer.
- Hints físicos de mudança de dono/ID/exclusão dos pais, sem fan-out e sem
  invalidar filhos em cada DescribeJob. Captura de chaves preserva referências
  legadas entre sources; transações RR antigas continuam usando inbox canônico.
- Reativação/expansão percorre em páginas tanto waves atuais quanto referências
  aplicadas: wave excluída durante OFF também será compensada. Teto finito e
  orçamento comum; sem DISTINCT global, sem apagar totais nem reiniciar jobs
  vivos. Repetição saudável e reinstall não resetam cursores. SUSPENDED conserva
  captura. Candidata recebe cursores novos, não controle físico/prova pronta.
- Startup com captura física incompleta mantém Batch indisponível, sem impedir
  os outros componentes de iniciar e sem reparar lacuna automaticamente.
  Somente reativação administrativa explícita solicita reconciliação. Índices
  ausentes continuam dependendo de preparo separado, não são criados ali.
- Migração focada: **4 aprovados/15,85s**,
  `/tmp/raijin-schema50-batch-migration.xml`. Guard de startup degradado:
  **4 aprovados/24,37s**, `/tmp/raijin-batch-physical-degraded-startup.xml`.
  Grupos se sobrepõem, não somar suas contagens.
- Permanecem pendentes comparação Batch/cobertura entre gerações e composição
  integral do relatório público, além dos demais consumidores/artefatos do
  plano e F5. Nenhum novo leitor público foi fechado por esta unidade.
- Revisão de impacto da ativação: eventos globais usavam uma leitura de todas
  as células globais, incluindo histórico privado de tentativas Batch. Agora
  usam `View.cell` por PK; enumeração/preload globais nesse adaptador são
  recusados. O contrato do indicador é preservado. Prova inicial com 20 mil
  tentativas: **2 aprovados/9,96s**,
  `/tmp/raijin-batch-global-cell-point-read.xml`; anterior ao guard explícito.
  Não fechar F4 só porque
  o trabalho foi movido para tabelas derivadas; seus acessos também têm limites.
- Regressão encerrada Batch/migrações: **293 aprovados, 20 ignorados/611,36s**,
  `/tmp/raijin-schema50-batch-final.xml`; iniciou antes dos últimos ajustes
  de startup degradado e célula global. Root/reconstrução/validação/troca/GC:
  **303 aprovados/822,05s**, `/tmp/raijin-schema50-root-generations.xml`,
  também anterior ao último ajuste do construtor global.
- Provas dos ajustes posteriores: captura física/CLI **41 aprovados,
  4 ignorados/115,67s**, `/tmp/raijin-batch-physical-final.xml`; startup sem
  reparo implícito e commits RR após mudança de dono com fronteira consumida.
  Indicadores com acesso pontual/guard finais: **56 aprovados/267,55s**,
  `/tmp/raijin-batch-global-cell-metrics-regression.xml`; eventos/operações/
  observabilidade e 20 mil células privadas. Não somar grupos sobrepostos.
  Quatro avisos FastAPI preexistentes; não é regressão completa nem aceite F5.
- Índices sobre schema 50, sem outra suíte local concorrente:
  **19 aprovados, 4 ignorados/26,66s**, `/tmp/raijin-schema50-batch-indexes.xml`.
  Próxima frente: comparação Batch exata/retomável por PK e invalidação sob
  escrita. Revisar o escopo das células privadas para essa paginação antes de
  compor o relatório inteiro; não trocar equivalência por um hash/soma global
  nem introduzir varredura por prefixo no histórico de dimensões globais.

### Continuação F4 — contadores Batch com chave numérica (schema 51)

- Pacote interno V2 grava célula por tentativa numérica na PK existente,
  sem seleção por prefixo global. Kernel de classificação/motivos permanece
  V1; nenhuma mudança na aceitação operacional de restores AWS.
- V1 somente como predecessor a compensar. Subtração antiga e nova adição
  usam a mesma transação de ledger/referências/motivos; retry não duplica.
  A 51 solicita apenas replay dos checkpoints já optados, sem varrer/aplicar
  dados no startup nem reiniciar jobs/cursor de domínio. Donos excluídos e
  rollback são cobertos. Repetir migração não reseta replay parcial.
- Leitores privados por PK/página numérica, JSON limitado no SQL, validação
  estrita de contadores e lookahead; ausência é None, não zero. Não há fallback
  legado/operacional. Células privadas não viram snapshots genéricos nem
  invalidam inventários de projeto a cada mudança do diagnóstico.
- Mesmo GC V10, pois não mudou a PK nem a lista de tabelas; testes passam
  a incluir novas células da candidata/ativa. Comparação Batch e composição
  integral do relatório ainda são a próxima unidade, não gates concluídos.
- Grupo focado: **62 aprovados, 2 ignorados/147,26s**,
  `/tmp/raijin-batch-counter-scope-upgrade.xml`; incluindo EXPLAIN natural
  READ ONLY com 25 mil células. Migrações anteriores: **4 aprovados/18,36s**,
  `/tmp/raijin-schema51-previous-migrations-fixed.xml`. Não somar grupos
  sobrepostos.
- Informe periódico em aproximadamente `92644` segundos: **~73%**, baixa
  confiança; estimativa técnica mantida em **16–32 horas ativas**, mais janela
  de homologação/aceite. Captura e acesso interno avançaram, mas nenhum novo
  leitor público foi fechado; não elevar percentual por testes aprovados.
  Sem decisão material do operador neste momento. Próxima referência de
  90 minutos: aproximadamente `98044` segundos de trabalho ativo.
- Regressão integrada da implementação atual encerrada: **258 aprovados,
  10 ignorados, nenhuma falha/598,72s**,
  `/tmp/raijin-schema51-batch-root-final.xml`; escopos/upgrade/resultados/
  motivos/Root/recuperação/ativação/lifecycle/migrações SQLite e PostgreSQL.
  Inclui células novas no GC de candidata preservando ativa/controle físico.
  Quatro avisos FastAPI preexistentes; não é regressão completa, comparação
  entre gerações nem aceite F5. Próxima unidade permanece comparação Batch
  exata e retomável, antes da composição integral e dos outros leitores.

### Continuação F4 — comparação Batch exata e invalidação (schema 52)

- Baseline finita por duas páginas de PK, ordenação no banco, contadores por
  tentativa numérica e motivos por hash completo; teto/checkpoint por família.
  Valores comparados integralmente, incluindo política/amostras/primeiro ID,
  sem substituir equivalência por somas/hashes globais. Limites no SQL/JSON.
- Chaves alteradas retidas transacionalmente por triggers derivados; OLD/NEW,
  exclusão, alterações abaixo da fronteira e após EOF retiram READY. Upsert
  inalterado e transação revertida não invalidam. Dirty ack com row lock impede
  perder uma notificação concorrente. Backoff conserva falha; mudança acorda.
- Turnos independentes entre baseline/dirty e comparação genérica evitam
  starvation; comparação financeira congelada preservada. Gate de promoção
  exige intenção/captura física/recuperação das duas gerações e prova completa.
  Remoção de trigger seguida de reinstall solicita RESEED admitido no Root;
  não aceita prova anterior à lacuna, não reativa captura implicitamente.
- Migração só metadados; GC V11 acrescenta duas tabelas privadas, congela V10
  e traduz somente checkpoints vivos conhecidos. Cancelamento/rollback
  preservam ativa, dados aplicados e controle físico global.
- Comparação/lifecycle: **76 aprovados/248,42s**,
  `/tmp/raijin-batch-validation-lifecycle-postgres.xml` (anterior à adição do
  diagnóstico e dos testes seguintes). Escala/diagnóstico/concorrência:
  **4 aprovados, 2 ignorados/16,42s**,
  `/tmp/raijin-batch-validation-scale-race.xml`. Planos naturais READ ONLY,
  40 mil células/10 mil motivos/10 mil retries: scans indexados até 21 linhas,
  menos de 180 blocos. Corrida observa lock real, não depende de sleep como
  prova de concorrência. Grupos sobrepostos não devem ser somados.
- Root real coberto da reconstrução ao cutover e aplicação posterior de novo
  resultado canônico; corrupção da candidata impede promoção até reparo.
  Nenhum novo leitor público fechado ainda: composição integral/paginação do
  relatório, demais consumidores, artefatos, escala geral/UX e F5 pendentes.
  Trabalho permanece exclusivamente na feature; nenhuma VM/cloud modificada.
- Compatibilidade estável incorporada à feature por cherry-pick `4ac16ef`
  (original main `7fb3e82`): início com duas waves, horizonte três somente
  depois da primeira disponibilidade completa, no máximo duas futuras.
  Regressão local SQLite: **45 aprovados, 31 ignorados/10,87s**,
  `/tmp/raijin-feature-progressive-horizon-compat.xml`. Não afirmar por essa
  execução cobertura PostgreSQL nem regressão integral da feature.
- Revisão posterior do leitor encontrou limite JSON insuficiente para três
  chaves longas com Unicode astral. Envelope compartilhado leitor/prova passa
  a 73.738 caracteres, derivado dos escapes duplos do JSON canônico, sem
  reduzir amostras. Texto limitado antes de entrar no Python; lookahead
  validado; profundidade inválida recusada. Revalidação nos dois bancos:
  **93 aprovados, 3 ignorados/222,74s**,
  `/tmp/raijin-batch-reason-envelope-postgres.xml`, incluindo Root real/troca
  após ajuste, paginação/EXPLAIN, fold legado e Unicode máximo. Não somar aos
  grupos sobrepostos; o ensaio inicial expôs a falha e não conta como aprovação.
- Próxima unidade funcional: compor diagnóstico Batch e históricos limitados
  no relatório inteiro, substituir agregação histórica da timeline, ligar
  publicação/invalidação/comparação e paginação navegável. Não registrar
  `wave-report` nem promover apenas seu cabeçalho como entrega completa.
- Regressão ampliada do schema 52: **277 aprovados, 3 ignorados e uma falha/
  781,06s**, `/tmp/raijin-schema52-full-validation.xml`. Expôs import local
  ausente no diagnóstico administrativo, não falha na comparação/cutover.
  Corrigido o import e acrescentada asserção da resposta Batch vazia; ensaio
  SQLite **1 aprovado, 1 ignorado/2,46s**, anterior à asserção adicional,
  `/tmp/raijin-generation-diagnostics-fix.xml`. Não apresentar a execução
  ampliada com falha como regressão aprovada; revalidar o grupo afetado.

### Continuação F4 — timeline aplicada sem agregação histórica (schema 53)

- O renderer da timeline mantém os textos/estados atuais. Apenas no contexto
  privado usa seletores esparsos compensáveis: três tipos de evento, último
  inventário completo anterior à wave e última tentativa com manifest/job.
  As datas são extremas por timestamp, não suposições sobre ordem dos IDs.
- Mesmas regras SQL: discovery SUCCEEDED, data não nula/anterior à wave e
  modo diferente do probe, inclusive exclusão de NULL. Uma tentativa recente
  vazia não oculta manifest/job antigo. Correção de kind/data/dono e exclusão
  substituem/removem aliases dentro da transação existente de fatos.
- Não retém corpos de erro, manifest keys ou Job ID no ledger. Há somente
  flags pequenas/hash; a exibição do Job ID usa um lookup PK de três campos,
  texto limitado no SQL e verificação contra a revisão aplicada. Divergência
  aguarda reconciliação em vez de combinar job novo com datas antigas.
- A 53 solicita replay somente dos checkpoints de três metadados. Nenhuma
  tabela/índice novo, ativação, varredura ou reconstrução no startup; o Root
  comum re-resolve pacotes antigos em páginas. Falta de cobertura é explícita.
  Aliases usam o GC de fatos existente; contrato V11 não muda.
- Ensaio SQLite inicial da timeline e integração do cabeçalho:
  **20 aprovados, 17 ignorados/66,07s**,
  `/tmp/raijin-report-timeline-first.xml` (anterior às últimas provas extras).
  Replay legado/rollback: **2 aprovados, 2 ignorados/6,65s**,
  `/tmp/raijin-report-timeline-replay.xml`. Grupos se sobrepõem; não somar.
- Revalidação PostgreSQL, planos naturais e limpeza em andamento. Não é
  entrega pública completa: diagnóstico, paginação acessível, driver e leitor
  `wave-report`, outros consumidores e F5 permanecem pendentes.
- Primeira passagem SQLite/PostgreSQL: **16 aprovados, 1 ignorado/128,75s**,
  `/tmp/raijin-report-timeline-postgres.xml`. Inclui nove consultas naturais
  READ ONLY sobre 25 mil fatos: index scans, até uma linha por seek, menos de
  quarenta blocos, sem Seq Scan/Sort/Aggregate/filtro residual. É anterior à
  inclusão das provas extras de replay legado/rollback/GC; não chamar de
  regressão final. Predicados/GC SQLite: **6 aprovados, 1 ignorado/2,67s**,
  `/tmp/raijin-report-timeline-cleanup.xml`.
- Migrações/diagnóstico corrigido/cutover/GC/lifecycle Batch em SQLite:
  **147 aprovados, 121 ignorados/111,97s**,
  `/tmp/raijin-schema53-migrations-generations.xml`. A quantidade de ignorados
  reflete PostgreSQL não configurado nesse processo; a execução integrada nos
  dois bancos foi iniciada separadamente. Não somar grupos sobrepostos.
- Informe periódico perto de `97987` segundos: **~73%**, baixa confiança;
  estimativa restante **16–32 horas técnicas ativas**, mais homologação. Não
  elevar percentual por fechar insumos privados enquanto leitor completo e
  aceites permanecem abertos. Próxima referência: cerca de `103387` segundos.

### Continuação F4 — diagnóstico Batch no compositor privado do relatório

- `restore_result_diagnostics` mantém o fold operacional para decisões reais.
  Somente no contexto privado do compositor usa contadores/motivos aplicados,
  sem join de resultados com inventário nem reconstrução por tentativa.
- O adaptador exige namespace ativo, baseline/fatos completos, intenção Batch,
  captura física íntegra e recuperação/inbox concluídos, incluindo metadados
  de wave/tentativa. Tentativa sem pacote aplicado ou fora do cohort é
  indisponível. Nenhum desses checks ativa captura ou ajuda a consolidar.
- Ausência de célula só pode significar zero depois dessa prova; um seek de
  existência de membros aplicados também precisa concordar com a presença do
  contador. Motivos ausentes/incoerentes não viram lista vazia silenciosa.
- Página de até 100 motivos (padrão 50), com lookahead/cursor explícito.
  Totais e recomendação são sempre globais da tentativa; páginas seguintes
  conservam a primeira razão da ordenação para não mudar o resumo para o
  primeiro motivo daquela página. A indicação de continuação é parte do DTO,
  não afirma que uma lista parcial é o diagnóstico completo.
- Ensaio SQLite: **10 aprovados, 8 ignorados/19,56s**,
  `/tmp/raijin-batch-report-first.xml`. DTO privado inteiro com relatório
  importado: **1 aprovado, 1 ignorado/9,74s**,
  `/tmp/raijin-batch-full-private-report-fixed.xml`; compara com o fold legado
  fora do compositor e preserva todas as seções. São grupos sobrepostos.
- O primeiro cenário de integração marcou evidência em uma tentativa antiga,
  mas exigiu diagnóstico geral (que usa a mais recente): falha no cenário,
  corrigida sem mudar a regra de negócio. A primeira execução PostgreSQL,
  iniciada antes dessa correção do teste, também terminou com essa falha;
  revalidação integral do grupo atual em andamento. Não contá-la como verde.
- Próximo gate continua sendo relatório inteiro com históricos acessíveis e
  consultas limitadas: paginação/UI, publicação/invalidação/referência/leitor.
  `wave-report` ainda não foi registrado/promovido; APIs operacionais e main
  não foram alteradas por esta unidade. Sem novo schema nem operação cloud.
- Grupo atual revalidado em SQLite/PostgreSQL: **19 aprovados, 1 ignorado/
  172,18s**, `/tmp/raijin-batch-report-final.xml`. Inclui DTO privado inteiro
  com relatório importado, classificação/fold legado, 121 motivos paginados,
  captura OFF, entrada pendente, ausência contraditória de contador/motivos,
  escopo e consulta READ ONLY. Quatro avisos FastAPI preexistentes.
- Cuidado para a próxima unidade: cursor de motivos precisa detectar mudança
  da própria tentativa/amostras, não da versão global do Root; cópias normais
  não devem impedir navegar um Batch já estável. Não agregar histórico/hash
  inteiro na requisição para resolver isso. Históricos numéricos devem usar
  keysets indexados e preservar acesso aos detalhes, inclusive texto excedente,
  sem carregar todas as tentativas/tarefas por abertura do relatório.

### Continuação F4 — continuação Batch por revisão da tentativa (schema 54)

- Cursores limitados e assinados vinculam tentativa, namespace, geração,
  geração do rastreador e epoch de conteúdo. Não autorizam acesso: endpoints
  futuros ainda precisam validar permissão e pertencimento da wave. A chave
  interna fica apenas em metadado privado; não vai ao token/diagnóstico/bundle.
  Assinatura impede fabricar um cursor com ausência de evidência não publicada.
- Triggers sobre contadores/motivos derivados giram epoch somente em mudança
  real, incluindo amostras, correções, movimentos e exclusões. Upsert idêntico
  não gira. Epoch e dados têm o mesmo commit/rollback. Retém tombstone da
  tentativa vazia para impedir reutilização de cursor após exclusão/recriação.
- Progresso de cópia/versão global e outra tentativa/namespace não invalidam a
  navegação. Confere fingerprint antes/depois da página; alteração exige
  reiniciar aquele histórico, sem misturar páginas. Decoder limitado rejeita
  campos duplicados, formato/posição inválidos e token adulterado.
- Falta de trigger fecha leitura. Reinstall gira somente uma geração pequena
  de rastreamento, invalidando cursores anteriores à lacuna, sem varrer dados.
  Não reativa trigger desabilitado nem rebaixa protocolo desconhecido; este
  deixa a paginação indisponível sem impedir startup dos demais componentes.
- Migração 54 só metadados vazios (epochs) e controle privado/triggers.
  Não ativa Batch nem reseta ledgers. GC V12 adiciona epochs DEPOIS das células
  e motivos, para que os deletes dessas etapas não recriem linhas já limpas.
  Controle global/chave são protegidos. Contrato V11 congelado e tradução só
  de checkpoints vivos conhecidos, preservando cursor e cauda.
- Antes da assinatura: **53 aprovados, 3 ignorados/191,10s**,
  `/tmp/raijin-page-tokens-postgres.xml`; inclui PostgreSQL READ ONLY com
  20 mil epochs, seeks de PK de até uma linha e menos de vinte blocos.
  Não tratar como validação final da assinatura/degradação posteriores.
- Cópia em curso versus alteração de amostra, Root real nos dois bancos:
  **2 aprovados/15,68s**, `/tmp/raijin-page-tokens-copy-progress-postgres.xml`
  (anterior à assinatura). GC/checkpoints adicionais SQLite:
  **7 aprovados, 7 ignorados/3,89s**,
  `/tmp/raijin-page-token-gc-checkpoints.xml`. Grupos se sobrepõem.
- Migrações/GC/lifecycle com assinatura, SQLite:
  **113 aprovados, 92 ignorados/80,35s**,
  `/tmp/raijin-schema54-signed-migrations.xml`; anterior ao último diagnóstico
  e ao modo degradado. Revalidação final dos dois bancos em andamento.
- A regressão ampla anterior (schema 53) terminou com **302 aprovados,
  1 ignorado e 1 falha/1371,09s**,
  `/tmp/raijin-schema53-timeline-integrated.xml`: processo importou schema 53,
  mas leu manifesto já alterado para 54. Não é execução verde. Próximas
  regressões longas usarão worktree congelado no commit testado, para permitir
  desenvolvimento paralelo sem trocar artefatos debaixo dos testes.
- Continuação pública ainda pendente: paginação das demais seções, controles
  UX, publicação/invalidação e leitor do relatório completo. Não registrar
  `wave-report` antecipadamente; main/VM/cloud permanecem fora desta unidade.
- Cursores assinados/diagnóstico privado SQLite e PostgreSQL:
  **71 aprovados, 3 ignorados/219,20s**,
  `/tmp/raijin-page-tokens-signed-final.xml` (anterior ao ajuste final de
  degradação/diagnóstico). Esse último ajuste: **4 aprovados/9,50s**,
  `/tmp/raijin-page-tokens-degraded-status.xml`, nos dois bancos; startup
  preservado com protocolo futuro e status administrativo sem chave.
  Não somar grupos sobrepostos; não é regressão integral nem aceite F5.

### Continuação F4 — endpoint e UX da continuação de motivos Batch

- GET `/api/waves/{wave_id}/restore-attempts/{attempt_id}/reasons` aceita só
  cursor assinado/limitado, valida dono/cohort, flag do relatório e publicação
  compatível (geração/contrato/versão). Lê apenas metadados pequenos e uma
  página indexada de motivos persistidos; não carrega o JSON inteiro do
  relatório, não chama compositor/fold/Root nem AWS/OCI. Totais não são
  recalculados na requisição. Epoch antes/depois evita resposta misturada.
- VIEWER autenticado pode ler; sem sessão é 401. Dono incorreto é 404;
  cursor inválido é 400; evidência alterada é 409; publicação não promovida,
  ausente/incompatível ou evidência indisponível é 503, sem fallback e com
  Retry-After quando apropriado. A assinatura não substitui autorização.
- Componente da console mostra Início/Anterior/Próxima, troca no máximo a
  página atual (até 100 linhas) e conserva os totais globais. Nenhum GET
  adicional ao abrir; busca só no clique. Trail recente limitado a 20 cursores
  e Início sempre acessível; não acumula histórico completo no DOM/memória.
- Erro preserva página atual; 409 oferece reabrir somente o relatório (GET,
  não recarregar evidência AWS). Fechar/trocar relatório aborta/descarta resposta
  antiga. Campos AWS/keys entram como texto. JSON inicial é identificado como
  página inicial; download explícito da página atual inclui sua continuação,
  sem serializar uma coleção crescente a cada clique.
- Endpoint SQLite/PostgreSQL: **22 aprovados, 1 ignorado/169,48s**,
  `/tmp/raijin-reason-page-endpoint-final.xml`; inclui HTTP autenticado VIEWER,
  validação de parâmetros, snapshot incompatível, escopo, corrida e contratos
  somente leitura/sem agregação. Quatro avisos FastAPI preexistentes.
- Chromium real, componente e renderers anteriores: **12 aprovados/11,70s**,
  `/tmp/raijin-reason-pages-browser-final.xml`. Inclui 25 páginas/20 retornos
  mantendo DOM limitado, erros, injeção de HTML, download local e resposta
  obsoleta. Primeiro ensaio foi ignorado por ambiente sem Playwright; usamos
  depois o ambiente local existente. Um mock inicial de evaluate executava a
  função ao atribuí-la; corrigido no teste, sem mudar a aplicação para aceitá-lo.
- A família `wave-report` continua fora do registro administrativo: fixture
  de testes simula publicação confiável, não há promoção real. Faltam históricos
  de tentativas/tarefas/lane, publicação/invalidação/comparação/leitor integral
  e os demais consumidores/aceites do plano. Nada em main/VM/cloud foi alterado.
- Reabertura explícita descarta somente o cache daquele relatório e bloqueia
  cliques duplicados enquanto aguarda a leitura; não invalida outros painéis.
  Revalidação Chromium: **13 aprovados/15,27s**,
  `/tmp/raijin-reason-pages-browser-refresh.xml`.
- Regressão congelada em `5f6ecc7` (schema 54, antes deste endpoint/componente):
  **466 aprovados, 6 ignorados/1829,23s**,
  `/tmp/raijin-schema54-frozen-5f6ecc7.xml`, SQLite e PostgreSQL isolado.
  Abrange cursores, Batch, timeline, cabeçalho/estatísticas, validação de geração,
  virada, limpeza e migrações. Quatro avisos FastAPI preexistentes. Não cobre
  este trabalho posterior nem é aceite integral F5.

### Continuação F4 — históricos aplicados de metadados (schema 55)

- Novo índice derivado por namespace/tipo/wave mantém metadados públicos
  limitados de tentativas, tarefas, intervalos e lotes. O produtor limita texto
  no SQL; ledger guarda apenas digest/versão, não duplica corpos. Campos secretos
  e respostas SDK não fazem parte do contrato. Correções, mudança de dono e
  exclusão usam a mesma transação de contribuição/ack do Root.
- Compositor privado do relatório troca históricos originais por páginas
  indexadas: até 50 tentativas/tarefas, até 100 intervalos/lotes, um lookahead
  validado, keyset numérico ou `(started_at,id)`. Mantém zero bytes, empates,
  ordem de apresentação e contadores globais. Último polling usa índice de
  kind, mesmo fora da página visível. Prévias longas são identificadas.
- Migração só cria tabela/índices vazios e pede replay dos quatro metadados;
  não lê histórico nem recalcula/starta projeções. GC V13 inclui a tabela,
  preserva contrato V12 e traduz só estados/posições conhecidos, idempotente.
- Prova de escala/migração SQLite/PostgreSQL: **11 aprovados, 1 ignorado/65,97s**,
  `/tmp/raijin-records-scale-and-migration.xml`. PostgreSQL READ ONLY com
  20 mil registros, páginas por seeks naturais de seis linhas, sem sort/varredura sequencial,
  sem linhas removidas por filtro e menos de quarenta blocos.
- Migrações/GC SQLite: **98 aprovados, 77 ignorados/66,10s**,
  `/tmp/raijin-schema55-migrations-gc-corrected.xml`. Os ignorados exigem PG
  não configurado nesse comando. Ensaios anteriores falharam em expectativas
  antigas do contrato de GC e em uma cadeia de migração do fixture ainda sem
  a etapa V12→V13; atualizados explicitamente, sem reescrever contratos antigos.
- Ainda não registrar `wave-report`: faltam continuações HTTP/UX/revisão das
  coleções, acesso limitado a textos excedentes, objetos de amostra sem COUNT,
  recuperação histórica, publicação/invalidação/comparação integral e demais
  consumidores/aceite F5. Não transformar um compositor privado limitado em
  declaração de que o relatório público inteiro já foi migrado.
- Código atual, rollback/DTO/replay nos dois bancos: **9 aprovados/194,09s**,
  `/tmp/raijin-records-current-atomic-dto.xml`. Preserva relatório curto inteiro,
  rollback de contribuição/metadado/ack, totais de 63 falhas sobre página de
  50 tarefas, polling antigo e replay de pacotes legados. Suítes se sobrepõem.
- Ajuste final de prévia do polling fora da página e limite Unicode astral:
  **3 aprovados/9,99s**, `/tmp/raijin-records-preview-final.xml` (SQLite/unidade).
  Regressão maior de cabeçalho/históricos ainda em execução; não contabilizar
  resultado parcial como aprovação integral.
- Essa regressão anterior de históricos/cabeçalho terminou: **54 aprovados,
  1087,68s**, `/tmp/raijin-report-records-integrated.xml`, nos dois bancos.
  É anterior ao protocolo de continuação da unidade seguinte, não sua aprovação.

### Continuação F4/F3 — navegação coerente e texto limitado (schema 56)

- Cursores assinados com domínio próprio fixam namespace/geração/wave/tipo e
  revisão da coleção. Triggers sobre registros derivados invalidam apenas
  coleções alteradas; movimentos notificam donos antigo/novo, exclusão mantém
  tombstone, replay idêntico/progresso de cópia não quebram navegação. Fence
  antes/depois rejeita misturas. Reparo invalida cursores anteriores à lacuna
  sem enumerar dados; protocolo futuro/desativação manual não são revertidos.
- GET de continuação exige VIEWER, cohort/flag/publicação compatível e assinatura;
  lê só metadados pequenos e página derivada. Não chama Root/fold/compositor nem
  lê JSON completo do relatório. 400 para token inválido, 409 para revisão
  alterada, 503 sem publicação/tracking; sem fallback nem zeros inventados.
- Texto excedente tem GET explícito por PK/dono/campo allowlisted, até 8192
  caracteres + lookahead, sem comprimento/contagem global ou ORM inteiro.
  Referência atual por trecho é explícita, separada da publicação; não promete
  que vários trechos de um campo mutável constituam um artefato imutável.
- Console mantém as seções existentes e oferece históricos recolhidos, página
  atual/inicial, vinte retornos e download local da página. Nenhum GET de detalhe
  extra ao abrir. JSON inicial é identificado como páginas iniciais; texto
  tem um trecho por vez. Controles PT/EN, tabelas roláveis sem sobreposição.
  Troca/fechamento aborta/descarta resposta; carregador principal agora também
  impede sobrescrita por uma wave antiga que responda atrasada.
- Migração 56 apenas metadados/triggers derivados. GC V14 limpa epochs após
  registros, protege controle global e preserva V13/tradução explícita.
- Backend SQLite/PostgreSQL: **43 aprovados, 1 ignorado/155,31s**,
  `/tmp/raijin-history-pages-and-reasons.xml`; texto **14 aprovados/12,87s**,
  `/tmp/raijin-report-text-chunks.xml`. Revalidação atual com HTTP VIEWER real,
  cursores temporais e DTO: **45 aprovados, 2 ignorados/204,63s**,
  `/tmp/raijin-history-text-current-dto.xml`. Não somar grupos sobrepostos.
- Migração/GC específica nos dois bancos: **6 aprovados/17,91s**,
  `/tmp/raijin-history-migrations-cleanup.xml`. Escala de revisão READ ONLY com
  20 mil coleções: **1 aprovado, 1 ignorado/6,63s**,
  `/tmp/raijin-history-epochs-scale.xml`; seek de PK até uma linha/<20 blocos.
  Migrações/GC SQLite: **98 aprovados, 77 ignorados/59,86s**,
  `/tmp/raijin-schema56-migrations-gc.xml` (ignorados condicionais sem PG).
- Chromium inicial: **22 aprovados/29,21s**,
  `/tmp/raijin-all-report-pagers-browser.xml`; com idioma **23/32,84s**,
  `/tmp/raijin-all-report-pagers-locale-final.xml`. Ensaios se sobrepõem.
  Um ensaio anterior foi interrompido (130) por asserções movidas indevidamente
  para fixture de promessa pendente; corrigido no teste. Revisão de tema móvel
  distinguiu tabela deliberadamente rolável de controles externos; estes devem
  caber no modal, não forçar uma tabela técnica inteira a caber sem scroll.
- Situação real: leitor público ainda não registrado. Próximos gates incluem
  objetos/amostra sem COUNT, diagnóstico por tentativa histórica, recuperação
  histórica, publicação/invalidação/comparação completa de metadados (não só
  página inicial), demais leitores e F5. Automação não iniciada.
- Resumo periódico comunicado neste ciclo: ~74%, baixa confiança; 16–32 horas
  técnicas restantes + homologação. Não é prazo garantido nem aceite de release.
- Chromium final de navegação/tema: **25 aprovados/28,87s**,
  `/tmp/raijin-report-pagers-layout-final.xml`; capturas desktop 1460×960 e
  mobile 390×844 em `/tmp/raijin-history-pager-{desktop,mobile}.png`, revisadas.
  Não substitui UX/aceite F5 da ferramenta completa. Regressão congelada em
  `17be0f4` continua ativa; essa cópia não recebe as edições desta unidade.
- Regressão congelada `17be0f4` concluída: **513 aprovados, 7 ignorados/2946,05s**,
  `/tmp/raijin-schema55-frozen-17be0f4.xml`. Não cobre as unidades posteriores
  schemas 56/57; não é aceite F5.

### Continuação F4/F3 — amostra publicada, sem COUNT ao abrir (schema 57)

- Índice mínimo de pertencimento compartilha geração, prefixo contabilizado,
  checkpoint, compensação e transação dos vetores de relatório. Sem cópias de
  chaves/corpos/estados. Progresso e estado sem reassociação não reescrevem o
  índice. Política nova identifica sua cobertura; produtor OFF permanece OFF,
  produtor habilitado usa reconstrução limitada existente, não backfill no GET.
- Até vinte IDs da mesma geração dos totais; nomes/revisões/dono só por PK
  selecionada, texto limitado, digest comum ao produtor. Estados/tamanhos do
  ledger aplicado. Nome/revisão/dono ainda não aplicado impede nova publicação,
  sem mistura/vazio fictício/fallback. Amostra é explicitamente por ID; não
  altera a ordenação das listagens completas.
- JSON publicado incorpora `object_sample`. Abrir usa um GET, sem pedir a
  página legada de objetos/COUNT. Dado publicado inválido não dispara recálculo.
  A rota não promovida preserva o comportamento antigo até o gate integral.
- Migração 57 só tabela/índice derivados vazios. Geração numérica antiga é
  reconhecida para compensar enquanto reconstrói, não como prova da amostra.
  GC por geração ganha etapa de membros limitada; GC V15 preserva V14 e traduz
  apenas posições/estados conhecidos sem reiniciar o cursor.
- Testes: **14 aprovados/321,78s** nos dois bancos,
  `/tmp/raijin-object-sample-exact-current.xml`, incluindo nomes/estados,
  reassociação, exclusão, rollback conjunto, rebuild/GC e migração sem varredura.
  Prototipagem anterior: fixture assumia objeto #7 numa wave embora fosse
  não atribuído; outra asserção recusava OFFSET 0 emitido pelo dialect SQLite
  para LIMIT. Corrigidos no teste, sem aceitar OFFSET de negócio.
- Plano PostgreSQL natural inicialmente escolhia faixa+filtro para IN do
  ledger. Corrigido para união fixa de PKs exatas nos pacotes e pontos de nome.
  Prova final READ ONLY com 20 mil objetos extras: **1 aprovado, 1 ignorado/58,51s**,
  `/tmp/raijin-object-sample-scale-exact-pk.xml`; três consultas de vinte linhas,
  sem varredura sequencial/sort/agregação/filtro removendo linhas, <200 blocos.
  Não é benchmark integral de reconstrução nem 1 vs 10 consoles.
- DTO completo/Batch após PK exata: **2 aprovados/71,24s**,
  `/tmp/raijin-sample-exact-full-batch-dto.xml`. Antes da troca de SQL, contrato
  integrado **10 aprovados/276,17s**, `/tmp/raijin-report-sample-dto-integration.xml`.
  Chromium final **27 aprovados/32,31s**,
  `/tmp/raijin-report-embedded-sample-browser.xml`, um GET e sem fallback pesado.
- Migrações/GC SQLite **98 aprovados, 77 ignorados/77,83s**,
  `/tmp/raijin-schema57-migrations-gc.xml`; cursor/contrato V14
  **1 aprovado/3,05s**, `/tmp/raijin-sample-cleanup-cursors.xml`.
  Suítes se sobrepõem. Regressão completa dos vetores ainda em execução.
- Não registrar `wave-report` ainda: diagnóstico por tentativa histórica,
  recuperação histórica, comparação/publicação integral (incluindo caudas),
  demais leitores e F5 ainda pendentes. Nenhuma mudança em main/VM/cloud.
- Vetores e protótipo da amostra: **48 aprovados/1118,11s**,
  `/tmp/raijin-report-object-sample-vectors.xml`. Execução carregou o adaptador
  anterior à PK exata/fence final; prova da compensação/política dos vetores,
  não da versão final desses detalhes. Fence quantitativo final confere geração
  E revisão antes/depois, rejeitando desconhecida/alterada mesmo na referência.
  Revalidação final da amostra em execução; não antecipar o resultado.
- Revalidação final concluída, incluindo fence, corrida simulada e escala:
  **18 aprovados, 1 ignorado/495,81s**,
  `/tmp/raijin-object-sample-final-fenced.xml`, SQLite/PostgreSQL. É a evidência
  final desta amostra, não somar com as anteriores nem chamar de aceite F5.
- Navegador final com itens malformados: **28 aprovados/44,96s**,
  `/tmp/raijin-report-sample-browser-final.xml`; sem chamada ao inventário
  quando a amostra vem publicada, inclusive no erro (nenhum fallback pesado).

### Continuação F4/F3 — diagnóstico por tentativa histórica (schema 58)

- Root mantém documento, fila coalescida e seed derivados por namespace.
  Uma unidade produz até um diagnóstico ou cinquenta IDs derivados; todos os
  IDs, EOF, erros e retentativas consomem o orçamento compartilhado. Seed
  interrompido só avança pelos IDs realmente emitidos. Sem novo scheduler,
  ativação no GET, chamada cloud ou trigger em cada objeto de transferência.
- Invalidação por revisão Batch/metadado aplicado e EOF de owner cobre late
  opt-in, correções, IDs antigos, movimentos e exclusões. Checkpoint tem
  revisão; reparo conhecido obriga reconstrução limitada, nunca startup scan.
  Protocolo/política futuros e trigger PG desabilitado permanecem protegidos.
- Cada documento mantém totais completos e dez motivos, com continuação
  assinada. Metadados/digest/dono, geração/política e revisão são verificados.
  Falha preserva publicação anterior datada/STALE. Sem relatório importado é
  ausência explícita, não confirmação zero. Parent privado exige atualização.
- Tentativas iniciais do relatório privado: dez, com keyset para o restante;
  totais não diminuem. GET histórico protegido por VIEWER e pelo fence do
  relatório lê só publicação persistida/metadados limitados/PKs de dono.
  Não carrega o JSON completo do parent, inventário, resultados ou faz fold.
- Console oferece consulta histórica explícita e somente leitura, data e
  continuidade de motivos. STALE não pagina usando um cursor antigo; explica
  o motivo. Respostas atrasadas são abortadas/descartadas em troca, fechamento
  e recolhimento/reabertura. Sem botão de operação sobre tentativa antiga.
- Migração 58 só derivados vazios. GC V16 acrescenta três tabelas após fontes
  invalidantes e remove jobs por último; preserva V15/traduz só cursores
  conhecidos. Catálogo administrativo limitado e indexado, sem COUNT global.
- Ensaios identificaram fixture que reutilizava ID existente, manifesto ainda
  declarando schema 57 e teste direto SQLite fora do wrapper transacional
  real (SAVEPOINT legado); corrigidos. A integração com relógio congelado
  revelou fila nova condicionada ao relógio do banco: corrigido no produtor,
  separando novos itens imediatamente elegíveis de retentativas com prazo,
  índices parciais e atendimento alternado. Não mascarar com alteração do clock.
- Produtor inicial nos dois bancos **28 aprovados, 2 ignorados/256,33s**,
  `/tmp/raijin-diagnostic-current-both.xml`; anterior à integração HTTP/fences
  finais. Fences/protocolo **6 aprovados/70,32s**,
  `/tmp/raijin-diagnostic-read-fences-both.xml`; prazo/fairness SQLite
  **2 aprovados, 2 ignorados/12,34s**,
  `/tmp/raijin-diagnostic-deadline-fairness.xml`. Suítes se sobrepõem.
- Migrações/GC SQLite **98 aprovados, 77 ignorados/91,70s**,
  `/tmp/raijin-schema58-migrations-gc-final.xml`; ignorados sem PG nesse comando.
  Chromium **27 aprovados/41,82s**,
  `/tmp/raijin-history-diagnosis-browser-final.xml`; capturas desktop/mobile
  revisadas, sem sobreposição e com tabelas roláveis. Não é UX/aceite F5.
- Regressão final do produtor/HTTP/índices e regressão congelada schema 57 em
  execução. Relatório público ainda não registrado. Recuperação histórica,
  comparação/publicação integral (incluindo documentos e todas as caudas),
  demais leitores e F5 continuam no plano. Nenhuma mudança em main/VM/cloud;
  automação continua aguardando o gate sequencial.
- Regressão final da unidade: **39 aprovados, 3 ignorados/412,49s**,
  `/tmp/raijin-diagnostic-final-root-reader.xml`, nos dois bancos, incluindo
  VIEWER real/rollback/escala. Probes naturais de nova fila, prazo e catálogo
  administrativo e PK de documento com 20 mil registros adicionais, sem
  sort/varredura sequencial/filtros removendo linhas e <20 blocos por consulta
  avaliada. Backoff pendente sem reservar execução antecipada:
  **2 aprovados/19,63s**, `/tmp/raijin-diagnostic-backoff-intent-both.xml`.
- DTO/clock/índices: **3 aprovados, 1 ignorado/95,76s**,
  `/tmp/raijin-diagnostic-clock-skew-dto-scale.xml`. Acesso a todas as quinze
  tentativas com página inicial de dez e compositor proibido no read:
  **2 aprovados/103,96s**, `/tmp/raijin-diagnostic-all-historical-attempts.xml`.
  Não somar suítes sobrepostas. Chromium final com falha de atualização e
  cancelamento posterior: **28 aprovados/52,04s**,
  `/tmp/raijin-history-diagnosis-browser-fault-final.xml`, substitui 27 casos.
- Resumo periódico comunicado: ~75%, baixa confiança; 15–30 horas técnicas
  restantes + homologação. Gate integral/F5 não alcançado; não é release pronta.
- Tracking final do checkpoint, inclusive revisão igual mas tracking alterado:
  **2 aprovados/17,02s**, `/tmp/raijin-diagnostic-final-seed-tracking-both.xml`,
  nos dois bancos. Catálogo/retentativa preservados sem cálculo no GET.
- Regressões congeladas concluídas: `32d8c83` **94 aprovados, 4 ignorados/600,31s**,
  `/tmp/raijin-schema58-frozen-32d8c83.xml`; `516d88c` **394 aprovados,
  5 ignorados/3373,17s**, `/tmp/raijin-schema57-frozen-516d88c.xml`. Escopos se
  sobrepõem e a revisão anterior não prova a unidade posterior. Não é F5.

### Continuação F4 — indexação incremental dos arquivos históricos

- Primitiva privada `console_archive_json`: até 8192 caracteres/512 nós por
  passo, checkpoint retomável/validado até 131072 caracteres; nenhum corpo de
  string/lista crescente é retido no checkpoint. IDs e spans preservam todas
  as ocorrências de membros, sem sobrescrever nomes repetidos. Cardinalidades
  de contêineres e comprimentos decodificados de strings calculados no produtor,
  inclusive Unicode/surrogates, não no GET. Fechamento da raiz não substitui EOF.
- Formato conhecido do Raijin: nomes até 128 caracteres/profundidade 64.
  Incompatibilidade/corrupção é erro explícito; nunca descartar campos ou
  apresentar zero. Evidência bruta deve permanecer acessível. Um nó de número
  pode terminar sem consumir o delimitador: cobrar esse trabalho ao persistir.
- Prova de fonte PostgreSQL READ ONLY com fragmentos físicos UTF-8 limitados
  e 20 mil fragmentos adicionais: **1 aprovado/4,18s**,
  `/tmp/raijin-archive-json-fragment-pk-source.xml`, PK natural, uma linha e
  <20 blocos em início/fim/fora do documento; sem sort/scan/filtro descartando
  linhas. Ainda não é a persistência nem a leitura HTTP do produto.
- Encontrado custo escondido no formato Text legado: substring de fim de
  campo UTF-8 com 9,6 milhões de caracteres cresceu de ~0,1ms para ~64ms sob
  pglz. EXTERNAL isolado também não resolveu no ensaio (~0,23→67,33ms e
  9→1220 blocos). Ambos retornavam uma linha por Index Scan. Não usar só
  formato do plano/linhas para alegar orçamento limitado de IO/CPU.
  Referência: documentação oficial PostgreSQL 16/TOAST, vinculada no runbook.
- Próxima integração precisa persistir fragmentos de tamanho fixo e versão
  de captura, vincular nós/checkpoint/cobrança ao Root, publicar só após EOF e
  preservar os arquivos originais e todas as páginas/detalhes. Conversão de
  capturas existentes terá caminho explícito/admitido, não GET/startup nem
  regravação automática de grandes colunas. Não chamar esta primitiva de
  migração concluída dos relatórios de waves.
- Sem alteração de schema/rotas/ativação neste incremento. Leitor completo,
  recuperação histórica integrada, comparação/publicação e todos os demais
  itens F1/F3/F4/F5 continuam abertos. main/VM/cloud inalterados; automação não iniciada.
- Parser final **179 aprovados/13,99s**, `/tmp/raijin-archive-json-final.xml`:
  reinício entre quaisquer fronteiras de tokens, Unicode/controles/expoentes,
  contagem de caracteres sem reter valores, corrupção/incompatibilidade e
  EOF. Em string escapada de vários MB, checkpoint <2048 caracteres/pico
  adicional tracemalloc <2 MB. Não é prova do armazenamento/Root futuro.

### Continuação F4 — fragmentos persistidos e índice de recuperação no Root (schema 59)

- Recuperação nova pode persistir a representação exata dos três arquivos já
  serializados, na mesma transação da operação, preservando os Texts originais.
  Partes físicas até 8192 caracteres, CHECK de tamanho, PK composta, SHA-256 e
  checksum encadeado. Documentos/partes são imutáveis; nova versão usa novos IDs.
  Captura opcional isolada em SAVEPOINT não cancela recuperação legada em caso
  de falha; logs persistem classe, não corpos/SQL/credenciais.
- Metadados/epoch/tracking vinculam a entrada à linha original, sem ler corpos.
  Correções e lacunas fecham o caminho antigo. Migração só estruturas vazias,
  sem conversão/enumeração de evidência. Trigger PG desabilitado e protocolo
  futuro não são revertidos. A captura não escreve projeção candidata diretamente.
- Root indexa JSON por partes físicas, valida CSV/checksums e publica os três
  arquivos atomicamente após EOF e conferência do dono/cohort/entrada aplicada.
  Checkpoint, nós e publicação compartilham a transação admitida, orçamento e
  prazo das demais lanes. Trabalho sem nó e erros também são cobrados; reserva
  de uma entidade evita starvation por progresso contínuo de cópia.
- Nova fila não depende do relógio do produtor; retentativa tem prazo/índice
  próprios. Erro/corrupção mantém último cabeçalho válido e diagnóstico pendente.
  Cabeçalho futuro não é rebaixado. Metadados/checkpoints têm tamanho limitado
  no schema/SQL; nós não contêm strings/arrays crescentes.
- GC V17 acrescenta cinco tabelas derivadas e traduz apenas posições V16
  conhecidas, preservando contratos/resultados históricos. Limpeza de namespace
  ou substituição não apaga os fragmentos canônicos nem os arquivos originais.
- Corrigidas falhas encontradas nos ensaios: materialização explícita de resultado
  SQL limitado e colisão da coluna `items` com atributo da biblioteca SQL. O
  helper de upsert usa indexação de colunas, inclusive para nomes reservados.
- Continua privado: conversão de arquivos legados, leitores paginados completos,
  comparação integral de todas as caudas/documentos e registro/promoção do
  relatório permanecem pendentes. Demais consumidores e F5 continuam abertos.
  Não habilita o segundo plano nem altera main/VM/cloud.
- Regressão SQLite de Root/migrações/GC: **134 aprovados, 82 ignorados/112,38s**,
  `/tmp/raijin-schema59-root-migrations-gc-local.xml`, antes dos CHECKs finais e
  das provas adicionais PG. Ignorados condicionais sem URL PG; não é F5.
- Fairness/clock nos dois bancos: **4 aprovados/104,96s**,
  `/tmp/raijin-archive-root-fairness-both-2.xml`. Arquivo pequeno termina sob
  tráfego contínuo com orçamento de uma entidade; não é benchmark de backfill.
- Probes das tabelas reais, CHECK físico e PG READ ONLY:
  **3 aprovados, 1 ignorado/30,19s**,
  `/tmp/raijin-archive-actual-storage-pg.xml`. Com 20 mil registros sintéticos
  adicionais, partes de início/fim, documento, filas nova/retry e catálogo usam
  índices naturais, até 21 linhas/<30 blocos e sem filtros removendo linhas.
- GC das cinco tabelas com cursor/reinício nos dois bancos:
  **2 aprovados/22,17s**, `/tmp/raijin-archive-namespace-gc-both.xml`; somente
  namespace privado removido, ativo e evidência íntegros. Suítes se sobrepõem.
- Regressão final da captura/operação de recuperação e migração/ownership nos
  dois bancos em execução. Ainda não é unidade aprovada para promoção pública.
- Regressão da unidade/captura e contrato operacional concluída:
  **354 aprovados, 2 ignorados/566,55s**,
  `/tmp/raijin-schema59-archive-final.xml`, SQLite/PostgreSQL. Inclui captura
  exata, Unicode/inteiros grandes, rollback, troca de versão, origem ausente,
  manutenção/retomada, protocolos futuros, guards e probes físicos reais.
  Os dois skips são específicos de PostgreSQL no adaptador SQLite. Esse comando
  antecede somente o ajuste final de carga ociosa e seu teste, abaixo.
- Regressão final SQLite de Root/migrações/GC: **134 aprovados,
  83 ignorados/106,41s**, `/tmp/raijin-schema59-root-migrations-gc-final.xml`.
  Migração 59 real e mudança de dono fora do cohort, nos dois bancos:
  **4 aprovados/37,34s**, `/tmp/raijin-archive-migration-owner-both.xml`.
- Lacuna do guard imutável também troca tracking; guard PG desabilitado não
  é reabilitado. Provas finais de tracking/leitura/migração:
  **8 aprovados/25,01s**, `/tmp/raijin-archive-tracking-gap-final.xml`.
- Encontrados e corrigidos mais dois casos: tabela de controle registrada mas
  sem singleton não pode impedir captura compatível; e preferência de turno
  não pode fazer seed ocioso esperar por uma revisão que só ele fará avançar.
  Instalação ociosa/ocupada e orçamento de uma entidade nos dois bancos:
  **4 aprovados/90,27s**, `/tmp/raijin-archive-idle-and-busy-liveness.xml`.
- Falha injetada depois das gravações de partes e antes da troca de referências
  faz rollback integral da versão opcional: **2 aprovados/7,17s**,
  `/tmp/raijin-archive-capture-atomic-fault-both.xml`. Operação de recuperação
  legada/normalizada e demais contratos operacionais SQLite: **312 aprovados/
  57,86s**, `/tmp/raijin-archive-operational-recovery-final.xml`.
  As suítes têm sobreposição; não somar nem chamar de aceite integral/F5.

### Continuação F4 — leitura paginada de evidência e lista privada de waves

- `console_archive_reads.View` consulta só índice/captura normalizados publicados.
  Fences de baseline/fatos, geração, versão, dono/cohort e entrada aplicada antes
  e depois; context manager obriga a conferência final no serializer consumidor.
  Sem GET de reparo, recálculo, carregamento do Text original ou chamada cloud.
- Até 50 nós por página com cardinalidade persistida, sem COUNT. Ordem e
  duplicidade preservadas; lookup por nome aplica última ocorrência como no
  legado. Continuação verifica cobertura/itens faltantes; não transforma lacuna
  em fim do histórico. Posições internas ainda não são tokens HTTP/autorização.
- Spans pequenos com decodificação limitada, tipo/comprimento conferidos; valores
  grandes não são cortados e apresentados como completos. Leitura bruta até
  8192 caracteres/duas partes físicas, cache LRU de quatro partes. Preserva
  Unicode, inteiros acima de 2^53 e JSON/CSV completos mediante páginas.
- Serializer privado da lista de waves usa apenas contadores históricos
  necessários, sem JSON integral; mantém DTO, SUPERSEDED, ações e bloqueio de
  exclusão. `ARCHIVE_PENDING` preserva publicação anterior datada, sem falso
  zero/erro exponencial. Índice pronto/removido acorda o painel dentro do Root.
- Não altera schema (59), não registra o relatório completo, não promove flags
  nem muda main/VM/cloud. Rotas/cursors assinados/UX de arquivos, conversão
  legada, materialização paginada de grupos grandes e demais itens/F5 pendentes.
- Regressão congelada `f7c1f61` concluída: **575 aprovados, 2 ignorados/1075,96s**,
  `/tmp/raijin-schema59-frozen-f7c1f61.xml`. Captura/indexação, Root,
  migrações/GC e contrato operacional; não cobre a integração posterior desta
  seção. Suítes parciais do novo leitor em validação, sem antecipar gate integral.
- Resumo periódico comunicado: ~75%, baixa confiança; estimativa 15–30 horas
  técnicas restantes + homologação. Ainda não é atualização completa pronta.
- Leitores nos dois bancos: **26 aprovados/323,73s**,
  `/tmp/raijin-archive-reads-final.xml`; integração/contexto e preservação:
  **8 aprovados/108,85s**, `/tmp/raijin-archive-consumer-current.xml`, sobreposta.
  Cobre JSON/CSV/Unicode, inteiros grandes, paginação completa/duplicidades,
  lacunas, geração/captura/publicação, corrupção e serializer real sem Texts.
- Probes reais PG READ ONLY com 40 mil nós adicionais: **1 aprovado,
  1 ignorado/27,95s**, `/tmp/raijin-archive-reader-real-index-scale-2.xml`.
  Ordenação de objetos ajustada ao prefixo existente (posição nula + ID),
  dispensando sort, nova DDL ou hints. Três probes com índices naturais,
  até quatro linhas/<30 blocos e sem filtros descartando linhas. Não é F5.
- GET após promoção LOCAL validada consulta apenas snapshot final, sem árvore,
  Texts originais, inventário ou writes: **2 aprovados/24,60s**,
  `/tmp/raijin-archive-promoted-wave-reader.xml`, nos dois bancos.
- Regressão ampliada esbarrou na restrição do executor, não num resultado de
  aplicação: `asyncio.to_thread`/epoll reproduzido isoladamente no sandbox e
  aprovado fora dele em **2,18s**, `/tmp/raijin-async-header-unsandboxed.xml`.
  Processo local identificado foi interrompido explicitamente (35 aprovados,
  suíte incompleta). Refazer fora dessa restrição, sem remover teste nem alterar
  produto para contornar o executor. main/VM/cloud permanecem inalterados.

### Continuação F4 — páginas decodificadas de textos históricos grandes

- `View.text` acessa até 8192 caracteres brutos de partes físicas limitadas,
  sem reter o valor crescente. Fronteiras preservam escapes e pares Unicode,
  inclusive UTF-16 escapado; contador decodificado é validado contra o índice.
  Mantém conteúdo completo mediante continuação, não trunca texto como valor
  definitivo nem usa o Text original para contornar um escalar grande.
- Continuação interna guarda posição bruta/contagem decodificada. Não é token
  HTTP/autorização: ainda precisa assinatura/vínculo a nó/publicação nas rotas
  e UX futuros do relatório arquivado. Não registra/promove o relatório.
- Texto grande, escapes/Unicode e entradas inválidas nos dois bancos:
  **6 aprovados/72,62s**, `/tmp/raijin-archive-string-pages-prototype.xml`.
  Fronteiras de tokens em resoluções 12–31, casos determinísticos e equivalência
  com json.loads: **1 aprovado/3,37s**,
  `/tmp/raijin-archive-string-token-boundaries.xml`. Esta última é primitiva
  pura, não prova de banco/HTTP. Não somar com regressões sobrepostas.
- Regressão ampliada congelada em `df57a83` em andamento fora da restrição
  diagnosticada. Schema 59, main/VM/cloud e gate sequencial permanecem intactos.

### Continuação F4 — composição privada do relatório preservado

- Compositor privado lê a evidência arquivada, não o estado atual dos objetos
  reassociados/tarefas alteradas. Preserva DTO/contadores, SUPERSEDED, recuperação
  e amostra preservada; sem Texts originais, inventário, COUNT ou chamadas cloud.
- Até 2048 nós/um milhão de bytes de saída; prévias pequenas com descritores
  de caudas/textos completos. Não confundir descritor interno com cursor HTTP:
  assinatura, rotas/UX, comparação de todas as caudas e publicação continuam
  obrigatórias antes de registrar/promover `wave-report`.
- Prazo vem da unidade Root, vinculado à transação (não à conexão reciclada
  pelo pool); fora dela, dois segundos por padrão. Erro/orçamento não publica
  frame parcial nem inventa zero. Ramo privado evita até campos ORM longos da
  wave quando só precisa da evidência preservada.
- Captura de recuperação chama `_calculate_wave_report`, explicitamente
  operacional/completa, separada da futura resposta HTTP cacheada/paginada.
  Não permite que a promoção do leitor reduza a evidência salva por uma escrita.
  Cursores operacionais salvos não são reutilizados como navegação atual;
  evidência bruta permanece imutável e acessível ao futuro leitor completo.
- Regressão congelada `df57a83`: **155 aprovados, 3 ignorados/920,23s**,
  `/tmp/raijin-archive-readers-frozen-df57a83.xml`, fora da limitação assíncrona;
  não cobre o compositor posterior. Captura sem entrada pública: **2 aprovados/
  6,97s**, `/tmp/raijin-recovery-no-public-report.xml`. Regressão operacional
  e primitiva de strings: **313 aprovados/57,04s**,
  `/tmp/raijin-operational-report-entrypoint-regression.xml`.
- Fundamento Root com prazo vinculado à transação: **30 aprovados/15,30s**,
  `/tmp/raijin-root-deadline-context-baseline.xml`. Prova de não reutilização
  de cursor antigo/evidência intacta nos dois bancos: **2 aprovados/34,55s**,
  `/tmp/raijin-saved-operational-cursor-isolation.xml`. Suítes se sobrepõem.
- Comparação do DTO real revelou referência PG mantendo transação de leitura
  aberta antes do bootstrap/DDL explícito; fixture passou a encerrar essa
  transação. Não foi necessário afrouxar lock timeout nem alterar o produto.
  Validação final do compositor/prazo nos dois bancos em execução. Ainda não
  fecha relatório público nem F4/F5; schema 59, main/VM/cloud inalterados.
- Compositor/prazo final: **14 aprovados/218,21s**,
  `/tmp/raijin-saved-report-shared-deadline-final.xml`, nos dois bancos. Compara
  integralmente DTO de recuperação real quando cabe inteiro; preserva caudas
  de coleções/textos grandes e dados salvos apesar de mutação de tarefa atual.
  Valida prazos, limites, conexões recicladas e cursores operacionais antigos.
  Regressão do relatório privado atual/Batch: **45 aprovados, 1 ignorado/1044,90s**,
  `/tmp/raijin-report-entrypoint-private-regression.xml`; não cobre por si só a
  paginação posterior nem representa aceite F5.

### Continuação F4/F3 — páginas assinadas da evidência preservada

- Cursores vinculam protocolo/política, namespace/geração, wave/dono, identidade
  dos documentos/índice e geração da assinatura; não expiram por progresso de
  outra transferência. Envelope estrito até 2048 caracteres, sem chave secreta.
  Rota VIEWER exige publicação pai sem carregar o corpo; SELECT-only, dez linhas
  por página/trechos até 8192 caracteres brutos, orçamento e identidade finais.
- UX histórica independente dos históricos operacionais, com navegação explícita
  de listas e textos aninhados, uma página visível, vinte referências de retorno
  e catálogo limitado. Abrir não busca caudas. Aborta e descarta respostas
  obsoletas; conflito mantém a evidência anterior e exige reabrir, sem recálculo.
- Amostra preservada usa ordem do manifesto, sem consulta de objetos atuais.
  Downloads da prévia e de páginas são rotulados como parciais; não mascaram
  a pendência do JSON/manifesto integral. Não registrar/promover `wave-report`
  antes da entrega integral, normalização legada admitida e comparação completa.
- Compositor+paginação: **26 aprovados/360,58s** nos dois bancos,
  `/tmp/raijin-signed-saved-report-both.xml`. Autorização/fences: **5 aprovados,
  1 ignorado/76,23s**, `/tmp/raijin-signed-archive-auth-fences.xml` (VIEWER real
  em PostgreSQL). Sobreposição entre suítes, não somar. Chromium: **45 aprovados/
  48,90s**, `/tmp/raijin-saved-archive-ux-regression.xml`; navegação salva e
  regressão dos controles operacionais, conflitos/cancelamento, desktop/mobile
  inspecionados. Sintaxe de 21 scripts inline/20 assets válida no Chromium.
  Envelope/rotas finais: **19 aprovados, 1 ignorado/365,80s**,
  `/tmp/raijin-signed-archive-pages-final.xml`. Comparação de coleções aninhadas,
  textos e objetos além da amostra (inclusive nome extenso): **2 aprovados/
  72,27s**, `/tmp/raijin-saved-archive-whole-nested-and-objects.xml`, dois bancos.
  Não é aceite UX/comparação da aplicação inteira nem F5.
- Schema permanece 59; desenvolvimento somente na feature. main/VM/cloud
  inalterados, automação CSV/PAR não iniciada, plano integral continua ativo.

### Continuação F4 — arquivos originais integrais, sem acumular em memória

- Controles assinados dos três arquivos preservados e rota VIEWER com barreira
  da publicação pai. Nomes `saved-report.json`, `saved-objects.json` e
  `saved-manifest.csv` distinguem a captura original das prévias e do DTO atual;
  o status interno pode ser anterior à recuperação, explicitado na interface.
- Download usa somente fragmentos canônicos já persistidos: partes de até
  8192 caracteres/32768 bytes e conexão curta liberada antes de enviar cada
  trecho. PostgreSQL somente-leitura, timeout SQL 2s/lock 250ms por transação,
  sem alterar settings persistentes. Nenhum inventário/blob original/cloud.
- Content-Length exato; verifica SHA/tamanho por parte e cadeia/totais antes
  de liberar a última. Falha produz stream incompleto, não arquivo truncado
  declarado como completo. Identidade admitida imutável sobrevive ao progresso
  Root. GC de namespace não remove esses insumos; nova retenção deve preservar
  downloads em curso. Arquivo vazio não consulta partes; Range não suportado.
- Chromium: **47 aprovados/46,04s**,
  `/tmp/raijin-saved-files-and-pages-ux-final.xml`. Backend/locks/autorização:
  **11 aprovados, 2 ignorados/172,81s**,
  `/tmp/raijin-saved-archive-files-final.xml`: bytes exatos, integridade/arquivo
  vazio, identidade estável, pool liberado, locks reais com timeout e HTTP
  VIEWER. Além de SELECTs, somente política local de transação. Composição/
  cursores: **34 aprovados/442,29s**,
  `/tmp/raijin-saved-report-with-file-controls-regression.xml`, código `17b3ad9`.
  Suítes se sobrepõem, não somar nem extrapolar para F5. Corpo ASGI validado em
  PostgreSQL; a fixture
  SQLite em memória é restrita à thread e seus chunks são testados síncronos.
- Isso entrega leitura de arquivos **já preservados**, não exportações novas
  geradas do inventário/relatório atual. Conversão legada, publicação/comparação
  integral da família, outros consumidores e F5 permanecem pendentes. Não
  registra/promove `wave-report`; schema 59 e somente feature, sem main/VM/cloud.

### Continuação F4 — conversão explícita dos históricos legados

- `inspect-recovery-archive`/`normalize-recovery-archive` por `--wave-id` exato,
  sem enumerar/converter ao abrir tela ou iniciar API. Inspeção/admissão usa
  tamanhos UTF-8 por PK; só após limite positivo lê os três Texts uma vez.
  Originais permanecem intactos e publicação dos três heads é atômica, incluindo
  notificação da inbox. Checkpoint por wave: rollback integral antes do commit;
  repetição depois dele usa só metadados, não duplica a captura.
- Limite padrão 16 MiB de entrada, não RSS; custo extra de Unicode/driver/PG é
  explícito no runbook. Guard de prazo por partes/lotes. Root mantém seu próprio
  orçamento; janela administrativa maior só por `--archive-budget-seconds`
  (.01..900s), confirmada e dimensionada. Não ajustar memória/paralelismo global.
- Normalizadores são serializados e admitidos na barreira de manutenção. Prende
  só a captura histórica, confere dono/revisão sem prender a wave operacional.
  Falha/reparent/prazo não publica versão parcial. Protocolo futuro/referência
  parcial não é sobrescrito. `rebuild-recovery-archive` explícito refaz espelho
  V1 a partir do original, preservando todos os artefatos antigos.
- Não cria scheduler/worker/DDL ou habilita flags/cohort. Entrada normalizada
  não equivale a relatório publicado: Root ainda valida EOF/índices sob orçamento.
  Rotina não interfere em restores, transferências, pausas ou parâmetros.
- Conversão/CLI/reconstrução e administração: **151 aprovados, 4 ignorados/
  68,56s**, `/tmp/raijin-legacy-normalize-and-rebuild-final.xml`. SIGKILL real
  do filho de teste: **3 aprovados, 1 ignorado/13,25s**,
  `/tmp/raijin-legacy-converter-process-crash.xml`: rollback/lock liberado e
  manutenção conservadoramente pendente, sem reaper por heartbeat.
- Admissão real com 2000 outras capturas e Texts TOAST 1/16/32 MB: uma linha por
  PK, três blocos nos três tamanhos, sem forçar plano. Conversão de 8443915 bytes
  em 0,7689s, pico incremental Python 42247943 bytes; não é RSS nem resultado
  da VM. **2 aprovados, 2 ignorados/13,71s**,
  `/tmp/raijin-legacy-normalizer-resource-measurements.xml`. Suítes sobrepostas,
  não somar; detalhes/limites/comandos somente para janela R03 no runbook.
- Regressão ampliada de captura/indexação/composição/gerações: **123 aprovados,
  2 ignorados/781,58s**,
  `/tmp/raijin-legacy-conversion-capture-generation-regression.xml`.
  Rodada final da conversão, incluindo SIGKILL/TOAST/memória/flags finais:
  **83 aprovados, 6 ignorados/79,80s**,
  `/tmp/raijin-legacy-normalization-all-final.xml`; sobreposição, não somar.
  Não fecha leitor `wave-report`, outros consumidores, artefatos gerados ou F5.
  Schema 59, somente feature; main/VM/cloud inalterados, automação não iniciada.

### Continuação F4 — comparação integral independente do relatório preservado

- `console_archive_reference` verifica os originais admitidos contra os arquivos
  fragmentados, todo o índice e o DTO limitado. Valores esperados usam stdlib e
  caminhada estrutural independente, nunca o parser/fold do produtor como
  oráculo. Inclui nós fora da prévia, EOF, tipos exatos, membros JSON repetidos,
  arquivos byte a byte/hash/cadeia e Unicode nas fronteiras.
- Executa e compara **todas as continuações reais**, inclusive caudas aninhadas
  reveladas só por páginas seguintes. Confere valores/controles/progresso/EOF;
  adulterar uma continuação não passa só porque a primeira página está correta.
  Mantém páginas pequenas, profundidade limitada e candidato até 1 MB; originais
  e escalar individual ainda exigem a admissão/margem de memória explícitas.
- `compare-recovery-report --wave-id N --confirm` é administração, não GET nem
  promoção. Compartilha admissão de bytes/janela e lock com conversão, participa
  da manutenção, usa RR/READ ONLY e uma nova conexão para verificar a referência
  depois. `read_originals` compartilhado mantém uma única leitura dos três
  Texts após admissão; recusa não os lê nem compõe. Não varre inventário vivo.
- Sem candidato fornecido: `PRIVATE_SERIALIZER`, não alegação de publicação.
  Candidato fornecido: `PROVIDED_CANDIDATE`, sem substituí-lo pelo produtor.
  Prova liga SHA-256 ao DTO destacado efetivamente comparado e stamp imutável;
  mudanças de evidência/dono/guard/assinatura invalidam a prova. Diagnósticos
  só contêm códigos fixos, nunca conteúdos históricos ou tokens/chaves.
- `MATCH`/exit 0 não habilita nada; `MISMATCH` e `BUSY`/exit 3;
  `ADMISSION_REQUIRED`/exit 2. Sempre `promoted=false`. Relatório corrente,
  publicação/gate da família inteira, consumidores da auditoria F4, artefatos
  gerados e F5 continuam abertos. Schema 59, somente feature; automação parada.
- A rodada com rastreamento SQL administrativo confirmou leitura original
  única e ausência de consultas a objects/queue/tasks/attempts:
  **2 aprovados/22,05s**, `/tmp/raijin-reference-sql-trace-final.xml`.
- Rodada integrada do comparador/comandos/DTO da recuperação real:
  **80 aprovados, 1 ignorado/629,02s**,
  `/tmp/raijin-archive-independent-reference-final.xml`. Corrida RR entre duas
  conexões é coberta em PostgreSQL e ignorada no SQLite. Inclui adulterações
  de prévias/arquivos/índices/continuações, Unicode e hash do candidato destacado.
  Regressão da admissão compartilhada com o conversor: **83 aprovados,
  6 ignorados/79,47s**, `/tmp/raijin-archive-shared-admission-regression.xml`.
  Conjuntos se sobrepõem; não somar nem declarar regressão integral/F5.
- Resumo de acompanhamento: **~75%**, baixa confiança; estimativa revisada
  **20–35 horas técnicas + homologação**. A validação e integração completas
  dos relatórios exigem mais trabalho que a previsão anterior. Não pronto
  para atualização de produção.

### Continuação F4 — indicação de nova tentativa sem consultar tarefas vivas

- O cabeçalho privado passa a ler faixas reservadas READY/RUNNING, com o mesmo
  limite por faixa/pacote e erro explícito de corrupção/excesso. Produz os
  contadores de tarefas pendentes e de restore pendente na própria wave.
- O relatório corrente usa esses números em `can_retry_evidence`, eliminando
  duas consultas diretas ao histórico de tarefas. Preserva a distinção legada:
  diagnóstico comum considera qualquer tarefa pendente; reaprovação considera
  só SUBMIT_BATCH_RESTORE/POLL_RESTORE. Tarefa de outra wave não interfere.
  Não altera validação de comandos, política de restore ou processamento.
- Prova de revisão aplicada: mudança pendente não altera o indicador até o
  Root consumi-la; depois ele avança sem consulta síncrona ao histórico.
  **2 aprovados/72,42s**, `/tmp/raijin-report-hint-applied-revision.xml`.
- Matriz de tipos/estados e ambos os diagnósticos comparada com o DTO legado
  completo, mais seeks das quatro faixas: **22 aprovados/572,98s**,
  `/tmp/raijin-report-pending-task-hints.xml`. EXPLAIN PostgreSQL real com
  10000 dimensões de tentativas não usadas, sem forçar plano; nenhuma consulta
  de tarefas vivas na composição. Testes locais dos dois bancos; não é F5.
- Não registra/promove a família pública. Próximos requisitos do relatório
  corrente incluem comparação integral/publicação e verificação dos limites
  dos campos textuais da wave/amostra de falhas; não assumir que LIMIT de IDs
  limita o tamanho de Texts. F4/F5 e automação permanecem no estado anterior.

### Continuação F4 — metadados limitados da wave e acesso ao motivo completo

- `console_wave_report_metadata` seleciona escalares explícitos por PK e apenas
  a data de discovery da source; retira o ORM Wave/Source do compositor corrente.
  Confere namespace/cohort/prazo. Não carrega completion_estimate_json nem Texts
  completos como efeito lateral de uma relação. Não é um produtor de GET.
- Motivo da reaprovação: prévia 2048 + lookahead, sem length integral nem tamanho
  total inventado. Metadado `history_pages.waves` de um registro indica
  `{truncated:true,preview_chars:2048}` e oferece trechos atuais explícitos de
  até 8192. Campo original e serializador operacional/legado permanecem completos.
  VARCHAR malformado falha fechado; não é corte silencioso de outros metadados.
- Texto completo reutiliza a rota VIEWER/barreira de publicação/cohort, com
  allowlist de um campo e identidade da mesma wave. Não enumera waves nem as
  inclui na captura de históricos. Texto por trecho segue atual, não exportação
  imutável: PK/limite de resposta não comprovam custo constante de todo offset
  de Text. Jobs/artefatos completos continuam requisito distinto, ainda aberto.
- UX sem fetch inicial; leitura explícita datada, identificação de prévia/JSON
  parcial, cancelamento/late response, validação de identidade e HTML escapado.
  Inspeção das capturas desktop/mobile levou a corrigir o estilo global de tabela
  mobile para não recortar o botão do motivo. Outros históricos mantêm scroll.
- Metadados/trechos/escopo/prazo/auth e plano PostgreSQL natural com mais 10000
  waves/2000 sources: **36 aprovados, 2 ignorados/40,16s**,
  `/tmp/raijin-wave-metadata-text-final.xml`. Provas particulares de PG/SQLite
  só são atribuídas ao banco aplicável. Composição corrente completa, motivo
  longo e comparação legada: **6 aprovados/159,29s**,
  `/tmp/raijin-wave-text-full-compositor.xml`.
- Regressão com Batch importado, mais de dez tentativas e cauda longa de tarefas:
  **8 aprovados/264,58s**,
  `/tmp/raijin-wave-metadata-history-diagnostic-regression.xml`. Sem fold legado
  na composição, preservando totais e polling fora da primeira página.
- Chromium congelado: **56 aprovados/57,91s**,
  `/tmp/raijin-wave-metadata-ux-frozen.xml`. Capturas locais inspecionadas, não
  aceite F5; resultados sobrepostos, não somar. Schema 59, só feature.
- Não registra/promove a família nem altera processamento. Próxima unidade:
  limitar os Texts da amostra de falhas mantendo evidência e acesso completos,
  fechar comparação/publicação do relatório corrente e depois os consumidores
  restantes da auditoria F4. Main/VM/cloud e automação permanecem inalterados.

### Continuação F1/F4 — insumo canônico completo para falhas (schema 60)

- `console_failure_codec`: identidade SHA-256 do JSON canônico completo com a
  regra de agrupamento legada, não da prévia. Mantém campos desconhecidos e
  caudas. Prévia explicitamente parcial com orçamento de valores/nós/estrutura,
  descritores e checksum; pacote <=64 KiB. Extração legada apenas fatorada,
  sem mudar o agrupamento que a console ainda utiliza.
- `console_failure_artifacts`: fragmentos imutáveis de até 8192 caracteres,
  hashes/cadeia, versão/pertencimento e troca atômica de head por item. Conteúdo
  original preservado; reconstrução gera outro artefato. GC de namespaces não
  possui essas tabelas. Revisões por item são metadados, nunca cópia de Text
  por trigger; filtros evitam corpo em progresso ordinário fora de FAILED.
  Não há linha de revisão compartilhada por wave nas transações dos workers,
  para não introduzir contenção/deadlock entre itens de fila independentes.
- Schema/manifesto 60: somente instalação vazia e guards; sem backfill/leitura
  de originais, mudança de flags, pausas ou processamento. Protocolo futuro e
  guarda desabilitada não são contornados. Status explicita que a normalização
  automática ainda não foi ligada.
- CLI `normalize-failure-evidence`/`rebuild-failure-evidence` por `--item-id`
  confirmado, sem expansão. Admissão de entrada padrão 16 MiB/2s, não RSS;
  originais lidos uma vez após tamanho, com checkpoint atômico/rollback.
  Janela/bytes maiores somente explícitos/dimensionados em R03. Participa da
  manutenção e serializa por advisory lock com o ponto interno futuro do Root.
  Esse ponto exige transação/prazo/contexto ativo e teto fixo 64 KiB; item grande
  fica pendente sem trazer os corpos. Não é uma chamada de GET ou de startup.
- Unidade/migrações: **128 aprovados, 1 ignorado/124,34s**,
  `/tmp/raijin-failure-schema60-frozen.xml`. Inclui captura multi-MB, identidades
  diferentes com a mesma prévia, JSON equivalente com layout diferente,
  imutabilidade, retry/rebuild/rollback, manutenção, candidata e estado original
  preservado. Concorrência real de itens independentes é coberta em PostgreSQL
  e ignorada no SQLite; não há linha quente compartilhada por wave.
- Rodada final com cohort físico e trava compartilhada: **85 aprovados,
  1 ignorado/35,35s**, `/tmp/raijin-failure-canonical-scope-final.xml`.
  Texto fora do piloto não é lido pelo capturador interno. Regressão da fundação
  (Root/contexto/limpeza/agrupamento): **187 aprovados/386,70s**,
  `/tmp/raijin-failure-storage-foundation-regression.xml`. Contrato final do
  Root/legado: **34 aprovados/46,45s**, `/tmp/raijin-failure-final-root-contract.xml`.
  Conjuntos sobrepostos, não somar nem tratar como F5/regressão integral.
- Ainda falta o produtor de grupos limitado/retomável no Root, integração dos
  insumos aplicados, paginação/entrega integral autenticada e comparação completa
  antes da troca de `failed_queue_sample` e promoção do relatório. Não confundir
  armazenamento pronto com esse consumidor fechado. Demais F4/F5 permanecem
  abertos; só feature, sem VM/cloud/main, automação não iniciada.
- Resumo periódico: **~75%**, estimativa mantida **20–35 horas técnicas +
  homologação**, baixa confiança. Base canônica ainda não equivale ao produtor
  de grupos integrado; não pronto para atualização.

### Continuação F1/F4 — grupos de falhas em lotes no Root (schema 61)

- Produtor privado `console_failure_groups`: amostra dos últimos 1.000 FAILED,
  referência canônica completa, grupos pela assinatura integral, representante
  e cinco IDs descendentes. Manifesto <=256 KiB com hash/versão/data congelados;
  staging/cursor por lote e head atômico. Novos eventos solicitam o próximo
  ponto sem invalidar o já congelado; preservar último resultado em falha.
- Root compartilha limite de entidades/prazo entre normalização pequena,
  agrupamento, enrollment, GC e os produtores já existentes. Uma seleção fixa
  de metadados prepara vários itens por lote; cada captura canônica tem seu
  próprio savepoint para um item grande/ocupado não descartar os anteriores.
  Entrada >64 KiB não é lida; job informa `blocked_item_id`/ADMISSION_REQUIRED
  e aguarda a operação administrativa explícita por item, com backoff.
- Root usa FOR SHARE SKIP LOCKED em FAILED, evitando inversão de locks entre
  inbox e writer da fila. Revisão opaca aplicada permite distinguir mudança
  apenas de Text de mudança só de prioridade. Status ordinário da wave não
  reagrupa evidência inalterada. Candidata não normaliza domínio compartilhado.
- Paginação privada indexada <=10 grupos, prévia delimitada e referência
  imutável vinculada a item/wave/source. Leitura não consulta Texts originais,
  não cria trabalho e recusa geração substituída/pertencimento incompatível.
  Contrato GC V18 inclui só cinco tabelas derivadas; canônicos ficam protegidos.
  Migração V17 explícita preserva cursores, DONE e versões desconhecidas.
- Produtor segue a habilitação explícita dos vetores do relatório, OFF por
  padrão. Reativação reenumera as waves para cobrir alterações ocorridas
  enquanto estava desligado. Readiness da reconstrução considera jobs em
  backoff e guards de evidência, não somente tarefas executáveis agora.
- Cerca da candidata considera a inbox canônica dos IDs selecionados mesmo
  antes do espelhamento, sem consumir a inbox pela candidata nem bloquear por
  tráfego alheio. Enrollment faz merge de três páginas indexadas/limitadas
  (fatos/heads/jobs) para alcançar tombstones de waves removidas no intervalo OFF.
- Evidências terminais locais: **123 aprovados, 2 ignorados/542,39s** na base
  de grupos/canônicos/codec/CLI (`/tmp/raijin-failure-groups-schema61-final.xml`);
  **201 aprovados/527,18s** em migrações/lifecycle
  (`/tmp/raijin-failure-groups-migrations-lifecycle-final.xml`). Ambos os bancos;
  os dois ignorados são testes de row locks PG no SQLite. Sem ensaio F5/VM.
- Ajustes posteriores complementados por **8 aprovados/95,61s** em orçamento,
  reativação e diagnóstico (`/tmp/raijin-failure-groups-final-fairness.xml`),
  **6 aprovados/57,97s** em cerca de espelhamento/ponto congelado
  (`/tmp/raijin-failure-groups-final-mirror-fence.xml`) e **8 aprovados/97,93s**
  no enrollment final/tombstone/orçamento
  (`/tmp/raijin-failure-groups-final-enrollment.xml`), nos dois bancos.
  Root/contexto/vetores/legado somente SQLite: **56 aprovados,
  21 ignorados/126,54s** (`/tmp/raijin-failure-groups-root-regression-sqlite.xml`).
  Conjuntos sobrepostos; não somar. Protótipo corrigiu sombra no diagnóstico,
  isolamento de advisory locks dos testes e cadeia histórica simulada do GC;
  as rodadas citadas são terminais após as respectivas correções.
  Nenhuma execução em VM/cloud ou alteração de main.
- Ainda falta vincular/publicar/comparar o relatório inteiro no mesmo ponto e
  oferecer continuações/arquivo completo com autorização do pai. Não substitui
  `failed_queue_sample` nem registra/promove `wave-report` nesta unidade.
  Restante F1/F3/F4/F5 e automação sequencial continuam no escopo anterior;
  não declarar release pronta nem aumentar o percentual por primitivas privadas.

### Continuação F1/F4 — relatório corrente congelado com as falhas (schema 62)

- `console_wave_report_frames` congela o DTO corrente completo no instante do
  manifesto de falhas e publica pai/página inicial/heads no mesmo commit.
  Contadores ou metadados mais novos não completam grupos antigos. Snapshot
  preserva `data_as_of`/data congelados mesmo que publicado depois; falha na
  última escrita mantém o pai e os grupos anteriores. O último pai completo
  pina seus grupos enquanto um staging novo avança ou não produz um frame.
- Política opaca exclusiva do builder Root: previews 512 caracteres,
  10/2/10/10 registros nas quatro coleções, duas razões e cinco grupos de falhas
  na abertura. Caudas mantidas por cursores/textos; o cursor de razões sai após
  a segunda, sem pular as razões 3–10. Amostra de objetos continua até vinte.
  Esqueleto <=1,6 milhão/caracteres ASCII serializados, pai <=2 milhões; excesso
  bloqueia em vez de omitir. Serializer padrão/recovery continuam integrais.
- OFF e interno por padrão, sem nova CLI/rota de ativação pública. Intenção
  clonada à candidata e protocolo futuro protegido. Três tabelas derivadas,
  migração vazia/idempotente, cleanup V19 via tradução V18 explícita. Root único,
  sob manutenção/orçamento já existentes. Nenhuma carga automática na migração.
- Hooks agendam mudanças relevantes sem montar DTO; escalar de discovery
  completo aplicado evita recalcular por configuração irrelevante. Sweep
  solicitado/coalescido não reinicia o cursor corrente, e acorda o produtor
  ocioso. Exclusão/reparent após congelar descarta o ponto inválido e permite
  processar o sucessor, sem deadlock lógico por proprietário antigo.
- Provas: **27 aprovados/284,19s** no núcleo
  (`/tmp/raijin-wave-report-frames-final-core.xml`); **6/80,36s** em invalidação
  (`/tmp/raijin-wave-report-frames-final-invalidation.xml`) e **6/83,80s** em
  ownership (`/tmp/raijin-wave-report-frames-final-ownership.xml`), ambos DBs.
  Migrações/lifecycle: **213 aprovados/468,50s**
  (`/tmp/raijin-wave-report-frames-schema62-lifecycle.xml`); contratos padrão/
  metadados/históricos SQLite: **69 aprovados, 31 ignorados/132,62s**
  (`/tmp/raijin-wave-report-frames-default-contract.xml`). Sem somar conjuntos,
  extrapolar ignorados ou alegar F5. Regressão de grupos: **44 aprovados,
  1 ignorado/466,07s** (`/tmp/raijin-wave-report-frames-group-regression.xml`),
  ambos DBs; ignorado de row locks PG no SQLite. Invalidação por diagnóstico
  Batch derivado sem modificar a tentativa, mais repetição de exclusão:
  **4 aprovados/48,82s**
  (`/tmp/raijin-wave-report-frames-final-derived-dependency.xml`), ambos DBs.
- Publicador Batch solicita atualização do pai após mudar seu diagnóstico;
  correção só de resultados não deixa um frame permanentemente antigo.
- O GET normal não foi trocado: família `wave-report` ainda não registrada,
  compositor salvo continua separado. Próximo: contrato/publicação/comparação da
  família inteira, tokens/endpoints de falhas e arquivo completo autorizados
  pelo pai, UX e promoção. Restante F1/F3/F4/F5 continua aberto; automação parada.
- Resumo periódico comunicado: **~75%**, **20–35 horas técnicas + homologação**,
  baixa confiança. Main/VM/cloud inalterados; nada pronto para atualizar ainda.

### Continuação F4/F3 — detalhes assinados e arquivos completos das falhas

- `failure_pages.protocol=2` vincula página/arquivo ao pai publicado e ao mesmo
  namespace, geração Root, wave/source, versão/data e amostra. Referências HMAC
  de até 2.048 caracteres separam o propósito de página/arquivo. O pai emite os
  descritores na mesma transação de publicação; grupo novo independente não
  invalida a geração antiga ainda pinada por esse pai.
- Dois GETs autenticados, sujeitos à promoção/cobertura do relatório: páginas
  por seek de até dez grupos e download do JSON canônico integral. GET não lê
  Texts operacionais/corpo do pai, não agrega, normaliza ou dispara cálculo.
  Troca do pai exige reabertura; ausência de publicação continua `503`.
- Download mantém tamanho decimal exato, hash/cadeia/partes e `Content-Length`.
  Cada parte usa conexão read-only curta, fechada antes do yield; último trecho
  só é entregue após verificar tamanho, cadeia e SHA-256 integral. O arquivo
  admitido não muda quando o Root publica outro pai. Campos desconhecidos e
  caudas grandes continuam no arquivo, mesmo com prévia explicitamente parcial.
- Componente `wave-report-failure-pages.js`: contexto/data da amostra, até cinco
  grupos iniciais, navegação somente manual, cache limitado, links locais
  autenticados e validação de descritores. Fechar/recolher/trocar a tela aborta
  e descarta respostas tardias. Totais não mudam ao paginar. Compatibilidade da
  renderização legada mantida; conferência de desktop/celular sem sobreposição
  ou scroll horizontal. Teste com a abertura real comprova uma única consulta.
- Sem DDL, schema continua 62. Contrato privado anterior é recusado até
  reconstrução explícita `configure(enable=True, rebuild=True)` pelo caminho
  administrativo admitido; nada inicia backfill em GET/startup. OFF por padrão,
  sem registrar/promover a família `wave-report` nesta unidade.
- Evidência inicial: **17 aprovados, 1 ignorado/211,67s**
  (`/tmp/raijin-failure-details-initial.xml`), ambos DBs; o ignorado ASGI/SQLite
  é coberto por ASGI/PostgreSQL real. UX/regressão: **72 aprovados/81,31s**
  (`/tmp/raijin-failure-pages-ux-regression.xml`); abertura real adicional:
  **1 aprovado/0,81s**, `/tmp/raijin-failure-pages-wrapper-browser.xml`.
  Barreiras finais/endpoints/reconstrução explícita e payloads inválidos:
  **17 aprovados/143,29s**, `/tmp/raijin-failure-details-final-fences.xml`, ambos
  DBs. Regressão completa dos frames após a mudança: **35 aprovados/413,36s**,
  `/tmp/raijin-failure-details-parent-regression.xml`, ambos DBs. Não é aceite
  integral F5 nem prontidão para release. As provas se sobrepõem e não devem ser
  somadas. As falhas intermediárias eram seleção incorreta de fixture com duas
  waves e avaliação automática de uma função no teste Chromium; foram corrigidas
  e repetidas nas rodadas finais acima.
- Próximo gate: integrar/publicar/comparar a família completa (corrente e
  preservada), concluir consumidores restantes, ensaios F1/F3/F4 e homologação
  F5. Automação continua não iniciada; somente feature, sem main/VM/cloud.

### Continuação F4/F3 — publicação unificada e proveniência do relatório

- Novo `console_wave_report_publication`: mesmo recibo de proveniência para
  corrente/preservado, com HMAC do hash integral e ponto assinado (dono, tipo,
  namespace, gerações, versão/data e política de assinatura). Recibo não substitui
  comparação independente. Corrente continua atômico com seus grupos; preservado
  agora publica DTO no mesmo savepoint do índice, antes do GC dos nós anteriores.
  Rollback do último store mantém tanto pai quanto head antigo do índice.
- GET com flag habilitada usa apenas corpos persistidos limitados e metadados.
  Ausência/incompatibilidade vira `503`, nunca cálculo legado. O corpo corrente
  é lido uma vez; preservado não lê os Texts originais nem nós históricos.
  Validações finais cobrem dono/tipo/namespace/publicação/chave. Suspensão mantém
  o último ponto válido como `STALE`, com data; protocolos futuros não sofrem
  downgrade. Pendência é verificada por PK da própria wave, sem usar GC global.
- Adaptador conectado à abertura real e aviso visual no fluxo do modal, com
  origem corrente/histórica, versão/data e última publicação válida. Sem query,
  polling ou overlay adicional. Autenticação Viewer/anônimo preservada.
- CLI explícita `enable-wave-reports`, `disable-wave-reports`,
  `rebuild-wave-reports`, sempre `--confirm`, seguindo apenas o cohort existente.
  Preparo OFF por padrão, sem DDL/schema novo ou backfill no startup/GET.
  Policy de corpo nova exige reconstrução explícita dos frames privados antigos.
- Família ainda não registrada/promovível em `READERS`: integração do caminho
  não dispensa comparador/gate completo, integração à validação entre gerações,
  rollout e demais consumidores. Provas locais terminais registradas abaixo,
  sem representar aceite geral. Nenhuma main/VM/cloud/automação.
- Provas já terminais: núcleo **20/255,44s**
  (`/tmp/raijin-report-publication-core.xml`); políticas/cohort **6/64,65s**
  (`/tmp/raijin-report-publication-policy-scope.xml`); pendência local **2/24,32s**
  (`/tmp/raijin-report-publication-local-lag.xml`), ambos bancos. HTTP PG:
  **1 aprovado, 1 ignorado/27,20s** (`/tmp/raijin-report-publication-http.xml`),
  com ASGI/SQLite ignorado por afinidade de thread. Comparação independente do
  pai preservado realmente publicado com todos os originais/continuações:
  **2/30,54s** (`/tmp/raijin-report-publication-saved-reference.xml`), ambos DBs.
- CLI **60/2,36s** (`/tmp/raijin-report-publication-cli.xml`), contratos legados
  **3/3,35s** (`/tmp/raijin-report-publication-legacy-contract.xml`) e UX Chromium
  **31/28,63s** (`/tmp/raijin-report-publication-ux.xml`). Captura móvel
  conferida. Não somar conjuntos sobrepostos nem extrapolar para F5.
- Vínculo exato `published_version` entre frame e snapshot, inclusive datas
  coincidentes, mais repetição de GET/barreiras: **12/165,97s**,
  `/tmp/raijin-report-publication-final-point.xml`, ambos DBs.
- Regressão dos produtores: **81 aprovados, 2 ignorados/811,63s**,
  `/tmp/raijin-report-publication-producers-regression.xml`, ambos DBs; os
  ignorados são trigger admission e prova de storage/buffers PostgreSQL
  indisponíveis no SQLite. A prova
  de revisão exata acima cobre a última alteração do recibo. Falhas
  intermediárias eram helpers de teste tratando a espera `ArchivePending`
  como defeito; fixture combinada corrigida, sem enfraquecer guardas do Root.
- Próxima unidade obrigatória: referência independente do relatório corrente
  completo, comparação/gate da família inteira, registro/CLI de promoção e
  integração à validação entre gerações. Os demais F1/F3/F4/F5 seguem abertos;
  automação só depois do aceite do primeiro plano. Não elevar percentual nem
  declarar pronta a atualização por esta integração intermediária.

### Continuação F4/F2 — referência independente completa do relatório corrente

- `console_current_report_inputs` mede/admite bytes e quantidade de linhas antes
  dos Texts originais; 16 MiB padrão, opção explícita até 1 GiB, margem por linha
  e teto de tempo. Não carrega campos irrelevantes/credenciais de Wave/Source.
  Referência executa o serializer legado sem projeção, com o relógio do pai,
  em RR/read-only, sem usar vetores/compositor Root como resultado esperado.
- Compara corpo inteiro, todas as páginas de metadata e seus campos, textos
  completos, objetos da amostra por ID, razões Batch inclusive tentativas fora
  da página inicial e todos os grupos/bytes canônicos das falhas. Prévia parcial
  só pode ser subconjunto/prefixo verdadeiro com omissões explícitas. Tipos e
  valores são estritos; UTC normaliza só timestamps, não mensagens livres.
- Nova conexão final verifica recibo/revisão/inboxes atuais, não a mesma visão
  RR antiga. Advisory lock limita concorrência, SQL/loops obedecem orçamento e
  writes (inclusive CTE) são recusados. Token de manutenção liberado em erro.
- CLI `compare-current-wave-report --wave-id N --confirm`, limites explícitos
  de bytes/tempo, códigos distintos para ausência de admissão e não match. Nunca
  amplia o cohort, consolida, promove ou escreve flags. Resultado não contém
  evidência original nem detalhes de provedor. Sem novo schema/DDL/cloud.
- Corrigida compatibilidade UTC naive/aware no cálculo legado de duração,
  encontrada pelo teste de transferência ainda em curso; mesma fórmula e base
  temporal, sem alterar política de transferência/restore.
- Rodadas iniciais: núcleo **18/210,02s**
  (`/tmp/raijin-current-reference-core.xml`), caudas completas/Batch **8/124,65s**
  (`/tmp/raijin-current-reference-complete-tails.xml`), ambos bancos. Guardas/
  relógio **20 aprovados, 1 ignorado/125,89s**
  (`/tmp/raijin-current-reference-guards-clock.xml`), com concorrência MVCC
  PG ignorada no SQLite. CLI/regressão **68/2,96s**
  (`/tmp/raijin-current-reference-cli.xml`). Não somar conjuntos.
- Suíte final **47 aprovados, 1 ignorado/527,99s**
  (`/tmp/raijin-current-reference-final.xml`), ambos DBs; o ignorado SQLite é
  concorrência MVCC executada no PG. Inclui produtor de fato publicando valor
  errado com recibo válido, que não passa a referência original. Cobertura final
  de metadados, razões Batch e reaprovação em dois chunks: **6/96,00s**
  (`/tmp/raijin-current-reference-final-coverage.xml`), ambos DBs.
- Regressão legada/duração: **28 aprovados, 24 ignorados/223,52s**
  (`/tmp/raijin-current-reference-legacy-regression.xml`), SQLite sem URL PG;
  não extrapolar seus ignorados para PostgreSQL. Duração e comparador nos dois
  bancos comprovados nas rodadas acima. Provas locais não são aceite F5.
- Próxima unidade continua obrigatória: gate completo corrente/preservado,
  registro da família/promoção/demotion, integração à validação entre gerações,
  demais consumidores e F5. Sem main/VM/automação. Resumo periódico comunicado
  em `139741s`: **~75%**, **20–35 horas técnicas + homologação**, baixa confiança.

### Continuação F4/F2 — controles privados de ativação e comparação dos históricos

- `console_wave_report_gate` usa somente o pai efetivamente publicado e os
  comparadores originais corrente/preservado. Sem aceitar DTO/prova externos;
  nova conexão e nova barreira no writer conferem recibo/revisão/hash/entrada
  pendente antes de gravar. Comparações originais fora do lock do Root;
  transação final limitada a dois segundos, timeout SQL decrescente/lock 250 ms
  no PostgreSQL. Manutenção e reconstrução em curso impedem a alteração.
- Resolução unificada do leitor/detalhes e SSE: wave explícita > source >
  global; `false` vence a herança. Primeira aprovação de source requer todas
  as waves existentes aprovadas; depois novas waves recebem o leitor leve e
  preparação/503 enquanto o pai não existir, sem fallback. Global exige ALL,
  políticas das sources e entrada física vazia, sem ampliar o piloto.
- Corrigida reversão sem aprovação anterior: data obrigatória e versão `-1`,
  sem forjar prova. Reversão existente preserva proveniência. Validação pura
  não desativa uma política já ligada; reativação da source preserva reversões
  individuais. Nenhum estado de domínio, lease ou job externo é alterado.
- `console_report_history_comparison` prepara comparação integral dos quatro
  históricos por páginas de até oito pares, com prévia limitada no SQL,
  índices/ordem/IDs/campos/comprimentos validados, hash e checkpoint <=16 KiB.
  Coleções têm epochs independentes e atendimento alternado; mudança em uma
  não reinicia a prova das demais. Contrato/escopo inválido ou orçamento
  esgotado preservam o checkpoint anterior. Literal ISO em erro não é data.
- Prova desta fase: **20 aprovados/33,24s**, ambos os bancos,
  `/tmp/raijin-report-history-comparison.xml`. A persistência desse checkpoint
  e sua integração ao coordenador ainda precisam ser implementadas, junto da
  comparação do pai no relógio correto, grupos completos de falha e arquivos.
- A família continua fora de `READERS`, sem novo comando de promoção. Não
  tratar o gate privado como rollout pronto nem bloquear reconstruções para
  sempre como substituto da comparação. Próximo passo é concluir essa
  integração, registrar a família/CLI, então demais consumidores e F5.
- Regressão dos leitores/publicação e validador existentes: **70 aprovados,
  1 ignorado/570,03s**, `/tmp/raijin-report-gate-regression.xml`, ambos os bancos.
  Ignorado ASGI/SQLite por thread; o caso PostgreSQL está incluído. CLI:
  **68 aprovados/2,16s**, `/tmp/raijin-report-gate-cli.xml`, sem ampliar comandos.
- Gate final: **33 aprovados/376,46s**, `/tmp/raijin-report-gate-budget-final.xml`,
  ambos os bancos, incluindo publicação real corrente/preservada, mutação
  concorrente, admissão, herança, manutenção, reconstrução, orçamento/rollback
  e NOTIFY pós-commit. Recusa de lock simulada: **2 aprovados/27,76s**,
  `/tmp/raijin-report-gate-root-contention.xml`; não é ensaio de interferência
  entre processos reais. Rodadas iniciais sobrepostas não são somadas.
- Schema 62 mantido; somente feature, sem main/VM/cloud/automação. Estimativa
  global permanece ~75%, 20–35 horas técnicas + homologação, baixa confiança.

Próxima integração obrigatória, sem atalhos no cutover:

1. Persistir checkpoint limitado dos históricos no controle de validação;
   preservar revisões independentes quando um novo pai invalidar o check.
   A fase atual reinicia só a coleção alterada, mas uma coleção extensa e
   continuamente mutável ainda pode não terminar: provar progresso com ponto
   congelado/COW ou recuperação limitada por chave, sem exigir pausa global
   nem apagar a invalidação para conseguir MATCH.
2. Tratar `ui/wave-report` separadamente do `fresh/_store` genérico: o recibo
   corrente está vinculado à versão/data exatas. Regravar ou redatar uma
   candidata apenas porque seus campos coincidem invalida sua assinatura.
3. Comparar pai e todos os grupos/arquivos, não só históricos. Verificar os
   tokens antes de normalizar identidades físicas. Validar o próprio relógio
   de cada publicação e usar um relógio comum na comparação entre gerações,
   sem excluir silenciosamente campos temporais divergentes.
4. Incluir políticas source/global na semente e no aceite como configuração,
   sem inventar snapshots de dados para ID zero. Provar reconstrução, corte e
   reversão com essas políticas e waves criadas depois da ativação.
5. Só então registrar `wave-report` na CLI/READERS; manter o compositor pai
   fora dos serializers genéricos e nenhum cálculo pesado nos GETs.

### Continuação F1/F2/F4 — históricos com fronteira finita e recuperação por chave, schema 63

- A implementação resolve o limite de reinício contínuo do helper privado:
  o coordenador reaproveita `console_batch_validation` V2 para a família
  `history`. Varredura inicial finita da união dos PKs reais `(tipo,id)`;
  triggers enfileiram chaves modificadas antes/depois da fronteira, inclusive
  inserção após EOF e exclusão. MATCH por chave é descartado da fila, sem
  reter uma linha MATCH por registro nem copiar o histórico novamente.
- Compara metadata inteira das quatro coleções, tipos/IDs/wave/índice/datas e
  comprimentos de texto, com limite SQL antes do driver. Não converter erro
  literal ISO em timestamp nem pular tipo desconhecido. Janela numérica segue
  o orçamento anterior; corpos históricos limitados a oito pares por chamada.
  O seek global de trabalho continua por prazo, sem filtro que exija varrer
  toda uma família para descobrir que outra não tem itens.
- Fase já ligada ao coordenador e à barreira de cutover; avança sob tráfego,
  com comparação e ack atômicos e mudanças abaixo do cursor reenfileiradas.
  Captura de relatórios sozinha não exige habilitar Batch. Produtores OFF sem
  uma prova preparada não acumulam trabalho sem consumidor.
- Migração 62→63 aditiva: apenas dois campos de teto no controle e triggers
  derivados. Provas V1 continuam V1 no startup; Root admitido faz reseed finito
  e passa para V2. Contrato futuro preservado/recusado, gap de trigger exige
  reseed. Sem leitura de inventário/histórico original no migrador; sem novas
  tabelas/PKs/contrato GC. Manifesto da feature alinhado ao schema 63.
- A barreira existente de schema da reconstrução não foi relaxada: candidata
  criada no schema 62 é recusada após atualizar para 63, sem afetar a ativa;
  cancelar/limpar/recriar. Não atualizar `schema_revision` via SQL para pular
  essa proteção. Migração do protocolo da prova não substitui esse gate.
- A sugestão anterior de persistir checkpoint JSON/usar COW para esta metadata
  foi substituída por esse protocolo já durável por chave. O helper de páginas
  estáveis permanece privado; não é o critério de cutover sob tráfego.
- Ainda não fecha `wave-report`: pai inteiro/relógios/grupos/arquivos e
  políticas source/global continuam obrigatórios, sem `_store` genérico no
  pai assinado. Depois: registro/CLI, consumidores restantes e F5. Sem main,
  VM/cloud ou automação; objetivo permanece ativo e estimativa ~75%.
- Rodada de históricos/Batch: **88 aprovados, 2 ignorados/304,81s**,
  `/tmp/raijin-history-key-validation-final.xml`, ambos os bancos. SQLite
  ignora apenas planos naturais/row-lock PG, exercitados no PostgreSQL.
  Após o gate de interesse, complemento final **9 aprovados/85,82s**,
  `/tmp/raijin-history-key-interest-final.xml`: OFF sem fila órfã, relatório
  sem Batch, migração e cutover reais/captura posterior/concorrência PG.
- Migrações/helper estável: **69 aprovados/163,65s**,
  `/tmp/raijin-history-key-migrations-verified.xml`; migrador final após gate
  de interesse: **49 aprovados/136,19s**,
  `/tmp/raijin-history-key-migrations-interest.xml`. Não somar sobreposições.
- Regressão ampliada geração/frames/limpeza: **236 aprovados/899,28s**,
  `/tmp/raijin-history-key-lifecycle-regression.xml`, ambos os bancos, terminal
  verificado. Coleta anterior ao gate de interesse, coberto pelo complemento
  de nove casos acima. Nenhum teste/processo dessa rodada ficou em execução.
- Proteção final de prova futura durante gap de trigger, migração V1 e
  reseed conhecido: **8 aprovados/19,26s**, ambos os bancos,
  `/tmp/raijin-history-key-future-gap.xml`. Mesmo com trigger ausente, install
  não muda fase/cursor/contadores de política desconhecida.
- Barreira de schema e ativa preservada: **2 aprovados/6,10s**,
  `/tmp/raijin-history-key-schema-fence-verified.xml`, SQLite e PostgreSQL.
- Resumo periódico comunicado em `145040s`: ~75%, 20–35 horas técnicas +
  homologação, baixa confiança. Frente atual: histórico durável por chave;
  faltam pai completo, leitores restantes e F5. Sem decisão material nova.

### Continuação F1/F2/F4 — todos os nós do índice preservado, schema 64

- Protocolo compartilhado passa a V3 com `family=archive`: compara a árvore
  derivada inteira, inclusive caudas fora das prévias. Fronteira finita pela
  PK `(tenant,artifact_id,node_id)`; invalidações por chave transacionais,
  atendimento limitado e ack no Root. Não duplica artefatos canônicos globais.
- Decoder estrito de metadata compartilhado pelo leitor/prova: spans, pais,
  nomes, tipos e cardinalidades inteiros; apenas tenant físico normalizado.
  Nome limitado no SQL antes do driver; nenhuma leitura/reconstrução dos
  Texts originais ou fragmentos na prova. Nó unilateral/ausente/futuro bloqueia.
- Intenção do índice preservado ativa a prova sem exigir Batch ou frames.
  Cutover aguarda publicação/aposentadoria do índice, sem exigir checkpoint
  artificial quando o namespace não tem insumo preservado.
- Schema 64 aditivo, dois tetos constantes/triggers; sem novo storage/PK/GC.
  V1/V2 mantidos no startup e atualizados apenas pelo Root admitido, com
  contadores preservados. Política futura e barreira de schema da candidata
  mantidas. Manifesto alinhado; somente feature, sem main/VM/cloud.
- Validação terminal do índice completo: **20 aprovados/644,33s**,
  `/tmp/raijin-archive-key-validation-expanded.xml`, ambos os bancos, inclui
  Root/corte reais e captura após promoção local. Compatibilidade/migração:
  **4 aprovados/140,40s**, `/tmp/raijin-archive-key-compatibility.xml`.
- Regressão de históricos/Batch/migrações: **143 aprovados, 2 ignorados/713,60s**,
  `/tmp/raijin-archive-key-regression.xml`; casos PG específicos ignorados
  somente em SQLite. Não somar rodadas sobrepostas ou tratá-las como F5.
- O atendimento ao incidente do bundle `20261204T121128Z` foi somente leitura:
  identificou alerta global enganoso por duas falhas OCI e ciclos com source
  concorrente que falha autenticação AWS. Sem correção/alteração de produção.
- Próxima unidade obrigatória permanece o pai inteiro corrente/preservado:
  comparar recibos/tokens verificados, relógios de publicação e comum, grupos
  e arquivos completos; políticas source/global e registro/CLI só depois.
  Demais F1/F3/F4/F5 abertos, estimativa ~75% mantida e automação não iniciada.
- Verificação terminal adicional: planos PG naturais/rollback de ack,
  **3 aprovados/66,85s**, `/tmp/raijin-archive-key-plans-rollback-verified.xml`;
  leitor/referência original preservados, **87 aprovados, 2 ignorados/1.188,76s**,
  `/tmp/raijin-archive-key-read-reference.xml`. A primeira tentativa de planos
  encontrou restrição de conexão do sandbox; refeita com PG local autorizado.
- Em atendimento posterior autorizado ao incidente, hotfix separado publicado
  na main em `37c566e`, schema 19: aviso de falhas parciais, handoff apenas para
  dispatcher executável, liberação das reservas em falha de setup com backoff
  durável e evidência OCI sanitizada. Não contém esta refatoração nem altera a
  VM. Incorporar essa correção na feature antes de prosseguir, sem promover a
  feature na main. As credenciais externas permanecem assunto operacional.

### Continuação F1/F2/F4 — observação do pai real e preservação dos relógios

- Hotfix `37c566e` incorporado na feature pelo merge `9117426`, publicado
  somente nessa branch. Integração worker/prioridade/migrações: **150 aprovados,
  3 ignorados/404,23s**, `/tmp/raijin-prm-main-hotfix-merge.xml`; casos específicos
  de PostgreSQL não se aplicam à variante SQLite. A main permanece separada.
- Observador privado exige transação/orçamento do Root. CURRENT confere o
  pai assinado no seu próprio horário antes de compor no relógio comum, sem
  `_store`, troca de revisão ou redatação. SAVED confere a publicação própria,
  os controles assinados e todos os vínculos canônicos, inclusive manifest CSV.
- Confere o catálogo completo de até 1.000 grupos e seus arquivos imutáveis;
  metadata por consulta limitada, previews somente dos cinco itens iniciais.
  Decoder puro compartilhado. Tokens são verificados antes de normalizar
  apenas identidades físicas, sem normalizar textos de negócio arbitrários.
- O fixture de reconstrução integral precisa da configuração operacional
  que existe numa instalação real: sem ela o painel de auditoria corretamente
  recusa preparar-se. Acrescentada essa entrada de domínio no ensaio; nenhuma
  barreira foi relaxada para fazer a reconstrução avançar.
- Ainda não ligado ao coordenador: completar invalidações duráveis de grupos,
  frames, cabeças preservadas e política de assinatura, com revalidação após
  MATCH/no cutover, antes de integrar o observador. Políticas source/global e
  registro/CLI seguem obrigatórios. Nenhum gate marcado concluído por esta
  unidade; demais consumidores/F5 abertos, schema 64, sem main/VM/cloud/PAR.
- Regressão terminal do decoder/artefatos/referências assinadas: **67 aprovados,
  2 ignorados/624,23s**, `/tmp/raijin-report-generation-artifacts-regression.xml`,
  SQLite/PostgreSQL. Integração visual do hotfix na feature: **7 aprovados/14,30s**,
  `/tmp/raijin-feature-main-hotfix-browser.xml`, Chromium local sem rede externa.
- Complementos terminais do observador, sem somar sobreposições: **3 aprovados,
  1 ignorado/115,71s**, `/tmp/raijin-report-generation-batch-plans.xml` (inclui
  plano PG natural sobre 20 mil documentos/grupos alheios); **8 aprovados/177,17s**,
  `/tmp/raijin-report-generation-final-fences.xml` (vínculos SAVED completos,
  catálogo inteiro e invalidação dentro da unidade mesmo sem grupos).
- As primeiras rodadas expuseram asserções inadequadas dos fixtures (seleção
  de agrupamento aposentado, singleton operacional ausente e cursor Batch
  corretamente retornado como tupla). Corrigidas sem enfraquecer o produtor
  ou a barreira. A sessão da rodada integral final foi perdida após reinício
  do ambiente local; handle ausente e XML temporário indisponível não são
  evidência de aprovação. A suíte foi repetida por banco, sem depender do
  processo anterior nem executar operações na VM; resultados abaixo.
- Resumo periódico comunicado em `150506s` de trabalho acumulado: ~75%,
  20–35 horas técnicas + homologação, baixa confiança. O observador é uma
  etapa do pai completo, não fechamento do gate. Próximo checkpoint periódico
  em aproximadamente `155906s`; continuar exclusivamente na feature.
- Repetição terminal no novo ambiente, SQLite: **15 aprovados, 1 ignorado,
  16 deselecionados/108,93s**, `/tmp/raijin-report-generation-observation-sqlite.xml`.
  O caso ignorado exige plano natural PostgreSQL; os deselecionados são a
  variante PostgreSQL, validada separadamente contra container descartável
  em loopback. Não tratar esse resultado isolado como prova dos dois bancos.
- Ensaio adversarial adicional reproduziu uma normalização indevida de texto
  de provedor: evidência com chave `at` aceitava outra representação ISO do
  mesmo instante após reassinar o pai no fixture. Teste primeiro falhou com
  `DID NOT RAISE`, `/tmp/raijin-report-generation-literal-before.xml`.
  Comparação literal tipada agora é explícita nos previews e no pai SAVED;
  relógios reais do contrato mantêm a normalização UTC existente. A mudança
  não altera os dados, a captura ou o recibo publicado. Suítes repetidas após
  essa correção serão registradas separadamente da rodada anterior.
- Repetição PostgreSQL da suíte coletada antes do modo literal: **16 aprovados,
  16 deselecionados/525,29s**, `/tmp/raijin-report-generation-observation-postgres.xml`.
  Inclui reconstrução real e plano natural com 20 mil documentos/grupos
  alheios. Não atribuir a essa coleta a correção literal feita posteriormente.
- Código final, complementos terminais sobrepostos: observador/referência em
  SQLite, **35 aprovados, 2 ignorados, 47 deselecionados/216,19s**,
  `/tmp/raijin-report-generation-observation-sqlite-literal.xml`; casos de
  CURRENT/SAVED literais e SAVED válido nos dois bancos, **6 aprovados,
  31 deselecionados/104,96s**, `/tmp/raijin-report-generation-literal-final.xml`;
  contrato puro de tipos/normalização UTC/literal, **1 aprovado/2,58s**,
  `/tmp/raijin-report-generation-literal-contract.xml`. O novo caso SAVED foi
  acrescentado depois da coleta SQLite maior e é comprovado pelo complemento.
  Não somar sobreposições nem chamar essas rodadas de regressão integral F5.

### Continuação F1/F2/F4 — invalidações transacionais do pai, preparação privada

- Observador completo publicado somente na feature em `42ab6bb`. A main e a
  instalação da VM não receberam essa unidade. O atendimento operacional
  posterior removeu cinco reservas vencidas da source #38/wave #57 pela rotina
  existente, executada pelo operador; sem novo restore. O último diagnóstico
  enviado comprova `quiescent=true` e nenhum bloqueio, mas ainda revisão
  `7fb3e82`/resultado REJECTED anterior; nova instalação não foi comprovada.
- Novo rastreador privado observa nove dependências derivadas do pai. Reusa
  os checks por relatório; transação captura OLD/NEW e invalida READY sem
  recontar inventário nem percorrer todos os relatórios. Lookup reverso de
  metadados por PK/índice, incluindo documento imutável → wave.
- OFF sem pai/prova/intenção não acumula checks órfãos quando apenas os
  índices Batch/preservado são usados. Protocolo futuro permanece intacto;
  no-op, namespace alheio e frame/grupo não fixado não reabrem a prova atual.
- Testes iniciais antes dos últimos gates: SQLite **33 aprovados,
  33 deselecionados/22,63s**, `/tmp/raijin-report-tracking-sqlite.xml`;
  PostgreSQL **33 aprovados, 33 deselecionados/228,66s**,
  `/tmp/raijin-report-tracking-postgres.xml`. Complementos posteriores de
  gap/idempotência/owner/plano natural/trigger desativado: **10 aprovados,
  2 ignorados, 62 deselecionados/50,56s**,
  `/tmp/raijin-report-tracking-final-fences.xml`. Não somar sobreposições.
- Instalação continua explícita em testes, sem migração/startup/Root/HTTP.
  Witness global detecta gap e rotação da assinatura sem expor chave, mas
  falta conectá-lo ao reset finito, durável e paginado das provas, revalidado
  no cutover. `ready=true` após reparar trigger não reutiliza MATCH antigo.
  Depois integrar o observador sem redatar o pai e resolver source/global,
  registro/CLI, demais consumidores e F5. Schema permanece 64; nenhum gate
  final fechado e a automação do CSV não foi iniciada.
- A resolução de tentativa → wave passou a usar a metadata **aplicada no
  namespace**, não a linha operacional mais nova. Ensaio dos caminhos afetados:
  **20 aprovados, 56 deselecionados/112,48s**,
  `/tmp/raijin-report-tracking-applied-owner.xml`, SQLite/PostgreSQL.
  Incluído depois caso explícito de owner operacional movido sem aplicação.
- Rodada integral intermediária: **3 falhas, 71 aprovados, 2 ignorados/307,37s**,
  `/tmp/raijin-report-tracking-verified.xml`. Duas asserções classificavam o
  SQL contido na definição de trigger como execução de query no instalador;
  corrigidas para verificar somente statements realmente executados, mantendo
  a proibição de enumerar as provas. A terceira recusava a introspecção
  somente-leitura `PRAGMA ...table_info` do SQLite; permitido apenas esse
  formato fixo, sem liberar PRAGMAs de configuração ou qualquer escrita.
  Essa rodada não é aprovação integral: complementos e nova rodada final
  ainda serão registrados após término verificado.
- Complemento terminal após correção das asserções e lookup aplicado:
  **7 aprovados, 1 ignorado, 70 deselecionados/45,28s**,
  `/tmp/raijin-report-tracking-final-points.xml`. Rodada integral final com
  código/testes estabilizados: **76 aprovados, 2 ignorados/309,94s**,
  `/tmp/raijin-report-tracking-final-verified.xml`, SQLite/PostgreSQL. Somente
  o SQLite ignora habilitação de trigger PG e planos naturais; exercitados
  no PostgreSQL com 20 mil frames, documentos e históricos alheios.
  Código SHA-256 `7c0a28a58e4b6a35e719057304fd2f46f533fa01bbe70a809b387b1e6d408931`;
  testes `821ad3fb4bad3438a0fc60ff2f9e6a46f17cd96a41d1d6f145089bfdb83eb9c8`.
- O operador confirmou depois a instalação estável `37c566e`, schema 19,
  pela tela de atualizações CURRENT. Isso não promove a feature. A saída da
  manutenção/retomada e a retentativa dos dois arquivos OCI são validações
  operacionais separadas; não marcar aceite deste plano com essas evidências.

### Continuação F1/F2/F4 — prova completa ligada ao coordenador, schema 65

- Unidade privada agora instalada pelo migrador/Root. Cinco campos constantes
  guardam política aplicada/reset, cursor/teto finito e intenção source/global.
  Reset paginado não reinicia sob rotação contínua; cutover verifica novamente
  o witness e a saúde dos triggers. Gap de pai/flags é observado antes de reparar.
- Comparação real CURRENT/SAVED usa os pais completos no relógio comum, sem
  `_store`, redatar ou trocar recibos. ACK condicionado à versão de invalidação;
  ausência de pai com wave aplicada falha fechada. Mesmo tombstones exigem
  admissão pelo Root. Política herdada não produz DTO fictício de wave #0.
- Catálogo FLAGS é percorrido por PK com LIMIT antes de filtrar desabilitadas;
  orçamento não depende de quantas flags falsas precedem uma habilitada.
- Resultados finais locais, sem VM/cloud: migrações completas **51 aprovados,
  270,28s**, `/tmp/raijin-report-policy-migrations-final.xml`; paginação/seed/
  coordenação/Root **15 aprovados, 96,11s**,
  `/tmp/raijin-report-policy-bounded-flags.xml`. Complementos sobrepostos:
  cinco campos **24 aprovados/188,61s**, reconstrução real READY e fence no
  cutover **2 aprovados/231,34s**, guarda Root/ACK **6 aprovados/29,05s**.
  As duas primeiras coletas precedem os últimos ajustes Root/FLAGS. Regressão
  mais ampla anterior de validação/cutover: **100 aprovados/904,67s**. Não somar
  sobreposições nem considerar F5 fechado com essas suítes específicas.
- Migrações inicialmente tiveram três falhas em asserts legados que recusavam
  DDL dos novos triggers derivados. Ajustada somente a allowlist das nove
  famílias exatas, mantendo proibição de ler/escrever originais; complemento
  **4 aprovados/47,36s**, seguido dos 51 aprovados acima. Teste novo inicialmente
  sem import `update` foi corrigido; não é falha de migração em produção.
- Correção operacional de cópia publicada separadamente na main `d8c6773`,
  schema 19, e incorporada na feature em `9482607`. Revalidação nessa integração:
  **52 aprovados, 1 ignorado/118,82s**. A validação do operador revelou depois
  falha de envio JSON na interface do desbloqueio; diagnosticada, ainda pendente
  de correção. Isso não comprova desbloqueio dos dois itens nem aceite F5.
- Resumo periódico enviado em aproximadamente `156060s`: ~76% estimados,
  20–35 horas técnicas + homologação, baixa confiança. Próximo checkpoint em
  `161460s`. Continuar somente na feature; faltam registro/CLI, demais leitores,
  artefatos/retenção e validação de escala/reinício/UX. Automação não iniciada.

### Continuação F3/F4 — registro público/CLI do relatório completo, sem ativação

- Unidade anterior registrada/publicada só na feature em `8dd8311`. O schema
  desta integração permanece 65; main e VM não receberam read models.
- `wave-report` registrado em READERS, separado de FAMILIES e do compositor
  genérico. GET usa o pai assinado CURRENT/SAVED; administração pública delega
  ao gate original independente. Instalar/preparar/validar não habilita flags.
- CLI reutiliza validate/promote/demote-panel com --panel wave-report, scope
  positivo para wave e zero apenas para política global. Novos comandos
  promote-report-source/demote-report-source recebem um único source-id.
  Mantidos os gates de aprovação das waves existentes, cohort ALL, manutenção,
  lock curto e proibição de alterações durante reconstrução. Limites explícitos
  de bytes/prazo só são aceitos nas comparações de wave; falhas/admissão recusada
  retornam código não zero. Política source não é cadastrada como DTO leitor.
- Preparo informa registro disponível, não ativação. HTTP rejeita zero, negativo
  e overflow com 404 antes de acessar bigint; wave #0 não é relatório global.
  Pai ausente em rota promovida continua 503/Retry-After, sem fallback pesado.
- SSE inclui geração e notifica somente o relatório correspondente. O modal
  preserva versão e paginação abertas; oferece releitura explícita pelo botão
  Atualizar relatório, sem GET de fundo. RESYNC de outra geração também oferece
  releitura, inclusive se o número físico da versão diminuir. Modal fechado,
  versão anterior e outra wave não trocam os dados. Falha preserva a tela.
- Evidências locais terminais já disponíveis: CLI registrada e contratos
  adjacentes **97 aprovados/4,60s**, antes dos últimos guards de identidade;
  CLI administrativa existente **231 aprovados/7,94s**; Chromium de relatório/
  aviso **19 aprovados/19,88s**; regressão de leitores/paginação/custos em
  Chromium **65 aprovados/105,75s**. Troca real com relatório já habilitado passou
  nos dois bancos; ensaio conjunto inicial teve **2 aprovados, 1 falha/134,25s**
  por destination_bucket ausente no novo fixture HTTP. Corrigido o fixture:
  HTTP **1 aprovado/13,93s**; complemento final de preparo sem ativação, IDs
  inválidos e HTTP **7 aprovados/60,39s**, SQLite/PostgreSQL onde parametrizado.
  Suítes integrais do gate e contratos derivados continuam em execução; não
  atribuir aprovação a processo ainda ativo nem somar coletas sobrepostas.
- Não houve VM/cloud/aceite de produção. Ainda faltam estatística final de
  source, agrupamento de projeto, séries/flightboard, sessões ADMIN, artefatos,
  escala/interferência/reinício/UX e F5. O plano de automação segue não iniciado.
- Fechamento terminal da rodada de registro/CLI/gate: **84 aprovados,
  12 deselecionados/618,46s**, `/tmp/raijin-report-registration-final.xml`.
  Coleta anterior ao último guard de identidade/diagnóstico; o complemento
  de 7 aprovados acima verifica esses ajustes. Contratos derivados afetados:
  **36 aprovados, 537 deselecionados/578,22s**,
  `/tmp/raijin-report-registration-dependent-contracts.xml`. Não são regressão
  integral F5; a suíte maior de gate/publicação foi coletada antes do ajuste de
  geração na notificação e seus resultados terminais estão registrados abaixo.
  Arquitetura atualizada para distinguir desenvolvimento schema 65 da estável.
- Integração registrada/publicada somente na feature em `6776168`. Regressão
  ampla encerrada: **126 aprovados, 1 ignorado/1.278,67s**,
  `/tmp/raijin-report-registration-both-db.xml`. Coleta anterior ao campo de
  geração do SSE/guards finais; complementos de 84 e 7 aprovados verificam
  esses ajustes. Skip corresponde ao fixture ASGI SQLite em memória que
  exige PostgreSQL entre threads, não à variante PG nem ao novo HTTP SQLite
  em arquivo. Não há suíte desta unidade ainda em execução nem aceite F5.

### Próxima unidade F4 — estatística final e série da source, contrato identificado

- A leitura `source_completion_report` ainda conta objetos quatro vezes por
  requisição. O critério original de conclusão é source DISCOVERED com objetos
  correntes, todos VERIFIED ou todos TRANSFERRED/VERIFIED com OCI_ACCEPTED.
  Preservar esse critério; não tratar entrega como auditoria profunda nem
  substituir o teste operacional de comandos pela projeção.
- `source_completion_statistics` ainda enumera waves/segmentos/decisões e
  agrega inventário. União de intervalos, duração e ociosidade são não aditivas:
  não somar duração de workers paralelos nem publicar somente a última wave.
  Lacunas usam disponibilidade da fila, segmentos posteriores e a decisão de
  retomada, inclusive causas worker/throttle/capacidade. Preservar estimativa
  congelada da source, limite zero, tempos UTC e histórico sem inferir ausência
  de evidência como zero.
- `source_throughput_samples` limita apenas a saída; carrega toda a entrada.
  Preservar buckets 24..360, seleção da última cópia positiva por item na
  ordem started_at/id, prioridade das medições independentes sobre reconstrução,
  limite congelado apenas para reconstrução e picos com fim antes de início
  no mesmo instante. Não trocar silenciosamente toda a série por 180 amostras
  nem reamostrar aproximações sem comprovar equivalência do contrato completo.
- Próxima implementação deve congelar insumos derivados sob versão e produzir
  em páginas com cursores duráveis no Root; troca atômica mantém o último
  documento válido. Avaliar varredura temporal de eventos esparsos em vez de
  manter uma lista inteira de intervalos/eventos em memória por source. A
  referência administrativa continuará independente e fora do GET.
- A série global de 6h é um caminho distinto: `transfer_throughput_history`
  já consulta amostras persistidas por janela/index observed_at e LIMIT, sem
  inventário. Confirmar plano/contrato no ensaio global antes de duplicar seu
  armazenamento; isso não torna a série inteira da source automaticamente leve.
  Esses achados são inventário de trabalho pendente, não entrega do novo produtor.

### Continuação F4 — união de janelas por página, preparação privada

- Núcleo `console_completion_windows` consome intervalos ordenados em páginas
  de até 1.000 entradas, com checkpoint JSON constante, sem lista de histórico
  em memória. Devolve lacunas apenas da página para classificação posterior.
  Paralelismo, adjacência, UTC/offsets, reinício JSON e descarte de intervalos
  sem fim/sem duração mantêm a semântica da união original.
- Cursor, checkpoint e lacunas devem ser gravados juntos pelo futuro produtor.
  Erro preserva o argumento anterior; protocolo futuro e dados malformados não
  são reescritos. Resultado só após selo de fim; EOF/fence é responsabilidade
  do produtor, não alegado por uma função matemática sem acesso à entrada.
- Preservadas soma float cronológica e truncagem final existentes, inclusive
  fronteira binária de subsegundos. Não corrigir a precisão histórica como
  efeito colateral de mover o cálculo para fora do GET.
- Rodada inicial: **72 aprovados/4,57s**,
  `/tmp/raijin-completion-windows-initial.xml`. Após guards/ensaio SQL final:
  **78 aprovados/8,56s**, `/tmp/raijin-completion-windows-verified.xml`.
  Compara com a referência original, 20 sementes, páginas/restarts e 20 mil
  intervalos sem crescimento do checkpoint; rollback SQL após cursor/estado/
  lacunas e retomada executados em SQLite/PostgreSQL de teste. São fixtures,
  não integração comprovada do Root real nem regressão F5 da ferramenta toda.
- Nenhuma migração/rota/flag foi alterada nesta preparação. Schema 65,
  implementação somente na feature, sem VM/cloud. Ainda faltam congelar/indexar
  insumos, classificar lacunas, série e DTO completos, integração Root limitada,
  invalidações e provas de geração, leitor/administração/UX e aceite operacional.

### Continuação F4 — índice temporal aplicado por source, schema 66

- Novo índice privado numérico/temporal atualizado junto à ledger pelo Root.
  Paginação por source/início/ID preserva empates, bytes zero, finais abertos,
  correções, exclusões e reparent. Nenhum corpo/Text/credencial é duplicado.
- Decisões sem wave são válidas na source. Foi descartado o protótipo que
  adicionava colunas a registros wave-only: a tabela própria aceita wave NULL,
  sem usar wave #0 ou eliminar decisões relevantes da estatística final.
- Replay explícito tem teto finito, cursor durável, enqueue atômico e preserva
  bootstrap/protocolos futuros. Só após enumeração e consumo dos IDs conhecidos
  a leitura interna fica disponível. Não existe replay por GET ou startup;
  ainda falta conectar configuração e orçamento ao loop do futuro produtor.
- Migração 66 cria armazenamento vazio e GC V20. Checkpoints V19 conhecidos
  em andamento mudam de contrato/posição preservando cursor; DONE, futuro e
  inválido não são reinterpretados. Nenhuma flag é habilitada.
- Evidência terminal local: índice/Root **24 aprovados, 1 ignorado/513,15s**,
  `/tmp/raijin-completion-geometry-verified.xml`; complemento final de guard,
  source-only, rollback e GC **6 aprovados/178,25s**,
  `/tmp/raijin-completion-geometry-extra.xml`; migração 66/65/manifest
  **5 aprovados/38,25s**, `/tmp/raijin-completion-geometry-migration-verified.xml`.
  Coletas sobrepostas, não somar. O skip é plano PG na variante SQLite; o
  PostgreSQL executou o seek natural com 20 mil registros de outra source.
- Proveniência: corrigidos o teste que proibia até OFFSET 0 implícito SQLite
  e o import inspect ausente no novo teste de migração. Não são bugs reportados
  em produção. Regressões completas de migração/registros/GC ainda em execução.
- Migrações completas encerradas: **53 aprovados/240,65s**,
  `/tmp/raijin-completion-geometry-migrations-full.xml`. Registros/GC ainda em
  execução; não atribuir resultado terminal a esse processo antecipadamente.
- Continuam pendentes congelamento/fences, fallback dos finais abertos,
  classificação de lacunas, série e documento final completos, provas de
  geração, integração/CLI/leitor/UX e F5. Implementação só na feature, sem
  VM/cloud; não é conclusão do relatório da source nem início da automação CSV.

### Continuação F4 — preparo explícito e continuação do replay, schema 67

- CLI `prepare-completion-geometry --confirm` inicia somente os dois controles
  do cohort já configurado; o Root continua com o saldo do mesmo orçamento e
  reserva anti-inanição inclusive para batch-size 1. Status/GET/startup não
  iniciam o trabalho, nem o preparo promove leitores. Manutenção impede a ação.
- A primeira integração esperava a inbox global do tipo ficar vazia. Corrigida
  para recibos dos IDs exatos de cada página: no máximo 1.000, teto finito,
  captura de metadata/recibo/cursor transacionais. Outras sources podem seguir
  produzindo. Protocolo futuro, corrupção e timeout preservam o checkpoint.
- Schema 67 adiciona só waiting_json e traduz controle v1 conhecido. Concluído
  mantém cursor; em andamento reinicia dentro do teto anterior para provar
  recibos ausentes. Não faz carga nem liga captura na migração. GC permanece V20.
- CLI/Root básico antes dos recibos: **42 aprovados/23,33s**,
  `/tmp/raijin-completion-replay-cli-root-regression.xml`. Recibos+migração 67
  antes do limite SQL final: **22 aprovados/21,25s**,
  `/tmp/raijin-completion-receipts-focused.xml`. São coletas sobrepostas.
- Registros+GC da etapa anterior: **47 aprovados, 1 ignorado e 1 falha/997,50s**,
  `/tmp/raijin-completion-geometry-records-cleanup.xml`. O catálogo de donos
  no teste de allowlist omitia as duas novas tabelas; corrigido explicitamente.
  Regressões finais de GC, core e integração real continuam em execução.
- A correção JSON estável 70668ba foi incorporada à feature pelo merge 6ee0b24.
  O índice temporal inicial está no commit a8ee794. Não houve envio desta
  refatoração à main/VM. O ajuste visual e92b24f está separado aguardando
  autorização de publicação. O plano segue ativo, sem F5/automação CSV.
- Testes terminais da continuação: core/CLI/Root/recibos/migrações
  **117 aprovados/331,54s**, `/tmp/raijin-completion-receipts-final-core.xml`;
  integração Root real **10 aprovados/328,73s**,
  `/tmp/raijin-completion-receipts-real-root.xml`; guards finais/migração
  **30 aprovados/41,95s**, `/tmp/raijin-completion-receipts-final-guards.xml`;
  diagnóstico sanitizado/CLI/recibos **40 aprovados/12,70s**,
  `/tmp/raijin-completion-receipts-diagnostics.xml`. Coletas sobrepostas;
  core antecede os últimos guards e diagnóstico, cobertos pelos complementos.
  Coleta anterior sem recibos 2 terminou com **36 aprovados, 1 ignorado/847,07s**
  e não é evidência do protocolo final. GC ainda está em execução.
- GC terminal: **159 aprovados e 1 falha/640,63s**,
  `/tmp/raijin-completion-receipts-cleanup-verified.xml`. O fixture de cadeia
  histórica parava antes de migrate_v19_checkpoints; a implementação recusou
  corretamente executar outro contrato. Incluída a tradução explícita no teste.
  Cauda/allowlist após correção: **6 aprovados, 158 deselecionados/16,10s**,
  `/tmp/raijin-completion-receipts-cleanup-final-tail.xml`, incluindo SQLite/PG
  do caso. São 164 casos coletados, mas não uma execução única toda verde.
  Nova coleta integral será acompanhada sem contar processo ativo como aprovado.
- Coleta integral posterior do checkpoint schema 67/V20 encerrada:
  **164 aprovados/678,95s**, `/tmp/raijin-completion-receipts-cleanup-full-final.xml`.
  É anterior às três tabelas de frames da próxima unidade, não ensaio V21.

### Continuação F4 — captura temporal imutável, schema 68

- Frames privados por source preservam primeira before-image/ausência no hook
  de substituição do índice, na transação Root. Exclusões, mudanças de source,
  correções de horário, IDs antigos que só chegam depois e novos acima do teto
  não alteram a evidência congelada. Falha auxiliar aborta só o artefato privado.
- Pertencimento é preparado em páginas por ID da união live+before-images;
  só depois de selado há paginação cronológica. Pagar candidatos descartados
  evita um loop/filtro ilimitado, e o cursor não depende de horário mutável.
  Prazo esgotado após copiar desfaz cursor e cópias. Leitura não inicia trabalho.
- Migração 68 cria três tabelas vazias; GC V21 traduz somente o contrato V20
  conhecido em andamento. Sem inventário/carga/ativação no startup.
- Testes terminais: primeira rodada **39 aprovados, 1 ignorado/19,48s**;
  Root real/migração **4 aprovados/78,62s**, antes dos últimos guards;
  guards finais/imutabilidade/planos PG **13 aprovados, 1 ignorado/37,14s**;
  catálogo/encadeamento GC V21 **3 aprovados/8,97s**. XMLs correspondentes no
  desenho técnico; coletas sobrepostas, não somar. Core completo ainda em curso.
- Limite explícito: SEALED cobre só geometria numérica. Ainda faltam contexto
  e configuração congelados, vínculos para recuperar fim de segmentos abertos,
  estatística completa/lacunas/série, invalidações/provas/retenção e produtor,
  CLI/leitor/UX/F5. Não usar contexto capturado depois como se fosse do mesmo
  ponto. Nenhuma rota foi simplificada/ocultada; implementação só na feature.
- Atenção para a próxima integração: source_completion_statistics usa
  MIN(restore_requested_at) e MAX(restored_at) independentes por wave. O alias
  de fatos existente suprime restored_at sem pedido, e o atalho r/q da ledger
  é convertido para segundos inteiros. Não reutilizar esses atalhos como se
  preservassem o contrato completo/microssegundos desse relatório. Capturar
  insumos exatos/versionados e contexto no mesmo ponto antes de montar o DTO.
- Core encerrado: **140 aprovados, 1 ignorado/419,25s**,
  `/tmp/raijin-completion-frames-core-final.xml`. Últimos guards/índice estão
  nos 13 aprovados complementares acima. Reconexão PG entre páginas e índices
  finais da migração: **4 aprovados/31,06s**,
  `/tmp/raijin-completion-frames-reconnect-migration.xml`. Não somar coletas
  sobrepostas; sem validação ainda da estatística completa nem aceite F5.

### Continuação F4 — contexto temporal exato e joins do relatório final

- Root passa a capturar insumos privados tipados de objeto/fila/wave/source,
  configuração, medições e decisões. Preservados microssegundos e extrema
  independente de disponibilidade, sem alterar r/q ou o contrato condicionado
  dos fatos existentes. Limite zero/NULL, bytes grandes e decisões sem wave
  permanecem distintos; dados inválidos/futuros não são publicados como zero.
- Estimativa pública completa tem orçamento SQL/estrutural e contrato fechado;
  nenhuma configuração de PAR/endpoint/credencial é copiada. Flags de motivo
  usam o texto completo no SQL, sem baixar um Text arbitrário ou classificar
  somente sua prévia. Textos integrais da curva ainda precisam de tratamento.
- Resolução de dependências em páginas mantém INNER/OUTER JOINs originais,
  contexto ausente versus ainda não carregado, fallback de segmentos abertos,
  reservas de zero bytes e precedência original dos motivos de ociosidade.
  Comparada à rotina original sem alterá-la. Ainda é consumidor privado de
  insumos: não certifica que contextos vindos de momentos diferentes são iguais.
- Sem novo DDL, schema 68, sem replay/ativação por GET/startup. A cobertura
  temporal anterior não certifica os novos pacotes: preparar sua cobertura e
  congelá-los no mesmo ponto do frame continua tarefa obrigatória antes de
  expor o relatório. Não trocar o GET para uma implementação parcial.
- Insumos: **58 aprovados/74,62s**; resolvedor inicial: **22 aprovados/8,07s**
  (antes do caso final de wave NULL). XMLs persistentes, limites e regressões
  em andamento no desenho técnico. Frames/recibos reexecutados após reinício
  local: **41 aprovados, 1 ignorado/25,62s**. Os antigos XMLs em `/tmp` foram
  perdidos nesse reinício; seus resultados anteriores são registros históricos.
- Correção visual `e92b24f` da main incorporada à feature. Nenhum read model
  foi enviado à main, nenhuma VM/cloud acessada e automação CSV não iniciada.
  Permanecem escopo integral, gates e autorização operacional anteriores.
- Rodada conjunta final: **159 aprovados/94,43s**,
  `.worktrees/test-env/completion-context-contract-final.xml`, incluindo insumos,
  resolvedor com wave NULL e união de janelas. Sobrepõe as coletas acima;
  regressão ampla do Root e coleta integral de GC V21 ainda em execução.

### Continuação F4 — contexto no mesmo ponto e pertencimento completo, schema 69

- Contexto privado inicia na mesma transação do frame numérico: congela source,
  configuração e tetos dos seis tipos. Before-images preservam vínculos,
  exclusões e inserções tardias, inclusive dependências estrangeiras solicitadas
  antes do fechamento. Após o selo, uma dependência ausente não é buscada na
  ledger atual. Cohort parcial não certifica ausência fora de sua cobertura.
- A enumeração inicial pelos fatos temporais revelou omissão de objetos sem
  timestamps. Corrigida com catálogo completo de pertencimento aplicado, sem
  filtro de data, estado ou revisão. Não usar inventory.live (somente revisões
  atuais) nem o índice da fila ativa como substitutos desse catálogo histórico.
  Um índice inválido/futuro bloqueia a disponibilidade, não inventa zero.
- Catálogo e aplicação normal compartilham a transação Root. Bootstrap frio e
  candidato vazio recebem somente um certificado constante de namespace vazio;
  a baseline ainda precisa terminar. Namespace existente exige
  `prepare-completion-membership --confirm`; tetos finitos e páginas da ledger
  aplicada são continuados pelo mesmo orçamento, com EOF pago e reserva para
  batch-size 1. Não depende da inbox global ficar ociosa. Status não prepara.
- Schema 69 cria cinco tabelas privadas vazias. GC V22 traduz somente o contrato
  V21 conhecido em andamento, deslocando a cauda cinco posições; preserva DONE,
  futuro e corrupção. Não altera contratos históricos, captura, flags ou rotas.
- Evidência inicial terminal: contextos **22 aprovados/43,49s**,
  `.worktrees/test-env/completion-contexts-complete-membership.xml`;
  catálogo/Root **21 aprovados, 1 ignorado/109,54s**,
  `.worktrees/test-env/completion-membership-and-root.xml`; migração focada
  **5 aprovados/41,82s**, `.worktrees/test-env/completion-contexts-migration-final.xml`.
  São coletas sobrepostas e anteriores aos últimos complementos de CLI/índice
  preparado genérico; regressões finais estão em acompanhamento.
- Resultados tardios do checkpoint anterior: Root/fatos **75 aprovados/737,94s**,
  `.worktrees/test-env/completion-inputs-root-regression.xml`, e GC V21 integral
  **164 aprovados/712,73s**, `.worktrees/test-env/completion-context-cleanup-v21-full.xml`.
  A coleta inicial de migrações 69 (ainda com três tabelas, antes do catálogo)
  encerrou com **59 aprovados/380,33s**, `.worktrees/test-env/completion-contexts-migrations.xml`.
  Esses resultados não substituem os ensaios finais com as cinco tabelas V22.
- Ainda não é o relatório completo: fechamento de dependências cruzadas,
  estatística/restores/lacunas/série/textos integrais, produtor/publicação/provas,
  retenção por contexto e integração dos leitores/UX/F5 continuam obrigatórios.
  Nenhuma rota legada foi ocultada. A correção visual d3cce01 foi publicada
  separadamente na main; nenhum read model foi enviado à main/VM/cloud.
  Automação CSV permanece depois do gate F5.
- Complementos terminais: CLI/Root/manutenção/orçamento de uma entidade e
  captura de revisões antigas/sem datas **28 aprovados/256,15s**,
  `.worktrees/test-env/completion-contexts-admin-root.xml`; guards finais de
  cobertura/diagnóstico e plano genérico PG **15 aprovados, 1 ignorado/42,72s**,
  `.worktrees/test-env/completion-contexts-final-guards.xml` (30 deselecionados).
  O ignorado é a variante SQLite do EXPLAIN PG; o caso PostgreSQL passou.
  Regressões integrais de Root/rebuild e schema69/GC22 seguem em execução.
- Contratos/contextos/joins/pacotes encerrados: **124 aprovados, 1 ignorado/287,78s**,
  `.worktrees/test-env/completion-contexts-contract-final.xml`. Sobrepõe ensaios
  anteriores e precede os quatro casos adicionais de cobertura, cobertos pelo
  complemento de guards acima. Não somar nem tratar isso como aceite do DTO/F5.
- Checkpoint `c3c6a8e` e merge `eb077f1` publicados somente na feature; o merge
  incorpora o hotfix visual d3cce01. Chromium após merge: **2 aprovados/6,97s**.
  Rodada de progresso periódica: estimativa aproximada **77%**, saldo **20–35h
  técnicas + homologação**, baixa confiança; próximo checkpoint após mais 90min
  de trabalho (contador da tarefa aproximadamente 172.340s).

### Continuação F4 — dependências de restore por wave, sem novo DDL

- O relatório original agrupa extrema de objetos por wave, sem restringir source
  nem revisão atual. O contexto agora congela páginas por esse pertencimento,
  unindo o índice `(wave,id)` com before-images. Captura inclui revisões antigas
  de outro owner, mudanças posteriores de wave, exclusões e IDs tardios; a
  paginação não recarrega dados atuais no lugar da evidência do ponto.
- O consumidor deve persistir fold/cursor na mesma transação e concluir todas
  as páginas antes de fechar o contexto; este helper não certifica fechamento
  de dependências sozinho. Cohort parcial rejeita esse fecho estrangeiro, em vez
  de assumir que objetos fora do cohort não existem. O índice da source continua
  separando esses objetos estrangeiros dos próprios membros da source.
- Testes das dependências, orçamento/rollback e seek por wave com 20 mil linhas:
  **11 aprovados, 1 ignorado/27,44s**, `.worktrees/test-env/completion-wave-dependencies.xml`
  (44 deselecionados; skip SQLite do EXPLAIN PG). Ainda falta o fold/manifesto
  persistido dessas páginas no produtor completo da estatística.
- Regressão Root/PG/reconstrução/contexto encerrada: **90 aprovados/743,42s**,
  `.worktrees/test-env/completion-contexts-root-rebuild-final.xml`; é a coleta
  ampla iniciada antes do helper de dependências por wave, validado acima.
  Migrações/GC V22 integrais continuam em execução; não são declaradas concluídas.
- Coleta integral posterior de contextos/catálogo: **55 aprovados, 1 ignorado/83,89s**,
  `.worktrees/test-env/completion-contexts-wave-full.xml`, já incluindo as
  dependências por wave e guards finais. Sobrepõe a coleta específica anterior.
  Próxima integração: fold/manifesto completo por source. A classificação de
  lacunas também precisa de vínculos segmento→fila no mesmo ponto, inclusive
  histórico de outro owner; não substituir esse fecho por uma varredura global
  de segmentos ou por lookup no estado atual. Nenhum gate público é dispensado.
- Regressão integral schema69/GC22 encerrada: **223 aprovados/1.240,07s**,
  `.worktrees/test-env/completion-contexts-schema69-gc22-full.xml`. Esta coleta
  começou antes das três tabelas de produtor a seguir; não é prova de GC V23.

### Continuação F4 — produtor persistido de objetos e restores, schema 70

- Novo produtor privado mantém fases/cursor/contadores na mesma transação Root.
  Congela geometria e pertencimento antes do fold de objetos; distingue revisão
  atual/histórica, bytes inteiros, OCI_ACCEPTED, VERIFIED e estados transferidos.
  Não usa SUM/COUNT sobre inventário para cada página nem guarda uma lista inteira
  no checkpoint. O resumo de controle tem limite fixo de 8 KiB.
- Cada wave possui fold persistido de MIN(requested) e MAX(available), sem filtro
  de owner/revisão. Pedido sem disponibilidade e disponibilidade sem pedido são
  independentes. Períodos esperados preservam planned/requested, previsão zero
  com fallback original e microssegundos; ranges imutáveis são consumidos em
  ordem por índice para união temporal retomável, sem arredondar cada página.
- Interrupção após inserir wave/fold/intervalo não pode consumir cursor pela
  metade. Deadline desfaz o savepoint; reconexões PG retomam. Cancelamento libera
  captura privada conhecida mesmo com resumo corrompido/aborto do frame auxiliar;
  protocolo futuro é preservado. Cohort parcial não certifica dependência fora dele.
- Schema 70 cria somente três tabelas vazias (builds/waves/ranges). GC V23
  inclui as três e traduz apenas V22 conhecido em andamento, preservando
  cursores, DONE, futuro e posições inválidas. Não ativa captura, flags ou leitores.
- Limite explícito: não há acionamento automático/CLI desse produtor; é componente
  privado ainda em construção. A fase LANE_DEPENDENCIES permanece pendente e
  não publica disponível/zero/falso sucesso. Ainda faltam lane/ociosidade/série,
  textos, telemetria, retenção/provas e integração integral no Root/leitores/UX.
  Não deixar uma execução privada aberta em produção; nenhuma foi iniciada ali.
- Primeira rodada **14 aprovados/42,93s**, `.worktrees/test-env/source-completion-builds-initial.xml`;
  guards/retomada/rollback ampliados **28 aprovados/67,78s**,
  `.worktrees/test-env/source-completion-builds-guards.xml`; migração/allowlist/hash
  **7 aprovados/35,23s**, `.worktrees/test-env/source-completion-builds-migration-gc.xml`
  (218 deselecionados). Sobrepõem-se; comparação real do relatório, regressões
  integrais schema70/GC23 e Root/reconstrução estão em execução.
- Comparação contra o SQL real, com atualizações capturadas pelo Root normal:
  **2 aprovados/96,29s**, `.worktrees/test-env/source-completion-builds-real-root.xml`.
  Confere apenas os contadores e restauração já implementados, não toda a saída
  do relatório. Protocolos de filhos futuros/índice de ranges recebem complemento.
- A fase LANE_INTERVALS agora congela os PKs de fila/objeto/wave referenciados
  pela geometria do mesmo ponto e resolve intervalos com os JOINs/fallbacks
  originais. Segmentos de zero bytes contam; wave/fila ausente não inventa
  duração. Telemetria inclui todos os segmentos próprios, mesmo quando o JOIN
  exclui sua duração. União/cursor/contadores/lacunas são transacionais.
- Lacunas são linhas indexadas no mesmo staging de ranges; não um array crescente
  na memória/JSON. LANE_DEPENDENCIES ainda para antes da classificação porque
  falta o fecho reverso segmento→fila. Não se espera a inbox global ficar vazia.
- Proveniência do complemento: a coleta `source-completion-builds-final.xml`
  terminou **32 aprovados e 1 falha/113,93s**. O teste esperava previsão zero
  após esvaziar os objetos, mas a wave mantinha planejamento explícito de 12s;
  corrigido o teste para preservar essa evidência. Não é erro de produção nem
  autorização para declarar a source completa. Nova coleta inclui lane e guards.
- Complementos terminais: lane estrangeira/fallback/INNER JOINs **2 aprovados/26,51s**,
  `.worktrees/test-env/source-completion-builds-foreign-lane.xml`; DDL final dos
  cursores da lane **2 aprovados/28,49s**, `.worktrees/test-env/source-completion-builds-lane-ddl.xml`
  (61 deselecionados). Regressão Root/PG/rebuild **88 aprovados/506,58s**,
  `.worktrees/test-env/source-completion-builds-root-regression.xml`, iniciada
  antes da extensão de lane e sem acionamento do produtor privado. Coletas
  finais da lane e migrações/GC V23 integrais continuam em acompanhamento.
- Coleta conjunta com lane: **41 aprovados, 1 ignorado/245,86s**,
  `.worktrees/test-env/source-completion-builds-with-lane.xml`; anterior aos
  dois casos estrangeiros complementares acima. O skip é EXPLAIN PG na variante
  SQLite; o caso PostgreSQL passou. Comparação final com SQL nativo, duração
  positiva/fim aberto e lacuna persistida: **2 aprovados/130,62s**,
  `.worktrees/test-env/source-completion-builds-real-lane-final.xml`. Sobrepõem-se,
  não somar. Migrações/GC V23 integrais continuam em execução.
- Coleta integral schema70/GC23 encerrada: **225 aprovados/1.139,03s**,
  `.worktrees/test-env/source-completion-builds-schema70-gc23-full.xml`.
  Checkpoint `3bf9680` publicado somente na feature. Esta coleta precede o
  índice reverso/prefixos da próxima unidade; não é prova de schema71/GC24.

### Continuação F4 — fecho reverso e ociosidade, schema 71

- Índice numérico reverso `(queue,id do segmento)` é mantido após a substituição
  da geometria, na mesma transação Root. Cobertura antiga exige preparo explícito
  e replay finito da geometria/ledger aplicada, sem esperar a inbox global ficar
  vazia. Bootstrap/candidato realmente vazio recebem somente certificado vazio.
  Pacotes exatos ausentes/futuros/incompatíveis não viram zero nem um horário EPOCH.
- Marker reservado no início do contexto certifica o ponto e seu teto; antes da
  troca live preserva-se a primeira imagem/ausência. Reparenting, exclusões e IDs
  tardios são pagos e não alteram vínculos do ponto. Fecho depois de contexto
  encerrado, marcador ausente ou controle futuro é recusado, nunca consulta live.
- Produtor privado v2 congela fila própria, incluindo todos os estados, calcula
  máximo horário de segmento por item (também de outro owner, sem filtro de
  wave/bytes) e prefixo máximo por `(available_at,id)`. Uma lacuna usa seek do
  último prefixo elegível e da primeira decisão Batch retomadora congelada.
  Evita COUNT por lacuna, scans globais e arrays crescentes. Preserva NULL,
  empates, espera inicial, truncamento por lacuna e precedência original,
  inclusive host factor zero com `or 1`.
- Source queues são congeladas em lotes; vínculos usam blocos de até 64 pais e
  páginas estáveis `(queue,segment)`. Recibos de pai concluído são explícitos,
  não um sentinel que exclua um ID BIGINT válido. Cursor, máximos, flags de
  cobertura, contadores, prefixos e classificação são transacionais.
- CLI `prepare-completion-queue-links --confirm` só prepara metadados do cohort
  existente. Respeita manutenção, Root exclusivo e reconstrução administrativa;
  Root continua com saldo do mesmo orçamento e turno reservado para lote 1.
  Diagnóstico mostra preparo/pendência/incompatibilidade com amostra limitada,
  sem reparar dados nem promover leitores. Prototipagens antigas sem pacote
  exato exigem enriquecimento/reconstrução explícita; não inventar cobertura.
- Schema 71 cria duas tabelas de vínculos/controle e uma de fila congelada,
  e acrescenta somente progresso constante ao controle privado existente.
  GC V24 traduz apenas V23 conhecido em andamento. Jobs v1 e futuros não são
  reescritos/ativados; cancelar v1 conhecido pode liberar COW, sem tocar cloud.
  Sem acionamento automático/CLI de builds completos: fronteira agora é
  SERIES_INPUTS, ainda BUILDING. Série/textos, telemetria restante, retenção,
  invalidação por dependências cruzadas, provas/publicação/leitores/UX/F5 pendentes.
- Evidência terminal inicial: pipeline/CLI **79 aprovados, 1 ignorado/213,71s**,
  `.worktrees/test-env/source-completion-idle-root-cli.xml`; precedência/COW
  **12 aprovados/44,40s**, `.worktrees/test-env/source-completion-idle-precedence.xml`;
  vínculos/rollback/planos PG **17 aprovados, 1 ignorado/31,99s**,
  `.worktrees/test-env/source-completion-queue-links-guards.xml`; SQL real/manutenção
  e orçamento Root **4 aprovados/144,63s**, `.worktrees/test-env/source-completion-idle-real-root-final.xml`;
  migração/GC focados **7 aprovados/29,69s**, `.worktrees/test-env/source-completion-idle-migration-gc.xml`.
  Sobrepõem-se, não somar; todos precedem o último recibo explícito de pai.
- Recibo de pai: migração focada **2 aprovados/17,74s**,
  `.worktrees/test-env/source-completion-idle-columns-final.xml` (97 deselecionados).
  Primeira coleta contratual falhou **1 caso/2,46s** por default booleano SQLite
  emitido como texto `'false'`. Corrigido para literal SQL e inicialização
  explícita, preservando validação estrita. Nova coleta contratual, default
  SQL, regressões amplas Root e schema71/GC24 continuam em execução.
- Após a correção: contrato **76 aprovados, 2 ignorados/184,90s**,
  `.worktrees/test-env/source-completion-idle-contract-corrected.xml`; default SQL
  de instalação nova/upgrade **2 aprovados/17,17s**,
  `.worktrees/test-env/source-completion-idle-ddl-boolean-final.xml` (61 deselecionados).
  Os ignorados são EXPLAIN PG na variante SQLite; PostgreSQL passou. Coletas
  integrais em curso foram iniciadas antes dessa correção do default; acompanhar
  sua proveniência e complementar os casos afetados, sem declarar tudo verde.
- Gate de frescor deve considerar dependências cruzadas, não só eventos diretos
  da source (por exemplo segmento de outro owner referenciando sua fila).
  Preservar snapshot antigo coerente não basta para declarar frescor atual;
  também não voltar a depender da inbox global ociosa. Continua obrigatório.
- Coleta ampla iniciada antes da correção terminou com **88 aprovados e 1 falha/400,51s**,
  `.worktrees/test-env/source-completion-idle-root-regression.xml`: parou no
  construtor SQLite com o mesmo default antigo já corrigido. Complemento
  executado depois da correção: **40 aprovados/122,80s**,
  `.worktrees/test-env/source-completion-idle-native-cli-corrected.xml`, incluindo
  comparação SQL/manutenção/orçamento e CLI. Não chamar a coleta ampla antiga
  de inteiramente verde.
- Migração/schema71 e GC24 integrais encerrados: **227 aprovados/893,25s**,
  `.worktrees/test-env/source-completion-idle-schema71-gc24-full.xml`.
  A coleta foi iniciada antes da correção do default; o complemento DDL
  posterior e os casos contratuais corrigidos acima documentam essa diferença.
  Este checkpoint continua privado e incompleto, sem promoção de leitores.

### Continuação F4 — série integral da source, schema 72

- Checkpoint anterior `e0a16a3` salvo/publicado exclusivamente na feature.
- Materializador privado `console_source_series`, por contexto e resolução
  inteira 24–360, sem consulta ao histórico original. Cursores duráveis para
  insumos, extrema, sobreposições, medições, eventos e pontos. Preserva sequência
  do último positivo antes de validar duração, reconstrução proporcional,
  prioridade medida, teto somente reconstruído, microssegundos e pico sem
  worker fictício em intervalos adjacentes. Zero permanece sem limite.
- Resultado lê até 361 linhas de pontos limitados/selados com checksum. GET
  não inicia nem repara. Controle de tamanho constante e soma inteira de workers;
  futuras versões, trabalho parcial perdido ou cursor fora do ponto não podem
  produzir zero aparente. Série vazia mantém contrato legado.
- Produtor privado da conclusão agora paga SERIES_INPUTS e só para em
  COMPLETION_TELEMETRY, ainda BUILDING. Não há ativação de família/driver público.
  A rota legada da source ativa não foi declarada migrada: antes disso resolver
  frescor e disponibilidade das resoluções, sem job iniciado por requisição ou
  reconstrução global periódica. Não ocultar esse item sob o gráfico padrão 180.
- Schema72: cinco tabelas vazias, sem backfill/ativação. GC25 traduz somente
  GC24 conhecido em andamento e cobre tabelas derivadas, sem tocar domínio.
  Retenção por contexto continua pendente, além da coleta de namespace.
- Primeira coleta falhou por fixture sobrescrever owner estrangeiro
  (**1 falha/2,80s**, `.worktrees/test-env/source-series-first.xml`). Helper
  corrigido; contrato **46 aprovados/107,64s**,
  `.worktrees/test-env/source-series-contract.xml`; ampliação **50 aprovados/184,92s**,
  `.worktrees/test-env/source-series-contract-extended.xml`. Sobrepõem-se.
  Coletas finais de integridade/planos PG, SQL real/Root, migração/GC e regressão
  Root/rebuild em execução. Sem VM/cloud/main e sem encerrar F5.
- Integração com produtor/SQL real: **63 aprovados, 1 ignorado/313,01s**,
  `.worktrees/test-env/source-series-build-native-root.xml`. Coleta final inicial
  da série: **50 aprovados e 1 falha/200,21s**,
  `.worktrees/test-env/source-series-final-contract-plans.xml`: a expectativa de
  SELECTs ignorava cache transacional de escopo. O teste passou a usar transações
  independentes; nova coleta em curso, sem remover o cache correto.
- GC adicional revelou falha real no PostgreSQL: cursor temporal persistido
  voltava como VARCHAR (**1 aprovado, 1 falha/7,06s**,
  `.worktrees/test-env/source-series-event-cleanup.xml`). Corrigida conversão e
  binds pelos tipos da PK. Complemento **8 aprovados/30,47s**,
  `.worktrees/test-env/source-series-final-cursors-gc.xml` (56 deselecionados),
  com reinício JSON, timestamps fracionários empatados, isolamento e guards de
  perda de parcial/cursor. Regressão de GC posterior em execução; a coleta
  integral de schema foi iniciada antes dessa correção de execução.
- Coleta final corrigida: **61 aprovados, 1 ignorado/297,63s**,
  `.worktrees/test-env/source-series-final-corrected.xml`, com resoluções reais,
  SQL/aritmética nativa, integridade, transações independentes, guards finais
  e planos naturais de índice no PostgreSQL. O skip é EXPLAIN PG no SQLite;
  PostgreSQL passou. O teste de GC temporal foi adicionado depois e consta no
  complemento acima, que se sobrepõe aos guards (não somar).
- Regressão Root/PG/reconstrução **88 aprovados/528,09s**,
  `.worktrees/test-env/source-series-root-rebuild-regression.xml`. Migração e GC
  integrais ainda em acompanhamento; o produtor completo não está promovido.
- Resumo periódico ao operador, cerca de 78%; estimativa ampla de 20–35 horas
  técnicas mais homologação. Próximo resumo após mais 90 minutos de trabalho
  (referência da tarefa: aproximadamente 177.753 segundos acumulados).
- Coletas integrais encerradas: **229 aprovados/1.166,22s**,
  `.worktrees/test-env/source-series-schema72-gc25-full.xml`, iniciada antes da
  correção do cursor; GC posterior **164 aprovados/869,88s**,
  `.worktrees/test-env/source-series-gc25-typed-cursors-regression.xml`.
  Checkpoint `e2749a5` publicado só na feature, sem main/VM/cloud.

### Continuação F4 — telemetria e liberação da captura

- Produtor privado de conclusão v3, sem nova migração/alteração dos filhos
  numéricos v2. Estatísticas de decisões: amostras positivas, soma inteira e
  pico de targets, e mínimo/média/máximo da taxa agregada observada. Ordem
  cronológica com cursor durável, sem depender da ordem física do banco.
  NULL/zero/negativo de taxa não cria amostra; workers zero não entram na média.
- COMPLETION_TELEMETRY paga páginas congeladas e só então chega à fronteira
  AUTOSCALE_CURVE, ainda BUILDING. Jobs v1/v2 não são reinterpretados; podem ser
  cancelados explicitamente. Nenhum consumidor/flag recebe relatório parcial.
- Após completar fechos estrangeiros e ociosidade, sela o contexto e libera
  o slot de before-images antes da materialização pesada. Outra source pode
  congelar seu ponto em paralelo; cancelar o antigo não libera o slot novo.
  Nenhuma dependência ausente após fechar volta ao estado operacional atual.
- Evidência anterior à selagem antecipada: **86 aprovados, 1 ignorado/552,43s**,
  `.worktrees/test-env/source-completion-dispatch-stats-v3.xml`; puros finais
  **16 aprovados/7,24s**, `.worktrees/test-env/source-completion-dispatch-stats-pure-final.xml`;
  taxas/targets positivos contra SQL real com mutação após o ponto
  **2 aprovados/137,08s**, `.worktrees/test-env/source-completion-dispatch-positive-real-root.xml`.
  Coleta conjunta após selagem/duas sources em andamento; não somar sobrepostos.
- Curva com textos integrais, recuperação de leases, retenção, gates e leitores
  completos continuam pendentes. Recuperação exige owner **direto** do evento,
  não o source inferido da wave em `payload.s`. Texto atual por chunk não prova
  conteúdo histórico do ponto; preservar essa distinção na próxima unidade.
- Coleta conjunta final após selagem e liberação: **125 aprovados, 1 ignorado/595,78s**,
  `.worktrees/test-env/source-completion-dispatch-final-sealed-contexts.xml`.
  Inclui helpers, pipeline, SQL real e contextos/duas sources/cancelamento.
  Skip EXPLAIN PG na variante SQLite; não encerra consumidores nem F5.

### Continuação F4 — textos completos vinculados ao ponto

- Schema 73 acrescenta quatro tabelas de insumo canônico (controle, epochs,
  documentos e partes). Nenhum backfill/flag/ativação/GET de normalização.
  Triggers de revisão não comparam/copiam/interpretam os Texts. Atribuições aos
  campos rastreados invalidam inclusive no-op; progresso numérico não invalida.
- Normalização explícita de um batch com admissão de bytes UTF-8 e tempo,
  integrada à manutenção. Padrão 16 MiB de entrada; recursos maiores exigem
  escolha explícita, não truncamento. Lock compartilhado de uma linha durante
  o writer, sem leases/restore/cloud. Unicode, NULL e vazio preservados.
  Partes de até 8.192 caracteres com hashes/encadeamento e documento imutável.
- Root lê epoch/tracking no mesmo SELECT dos números e só vincula a revisão
  exata. A preparação notifica a inbox estável na mesma transação; atualização
  de texto depois não pode entrar num ponto antigo. Contexto mantém descritor
  do primeiro ponto, sem reparar ausência com um texto atual.
- CLI `normalize-completion-text --batch-id ID --confirm`, com limites
  explícitos; não aceita ampliação por source/projeto/`--all`. Diagnóstico
  constante no status. Canônicos excluídos do GC por namespace, como os demais
  insumos; retenção canônica ainda é pendência, não coberta por essa exclusão.
- Casos locais iniciais revelaram uma dependência indevida de linha de controle
  Root ausente na normalização isolada. Corrigida sem criar controle/ativar
  captura implicitamente. Primeiro contrato SQLite corrigido **15 aprovados /
  30,94s**, `.worktrees/test-env/completion-texts-sqlite-contract.xml`; ampliação
  **19 aprovados / 4,15s**, `.worktrees/test-env/completion-texts-sqlite-extended.xml`.
  Coletas sobrepostas; versão final e regressão schema/contextos em execução.
- Ainda faltam curva consumidora/normalização automática admitida, contador
  direto de recuperação, publicação/frescor/retenção e leitores do escopo
  integral. Continua BUILDING na fronteira AUTOSCALE_CURVE e F5 pendente.
  Nenhuma correção de autenticação do bundle foi misturada nesta unidade.
- Primeira rodada nos dois bancos: **25 aprovados / 204,34s**,
  `.worktrees/test-env/completion-texts-postgres-first.xml`, antes dos novos
  casos de integridade/planos e do agrupamento posterior. Metadados do Root
  passaram a uma busca limitada por página, não N+1 por batch; protocolo é
  congelado junto de tracking/epoch/números no SELECT. Rodada dessa alteração
  será registrada separadamente; não somar coletas sobrepostas.
- Rodadas encerradas, sem somar sobrepostos: integridade/planos pré-agrupamento
  **53 aprovados, 1 ignorado / 211,12s**,
  `.worktrees/test-env/completion-texts-final-contract-plans.xml`; versão final
  agrupada **55 aprovados, 1 ignorado / 214,46s**,
  `.worktrees/test-env/completion-texts-batched-final-postgres.xml`. A última
  cobre edição em outra transação PG enquanto o Root continua aberto e planos
  naturais por chaves em histórico maior. Skip: EXPLAIN PG na variante SQLite.
- Regressão schema/contextos/insumos/produtor **167 aprovados / 693,28s**,
  `.worktrees/test-env/completion-texts-schema73-context-regression.xml`,
  iniciada antes do agrupamento. Root/insumos SQLite pós-agrupamento
  **81 aprovados / 23,51s**, `.worktrees/test-env/completion-texts-root-inputs-sqlite.xml`.
- Revisão separou o ID do advisory lock do normalizador (`818001662`) do
  comparador preexistente de relatórios. Complemento final, incluindo locks
  independentes, manutenção e migração73 nos dois bancos: **6 aprovados,
  1 ignorado / 25,62s**, `.worktrees/test-env/completion-texts-final-lock-schema73.xml`.
  Skip: teste de advisory lock PG na variante SQLite. Nenhuma intervenção externa.
- Próxima unidade: amostragem durável da curva, preservando stride/terminal e
  igualdade dos valores originais (não IDs nem valores já arredondados).
  Readiness deve ser por source e ponto aplicado; uma referência pendente num
  contexto antigo não pode ser corrigida com texto atual. Preparar antes de
  novo contexto, sem aguardar ociosidade global nem habilitar leitura parcial.

### Continuação F4 — curva materializada do ponto selado

- Schema74: duas tabelas derivadas de curva, vazias na migração. GC26 cobre
  ambas e traduz apenas GC25 conhecido em andamento, sem canônicos/operacional.
  Produtor privado v4 mantém filhos numéricos v2/série v1; v1/v2/v3 antigos não
  são reinterpretados, mas cancelamento conhecido preserva a liberação segura.
- Páginas cronológicas pagas, incluindo descartados da amostragem; total da
  telemetria congelada, sem COUNT/OFFSET. Até120 decisões entram todas; acima,
  stride ceil(N/120) e terminal só quando diferem os valores da tupla original.
  IDs/wave/arredondamento/prévia não substituem igualdade; NULL/vazio/zero,
  sinal de zero numérico e caudas completas dos textos têm os contratos legados.
- Referências canônicas verificadas por página antes de confirmar progresso.
  Leitor privado limita a121 pontos e verifica pacote/hash/posição/ordem,
  cópia congelada e canônico exato. Texto integral por partes limitadas com
  vínculo ao ponto; sem texto operacional, recálculo ou reparação por leitura.
  Texto não amostrado não é carregado. Autorização HTTP/UX ainda pendente.
- Outra source pode capturar enquanto a curva antiga materializa. Se uma
  referência não existia no contexto, prepará-la depois não altera o passado:
  só novo ponto privado preparado pode concluir. A fronteira do pai avança
  para COMPLETION_DOCUMENT, ainda BUILDING; nenhum relatório público parcial.
- Fixture inicial wave/texto inconsistente gerou **1 aprovado, 2 falhas/7,25s**,
  `.worktrees/test-env/completion-curve-sqlite-first.xml`; corrigida a fixture,
  sem relaxar validação. Contrato inicial SQLite **64 aprovados, 1 ignorado /
  91,37s**, `.worktrees/test-env/completion-curve-sqlite-contract.xml`, antes
  dos checks finais de referências e novos casos. Primeira coleta conjunta
  **58 aprovados/420,34s**, `.worktrees/test-env/completion-curve-postgres-first.xml`,
  inclui Root, normalizador admitido e SQL nativo; anterior aos checks finais.
- Complemento final da transação pai/última página **2 aprovados/8,52s**,
  `.worktrees/test-env/completion-curve-parent-atomic-phase.xml`. Coletas
  principais finais e regressões schema/GC/pai ainda em acompanhamento.
  Não somar coletas sobrepostas. Sem main/VM/cloud e sem alterar pausas operacionais.
- Permanecem contador direto de recuperação, documento completo/provas/frescor,
  driver/preparação admitida, retenção, UX/leitores e consumidores/gates de toda
  a ferramenta. A automação executiva não foi iniciada e F5 não está encerrado.
- Coleta final da curva **73 aprovados, 1 ignorado/459,61s**,
  `.worktrees/test-env/completion-curve-final-frozen-plans-gc.xml`: amostragem,
  referências congeladas/canônicas, Source estrangeira não preparada, wave NULL,
  ordenação/tempos empatados, retomada, integridade, 1/10 leitores, plano PG e
  GC preenchido com cursor JSON sem apagar canônicos/vizinhos. Complemento de
  transação pai/última página acima foi acrescentado depois; não somar.
- Regressão do pai v4/Root/SQL real **81 aprovados, 1 ignorado/449,58s**,
  `.worktrees/test-env/completion-curve-parent-v4-root-regression.xml`.
  Em ambas, skip é EXPLAIN específico do PG na variante SQLite.
- Schema/GC inicial **228 aprovados, 2 falhas/966,97s**,
  `.worktrees/test-env/completion-curve-schema74-gc26-regression.xml`.
  Fixture histórica v37 simulava migração só até GC25; o novo guard GC26
  recusou corretamente. Completada a cadeia da fixture, sem relaxar o guard
  nem alterar migração/produção: complemento **7 aprovados/26,65s**,
  `.worktrees/test-env/completion-curve-gc26-chain-corrected-tail.xml`, cobrindo
  dois casos corrigidos, três finais não executados e dois de migração74
  repetidos. Não reclassificar a primeira coleta como verde.
- SQL nativo/normalizador/Root, última fixture isolada por chave de lock entre
  schemas de teste, **2 aprovados/123,78s**,
  `.worktrees/test-env/completion-curve-real-root-isolated-final.xml`.
  Sem mudança do lock de produção, sem main/VM/cloud. Próxima dependência:
  contador de recuperação por Event.source_id direto, com cobertura explícita.

### Continuação F4 — recuperação por Event.source_id direto

- Schema75: três tabelas derivadas (índice esparso, contadores positivos por
  source, replay). Apenas DDL/índices e tradução GC26→GC27 conhecido ativo;
  nenhuma contagem/backfill/intenção/flag por instalação/GET. Ativação explícita
  de namespace realmente vazio certifica vazio; baseline ainda bloqueia leitura.
- Pacote Root guarda owner original antes do fallback `payload.s` pela wave.
  NULL direto não pertence à source da wave. Apenas o kind exato de recuperação
  contribui, sem janela temporal; atualização/owner/kind/exclusão compensam.
  Índice/contador/recibos atômicos, sem duplicar repetição. Zero exige cobertura
  e ausência no índice da source; contador ausente com índice não vira zero.
- CLI `prepare-completion-events --confirm` fixa teto finito da ledger, sem
  ampliar escopo. Páginas por PK, recibos exatos inclusive de exclusão, sem
  esperar inbox global vazia. Root paga EOF e reserva turno de uma unidade
  `%512=256`. Tráfego novo, inclusive ID baixo, mantém o ponto aplicado.
- Incompatibilidade auxiliar não aborta outras famílias Root nem repara futuro:
  quarentena explícita deste modelo, sem busy loop. Produtor privado v5 congela
  `lease_recovery_events` antes do contexto, junto dos demais insumos na Root TX.
  v1/v2/v3/v4 antigos não são reinterpretados; cancelamento conhecido permanece.
  Fronteira ainda COMPLETION_DOCUMENT/BUILDING. Documento/driver/leitores/gates
  e retenção seguem pendentes; automação executiva não iniciada.
- Primeiro SQLite **56 aprovados, 1 ignorado/37,61s**,
  `.worktrees/test-env/completion-events-sqlite-first.xml`, antes dos novos
  guards/casos. Primeira coleta conjunta **36 aprovados, 2 falhas/276,83s**,
  `.worktrees/test-env/completion-events-postgres-first.xml`: fixture de upgrade
  sem orçamento Root admitido; corrigida a fixture, sem afrouxar barreira.
  SQLite corrigido **24 aprovados/33,49s**,
  `.worktrees/test-env/completion-events-corrected-sqlite.xml`, antes do guard
  de contador ausente/índice por source. Demais rodadas em execução, não somar.
- Resumo periódico de 04/12/2026 18:38 BRT: aproximadamente **80%** do escopo
  integral; **18–32 horas técnicas mais homologação**, estimativa ampla.
  Próximo após mais90min de trabalho: referência183.155s da tarefa. Sem main,
  VM/cloud, sem promover resultados parciais nem encerrar F5.
- Ampliação **43 aprovados, 1 ignorado/258,53s**,
  `.worktrees/test-env/completion-events-corrected-contract-plans.xml`, antes
  do guard de resumo ausente. Após o guard **52 aprovados, 1 falha, 1 ignorado /
  213,66s**, `.worktrees/test-env/completion-events-final-source-presence-plans.xml`:
  PG escolheu Seq Scan para `LIMIT1` sem ordem com muitas linhas incompatíveis
  em outro namespace. Diagnóstico **1 falha, 1 ignorado/3,40s**,
  `.worktrees/test-env/completion-events-plan-diagnostic.xml`, confirmou risco.
  Busca ordenada/literais corrigidos, sem forçar índice; diagnóstico corrigido
  **1 aprovado, 1 ignorado/2,63s**,
  `.worktrees/test-env/completion-events-ordered-plan-diagnostic.xml`.
  Validação final com plano genérico, migração/GC e pai/reconstrução em curso.
  Não somar coletas; skip EXPLAIN PG na variante SQLite. Sem publicação ainda.
- Validação terminal: contrato/Root/planos natural e genérico/CLI/GC preenchido
  **57 aprovados, 1 ignorado/270,37s**,
  `.worktrees/test-env/completion-events-final-ordered-generic-gc.xml`;
  migrações/GC integrais **235 aprovados/990,12s**,
  `.worktrees/test-env/completion-events-schema75-gc27-full.xml`;
  pai v5/Root/curva/reconstrução **191 aprovados, 2 ignorados/874,00s**,
  `.worktrees/test-env/completion-events-parent-v5-rebuild-regression.xml`.
  Skips são EXPLAIN PG na variante SQLite; não somar com rodadas anteriores.
  Documento completo/provas/publicação continuam próximos, sem leitores ativos,
  aceite visual/operacional, alteração de main ou intervenção na VM.

### Continuação F4 — documento privado completo de conclusão

- Schema76/GC28: uma tabela de documento derivado e tradução apenas do cursor
  GC27 ativo conhecido. Nada de backfill/intenção/flags por instalação/GET.
- Produtor paga uma última unidade e grava documento+DONE atomicamente. Todas
  as seções escalares e fórmulas legadas vêm do ponto selado, não de inventário
  ou configuração posteriores. Gate exato da rota de conclusão, distinto do
  resumo geral; null/zero de estimativa/limite preservados, sem zero inventado.
- Corpo limitado pelos contratos de entrada/curva (1.312.000 caracteres)
  inclui base histórica inteira e até121 descritores de textos
  integrais congelados. Referência não substitui acesso ao texto: publicação
  HTTP, provas/frescor e UX/rota de texto ainda precisam ser concluídas antes
  de promover leitores. Não chamar documento privado de aceite final público.
- Leitura privada valida corpo/identidade/ponto/insumos e apenas chaves e
  conjuntos limitados congelados. Nenhuma consulta de histórico operacional,
  nenhum fallback, reparação ou início de produtor pelo leitor. GC por namespace
  não apaga canônicos, vizinhos, snapshots ativos nem domínio.
- SQLite inicial **62 aprovados, 2 falhas, 52 ignorados/90,72s**,
  `.worktrees/test-env/completion-document-sqlite-first.xml`: fixtures com zero
  Float não normalizado e UPDATE de configuração sem linha prévia. Corrigidas
  fixtures, sem relaxar guards. Diagnóstico isolado anterior:5 aprovados/2falhas.
  Validação conjunta/SQL nativo/migração/GC segue em andamento. Sem main/VM/cloud;
  driver, retenção, publicação, UX e restantes consumidores/F5 permanecem.

Próxima unidade de integração (não substituir por outro checkpoint apenas de
compatibilidade): preparar textos com admissão antes de congelar o novo ponto;
conectar o produtor ao orçamento/manutenção do Root com invalidação relevante
por source; publicar estatística final e séries com prova/frescor e habilitação
explícita; integrar comparação/CLI e HTTP/UX sem fallback pesado. Acesso por
partes aos textos deve validar um vínculo pequeno assinado ao pai/ponto, sem
reler o documento inteiro por fragmento. Preparação posterior nunca conserta
um contexto antigo. Cobrir retenção de gerações/artefatos e os leitores ainda
restantes da ferramenta, mantendo F5 e o plano consumidor separados.
O contrato de série continua aceitando24–360 buckets: ter somente a resolução
privada180 não encerra esse requisito. Atualização de source ativa não pode
repetir todo o histórico a cada heartbeat nem depender de pedido GET para
enfileirar cálculo. Remover também o estado visual “Calculando” na migração do
modal, mostrando data/versão/preparação e cancelando respostas de seleção antiga.

Evidências terminais, sem somar coletas sobrepostas:

- Contrato/curva/Root/SQL nativo inicial:117 aprovados/1 ignorado/562,42s,
  `.worktrees/test-env/completion-document-contract-first.xml`, anterior aos
  últimos guards de cabeçalho/versão e ao teto derivado.
- SQLite nativo:33 aprovados/21 ignorados/36,07s,
  `.worktrees/test-env/completion-document-final-sqlite.xml`; sem URL PG, não
  apresentar como validação PG nem do último guard.
- Contrato/cabeçalho/SQL nativo/plano/migração selecionada:60 aprovados/
  1 ignorado/66 desmarcados/238,09s,
  `.worktrees/test-env/completion-document-final-point-metadata-plans.xml`.
- Complemento admissão/atomicidade/versão/plano/limite:11 aprovados/
  1 ignorado/42 desmarcados/40,76s,
  `.worktrees/test-env/completion-document-final-root-version-guards.xml`.
- Último teto derivado,65.000 emojis/guard/migração76:6 aprovados/
  121 desmarcados/40,31s,
  `.worktrees/test-env/completion-document-bound-derived-final.xml`.
- Migração/GC integral em acompanhamento; skips específicos EXPLAIN PG nas
  variantes SQLite quando PG configurado. Não encerrar F4/F5 por esse checkpoint.
- Resultado terminal integral: **237 aprovados/1060,78s**,
  `.worktrees/test-env/completion-document-schema76-gc28-full.xml`, cobrindo
  migrações históricas/limpeza/retomada/isolamento. DDL do último teto derivado
  coberto pelo complemento de6 casos acima. Checkpoint somente na feature;
  não promover flags, main ou VM, nem encerrar o plano por essa validação local.

### Continuação F4 — execução durável de conclusão pelo Root

- Schema77/GC29: jobs explícitos por source e recibos aplicados por batch, vazios
  na migração; tradução apenas de GC28 ativo conhecido. Nenhum enrollment,
  original/histórico lido por instalação nem flags públicas promovidas.
- CLI build/cancel/status com source exata. Pedido só enfileira sob manutenção/
  lock, exige cobertura preparada e não amplia cohort. O Root continua páginas
  no orçamento existente, incluindo EOF/transições e turno1 `%1024=512`.
- Preparação automática **do trabalho solicitado**, não varredura global:
  até121 decisões amostradas/terminal, admissão16MiB original por unidade e
  tempo restante, mesma serialização do normalizador. Espera recibos exatos
  usando a ordem de commits Root, inclusive época posterior ainda pendente;
  nunca espera inbox global vazia nem repara texto no contexto velho. Depois
  prepara/captura outro ponto e conclui o documento privado.
- Falha/admissão bloqueia o job sem alterar negócio. Captura ainda retida é
  liberada em unidade paga RELEASING antes do bloqueio, com checagem de owner/
  protocolo. Cancelamento conhecido libera até JSON de controle danificado;
  futuro é preservado. Artefatos/cursor/refresh/recibos atômicos e manutenção
  mantida; outra entidade Root pode confirmar na mesma TX de um erro auxiliar.
- Ainda faltam enrollment/invalidação relevante/estrangeira, publicação assinada/
  frescor/comparação HTTP/UX, séries ativas24–360, clone de intenção e retenção
  por geração/artefato. GC atual da etapa privada é por namespace; não rodar
  piloto grande na VM nem interpretar last_generation como leitor público pronto.
- Inicial2 falhas/1 skip/35,33s: CursorResult precisava `.all()`; correção de
  código. Diagnóstico1 falha/16,83s. Coleta corrigida10 aprovados/2 falhas/483,18s:
  fixture usava MAINTENANCE_HELD, contrato correto PAUSED; corrigida fixture,
  barreira intacta. SQLite intermediário16 aprovados/1 falha/11 skips/140,34s
  carregou fixture anterior à correção. Não declarar esses conjuntos verdes.
- Primeira regressão schema/GC interrompida deliberadamente após acrescentar
  recibos:101 aprovados/648,47s,
  `.worktrees/test-env/source-completion-driver-schema77-gc29-full.xml`.
  Final atual em execução. Complemento isolamento/recibo futuro/CLI5 aprovados/
  169,95s, `.worktrees/test-env/source-completion-driver-isolation-future-cli-final.xml`.
  Plano inicial com10mil futuros1 aprovado/1 skip/64,53s,
  `.worktrees/test-env/source-completion-driver-final-seek-plan.xml`, anterior
  à seleção RELEASING; validar versão final separadamente e não somar coletas.
- Resumo periódico na referência183.214s da tarefa: aproximadamente **81%**
  do escopo integral, estimativa ampla de **16–30 horas técnicas mais
  homologação**. Próximo após188.614s acumulados. Não é prontidão de atualização:
  publicação/frescor HTTP, UX, retenção, demais consumidores e F5 ainda pendentes.
- Rodadas terminais adicionais: fluxo Root/recibos/época posterior anterior à
  liberação paga e últimos guards **28 aprovados/969,09s**,
  `.worktrees/test-env/source-completion-driver-watermarks-final.xml`;
  migração/GC final com jobs+recibos **239 aprovados/1019,01s**,
  `.worktrees/test-env/source-completion-driver-schema77-gc29-watermarks-final.xml`;
  fila vazia sem carregar cohort **1 aprovado/1,99s**,
  `.worktrees/test-env/source-completion-driver-empty-queue-final.xml`.
  Contrato final com RELEASING/Root/plano em execução, não somar coletas nem
  apresentar como prontidão geral. Ainda sem publicação desta etapa/main/VM.
- Root existente + complemento final de liberação/índice: **52 aprovados,
  1 ignorado, 33 desmarcados/431,21s**,
  `.worktrees/test-env/source-completion-driver-root-regression-release-plan.xml`,
  já com RELEASING e fila vazia otimizada. Skip é EXPLAIN PG na variante SQLite.
  Suíte ampliada do driver ainda ativa; esse recorte não substitui seu terminal.
- Terminal da suíte ampliada: **36 aprovados, 1 ignorado/1445,12s**,
  `.worktrees/test-env/source-completion-driver-final-release-watermarks-plan.xml`.
  Inclui SQLite/PostgreSQL, retomada, recibos, cancelamento, liberação paga e
  plano natural com controles futuros. O caso de fila vazia adicionado depois
  é coberto pela coleta separada já registrada; não somar conjuntos sobrepostos.
  Checkpoint de código `aa4a581`, exclusivamente na feature. Próximo trabalho:
  retenção individual de pontos substituídos/abortados, com cursor pago e
  proteção de capturas e do último documento completo. F5 permanece pendente.

### Continuação F4 — retenção de pontos privados substituídos

- Schema78/GC30: intenção de retenção por ponto, criada na mesma transação que
  cancela/substitui o ponteiro do driver. Aborto para preparar textos e troca
  por um documento novo também aposentam o ponto antigo; não deixam uma cópia
  integral por tentativa indefinidamente. O ponto completo atual é protegido.
- Carência1h, sem trabalho por GET/startup. O Root divide seu orçamento entre
  construção e limpeza. Cada página (inclusive EOF) confirma junto com cursor
  tipado e verifica novamente Root/source/protocolos, heads de captura e os
  ponteiros ativo/último completo. A lista estática tem17 tabelas derivadas;
  não inclui domínio, controles singleton, vínculos LIVE nem textos canônicos.
- Proteção ou controle conhecido inválido bloqueia a limpeza sem busy loop;
  protocolo/contrato/namespace futuro não é selecionado. Falha de orçamento/DB
  desfaz página+cursor e tem backoff30s, limitado a3 falhas. JSON, datas e chaves
  são validados; índice natural evita procurar entre10mil controles futuros.
- Evidências terminais: contrato inicial **30 aprovados/28,00s**,
  `.worktrees/test-env/source-retention-first.xml`; migração imediata **5 aprovados/
  37,95s**, `.worktrees/test-env/source-retention-schema78-first.xml`; Root inicial
  **7 aprovados/434,41s**, `.worktrees/test-env/source-retention-root-first.xml`;
  migrações/GC integrais **241 aprovados/1529,43s**,
  `.worktrees/test-env/source-retention-schema78-gc30-full.xml`. Esses conjuntos
  antecedem os últimos guards de orçamento/fairness. Rodada desses guards:
  **36 aprovados, 2 ignorados/33,26s**,
  `.worktrees/test-env/source-retention-final-budget-plans.xml`. Skips são os
  recortes específicos PG/SQLite na variante oposta. Não somar sobreposições.
  Complemento final Root/DDL/guards em execução; não é aceite HTTP/UX/F5.
- Próxima integração continua sendo inscrição/invalidação relevante por source
  (incluindo dependências estrangeiras), publicação assinada/frescor/comparação
  e migração do HTTP/UX, além das séries ativas24–360 e consumidores restantes.
  Antes de publicar tokens de texto, TTL/pins devem ser compatíveis com a
  carência; retenção não pode remover um ponto ainda autorizado ao navegador.
- Integração futura de branches: o hotfix AWS `18ef5b6` está separado em
  `fix/aws-auth-blocker`, aguardando autorização para main, e reserva schema20.
  Se adotado, integrar sua barreira e compatibilizar/renumerar as revisões desta
  feature **antes** de qualquer promoção. Não sobrescrever checksum do histórico
  já instalado em produção. A numeração78 deste checkpoint é somente da feature.
- Terminal integrado Root/DDL/orçamento/índice: **45 aprovados, 2 ignorados /
  553,08s**, `.worktrees/test-env/source-retention-final-root-budget-ddl.xml`.
  Retomada administrativa/CLI: **47 aprovados, 2 ignorados/38,65s**,
  `.worktrees/test-env/source-retention-final-admin-cli.xml`. O complemento
  dos últimos guards de metadados da retomada ainda em execução; não somar
  conjuntos. `retry-source-completion-retention` exige source+ponto exatos e
  confirmação, valida novamente proteção/cursor/protocolo e apenas reenfileira
  a limpeza. Não apaga dados na CLI, não reseta cursor nem contorna manutenção.
- Complemento terminal dos guards atuais e CLI existente: **20 aprovados,
  1 ignorado, 68 desmarcados/9,20s**,
  `.worktrees/test-env/source-retention-cli-current-guards.xml`. Retenção local
  concluída nesta etapa; HTTP/publicação/invalidação por source e F5 continuam
  abertos. Nenhuma flag pública, VM, cloud ou main foi alterada.

### Continuação F4 — inscrição e invalidação por source (schema79/GC31 da feature)

- Inscrição administrativa explícita `watch-source-completion`/`unwatch-source-completion`,
  com ID exato, confirmação, manutenção, cobertura preparada e lock Root. Só
  registra intenção; não produz em CLI/GET/startup, não amplia cohort nem
  promove leitura. O pedido manual privado continua separado da inscrição.
- O Root só enfileira automaticamente o histórico final quando o status e os
  contadores correntes satisfazem o predicado exato de conclusão, incluindo
  verificação ou entrega OCI aceita. Revalida antes de começar um job automático
  já enfileirado. Em discovery/inventário parcial espera por nova alteração,
  sem heartbeat de reconstrução. Preserva o último ponto completo mesmo quando
  um pedido manual produz um ponto parcial; retenção protege essa referência.
- Invalida na mesma transação dos insumos aplicados, comparando apenas os campos
  relevantes normalizados (incluindo referências integrais de decisões). Ignora
  aliases/heartbeat/eventos alheios e medições não positivas. Mudanças de owner
  alcançam antigo/novo; novos objetos/segmentos estrangeiros alcançam os owners
  aplicados de wave/fila. Não consulta originais para determinar invalidação.
- Lookup estrangeiro real durante captura registra interesse por PK, inclusive
  tombstone; compara primeira imagem congelada com estado aplicado atual para
  fechar a corrida de registro tardio. Before-images de alterações alheias não
  inscrevem interesses. Leitura selada/GET não escreve, repara ou reinscreve.
- Um limite compartilhado de fanout por página manda overflow/configuração
  global para rodadas paginadas por source inscrita. Nova versão não reinicia
  cursor/ceiling em curso; é coalescida para a próxima rodada. Trabalho e GC
  dividem o mesmo orçamento/fairness. Falhas conhecidas têm backoff/quarentena;
  cancelamento manual não é desfeito por um novo heartbeat.
- A migração cria3 tabelas vazias, sem backfill/inventário ou flags. GC31 e
  contrato2 de retenção por ponto acrescentam a nova tabela de dependências
  sem mudar cursores antigos. Só checkpoints de contratos conhecidos são
  traduzidos; versões futuras permanecem preservadas. Revisões1–78 mantêm seus
  checksums. A compatibilização futura com o hotfix AWS separado continua exigida.
- Evidência inicial SQLite:26 aprovados/1 falha/17 skips/5,64s; fixture de
  manutenção tentava coluna `protocol` inexistente. Corrigido teste, sem mudar
  barreira. Contrato nativo inicial:44 aprovados/14,62s,
  `.worktrees/test-env/source-watch-native-first.xml`, anterior aos últimos
  guards/proteção de parcial. Diagnóstico posterior:4 aprovados/2 falhas/3,33s,
  `.worktrees/test-env/source-watch-guards-diagnostic.xml`; assert de SQL não
  reconhecia leitura singleton por PK tenant do broadcast. Corrigida a asserção
  mantendo a proibição de catálogo/histórico sem limites. Migração nova/guards
  isolados:10 aprovados/44,60s,
  `.worktrees/test-env/source-watch-new-migration-diagnostic.xml`.
- Root inicial real:9 aprovados/37 desmarcados/453,37s,
  `.worktrees/test-env/source-watch-root-first.xml`, antes da proteção adicional
  contra substituição por parcial manual. Contrato/Root finais e regressão de
  schema/GC em execução; não apresentar esses recortes como aceite integral.
- Resumo periódico em188.614s: aproximadamente82%,16–28 horas técnicas mais
  homologação; próximo em194.014s de trabalho acumulado. A estimativa não é
  prontidão de atualização. Ainda faltam publicação assinada, invalidação/frescor
  consumidos no HTTP/UX e comparação independente, séries ativas24–360, clone de
  inscrição no rebuild, consumidores restantes e F5. Automação CSV/PAR não iniciada.
- Rodadas terminais adicionais, sem somar sobreposições: contrato/índices/
  retenção108 aprovados/3 skips/42,35s,
  `.worktrees/test-env/source-watch-final-shared-fanout-protection.xml`; guards
  finais de namespace/owner/backoff e CLI154 aprovados/3 skips/47,25s,
  `.worktrees/test-env/source-watch-final-guards-cli-retention.xml`; Root final
  inicial6 aprovados/351,40s, `.worktrees/test-env/source-watch-root-final.xml`;
  contextos existentes40 aprovados/174,49s,
  `.worktrees/test-env/source-watch-existing-context-regression.xml`.
- Revisão adicional encontrou risco de repetir o mesmo histórico quando o
  predicado de objetos está satisfeito mas o resultado continua indisponível
  (source sem waves). Agora espera alteração relevante; uma alteração posterior
  à captura continua DIRTY e não é perdida. Preserva o último completo. Contrato
  final67 aprovados/1 skip/16,75s,
  `.worktrees/test-env/source-watch-unavailable-contract-final.xml`; Root real
  sem busy loop + parcial manual4 aprovados/4 desmarcados/259,14s,
  `.worktrees/test-env/source-watch-unavailable-no-spin-root.xml`. Skips são
  restrições PG/SQLite do recorte de índice/fixture na variante oposta.
- Cancelar antes de existir job também bloqueia a inscrição pendente. Complemento
  CLI/fanout/cancelamento8 aprovados/58 desmarcados/3,56s,
  `.worktrees/test-env/source-watch-last-cancel-guards.xml`. Reinscrever não
  contorna job já BLOCKED: para ele, após corrigir a causa, também é exigido
  pedido administrativo explícito do driver, respeitando admissão/manutenção.
- Regressão inicial de schema/contrato teve157 aprovados/17 falhas/2 skips/
  2 desmarcados/503,14s (`source-watch-schema79-gc31-first.xml`): asserção de
  singleton já corrigida, fixture antiga sem a tabela de inscrições e índices
  esperados de tail sem as3 novas tabelas. Fixtures e expectativas atualizadas
  mantendo os guards e todos os checksums históricos. Regressão integral nova
  de migrações/GC ainda em andamento (`source-watch-schema79-gc31-full.xml`);
  observada uma falha de allowlist do teste por não incluir o novo metadata.
  Correção isolada1 aprovado/2,50s (`source-watch-gc-allowlist-final.xml`), após
  diagnóstico1 falha/1,83s. A suíte em andamento carregou a fixture anterior;
  não registrar seu resultado como verde integral por esse complemento.
- Próxima unidade deve ligar o ponto a um pai público assinado e ao gate de
  comparação/promoção HTTP, usando a revisão local e pendência do broadcast,
  sem recompor o DTO ou ler todo texto por GET/fragmento. Rota atual ainda
  executa4 contagens de inventário e cálculo final; gráfico ainda lê histórico.
  Remover “Calculando” no modal, exibir frescor e cancelar respostas de seleção
  antiga. Não substituir essa integração por outro checkpoint só de compatibilidade.

### Continuação F4 — pai assinado, HTTP e UX da conclusão de source

- `console_source_completion_publication`: o Root confirma pai assinado junto
  dos ponteiros e da retenção. Estatística, curva e série histórica180 são do
  mesmo ponto selado. Usa `console_read_snapshots` existente, sem nova tabela,
  migração ou backfill. Não lê o corpo anterior para comparar; protocolo/
  namespace/versão futura preservados. Nenhum GET publica ou prepara artefatos.
- Família dedicada `source-completion` fora do serializer genérico. GET promovido
  lê1 corpo limitado e metadados por PK, verifica MAC/ponto/frescor e cerca a
  leitura contra troca de pai/chave/source. Ausência/corrupção é503, sem fallback
  pesado; flag desligada conserva o legado. Registra headers de proveniência.
  **Comparação independente/promoção ainda pendentes**: CLI recusa validar/
  promover, só rollback disponível. Não fornecer SQL de ativação. Flags dos
  testes são locais/isoladas e não constituem gate de produção.
- Partes de texto: token assinado de no máximo15min, source/ponto/referência
  exatos, sessão normal de console e papel VIEWER exigidos; não autentica usuário
  nem é vinculado a uma sessão individual. Expiração também
  é limitada por eventual intenção de retenção já existente; nunca renova após
  seu prazo. Cabeçalho privado pequeno e fragmento canônico8KiB, sem reler o
  documento/curva/insumos originais. Preserva Unicode, NULL/vazio e caudas, com
  falha explícita para token/ponto/política alterados. Nenhum acesso direto por
  artifact_id. A retenção global dos canônicos continua separada e pendente.
- Modal usa consulta datada em vez de “Calculando”, aviso estático no fluxo,
  stale explícito, refresh manual preservando detalhes/versão aberta se falhar,
  cancelamento de relatório/gráfico/partes ao fechar/trocar source/projeto e
  descarte de resposta atrasada mesmo se o servidor ignorar abort. SSE só
  oferece atualização; não dispara outra consulta de relatório nem recarrega
  seletores. Textos são navegáveis em partes, carregadas só por clique.
- Gráfico do relatório promovido usa a série congelada já recebida no pai,
  inclusive quando há medições mas nenhum sample de dispatch. Não consulta o
  endpoint legado nem mistura taxas/configuração posteriores com a estatística
  aberta. Isso **não encerra** a série ativa geral24–360 de toda a ferramenta.
- Regressão histórica anterior terminou240 aprovados/3 falhas/1235,69s,
  `.worktrees/test-env/source-watch-schema79-gc31-full.xml`: allowlist de fixture
  antiga (já corrigida) e duas variantes do teste que simulava tradução v1–v30
  mas não chamava a nova tradução v30→v31. Corrigida somente a fixture;
  complemento3 aprovados/161 desmarcados/11,38s,
  `.worktrees/test-env/source-watch-gc31-validation-tail-final.xml`. Não chamar
  a rodada anterior de verde integral nem somar sobreposições.
- Publicação inicial34 aprovados/16,58s (`source-publication-first.xml`), Root
  inicial4 aprovados/4 desmarcados/328,56s (`source-publication-root-first.xml`),
  ambos anteriores à inclusão do gráfico. Root com gráfico4 aprovados/
  4 desmarcados/316,56s (`source-publication-frozen-series-root-final.xml`).
- HTTP/textos/retenção inicial38 aprovados/2 falhas/26,70s
  (`source-publication-frozen-series-and-http.xml`): fixture SQLite precisava
  StaticPool/check_same_thread=False e o teste usava nome errado da política
  RBAC. Correções isoladas2 aprovados/38 desmarcados/4,78s
  (`source-publication-http-diagnostic.xml`), sem relaxar autorização.
- Navegador inicial interrompido deliberadamente1 aprovado/83,22s
  (`source-publication-browser-first.xml`): teste aguardava a própria Promise
  simulada antes de poder resolvê-la. Corrigido teste com chamada não aguardada;
  Chromium6 aprovados/6,35s (`source-publication-browser-corrected.xml`) e
  complemento com modal/notificações existentes de wave14 aprovados/13,04s
  (`source-publication-final-browser-regression.xml`). Screenshot mobile
  inspecionado: aviso está no fluxo, sem sobrepor controles/conteúdo.
- Contrato+frontend253 aprovados/1 falha/24,29s
  (`source-publication-final-contract-frontend.xml`): expectativa preexistente
  do menu não incluía copyRetry, já presente no HEAD anterior. Atualizada a
  asserção sem alterar/remover ações. Segunda coleta253/1falha/22,66s
  (`source-publication-final-contract-frontend-corrected.xml`) apontou também
  tooltip antigo; atualizado para o texto efetivo anterior, sem mudar produto.
- Comparação de todos os campos/gráfico/textos no Root inicial2 falhas/96,26s
  (`source-publication-native-all-fields-root.xml`): chamada direta do teste
  precisava passar buckets=180 em vez do default FastAPI Query. Corrigida:
  **2 aprovados/157,83s**, `source-publication-native-all-fields-root-corrected.xml`.
  É prova local de contrato; **não substitui** o comparador administrativo paginado
  independente que habilitará a promoção. Artefatos em `.worktrees/test-env/`.
- Próximo: comparador independente/paginado de source e fence local de mudanças,
  integração ao gate real de validação/promoção, clone de intenção/publicação
  no rebuild e ensaios de escala/concorrência. Não aceitar essa etapa parcial
  como F4/F5 completos. Permanecem séries ativas24–360, previsões/custos e
  consumidores restantes, artefatos/exportações grandes e retenção canônica.
  Automação executiva e operação cloud/VM/main continuam não iniciadas.
- Terminal atual do contrato+HTTP+frontend: **254 aprovados/30,17s**,
  `.worktrees/test-env/source-publication-current-contract-frontend.xml`.
  Mantidas todas as ações/tooltips preexistentes e guards de não promoção.
  Nenhuma execução pendente deve ser reiniciada a partir dos nomes históricos
  acima: resultados iniciais/finais já estão terminais. Gate independente,
  escala geral/rebuild e F5 continuam abertos.

### Continuação F4 — fronteira independente de dados originais da source

- `console_source_completion_originals` lê somente tabelas operacionais, sem
  codec/ledger/contadores/serializer do Root como oráculo. Contrato independente
  dos campos originais de objetos, waves, fila, segmentos, batches, medições,
  eventos, metadados de uma source e configurações. Sem criação de tabela,
  migração, captura, job, leitura HTTP ou habilitação automática.
- Cada página percorre no máximo100 PKs originais; fronteira superior por
  busca descendente de1 PK, continuação por ID e EOF pago. Não faz COUNT/MAX,
  OFFSET crescente, JOIN nem filtro de proprietário antes de LIMIT que possa
  transformar a página em varredura/ordenação sem limite de trabalho. Retorna
  proprietário inclusive de registros estrangeiros; lookup de até100 PKs
  preserva explicitamente ausências. A enumeração é global/finita por categoria,
  **não** uma promessa de custo O(tamanho da source). O driver/comparador ainda
  deve pagar e persistir esse custo; não repetir a varredura por heartbeat/GET.
- Strings de decisão não entram na página: só tamanhos em bytes ou NULL. Partes
  originais de até8192 caracteres, com lookahead de1 caractere e sem length(Text)
  para descobrir EOF, preservam Unicode/NULL/vazio/caudas. CASE no SQL não retorna
  texto de batch pertencente a outra source. Nenhuma chave de objeto, provider
  error, endpoint, Secret, manifesto ou relacionamento ORM é selecionado.
- Admissão conservadora de bytes ocorre antes da consulta e é cumulativa na
  unidade. Deadline monotônico e timeout por statement; não amplia o orçamento
  da transação Root envolvente. Guard permite SELECT durante a leitura e sai
  antes de o chamador gravar checkpoint. Funciona em transação PostgreSQL
  realmente read-only, sem defaults implícitos, commit/rollback do chamador.
- **Isso ainda não é o comparador completo, fold durável ou fence de promoção.**
  Uma fronteira de ID não detecta correção, exclusão, reparenting ou inclusão
  tardia com ID menor; há teste explícito dessa insuficiência. Próximo trabalho:
  consumir/persistir as páginas e folds de referência, invalidar mudanças locais
  relevantes (incluindo dependências estrangeiras), confrontar todos os campos
  e textos do pai e só então ligar validate/promote ao gate real. Não fornecer
  SQL de ativação nem considerar a família/F4/F5 concluídas por este módulo.
- Diagnóstico inicial11 aprovados/34 erros de fixture/30,52s,
  `.worktrees/test-env/source-completion-originals-first.xml`: executemany tinha
  dicionários com campos ausentes, não falha do banco ou relaxamento do contrato.
  Fixture corrigida; próxima coleta7 aprovados/1 falha/4,42s
  (`source-completion-originals-fixture-corrected.xml`) tinha asserção de SQL que
  confundia octet_length (bytes) com length (caracteres). Asserção corrigida.
- Contrato de paginação/limites e plano natural:48 aprovados/1 skip/14,01s,
  `.worktrees/test-env/source-completion-originals-bounds-and-plans.xml`. Skip
  corresponde à variante SQLite do EXPLAIN PostgreSQL. Massa local de10000
  objetos: consulta real da página usa Limit→Index Scan no objects_pkey,5 linhas,
  sem Seq Scan/Sort/Aggregate e sem desabilitar o planner natural.
- Regressão final com páginas originais + publicação/HTTP + invalidação:
  **165 aprovados/2 skips/55,50s**,
  `.worktrees/test-env/source-completion-originals-publication-watch-final.xml`.
  Skips: somente os EXPLAIN PostgreSQL na variante SQLite (originais/watch).
  Inclui o restante de orçamento herdado, transação realmente read-only e
  recusa de texto estrangeiro no próprio SQL. Coletas anteriores são
  sobrepostas; não somar contagens. Nenhum processo de teste ficou pendente.
- Não mudou a main nem o hotfix AWS isolado; sem operação em VM/cloud.
  Automação executiva permanece aguardando conclusão/aceite do primeiro plano.

### Continuação F4 — captura original durável e primeiros folds independentes

- Schema80/GC32: três tabelas de referência originalmente vazias, sem backfill,
  job de negócio ou habilitação de leitor. Mantém checksums1–79 e traduz só
  GC31 ativo conhecido; histórico/futuro/posições inválidas preservados. Não
  resolve o conflito futuro com o schema20 do hotfix AWS separado: reconciliar
  histórico antes de qualquer promoção da feature, sem reescrever produção.
- `console_source_completion_reference` continua um pedido explícito no Root
  e no mesmo orçamento/admissão/fairness da família source. CLI de captura,
  cancelamento e status por ID exato; pedido só grava metadados, não lê
  inventário/textos. Cancelamento/pedido respeitam manutenção. Status não avança.
- Páginas originais e cursor/fold são atômicos no savepoint. Registra valores
  independentes de objetos atuais/bytes/verificados/aceitos/transferidos e
  MIN/MAX de restore por wave, incluindo objetos estrangeiros associados.
  Só objetos necessários como dependência da fila são guardados no journal,
  não uma cópia completa do inventário. Mantém ausências por PK, segmentos
  estrangeiros que participam da fila local e a propriedade direta dos eventos.
- Razões completas em partes retomáveis, com checksums vinculados à identidade
  inteira e conferência de índices/corpos. Nenhum fallback ao original vivo se
  o journal estiver corrompido. Limpeza do pedido anterior em páginas tipadas;
  cancelamento durante CLEAR não perde o ponteiro antigo. Futuro/estrangeiro/
  tipo desconhecido preservado, sem DELETE de domínio.
- Pai/revisão local aplicados são rechecados a cada unidade. Versões globais
  não são usadas como exigência de ociosidade. **INPUTS_CAPTURED não é MATCH**:
  falta cerca operacional independente para mudanças relevantes ainda não
  aplicadas (inclusive foreign), folds de janelas/idle/telemetria/curva/série e
  comparação integral com o pai/textos. Não escreve flag, matches/promoted/fence
  e comparação completa continuam false. Gate validate/promote segue fechado;
  não substituir a próxima integração por uma aprovação desta captura parcial.
- Captura inicial22 aprovados/1 falha/39,48s
  (`source-reference-capture-first.xml`), fixture mínima de runtime sem colunas
  exigidas por manutenção; corrigida só a fixture. Captura/migração corrigidas
  30 aprovados/77 desmarcados/74,16s
  (`source-reference-capture-and-upgrade-corrected.xml`).
- Contratos com publicação/watch191 aprovados/2 skips/98,92s
  (`source-reference-capture-contract-final.xml`), anteriores aos guards finais
  de índice/contrato. Hashes/limpeza/migrações selecionadas35 aprovados/
  116 desmarcados/76,72s (`source-reference-capture-hashes-retention-upgrade.xml`).
- Root inicial1 falha/20,97s (`source-reference-capture-root-first.xml`) por
  expectativa de estado/nome de método errados no teste; segunda1 falha/20,07s
  (`source-reference-capture-root-corrected.xml`) porque os executores simulados
  precisavam confirmar HELD antes de resume. Não relaxado nenhum bloqueio real.
  Root com tráfego contínuo e retomada após manutenção/reinício do pool:
  **2 aprovados/145,94s**, `source-reference-capture-root-live-inbox.xml`.
- Root com guards atuais terminou **2 aprovados/136,75s**,
  `source-reference-capture-root-current-guards.xml`. Regressão ampla schema80/
  GC32 terminou **442 aprovados/2 skips/1589,80s** em `eb92bbc`,
  `source-reference-schema80-gc32-full.xml`. Skips: EXPLAIN PostgreSQL nas
  variantes SQLite. Não foi reiniciada por timeout de observação.
  Artefatos em `.worktrees/test-env/`.
- Resumo periódico comunicado nesta etapa: aproximadamente83% do plano,
  estimativa revisada de20–32h técnicas restantes mais homologação. É estimativa
  de trabalho, não prova de gates. Main/VM/cloud/automação executiva intocados;
  fonte de autoridade continua feature/console-persisted-read-models.

### Continuação F4 — geometria independente do journal original

- `console_source_reference_windows` integrado à captura por três fases pagas
  do Root, sem novo DDL/migração, trabalho automático na instalação ou leitor.
  Deriva restore previsto/observado e intervalos de cópia dos originais já
  congelados no journal, com joins e dependências estrangeiras compatíveis.
- União temporal independente do kernel do produtor, por keyset no índice
  cronológico existente; checkpoint constante, até100 candidatos por unidade,
  frações acumuladas e truncadas só no resultado final. Gaps de cópia persistidos
  para a classificação de idle posterior, sem contar setup/pós-conclusão.
- Artefatos/gap/checkpoint/cursor confirmam juntos; falha reverte a unidade.
  Leitura interna só aceita três checkpoints selados com checksum/escopo/índices
  válidos, sem fallback aos originais ou a zero. Captura antiga já em TEXTS/DONE
  sem folds precisa de novo pedido explícito, não upgrade/cálculo por GET.
  Limpeza tipada incorpora artefatos novos; futuro/desconhecido preservado,
  incluindo protocolo interno futuro em envelope/checksum conhecidos.
- Não conclui a família nem aprova reader. Permanecem abertos fence operacional
  (inclusive transações REPEATABLE READ anteriores à inscrição e foreign links),
  classificação independente de idle, batches/curva/série e comparação integral
  do pai/textos. INPUTS_CAPTURED continua não sendo MATCH; flags permanecem OFF.
- Evidências iniciais sobrepostas:7 aprovados/7 desmarcados/18,62s em SQLite
  (`source-reference-independent-windows-first.xml`); captura+janelas em
  SQLite/PostgreSQL46 aprovados/139,09s
  (`source-reference-independent-windows-and-capture.xml`).
- Primeiro ensaio de plano natural:1 falha/1 skip/14 desmarcados/5,77s
  (`source-reference-windows-natural-plan.xml`): teste PostgreSQL competiu com
  outra suíte pelo advisory lock global intencional do Root. Não foi relaxado
  o bloqueio; repetido sequencialmente abaixo. Foi corrigido o import de `text`
  no próprio ensaio antes de ele alcançar EXPLAIN.
- Root SQLite inicial1 aprovado/1 desmarcado/38,84s
  (`source-reference-windows-root-sqlite.xml`), antes de acrescentar comparação
  das janelas ao relatório original. Restore fracionário/múltiplas waves e
  contratos de checkpoint:9 aprovados/1 skip/16 desmarcados/5,73s
  (`source-reference-windows-restore-extra.xml`); skip é a variante PostgreSQL
  sem URL nesse comando.
- Root real/comparação nativa/plano natural: **49 aprovados/1 skip/332,75s**,
  `source-reference-independent-windows-root-plan-final.xml`. Skip: EXPLAIN
  PostgreSQL na variante SQLite. Com10000 intervalos, as duas queries reais
  (inicial e keyset) usam Limit→índice cronológico,5 linhas, sem Seq Scan/Sort/
  Aggregate e sem forçar planner. Root mantém manutenção/flags/domínio sob
  eventos irrelevantes contínuos; os sete totais comparados ao relatório nativo
  coincidem. Ensaio anterior apenas ao guard final de limpeza aninhada.
- Guard final de limpeza/pedido novo em SQLite:3 aprovados/57 desmarcados/
  10,71s, `source-reference-windows-retirement-guard-sqlite.xml`. Coleta final de
  todos os casos de janelas e limpeza selecionada com SQLite/PostgreSQL:
  **31 aprovados/1 skip/28 desmarcados/102,12s**,
  `source-reference-windows-final-retirement-and-contracts.xml`. Skip: EXPLAIN
  PostgreSQL na variante SQLite. Sem handle de testes pendente nesta etapa;
  não somar resultados sobrepostos como se fossem cobertura distinta.
- Nenhuma alteração nesta continuação à main, à VM ou à configuração cloud.
  Hotfixes `18ef5b6` e `baac7a9` foram publicados separadamente na main a pedido
  explícito do operador, sem promover este desenvolvimento; reconciliar a
  migração20 de autenticação antes da futura promoção da feature permanece
  obrigatório. Não iniciar automação CSV/PAR antes do gate F5.

### Continuação F4 — referência independente de idle

- `console_source_reference_idle` integrado após TEXTS em unidades pagas do
  Root, sem DDL/migração, outro worker, endpoint ou mudança de flag. Usa apenas
  journal original e suas dependências, não o classificador do produtor, ORM
  vivo ou serializer como oráculo.
- Filas próprias com disponibilidade + segmentos de qualquer proprietário
  ligados a elas mantêm MAX(started_at) por PK e prefixo cronológico durável.
  Pending por gap é uma busca indexada, não COUNT/JOIN/scan por gap. Independente
  de transferred_at, proprietário da wave ou término da cópia. Disponibilidade
  nula não inventa elegibilidade; falta de batch é despacho, não worker ausente.
- Razões completas em streaming na ordem nativa autoscale/host/reason: cauda
  fixa12, keywords que atravessam partes/campos, espaços corretos entre campos
  não vazios. Bytes UTF-8, offsets, IDs, NULL/vazio e EOF conferidos. Cauda ausente
  ou truncada, inclusive com checksum válido, bloqueia sem fallback vivo.
- Prioridade de causas e fator zero compatíveis; classificação trunca cada gap
  antes da soma, enquanto a geometria trunca só a soma final. Não ajustar causas
  artificialmente para esconder a diferença. Espera inicial separada; sem
  janela de cópia, zeros somente com controle selado válido.
- Checkpoints/totais/cursor no mesmo savepoint; retomada após falha não duplica
  contagem. Leitura interna por uma PK validada, sem zero por ausência.
  Limpeza tipada preserva protocolos internos futuros mesmo com checksum válido.
- Primeira coleta SQLite:8 aprovados/8 desmarcados/20,68s,
  `source-reference-idle-first-sqlite.xml`. Contratos estritos de checkpoints e
  fragmentos:17 aprovados/30 desmarcados/4,28s,
  `source-reference-idle-strict-checkpoints.xml`. Casos ampliados de idle,
  geometria/captura e Root com comparação nativa concluídos:89 aprovados,
  1 skip/543,15s em `source-reference-idle-geometry-root-contracts.xml`.
  Bateria final, incluindo contratos estritos e EXPLAIN natural com20 mil
  registros derivados:107 aprovados,2 skips/551,54s em
  `.worktrees/test-env/source-reference-idle-complete-current.xml`.
  Os dois skips são variantes SQLite dos testes de plano PostgreSQL; as
  variantes PostgreSQL foram executadas. Não somar essas coletas sobrepostas.
- Este avanço não conclui a referência integral nem o plano. Ainda faltam cerca
  operacional (inclusive RR anterior ao interesse e relações estrangeiras),
  batches/curva/série e comparação completa do pai/textos; depois os demais
  consumidores, rebuild/escala e gates F5. Nenhuma aprovação de leitor implícita.
- Main, VM e cloud intocados nesta continuação. Mantida publicação só na feature;
  automação executiva continua aguardando o aceite do primeiro plano.
- Publicação separada autorizada de configurações de waves na main terminou em
  `69dc6a2`, com migração21, sem este desenvolvimento. Antes da promoção futura
  desta feature, reconciliar as revisões de autenticação20 e configurações21,
  preservando checksums de produção. Não tratar a autorização daquela entrega
  independente como autorização de merge desta refatoração.

### Continuação F4 — estatísticas independentes de dispatch

- Novo fold pago `BATCH_STATISTICS` sobre páginas cronológicas do journal
  original, sem consultar domínio vivo ou acumulador/serializer do produtor.
- Amostras positivas de workers/taxa, somas/extremos e médias compatíveis;
  NULL/zero/negativo e outra source não fabricam evidência. Controle de tamanho
  fixo, checksum/escopo/protocolo e EOF; ausência não vira zero.
- Cursor e fold atômicos, retomada depois de falha, limpeza tipada de protocolo
  futuro e probes indexados inclusive para timestamp nulo corrompido.
- Primeira coleta SQLite/contratos puros:23 aprovados,11 desmarcados/13,52s em
  `.worktrees/test-env/source-reference-batches-first.xml`.
- Validação ampliada concluída:69 aprovados,1 skip/353,67s em
  `.worktrees/test-env/source-reference-batches-root-current.xml`. Inclui
  SQLite/PostgreSQL,20 mil registros no EXPLAIN natural dos dois probes,
  rollback/retomada/quarentena, captura/retirada compatível e Root real com
  comparação nativa de amostras, médias/extremos/pico, janelas e idle.
  O skip é somente a variante SQLite do teste de plano PostgreSQL; a variante
  PostgreSQL passou. O handle68369 está terminal, sem processo pendente.
- Não libera leitores nem altera DDL/produção. Curva/série, confronto integral
  e fence operacional continuam pendentes, assim como os demais gates do plano.

### Continuação F4 — curva original independente

- `CURVE_SELECT/TERMINAL/TEXTS` entre estatísticas e idle: páginas cronológicas
  do journal, stride/terminal nativos, até121 referências e controle constante.
- Igualdade usa escalares originais antes de defaults/rounding e compara os
  dois textos integrais em fragmentos retomáveis. ID/wave e reason genérico
  não alteram a regra nativa; NULL/vazio e cauda Unicode não são confundidos.
- Savepoint atômico, provas de EOF/bytes/ordinal/total e preservação de versões
  futuras. Não omitir terminal sem prova textual completa quando necessária.
  Página privada de escalares/IDs não troca texto integral por preview.
- Primeira coleta SQLite:40 aprovados/34,05s, `source-reference-curve-first-sqlite.xml`.
  Coleta complementar:44 aprovados,1 skip,24 desmarcados/30,97s,
  `source-reference-curve-strict-sqlite.xml`; são coletas sobrepostas.
- A rodada ampliada no handle95723 encontrou o PostgreSQL local parado
  (`raijin-copy-retry-postgres`, porta127.0.0.1:55439, banco maintenance_test),
  causando erros de fixture. Somente esse container foi iniciado e a conexão
  local foi confirmada. A rodada terminou em276,61s com91 aprovados,2 skips e
  52 erros de conexão, sem falha de asserção. Ambos os casos Root real, inclusive
  PostgreSQL após a recuperação, passaram com curva/textos comparados ao nativo.
  Repetição somente dos52 casos afetados:52 aprovados/316,62s, handle18061
  terminal. Arquivos `source-reference-curve-root-current.xml` e
  `source-reference-curve-postgres-recovered.xml`, em `.worktrees/test-env`.
  União por `(classname,name)` conferida:143 aprovados distintos,2 skips;
  nenhum erro/falha restante. Os skips são EXPLAIN PostgreSQL nas variantes
  SQLite; as variantes PostgreSQL passaram. Não somar as coletas sobrepostas.
- Os probes reais inicial/keyset/NULL sobre20 mil registros usam Limit e
  índice cronológico, até3 linhas, sem Seq Scan/Sort/Aggregate ou planner forçado.
  Não há processo de testes pendente desta rodada. `py_compile`/diff-check limpos.
- Sem DDL/produção/liberação de leitor. Referência integral e demais gates do
  plano continuam pendentes; automação CSV/PAR não foi iniciada.

### Continuação F4 — série temporal original independente

- Novo motor pago sobre journal original: último segmento próprio positivo
  fechado por fila, rejeição de duração depois da deduplicação, medições
  autoritativas, link congelado e zero sem limite. Não reutiliza kernel do
  produtor ou consulta domínio vivo como oráculo.
- Bounds e bins retomáveis, uma distribuição de overlap por unidade, medições
  cronológicas, streams de eventos por bin/sign com merge limitado e fim antes
  de início. Preserva operações float, bordas fracionárias e soma inteira.
- Namespace por resolução24–360 no journal atual, sem DDL/GC novo; referência
  de conclusão usa180 como o pai atual. Gate genérico/ativo24–360 ainda pendente.
- Validação de protocolo, PK/corpo, cursores, fase, EOF, totais e conservação
  de workers; savepoint atômico e limpeza tipada preservam versões futuras.
  Páginas privadas exigem bins selados, sem ausência convertida em zero.
- Primeira bateria corrigida SQLite:47 aprovados,18 desmarcados/26,81s,
  `source-reference-series-strict-sqlite.xml`. O ensaio anterior tinha quatro
  falhas no harness de injeção, corrigido para acionar o argumento correto.
- Bateria ampliada:102 aprovados,2 skips e1 falha/375,40s em
  `source-reference-series-root-current.xml`. A única falha era massa de workers
  acima do SQL INTEGER original; ajustada a observação e acrescentado contrato
  de soma acumulada acima de2^53 com cada worker dentro do tipo físico.
- Bateria final concluída:111 aprovados,2 skips/360,912s, em
  `.worktrees/test-env/source-reference-series-root-final.xml`. O handle60259
  não existe mais e o XML terminal confirma zero falhas/erros. Os skips são
  somente as variantes SQLite dos EXPLAIN PostgreSQL; ambas as variantes
  PostgreSQL passaram, assim como Root real nos dois bancos. Não somar as
  coletas sobrepostas. Banco exclusivamente local recuperado antes do teste;
  não confundir startup desse container com intervenção em VM.
- Confronto integral pai/textos, fence operacional e demais consumidores/gates
  seguem pendentes. Nenhuma mudança em main/VM/cloud ou início da automação.

### Continuação F4 — metadados completos e confronto da série do pai

- Composição independente dos campos escalares/metadata do relatório nativo a
  partir do journal: gate de conclusão, basis inteiro, limites/estimate
  congelados, datas, closure, overhead, idle, autoscale e telemetria. Sem usar
  serializer/accumulator do produtor ou domínio vivo como resultado esperado.
- `REPORT_METADATA/REPORT_SERIES` pagos depois do idle; candidato assinado
  admitido por bytes antes do corpo e fixado pelo hash do pedido. Metadados
  confrontados integralmente **exceto curva**, que continua explicitamente
  pendente. Série inteira em páginas limitadas, incluindo tail/EOF e bins vazios.
- Resultados/cursores atômicos, retomada e limpeza tipada no journal existente;
  sem novo DDL/GC/rotas. Resultado privado não é MATCH e não libera leitores.
- Primeiro SQLite:16 aprovados/15,73s nos contratos de captura; depois22
  aprovados/28,04s no comparator (`source-reference-report-sqlite-corrected.xml`).
  O ensaio anterior teve5 falhas do fixture, que passava datetime ao codec
  `default=str` da publicação em vez de ISO já serializado como o produtor;
  corrigido o fixture, sem relaxar o confronto. Não somar coletas sobrepostas.
- Root real SQLite/PostgreSQL:2 aprovados/182,28s em
  `.worktrees/test-env/source-reference-parent-root-first.xml`. Compara todos
  os campos ao relatório nativo (incluindo curva original reconstruída no
  teste) e série inteira, mantendo orçamento, manutenção e flags fechadas.
- Regressão ampliada da revisão intermediária (ainda sem curva/textos runtime)
  concluída:331 aprovados,6 skips/1108,61s no handle29578 terminal,
  `.worktrees/test-env/source-reference-report-regression.xml`. Inclui os demais folds e casos
  novos de gate indisponível, assinatura válida com valores incorretos, tail,
  retomada e preservação de protocolo futuro.
- Ainda faltam confronto runtime de curva/textos completos, fence operacional
  independente e os demais itens do plano, incluindo compatibilização do
  histórico de migrações com a main antes de qualquer promoção futura.

### Continuação F4 — confronto runtime da curva e textos canônicos inteiros

- `REPORT_CURVE/TEXT` acrescentados após a série: pontos originais por ordinal,
  igualdade de todos os escalares e vínculo com batch/source/wave do descriptor
  imutável. EOF/membership com ponto extra ou ausente não certifica cobertura.
- Encoder independente resumível de JSON original, até512 caracteres Unicode
  e6144 ASCII por unidade; estado pequeno, sem concatenar strings em runtime.
  Comparação lê até duas partes canônicas, verifica hashes e cadeia até o EOF
  e totais/checksum do descriptor, distinguindo NULL de vazio e toda a cauda.
- Admissão de bytes passa a incluir candidato mais os limites dos journals e
  partes usados pela fase. Sem incremento de schema/GC ou alteração de leitores.
- Resultados das etapas intermediárias são sobrepostos, não somar: encoder
  28 aprovados/0,39s (`source-reference-text-encoding-first.xml`); relatório
  SQLite35 aprovados/34,45s (`source-reference-full-parent-sqlite.xml`);
  primeiros5 casos de texto24,71s (`source-reference-full-text-sqlite.xml`).
- Guards/rollback/fragmento ausente e membership atualizados:8 aprovados/34,52s,
  `source-reference-full-text-current-sqlite.xml`. Root/SQLite com confronto
  textual integrado:1 aprovado,1 desmarcado/34,43s,
  `source-reference-full-parent-root-sqlite.xml`. Guards de reserva/identidade
  foram reforçados depois; validação final ainda necessária.
- Suite SQLite final concluída:70 aprovados/73,05s no handle79749 terminal,
  `.worktrees/test-env/source-reference-full-value-current-sqlite.xml`, com
  zero falhas/erros. Não somar os testes intermediários sobrepostos.
  Depois do terminal de29578, bateria final da revisão corrente de
  relatório/encoder/captura/série/Root concluída nos dois bancos:201 aprovados,
  2 skips/1020,46s, handle40887 terminal, em
  `.worktrees/test-env/source-reference-full-value-root-final.xml`.
  XML conferido: zero falhas/erros; skips somente dos dois EXPLAIN PostgreSQL
  na variante SQLite, ambos executados/aprovados em PostgreSQL. Root real passou
  em SQLite e PostgreSQL com todos os campos, séries e textos comparados ao
  nativo, manutenção/retomada e orçamento preservados. Nenhum teste dessa
  bateria segue em execução. Não somar as coletas intermediárias sobrepostas.
- `matches=False` e `original_fence_complete=False` permanecem explícitos,
  inclusive quando todos os valores coincidem. Fence independente operacional,
  demais consumidores, migrações e gates F0–F5 continuam pendentes; CSV/PAR não
  foi iniciado. Somente desenvolvimento local na branch dedicada.

### Auditoria do fence operacional — ainda sem autorização de MATCH

- Inspeção atual: a captura genérica usa predicados de cohort constantes no
  corpo do trigger (`console_read_scope.capture_predicate`), não uma consulta
  de membership por linha. O inbox tem identidade estável, mas isso não prova
  por si só a invalidação raw das dependências estrangeiras ainda pendentes.
- Candidato de horizonte finito após enrollment exige prova adicional, não
  foi implementado como gate. A documentação PostgreSQL16 confirma o lock
  exclusivo de VXID durante a transação; VXID pode ter `database=NULL`.
  [Contrato pg_locks](https://www.postgresql.org/docs/16/view-pg-locks.html).
  Consulta somente no banco local de testes confirmou VXIDs com databaseNULL
  e `fastpath=true`; filtrar apenas pela coluna database descartaria esses
  VXIDs. A coleta fast-path não é um snapshot global atômico,
  logo qualquer protocolo precisa justificar a cobertura dos antigos ainda
  vivos, não presumir atomicidade de toda a view.
- Prepared transactions precisam de tratamento próprio: a documentação
  registra locks com PIDNULL que sobrevivem ao PREPARE. Desaparecer o VXID
  sozinho não deve ser aceito como prova de término/commit de todos os efeitos.
- Sem decisão fechada sobre esse candidato. Também provar pending raw local,
  commits tardios/IDs baixos, ausências e novas dependências estrangeiras, sem
  depender de inbox global vazio ou impedir progresso com tráfego não relacionado.
  Igualdade integral dos valores continua insuficiente para habilitar leitores.

#### Próximo experimento local de fence (não implementado/aprovado)

- Avaliar epochs raw por source/configuração e uma linha por chave estrangeira
  observável com lista **limitada** de sources interessadas, inclusive chaves
  ausentes. Mutação e enrollment disputariam a mesma PK por UPSERT, sem
  consultar membership opcional e depois presumir que o snapshot estava atual.
  A notificação usaria a lista retornada pelo próprio UPSERT, não outro SELECT.
- Base documentada: READ COMMITTED pode atualizar a versão conflitante ainda
  invisível ao snapshot da instrução; em REPEATABLE READ conflitos de atualização
  podem exigir retry integral. Isso é somente fundamento para ensaio, não prova
  desse protocolo. [Isolamento PostgreSQL16](https://www.postgresql.org/docs/16/transaction-iso.html).
- Verificar primeiro, em schemas isolados, RC e RR anteriores ao enrollment,
  linha ausente/criada depois, conflito com retorno da lista nova, commit/rollback
  e mutação posterior na mesma transação. Um SELECT condicional que retorna
  ausência não pode permitir perder uma inscrição recente em RR.
- Depois provar enrollment de toda a closure do ponto, pending raw anterior,
  descoberta de dependência nova, fonte reatribuída/ausência/ID baixo e settings,
  sem esvaziamento global. Captura da referência precisa nascer depois desse
  preparo; qualquer mudança relevante posterior deve invalidar seu epoch.
- Fanout precisa de admissão explícita: eventual limite deve recusar novas
  inscrições acima da capacidade, nunca truncar notificações existentes. Ainda
  não há valor escolhido nem alteração do comportamento dos writers.
- Medir contenção/WAL/storage da metadata por chave e epochs por source,
  considerar coalescer a rotação no mesmo xid se isso for comprovadamente seguro,
  e comprovar progresso com tráfego não relacionado. Só depois propor/instalar
  um contrato físico novo, reconciliando as migrações privadas com a main.

Ensaio da primitiva concluído, **não do protocolo/fence**:
`tests/test_console_raw_fence_mvcc_probe.py`,4 aprovados/3,65s no PostgreSQL
local, XML `.worktrees/test-env/raw-fence-mvcc-probe.xml` conferido, handle54236
terminal. Os dois casos RC comprovam bloqueio real da instrução começada antes
do commit de enrollment e retorno da lista nova pelo próprio UPSERT, com chave
preexistente ou criada depois. Os dois RR iniciam snapshot antes do enrollment,
inclusive ausência; o UPSERT aborta com40001 em vez de retornar lista vazia.
Usa tabela descartável de schemaUUID validado na fixture, sem triggers ou
alterações nas tabelas operacionais. Ainda faltam protocolo completo, rollback,
fanout/admissão, pending/closure, coalescing e performance. O candidato agora
tem evidência local para o próximo experimento, não autorização de MATCH.

### Continuação F4 — kernel raw isolado, concorrência e custo físico

- Kernel PostgreSQL explícito em `app/console_source_raw_epochs.py`, ainda
  **sem registro em migrações/startup nem ativação por rotas**. O preparo só
  cria metadata vazia numa transação admitida; instalação dos nove contratos
  originais e inscrição de dependências são operações explícitas separadas.
  SQLite recusa antes de DDL, sem oferecer um fence mais fraco como equivalente.
- Inscrições exatas inclusive ausências e grupos `wave-objects/queue-segments`;
  old/new PK, owner e grupo notificam os interessados. Fanout padrão128,
  admissão máxima1024; exceder a capacidade desfaz a página inteira e não
  remove assinantes. Não é autorização para1024 subscribers em produção.
- O primeiro protótipo rotacionava uma linha por source a cada writer. Foi
  substituído: `claim_continuous_transfer_batch` faz flush antes de
  `transfer_continuous` preparar clientes AWS/OCI; o commit só ocorre depois
  dos submits. Um lock exclusivo por source/wave poderia durar uma chamada
  externa e serializar Raijus. Não foi instalado esse protótipo na aplicação.
- Writers agora gravam sinais duráveis por `(source,kind,native_id)` e leem
  o registry com locks SHARE compatíveis entre arquivos diferentes. Ausência
  exige UPSERT incondicional; nunca aceitar ausência de SELECT como prova de
  que não houve enrollment concorrente. Grupos legados precisam de warmup pago
  antes de instalação real; novos pais criam o grupo atomicamente.
- Token transacional coalesce o mesmo sinal sem novo UPDATE físico; sinal
  tem sequência de primeiro enqueue e consumo sempre começa no mais antigo
  sobrevivente. Não há watermark de IDs capaz de perder commit tardio/baixo.
  ACK exige todos os campos do receipt e rotaciona epoch agregado apenas no
  Root, na mesma transação do apply. Por enquanto o kernel só fornece essa
  primitiva; **o apply/ACK real do Root ainda não está integrado neste marco**.
- Snapshot somente SELECT recusa writer operacional, sinais pendentes e
  metadata desconhecida. Funções/triggers são verificados por corpo, tipos,
  flags e colunas; desabilitado/futuro não é reparado silenciosamente. O
  protocolo privado não foi registrado como revisão do schema da aplicação.
- Primeiro ensaio de custo revelou anti-join flattenable que podia varrer
  o histórico pendente por arquivo:2500 inserts/8 subscribers levaram25,27s.
  Corrigido com contagem dos efeitos do INSERT e, só para no-op/incompatível,
  probes PK via LATERAL LIMIT1. Não foi relaxada a proteção de protocolo futuro.
- Bateria final kernel+primitiva: **50 aprovados/46,627s**, zero skips/falhas/
  erros; handle63564 terminal e XML
  `.worktrees/test-env/source-raw-signals-kernel-final.xml` conferido. Inclui
  RC/RR, rollback, futuros preservados, coalescing, fanout, mudança de ownership,
  settings1→2, duas transações paralelas na mesma wave legada/nova, receipt
  obsoleto e commit de sequência menor depois de consumir uma maior.
  Rodadas anteriores sobrepostas não devem ser somadas.
- Custo local2500 inserts: sem subscribers estrangeiros464,7ms/2,22MB WAL;
  com8 subscribers728,7ms/12,98MB WAL; baseline **tabela nua sem CDC**7,7–9,2ms/
  0,446MB. É custo adicional relevante, não throughput de produção nem aceite
  F5. WAL por delta de insert-LSN inclui triggers; WAL do nó EXPLAIN isolado
  não inclui seu corpo. Registry344KB; sinais745KB/7,43MB respectivamente.
  Repetição na mesma transação confirmou zero UPDATE dos sinais e dos epochs
  agregados. Probes vazios globais, página por sequência e entity/fanout usam
  índices naturais,2–3 buffers, sem Sort/SeqScan; LIMIT1 no scope não vazio
  pode parar num SeqScan de um bloco. Sem planner forçado.
- Ainda faltam apply/ACK no Root real, warmup/closure completos e relay dos
  pendentes anteriores ao enrollment, geração/GC/migrações reconciliadas,
  aceitação de custo representativa e consumidores/gates restantes. Nada
  autoriza MATCH, promoção de leitor ou instalação na VM. Main intocada;
  automação CSV/PAR não iniciada.

### Continuação F4 — aplicação dos sinais raw no Root existente

- `console_source_raw_replay` conecta a instalação **explicitamente preparada**
  ao `_consume` existente. Não cria outro consolidador, instala triggers,
  enumera originais ou libera rotas. Sem instalação, há só probe pequeno de
  catálogo em PostgreSQL; em SQLite e contexto candidato nem esse caminho é
  executado. Piloto de cohort finito não pode dar ACK como se cobrisse todos
  os owners estrangeiros: o replay raw exige captura global nesta etapa.
- Reserva limitada para sinais mais antigos por sequência, com índice global
  próprio e sem watermark. Inbox normal preservado; alternância também no
  orçamento de uma entidade. Recipients duplicados contam no orçamento e o
  mesmo native ID só passa uma vez por apply/flush naquela unidade.
- Reutiliza `_payloads/_apply/_flush` e todos os syncs normais: compensação de
  células, ledger, fatos, membership, custos e frames. Só depois dá ACK dos
  receipts realmente consumidos; token mudado depois do fetch não é apagado.
  Espelha wakeups para uma geração em preparação antes do ACK na mesma TX,
  com owner conservadoramente desconhecido, não o subscriber como owner falso.
- Erro depois do ACK desfaz também epoch/ledger/receipt no rollback externo.
  Metadata raw futura/incompatível fica preservada e impede esse ACK; trabalho
  normal do Root ainda pode aplicar sua própria página. Manutenção continua
  bloqueando o Root inteiro na admissão existente.
- Readiness agora inclui catálogo físico limitado: tipos/VARCHAR/nullability/
  identity, tabelas permanentes e todos os PKs/índices esperados, válidos,
  prontos, btree/default opclasses, ordem/colunas/collations sem predicate ou
  expressão. Não aceitar LIMIT global sem o índice, nem carregar Text futuro
  como se ainda estivesse protegido pelo envelope VARCHAR. Não reparar drift.
- Primeira integração:9 aprovados e1 falha de fixture/367,89s em
  `source-raw-root-first.xml`. A falha tentou excluir object1 referenciado por
  queue1; passou a excluir object8 independente, sem remover a FK. Remoção e
  guards ampliados:5 aprovados/181,72s em `source-raw-root-guards.xml`.
  Essas rodadas antecedem o reforço físico final e não são a validação final.
- Compatibilidade sem instalação:40 aprovados,3 skips,3 desmarcados/28,50s,
  `source-raw-root-sqlite-compatibility.xml`; skips PostgreSQL sem URL nessa
  rodada SQLite, não falhas omitidas. Coletas sobrepostas não devem ser somadas.
- Kernel corrente com os contratos físicos/índice de Root:54 aprovados,
  zero skips/falhas/erros,55,755s; handle86422 terminal, XML
  `source-raw-signals-physical-root-index-final.xml` conferido. O probe global
  real dá Limit→Index Scan,3 buffers,0,036–0,043ms sobre2500/22500 sinais,
  sem planner forçado. Inclui drift de índice/tipo/tabela unlogged recusado.
  Com o índice global adicional, os inserts custaram481,9/788,3ms e
  2,45/15,09MB WAL sem/com8 subscribers; sinais884KB/8,56MB. Não extrapolar
  esse ensaio para throughput ou aceite de produção.
  Integração+regressões do produtor concluídas:18 aprovados,14 desmarcados,
  zero skips/falhas/erros,854,125s, handle17693 terminal,
  `source-raw-root-current-final.xml` conferido. Sem reiniciar o processo
  durante esperas. Os14 desmarcados são as variantes SQLite do kernel raw
  deliberadamente PostgreSQL-only, não falhas ignoradas.
- Ajuste posterior de leitura: `unchanged` valida antes do pending e pending
  retorna literal1, não o corpo/ID; nova bateria sem repetir benchmark:
  53 aprovados,2 desmarcados/59,02s, handle24692 terminal,
  `source-raw-signals-guards-final.xml`. Uma rodada anterior parou com48
  aprovados/1 falha de fixture: tentar mudar identity_id para Text violava
  o CHECK nativo. Passou a usar cookie Text futuro com1MB, sem remover o CHECK.
  Baterias sobrepostas, não somar. Guard final de envelope no Root (incluindo
  controle Text futuro de1MB) foi separado após antecipar o readiness ao
  primeiro fetch do controle; o ACK/pipeline validado não foi alterado.
  Resultado:2 aprovados,28 desmarcados/77,71s; handle59410 terminal e XML
  `source-raw-root-envelope-current.xml` conferido. SQL observado confirma
  que o controle incompatível não foi carregado; caminho normal repetido
  também passou. Um caso sobrepõe a bateria de18, portanto não somar como20.
- Referência original real em SQLite+encoder na revisão desta integração:
  29 aprovados/26,92s, zero skips/falhas/erros, handle77387 terminal,
  `source-raw-root-original-reference-sqlite.xml`. Confronto completo dos
  valores/textos continua sem certificar MATCH ou habilitar leitores.
- Ainda **não** é o fence completo da referência: falta inscrição de toda a
  closure, relay dos pendentes anteriores às inscrições (inclusive grupos
  estrangeiros), vínculo ao ponto e autorização de comparação independente.
  Warmup, reconciliação de migrações/GC, custo representativo e demais itens
  do plano permanecem obrigatórios. `matches=False` e leitores fechados;
  nenhuma instalação em VM/main nem automação CSV/PAR.
- Próximo hardening obrigatório antes de instalação real: o fetch raw atual
  não bloqueia receipts, logo um native ID continuamente alterado entre fetch
  e ACK pode permanecer no começo e impedir outros sinais com orçamento1.
  Também um receipt desconhecido no começo recusa a página inteira. Isso é
  uma lacuna de fairness/quarentena, não autorização para esvaziar o inbox
  global ou certificar uma source sem aplicar seu pending. O teste atual de
  orçamento1 cobre tráfego **genérico**, não esse adversário raw contínuo.
  Acrescentar prova determinística de source fria avançando com outra quente
  e metadata de outra source incompatível. Avaliar locks por receipt antes
  do inbox normal (ordem contra deadlock), SKIP LOCKED e defer/quarentena
  pagos, preservando todos os tokens futuros; não reintroduzir lock exclusivo
  por source/grupo. Gates permanecem fechados até a correção/prova.

Resumo periódico (estimativa, não gate): em05/12/2026, aproximadamente85%
implementado/refatorado e18–30 horas técnicas restantes, mais homologação, com
baixa confiança. Comunicado no consumo acumulado próximo de210461 segundos;
próximo resumo em215861 segundos de trabalho acumulado. Ainda não pronto para
atualizar a plataforma.

Resumo periódico seguinte comunicado no consumo próximo de215861 segundos:
aproximadamente85% implementado/refatorado;18–30 horas técnicas restantes,
mais homologação, baixa confiança. Preparo raw retomável já validado/publicado;
closure e relay de mudanças anteriores ao enrollment em implementação. Próximo
resumo em221261 segundos de trabalho acumulado. Ainda não pronto para atualizar.

### Continuação F4 — isolamento de sources e orçamento físico do replay raw

- Reprodução determinística antes da mudança:5 falhas/7,57s em
  `source-raw-scheduler-reproduction.xml`, handle43938 terminal. Um writer
  mantinha o primeiro sinal ocupado; source fria ficava escondida. Receipts
  futuros recusavam toda a página; erro de epoch desfazia ACKs de outras
  sources. Não eram falhas de fixture nem problema da VM.
- Protocolo **privado V2**, ainda sem migração/startup/ativação na aplicação.
  V1 não é renomeado nem corrigido silenciosamente. Sinais ganham estado de
  scheduling READY/HELD e motivo estável; corpos/cookies/protocolos futuros
  permanecem intactos. Pending considera também HELD e versões desconhecidas,
  portanto quarentena/liberação nunca é prova de aplicação ou de MATCH.
- ACK por source, em savepoints separados, após o pipeline normal do Root.
  Um epoch incompatível conserva seu sinal em HELD sem desfazer ACKs saudáveis.
  Wakeups já aplicados são espelhados à geração candidata antes desses ACKs,
  inclusive quando um subscriber tem erro. Rollback externo continua atômico.
- Nova alteração nativa de um HELD conhecido volta ao fim da fila com token
  novo; liberação explícita por receipts exatos também volta ao fim e exige
  epoch compatível. Não apaga pending, não aplica domínio e não reusa receipt
  antigo. Metadata futura ou corpo inválido não são coercidos pela liberação.
- A primeira correção de liveness passou:5 casos/7,28s; ampliada17/23,32s;
  kernel55/58,24s; Root real7/296,00s. Rodadas intermediárias sobrepostas,
  **anteriores** ao reforço de orçamento abaixo, não validação final de V2.
- Revisão física identificou que LIMIT com SKIP LOCKED pode examinar muitos
  registros ocupados. Substituído por diretório canônico de sources, com
  relógio/round-robin escritos **só pelo Root**, e ciclo finito por source.
  Primeiro lê até o limite de candidatos por índice; depois tenta cada lock
  por PK exata. Probes vazios, candidatos ignorados e quarentena são pagos no
  mesmo orçamento, inclusive orçamento1. Não existe scan de prefixo ocupado
  escondido antes do LIMIT nem necessidade de inbox global vazio.
- Cursor durável fica dentro de um teto finito daquele ciclo; chegadas novas
  não estendem o teto. O próximo ciclo relê sequências baixas/commits tardios.
  Esse teto serve somente ao agendamento, nunca como certificado de cobertura.
  Cada diretório é visitado no máximo uma vez por unidade para não duplicar
  receipts do próprio Root. Protocol/tracking/state usam prefixos indexados.
- Writers consultam só a existência da membership do diretório, sem lock ou
  update do relógio/cursor. Sources legadas precisam de `prime_sources` pago
  antes da instalação real; source nova cria sua membership atomicamente.
  Membership permanece durante a linhagem de tracking. Writer RR anterior à
  criação da membership aborta40001 em vez de perder o sinal. Não reintroduzir
  lock exclusivo por source nem lock SHARE duradouro nessa metadata de pacing.
- Cursor malformado bloqueia somente seu diretório e conserva o corpo para
  diagnóstico; source0 permanece global. NUL/surrogate em chave de cursor são
  recusados antes de bind SQL. Metadata de outra source não pode ser tratada
  como autorização para certificar ou esvaziar seus sinais.
- Trabalho apenas de sondagem não força republicação de todos os projetos e
  mantém o backoff ocioso configurado do worker, mesmo contando no orçamento.
  Metadata vazia não deve gerar polling contínuo de250ms ou recálculo global.
- Primeira bateria do diretório:9 aprovados/1 falha de fixture (liberação da
  página não incluía todas as sources após introduzir probes pagos). Ajuste
  dos receipts explícitos; rodada seguinte10 aprovados/1 falha equivalente no
  fixture de rollback. Sem remover constraints nem relaxar liveness.
- Diretório/worker ampliados:41 aprovados/34,87s, handle6025 terminal,
  `source-raw-directory-bounds-current.xml`. Inclui mil sinais bloqueados com
  apenas um candidato/lock tentado antes de alternar source, writer avançando
  enquanto o relógio do seu diretório está bloqueado,20mil sinais futuros/HELD
  e cursores inválidos isolados. Planos naturais, sem planner forçado.
- Guards correntes:97 aprovados,2 desmarcados/87,60s, handle23481 terminal,
  `source-raw-v2-directory-guards.xml`. Inclui os contratos anteriores,
  commits tardios inferiores, teto finito sob chegadas novas, RR antigo e
  pacing do worker. Benchmark não foi repetido nessa rodada sobreposta.
- Compatibilidade SQLite/worker:59 aprovados,3 skips,3 desmarcados/21,99s,
  handle29745 terminal, `source-raw-v2-sqlite-worker.xml`. Skips PostgreSQL
  sem URL nessa rodada SQLite. Não somar as baterias sobrepostas.
- Integração real concluída:20 aprovados,4 falhas,20 desmarcados/1108,768s,
  handle11200 terminal, `source-raw-v2-directory-root-final.xml`. As quatro
  expectativas assumiam serviço no mesmo turno sem contabilizar source0 e
  reserva auxiliar: espelhamento não recebeu o slot; nos três casos de
  quarentena a source fria já avançara, mas a problemática ainda não fora
  servida. Fixture de espelhamento passou de8 para12 e os outros passaram a
  aguardar avanço **e** HELD, conservando as verificações de dados, corpo
  preservado, snapshot e orçamento. Reexecução dos quatro concluída:
  4 aprovados/170,223s, handle76413 terminal,
  `source-raw-v2-root-corrected-turns.xml`; sem reiniciar11200.
- Endurecimento adicional: corpo estruturalmente desconhecido que nem a
  primitiva de hold pode alterar (sequência0, kind vazio, motivo desconhecido)
  bloqueia só o diretório V2 próprio, preservando o receipt inteiro. Não desfaz
  a source saudável da página.3 aprovados/4,67s em
  `source-raw-structural-isolation.xml`, handle51894 terminal. As versões
  futuras continuam sem qualquer reescrita; source0 mantém semântica global.
- Root atual adicional:2 aprovados/85,119s, handle7726 terminal,
  `source-raw-v2-root-structural-idle.xml`, incluindo corpo desconhecido
  preservado sem derrubar source fria e pacing sem force global de projetos.
  União conferida por `(classname,name)` das três baterias de integração:
  26 casos distintos aprovados, zero falhas/skips remanescentes. Não somar
  os quatro casos corrigidos como novos nem as rodadas intermediárias.
- Bateria final isolada de kernel/scheduler/worker:102 aprovados, zero skips/
  falhas/erros,109,083s, handle40798 terminal, XML
  `source-raw-v2-directory-kernel-final.xml` conferido. Todas as suítes desta
  rodada estão terminais. Não somar97+102 nem outros ensaios sobrepostos.
- Medição isolada atual2500 inserts:433,1ms/2,63MB WAL sem subscribers
  estrangeiros;1042,6ms/18,30MB WAL com8. Baseline tabela nua sem CDC:
  6,2–9,2ms/0,446MB. Sinais1,06/11,76MB; registry344KB. O diretório já
  aquecido não recebe UPDATE dos writers; repetições no mesmo xid mantêm
  zero UPDATE físico dos sinais/epochs agregados. O custo adicional é real
  e continua sujeito à carga representativa/F5, não aceite de performance.
  Página Root por source usa Limit→LockRows→Index Scan,6 buffers/0,029–0,030ms;
  pending vazio global usa índice e2 buffers, sem planner forçado.
  Closure/enrollment, relay anterior ao enrollment, warmup instalado/retomável,
  reconciliação de migrações/GC, demais consumidores e aceite F5 permanecem
  pendentes. Nenhum MATCH/leitor habilitado, main/VM alterada ou CSV iniciado.

### Continuação F4 — preparação raw durável e concorrência no orçamento mínimo

- `console_source_raw_preparation` registra pedido privado explícito, com
  protocolo próprio, linhagem de tracking/dono da captura, execution_id,
  fase, tetos/cursores/EOF e retry. Não é outro worker/consolidador e não está
  registrado em migrações/startup. GET/status não inicia nem repara trabalho.
  CLI `prepare-source-raw-tracking --all --confirm` somente registra metadata;
  `source-raw-tracking-status` é leitura. Comandos ainda de laboratório/ambiente
  autorizado; **não ativar captura raw na VM nesta etapa**.
- O Root existente instala o hook de sources antes do teto e aquece diretórios
  legados por PK; depois faz o mesmo com waves/`wave-objects` e
  filas/`queue-segments`. Somente então instala os seis hooks restantes, um
  por unidade. Novos pais/IDs baixos concorrentes são cobertos pelos hooks
  já instalados. Página/registry/cursor confirmam juntos; reinício conserva
  o progresso, sem lista crescente no controle ou COUNT do inventário.
- Instalação cede a writer anterior após10ms por lock. Guarda incompleta,
  desativada ou divergente não é reparada; unidade falha em savepoint e espera
  30s. Após três falhas consecutivas o pedido fica BLOCKED. Pedido explícito
  após correção libera o mesmo checkpoint/execution_id; versões/donos futuros
  são preservados. Envelope JSON limitado, duplicatas/profundidade, fases,
  recibos READY e contadores são validados. Corrupção do contador não pode
  causar overflow e derrubar a consolidação saudável.
- Primeira execução recuperada por XML terminal, sem reinício:7 aprovados/
  17,651s em `source-raw-preparation-first.xml`. Ampliação23 aprovados/48,418s,
  handle25250 terminal, `source-raw-preparation-expanded.xml`. Rodada posterior
  teve24 aprovados/1 falha de fixture: a leitura `rm.state` em contexto
  candidato buscava um slot inexistente antes de testar a barreira. O teste
  passou a obter o contexto ativo antes de entrar no candidato, preservando
  todas as proibições de submissão/serviço. Rodada corrigida29 aprovados/
  57,367s, handle33604 terminal, `source-raw-preparation-current.xml`.
- Esses29 casos incluem restart, rollback após prime de grupos, instalação
  cedendo a transação anterior e cobrindo seu commit, novos pais inferiores,
  retry explícito, preservação de schema futuro, JSON malformado/profundo/
  duplicado, CLI, status em transação READ ONLY e página natural por PK sobre
  10mil sources, sem planner forçado. Não somar as baterias sobrepostas.
- Integração inicial real do Root:2 aprovados,2 skips SQLite/101,799s,
  handle63694 terminal, `source-raw-preparation-real-root.xml`. Inclui rollback
  de gatilho/pedido ao falhar depois do preparo, fila genérica avançando em
  paralelo, replay de sinal sem inbox e suspensão pela manutenção.
- Adversário de orçamento mínimo reproduziu defeito real: financeiro sempre
  pendente ocupava todos os turnos raw de uma entidade; zero avanços em16
  turnos.1 falha/46,478s, handle48794 terminal, XML
  `source-raw-preparation-fairness-red.xml`. Correção divide os turnos ímpares:
  raw/preparo explicitamente instalado recebe `version%8==7`; financeiro
  conserva `version%8==3`, sem criar outro orçamento ou retirar turnos normais.
  SQLite, candidato e instalação sem metadata raw mantêm as reservas antigas.
- Integração corrigida:3 aprovados,47 desmarcados/134,58s, handle63925
  terminal, `source-raw-preparation-real-root-current.xml`. Regressão de
  kernel/preparo/concorrência/worker:134 aprovados,2 desmarcados/150,33s,
  handle71620 terminal, `source-raw-preparation-kernel-regression.xml`.
  Os dois desmarcados são medições WAL: não repetir benchmark misturado com
  outras suítes, nem interpretar duração concorrente como aceite de performance.
- Preparação efetiva é atividade para o pacing do worker, mas não força
  republicação global de projetos. Diretórios vazios continuam usando backoff
  ocioso. Verificação final:6 aprovados,89 desmarcados/264,95s, handle2169
  terminal, `source-raw-preparation-root-financial-final.xml`, incluindo os três
  cenários novos, raw com orçamento1 sob inbox contínua, pacing ocioso e
  financeiro preexistente sem metadata raw. XML terminal conferido, zero
  falhas/erros/skips; não somar reexecuções como casos adicionais.
- Compatibilidade SQLite:68 aprovados,21 skips/35,949s, handle1863 terminal,
  `source-raw-preparation-sqlite-compatibility.xml`. Vinte skips são fixtures
  PostgreSQL sem URL nesta rodada SQLite; um é EXPLAIN PostgreSQL. Os guards
  naturais PostgreSQL do preparo estão incluídos nos134 aprovados acima.
  Todas as suítes desta rodada estão terminais; nada foi reiniciado durante
  uma espera de observação. Sintaxe dos arquivos e `git diff --check` válidos.
- READY/capture_ready prova apenas preparo e guards vivos, nunca closure,
  relay pré-enrollment, fence independente ou MATCH. Esses gates, reconciliação
  de migrações/GC, demais consumidores e aceite F5 permanecem pendentes. Nenhum
  leitor promovido, main/VM alterada ou trabalho CSV iniciado nesta rodada.

### Continuação F4 — relay de alterações anteriores ao enrollment

- Lacuna tratada: inscrição de uma dependência só cobre notificações futuras.
  A alteração anterior do owner estrangeiro pode já ter sido consumida pelo
  Root. Copiar apenas seu receipt sobrevivente deixaria esse caso sem replay.
  `console_source_raw_epochs.enroll_and_replay` agora inscreve e emite dívida
  **incondicional** no input raw do mesmo Root, atomicamente por página. Não
  lê/atualiza o domínio, não faz ACK nem altera estados operacionais/cloud.
- PKs exatas de objetos/waves/filas reaplicados entram automaticamente; grupos
  de membership continuam explícitos. União de dependências limitada a100 e
  replay limitado a100 identidades; source/settings e tipos são validados.
  O Root resolve valor atual/tombstone e só confirma depois do apply/syncs.
  Cookies novos e sequência de cauda impedem ACK antigo de remover nova dívida.
  Settings pertencem à source0 global, não à source que pediu a inscrição.
- Protocolos/tracking/corpos desconhecidos e HELD não são sobrescritos ou
  desbloqueados silenciosamente. O predicado de UPSERT protege inclusive um
  vencedor incompatível após a sondagem de ausência. Controle de linhagem
  fica fixado sob lock SHARE exclusivo da metadata Root/admin; não é lock por
  source operacional. Teste concorrente confirma writer não relacionado livre.
  Dependência ainda em uso cede após10ms; falha da segunda identidade reverte
  primeira dívida e inscrições de toda a página. Gaps de sequência são normais.
- Primeira rodada parou em falha de fixture: `change_page(lock=False)` também
  exige admissão explícita, ausente na asserção. O teste passou a usar o contexto
  admitido, sem relaxar o guard.28 aprovados/31,67s, handle21132 terminal,
  `source-raw-enrollment-relay-current.xml`; ampliação32 aprovados/38,04s,
  handle38891 terminal, `source-raw-enrollment-relay-expanded.xml`.
  Pin de linhagem e writer independente:33 aprovados/38,74s, handle85427
  terminal, `source-raw-enrollment-relay-lineage.xml`. Não somar sobreposições.
- Integração inicial Root PostgreSQL:2 aprovados,52 desmarcados/83,88s,
  handle89129 terminal, `source-raw-enrollment-relay-real-root.xml`. Um objeto
  passa a pertencer a source estrangeira; sua mudança/exclusão seguinte não
  invalida a source ainda não inscrita. Após inscrição+relay o Root compensa
  a contribuição uma única vez, confirma ambas as dívidas e invalida o stamp
  anterior, sem habilitar rotas. Rollback ampliado:2 aprovados,52 desmarcados/
  85,187s, handle65967 terminal, `source-raw-enrollment-relay-root-rollback.xml`.
  Falha injetada após ACK real reverte dados e ambos os pendings; retomada
  aplica/compensa corretamente sem dupla contagem. Regressão integrada final
  de guards, scheduler, MVCC, preparo, relay e worker:167 aprovados,
  2 desmarcados/197,84s, handle64325 terminal,
  `source-raw-enrollment-relay-kernel-final.xml`, XML conferido sem falhas/
  erros/skips. Os dois desmarcados são benchmarks WAL deliberadamente separados
  da carga concorrente. Não somar33+167 nem os Root repetidos. Todas as suítes
  desta rodada terminaram, sem reinício por timeout de observação. Sintaxe e
  `git diff --check` válidos.
- Ainda falta o driver durável de closure integral original, com grupos e
  referências ausentes/estrangeiras, drain e verificação posterior somente
  leitura. Não reutilizar stamp anterior ao replay (que o próprio replay
  invalida), nem tratar esse helper como certificado. Após drain, vincular
  pai/geração coerente e validar cobertura original estável antes do confronto
  independente no mesmo ponto. Migrações/GC, demais consumidores e F5 seguem
  pendentes; nenhuma mudança em main/VM, leitor promovido ou CSV iniciado.

### Continuação F4 — driver da closure original no Root existente

- `console_source_raw_closure` implementa pedido explícito, journal de IDs/
  vínculos e duas passagens originais duráveis. Não usa ledger, packet codec,
  contadores ou dependências do produtor como oráculo. A primeira inscreve e
  emite as dívidas já validadas; depois de drain/apply/ACK captura o stamp raw.
  A segunda confere as dependências originais e as inscrições exatas/grupos,
  sem emitir replay ou ampliar cobertura no intervalo que pretende provar.
- Cobertura inclui waves próprias/grupos, objetos próprios ou de waves
  próprias, filas próprias/grupos, segmentos próprios ou de filas próprias,
  batches/medições/recovery events e filas/objetos/waves estrangeiros por PK.
  Referência ausente mantém inscrição e tombstone. Parents precedem filhos;
  linhas globais não relacionadas também contam na página paga, sem filtro
  de owner anterior ao LIMIT. Novas dependências ou alterações na passagem2
  geram STALE, não certificado de um prefixo nem reparo silencioso.
- Metadados guardam protocolo/tracking, dono da captura, geração Root,
  execution_id, cursores/tetos/EOF e contadores limitados. Estado COVERED/
  closure_complete prova apenas esse grafo/stamp/linhagem: matches,
  readers_enabled e original_fence_complete continuam falsos. Mudança nativa
  posterior torna a prova não corrente; o status não reconta nem reconstrói.
- Admissão explícita por passagem:1 milhão de membros padrão,100 milhões
  máximo; há até duas passagens em disco, incluindo os seeds na passagem1.
  Não é admissão de carga na VM. Exceder bloqueia sem truncar. Pedido apenas
  grava metadata e verifica existência da source por PK; CLI de preparo/
  status/cancelamento aceita só source exata. Nada registra jobs no startup/
  GET, instala novos workers ou ativa migração/rotas automaticamente.
- PKs originais são verificadas por catálogo antes de cada leitura e na
  validade da prova: id único, opclass padrão, btree válida/viva/ready,
  estrutura suportada. Não criar/reparar índices nem deixar LIMIT virar sort
  do histórico. Links/owners são os únicos campos lidos, com envelopes de
  bytes/tempo; bodies de textos, object keys e credenciais não são carregados.
  Loops de metadata também revalidam o prazo compartilhado, não ganham2s novos.
- Trabalho ocupa a cota raw: com orçamento1, closure em version%16==15 e
  replay em version%16==7; financeiro e inbox normal conservam turnos. Com
  orçamento maior, alterna closure/replay. Debt READY ativa próximo turno;
  apenas HELD/unknown mantém pacing ocioso. Diretório bloqueado gera falha
  controlada, não busy loop. Não força republicação global de projetos.
- Falha espera30s e três tentativas bloqueiam; retries vencidos recebem turno
  separado. Cancelamento de metadata continua permitido se guard nativo
  quebrar. Novo pedido após conclusão/bloqueio retira o journal anterior em
  páginas, preservando campos/protocolos futuros e seu ponteiro de retirada.
  Reinício conserva execução/cursores. Manutenção e lock Root cobrem tudo.
- Duas falhas iniciais de fixture, corrigidas sem relaxar contrato: lote SQL
  heterogêneo omitia wave_id=None; a asserção de admissão proibia até a busca
  de source por PK. Primeira bateria corrigida8 aprovados/139,488s,
  handle32634 terminal, `source-raw-closure-graph-current.xml`. Com guards PK:
  8 aprovados/165,824s, handle20729 terminal,
  `source-raw-closure-pk-guards.xml`. Ampliação19 aprovados/201,490s,
  handle96162 terminal, `source-raw-closure-expanded.xml`;25 aprovados/
  245,967s, handle98218 terminal, `source-raw-closure-guards-final.xml`.
  Inclui20mil jobs futuros com planos naturais dos dois índices, sem Sort/
  Seq Scan nem planner forçado, e retry sem starvation. Não somar sobreposições.
- Root real inicial:1 aprovado/96,246s, handle41870 terminal,
  `source-raw-closure-real-root-first.xml`. Root ampliado:2 aprovados,
  56 desmarcados/166,756s, handle8749 terminal,
  `source-raw-closure-real-root-current.xml`. Valida fechamento completo com
  orçamento de2s e a coexistência entre closure, dívida raw, financeiro e
  inbox contínuo com orçamento1; nenhum leitor promovido. Root final repetido
  após endurecer checkpoints:2 aprovados,56 desmarcados/167,87s,
  handle45278 terminal, `source-raw-closure-root-final.xml`, XML sem falhas/
  erros/skips. Compatibilidade SQLite:68 aprovados,16 skips/10,255s,
  handle92054 terminal, `source-raw-closure-sqlite-compatibility.xml`;
  todos os skips são fixtures PostgreSQL sem URL nessa rodada SQLite.
  Regressão final integrada de kernel/scheduler/MVCC/preparo/relay/closure/
  worker:194 aprovados,2 desmarcados/451,25s, handle87945 terminal, XML
  `source-raw-closure-kernel-final.xml` conferido sem falhas/erros/skips.
  Inclui27 casos correntes da closure; os dois desmarcados são benchmarks WAL
  deliberadamente não misturados com carga concorrente. Todas as suítes desta
  rodada terminaram; nenhum processo foi reiniciado por timeout de observação.
  Não somar rodadas anteriores sobrepostas. Sintaxe e git diff --check válidos.
- Próximo gate: vincular esta prova à referência independente e ao pai/geração
  coerente, para completar o fence original sem aceitar comparação apenas
  parcial ou stamp pré-replay. Gate do gráfico genérico/ativo, migrações/GC,
  demais consumidores e aceite F5 continuam pendentes; main/VM intactas e
  nenhuma implementação CSV iniciada.

### Continuação F4 — fence original completo e rollout exato de source

- Receipt da closure fixa source/geração Root/dono/tracking/execução e cookies
  source/global. A referência independente com raw instalado exige esse receipt
  vivo; diagnóstico sem raw pode conferir valores, mas não obtém MATCH nem
  promove. A tupla exata do pai fica vinculada por xmin PostgreSQL, detectando
  UPDATE mesmo com versão/corpo/datas idênticos. A identidade da execução da
  closure também impede reutilizar prova anterior a novo replay.
- O mesmo ponto é conferido antes e depois de cada unidade paga. Mudança após
  leitura original reverte journal/folds/cursor dessa página, conserva os dados
  anteriores e marca STALE. Comparação completa de metadados/série/curva/textos
  com fence vivo é MATCH; divergência, incompletude e prova antiga são estados
  distintos. Status usa artefatos selados e metadata fixa, não reconta domínio.
- Validação e promoção explícitas de source-completion substituem a recusa
  incondicional do checkpoint anterior. Só source exata, com barreira admin,
  lock/prazo curto do Root e comparação integral corrente. Reconfere pai/hash
  limitado e ponto após escrever flag; corrida desfaz a ativação. Validar não
  ativa. Demote permanece independente da prova. Não há promoção automática.
- GET promovido preserva último pai e usa sondagens indexadas source/global
  para sinalizar dívida original antes do apply. Mudança de frescor entre as
  duas cercas recusa resposta inconsistente; nunca chama cálculo/comparação
  original, instala guard ou submete operação cloud. Textos continuam íntegros
  por continuação autenticada. Isso não habilita flags na VM.
- Teste inicial Root real, sem ACK manual nem candidato sintético, terminou
  com1 aprovado/235,910s, XML source-original-fence-real-root-first.xml. Cobriu
  preparo/closure/replay/produção/comparação integral corrente e nenhuma flag
  automática. Integração ampliada com promoção/HTTP somente leitura em validação.
- Duas falhas iniciais de fixtures, sem relaxar contratos: candidato repetia
  chave canônica legítima (agora revisões distintas); cenário HTTP não criava
  cabeçalhos privados de documento/retenção exigidos para autorizar textos.
  Uma execução concorrente de suítes disputou o lock global Root; testes agora
  sequenciais. Nenhuma suíte foi reiniciada apenas por timeout de observação.
- Permanecem pendentes gráfico ativo/genérico, migrações/GC, demais consumidores,
  ensaios/UX e F5. Desenvolvimento permanece na feature, sem VM/cloud ou CSV.
- Bateria original PostgreSQL:11 aprovados,11 desmarcados/445,31s, handle80508
  terminal, source-original-fence-current.xml. Inclui mismatch de metadados,
  série e cauda de texto apesar de assinatura válida, fence estável/obsoleto,
  rollback de página, troca de execução e promoção/demote explícitos.
  Guards de frescor HTTP:6 aprovados,54 desmarcados/6,50s, handle93747 terminal,
  source-original-fence-reader-guards.xml; source/global/unrelated, captura
  parcial/futura e tabela ausente sem abortar transação READ ONLY. Não somar
  reexecuções sobrepostas como cobertura adicional.
- Compatibilidade inicial interrompida para diagnóstico após espera assíncrona
  confirmada em epoll/futex (35 aprovados/35 skips até então, não suíte verde).
  Reexecução fora dessa restrição, com faulthandler_timeout explícito:82
  aprovados/72 skips/70,72s, handle60798 terminal,
  source-original-fence-compatibility-final.xml, sem falhas/erros. São66 skips
  de fixtures PG sem URL e6 testes apenas PG; não tratá-los como aprovação PG.
  Regressão Root/promoção/HTTP ampliada:34 aprovados,57 desmarcados/537,72s,
  handle5615 terminal, source-original-fence-root-rollout-final.xml, XML sem
  falhas/erros/skips. Inclui Root real até MATCH, promoção, GET READ ONLY sem
  domínio/agregações, manutenção/retomada, guards HTTP e duas corridas: mudança
  durante leitura recusa resposta e mudança durante promoção desfaz a flag.
  Dumps automáticos aos90s observaram cenários longos ainda ativos, não falhas
  nem reinícios. Checagem do fluxo cercado com orçamento2s por rodada:
  1 aprovado,3 desmarcados/257,46s, handle56594 terminal,
  source-original-fence-root-two-seconds.xml. Inclui preparo/closure e referência
  no Root real, MATCH, promoção/HTTP READ ONLY e demote. Nenhuma falha/erro/skip;
  todas as suítes desta etapa estão terminais. Não somar esta regressão às seis
  verificações HTTP ou aos testes Root repetidos. Sintaxe e diff --check válidos.

### Continuação F4 — instalação inativa e aposentadoria das provas raw

- Revisão local81/manifesto expand-only instala oito tabelas vazias e dois
  índices de aposentadoria, sem hooks nativos, registros, inscrições, jobs ou
  flags. História/checksums1–80 preservados. Auditoria do dispatcher da limpeza
  e instalador Root percorre todos os nomes da allowlist. Revisão posterior
  comprovou que as referências já eram incluídas pelo metadata do driver;
  duas declarações redundantes foram retiradas, corrigindo a hipótese inicial
  de ausência sem mudar contrato/cobertura de GC32.
- Metadata vazia é OFF, não pedido. Captura explícita é reconhecida por PK;
  recibo de preparo sobrevivente impede usar ausência do controle como opt-out.
  Falha/futuro de formato fica em savepoint, sem abortar leitura READ ONLY.
  Preparo vazio é NOT_PREPARED e orçamento1 não perde reserva financeira.
- GC33 preserva captura canônica/preparo/pendings/inscrições e acrescenta retirada
  de membros/controles de closure da geração antiga antes do estágio final.
  Seek por índice de geração, paginação e validação de proprietário/execução/
  tracking/protocolo; desconhecidos e índices incompatíveis são preservados.
  Página/cursor atômicos, reinício retomável, candidata cancelada não toca prova
  canônica. Só GC32 conhecido e inacabado é traduzido; histórico DONE imutável.
- Primeira validação focada:2 aprovados/1 skip (fixture PG sem URL)/2,23s,
  raw-lifecycle-cleanup-owner.xml. Ampliação inicial:6 aprovados/3 skips/5,65s,
  raw-lifecycle-migration-first.xml. Novos cenários iniciais:12 aprovados/27,25s,
  raw-lifecycle-expanded-first.xml, PG habilitado, sem falhas/erros/skips.
- Regressão ampliada encontrou expectativa de teste fixada em80, corrigida para
  PRODUCTION_SCHEMA_VERSION sem mudar a exigência de história preservada.
  Outra execução paralela colidiu no lock Root entre schemas de teste: a fixture
  pricing_postgres agora isola também a chave advisory por caso, mantendo a
  mesma chave em suas conexões/threads; não muda lock da aplicação. Reexecuções
  finais registradas abaixo; resultados incompletos não são aprovação.
- Resumo periódico solicitado (~1h30, contador221261s): estimativa~86%, mais
  16–28h técnicas e homologação, baixa confiança. Próxima referência226661s.
  Restam cutover/validação de pais de source, reconciliação da numeração com
  main20/21, gráfico ativo/genérico, demais consumidores/ensaios/UX/F5. Não
  promover main nem VM, e não iniciar CSV, por causa deste checkpoint parcial.
- Leitores + pricing após isolamento da fixture:60 aprovados/9 skips/28,92s,
  handle64656 terminal, raw-lifecycle-readonly-readers-isolated.xml. Skips são
  nove cenários exclusivamente PG executados também na variante SQLite; a
  variante PG desses cenários foi executada. Inclui formato futuro de metadata
  em savepoint e pedido sobrevivente com controle ausente, sem abortar READ ONLY.
- Kernel/preparo/relay/scheduler/closure/lifecycle:185 aprovados,2 desmarcados/
  414,83s, handle17551 terminal, raw-lifecycle-kernel-current.xml, sem falhas/
  erros/skips. Dois desmarcados são as medições local_write_cost/WAL. Uma
  seleção inicial foi interrompida após22 aprovados para corrigir o filtro:
  «not wal» também atingia nomes walk e não excluía a medição desejada. Nenhum
  benchmark tinha sido executado; não é reinício por timeout nem suíte verde.
  Índices naturais foram testados com10mil controles e10mil membros de outras
  gerações, sem Sort/Seq Scan nem planner forçado, preservando metadata futura.
  Não somar cenários sobrepostos às validações iniciais.
- Regressão ampla de migrações/GC/cutover:321 aprovados/1637,21s, handle44796
  terminal, raw-lifecycle-migrations-gc-cutover-current.xml, sem falhas/erros/
  skips, SQLite e PostgreSQL habilitados. Integração Root/admissão/leitores/
  pacing do worker:26 aprovados,59 desmarcados/748,21s, handle7284 terminal,
  raw-lifecycle-root-admission-readers.xml, zero falhas/erros/skips. Inclui
  preparo/closure/referência no Root real com orçamento2s até MATCH e HTTP
  READ ONLY, diagnóstico com shell inativo, retenção em manutenção e orçamento1
  para preparo/raw/financeiro/inbox. Durações sob suítes concorrentes não são
  baseline nem aceite de performance. O novo cenário cold financeiro estava
  fora do filtro nominal: execução isolada1 aprovado,59 desmarcados/48,30s,
  handle83258 terminal, raw-lifecycle-inactive-one-entity-financial.xml, zero
  falhas/erros/skips;16 rodadas com inbox contínua preservam as reservas3/7
  sem pedido/preparo implícito. Todas as suítes finais estão terminais.
  Sintaxe, manifesto e git diff --check válidos. Nenhuma VM/cloud/main ou
  configuração de produção alterada; meta geral e gate F5 permanecem abertos.

### Continuação F4 — preservação dos vínculos reversos para reconstrução histórica

- Auditoria encontrou dependência real: vínculos LIVE consumidos sem alteração
  não eram necessariamente materializados no contexto selado. Marcadores novos
  v2 preservam esses insumos na transação da página paga, sem sobrescrever COW.
  Relatórios legados v1 mantêm seu contrato; nunca recebem prova densa fictícia.
- Fase LINK_CERTIFICATE paga uma página de PK por unidade, conservando cursor/
  fronteira/contagem/hash e orçamento compartilhado. Documento final vincula o
  fingerprint selado. Leitura fechada exige produtor DONE e cobertura concluída
  das filas exatas; não recorre a LIVE nem cria zeros para pais não cobertos.
  Verificação fixa por PK dos próprios insumos impede ampliar o escopo apenas
  inserindo uma flag de conclusão derivada para fila externa/ausente.
- Migração82 instala apenas metadata vazia, sem captura/jobs/flags. GC34 e
  retenção v3 acrescentam o manifesto às allowlists com tradução explícita dos
  cursores conhecidos; cauda raw não vazia conserva significado. Corrigida a
  retenção dos dados reversos com root NULL, distinta do marcador com root.
- Ainda não conclui validação/cutover dos pais de source entre gerações. Falta
  reconstrução do ponto selado e comparação integral, além dos consumidores/
  escala/UX/F5 e da reconciliação da história de migrações com main20/21.
  Nenhuma alteração na main, VM ou cloud; automação CSV permanece fora da etapa.
- Evidência local terminal (XMLs preservados em .worktrees/test-env, sem somar
  cenários sobrepostos):145 aprovados/4 skips/249,60s em
  prm-link-manifest-postgres-and-sqlite.xml — vínculos, documentos e retenção,
  SQLite/PG. Quatro skips são casos apenas PG na variante SQLite. Primeira
  ampliação dos cenários:22 aprovados/71,68s em prm-link-manifest-final-snapshots.xml
  e10 adicionais, não sobrepostos/32,22s em
  prm-link-manifest-strict-signatures-and-retention.xml, zero falhas/erros/skips;
  falha após escrita/deadline, reconexão, READ ONLY sem LIVE/ledger, fronteira/
  hash adulterados e preservação de protocolos futuros.
- Upgrade real SQLite/PG com cursores antigos não vazios:4 aprovados/15,56s,
  prm-link-manifest-upgrade-real-cursors-final.xml, sem falhas/erros/skips.
  Migrações/GC/cutover em SQLite:169 aprovados/13 skips/194,78s,
  prm-link-manifest-migrations-gc-sqlite-final.xml;13 fixtures só PG sem URL
  nessa rodada não contam como aprovação PG. Adaptações de fase e da cadeia
  explícita de upgrades:4 aprovados/14,87s, SQLite/PG,
  prm-link-manifest-phase-and-upgrade-regression.xml.
- Tentativas iniciais não são suítes verdes: o teste da curva ainda injetava
  falha na transição antiga direto ao documento; passou a injetá-la na mesma
  transição atômica de fim da curva, agora LINK_CERTIFICATE, sem remover as
  verificações de rollback. A cadeia manual do teste GC precisava incluir a
  tradução33→34. A execução SQLite restrita dos consumidores foi interrompida
  somente após diagnóstico de espera indefinida epoll/futex em dois threads
  por mais de2min (PID82220, strace anexado/desanexado);114 aprovados/11 skips
  e1 falha de expectativa antiga,500,85s, não suíte completa. Reexecução fora
  dessa restrição com faulthandler_timeout=60 e teste corrigido, sem reinício
  apenas por timeout.
- Regressões finais terminais:32 aprovados/107,23s, sem falhas/erros/skips,
  prm-link-manifest-final-closed-inputs.xml (handle96464), SQLite e PG, inclui
  flag derivada indevida para fila externa sem ampliar cobertura. Root real,
  migração e rediscovery:17 aprovados/1 skip/918,44s (handle32553),
  prm-link-manifest-real-root-and-migration.xml. Skip é fence original apenas
  PG na variante SQLite; PG percorreu captura/closure/referência com orçamento
  2s até MATCH, promoção explícita, GET READ ONLY e demote. Também compara
  campos nativos/textos/séries e conserva último completo com parcial separado.
- Reexecução dos produtores/consumidores fora da restrição assíncrona:
  120 aprovados/11 skips/325,47s,125 desmarcados, handle73151 terminal,
  prm-link-manifest-producer-consumers-sqlite-final.xml, zero falhas/erros.
  Skips dessa rodada sem URL são cenários/fixtures PG, não validação PG.
  Todos os XMLs finais foram conferidos e preservados localmente. Durações
  com testes concorrentes são evidência funcional, não baseline de produção.
  Sintaxe/manifesto/diff válidos. Nenhuma suíte ficou ativa; plano e F5 seguem
  abertos, sem promoção da feature nem operações de VM/cloud.

### Continuação F4 — núcleo de replay histórico no namespace candidato

- Novo produtor privado copia somente insumos selados (temporais/contextos/
  vínculos), em seek de PK e unidades Root atômicas com cursor. Não copia os
  totais/curvas/séries/documentos antigos. Envelope de texto no SQL e lote de
  até2MiB, preservando o prazo compartilhado; campos desconhecidos não viram zero.
- Exige documento original íntegro e manifesto reverso denso, recalcula esse
  manifesto na candidata e refaz os folds existentes desde zero. Contexto selado
  só ganha esse caminho com recibo de replay exato; não usa ledger nem índice
  atual de membros. Compara folds completos, DTO e série, não só campos visíveis.
- Mantém amostragem original e cria versão de endereço na candidata; escalar
  histórico de eventos de recuperação é explicitamente vinculado ao original.
  Alterar source atual para DISCOVERING e retirar segmentos LIVE não altera o
  ponto reconstruído. Insumo congelado modificado gera MISMATCH, não total copiado.
- Pin preserva o original durante o replay; índice parcial busca existência
  entre tentativas liberadas. Retenção espera30s sem gastar falhas e retoma sem
  intervenção após liberação. Protocolos futuros continuam protegidos. Migração83
  e GC35 são expand-only/inativos, sem jobs ou flags; história anterior preservada.
- NÃO encerra o gate de geração: ainda integrar scheduler/pareamento, cercar
  pai público/política atuais, invalidar pares obsoletos com limpeza por ponto e
  publicar o pai candidato mantendo último completo/parcial separados. O núcleo
  só libera pin no cancelamento; coleta de namespace não substitui essa futura
  limpeza fina. Não iniciar CSV nem promover main/VM por este checkpoint.
- Núcleo/migração final com2s por unidade e lotes de1:15 aprovados/1 skip/
  95,38s, handle85752 terminal, prm-source-replay-two-second-final.xml. SQLite
  e PG; skip é plano natural PG na variante SQLite. MATCH após rediscovery e
  retirada LIVE, MISMATCH por insumo alterado, rollback após escrita/deadline,
  retomada por reconexão, protocolo futuro preservado, pin/backoff/liberação.
  Busca usa naturalmente índice parcial entre10mil tentativas liberadas.
- Contextos/retenção/replay e lifecycle:103 aprovados/2 skips/174,07s,
  handle32707 terminal, prm-source-replay-core-current.xml, SQLite/PG. Skips
  são planos exclusivamente PG na variante SQLite. Regressores de migração,
  GC e cutover SQLite:167 aprovados/2 skips/181,60s,139 desmarcados,
  handle25840 terminal, prm-source-replay-migrations-gc-sqlite.xml. Os skips
  dependem de PG/URL nessa execução, não são aprovação PG. Sem somar casos
  sobrepostos às execuções iniciais (63 aprovados/2 skips na primeira PG).
- Primeira execução encontrou close() repetido sobre contexto já selado:
  replay agora conserva esse selo, enquanto a captura comum continua fechando
  normalmente. Outra regressão detectou mudança da mensagem esperada para
  leitura selada sem autorização; foi preservado o contrato «em captura» e
  ausência de replay retorna falso, não outro tipo de erro. Nenhuma exigência
  de isolamento ou rollback foi retirada. XMLs locais preservados em
  .worktrees/test-env. Compatibilidade final dos vínculos/documentos e Root
  comum:89 aprovados/1 skip/513,37s, handle84752 terminal,
  prm-source-replay-producer-readers-root-current.xml, SQLite/PG, zero falhas/
  erros. Inclui requisição privada existente, preservação de último completo
  durante rediscovery, parcial separado e retorno a CURRENT. Skip é plano
  natural exclusivamente PG na variante SQLite. Todos os handles desta etapa
  estão terminais; sintaxe/diff/manifesto válidos. Durações concorrentes não
  são aceite de performance. Main/VM/cloud e flags de produção não alteradas.

### Continuação F4 — preservar também a publicação pública e empacotar por tipo

- Auditoria para o gate de geração encontrou lacuna real: o ponteiro e os
  documentos privados do último completo eram preservados, mas um pedido manual
  parcial ainda podia substituir seu pai público assinado. publish() agora
  conserva esse pai quando há último completo, inclusive se um chamador informar
  o mesmo UUID. O primeiro resultado indisponível continua publicável quando
  nunca houve completo, sem inventar totais ou sucesso. Teste Root passou a
  conferir o snapshot público antes/depois, não apenas documentos privados.
- O replay aplicava o pior caso de800mil caracteres da configuração da source
  também aos pacotes pequenos de objetos: reduzia todo lote de contextos a2
  linhas. Agora faz seek por tipo e usa seu envelope específico, mantendo2MiB
  e limite de entidades. Objetos usam o lote solicitado; perfis grandes seguem
  restritos. Cursor PK mantém o significado antigo, sem schema novo/reinterpretação.
- Resumo periódico de1h30 (referência226661s): estimativa heurística~87% de
  implementação, mais16–28h técnicas e homologação, baixa confiança. Próxima
  referência232061s. Ainda não pronto: pareamento/agendamento/cutover de source,
  consumidores restantes, reconciliação da história de schema com main20/21,
  escala/UX/F5. Não iniciar CSV nem atualizar VM/main neste checkpoint.
- Validação terminal:17 aprovados/1 skip/105,68s,
  prm-source-history-preservation-packing.xml (handle59009), SQLite/PG,
  incluindo lote de100 objetos e envelopes; skip é plano PG na variante SQLite.
  Leitores/publicação:63 aprovados/9 skips/34,01s,
  prm-source-publication-parent-guards-final.xml (handle31045), SQLite/PG.
  Nove skips são casos apenas PG na variante SQLite. Root real com verificação
  do pai público:2 aprovados/174,68s, zero skips,
  prm-source-public-parent-preserved-root.xml (handle49400), SQLite/PG.
  Sem falhas/erros nos três grupos; XMLs finais locais preservados, sintaxe/
  diff válidos, nenhum handle ativo. Não somar repetição das guardas isoladas
  às suítes finais nem considerar duração concorrente como baseline de VM.
- Próxima ação obrigatória: coordenador de pares source por execução, com
  invalidade escopada a snapshot/política/assinatura; sem reler payload inteiro
  a cada página. Copiar dependências e política preservando CURRENT/WAITING/
  DISABLED/BLOCKED e a distinção entre revisão desejada e último completo;
  esperar/reiniciar com segurança um produtor que esteja BUILDING. Candidata
  não deve rodar produtor independente e sobrescrever o ponto em comparação.
  Pares obsoletos exigem cancelamento/limpeza por ponto paginados antes do novo
  replay, não abortar toda a geração a cada mudança de uma source. Sem pai
  válido e promovido, manter indisponibilidade/erro, nunca um MATCH de zero.

### Continuação F4 — coordenador de sources integrado ao rebuild

- Integração automática por source/execução, com semeadura das inscrições sem
  pai, alternância paga no scheduler e continuação por PK. Candidata não roda
  produtor comum independente. Recalcula ponto histórico de insumos congelados,
  copia dependências (inclusive ausências) e conserva CURRENT/WAITING/DISABLED/
  BLOCKED, último completo, atraso da revisão capturada, falhas e prazo de retry.
- Comparação final exige assinatura válida, hash do conteúdo e amostragem iguais
  ao pai original e política rebased coerente. Publicar/MATCH/liberar pin na mesma
  transação; expirar após escrita desfaz tudo. Snapshot/política alterados resetam
  somente a source; limpeza paginada por ponto antes de novo replay, sem abortar
  o rebuild inteiro. Falta de pai completo é ERROR, nunca MATCH de ausência.
- Schema84/GC36 acrescentam controles derivados e reseed limitado à execução
  ativa conhecida. Históricos, protocolos futuros e cursores antigos preservados;
  não cria jobs de source/flags nem hooks em inventário. Reparo de tracking ou
  troca de assinatura exige rodada finita de invalidação; trigger desabilitado
  não é reativado silenciosamente. Fence de cutover é READ ONLY.
- Regressão Root descobriu scope real queue-project não aceito pelo comparador:
  passou a comparar suas células derivadas, sem ignorar a prova nem ler inventário.
  Outra encontrou fence exigindo orçamento de escrita numa promoção somente
  leitura; separada a admissão do produtor, mantendo a recusa de escrita indevida.
- Não encerra F4/F5: séries ativas gerais, grandes exportações, consumidores
  restantes, escala/UX, reconciliação da história de schema com main20/21 e aceite
  operacional continuam pendentes. Nenhuma promoção de leitor, main, VM ou cloud.
  CSV permanece aguardando o gate do primeiro plano.
- Evidência final do coordenador/migração:32 aprovados/315,78s, zero skips/
  falhas/erros, SQLite/PG, prm-source-generation-latest.xml (handle47540
  terminal). Inclui lotes de1/2s, retomada, quatro estados e dependências
  ausentes, mesma versão regravada, limpeza por ponto, assinatura/tracking,
  conteúdo divergente mesmo assinado, rollback após MATCH e política futura.
  Corrigida também data de retry serializada e preservado atraso capturado.
- Root real reconstrução+cutover:2 aprovados/258,09s, zero skips/falhas,
  SQLite/PG, prm-source-generation-root-final.xml (handle36801 terminal).
  Último completo público preservado com source em rediscovery e WAITING.
  Regressões de migração/GC/comparação/cutover:188 aprovados/3 skips/
  260,85s,155 desmarcados, prm-source-generation-regressions-final.xml,
  handle36432 terminal, SQLite. Skips requerem PG nessa rodada, não provam PG.
  Não somar rodadas preliminares sobrepostas; XMLs preservados localmente.
  Durações concorrentes são validação funcional, não baseline operacional.
- Auditoria final isolou a recusa de par com protocolo futuro: ERROR somente
  na comparação daquela source, sem reescrever seus metadados nem interromper
  todas as famílias Root. Guarda e tracking:4 aprovados/26,60s,26 desmarcados,
  SQLite/PG, prm-source-generation-future-pair-final.xml (handle36166 terminal).
  Repetição dos casos de tracking incluída nesse grupo, não somar como casos novos.
- Leitores/publicação/driver e inscrição Root:73 aprovados/9 skips/632,29s,
  SQLite/PG, prm-source-generation-publication-watch-final.xml,
  handle28659 terminal, sem falhas/erros. Skips são variantes exclusivamente
  PG executadas como SQLite. XML final preservado; todos os handles da etapa
  terminais. Sintaxe/manifesto/diff válidos; somente branch da feature.

### Continuação F4 — insumos restritos para a série de sources ativas

- Confirmado pelo código: `/api/sources/{id}/throughput-samples` ainda percorre
  segmentos/medidas na requisição; o kernel persistido existente dependia de
  contexto completo, incluindo objetos. Criada captura específica de dois
  históricos para não repetir o inventário a cada atualização do gráfico.
- Root preserva primeiras imagens antes da troca de ledger/pertencimento;
  fronteiras e cursores de PK, páginas limitadas em entidades/2MiB e transações
  atômicas. Protege moves/deletes/correções/IDs tardios. Pacote anterior inválido
  aborta apenas a captura; protocolo futuro e pontos selados são preservados.
- Mesmo kernel aceita `input_kind` explícito: completion antigo continua o
  default; throughput não finge cobertura de objetos/waves nem conclusão.
  Conserva resoluções24–360, medidas autoritativas, reconstrução e limite zero.
  Schema85/GC37 é expand-only/inativo: não cria pedidos, flags ou hooks nativos.
- Próximos passos obrigatórios: driver/agendamento coalescido pago; suportar
  todas as resoluções do contrato sem voltar a percorrer histórico no GET;
  publicação/frescor/retenção/prova independente e troca HTTP/UX; integrar
  rebuild/rollback antes de promoção. Não alegar endpoint migrado por existir
  somente o núcleo/captura; não promover esta etapa isolada à main/VM.
- Permanecem consumidores restantes, grandes exportações, reconciliação da
  história privada com main20/21, escala/UX e aceite F5. CSV aguarda esse gate.
- Final local da captura/kernel e hook Root:26 aprovados/105,49s,
  prm-series-inputs-two-second-final.xml (handle76177 terminal), SQLite/PG,
  zero falhas/skips/erros; unidades de2s/lotes de1, reconexão, paridade nativa
  24/180/360, source ativa, COW, selos, zero/vazio e deadlines após escrita.
  Plano natural PG da consulta emitida entre10mil registros estrangeiros:
  1 aprovado/1 skip/4,68s,24 desmarcados, prm-series-inputs-natural-plan.xml,
  handle26309 terminal; índice de owner sem Seq Scan/Sort, sem forçar planner.
  Skip é exclusivamente PG na variante SQLite.
- Compatibilidade do kernel:77 aprovados/1 skip/214,88s,
  prm-series-inputs-and-kernel.xml (handle13739 terminal), SQLite/PG;
  skip é planner PG na variante SQLite. Migração85 e upgrades83/84:
  8 aprovados/54,09s, prm-series-inputs-migration.xml, handle59775 terminal,
  SQLite/PG, nenhum skip/falha. Não somar casos preliminares sobrepostos.
- Regressões migração/GC/cutover SQLite:167 aprovados/2 skips/216,79s,
  139 desmarcados, prm-series-inputs-regressions.xml, handle77063 terminal;
  skips exigem PG nessa rodada. Root básico:49 aprovados/55,75s,
  prm-series-inputs-root-regressions.xml, handle11306 terminal, SQLite sem
  skips. Root rebuild/cutover:2 aprovados/265,55s, SQLite/PG, sem skips,
  prm-series-inputs-source-rebuild-compat.xml, handle93099 terminal.
- XMLs finais locais preservados; todos os handles terminais. Corrigida uma
  asserção SQL ampla demais que recusava o próprio ledger derivado: agora
  confere tipos efetivamente lidos e proíbe tabelas originais, sem enfraquecer
  concorrência/rollback. Durações concorrentes não são baseline operacional;
  sintaxe/diff/manifesto válidos. Não alegar endpoint público concluído.

### Continuação F4 — produtor privado de toda a matriz de throughput

- Inscrição exata/CLI e continuação Root: todas as resoluções24–360, metadados
  sem trabalho por GET e coalescimento de revisão desejada enquanto termina o
  ponto congelado. Dados canônicos compartilhados; bins reutilizados somente
  quando matematicamente iguais, sem aproximação. Eventos temporários por
  resolução são podados em páginas para não acumular337 cópias da varredura.
- Root usa vários passos pagos na mesma cota, cada página com savepoint/prazo.
  Reserva módulo3 evita alias com slots potência-de-dois das famílias antigas;
  conclusão/throughput têm alternância independente e contadores separados.
  Captura ocupada aguarda, falhas consecutivas bloqueiam só a inscrição e pais
  anteriores permanecem disponíveis. Retenção por ponto protege todos os
  ponteiros e libera cabeçalho/intent atomicamente ao terminar a limpeza.
- Schema86/GC38 é inativo/expand-only e mantém história/protocolos/cursor.
  Não autoriza main/VM nem ativa leitores. Ponte de geração ainda pendente:
  gate READ ONLY SOURCE_SERIES_GENERATION_PENDING impede perder inscrições/
  pais em promoção, em vez de ignorar a prova. Rebuild sem inscrição continua
  válido. Essa recusa temporária não substitui a implementação da ponte.
- Próximos passos obrigatórios: frescor e envelope público assinado, prova
  independente no mesmo ponto, ponte de geração transportando política e
  reconstituindo a matriz de insumos, recuperação administrativa de controles
  de broadcast/retenção bloqueados, HTTP/UX e escala representativa. Endpoint
  legado ainda não foi migrado. Demais consumidores/artefatos grandes/schema
  history/main20/21/F5 permanecem abertos; CSV só depois do aceite.
- Resumo periódico de1h30, referência232066s: estimativa heurística~88%
  implementado, sem medição objetiva de percentual; previsão restante16–28h
  técnicas, baixa confiança, mais homologação. Próxima referência237466s.
  Avanço no pareamento dos resumos e produtor de throughput não equivale à
  integração pública nem aos gates de geração/escala/UX/F5. Não pronto para
  atualizar; main/VM/cloud e automação CSV permanecem fora desta etapa.
- Evidência final do produtor/Root/CLI/migração:50 aprovados/387,61s,
  SQLite/PG, nenhum skip/falha/erro, prm-series-driver-current-final.xml,
  handle97285 terminal. Inclui todas as resoluções24–360, rebinning com insumos
  compartilhados após poda temporária, Root até CURRENT, novo ponto automático,
  coalescimento, fila/concorrência/pausa/limites/retenção por ponto e isolamento.
- Casos adicionais sem sobrepor a suíte final: status/diagnóstico READ ONLY e
  CLI3 aprovados/7,07s,46 desmarcados, prm-series-driver-metadata-readers.xml,
  handle71988 terminal; protocolo futuro de pai2 aprovados/5,58s,
  28 desmarcados, prm-series-driver-future-parent.xml, handle95637 terminal.
  Ambos SQLite/PG; nenhuma consulta a corpos históricos por status.
- Compatibilidade de kernel/captura:88 aprovados/2 skips/233,49s,
  SQLite/PG, prm-series-shared-inputs-compat.xml, handle44355 terminal;
  skips são planner PG na variante SQLite. Regressões Root/migração/GC/
  validação/cutover SQLite:237 aprovados/3 skips/309,21s,155 desmarcados,
  prm-series-driver-core-latest.xml, handle16855 terminal; skips precisam de
  PG nessa rodada. Rebuild padrão de conclusão sem inscrição de throughput:
  2 aprovados/290,77s, SQLite/PG sem skips, prm-series-driver-default-cutover-compat.xml,
  handle55352 terminal; não confundir com a ponte de throughput ainda pendente.
- A primeira quota múltipla expôs deadline entre páginas; saída agora mantém
  progresso anterior e reverte a página expirada sem ampliar orçamento. Teste
  de pausa passa a reservar lote1 para pausar captura aberta, não desfazer selo
  que já terminou com cota maior. Nenhuma guarda de prazo/selo foi retirada.
  XMLs finais preservados localmente; handles terminais e sintaxe/diff/manifesto
  válidos. Durações concorrentes não são baseline; não somar grupos repetidos.

### Continuação F4 — certificado denso e replay dos insumos de throughput

- Recuperado o resultado terminal anterior do replay:12 aprovados/29,74s,
  SQLite/PG, prm-series-replay-first.xml, sem processo ainda ativo. Continuação
  restrita à feature; conferência remota confirmou main69dc6a2 e que a evolução
  de configurações de ondas já estava publicada separadamente.
- A igualdade do gráfico não detecta perda de insumos ignorados numericamente.
  Certificação paga agora cobre todas as imagens congeladas, inclusive ausências
  e owners estrangeiros, mais source/horário/fronteiras/limite. `CERTIFYING`
  libera a cabeça após enumerar, permitindo outra captura sem alterar o ponto.
  Certificado e cabeçalho selam atomicamente com orçamento/página/bytes limitado.
- Replay privado copia somente insumos e recompõe o certificado na candidata;
  proíbe kernel antes de MATCH, preserva horário e rebasa identidade/revisão.
  Perda ou mudança de medida que não altera gráfico bloqueia o ponto. Pins
  indexados protegem o original da retenção, inclusive protocolo futuro;
  liberação também tem savepoint e verificação de deadline após escrita.
- Schema87/GC39 preserva selos legados sem alegar nova prova, inclui limpeza de
  certificado/replay e traduz só os contratos conhecidos/cursores compatíveis.
  Migração não cria inscrições/flags/triggers nativos nem lê inventário.
  História1–86 e cursores compostos mantidos; controles futuros não reinterpretados.
- Certificado denso não é comparação nativa independente nem a ponte completa.
  Ainda obrigatório: transportar política/referências de múltiplos pontos por
  source, reconstruir/publicar toda a matriz com invalidação e rollback e só
  então substituir SOURCE_SERIES_GENERATION_PENDING. Não alegar endpoint público
  migrado. Assinatura/frescor/HTTP/UX, recuperação administrativa, consumidores
  restantes, artefatos grandes, main20/21, escala e F5 continuam abertos.
- Certificação/replay adversariais finais:35 aprovados/1 skip/58,68s,
  SQLite/PG, prm-series-seals-replay-coverage-final.xml, handle42502 terminal.
  Skip é plano natural PG na variante SQLite; a variante PG aprovou busca
  indexada entre10mil recibos liberados, sem Seq Scan/Sort nem planner forçado.
  Inclui edição/perda de insumo sem mudança do gráfico, todos os before-images,
  reconstrução numérica sem ledger/nativos, reconexão, rollback da página/cursor/
  selo/liberação e preservação de protocolo futuro. Não somar grupos preliminares.
- Migração87 legada:2 aprovados/17,61s, SQLite/PG sem skips/falhas,
  prm-series-seal-migration-final.xml, handle81359 terminal. Primeiro ensaio
  falhou na montagem do fixture (campos inexistentes last_served/failures no
  intent de retenção); corrigido o fixture, sem enfraquecer as guardas.
  Regressões amplas de migração/GC/validação/comparação de source:169 aprovados/
  1 skip/256,45s,143 desmarcados, prm-series-dense-generation-regressions.xml,
  handle71210 terminal. Rodada SQLite; skip exige PG para corrida de projeções,
  não é evidência daquela corrida. Cópia e certificação buscam o ponto exato
  por PK entre10mil imagens estrangeiras:1 aprovado/1 skip/5,47s,22 desmarcados,
  prm-series-dense-natural-plans.xml, handle28830 terminal; plano PG natural,
  sem Seq Scan/Sort, skip exclusivo PG na variante SQLite. Nenhuma ação VM/cloud/CSV.
  Regressão de produtor/captura/Root/CLI/upgrades85/86:84 aprovados/1 skip/
  605,31s, SQLite/PG, prm-series-dense-driver-root-final.xml, handle33114
  terminal, sem falha/erro. Skip é planner PG na variante SQLite. Inclui todas
  as resoluções24–360, Root real até CURRENT e novo ponto coalescido, quota,
  pausa, retenção, fontes isoladas e compatibility de schema. XMLs finais
  preservados; todos os handles terminais; sintaxe/manifesto/diff conferidos.
  Ensaios concorrentes não são baseline de escala. Continuação apenas na feature.

### Continuação F4 — reconstrução privada de matrizes históricas de throughput

- Produtor `console_source_series_generation`: par exato por source, referências
  por resolução e mapa de pontos. Reconstrói cada referência do ponto correto,
  compartilhando uma cópia certificada por ponto e os intervalos/medidas base.
  Não copia pais antigos como respostas candidatas. Faz rebinning24–360 e
  verifica checksum/horário, preservando políticas e lacunas de atualização.
- Rebase atômico de revisão/inputs/pins; poda dos eventos-base e por resolução
  em páginas com cursores duráveis. Cancelamento também é pago: remove seus pais
  e política, libera pins e agenda retenção dos pontos candidatos. Protocolos
  desconhecidos/futuros são preservados, nunca convertidos em pares novos.
- Source pareada só retém a próxima captura: pontos finitos podem terminar;
  retenção não pausa transferências/discovery operacionais. Scheduler seleciona
  até oito candidatos por prefixos indexados de estado/backoff, com saída rápida
  sem inscrições; não usa varredura arbitrária para pular jobs retidos. Rotação
  preserva falhas e limpa prazo vencido quando há progresso elegível.
- Schema88/GC40 instala tabelas/índice vazios, sem inscrição, flags ou trigger
  nativo. Migra cursores conhecidos GC39 preservando cauda composta e história.
  **Ainda não é a ponte completa:** produtor não está registrado no validador
  automático. Seu DONE não remove SOURCE_SERIES_GENERATION_PENDING. Próximos
  passos obrigatórios: seeding/serviço Root, tracking por source, invalidação
  segura de tentativas/repair, MATCH e fence READ ONLY final, cutover/rollback.
  Recuperação/transporte de pontos legados sem prova densa e de capturas ABORTED
  também permanece aberto, sem inventar selo nem aprovar dados parciais.
- Permanecem envelope/frescor/prova nativa independente/HTTP/UX, controles
  administrativos, consumidores/artefatos grandes, história main20/21, escala/F5.
  Sem ações VM/cloud/main nem início da automação CSV; objetivo continua ativo.
- Produtor/migração:24 aprovados/191,37s, SQLite/PG, nenhum skip/falha/erro,
  prm-series-matrix-producer-bounded-final.xml, handle28745 terminal. Inclui
  pontos mistos,337 resoluções, política, descarte de eventos com cursor, hold,
  cancelamento e guarda temporária ainda recusando cutover mesmo após DONE.
- Rebase/admissão atômica:4 aprovados/13,82s,22 desmarcados, SQLite/PG,
  prm-series-matrix-rebase-final.xml, handle66120 terminal. Maior histórico:
  rebinning24/25/180/360, compartilhamento e poda:2 aprovados/37,26s,
  26 desmarcados, SQLite/PG, prm-series-matrix-rebin-final.xml, handle94444 terminal.
- Scheduler/hold final:3 aprovados/1 skip/7,64s,56 desmarcados, SQLite/PG,
  prm-series-matrix-fast-scheduler-final.xml, handle58881 terminal. Plano natural
  PG entre10mil jobs futuros: oito buscas com índice, sem Seq Scan/Sort; skip
  exclusivo PG na variante SQLite. Coalescimento completo revalidado:3 aprovados/
  1 skip/184,96s,28 desmarcados, prm-series-matrix-scheduler-coalescing-final.xml,
  handle1501 terminal. Grupos parcialmente sobrepostos não são somados.
- Metadados/GC/migração:133 aprovados/176,91s,112 desmarcados, SQLite sem skips,
  prm-series-matrix-metadata-regressions.xml, handle85637 terminal.
- Ensaios preliminares encontraram filtro SQL desestruturado e eventos-base
  remanescentes quando não havia pai24; corrigidos sem remover limites. Depois,
  uma asserção do teste de coalescimento foi inserida no teste de plano natural:
  NameError de fixture, não falha da aplicação. Reposicionada e revalidada pelos
  grupos finais específicos. O grupo amplo anterior terminou com38 aprovados/
  1 skip/1 falha desse fixture em636,78s, prm-series-matrix-driver-root-regression.xml,
  handle27403 terminal. Não alegar suíte ampla verde a partir desse arquivo.
- Nova rodada integrada do arquivo corrigido e código final terminou:39
  aprovados/1 skip/654,92s, SQLite/PG, prm-series-matrix-driver-root-final.xml,
  handle76503 terminal, sem falhas/erros. Inclui Root real até CURRENT e nova
  captura, retenção, coalescimento completo, scheduler, CLI privada e upgrades.
  Skip é plano natural PG na variante SQLite. XMLs terminais preservados
  localmente; sintaxe/diff conferidos. Sem baseline de performance derivado
  dos tempos concorrentes. Etapa88 só na feature; validador automático seguinte
  permanece trabalho obrigatório antes de remover a guarda de promoção.

### Continuação F4 — admissão e invalidação scoped no Root

- Etapa88 concluída e publicada somente na feature em c484631. Suíte ampla
  final39 aprovados/1 skip/654,92s, Root/captura/scheduler/upgrades; main69dc6a2
  não recebeu esse desenvolvimento. Nenhuma intervenção VM/cloud.
- Validador `console_source_series_validation`: cobre inscrições/referências
  por PK nos dois namespaces, reserva um turno em3 e usa a cota em unidades
  com savepoint/prazo. Root agora chama esse serviço e usa seu fence READ ONLY
  para cutover, não o diagnóstico conservador antigo do produtor.
- Triggers apenas em inscrições/pais derivados invalidam a source exata.
  Escritor reserva a tentativa com lock da linha scoped antes de publicar;
  somente sua própria invalidação é restaurada atomicamente. Não há bypass
  persistente. Tráfego coalescido já stale/heartbeat/cursor inerte não reinicia
  a matriz; mudança de captura/frescor/política/pai/owner reinicia a prova.
- Witness inclui tracking/base/chave; repair/rotação exige reset em páginas e
  limpeza/retomada de pares. MATCH/DONE atômicos, deadline reverte a página e
  preserva progresso anterior. Estados/protocolos futuros fecham o gate sem
  serem sobrescritos. Source independente continua avançando durante outra.
- Serviço e fence usam um ID não confirmado no índice parcial; status/backoff
  são inspecionados depois da busca limitada, inclusive rotação por estado
  futuro. Corrigido um teste que exigia outro índice: o EXPLAIN revelou seleção
  do parcial. Em vez de forçar planner/relaxar asserção, o serviço foi simplificado
  para esse prefixo sem pós-filtro por classe de status.
- Schema89/GC41 instala metadados/índice e triggers derivados, não inscrições,
  pares, flags ou captura nativa; história1–88 mantida. GC traduz somente
  contratos conhecidos e não inclui tracking/chaves globais na limpeza.
- Root real com matriz parcial pausada:2 aprovados/162,10s, SQLite/PG,
  prm-series-scoped-validation-root-first.xml, handle64609 terminal. Prova
  MATCH antes da promoção; falha transacional simulada reverte ponteiro/estado/
  intenção de limpeza; promoção seguinte conserva corpos, horários e pausa.
- Validador/migração finais:28 aprovados/2 skips/220,98s, SQLite/PG,
  prm-series-scoped-validation-current-final.xml, handle2752 terminal.
  Skips são lock/EXPLAIN PG na variante SQLite; variantes PG aprovadas.
  Invalidação e corrida adicionais:7 aprovados/1 skip/60,49s,18 desmarcados,
  prm-series-scoped-validation-concurrency.xml, handle70723 terminal.
  Índices/lock com unidade2s:4 aprovados/2 skips/38,13s,22 desmarcados,
  prm-series-scoped-validation-index-locks-final.xml, handle24436 terminal.
  Grupos sobrepostos não são somados; planos naturais entre10mil provas, sem
  Seq Scan/Sort, sem forçar planner e sem carregar pais no fence READ ONLY.
- Compatibilidade de upgrades86/88:4 aprovados/32,83s, SQLite/PG,
  prm-series-scoped-validation-older-migrations.xml, handle61344 terminal.
  Migração89 isolada2 aprovados/20,44s, prm-series-scoped-validation-migration.xml,
  handle40265 terminal (sobrepõe a final). Allowlists de DDL aceitam somente os
  dois triggers novos nas tabelas derivadas exatas; continuam proibindo hooks
  nativos/enrollment. Corrida confirma invalidação estrangeira após liberar
  lock, sem que o Root apague esse reset com suas próprias escritas.
- Regressões migração/GC/validação/cutover SQLite:188 aprovados/3 skips/
  412,09s,155 desmarcados, prm-series-scoped-validation-regressions.xml,
  handle64730 terminal. Os3 skips exigem PG para corridas, não cobertos nessa
  rodada. Teste de repair inicialmente retornava MATCH antigo antes de o turno
  de reset começar; helper passa a exigir também fence sem pendências de reset,
  sem alterar a guarda da aplicação. Rodada final confirma revalidação.
- Justiça/rotação de chave:4 aprovados/41,20s,28 desmarcados, SQLite/PG,
  prm-series-scoped-validation-fairness-key.xml, handle48442 terminal. Source2
  termina antes da matriz ainda ativa de source1; chave nova não reutiliza hash
  do MATCH antigo. Compatibilidade Root final:4 aprovados/559,57s, SQLite/PG,
  prm-series-scoped-validation-root-compat-final.xml, handle9241 terminal, sem
  skips/falhas/erros; resumos gerenciais e throughput, troca e rollback local.
  Produtor após coalescimento:12 aprovados/263,82s,16 desmarcados, SQLite/PG,
  prm-series-scoped-validation-producer-compat.xml, handle90917 terminal;
  matrizes completas, múltiplos pontos, estados e limpeza/rebinning mantidos.
  Todos os handles finais terminais, XMLs preservados, sintaxe/manifesto/diff
  conferidos. Durações concorrentes não são baseline operacional.
- Faltam recuperação/transporte de legados sem selo denso/ABORTED, controles
  administrativos, envelope/frescor/prova nativa independente/HTTP/UX,
  consumidores/artefatos grandes, main20/21, escala e aceite F5. O gate histórico
  não equivale a promoção do leitor público. CSV continua depois do aceite.

### Continuação F4 — publicação assinada privada de throughput

- Referência de progresso237584s: estimativa informal de implementação mantida
  em~88%, sem medição objetiva e sem confundir com aceite. Restante estimado
  em14–26h técnicas, baixa confiança, mais homologação/UX. Não pronto para
  atualizar. Próximo resumo periódico de1h30 na referência242984s.
- Iniciada assinatura do pai existente por source/resolução/ponto, sem duplicar
  o corpo nem registrar leitor/promover flags. Assinatura não é aprovação nativa
  independente. Contrato HTTP/UX e gates de frescor/referência continuam abertos.
- Implementado envelope assinado no próprio pai, com identidade, ponto,
  revisão, datas, checksum, versão de publicação e época da chave vinculados.
  Produtor contínuo e reconstrução histórica usam a mesma função admitida;
  contexto candidato explícito e avanço da sua versão na mesma unidade atômica.
  A primeira integração detectou uso do contexto ativo no bind candidato; foi
  corrigido o contexto, sem relaxar a validação de namespace.
- Leitor interno faz busca exata e substr limitado no SQL; não busca histórico,
  não materializa nem repara chave. MAC, checksum e formato são independentes
  de mera confiança no corpo. Rejeita assinatura ausente/parcial/futura,
  rotação de chave, identidade adulterada, período vazio inventado, JSON
  duplicado/não finito e versão à frente do Root. Produtor preserva assinatura
  futura em vez de sobrescrevê-la.
- Schema90/GC41: quatro campos anuláveis, sem cópia de corpo ou backfill;
  triggers derivados v2 invalidam também datas e metadados de assinatura.
  Instalação aposenta somente v1 conhecido e exige época/reset finito novo;
  tracking futuro é preservado e recusa compatibilidade. Revisões1–89 não
  foram reescritas; flags, inscrições e captura nativa não são ativadas.
- Evidências já encerradas nesta rodada:44 aprovados/225,63s,
  prm-series-signed-parents-migrations.xml, SQLite/PG, pais assinados e
  migrações86/89/90 inclusive tabela realmente sem os novos campos e tracking
  futuro;4 aprovados/27,39s, prm-series-signed-future-parents.xml, preservação
  de protocolo/assinatura futuros;2 aprovados/13,44s,
  prm-series-signed-candidate-version-rollback.xml, deadline reverte também a
  versão candidata. Grupos sobrepostos não são somados; estes números não são
  baseline de performance nem F5.
- Integração Root real encerrada:4 aprovados/456,70s,
  prm-series-signed-parents-real-root.xml, SQLite/PG,337 resoluções no fluxo
  contínuo, reconstrução parcial pausada, falha que reverte cutover e promoção
  seguinte com verificação de assinatura por resolução.6 aprovados/3,27s,
  36 desmarcados, prm-series-signed-native-shape-fixed.xml: formato preserva
  aritmética nativa vazia, degenerada, adjacente, medições e bytes grandes.
  Essa comparação matemática de teste não é o fence nativo operacional.
- Regressões ampliadas encerradas:58 aprovados/2 skips/561,14s,
  prm-series-signed-generation-validation-fixed.xml, produtor histórico e
  validador scoped integrais, SQLite/PG;35 aprovados/1 skip/531,68s,
  prm-series-signed-driver-guards.xml, produtor contínuo, invalidação após
  alteração de metadado da assinatura e manifesto/schema. Skips são somente
  locks/planos PostgreSQL na variante SQLite; as variantes PG passaram.
  XMLs finais preservados em .worktrees/test-env, sintaxe e diff conferidos;
  todos os handles finais terminais. A referência nativa operacional, frescor,
  HTTP/UX e demais requisitos do plano continuam pendentes. Apenas branch
  feature; main/VM e automação CSV não foram alteradas nesta etapa.

### Continuação F4 — comparação nativa de toda a matriz de throughput

- Implementada continuação independente sobre o diário ORIGINAL existente,
  não sobre inputs/bins/pais do produtor como oráculo. A requisição original
  deve estar capturada por completo, com closure/época operacional válidas;
  matriz assinada CURRENT, identidade do diário, ponto e chave ficam vinculados
  durante todas as páginas. Alteração interrompe a prova, sem capturar de novo
  nem pausar a operação automaticamente.
- As337 resoluções são comparadas, inclusive metadados, pontos e bins vazios.
  A referência180 já selada só é reutilizada quando a cardinalidade real cabe
  tanto em180 quanto na resolução pedida; demais resoluções são reconstruídas
  pelo kernel original independente. Não há validação apenas do default nem
  relabel de um particionamento truncado. MATCH exige término de toda a matriz.
- Usa a mesma lane e cota Root, cursores duráveis, seek por estado/retry e
  savepoint por página. Refatoração do kernel original acrescentou injeção de
  seu adaptador de diário/continuação; o comportamento default foi preservado.
  Nada consulta originais ou avança cálculo em requisição HTTP.
- Guards derivados específicos invalidam o resultado após mudança de política,
  pai, assinatura ou ownership, sem exigir reconstrução Root em andamento.
  Reparo de guard troca época compartilhada e recusa provas antigas. Protocolo
  futuro permanece preservado; status e require são leitores sem reparo.
- Schema91/GC42 instala tabela vazia de comparação e hooks apenas em tabelas
  derivadas. Não ativa captura nativa, inscrições, flags ou comparação. A
  limpeza inclui a nova tabela; somente contratos41 conhecidos e cursores
  compatíveis são traduzidos, mantendo posições tipadas da cauda.
- CLI explícita por source: compare-source-throughput e
  cancel-source-throughput-comparison exigem --confirm; somente
  source-throughput-comparison-status é READ ONLY sem confirmação. Reutiliza
  captura original previamente preparada; não a solicita implicitamente.
  Comparação necessita ponto quieto/corrente para promoção, não uma pausa
  automática das transferências nem uma captura diferente para cada resolução.
- Evidências encerradas:9 aprovados/82,42s,
  prm-series-original-schema91-first.xml, SQLite/PG, migrações90/91 e allowlist;
  45 aprovados/2,54s, prm-series-original-cli.xml, contratos CLI;
  2 aprovados/138,32s,16 desmarcados, prm-series-original-nonalias-first.xml,
  SQLite/PG, resolução exata com30 amostras e reaproveitamento somente após o
  limite correto. Comparação matemática unitária usa diário original real e
  stub explícito do probe operacional; não é evidência do fence nativo real.
- Integração Root/PG com fence operacional real, regressões e grupos amplos
  continuam em teste nesta rodada. Foi corrigida a fixture compartilhada de
  referência original para publicar seu primeiro diagnóstico antes de marcar
  last_generation; a guarda de produção contra substituição de um ponto
  completo por parcial não foi relaxada. Ainda não há leitor/rollout HTTP novo;
  frescor/UX e requisitos restantes/F5 permanecem abertos, sem alterar main/VM.

### Continuação F4 — leitor HTTP da matriz de throughput e UX datada

- Grupo final da comparação original/migrações:26 aprovados/764,95s,
  `prm-series-original-matrix-current-final.xml`, SQLite/PG. Inclui comparação
  das337 resoluções, resolução não aliasável, deadline, assinatura, protocolos
  futuros, guards e upgrades90/91. A fixture matemática substitui somente o
  probe operacional; não confundir esse resultado com integração Root/PG real.
  Compatibilidade do kernel original:109 aprovados/2 skips/293,58s,
  `prm-series-original-reference-kernel-compat.xml`; skips são variantes SQLite
  dos planos/locks naturais PostgreSQL.
- Implementado leitor específico `source-throughput`, fora do serializador
  genérico. `/api/sources/{id}/throughput-samples?buckets=24..360` consulta um
  único pai assinado e limitado em bytes, mais metadados fixos de frescor.
  Não lê histórico, settings operacionais, inputs/bins ou originais crescentes.
  Família desligada mantém o caminho legado; família promovida com pai
  ausente/inválido retorna503, jamais fallback pesado ou zero inventado.
- Promoção exata por source usa `require` da comparação nativa inteira,
  incluindo os337 confrontos e o fence original vivo, sob lock/prazo curtos.
  O mesmo execution/binding é reconferido antes do commit da flag. Despromoção
  permanece disponível sem prova. Não há promoção global ou automática.
- GET conserva série antiga quando DIRTY/BUILDING/BLOCKED, desabilitada ou
  incompatível, com `STALE` e códigos de motivo. Reconsulta cabeçalho, chave,
  escopo, identidade e política antes de devolver; mudança concorrente rejeita
  a resposta. Probe raw de pendências foi extraído do leitor de conclusão e
  compartilhado sem alterar sua semântica, sem instalar hooks nem reparar.
- A tela informa observação/consolidação/versão e desatualização em aviso no
  fluxo. Atualizar gráfico somente relê; falha preserva o desenho anterior.
  Controle de serial/cancelamento recusa respostas tardias. Publicação SSE
  oferece atualização sem trocar automaticamente a versão aberta. Séries já
  embutidas no relatório final continuam vinculadas ao seu pai histórico.
- Evidência HTTP final:24 aprovados/4 skips/15,94s,
  `prm-series-http-fences-plans.xml`, SQLite/PG. Inclui READ ONLY, limite do
  corpo, pai inválido, isolamento, demotion, concorrência real de pai/chave/flag
  e plano natural sem Seq Scan/Sort entre10mil comparações futuras. Os quatro
  skips são variantes SQLite de concorrência/planner PostgreSQL.
- Evidência Chromium:8 aprovados/11,61s,
  `prm-series-http-browser-correct-fixture.xml`, incluindo mobile, datas,
  atualização manual, falha preservada, série vazia, textos e cancelamento.
  Primeira tentativa não tinha Playwright (8 skips); instalado apenas em/tmp.
  Segunda identificou fixture sem amostras, que corretamente deixava o botão
  desabilitado; corrigidos os dados de teste, sem relaxar a regra de produção.
- Integração Root inicial registrou1 falha/1 skip/847,75s,
  `prm-series-original-matrix-real-root-first.xml`: continuação nativa em
  REPORT_TEXT entrou em retry antes de comparar a matriz. Há execução
  diagnóstica específica e regressões amplas em andamento. Não considerar o
  rollout/HTTP integrado aprovado apenas pelos grupos unitários acima.
- Tudo permanece na feature. Nenhuma flag, VM, main, transferência, chamada
  cloud ou automação CSV foi ativada. Demais consumidores/artefatos grandes,
  reconciliação main20/21, ensaios gerais e aceite F5 continuam necessários.
- Complemento do código final:32 aprovados/4 skips/20,85s,
  `prm-series-http-final-status.xml`, HTTP real com cabeçalhos/VIEWER/limites,
  concorrência, plano natural e deadlines;32 desmarcados de captura que não
  pertencem a esse filtro. Status operacional mostra a flag real por source,
  mesmo se o produtor estiver desabilitado; diagnóstico sinaliza explicitamente
  que o agregado de flags cobre somente a página exibida, com até20 PKs.
  CLI completa de comparação/rollout:48 aprovados/3,15s,
  `prm-series-comparison-rollout-cli.xml`.
- Reproduzidos dois problemas de prazo: captura original tratava deadline como
  falha de input/backoff; driver embrulhava um burst inteiro da comparação no
  savepoint de uma página, revertendo progresso anterior ao final do prazo.
  Corrigidos yield e composição uma-página/um-savepoint. Testes determinísticos
  SQLite/PG:2 aprovados/3,57s, `prm-original-reference-deadline.xml`, e
  2 aprovados/3,60s, `prm-series-root-page-budget.xml`. A diagnóstica Root foi
  interrompida após760,95s ao confirmar esse segundo problema (não por timeout
  de observação); nova rodada integrada cobre também promoção/leitura/STALE e
  despromoção HTTP. Não houve relaxamento do prazo de2s nem dos fences.
- Autorização recebida em05/12: VM de homologação147.15.101.163, acesso SSH e
  criação de usuário/perfil necessários para validar a console com dados
  fictícios. Não autoriza transferência ou acesso à AWS para esses testes.
  Nenhuma intervenção nessa VM foi feita nesta rodada; promoção da feature
  em main e aceite F5 permanecem separados dessa autorização de laboratório.

### Continuação F4 — integração HTTP/Root encerrada e início dos artefatos CSV

- Checkpoint `dc6cc66` salvo apenas na feature. Integração final PostgreSQL real:
  1 aprovado/1 desmarcado/1058,69s, `prm-series-native-http-root-final.xml`.
  Captura/closure original reais, produtor337 resoluções, comparação inteira,
  promoção pelo gate, HTTP disponível, probe READ ONLY sem originais crescentes,
  mutação nativa antes de apply fechando a prova e indicando STALE no HTTP,
  preservação dos pontos, ausência de novas tarefas e despromoção. Não usa o
  stub operacional da fixture matemática. Tempo concorrente não é baseline F5.
- A suíte ampla inicial terminou com192 aprovados/1 skip/2 falhas em1450,19s,
  `prm-series-http-driver-migrations-regression.xml`; não foi uma aprovação
  integral. As duas falhas são o mesmo ensaio de limpeza nas variantes
  SQLite/PG: a fixture simulava manualmente upgrades somente até GC41, sem
  chamar a migração41→42 nova, e a guarda recusou corretamente o contrato.
  Acrescentada a chamada da migração na fixture, sem relaxar a guarda nem
  modificar hashes históricos. Complemento direcionado:5 aprovados/
  159 desmarcados/16,42s, `prm-series-gc42-legacy-chain.xml`, incluindo paginação
  efetiva das provas e preservação da política histórica. Grupos de migrações,
  publicação de conclusão e matemática da série que não haviam sido executados
  por causa da parada estão sendo verificados separadamente.
- Iniciado o encoder de linhas para as exportações grandes previstas em F4,
  `console_export_csv`. Não é o exportador executivo agendado: nenhum cron/PAR,
  modal Automation, job, reader ou startup foi ativado. O codec só aceita
  fragmentos de campos já congelados/verificados pelo futuro produtor do job;
  por si só não captura nem certifica snapshot/coerência de dados vivos.
- Cada passo lê até2048 caracteres de um único campo e produz no máximo8192
  bytes UTF-8. Cursor pequeno serializável, até64 colunas, repetição determinista
  após rollback. Usa QUOTE_ALL, preservando conteúdo, ordem, inteiros, aspas,
  quebras de linha e Unicode; vazio representa o NULL do contrato CSV. NUL e
  Unicode inválido são recusados, nunca descartados/substituídos. Não modifica
  os serializers públicos atuais, inclusive o CSV executivo existente.
- Codec final:52 aprovados/16,01s, `prm-export-csv-codec-current.xml`, comparado
  byte a byte com csv.writer QUOTE_ALL e por csv.reader com limite de campo de
  teste ampliado. Inclui limites entre partes, textos maiores que128KiB,
  retomada JSON, retry antes de commit, controles futuros e fragmentos inválidos.
  A primeira rodada detectou limitações do oráculo padrão com NUL e campos
  maiores que131072 caracteres; o código recusa NUL explicitamente e o teste
  configura/restaura somente o limite do leitor de referência.
- Próximos gates continuam obrigatórios: reconstrução real preservando a flag
  HTTP já existente e as assinaturas/frescor, modelos/jobs de exportação com
  ponto coerente, artefatos/retomada/cancelamento/retenção e UX; restantes
  consumidores, reconciliação main20/21, escala e F5. Não apresentar o codec
  como solução para uma exportação ainda feita em StringIO dentro do GET.
- Gate de reconstrução pública encerrado:2 aprovados/214,09s, SQLite/PG,
  `prm-series-http-root-rebuild.xml`. A fixture introduz flag preexistente
  explicitamente (não substitui a admissão nativa, comprovada no teste anterior),
  interrompe o produtor após uma matriz parcial, reconstrói pelo Root, prova
  igualdade scoped, injeta falha na troca, verifica rollback, promove novamente
  e lê o mesmo gráfico histórico pela API no novo namespace, com nova assinatura
  e STALE preservado. Nenhum reader foi promovido em ambiente externo.
- Primeiro levantamento remoto autorizado, somente leitura, em05/12:
  homologação na revisão69dc6a2/schema21; plataforma e sete containers ativos;
  `/login` HTTPS local respondeu200; projeto presente, nenhuma source/wave.
  SQL em transação READ ONLY com statement_timeout de1500ms; sem leitura de
  credenciais, criação de usuário, mudança de serviço, deploy ou chamada cloud.
  Esse levantamento não é homologação do código da feature91, nem autorização
  implícita para pular a reconciliação de histórico21→feature ou o gate F5.

### Continuação F4/F5 — referência real da main21 e recusa antes do DDL

- Checkpoint de encoder/Root público em `16a931f`, somente na feature. O
  complemento de migrações encontrou uma segunda asserção que ainda tratava
  GC41 como contrato atual; ajustada para GC42, mantendo a comparação com o
  contrato observado antes da migração e sem redefinir política histórica.
  `prm-schema50-current-gc42-policy.xml`:2 aprovados/79 desmarcados/29,53s.
- Restante de149 casos ainda não observados, selecionados pela coleta pytest
  e descontados pelos node IDs do XML anterior:139 aprovados/10 skips/301,14s,
  `prm-series-http-migrations-unrun.xml`. Os66 aprovados anteriores continuam
  em `prm-series-http-migrations-remainder.xml`, que também registra as duas
  falhas da asserção antiga, já revalidadas acima. Auditoria por node ID dos
  cinco arquivos de regressão:415 casos exigidos,404 com aprovação observada,
  11 skips, nenhum caso ausente ou falha remanescente. É cobertura composta de
  rodadas, não execução única nem evidência de F5/performance; antecede o novo
  preflight e a futura integração da main.
- Confirmado o ancestral comum com main em `d3cce01`; a main69dc6a2 acrescenta
  autenticação AWS bloqueável, presença/diagnóstico e configurações de ondas.
  Esses recursos ainda precisam ser integrados à feature. Seus schemas20/21
  conflitam com os20/21 experimentais de read models. Não atualizar a VM com a
  feature atual, não sobrescrever journal/checksums de produção e não contornar
  a recusa de histórico.
- Criada referência local destacada somente para leitura em
  `.worktrees/prm-main21-reference`, no commit69dc6a2. Nenhum desenvolvimento
  foi movido para main. Fixtures congeladas SQLite/PostgreSQL em
  `tests/fixtures/main21-*.sql`:53 tabelas do ORM/migrador aprovado, journal
  real1..21 e registros sintéticos de projeto/conexão/source/configuração/wave/
  objeto; sem credenciais válidas, cloud ou uso de dados da VM. Hashes dos
  arquivos verificados pelo teste. Isso evita usar o ORM da feature para fingir
  que se está testando um banco antigo da main.
- O ensaio inicial encontrou um defeito real de recusa tardia: o migrador só
  verificava histórico no fim; DDL SQLite podia permanecer mesmo com rollback
  da divergência. Implementado preflight READ ONLY imediatamente após ler a
  revisão e antes dos helpers/DDL. Descrição ou checksum conhecido divergente
  recusa sem reparo. Checksum legado NULL/coluna ausente continua permitido para
  a normalização v3 existente, sem ser preenchido pelo preflight. Leitura de
  descrição/hash limitada no SQL; erros não expõem conteúdo da evidência.
- `prm-main21-preflight-final.xml`:9 aprovados/78 desmarcados/14,11s, SQLite/PG.
  Inclui referência física/journal main21, recusa da colisão sem DML/DDL novo,
  histórico/objetos preservados, transações READ ONLY, legado sem coluna de
  checksum, tampering, v2 e revisão futura. O primeiro teste do parser da
  fixture precisou ignorar comentários antes de dividir os statements; isso
  não altera os SQLs aprovados nem representa falha do código da VM.
- Este teste ainda é um gate NEGATIVO: comprova recusa segura, não upgrade
  aprovado21→feature. Próximo passo é integrar os commits da main na feature,
  preservar suas revisões1..21 e reconciliar a sequência privada, convertendo
  esse gate em teste positivo de upgrade/preservação. Bancos experimentais com
  a numeração antiga não podem ter o journal reetiquetado automaticamente.
- Relatório periódico entregue com estimativa de88–90% do código e14–26h
  técnicas + homologação, confiança baixa. Referência do contador da tarefa:
  ~242971s; próximo informe de90min a partir de~248371s. Estimativa não é
  aceite, não reduz escopo e não libera main/VM ou o plano de automação.

### Continuação F4/F5 — integração canônica da main e fila de configurações

- Merge de `origin/main`69dc6a2 em andamento exclusivamente na feature. Os
  conflitos de registro de tabelas, catálogo de sources, controles/custos da
  interface e manifest foram reconciliados localmente; a integração ainda
  está em regressão, sem publicação em main/VM.
- Preservadas revisões canônicas1..21 da main. Sequência privada da feature
  deslocada20..91→22..93; schema94 instala dois índices para o head sequencial
  de pipelines, sem mudar admissão, captura, flags ou protocolos/GC. Não
  existe reparo automático do journal de bancos experimentais antigos.
- `prm-pipeline-head-main21-upgrade.xml`:16 aprovados/25,13s, SQLite/PG,
  incluindo main21 congelada→94 idempotente, todas as linhas/colunas originais
  e journal1..21 preservados, estado OFF e consultas da fila com planos
  genéricos indexados sobre20 mil runs históricos. Corrigida instalação
  duplicada de índices de expressão no SQLite; resultado intermediário
  retido em `prm-pipeline-head-indexes.xml`, não contabilizado como aprovação.
- `prm-source-catalog-sequential.xml`:2 aprovados/49 desmarcados/13,88s.
  O badge usa a primeira configuração ativa por posição efetiva, inclusive
  recuperação que herda posição anterior. Mudança só de posição provoca
  nova publicação sem exigir evento extra; GET promovido não consulta runs
  nem objetos. Metadado operacional é consultado somente pelo produtor.
- Referências numéricas dos ensaios de migração privada ajustadas para a nova
  sequência; fixtures congeladas main21 e seus hashes não foram alterados.
  Regressão ampla em andamento, com falhas ainda em análise; não há novo
  aceite global de F4/F5. Novo GET upstream de configurações de ondas entra
  na auditoria dos leitores restantes. Jobs/artefatos de exportação grande
  continuam pendentes; o encoder sozinho não cumpre esse requisito.
- Complemento: `prm-main21-and-upstream-browser.xml`,11 aprovados/58,88s;
  recusa experimental sem reparo e modais upstream em Chromium. Três fixtures
  upstream ainda pressupunham que20/21 eram o último schema; ajustadas à
  sequência atual e revalidadas. A verificação frontend encontrou também
  perda do botão na primeira falha de leitura da série; corrigida preservação
  do botão, erro por textContent e substituição da mensagem em nova tentativa.
  `prm-upstream-chart-retry-browser-contract.xml`:216 aprovados/10,64s,
  incluindo9 testes reais de navegador. Auditoria composta dos9 arquivos
  upstream:644 casos,639 aprovados/5 skips SQLite específicos de PostgreSQL,
  nenhuma falha remanescente. Detalhes/rodadas intermediárias no runbook;
  regressão ampla PRM/migrações ainda viva, não declarada aprovada.
- A regressão ampla encontrou ainda emissão redundante de CREATE INDEX na
  fixture schema50. Statements isolados confirmaram a causa; corrigido o
  instalador94 para consultar nomes no catálogo e emitir DDL só se ausente,
  mantendo IF NOT EXISTS contra corridas e sem relaxar a proibição do teste.
  Novo caso exige repetição sem DDL/DML/SELECT de runs. Evidência específica
  `prm-integration-index-ddl-and-upgrade.xml`:27 aprovados/74 desmarcados/
  61,09s, SQLite/PG, incluindo main21, índices e ambas as falhas schema50.
  A execução ampla anterior foi mantida (não reiniciada);28 testes privados
  adicionais com referências renumeradas estão em execução separada. Não
  contar resultados ainda vivos como aprovados nem fechar F4/F5 por isso.
- Primeiro lote dos28 alvos adicionais:2 aprovações/3 falhas; referência64
  literal e expectativa de GC16 em upgrade que alcança GC42. Ajustadas apenas
  as expectativas para revisão atual e deslocamento exato do tail até V42,
  mantendo hash V15 e proteção dos estados/cursors desconhecidos/DONE.
  `prm-canonical-renumber-migration-targets-second.xml` em execução; alvos ainda
  não observados não têm aprovação presumida. Não fechar o merge/aceite com
  base apenas nas suítes upstream ou nas provas focadas já aprovadas.
- A execução ampla terminou sem ser reiniciada:139 aprovações/2 falhas/
  1002,78s, `prm-main-integration-migrations-panels.xml`; somente as duas
  variantes de DDL redundante já revalidadas. Auditoria da coleta atual dos
  cinco arquivos contra as rodadas amplo/correção/fila:142 casos exigidos,
  142 com aprovação observada, sem ausências/falhas remanescentes nesse
  conjunto. Cobertura composta, não execução única/final nem F5. A seleção
  adicional continua ativa; diagnóstico READ ONLY local confirmou trabalho
  sem wait de lock ou transação longa no instante observado.
- Auditoria adicional dos serializers CSV reais: inventários source/projeto,
  relatório consolidado, manifesto, tarefas, eventos e executivo. Contratos
  de colunas/ordenação/datas/Textos e diferenças LF/CRLF registrados no
  runbook. O Root atual não congela todos os campos grandes desses exports;
  não misturar estados do ledger com metadata/chaves live nem chamar isso
  snapshot. Jobs/insumos congelados/artefatos continuam necessários.
- Encoder puro protocolo2 fixa LF/CRLF no checkpoint; protocolo1 permanece
  com LF sem reetiquetagem. `prm-export-csv-dialects.xml`:89 aprovados/24,22s,
  sem DB/cloud, comparação com csv.writer e retomada. Não muda serializers
  ou endpoints existentes, SQL/schema, nem inicia automação/PAR. Alteração
  limitada ao encoder, incluída no checkpoint técnico, não nos jobs ausentes.
- Segundo lote dos28 alvos privados terminou:49 aprovações/645,78s,
  `prm-canonical-renumber-migration-targets-second.xml`. As49 parametrizações
  completam a validação das referências renumeradas; não presumem aprovação
  por terem passado em versões antigas. Conflitos resolvidos e diff/compilação
  conferidos; checkpoint de integração pronto para commit somente na feature.
  Isso não fecha F4/F5: faltam jobs/artefatos grandes, tratamento de GETs novos
  de configurações de ondas, leituras restantes, escala/custos e homologação.
- Integração efetivamente commitada/publicada em `7badad4`, exclusivamente na
  feature; main69dc6a2 e VM intactas. Não é conclusão nem gate de rollout.
- Iniciado o armazenamento privado de partes geradas (`console_export_store`):
  raiz explícita privada/marcada, paths por UUID/ordinal, partes readonly de até
  1MiB, publicação sem sobrescrita, fsync, idempotência, hash/bytes verificados,
  locks não bloqueantes e recuperação após morte real de processo. Remoção
  limitada a uma parte íntegra exata; não há retenção automática nem remoção
  canônica. Tests usam somente seus próprios temporários.
- Esse componente ainda não é job nem download exposto: faltam controle durável,
  insumos congelados, quota/espaço, assinatura/ordem global, orçamento Root,
  manutenção, pins, cancelamento/retenção, mount persistente, autorização e UX.
  Nenhum SQL/schema/mount/endpoint ou cron/PAR foi alterado para utilizá-lo.
- Evidência final do store/encoder:151 aprovados/26,44s em execução única do
  código final, `prm-export-private-store-1mib-final.xml` (62 store +89 CSV).
  Publicação deste checkpoint também limitada à feature; não habilitar
  exportações antes das integrações e gates listados acima.
- Acrescentado o núcleo privado de jobs/intenções no schema95: migração vazia,
  sem arquivos, insumos, inscrição de worker ou acionamento cloud. Preserva
  revisões1..94, flags/controle/outbox e protocolos futuros existentes; GC42
  permanece igual, com diário global fora da coleta por namespace.
- Pedido idempotente por proprietário lógico; ponto separa namespace físico;
  lease/revisão CAS, checkpoint admitido antes de serializar e intenção de
  parte obrigatoriamente COMMITADA antes do fsync/publicação. Savepoints tornam
  ACK atômico mesmo se o Root capturar erro, incluindo SQLite legado. Cancelar
  ou falhar invalida o executor e preserva os descritores para futura retenção.
- Conclusão requer verificador EOF; HMAC vincula pedido/dono/ponto/checkpoint/
  data de conclusão/cadeia e tamanho. Leitura de status é metadata-only;
  saída por partes sem transação entre yields retém a última parte até checar
  cadeia completa. Isso ainda é núcleo com verificador/entradas sintéticas:
  nenhum export existente foi redirecionado. Faltam produtores reais, quota,
  manutenção/orçamento Root, pins, download leases, retenção física, mount,
  API, autorização e UX. Checklist F4 de exports grandes permanece aberto.
- Evidência final do checkpoint95:
  `prm-export-schema95-sealed-core.xml`,252 aprovados/2 skips/139,13s em
  execução única, SQLite/PG. Inclui jobs/store/CSV, instalação95, histórico e
  domínio main21→95, manifest/baseline e guarda contra DDL redundante. Skips
  são variantes SQLite de concorrência exercitadas no PostgreSQL. Ensaios de
  EOF/ponto usam produtor sintético, não certificação de dados reais do Raijin.
  Rodadas anteriores/limites detalhados no runbook; sem fechamento F4/F5.

### Continuação F4 — primeiro insumo nativo para jobs de exportação

- Iniciada ligação do núcleo à publicação real `ui/source-report` do Root:
  cópia atômica corpo/cabeçalho, frame por job, normalização/indexação retomável,
  cadeias/EOF/cobertura/proprietário e guardas de imutabilidade. Novo schema96
  instala somente estruturas vazias; não inscreve worker nem copia dados.
  Histórico1..95 e contrato de GC42 permanecem preservados, sem remapeamento.
- Adapter privado do relatório consolidado preserva16 colunas, datas UTC,
  CRLF/QUOTE_MINIMAL, ordem, NULL e precisão inteira. Cursor final da intenção
  governa replay, mesmo com orçamento maior na unidade seguinte. Nenhum CSV
  público foi redirecionado; Root/VM/main continuam sem essa ativação.
- O normalizador temporário admite8MiB por frame e16MiB lógicos por unidade,
  cobrando releituras/escritas. Não é prova de escala nem solução final para
  inventários/Textos grandes ou relatórios acima do teto. Escopo integral dos
  seis exports permanece: source/projeto, relatório, manifesto, tarefas/eventos.
- Resultados intermediários/contrato no runbook. Há testes nativos SQLite/PG
  e teste de caminho domínio→produtor real do Root→arquivo. Migração/rodada
  ampliada em execução, sem declarar aprovação antes de observar término.
  Faltam quota/espaço, integração com lane/orçamento/manutenção, demais
  produtores, retenção/download leases, mount, autorização/API e UX. F4/F5
  seguem abertos; não iniciar automação executiva/PAR nem atualizar VM.
- Informe de90min entregue na referência248371s da tarefa:88–90% estimados,
  14–26h técnicas + homologação, confiança baixa. Próximo informe a partir
  de253771s; estimativa não é prontidão ou aceite de atualização.
- Rodada ampliada nativa/migrações:69 aprovados/137,83s. Regressão com main21
  congelada→96, core/store/encoder e baseline:321 aprovados/2 skips/244,64s
  antes do ajuste final de ordem lock→estado do Root. Teste desse ajuste:
  2 aprovados/65 desmarcados/2,92s. Regressão única do código endurecido está
  em andamento; não converter os resultados anteriores em aprovação presumida
  dela. Hashes das duas fixtures congeladas main21 permanecem inalterados.
- Limite adicional explícito: o builder genérico de source-report ainda monta
  o array completo de waves e também precisa ser migrado. O adapter não prova
  orçamento desse produtor nem escala da família toda. Prova de domínio real
  é SQLite; PG cobre publicação/captura/índices/arquivo nativos. Nenhuma delas
  substitui carga representativa ou aceite na VM.
- Regressão após fence lock→estado terminou:323 aprovados/2 skips/245,72s,
  `prm-export-native-schema96-locked-final.xml`. Último ajuste limita SHA256
  antes do driver no SQLite; suíte nativa inteira repetida no código final:
  69 aprovados/65,99s, `prm-export-native-final-driver-bounds.xml`.
- Auditoria de identidades substituiu os67 nativos anteriores pelos69 finais:
  327 casos exigidos,325 com aprovação observada/2 skips SQLite, sem ausências.
  Cobertura composta explícita, não soma de rodadas sobrepostas nem regressão
  global do repositório. Artefatos/limites no runbook. Compilação/diff conferidos;
  checkpoint pronto para commit exclusivamente na feature, sem fechar F4/F5.

### Continuação F4 — quotas e execução como filho orçado do Root

- Checkpoint anterior efetivamente publicado em `e2719a9`, só na feature.
  Implementados agora admissão global/por dono por contadores bloqueados,
  reserva idempotente por job e diretório justo indexado, sem agregação de
  histórico no pedido. Schema97 cria somente três tabelas vazias; preserva
  histórico1..96, flags/outbox/protocolos futuros e contratoGC42.
- Executor ligado a `_consume`, sem novo daemon ou acionamento automático:
  precisa mount/chave configurados, binding/controle habilitado explicitamente
  e Root ativo/completo. Uma fase por transação, inclusive entre gerações e
  após timeout. Usa sobra de entidades/deadline, slot reservado sob tráfego e
  contadores de processamento. Export não força republicação de projetos.
- Fluxo nativo fonte→Root→insumo→partes→READY passa pelo Root real com orçamento
  de uma entidade; manutenção bloqueia o turno. Retentativa de SQL/baixo espaço,
  replay após rollback/fsync e seis admissões concorrentes testados localmente.
  Lock de quota foi movido para savepoint externo para não abortar outras
  famílias; guarda de turno cobre até falha na admissão. Revalidação final viva.
- Cancelamento/expiração invalidam executor, mas NÃO liberam quota nem apagam
  bytes sem comprovar limpeza física. RETIRING fica ocupado. Cleanup, download
  leases/pins/locks, identidade do store, mount/provisionamento, espaço físico
  do banco, API/RBAC/UX e demais cinco adapters continuam necessários. Teto
  temporário8MiB/builder source-report inteiro também permanecem pendentes.
- Evidências/limites no runbook: regressão antes do último isolamento361
  aprovados/3 skips/325,77s; consolidador default49 aprovados/17,34s; lock+
  migração37 aprovados/2 skips/82,73s antes da guarda final. Sem contar sobreposição
  como casos adicionais. F4/F5 continuam abertos; não atualizar main/VM nem
  iniciar plano executivo, cron ou PAR nesta etapa.
- Rodada final do runtime terminou:33 aprovados/2 skips/46,04s. Auditoria dos
  IDs dos casos substituiu33 anteriores pelos35 finais e acrescentou49 da
  regressão default:415 casos exigidos,411 com aprovação observada/4 skips
  SQLite, sem ausências/falhas. Cobertura composta, não soma de execuções nem
  teste operacional. Compilação/diff/hashes main21 conferidos e XMLs retidos.
  Checkpoint técnico pronto para commit só na feature; limites acima continuam.

### Continuação F4 — retirada comprovada e proteção de downloads

- Checkpoint97 publicado em `625ccc2`, exclusivamente na feature. Schema98
  acrescenta diários vazios de retirada/pins e endurece somente a guarda96
  conhecida/habilitada; não configura runtime nem apaga dados na migração.
- Store com identidade persistente explícita, lock SH por download e pin
  commitado antes da admissão. TTL sozinho nunca autoriza limpeza; leitor
  pausado permanece protegido, sem transação SQL entre yields. Primeiros
  bytes verificados antes do retorno ao futuro adaptador HTTP.
- Limpeza retomável por intenções commitadas, uma parte/página por unidade,
  diretório exato, insumos derivados por último e quota devolvida apenas após
  comprovar ausência. Rollback/crash após unlink/rmdir são retomáveis; dados
  desconhecidos, corrompidos ou de protocolo futuro são preservados. Root
  alterna produção/retirada/pins sob a mesma manutenção e orçamento.
- Regressão única:451 aprovados/4 skips/507,86s,
  `prm-export-lifecycle-schema98-complete-regression.xml`, incluindo SQLite/PG,
  migrações95–98 e main21 congelada. Skips SQLite de concorrência têm cobertura
  PostgreSQL. Detalhes e limites no runbook; sem evidência de escala/VM/UX.
- Falta API/RBAC/UX, provisionamento/mount, demais adapters, insumos escaláveis
  e migração do builder source-report completo; tombstones ainda precisam de
  política de retenção. Endpoints públicos permanecem intactos e F4/F5 abertos.
- Informe de90min na referência253808s:88–90% estimados,14–26h técnicas mais
  homologação, confiança baixa. Próximo informe a partir259208s. Não é medida
  de conclusão nem prontidão para atualizar main/VM.

### Continuação F4 — preparação explícita e montagem privada dos artefatos

- Checkpoint de retenção/pins publicado em `275bb90`, só na feature. Adicionado
  agora CLI de initialize/check sem banco, cloud ou import de startup da API.
  Gera chave/identidade privadas somente com confirmação e em store vazio;
  intenção de chave durável precede store e publicação definitiva não substitui
  arquivo. Retomada reaproveita a chave; configuração definitiva existente
  nunca autoriza recriar volume ou identidade perdida.
- Launcher opt-in por marcador vazio/root-owned/privado; verifica a imagem sem
  rede e monta chave read-only, store RO na API/RW somente no controller. Sem
  marcador não cria diretórios/chaves nem chama inicializador. Workers isolados
  de restore/discovery/auditoria/transferência não dependem desse preflight.
  Override Compose separado recusa criar bind paths ausentes. Nenhum controle
  de recursos/Root é habilitado por esse provisionamento.
- Testes locais finais de preparação/launcher/controller/barreira:66 aprovados/
  2,66s, `prm-export-setup-final.xml`, após o isolamento por componente.
  Regressão ampliada concluída:705 aprovados/4 skips/515,45s,
  `prm-export-setup-schema98-regression.xml`. Auditoria substitui os66 testes
  finais (path/isolamento ajustados durante a rodada) pelos mesmos IDs na suíte
  maior:709 distintos,705 aprovados/4 skips, sem falhas/ausências. Evidência
  composta, não soma de execuções nem rodada única posterior ao último shell.
  Contratos de mounts são testados com mocks/validação estática, não
  representam ensaio real Podman/Compose/SELinux ou homologação na VM.
- Runbook registra procedimento futuro condicionado à janela/gates, sem
  executá-lo. Faltam API/RBAC/UX, administração de quotas, insumos escaláveis e
  demais adapters, migração dos seis endpoints, escala/telemetria e aceite F5.
  Main/VM intactos; automação executiva/cron/PAR não iniciados.
- Compilação, `bash -n`, diff e hashes main21 conferidos. XMLs retidos em
  `.worktrees/test-env/`; schema98 preservado. Próxima implementação deve ligar
  administração/API/RBAC/UX e avançar os insumos nativos escaláveis, sem tomar
  a primeira família limitada a8MiB como entrega dos seis exports completos.

### Continuação F4 — API e UX dos jobs de exportação

- Provisionamento publicado em `a06c1b8`, só na feature. Novas rotas owner-bound
  para pedido explícito/lista/status/cancelamento/retirada/download, com RBAC,
  CSRF, quota e idempotência sem geração no HTTP. DTO limitado, paginação20+1,
  decimais exatos e erros sem SQL/credenciais. Corpo JSON2KiB/5s antes da
  admissão. HEAD metadata-only, Range recusado e GET prefetch/Content-Length,
  pin/lock e fechamento inclusive antes dos headers. Espera por lock de pin
  agora limitada; lock real de quota validado sem vazamento de slot.
- Modal Exportações CSV ligado ao link consolidado e ao menu, sem leitura na
  inicialização. Refresh/polling só metadados, pausa ao fechar/ocultar e não
  cancela job. Confirmar cancelar/remover só afeta o derivado. Retry após erro
  de rede reaproveita intenção, sem duplicar/renovar pedido; bigint não arredonda.
  CSS real revelou overflow com20 linhas, corrigido com tabela rolável interna.
- HTTP SQLite/PG25 aprovados/140,60s antes do timeout final dos pins;
  Chromium14 aprovados/15,00s em desktop/tablet/mobile e screenshot dummy
  inspecionado. Regressão auth/manutenção/contratos/jobs/runtime379 aprovados/
  4 skips/281,68s antes dos últimos ajustes de corpo/CSS/pin.
  Fechamento: HTTP/lifecycle58 aprovados/218,14s; não adoção de jobs internos2
  aprovados/10,35s; contratos finais207 aprovados/1,05s; Chromium final16
  aprovados/16,16s. Auditoria dos IDs:436 distintos,432 aprovações/4 skips,
  sem ausências/falhas, substituindo os casos anteriores pelas repetições
  finais. Cobertura COMPOSTA explícita, não uma execução única ou regressão
  global. Evidências e limitação ASGI do sandbox detalhadas no runbook.
- Apenas source-report possui adapter. Demais cinco e os seis CSVs diretos
  do servidor ainda pendentes. Teto8MiB/builder inteiro permanecem temporários;
  não declarar migração integral ou escala por esse fluxo pequeno. Falta CLI
  administrativa de quotas, insumos escaláveis, escala/regressão geral e F5.
  Sem ativação automática, main/VM/cloud ou início da automação executiva.
- Mensagens distinguem confirmação de pedido anterior expirado de geração nova;
  retry conhecido funciona com Root pausado e não faz fallback pesado quando
  desaparece a configuração. Compilação/diff/hashes main21 conferidos; schema98
  inalterado e artefatos de teste/screenshot retidos em `.worktrees/test-env/`.

### Continuação F4 — insumos escaláveis de source-report por COW privado

- Acrescentado packet allowlistado de metadata de source/wave ao ledger Root,
  com aliases SQL limitados e sem segredos. Entradas antigas exigem replay
  explícito; ausência de cobertura não vira zero nem consulta original.
- Implementado coordenador privado de captura por páginas sobre células/fatos
  já aplicados. Uma captura global limita fanout; preserva owner anterior,
  ausência de wave/célula, metadata, extremos temporais e contadores antes da
  sobrescrita. IDs baixos tardios, exclusão e reparent preservam membership do
  ponto inicial. Nenhuma leitura de objects/relatório JSON inteiro no produtor.
- Merge SQL recebe duas páginas previamente limitadas e respeita o collation
  do cursor. Dimensões irrelevantes avançam como trabalho pago, sem carregar
  seus corpos. Fronteira de células fixa por wave, inteiros exatos até127bits,
  hashes/ordinais/cadeia/EOF e leitor selado independente da geração posterior.
- Fases de fonte/wave pagam metadata fixa uma vez; candidatos de células são
  pagos individualmente. Há progresso com orçamento de uma entidade. Bytes
  de substr são admitidos para UTF-8 antes do driver, não confundidos com
  caracteres. Reservas são lógicas conservadoras, não medida de MVCC/disco.
- Savepoint isola falha de quota/orçamento/SQL da captura e permite o commit
  normal do Root. Aborto explícito libera a vaga de captura antiga/cancelada,
  preservando inputs/quota; não modifica certificado já selado.
- Este é um núcleo privado testado, NÃO ativação do novo produtor: tabelas
  somente em fixtures, sem migração/guardas/hook/agendamento. Próxima integração
  obrigatória: fase quieta antes do flush para começar; COW antes de células,
  ledger e fatos, com overhead reservado no orçamento real; lease/reserva do
  job; replay metadata; adapter/retirada dos inputs/guardas como um conjunto.
  Não conectar antes desse gate nem ampliar o GC v42 para esses dados globais.
- O adapter atual8MiB, o builder source-report de array inteiro e os seis
  endpoints CSV continuam pendentes de substituição. F4/F5 seguem abertos;
  sem promoção main, VM/cloud ou início da automação executiva.
- Evidências observadas: Root/integração + valores iniciais76 aprovados/63,44s;
  referência main21 + núcleo80 aprovados/1 skip/81,51s. Núcleo final após probe
  de EOF físico74 aprovados/1 skip/32,54s, substituindo os casos anteriores dos
  dois módulos novos, não somando rodadas. Skip SQLite de lock coberto no PG.
  Inclui corrupção/truncamento/linha extra, SQL inválido real com commit normal
  do Root e precisão acima de bigint. Hashes main21/compilação/diff conferidos;
  XMLs preservados. Não é prova de escala nem regressão global do repositório.
- Fechamento dos módulos novos após exigir os três checkpoints de fatos:
  78 aprovados/1 skip/34,11s (`prm-export-report-snapshot-coverage-final.xml`),
  substitui a rodada de74. Ausência/incompletude do índice é preparação antes
  de criar frame, não membership vazio inventado. Schema de produção segue98.
- Regressão ampliada438 aprovados/4 skips/1109,31s. Auditoria de identidades
  substituiu61 casos antigos dos novos módulos pelos79 finais e acrescentou8
  da main21:468 distintos,463 aprovações/5 skips, sem falhas/ausências. Cobertura
  COMPOSTA, não execução única/global nem baseline F5. Os5 skips são variantes
  SQLite de concorrência/locks aprovadas no PostgreSQL. Nenhum teste ficou
  vivo. Evidências em `.worktrees/test-env/`, preservando dados locais prévios.

### Continuação F4 — source-report incremental integrado, schema99

- Superado o limite de núcleo privado do checkpoint3082007: inputs COW agora
  instalados vazios pela migração99 e conectados ao Root, jobs/partes assinados,
  download com pins e retirada física/quota. Flag/storage/recursos seguem opt-in;
  não criar jobs nem executar backfill original no startup ou em GET.
- Migração adiciona15 guardas verificáveis e pede somente replay limitado de
  metadata source/wave nas duas posições do Root. Pacotes atuais não repetem;
  disabled/custom/parciais/futuros não são reparados/adotados silenciosamente.
  Contrato Root integra o ponto. Histórico1–98 e referência main21 preservados.
- Antes-imagens são escritas antes de células/ledger/fatos. Fanout derivado
  limitado8*n+1 (teto1000), mesmo deadline e16MiB compartilhados com o filho.
  Unidade quieta reservada para novo ponto evita starvation sob tráfego; não
  exigir inbox global vazio. Source nova sem packet espera, não vira zero.
  Se não for possível persistir fence, reverter transação derivada, não emitir
  snapshot sem prova; workers e transações originais continuam independentes.
- Novo adapter usa linhas seladas, sem relatório JSON inteiro/teto raw8MiB.
  Layout16 campos preservado, checkpoint privado v2 com cadeia e replay exato
  de intents. Formato antigo continua para jobs96 existentes; schema99 danificado
  não aciona fallback silencioso. Orçamentos mínimos de uma entidade progridem.
- Retirada nativa por páginas/PK composto, sem parse do corpo, com guarda de
  dono/tenant/scope, pins e ausência de todos os filhos antes de devolver quota.
  Corrigido adiamento indevido da limpeza de cancelados/falhos até o TTL futuro.
  Dados globais novos NÃO entram no GC v42; flags públicas não são promovidas.
- Evidências intermediárias: adapter14/16,05s; guardas+adapter24/25,79s;
  runtime+guardas22/47,01s; Root real SQLite/PG2/60,67s sob mudanças contínuas;
  grupo integrado42/137,34s; replay seletivo8/4,79s; HTTP autenticado2/14,33s.
  Rodadas se sobrepõem, não somar. Regressores finais ainda em execução.
- Builder JSON source-report inteiro, outros cinco adapters, seis URLs CSV
  diretas, CLI de quotas, telemetria PostgreSQL, escala/UX/F5 permanecem abertos.
  Main/VM/cloud intactas, sem iniciar automação executiva.
- Fechamento: regressão530 casos,525 aprovados/5 skips/1443,96s. Substituição
  por identidade com admissão30, fencing24, Root51 e Root real/nested2 finais:
  550 distintos,545 aprovações/5 skips, sem falhas/ausências. COMPOSTO, não
  execução única/global nem baseline F5; skips SQLite cobertos no PostgreSQL.
  Inclui API do novo formato e source nova aguardando packet; guardas inválidas,
  protocolo futuro e orçamento compartilhado; marker não vaza entre unidades
  na mesma transação. Manifesto99/compilação/diff/hashes main21 conferidos;
  XMLs preservados e nenhum teste vivo. Não fechar F4/F5 nem ativar em VM.

### Continuação F4 — administração de quotas/admissão por CLI

- Implementados `console-export-admin.py status/configure/enable/disable` e
  serviço administrativo local. Status read-only; confirmação explícita para
  mudanças, CAS opcional de revisão, valores exatos com sufixos binários.
  Primeira configuração disabled, sem schema/storage/job/cloud/backfill.
- Escritas entram na barreira de manutenção e respeitam ordem Root/configuração/
  recursos com timeouts. Não ativar flags públicas ou fazer reset de contadores.
  Disable funciona sem mount/chave, mantém binding/inputs/quota; também pausa
  processamento/retirada até reativação. Protocolos futuros não são adotados.
- Enable exige prontidão de Root/storage/guardas/share mínimo. Status não anuncia
  admissão durante manutenção. Reserva interna menor que frame é erro isolado
  de job, não ValueError derrubando o consolidador.
- Runbook contém comandos para a futura janela; não foram executados em VM.
  Limitação explícita: não há rotação/rebind por esta CLI. Schema99 inalterado.
  Testes CLI finais20 aprovados/1 skip/19,12s (lock PG real). Integração de
  runtime/API/storage138 casos:136 aprovados/2 skips/252,70s. Substituindo os16
  casos CLI iniciais pelos21 finais:143 casos distintos,140 aprovados/3 skips,
  sem falha/erro. Cobertura composta, não execução única/global nem aceite F5.
  Skips SQLite de locks/quota exercitados no PostgreSQL. XMLs preservados;
  nenhum teste vivo. Sem fechar F4/F5, atualizar main/VM ou iniciar automação.

### Continuação F4 — retirar o bypass HTTP do CSV consolidado da source

- A URL `.csv` direta passa a redirecionar para o pedido assíncrono explícito
  se os paths estiverem configurados ou o leitor desse escopo estiver promovido.
  GET não gera/admite job, lê snapshot inteiro, inventário ou waves; somente
  metadados pequenos. Ausência/falha/desabilitação não reativa caminho pesado.
  Barreira HTTP preexistente preservada, inclusive423 durante manutenção;
  operação curta encerrada ao retornar303, sem liberar CSV legado na manutenção.
- Entrada do modal espera autenticação e exige clique separado para gerar;
  refresh/abertura/reload não fazem POST. Inteiros grandes exatos, validação de
  parâmetros e reuso da chave após resposta perdida. Continua disponível a ação
  para retentar quando a configuração voltar, sem loop para a URL síncrona.
- Default-OFF conserva download/formato. Referência interna continua explícita,
  sem query de usuário para habilitar o bypass. Schema99 e limites mantidos.
- Revisão final:browser32/31,27s e API autenticada SQLite/PostgreSQL48/215,23s
  aprovados;80 casos distintos, sem skips/falhas/erros, não suíte global/F5.
  Captura390px inspecionada e XMLs finais preservados em `.worktrees/test-env/`.
  Falha anterior no teste de source inexistente era uso de OUTRO escopo não promovido;
  corrigido para validar a exclusão do próprio escopo promovido, sem ampliar o
  rollout nem alterar o comportamento default-OFF das demais sources. Últimos
  resultados substituem os anteriores, sem somar repetições. Compilação/diff
  conferidos; nenhum teste vivo. Retry após falha de configuração e resposta
  obsoleta de modal fechado/reaberto também cobertos.
- Apenas1/6 URLs grandes migrada. Builder source-report inteiro, outros cinco
  adapters/URLs, escala/telemetria e F5 seguem abertos. Sem main/VM/cloud/automação.

### Continuação F4 — relatório de source em publicações paginadas, schema100

- Root deixa de montar um array completo de waves para `ui/source-report`.
  Publica header limitado e linhas independentes em jobs internos por wave,
  usando somente células/ledger/extrema derivados limitados. Planejamento
  preservado por packet versionado. Não introduz outro consolidador.
- GET promovido: até20 waves, membership derivado indexado, cursor vinculado a
  source/tenant/geração e referência por linha. Falha fechada sem fallback,
  enqueue, COUNT/SUM ou inventário. Linhas pendentes mantêm último dado/STALE.
  LIVE_PUBLISHED_ROWS explícito; não confundir com o ponto congelado do CSV COW.
- Upgrade100 somente dois campos de controle e replay paginado de metadados de
  waves; não enumera objetos, promove flags ou admite exports. Novas provas de
  comparação completas por source/geração; aprovação antiga não ativa protocolo2.
  CLI preserva limites explícitos de referência, incluindo tempo/bytes.
- Resultado final COMPOSTO de API/Root/CLI source-report:45 distintos aprovados.
  Principal43 teve42 aprovações/1 asserção indevida contra o OFFSET0 do LIMIT
  SQLite. Os2 casos desse teste foram substituídos pelos2 corrigidos do overlay,
  mais2 novos de demote:41+4=45. Não alegar execução única toda verde. Overlay4
  em79,24s; principal43 em603,52s. Catálogo2002 waves e1000 prefixos Unicode de
  1024 caracteres sem truncamento cobertos, não baseline de milhões/multi-console.
- Migrações/compatibilidade91/658,45s e regressão atual painéis/COW/CSV retido/API
  nativa56/334,91s aprovados. CLI ampliada56/2,79s (9 sobrepostos aos45;47
  complementares). Sem skips/falhas pendentes neste recorte, não suíte global/F5.
  XMLs preservados em `.worktrees/test-env/`; compilação/diff/main21 conferidos;
  nenhum teste vivo. Limites repassados pela CLI e recusa de promoção parcial
  por prazo esgotado também verificados.
- Restore sem pedido: encoder já possui a exclusão necessária; testes SQL/Root/
  CSV confirmaram nos dois bancos, inclusive adicionar/remover o pedido depois.
  Falha intermediária era somente comparação textual de UTC SQLite; corrigida
  por normalização de instantes, sem alterar regra operacional. Demote por
  source agora prevalece sobre uma flag global herdada, sem afetar outras.
- Permanecem cinco adapters/URLs grandes, catálogos restantes, escala,
  telemetria, mounts reais e F5. Nenhuma mudança em main/VM/cloud/automação.
  Incluir na auditoria de retenção a retirada limitada das provas `sr2:` de
  gerações substituídas; não confundir o journal administrativo com snapshots
  de exportação nem removê-lo na leitura HTTP.

### Continuação F4 — insumos privados de inventário e revisão dos originais

- Implementado marcador transacional barato por identidade em oito categorias
  necessárias aos CSVs restantes. Preparo explícito e pago; dois metadados
  vazios não instalam hooks nem ativam controle. Triggers só trocam UUID, sem
  copiar Text/chaves. Rollback, exclusão/reinserção, PK move e IDs baixos cobertos.
- Corpo/estado/eventos/colunas dos guardas são conferidos; protocolo futuro,
  customização, ausência ou desabilitação não são reparados/adotados. Extensão
  preserva tracking. Mesmo prazo SQL e rollback de DDL parcial; prioridade do
  writer real perante a preparação. Não conceder privilégios automaticamente.
- Header original por PK preserva todos os campos escalares dos inventários,
  incluindo chaves e valores nullable/históricos, e só tamanhos para tags/metadata.
  Stamp + valores no mesmo SELECT, strings limitadas antes do driver e packet
  até64KiB. Não carregar corpos para calcular o tamanho ou fingir arquivo vazio.
- Ainda privado: sem import/hook do Root, migração, CLI, UI, URL, quota/job ou
  ativação. Schema100 permanece. NÃO é snapshot ou certificado de inventário/EOF.
- Próximo fechamento necessário: acoplar stamp ao ponto aplicado do Root,
  normalizar/reter textos lossless por unidades, congelar membership/preimages,
  integrar os cinco adapters/URLs e ciclo de quotas/retirada física. Não resolver
  milhões de chaves elevando limite do frame JSON nem descartando metadados.
- Final único149 casos:146 aprovados/3 skips/50,56s, sem falha/erro. Skips são
  somente variantes SQLite de três contratos PostgreSQL, exercitados no PG:
  definição de função habilitada, contenção DDL e buffers de campo TOAST2MiB.
  Inclui codecs CSV existentes; não é teste end-to-end dos cinco adapters ou
  suíte global/F5. Corrigidos consumo de CursorResult e tipo `version_id` de
  fixture em rodadas anteriores, substituídas por essa execução final.
- Header nativo com metadata JSON2MiB devolveu tamanho exato, buffers dentro da
  margem fixa de16 blocos sobre o caso pequeno. Não inferir disso captura de
  Texts ou baseline de milhões. XML `prm-export-inventory-originals-final.xml`
  preservado em `.worktrees/test-env/`; compilação/diff conferidos, sem testes
  vivos. Sem main/VM/cloud/automação e sem habilitar os novos helpers no runtime.

### Continuação F4 — captura durável em blocos compactos, ainda privada

- Implementado lote original de até64 PKs, snapshot por registro com stamp,
  escalares e textos pequenos completos no mesmo SQL. CASE impede carregar
  textos maiores que32KiB no driver; eles e IDs ausentes ficam explícitos para
  tratamento, sem avanço silencioso de cursor ou substituição por vazio.
- Codec compacto + diretório de inputs por job: blocos imutáveis até1MiB,
  checksum, prefixo aceito e IDs restantes. Quota real de input, lease, source,
  ordinal e recursos habilitados exigidos. Retry de resposta perdida retoma o
  bloco antigo sem nova leitura/cobrança. Não cria ponto nem muda job para READY.
- Guarda DB verifica mutações; exclusão física paginada só com job terminal e
  reserva RETIRING. Não libera quota global, outputs ou pins de download; sua
  integração ao lifecycle ainda é obrigatória. Pausa de recursos inclui cleanup.
  Captura/retirada com quantum1 verificadas; nunca criar um arquivo/fragmento
  permanente por cada pequeno campo de cada um dos milhões de objetos.
- Leitor nativo de fragmentos mantém fence por versão/source e não declara EOF
  completo. Custo PostgreSQL UTF8/TOAST não pode ser tratado como só tamanho do
  fragmento: reserva conservadora de dois campos inteiros mais output e prazo
  comum. Admissão que não caiba é explícita, sem truncar ou aumentar teto Root.
- Solicitada ao operador a expectativa de tamanho de células individuais
  metadata/tags/error/message. Não confundir tamanho TB/PB do bucket com uma
  célula. Política/provedor para textos enormes permanece pendente, não decidir
  um limite de negócio permanente por conveniência de teste.
- Sem Root hook/migração/URL/adapter/CLI ou ativação; schema100. Faltam stamp
  aplicado, fila durável de mudanças desses campos, membership/COW/índice por
  registro, streaming durável, Source/Project metadata e cinco serializers/URLs,
  ponto+EOF e lifecycle completo. Não apresentar blocos capturados como CSV
  pronto ou inventário integral. Sem main/VM/cloud/automação.
- Testes finais192 casos:189 aprovados/3 skips/80,43s, sem falhas/erros. Skips
  somente SQLite de contratos exercitados no PostgreSQL. Rollback externo,
  recursos desabilitados e protocolo futuro durante GC também cobertos. XML
  `prm-export-object-inputs-final.xml` preservado localmente. Não é suíte global,
  baseline de escala ou aceite F5; não ativar os novos helpers por esse resultado.

### Continuação F4 — stamp no ponto aplicado e replay limitado pelo Root

- Root preparado seleciona stamp e dados nativos no mesmo SQL e conserva a
  revisão no ledger. As oito categorias estão cobertas, inclusive mudanças só
  de texto; não reler head depois do SELECT nem duplicar Texts no ledger.
- Captura canônica existente já notifica alterações desses campos. Reutilizada
  a mesma outbox/aplicação, sem novo consolidador. Ausência/preparo inválido não
  repara guarda, certifica ZERO ou bloqueia a consolidação numérica; leitor de
  fences exige guardas válidos. Packets anteriores continuam sem stamp.
- Leitura privada por até32 PKs derivados, byte admission antes do driver,
  orçamento/prazo comum, distinção entre ID ausente e packet sem stamp. Sem
  originais, agregação ou enfileiramento por leitura. Dentro da unidade Root,
  fronteira suja não rebatiza ledger novo com versão antiga do controle.
- Replay EXPLÍCITO/pago para IDs determinados pela mesma fila Root; namespace
  físico atual, preservando inbox canônica e metadados da coalescência. Não
  enumera inventário, altera domínio/baseline, gera artefato ou confirma captura.
  Nenhuma nova CLI/URL ou admissão automática foi habilitada.
- Cinco tabelas globais privadas de versões/blocks foram verificadas fora da
  allowlist GC42, que recusa resolvê-las como alvo. Não há necessidade de
  acrescentá-las ao GC de namespace. Lifecycle próprio/retenção continuam
  pendentes; schema100 e políticas históricas de GC permanecem inalterados.
- Ainda faltam a integração do fence à captura completa, membership/preimages,
  retenção e streaming de textos, metadata source/projeto, cinco adapters/URLs,
  ponto+EOF, lifecycle/quotas e validação integral/escala/F5. Não promover main
  ou atualizar VM/cloud por esse recorte.
- Confirmação final71 casos:70 aprovados/1 skip/385,68s. Coexistência real com
  CSV source-report/COW:2 aprovados/51,73s. Regressão ampliada289 casos:
  285 aprovados/4 skips/379,68s, incluindo100k objetos/dez leitores sem queries
  de inventário nas leituras. Há48 casos de admissão sobrepostos; não somar como
  testes únicos ou execução única. Skips são SQLite de contratos exercitados no
  PostgreSQL. Metadados opcionais danificados não impediram aplicação numérica.
- XMLs finais `prm-original-applied-final.xml`,
  `prm-original-report-coexistence.xml` e
  `prm-original-root-regression-confirmed.xml` preservados localmente; compilação
  e diff conferidos, sem testes vivos. Correções de fixture/assertions em rodadas
  intermediárias registradas no runbook; última evidência as substitui. Não é
  suíte global, baseline de milhões, teste físico de storage ou aceite F5.

### Continuação F4 — materialização coerente do inventário antes do ponto final

- Implementado coordenador privado que retém blocos completos e reconcilia
  stamps antes de escolher a fronteira. Seed usa índice derivado de membership,
  com teto finito; Root observa mudanças inclusive abaixo do cursor e exclusão
  anterior à primeira captura. Sem inventário nativo, agregação ou outro worker.
- Namespace/geração/contrato vinculados. Conferência/replay pelo mesmo Root;
  freeze somente quando completo/sem pendentes, depois ordenação/selagem com
  cadeia+EOF. Inputs congelados não dependem de originais ou da geração atual.
  Quantum1, rollback, restart/reabertura e quota conjunta mapa+blocos cobertos.
- Guardas cruzados protegem mapa, corpos e quota; índices/uniques/PKs conferidos,
  sem reparo implícito. Fila parcial literal mostrou índice ordenado em plano
  genérico real PostgreSQL com10k registros/um pendente, sem Sort/Seq Scan.
- Hook Root antes do flush integrado, sem admissão automática. Capturas de
  inventário e source-report se excluem. Quota insuficiente interrompe só a
  captura conhecida, preservando a consolidação numérica. Campos maiores que
  o inline continuam pendentes explícitos, sem ponto incompleto ou dado vazio.
- Retirada privada de inputs é terminal/fenced, limitada e não libera quota
  global/outputs/pins. Três tabelas globais fora do GC42. Nenhuma migração,
  CLI, URL/adapter registrado ou ativação foi acrescentada; schema100 permanece.
- Próximo: provedor de textos/saída durável que empacote partes através de várias
  unidades (não um arquivo por poucas linhas), adapter/URL e lifecycle completo.
  Projeto exige roster/meta e fronteira comum; não combinar versões de sources
  como se fossem um snapshot coerente. Demais conjuntos, auditoria global,
  escala/montagens/UX/F5 seguem abertos. Sem main/VM/cloud/automação.
- Evidência final composta: snapshot/Root45 casos,44 aprovados/1 skip/178,00s;
  regressão143 casos,142 aprovados/1 skip/173,99s; integração/coexistência Root30
  aprovados/535,40s. Há37 casos de snapshot e6 de integração sobrepostos; não
  somar repetições nem alegar execução única/global. Confirmação substitui os
  casos anteriores após fence de contrato; skip apenas SQLite de plano PG.
- XMLs `prm-inventory-materialization-confirmed.xml`,
  `prm-inventory-materialization-regression-final.xml` e
  `prm-inventory-materialization-root-final.xml` preservados localmente.
  Compilação/diff conferidos, sem teste vivo. Corrigida a verificação PG de
  collation para ignorar limites inferiores distintos de arrays de catálogo.
  Escala/armazenamento físico, download/artefatos completos e F5 não encerrados.

### Continuação F4 — CSV de inventário e acumulador durável de saída

- Adapter privado produz as14 colunas/formato do inventário legado a partir do
  ponto SEALED. Preserva bytes inteiros, Unicode/aspas/newlines e valores vazios;
  inventário vazio completo continua com cabeçalho. Não relê os originais.
- Acumulador junta várias unidades Root antes de publicar uma parte de até1MiB;
  chunks SQL de16KiB + cauda append-only, sem arquivo por linha ou BLOB de1MiB
  regravado a cada fragmento. Leitura e montagem/hash ocorrem em unidades
  separadas (PACKED), evitando retry sem progresso no limite do orçamento.
- Intent precisa estar commitado antes de criar/escrever arquivos. Confirmação,
  checkpoint e esvaziamento do spool são atômicos; perda de resposta após fsync
  retoma a mesma parte. READY exige spool vazio/DONE + cadeia/EOF dos inputs.
- Reserva de input inclui staging, além de mapa/blocos retidos. Sem espaço de
  admissão, erro explícito; não truncar, criar ponto parcial ou aumentar quota.
  Contabilidade lógica não representa bytes físicos/bloat/WAL do PostgreSQL.
- Guardas conhecidas validam vínculos, crescimento append-only, selagem e quota
  de saída; cancelamento impede append. Guarda desabilitada não é reparada.
  Cleanup privado terminal/RETIRING por páginas, quantum1, sem liberar reservas
  globais, inputs, outputs ou pins. Tabelas fora do GC42 de namespace.
- Evidência final composta: CSV37 aprovados/188,76s; admissão6 aprovados/26,06s
  (quatro sobrepostos); confronto final com serializer real/Root2 aprovados/
  42,74s. Regressão308 casos,303 aprovados/5 skips/467,60s, sem falhas/erros.
  Skips são variantes SQLite de contratos PostgreSQL. Corrigidas duas fixtures
  antigas: tamanho efetivo do Unicode após normalização e preparo do journal99
  no teste Root/manutenção. Sem relaxar invariantes nem mudar produção legada.
  XMLs `prm-inventory-csv-final.xml`, `prm-inventory-csv-admission.xml`,
  `prm-inventory-csv-root-final.xml` e `prm-inventory-csv-regression-final.xml`
  preservados localmente. Não somar repetições nem alegar execução única/global.
  Compilação/diff conferidos; nenhum teste vivo. Não encerra escala/UX/F5.
- Nenhuma migração/dispatcher/URL/ativação foi alterada; schema100. Ainda faltam
  streaming de células grandes, lifecycle integrado e inscrição/URL de inventário,
  outros quatro conjuntos/exportadores, regressão/escala/UX/F5. Não atualizar
  main/VM/cloud nem iniciar automação executiva por esta entrega parcial.

### Continuação F4 — lifecycle integrado de inventário, sem admissão pública

- Reutilizado o lifecycle existente de intents, partes/diretório, pins e flock
  dos downloads. Novos estágios SPOOL e INVENTORY_INPUTS retiram acumulador e
  mapa/blocos congelados antes de FINALIZE. Sem segundo GC, worker ou deleção
  recursiva; apenas dados gerados e IDs/descritores conhecidos.
- Wrapper exige contexto ativo, orçamento/prazo compartilhado e ordem de locks
  Root → recursos → job. Preflight confere protocolos/guardas/owner/source/quota
  e não relê inventário original ou os corpos de1MiB dos inputs para excluí-los.
- Finalização verifica também famílias opcionais de inventário/spool: ausentes
  em instalações históricas, ou integralmente preparadas/conhecidas e sem dados
  do job. Versão/guarda/schema desconhecidos mantêm a reserva; não instalar ou
  reparar por limpeza. Readiness dos blocos ganhou verificação de colunas/PKs
  e protocolo inteiro estrito para não adotar schema futuro com marker antigo.
- Cancelamento/expiração antes da captura, durante captura, após freeze/bind,
  staging, intent e publicação usam o mesmo fluxo paginado. Pins de leitores
  vivos protegem dados mesmo depois do TTL; rollback após unlink/remoção SQL
  mantém intent retomável. Quota só retorna após ausência física comprovada.
  Captura pendente de streaming/owner sem blocos também pode ser retirada;
  troca de geração ativa não impede limpar um job antigo de inputs globais.
- Evidência final composta: lifecycle/compatibilidade/migração84 aprovados/
  462,74s; streaming pendente/troca de geração4 aprovados/28,55s; inputs/snapshot/
  CSV104 casos,103 aprovados/1 skip/285,08s; nativo/HTTP28 aprovados/62,88s.
  Sem falhas/erros; skip só plano genérico PG na variante SQLite. Ensaios
  iniciais34/40 e o primeiro complemento de streaming são sobrepostos e
  substituídos; não somar repetições como uma execução única ou suíte global.
  XMLs `prm-inventory-lifecycle-confirmed.xml`,
  `prm-inventory-lifecycle-boundaries.xml`, `prm-inventory-lifecycle-inputs.xml` e
  `prm-inventory-lifecycle-native-report.xml` preservados localmente. Compilação/
  diff conferidos; nenhum teste vivo. Não encerra escala/armazenamento/UX/F5.
- Informe periódico em275397s: aproximadamente90% estimados do código, sem
  previsão confiável. Integrações/exportações restantes, escala e UX/F5 ainda
  pendentes. Sem mudança de main/VM/cloud ou início da automação executiva.
- Não habilita dispatcher de geração/ADAPTERS, migração, URL ou configuração
  automática. Schema100 preservado; preparo dos inputs continua explícito e
  privado. Ainda faltam streaming de células grandes, geração pública completa
  de inventário e outros quatro exportadores, ensaios gerais e aceite F5.

### Continuação F4 — geração privada de inventário pelo próprio Root

- O filho existente agora executa o fluxo inteiro de um job de inventário
  explicitamente preparado: captura/replay/freeze/selagem, bind, staging,
  intent/publicação e assinatura. Uma fase por unidade, lease liberada ao
  terminar, orçamento/prazo e fila justa existentes; não cria outro worker.
- `INTERNAL_ADAPTERS` é privado e distinto de `ADAPTERS`, que continua somente
  source-report para capabilities/admissão HTTP. Exige store com identidade,
  schemas/guardas previamente preparados e vínculos de owner/source/quota.
  Não instala, não adota formato antigo nem permite misturar inputs JSON/COW.
- Fonte nova ainda sem packet aplicado aguarda a mesma fila Root, com uma
  consulta PK de existência somente para distinguir preparação de exclusão.
  Captura usa turnos quietos; inputs já congelados não reservam mais esse turno.
  Protocolo futuro fica em quarentena, sem falhar/rebatizar o job conhecido.
- Campo fora do inline permanece PREPARING sem ponto/artefato e com wait_code
  explícito STREAM_REQUIRED/backoff. Revisão suportada retoma o mesmo job;
  cancelamento/limpeza continuam possíveis. Não é streaming de células grandes
  implementado nem autorização para estabelecer um limite permanente.
- Corrigida a interação entre relógio de retry e turno lógico reservado: os
  três códigos de fronteira Root permanecem imediatamente elegíveis na fila
  justa. Backoff por relógio podia fazê-los perder repetidamente o turno sob
  tráfego rápido. Espaço, guardas, writer ocupado e streaming mantêm backoff.
  Não elevou orçamento ou teto de iterações do teste real que reproduziu o caso.
- Corrigido o preparo do teste SQLite de rollback para usar o BEGIN físico de
  `projection_transaction`, igual ao consume real. SAVEPOINT externo sem esse
  BEGIN não representa a transação produtiva e podia confirmar antes do rollback.
- Confirmação final: fila/inventário/Root real24 aprovados/330,83s; regressão de
  nativo/recursos/API107 casos,105 aprovados/2 skips/277,78s, sem falhas/erros.
  Skips são testes PG de lock/concorrência na variante SQLite. Cinco casos
  focados são sobrepostos/substituídos, não somar. XMLs
  `prm-inventory-runtime-final-confirmed.xml` e
  `prm-inventory-runtime-regression-final.xml` preservados localmente.
  Compilação/diff conferidos; nenhum teste vivo. Não é suíte global ou aceite F5.
- Schema100, CLI, URLs e defaults preservados; sem main/VM/cloud/automação. Ainda
  faltam provedor/encoder de células grandes, preparo/admissão pública e política
  de quotas para inventários de milhões, outros quatro exportadores e F5.

### Decisão aprovada — estratégia de escala dos CSVs detalhados (2026-12-06)

- Auditoria do código/defaults identificou piso teórico incompatível com tratar
  o desenho privado atual como pronto para sources grandes: seed de16 registros
  por unidade e intervalo mínimo250ms significam478.396 unidades/~33,2h só para
  percorrer7.654.322 objetos. Captura, validação, selagem, geração, I/O e contenção
  ainda não estão nesse piso; não é benchmark de VM nem previsão de duração real.
- Apresentada escolha ao operador: (A, recomendado) exportador dedicado somente
  leitura com snapshot consistente PostgreSQL e limites próprios, reutilizando
  artefatos/quotas/maintenance/downloads; ou (B) reprojetar lotes/estágios/inputs
  na mesma fila Root para escala. O operador aprovou explicitamente a opção A:
  "Exportador somente leitura separado (recomendado)".
- Na opção A, o CSV detalhado usa referência própria de snapshot do banco, não
  deve alegar o ponto aplicado Root. Executivo/automação continuam integralmente
  nos modelos persistidos, sem segundo consolidador de indicadores. Perda de
  snapshot em update/reboot/queda reinicia a tentativa parcial; CSV concluído
  permanece protegido. Essa mudança de retomada exige decisão explícita.
- Implementar a opção A para inventários de source/projeto, manifesto, tarefas
  e eventos. O protótipo privado Root não será promovido como solução de escala;
  artefatos existentes e sua limpeza continuam compatíveis. Relatório nativo de
  source, executivo e sua futura automação não ganham outro consolidador.
- O executor terá conexão de leitura separada, snapshot REPEATABLE READ READ
  ONLY, limites próprios e acompanhamento pelo protocolo de manutenção. Estado,
  journal e artefatos usam conexões de controle distintas: a conexão de snapshot
  não recebe DDL/DML. Proveniência e tentativa devem ser explícitas/versionadas.
- Perda da conexão/processo encerra a tentativa: não retomar seu cursor contra
  outro snapshot. Retirar os parciais com fencing/quotas antes de uma nova
  tentativa. CSVs READY assinados e downloads vivos permanecem protegidos.
- Não aumentar quotas/cadência Root unilateralmente ou ativar o inventário
  público para contornar o problema. Escopo integral, demais exportadores e
  gates F5/automação permanecem. A decisão desbloqueia o desenho, não comprova
  implementação, baseline de escala ou aceite. Desenvolvimento somente na
  feature/console-persisted-read-models; sem main/VM/cloud nesta etapa.

### Continuação F4 — fronteira privada do snapshot PostgreSQL dedicado

- Implementada a primitiva privada `console_export_pg_snapshot`: uma conexão
  de dados REPEATABLE READ READ ONLY, de uso único, separada das transações de
  controle. Proveniência própria com tentativa, hash do snapshot, PID/início do
  backend e instante observado; não reutiliza nem finge um ponto aplicado Root.
- Admissão e manutenção serializam na linha de controle existente. Registra
  operação durável antes da leitura; verifica manutenção e geração em novas
  transações entre lotes. Não instala/repara tabelas ou singleton ausentes.
  Rollback/fechamento do snapshot precedem a confirmação de repouso. Conexão
  perdida sem confirmação ou falha ao confirmar mantêm a operação registrada;
  não expirar por heartbeat nem reconectar silenciosamente na mesma tentativa.
- Limites locais de SQL/lock/idle e duração total; cursor servidor com lotes
  limitados, paralelismo de consulta desabilitado e work_mem local de4MB.
  Esses controles não são uma prova de limite global de RAM/CPU/I/O e ainda
  precisam do executor/supervisor com sua configuração operacional própria.
- Provedor privado de overflow `console_export_pg_cells` lê comprimentos e
  flag de quoting como escalares e transporta Text em fragmentos de8192
  caracteres no MESMO snapshot, inclusive ao lado de um cursor de linhas aberto.
  Preserva bytes UTF-8 e QUOTE_MINIMAL/LF do contrato legado, sem carregar a
  célula inteira no Python ou duplicá-la nos inputs Root. PostgreSQL pode ler/
  detoastar o original para comprimentos/substring; não alegar custo constante
  ou memória limitada no servidor. A via comum em lotes ainda será integrada;
  não executar uma consulta de metadados por célula de cada linha normal.
- Evidência local final conjunta:74 aprovados/83,70s em snapshot, overflow e
  regressão de manutenção, incluindo uma célula nativa acima de2MiB, verificada
  por hash incremental. Quatro avisos FastAPI preexistentes, sem falhas/erros.
  XML `prm-pg-snapshot-confirmed-final.xml` em `.worktrees/test-env/`.
  Rodadas58/45 anteriores são sobrepostas/substituídas, não somar. Uma rodada
  intermediária reproduziu reutilização de id() de conexões já coletadas no
  observador de teste; corrigido retendo/comparando os objetos de conexão,
  sem relaxar a proibição de DML/commit na conexão de dados. Compilação/diff
  conferidos; nenhum teste vivo. Não é suíte global, escala de milhões ou F5.
- Ainda não é um exportador completo ou habilitável: faltam journal/fencing e
  supervisão durável das tentativas, comprovação de backend antigo encerrado,
  retirada de parciais antes do reinício, integração ao artifact/quota/lifecycle,
  provedores dos cinco tipos, executor/processo, migração/admissão/URLs/UX e F5.
  Fonte/relatório executivo existentes inalterados; schema100 e capabilities
  públicas preservados. Nenhum main/VM/cloud/cron/PAR/automação executiva.

### Continuação F4 — journal e reinício seguro das tentativas nativas

- Nova família privada `console_export_pg_attempts`, de preparo explícito,
  registra um job estável, epoch/identidade de tentativa, operação de manutenção,
  proveniência e checkpoint de limpeza. Não há cursor nativo durável/reutilizável.
  Uma nova tentativa só pode iniciar quando o parcial anterior estiver vazio.
- Descritor de ponto nativo protocol2 é distinto do ponto Root protocol1;
  envelope de jobs/parts/assinaturas existente permanece compatível. As cinco
  categorias detalhadas compartilham artefatos/limites/assinatura, não outro
  consolidador executivo. O journal genérico não implementa seus cinco CSVs.
- Registro da operação e vínculo da tentativa são atômicos. A conexão READ ONLY
  mantém um advisory lock transacional por job; antes de entregar o snapshot ao
  provedor, confirma o ponto em outra conexão sob a reserva/lease vigente. Uma
  abertura atrasada após fencing é rejeitada antes de ler os originais.
- O verifier compara também o testemunho do ponto mantido pelo leitor vivo,
  PID/início do backend e lock conhecido. Alterar coerentemente os dois registros
  de proveniência no banco não substitui o snapshot observado. Para limpar,
  primeiro confirma o fencing em transação anterior e obtém o lock transacional:
  isso comprova o fim do snapshot, não necessariamente a morte de um backend
  ocioso que pode voltar ao pool. Lease vencida/heartbeat ausente não bastam.
- Limpeza paginada reutiliza intents/parts/diretório seguros; plano de remoção
  do diretório precisa estar confirmado. Rollback após unlink/remoção SQL é
  retomável. Só então zera ponto/checkpoint/chain do job e o recoloca PREPARING;
  mantém quota inteira reservada, mesmo quando a tentativa não escreveu bytes.
  Jobs cancelados/expirados não são recolocados na fila. READY não é reiniciado.
- Pins de download, inclusive expirados, e flock vivo protegem arquivos. CSV
  vazio válido usa diretório/lock seguro sem criar parte de zero bytes; download
  trata EOF vazio sem StopIteration. Não adota partes/entradas desconhecidas.
- Root não executa nem reserva turno quieto para jobs desse journal. Retenção
  Root mantém o accounting enquanto o journal nativo existir: integração final
  de retirada terminal/crédito da quota ainda pendente, sem habilitação pública.
  Metadados HTTP/UX diferenciam snapshot PostgreSQL de versão Root; adaptador
  ainda indisponível não anuncia link de download. Não há migração automática.
- Permanecem pendentes executor/dispatcher, recuperação automática, liberação
  terminal integrada, política de recursos operacionais, provedores em lotes dos
  cinco CSVs, migração/CLI/admissão/URLs e escala/UX/F5. Schema100 mantido, somente
  feature, sem main/VM/cloud/automação executiva.
- Confirmação final: journal/armazenamento104 aprovados/77,91s; integração de
  nativo/snapshot/células/store/lifecycle/HTTP228 aprovados/538,51s; regressão
  compartilhada260 casos,256 aprovados/4 skips/1038,56s; fronteiras Root reais
  e privadas4 aprovados/204,28s; modal Chromium33 aprovados/39,33s. Suítes são
  sobrepostas, não somar como testes distintos. Skips apenas contratos PG na
  variante SQLite. Quatro avisos FastAPI preexistentes nas suítes de backend.
  Compilação/diff conferidos; nenhum processo de teste vivo. Não é suíte global,
  baseline de milhões/armazenamento físico ou aceite F5.
- Evidência em `.worktrees/test-env/`: `prm-pg-attempts-journal-store-final.xml`,
  `prm-pg-attempts-final-confirmed.xml`, `prm-pg-attempts-shared-regression.xml`,
  `prm-pg-attempts-root-regression.xml`, `prm-pg-attempts-browser-confirmed.xml`.
  Complemento do finalizador3 aprovados/10,61s
  (`prm-pg-attempts-finalizer-confirmed.xml`): nem ausência do journal autoriza
  o Root a creditar quota de um ponto nativo ainda não suportado pela retenção.
  Os complementos de corrupção/turno quieto são sobrepostos. A seleção inicial
  com -k não exercitou os casos Root antigos; os quatro nós explícitos acima
  confirmam a regressão real. Chromium usou dependências locais já existentes
  em /tmp, substituindo a primeira execução sem Playwright, que só pulou casos.
- Ensaios intermediários descobriram dois casos de artefatos vazios: EOF de
  download não pode propagar StopIteration; diretório criado antes de uma
  verificação falhar pode ainda não ter .writer. Foram corrigidos com namespace
  vazio/lock seguro e probe que só reconhece marker conhecido SEM outros arquivos.
  Bytes/entradas desconhecidos continuam preservados. O testemunho nativo agora
  bloqueia publicação quando a proveniência persistida foi alterada em conjunto.

### Continuação F4 — cinco CSVs reais e executor de artefatos nativos

- Provedores privados de inventário source/projeto, manifesto, tarefas e eventos
  agora usam o MESMO snapshot READ ONLY. Comparam bytes com as rotas legadas reais,
  preservando colunas/ordem/datas/nulls, destino congelado, revisões e manifesto
  salvo. Prefixos Unicode seguem normalização/sort/dedup e rejeitam sobreposição.
- Via comum: cursor servidor, teto próprio de128 linhas e projeções de texto
  limitadas. Só overflow consulta fragmentos; sem query por célula de cada linha
  normal, sem lista integral de objetos/sources e sem copiar insumos ao Root.
  Projeções mínimas não importam web app/SDKs nem instalam tabelas. Snapshot só
  permite ao provedor reduzir o lote configurado, nunca ampliá-lo.
- Executor privado gera um job explicitamente inscrito. Slot na transação de
  dados limita a um leitor real; verifica headroom/identidade/reserva e publica
  partes até1MiB a partir de fragmentos até64KiB. Plano confirmado precede o
  arquivo; EOF natural/counters/proveniência/lease precedem READY assinado.
  Artefato vazio é válido. Checagem local por fragmento não faz consultas/locks
  de schema por linha; barreira completa permanece nas fronteiras e no pacing.
- Pacing próprio de16MiB/s e esperas até50ms não são um limite físico global de
  CPU/RAM/I/O. Ainda falta launcher independente/configuração operacional.
  Interrupção cerca o parcial, conserva quota e não muda de snapshot nesta
  chamada. Escopo removido/prefixo inválido/saída excedida falham terminalmente.
  Cancelamento nunca vira READY/requeue. Nenhum restore é solicitado.
- Confirmação conjunta151 aprovados/296,01s; XML
  `.worktrees/test-env/prm-pg-providers-worker-confirmed.xml`. Sem erros/skips,
  quatro avisos FastAPI preexistentes. Rodadas90/13 são sobrepostas. A rodada
  interrompida não é evidência global; falha reproduzida era colisão de IDs da
  fixture, anterior ao executor, corrigida com IDs explícitos. Compilação/diff
  conferidos. Não comprova escala de milhões, baseline físico ou F5.
- Permanecem pendentes retenção terminal/crédito de quota, supervisor/dispatcher,
  launcher, migração/CLI/admissão/URLs/UX e auditoria dos demais leitores/F5.
  Schema100 e capabilities públicas mantidos; apenas feature. Patches urgentes
  de interface solicitados pelo operador foram isolados na main, sem misturar
  esta refatoração. Nenhuma VM/cloud/automação executiva foi executada.
- Relato periódico emitido ao acumulado280840s: aproximadamente90% técnico,
  estimativo, sem ETA confiável; próximo marco de90min em286240s. O trabalho
  permanece ativo e o aceite integral não foi alegado.

### Continuação F4 — retenção terminal nativa e base canônica main22

- Implementada a primitiva privada de retenção PostgreSQL: cancels/falhas/TTL
  cercam o job e reutilizam o journal para provar encerramento do snapshot e
  retirar uma parte por transação. Diretório validado/intenção confirmada/remoção
  precedem STOPPED/FINALIZE; crédito global e do proprietário só ocorre depois,
  no tail SQL compartilhado com o finalizador Root. Não há crédito por timeout,
  importação de dados conflitantes ou nova tentativa implícita.
- READY sem pedido/expiração continua preservado. Pin expirado e flock de leitor
  vivo impedem a retirada; arquivo desconhecido/corrupção/identidade divergente
  e schema futuro/parcial conservam quota. Repetição e rollback após exclusão
  física são idempotentes, mantendo comprovantes. O Root continua sem autoridade
  para limpar/creditar os jobs nativos. Não houve nova migração/capability/URL.
- A fase divide um deadline lógico próprio de2s entre todas as consultas e a
  confirmação após filesystem. Rollbacks de savepoints não ficam sujeitos ao
  orçamento já esgotado. Não é limite físico de I/O: exclusão física tardia,
  sem commit, será reavaliada pela intenção conhecida. Supervisor/admissão no
  protocolo de manutenção, seleção automática, launcher/cgroups/configuração,
  migração/CLI/admissão/URLs dos cinco CSVs, escala e gates F5 seguem pendentes.
- Rodadas intermediárias locais29/39 aprovadas são sobrepostas e anteriores ao
  fechamento do deadline. Regressão selecionada dos finalizadores Root de
  relatório/inventário:18 aprovados/113,37s, sem skips/erros,62 casos fora dessa
  seleção; XML `.worktrees/test-env/prm-pg-retention-root-regression.xml`.
  Confirmação conjunta de retenção/journal/executor:107 aprovados/387,25s,
  sem erros/skips, XML `.worktrees/test-env/prm-pg-retention-confirmed.xml`.
  Inclui deadline de catálogo, recuperação de savepoint após exclusão física
  tardia, orçamento inválido, cinco tipos CSV, cancelamento e schema conflitante.
  Compilação/diff conferidos; nenhum desses processos continua em execução.
  Quatro avisos FastAPI preexistentes por suíte. Não é suíte global, baseline
  físico de milhões de objetos ou aceite F5.
- Patches urgentes autorizados pelo operador foram isolados e publicados na
  main: `77b5972` (indicadores animados) e `c18d36e` (permanência/dispensa de waves
  concluídas, migração22). Nenhum PRM foi levado à main. A base canônica agora
  contém uma revisão22 DIFERENTE da experimental22 desta feature. O preflight
  estrito atual não pode ser relaxado/relabelado para ocultar essa colisão.
  Incorporar a base real main22, preservar comprovantes e testar o caminho de
  upgrade é uma pendência explícita anterior à promoção/F5. A nova tela também
  deve entrar na auditoria dos leitores da console; ela ainda usa agregação
  operacional local na main, não uma leitura PRM pronta.

### Continuação F3/F4 — convergência main22 e monitor histórico persistido

- Integrados na feature os patches autorizados da main até `c18d36e`, sem
  publicar PRM na main. Preservados o modal de exportações e os demais leitores
  da feature. A migração privada passa a101: reconhece as DUAS descrições/hashes
  exatas de22, preserva recibos existentes e rejeita histórico misto/desconhecido
  antes de DDL/normalização. Só checksum nulo conhecido é normalizado com a
  descrição original, sem relabeling. Experimento antigo em20 continua recusado.
- Caminhos reais main21+delta main22 congelado e feature100 conhecidos foram
  ensaiados em SQLite/PostgreSQL. Domínio e dispensa de wave concluída não são
  reescritos. A main22 instala a fundação antes das dependências de23; feature100
  recebe o campo aditivo e101. Tipo/nullability incompatível é recusado. SQLite
  reflete a declaração EXATA `TIMESTAMP WITH TIME ZONE` da main como NUMERIC;
  foi tratada essa declaração conhecida, sem aceitar NUMERIC/INTEGER arbitrário.
- A migração altera apenas checkpoints minúsculos de projetos/waves nas duas
  gerações que já tenham captura ativa, agendando republicação global da fila.
  Enumeração e publicação ficam nos turnos limitados do Root; nenhum inventário
  é percorrido no startup. Flags, estado OFF, capture e recibos são preservados.
  `failed_files/failed_bytes` da fila rica agora usam os contadores já aplicados.
- O novo acompanhamento histórico da main também recebe produtor persistido
  por wave (`ui/restore-monitor-wave`), sem outro consolidador. Reutiliza o fold
  limitado de dimensões `all:` e a barreira de pertencimento. Bootstrap de
  metadados e mudanças de transferência agendam seus pontos. O GET promovido
  lê até25 pontos com corpos limitados e a página de metadados, nunca objetos,
  fila, ledger ou células. Herda a flag de fila por projeto/global e seu rollback;
  nenhum novo leitor foi promovido automaticamente.
- A leitura também exige comprovante próprio e lossless da geração atual no
  journal administrativo. Aprovação antiga apenas da fila não o substitui.
  Validar/promover a fila agora compara TODOS os pontos históricos, inclusive
  dispensados, com SQL independente dos objetos em páginas de25. Essa leitura
  original é exclusivamente administrativa, fora de GET/Root/startup. Admissão
  lógica30s/16MiB e timeouts SQL recusam aprovação parcial por limite; flag e
  comprovante só são confirmados atomicamente ao término. A comparação da
  fila participa da barreira de manutenção. Confirmação final do monitor/fila/
  HTTP38 aprovados/369,28s, incluindo comprovante ausente/futuro,29 waves com
  divergência apenas na última página/dispensada, limites e manutenção.
- Estados, dispensa e reabertura usam metadados reais; ações continuam no banco
  operacional, com RBAC/CSRF/manutenção. Pontos antigos são identificados como
  STALE com data de referência. Ausente/futuro/corrompido/owner divergente não
  fabrica zero nem inicia fallback. Falha ao publicar conserva o ponto anterior.
  Interface preserva a última página e exibe data/desatualização. Notificação
  atualiza a fila do projeto somente após commit do ponto, respeitando a flag.
- Confirmação atual: upgrade/HTTP24 aprovados/117,53s; Chromium/contratos252
  aprovados/49,61s; monitor persistido inicial12 aprovados/80,66s; PostgreSQL
  READ ONLY + SSE commit/rollback1 aprovado/37,39s; preservação do ponto/agenda
  de progresso1 aprovado/8,56s; regressão painéis/fila63 aprovados/297,59s.
  Nenhum skip/erro nessas confirmações; quatro avisos FastAPI preexistentes por
  suíte de backend. As execuções são sobrepostas, não somar como casos distintos.
  Fold de relatório e migrações antigas:109 aprovados/1447,62s, sem skips/erros.
  XMLs em `.worktrees/test-env/`: `prm-main22-upgrade-monitor-final.xml`,
  `prm-main22-browser-final.xml`, `prm-main22-persisted-monitor.xml`,
  `prm-main22-monitor-postgres-final.xml`, `prm-main22-monitor-retained-final.xml`,
  `prm-main22-panels-queue-final.xml`, `prm-main22-monitor-proof-confirmed.xml`
  e `prm-main22-source-migration-final.xml`. Rodadas anteriores dos mesmos
  testes não são novas provas distintas. Nenhum desses processos segue ativo.
- O ensaio do rollback real revelou que um UPDATE de flag inexistente não
  sobrepunha a flag global. Reproduzido em teste e corrigido com OFF explícito
  por upsert, preservando comprovantes antigos. Regressão de promoção/desativação:
  18 aprovados/89,58s (`prm-main22-rollback-final.xml`). O caminho de escrita do
  monitor também limita no SQL o corpo antigo antes de reparar corrupção;
  complemento1 aprovado/10,76s (`prm-main22-monitor-old-body-final.xml`). Sem
  skips/erros, quatro avisos FastAPI preexistentes por suíte. Compilação/diff
  conferidos. Não é suíte global nem comprovação de escala física.
- A primeira rodada ampla carregara duas asserções antigas da main (`==22`),
  embora o alvo da feature seja101:94 aprovados/2 falhas. As asserções passaram
  a usar o alvo privado e os24 casos finais acima confirmam o caminho atual;
  aquela primeira rodada não é declarada verde. Houve ainda o ajuste específico
  de reflexão temporal SQLite descrito acima. Não são evidência de escala/F5.
- Relato periódico ao acumulado286255s: mantida estimativa técnica aproximada
  de90%, sem ETA final confiável nem aceite operacional. Próximo marco em291655s.
  Supervisor/launcher/configuração/migração/CLI/admissão/URLs dos CSVs nativos,
  escala representativa, auditoria final dos demais leitores e F2/F5 continuam
  pendentes. Comparação/aceite operacional do novo monitor também faz parte
  desses gates. Sem VM/cloud/cron/PAR/automação executiva; objetivo ativo.
- Novo patch urgente autorizado foi publicado isoladamente na main: `7f87ea6`
  (cabeçalho opaco/fixo da tabela de waves do projeto;225 testes locais). Nenhum
  PRM acompanhou essa publicação. Incorporá-lo na feature não altera a base
  congelada main22: esse patch contém somente estilos e teste de navegador.
