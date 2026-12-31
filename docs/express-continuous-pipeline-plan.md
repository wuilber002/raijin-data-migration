# Pipeline contínuo incremental com prioridade P0 — Express

Início: 23/12/2026 · Revisão de escopo: 27/12/2026 · EXPRESS-01 em andamento.
Este plano não autoriza ativação, restore, discovery ou mudanças em produção.

## P0 por waves na pipeline contínua

**Candidata ao aceite por importação de arquivos.** P0 é uma prioridade da
pipeline contínua existente, não uma fila paralela. O primeiro aceite é a
entrega de **dois arquivos DEEP_ARCHIVE** na mesma source de uma pipeline
normal ativa, sem pausar nem esperar a conclusão dessa pipeline.

**Schema 178 — piloto encerrado.** Para um ou mais arquivos, prefixos ou a
source inteira, use a prioridade P0 da pipeline contínua. Os registros de
RC1/RC2 são históricos. A atualização revoga as autorizações do piloto com
auditoria e preserva o histórico. Não recria waves nem transfere aprovações.
Se faltar confirmação da entrega ou houver checkpoint pendente, a migração
é interrompida: verificar a wave na versão anterior antes de tentar novamente.

### Regras de execução

1. **Configuração não é wave.** Em Configurar wave → Pipeline contínua,
   escolher P0 e importar uma ou mais URIs S3 exatas ou selecionar um ou mais
   prefixos S3 da mesma source. A configuração pode abranger vários TB, sem
   teto agregado de 1 TB. Preservar a rota OCI da source. Validar o escopo,
   eliminar sobreposições por objeto e versão e apresentar quantidade,
   volume total, volume a restaurar e pendências antes da confirmação.
2. **Planejar apenas o próximo lote seguro.** Usar o limite configurado,
   perfil dos arquivos, vazão conservadora, capacidade dos Raijus, trabalho
   em curso, prazos de restore e margem para retentativas. Recalcular a
   cada liberação. Se a folga for insuficiente ou desconhecida, exibir o
   motivo, aguardar e reavaliar sem pedir novos restores.
3. **Limite por wave.** Para todos os tiers, até **10.000 arquivos ou
   1 TB decimal (1.000.000.000.000 bytes)**, o que vier primeiro.
   Respeitar limites menores do operador. Dividir a seleção por padrão.
   Acima do teto, exigir aceite explícito e auditado do risco de expiração
   para aquela wave antes do restore. Um arquivo individual acima do teto
   fica sozinho. O aceite não dispensa as proteções de capacidade.
4. **Uma wave ativa por configuração.** Pode haver uma prévia da próxima,
   mas não liberar seu restore nem sua transferência até comprovar no OCI
   a entrega de **todos** os objetos da anterior. Revalidar essa condição
   após reinício. Fila vazia, 100% de bytes ou resposta de commit incerta
   não comprovam entrega. Falha definitiva exige intervenção: corrigir e
   reprocessar ou revisar o escopo com exclusão explícita e auditada, sem
   contabilizar o excluído como entregue.
5. **Priorizar os arquivos, não a source inteira.** Aceitar todas as classes
   de armazenamento. Verificar a situação real de cada objeto: copiar sem
   restore quando possível, acompanhar pedidos existentes e reutilizar
   restaurações válidas. Se já pertencer a outra wave, priorizar só o item,
   preservando vínculo e checkpoints. Reconciliar evidência incerta antes
   de repetir um pedido. Não duplicar reservas, restores, cópias ou volume
   na previsão. Uma entrega já comprovada não gera nova cópia.
6. **Prioridade no restore e na transferência.** Liberar cada arquivo
   assim que disponível e seguro, sem esperar o restante da wave. Proteger
   prazos dos restores em curso, não interromper cópias abruptamente e
   preservar checkpoints multipart entre janelas. Sem demanda P0, devolver
   a capacidade à fila normal.
7. **Autorização delimitada.** Vincular a aprovação aos arquivos, versões
   e destino confirmados. Separar a espera pelo restore da validade da
   autorização de cópia, iniciando esta na disponibilidade do arquivo.
   Respeitar revogação e expiração, sem renovação implícita. Arquivos
   descobertos depois não herdam autorização de restore.

### Parâmetros iniciais aprovados em 27/12/2026

- O operador confirmou que os dois arquivos DEEP_ARCHIVE estão livres no
  inventário. Revalidar na prévia e na reserva, sem presumir exclusividade.
- Autorizar a cópia até a expiração real da restauração de cada arquivo.
  Para classes sem expiração, usar prazo separado (padrão do piloto: 1 h
  após disponibilidade). Expiração desconhecida quando obrigatória não
  equivale a classe sem expiração. Não renovar por reinício ou nova leitura.

- Começar com uma wave P0 ativa **globalmente**, além da regra por
  configuração. Verificar concorrência entre duas configurações antes de
  ampliar esse limite.
- Revisão de 30/12: sugerir restore BULK por custo, sem promoção automática
  para STANDARD. Manter a retenção recomendada de 72 h.
  Dimensionar a cópia para até 25% da retenção (18 h nesse exemplo), sempre
  limitada pela folga real. É uma meta de planejamento, não uma reserva
  de 25% do link nem garantia de conclusão. Usar a expiração observada
  quando disponível; não inventar prazo para classes sem cópia temporária.

### Produção — fase 1 (30/12/2026, validação local)

- P0-07: teto por wave, não pela configuração. Somente um objeto indivisível
  acima de 1 TB pode exceder o teto com aceite vinculado à seleção.
- P0-08: planejar em páginas de 500, reservar em blocos de 250, verificar
  S3 de 100 em 100 e ler evidências OCI de 250 em 250. A reserva dinâmica
  persiste entre ciclos. O TXT permanece atômico. A revalidação final S3
  recomeça após interrupção para não reutilizar provas antigas.
- P0-09: source inteira, prefixos e TXT (até 100 mil entradas). Validar
  tempo, memória e contenção com inventário de milhões antes da liberação.
- P0-10: escolher o maior lote inicial na ordem aprovada que caiba na
  previsão e na folga observada. Para objetos sem expiração temporária,
  limitar a previsão à autorização de uma hora. Manter uma única wave
  global até comprovação integral de entrega no OCI.

### Acompanhamento da liberação — branch feature/express-wave-production-limits

- [x] Fase 1 · 880a264c: limites, BULK, paginação e planejamento adaptativo.
  TXT sintético com 10.001 arquivos: 10.000 na wave e um pendente.
- [x] 81e4b3b5: interrupção no HEAD 101, retomada com nova verificação,
  um único pedido simulado. Alteração concorrente do checkpoint impede
  a submissão. Seis casos em SQLite e PostgreSQL.
- [x] Validação de carga local, PostgreSQL 16: um milhão de objetos gerados
  mais 12 da fixture, escopo da source inteira. Primeira wave com 10.000,
  em 40 ciclos consecutivos. Antes/depois do cursor: 71,43/30,16 s de
  planejamento acumulado; ciclo máximo 8,53/11,07 s. Uma execução por
  versão, com testes concorrentes, sem incluir carga de dados ou espera
  entre ciclos. Não é benchmark de produção. Reproduzir com
  RAIJIN_P0_LOAD=1, RAIJIN_TEST_POSTGRES_URL local isolada e
  `python3 -m pytest -qs tests/test_express_import_load.py -k postgres`.
- [x] Ensaio com projeção de campos e UPDATE por página no PostgreSQL:
  20,52 s de planejamento; máximo de 0,56 s nos ciclos de reserva e 9,14 s
  no ciclo final. Pico RSS de todo o pytest: 364.056 KiB (não representa o
  consumo incremental do controlador nem o PostgreSQL). Duração do teste
  incluindo criação do inventário e limpeza: 212,78 s. Mesmo ambiente local
  e volume; um ensaio por versão, sem inferir garantia de desempenho.
  Estimativas individuais de arquivos fora de ordem validadas em dois bancos.
- [ ] Aferir memória, contenção e latência por ciclo na VM antes do aceite.

### Fase 2 — proteção operacional e desempenho

- [x] P0-11 fix/express-capacity-forecast: vazão conservadora com duas
  observações saudáveis e P75 por faixa de tamanho (83b28576). O custo
  acumulado por arquivo também limita o lote pela folga das outras waves.
- [x] P0-12 fix/express-restore-expiry-protection: antes de cada novo
  CreateJob P0, após verificar o manifesto, descontar da folga global o
  maior custo entre a previsão da wave e os bytes à taxa atual. Preservar
  a reconciliação idempotente de pedidos possivelmente já emitidos.
  Validação local: 54 testes passaram, 40 variantes sem PostgreSQL foram
  puladas (express_import, express_import_plan, express_admission e
  restore_preparation com filtro "p0 or express"). Sem chamadas reais.
- [x] P0-13: retomada de reservas paginadas, autorização sem renovação
  automática e exigência de todos os recibos antes da próxima wave. Teste
  com perda da resposta CreateJob e nova sessão: duas chamadas com o mesmo
  token e parâmetros, um único job simulado, um manifesto e dois objetos
  reconciliados. Cinco casos SQLite passaram. A confirmação em provedor
  real e atualização da VM pertencem à homologação, não a estes testes.
- [x] P0-14: autorização por página de até mil registros, escrita em lote
  com comparação da identidade e releitura dos prazos vencedores. Verificação
  individual preservada na emissão. Simulação local de 2.001 objetos STANDARD
  de 64 bytes: 2.000 admitidos, um ETag divergente excluído, quarta leitura
  sem duplicações, primeira vaga P0 e segunda convencional na mesma source.
  SQLite: 27 SELECTs em 1,19 s; PostgreSQL 16: 30 em 4,41 s. Uma alternativa
  com UPDATE FROM VALUES levou 6,02 s; mantido executemany. Medições da
  entrada na fila sob carga concorrente, não da transferência para OCI.
  Reproduzir com tests/test_express_import_load.py -k small_dispatch.

Ordem: expiração em risco, P0 segura, finalização de wave, P1–P20 e NORMAL.

- Revisão integrada: o mesmo teste de 2.001 arquivos confirmou em SQLite
  e PostgreSQL que uma expiração a dez minutos ganha da P0 e impede seu
  claim. Alterado o prazo simulado para três dias, a P0 recebe uma vaga
  e a wave convencional em finalização recebe a próxima.
- Se o limite de banda mudou desde a medição, tanto o dimensionamento
  quanto o painel aguardam uma amostra compatível, como o despacho. O
  coletor prioriza o titular da vaga global quando há leituras vencidas,
  sem impedir a leitura das demais configurações entre medições.
  Validação: 51 casos de dimensionamento, monitoramento, importação e
  despacho passaram (quatro de escala fora do recorte), mais dois casos
  de precedência do titular. FAST local: 22 passaram. Sem Terraform
  (não afetado), suíte integral do projeto ou publicação.

- Revalidação P0-11 a 13 com PostgreSQL 16 descartável e SQLite: 96
  casos passaram. Suíte separada test_express_raiju_restart interrompida
  após 3 passarem: postgres-before-commit-one-file observou uma espera
  CONTROLLER_UNAVAILABLE antes de RESTORE_RISK. Na repetição individual
  passou (146,65 s). Causa da contenção ainda não comprovada; manter
  acompanhamento da intermitência.
- [x] Nova rodada integral de tests/test_express_raiju_restart.py em
  56e7c6dc: 10 passaram no PostgreSQL 16, 10 variantes SQLite ignoradas
  por exigirem processos com banco compartilhado, 4 avisos, 28min35s.
  Inclui before-commit, revogação, retomada multipart e pressão de capacidade.
- Escopo: a suíte de reinício usa o fluxo do piloto para validar a proteção
  compartilhada dos Raijus. Para a pipeline contínua, os testes de reserva,
  reenvio idempotente do restore e recibos OCI são independentes. Não
  substituem a homologação de ponta a ponta da fase 4.

### Fase 3 — controle e observabilidade

- P0-15b: contrato de leitura v177, tabela express_import_monitor com
  uma observação limitada por execução, sem efeito de autorização.
- P0-15c: coletor no worker de estatísticas, uma execução por ciclo,
  leitura da wave ativa e reconciliação de uma wave histórica por vez.
  Só contabiliza comprovantes OCI com identidade e integridade válidas.
  A leitura da página usa o snapshot na consulta de autorizações; a
  estimativa de capacidade é um teto, não uma admissão. Previsão apenas
  na última wave com pelo menos cinco entregas, progresso recente e
  orçamento válido. Testes: 6 passaram (SQLite e PostgreSQL 16); totais
  e importação: 48 passaram, 43 pulados, 2 de escala fora do recorte.
  Sem Terraform (não afetado), suíte completa, publicação ou nuvem.

- [x] P0-15a: totais da seleção dinâmica incluem reservas e objetos elegíveis
  ainda não reservados. Descartar totais parciais legados sem o marcador
  de cobertura. Teste com 250 reservas entre 503 arquivos e teste de
  não duplicação: quatro casos passaram em SQLite e PostgreSQL 16.

- [x] P0-15 feature/express-production-monitoring: no histórico de configurações,
  seleção, recibos, wave ativa, mínimo de waves restantes, teto de capacidade,
  previsão condicionada e espera. Leitura ao abrir ou atualizar a lista.
- [x] P0-16 feature/express-admission-diagnostics: express-production.json
  registra até 100 configurações com limites, margens e razões, 250 eventos
  de planejamento, admissão e entrega e 250 decisões de despacho. Sem texto
  dos eventos, escopos privados ou inventário. Oito testes passaram, incluindo
  a geração do ZIP local e manifesto. Sem Terraform, suíte completa ou produção.
- [x] P0-17 feature/express-operational-health: erros AWS e OCI da wave ativa,
  dados de correlação copiáveis e mensagem AWS sanitizada quando disponível.
  Uma amostra por provedor, retirada na reconciliação após recuperação.
  Validação local: 13 testes de saúde e progresso; três cenários Chromium
  do modal e dois na página completa com API e banco locais,
  incluindo PT-BR/EN-US, troca sem recarga, cópia e escape de HTML. Sem
  Terraform (não afetado), suíte integral, publicação ou acesso à produção.

### Fase 4 — homologação isolada

4. Homologar com simuladores antes de qualquer restore pago: #150 (dois recibos),
   10.000/10.001 STANDARD, 1 TB e 5 TB, 100 mil e um milhão de arquivos,
   GLACIER/DEEP_ARCHIVE, Intelligent-Tiering, reinício em restore/multipart,
   autenticação, concorrência e falta de capacidade. Exigir autorização específica para custos.
**Ensaios reproduzíveis (sem acesso a provedores):**

- `tests/test_express_import.py`: com histórico P75 de 250 ms e folga,
  10.000 STANDARD cabem em uma hora; com 10.001, sobra exatamente um.
  Sem histórico, manter a estimativa conservadora. O custo de rede fracionário
  é arredondado na admissão agregada, não por arquivo.
- Cinco objetos sintéticos de 1 TB formam cinco waves BULK sequenciais.
  A ausência de orçamento bloqueia a criação; a próxima avaliação com folga
  permite prosseguir. Status de conclusão sem recibo não libera a vaga.
- Em PostgreSQL 16 local descartável, com `RAIJIN_TEST_POSTGRES_URL` apontando
  apenas para a base de testes: `RAIJIN_P0_LOAD=1 python3 -m pytest -qs
  tests/test_express_import_load.py -k million`. Para 100 mil e 1 milhão
  de objetos adicionais, respectivamente: 29,38 s e 36,53 s até a primeira
  wave de 10 mil em 40 ciclos; ciclo máximo 9,82 s e 9,77 s. Pico acumulado
  do pytest de 364.056 KiB nas duas leituras. Não inclui o RSS do banco,
  nem comprova a drenagem integral. Tempos excluem a geração do inventário.
- `test_express_import_restore.py`, `test_restore_preparation.py`,
  `test_express_dispatch_window.py` e `test_aws_auth_blocker.py`: classificação
  GLACIER, DEEP_ARCHIVE e Intelligent-Tiering, retomada, autenticação e
  limites da janela. Simulação não mede latência real da AWS.

**Piloto #150:** o diagnóstico de 31/12 registra a wave e a execução #75
concluídas. Para validar os dois recibos persistidos (não é uma nova leitura
do OCI), executar na instalação de origem. Só aceitar com resultado True.
O comando não exibe chaves, checksums ou dados de clientes.

```sh
sudo podman exec -i -e PYTHONPATH=/app raijin-app python3 - <<'PY'
from sqlalchemy import text
from sqlalchemy.orm import Session
from app import main as m, express_import_sequence as sequence
with Session(m.engine) as db:
    db.execute(text("SET TRANSACTION READ ONLY"))
    wave = db.get(m.Wave, 150)
    run = db.get(m.DynamicPipelineRun, 75)
    print(bool(wave and run and run.source_id == wave.source_id
               and db.query(m.ObjectRecord).filter_by(wave_id=150).count() == 2
               and sequence.delivered(db, db.get(m.Source, wave.source_id), run, wave)))
PY
```

### Auditoria de prontidão — 31/12/2026

Escopo: pipeline contínua, não o piloto legado. A validação de recibos
persistidos acima retornou `True` para a wave #150, execução #75, conforme
saída fornecida pelo operador. Não é uma releitura do OCI nem comprovação
do discovery recorrente. Não há liberação geral nesta auditoria.

- [x] Conferir o limite de 10.000 itens / 1 TB decimal, a reserva paginada,
  o bloqueio da vaga global até a confirmação dos recibos e a revisão do
  escopo. Referências: `express_import.py` e `express_import_sequence.py`.
- [x] Exercitar em simulação extensões, hierarquia, case, prefixos, cron,
  atraso, geração divergente, edição e revogação. Reproduzir com
  `python3 -m pytest -q tests/test_pipeline_extensions.py tests/test_express_discovery.py tests/test_express_revisions.py tests/test_express_import.py`.
  Para as variantes PostgreSQL, usar apenas a base descartável de testes.
- [ ] Após a atualização, registrar revisão instalada, manutenção liberada,
  índice READY e amostras recentes de capacidade. Suspender o piloto com
  evidência vencida, folga insuficiente, erro de autenticação ou risco de
  expiração. Não reativar os controles legados.
- [ ] Em ambiente autorizado, começar com prefixo isolado, somente STANDARD,
  até 100 arquivos e 10 GB no escopo de teste. Usar arquivos de controle
  dentro e fora do prefixo, extensões com caixa distinta e um item já entregue.
  Comparar seleção, destino e recibos. Verificar progresso da fila comum.
- [ ] Só ativar a recorrência com autorização persistente explícita, que
  também abrange restores pagos futuros. Validar três horários em
  America/Sao_Paulo, intervalo mínimo de seis horas e dois ciclos reais:
  um sem novidades e outro com um novo arquivo autorizado. Conferir que
  nenhum item entregue foi reenviado; revogar e confirmar que não há disparos.
  Não executar restores reais sem autorização específica.
- [ ] Comparar o bundle anterior e o posterior: `express-discovery.json`
  (`available` e `runs`), `express-production.json` e
  `raiju-display-samples.json`. Comparar deltas de contadores apenas no
  mesmo processo. Dados indisponíveis não provam ausência de trabalho.
  Confirmar latência, vazão e retries em carga mista antes de ampliar.

### Fase 5 — não autorizada nesta entrega

5. Produção assistida (100 arquivos/10 GB), limitada (1.000/100 GB), ampliada
   (10.000/1 TB), contínua e geral. Só avançar por evidência de entrega e estabilidade.

### Controle de entregas

Registrar por ID a revisão, os testes, a publicação e a evidência de aceite
separadamente. Não registrar URIs privadas, credenciais ou identificadores
de upload. P0-05 e P0-06 não bloqueiam o caso real.

Ordem de desenvolvimento (cada entrega deve registrar revisão e testes;
publicação não implica implantação ou aceite):

- [x] P0-01A — `d86ab599` na main: prioridade na importação contínua, sem
  ativação prematura. 59 testes locais e 1 cenário Chromium EN/PT passaram.
- [x] P0-01B — prévia vinculada às URIs e à rota. 18 testes locais e 1
  cenário Chromium EN/PT passaram. A prévia reutiliza a consulta em blocos,
  sem leitura por item, e limita os exemplos de versões e destinos a 10.
- [x] P0-02A — reserva interna vinculada à revisão, à rota e ao operador,
  isolada da fila normal. Esquema 173 sem autorizações iniciais. Oito
  testes de prévia e reserva em SQLite/PostgreSQL. A criação pela API
  permanece bloqueada até a integração das proteções de execução.
- [x] P0-02B — classificação por HEAD da revisão reservada antes do Batch.
  Evidência incerta ou restore em andamento suspende a preparação para
  reconsulta, sem repetir o pedido. Oito casos simulados e seis testes de
  preparação em SQLite/PostgreSQL (incluindo lote misto). Não é aceite AWS.
  A execução continua bloqueada até P0-03.
- [x] P0-03A — dimensionador interno: até 20 arquivos por ciclo de
  verificação, limite da configuração, 1 TB em lotes com restore e meta
  de 25% da retenção. Aceite de risco vinculado ao arquivo indivisível.
  Onze testes locais de planejamento e capacidade. Sem liberação real.
- [x] P0-03B — sequência interna com slot global. Testada em SQLite e
  PostgreSQL com duas configurações e recarga das evidências: o status
  COMPLETED não basta se faltar o checksum de uma das entregas OCI.
  Controlador ainda não habilitado para essa prioridade.
- [x] P0-03C.1 — autorização individual ancorada na primeira disponibilidade,
  sem renovação implícita. A fila normal exclui P0. Testes de prazo e
  revogação em SQLite e PostgreSQL. Não habilita cópia.
- [x] P0-03C.2 — barreira de cópia multipart para importação: conferir
  versão e expiração no HEAD, limitar a reserva ao prazo individual e
  revalidar o vínculo antes de cada escrita. PostgreSQL com S3/OCI
  simulados: arquivo curto, restore ausente e revogação durante a leitura.
  Não habilita seleção pelo despachante ou criação na API.
- [x] P0-03C.3 — seleção de um arquivo autorizado por vez, sem elevar a
  prioridade da source. Teste com fila comum concorrente, espera de retry
  e revogação, sem autorização do piloto antigo, em SQLite e PostgreSQL.
- [x] P0-03C.4 — revalidar membros, HEAD e capacidade antes de emitir
  o primeiro pedido pago, mesmo após reiniciar com manifesto pronto.
  A urgência da fila não dispensa o orçamento P0. Testes com provedores
  simulados em SQLite e PostgreSQL, sem pedidos reais.
- [x] P0-03C.5 — conectar o controlador à wave global autorizada, mantendo
  cotas de projeto e de restore. Dois ciclos em SQLite e PostgreSQL geram
  uma única tarefa, com espera por orçamento para DEEP_ARCHIVE.
- [x] P0-03C — aprovação, revogação e aceite de risco pela interface.
  Operador pode conferir a prévia; administrador autoriza o escopo exato.
  Chromium EN/PT: cancelamento, confirmação, revogação, prévia e fluxo normal.
  SQLite e PostgreSQL: dois DEEP_ARCHIVE livres com importação normal na
  mesma source até um único pedido Batch simulado para os dois arquivos.
- [ ] P0-04 — aceite operacional autorizado separadamente.

| ID | Estado | Entrega e critério de conclusão |
| --- | --- | --- |
| P0-01 | Prévia validada localmente | Prioridade P0 na pipeline contínua por importação. Prévia das duas URIs, versões, classes, destino e volumes; duplicatas e itens ausentes identificados. |
| P0-02 | Validado com S3 simulado | Restore por objeto conforme classe e disponibilidade. DEEP_ARCHIVE, Intelligent-Tiering, lote misto, pedido em andamento e arquivo já disponível. |
| P0-03 | Validado localmente | Planejamento conservador, convivência com pipeline normal, limite de 1 TB, disputa pelo objeto, revogação e retomada. Segunda wave bloqueada até o último recibo válido da primeira, inclusive após recarregar o estado. |
| P0-04 | Aguardando autorização operacional | Aceite assistido: dois arquivos DEEP_ARCHIVE em uma wave se couberem com segurança, ou em sequência. Registrar 2/2 entregas confirmadas no OCI, sem duplicações, perda de checkpoints ou expirações atribuíveis à P0, com progresso da pipeline normal. |
| P0-05 | Posterior | Seleção manual por múltiplos prefixos S3, com deduplicação, mesmas regras de admissão e nenhuma wave se não houver novidades. |
| P0-06 | Futuro | Discovery periódico por prefixos, opcional via checkbox desligado por padrão. Testar ativação, desativação, retomada e autorização de novos itens. |

### Revisões da candidata (main)

- P0-01A/B: `d86ab599`, `f98ca134` (prévia e escopo).
- P0-02A/B: `773f99ab`, `0904a96e` (reserva e evidência S3).
- P0-03A/B: `82c9ca54`, `a9c81687` (capacidade e recibos).
- P0-03C: `81910033`, `c262b471`, `664dde86`, `c862cf1e`, `f2f8134b`
  (prazo, multipart, seleção, revalidação e controlador);
  `22607355` e `5c7a80ed` (proteções da fila e autorização administrativa).

### Roteiro P0-04 — pendente, não executar sem autorização

1. Na VDI, conferir se a revisão instalada contém a candidata, esquema
   173 ou posterior, e se os serviços estão saudáveis. Consultas de leitura:

   ```sh
   sudo podman exec -e PYTHONPATH=/app raijin-app python3 -m app.express_restore_index check
   sudo podman exec -e PYTHONPATH=/app raijin-app python3 -m app.express_shadow --count 1 --explain
   ```

   Exigir índice READY. Uma leitura isolada não comprova folga estável.
   Sem orçamento recente e seguro, aguardar; não forçar a liberação.
2. Em Migrações → source → Configurar wave → Pipeline contínua, importar
   um TXT local com uma URI S3 exata por linha. Selecionar P0, todas as
   classes, 1 TB, STANDARD, 3 dias e transferência assim que disponível.
   Conferir na prévia: exatamente dois arquivos DEEP_ARCHIVE livres,
   chaves, versões, volumes e destino esperados. Não usar o piloto antigo.
   Parar na prévia se faltar autorização. Não enviar as URIs para o chat.
3. Somente após autorização operacional, o administrador confirma P0.
   Isso pode gerar custos AWS. Aguardar o controlador; nunca repetir o
   envio se a resposta se perder. Atualizar a lista e conferir a configuração.
   Para arquivo indivisível acima de 1 TB há um aceite adicional por arquivo.
4. Registrar IDs da configuração e das waves, horários UTC, evidência
   de disponibilidade e expiração por arquivo, entrega OCI com checksum
   para ambos e progresso da pipeline normal. Sem 2/2 não há aceite.
5. Para interromper novas emissões, usar **Revogar P0** e conferir o estado.
   A revogação não desfaz chamadas emitidas. A wave ativa mantém o slot
   e os checkpoints até comprovação ou reconciliação assistida. Não limpar
   reservas, reenviar Batch ou renovar prazos por SQL.

Esta candidata exige objetos livres, não vazios, com ETag, sem entrega
prévia nem checkpoint anterior. Conflitos ou evidências inconclusivas
exigem revisão. Não há migração de vínculo de wave nem reautorização
automática. Prefixos e discovery periódico permanecem em P0-05/06.

## Histórico da tarefa EXPRESS-01 — piloto de um arquivo

Base: main 15d82b3a. Acompanhar nesta tarefa até o aceite, registrando
testes por entrega. Código local, integração, piloto e aceite são etapas distintas.

### 2026-12-27 — One-file pilot selection exception

The [admin-controlled workflow](express-pilot-readiness.md#admin-controlled-single-file-pilot-schema-172)
now freezes the exact prepared file in the worker transaction. The normal
release can prepare and dispatch with two separate time-limited grants.
The deployment and attended production pilot are still pending; no live
transfer or UI-ASYNC acceptance is inferred from simulated tests.

The inventory-file follow-up accepts the source and one literal S3 key
in the admin panel or on standard input. It derives the same EXACT_KEY
proposal from current metadata and rechecks the fingerprint before
preparation. No extra database work on page load; the explicit check adds
one indexed lookup limited to two rows to reject ambiguous revisions.
Keep the frozen RC2 reference and the separate live pilot gates intact.

The frozen RC2 addresses shared folders only. The root-object follow-up
extends the [exact-file procedure](express-pilot-readiness.md#rc2-exact-file-selection)
to one eligible STANDARD object at the bucket root without enabling root listings.
Reconfirm the actual pilot source and route on the VM. RC1 stays frozen;
no dispatch, scheduling or operational acceptance gates change.

### 2026-12-26 — One-file release scope freeze

The following four milestones are the delivery queue. The detailed history
below is evidence, not a request to reopen completed work. Only fix a
reproducible blocker to the current milestone. No new UI, scheduling
features, speculative recovery, or unrelated hardening in this candidate.

1. **Receipt integrity (EXPRESS-04.14ad, local checks passed).** A paused wave must not complete,
   nor a replacement dispatch be admitted, on incomplete delivery evidence.
   Validate the same rejection in operator SQL and delivery measurements.
2. **Disabled candidate (scope frozen).** Freeze the exact release on
   `release/express-one-file-rc1`. Review only: no preparation grant,
   dispatch, cloud probe, database edits or automatic rollout. The target
   is one approved STANDARD multipart file, larger than 16 MiB, in one
   non-root handoff prefix of `grar-migracao-final-genesis`. Reconfirm
   project/source IDs (previously 2/71), key revision, bytes and OCI route
   on the VM. No archive case, generic bucket scan or second object.
3. **Operational verification — pending.** Require all rows below. Only
   then request explicit approval for the separate preparation and
   single-file dispatch steps. The disabled candidate is not a transfer
   build. A revision or scope change invalidates evidence bound to it.
4. **Expansion — pending a separate decision.** Compare baseline, pilot
   and restore pressure. Require exactly one confirmed delivery, intact
   checkpoints, no duplicate copies, Express restores or attributable
   expirations, and normal work resuming. Confirm Raiju occupancy, retry
   and wait times, throughput and panel latency. The singleton grant is
   not authorization for a batch. Review limits and implementation for
   a small bounded batch before continuous use; never loop grants to
   bypass the one-file restriction.

| Required evidence | Acceptance before live dispatch |
| --- | --- |
| Scope and capacity (01, 02, 04) | [Private first-file check](express-pilot-readiness.md#check-the-proposed-file-before-creating-a-batch) and bound observation, paired with a bundle on the same boot and build. Real stable `WOULD_FIT` across distinct measurements after accounting for restores and leases. No stale or uncertain evidence. |
| Calibration and recovery (02A, 03) | Validate cadence, reserve, final-copy and commit timings under representative load and interruptions. Check ordinary work, restore protection and resumption under contention. An uncertain OCI outcome remains held, never inferred from elapsed time. |
| Reversal (06) | [Isolated service rehearsal](express-pilot-readiness.md#operational-evidence-still-required) on compatible schema, before/after discovery cursor and parked multipart captures, worker acknowledgements and return to normal work. Local process tests alone do not pass this gate. |
| UI-ASYNC and operations (05) | [VDI acceptance](ui-async-delivery-tracker.md): all six global panels equivalent, changes published within 30 s, HTTP P95 below 500 ms under concurrent use, no recurring consolidation timeouts. |
| Operator | Verify exact route, approved artifact, one-object byte ceiling, disabled rollback artifact, attendance and stop conditions. [Separate approvals](express-pilot-readiness.md#approval-gates-for-one-real-batch) remain mandatory. Stop on changed identity, pressure, uncertain receipts or lost visibility; preserve checkpoints and reservations. |

Do not repeat an unbound 50 GB capture. For the minimum read-only
handoff and stop criteria see the [RC1 procedure](express-pilot-readiness.md#rc1-read-only-handoff).

Evidence for `9d3a7c3b` on top of `73ef5fd7`: 17 focused cases passed
with SQLite and disposable PostgreSQL 16, no skips in the final run.
Coverage: paused completion, revoked handoff, retained audit parts,
targeted operator SQL, delivery and dispatch measurements, 30,000-file
synthetic backlog, and the read-only first-file CLI and observation.
Two earlier report timeouts were addressed by suppressing JIT within the
report transaction only. The 250 ms statement cap remained in effect.
No service rollout, cloud request, production measurement or grant.

### 2026-12-26 — Prevent a fresh upload over orphaned progress

- EXPRESS-02A.3d.27 (isolated): reproduced reauthorization, false
  restore pressure and an attempted second upload against a simulator
  when bytes remained without an upload identity. Require zero progress
  for a fresh checkpoint, including the atomic marker write, the final
  preflight and the conditional attachment of a delayed upload ID.
- Focused SQLite/PostgreSQL 16 checks reproduced the hold at all three
  creation boundaries, preserved the original evidence and admitted the
  healthy peer. The simulated live multipart and short-tail resumptions
  still passed. No new reads per file or provider requests.
- The targeted operator query reports orphaned evidence. Do not clear
  progress manually. This cannot establish remote settlement or release
  a reservation, and does not enable Express in the normal build.

### 2026-12-26 — Observe the handoff after revocation

- EXPRESS-04.14ac (isolated): report the previous dispatch hold in
  shadow and bundle snapshots without projecting object or job IDs.
  Refuse a bound first-file observation if that handoff is unresolved.
  Legacy revoked decisions without this check require fresh evidence.
- SQLite and disposable PostgreSQL verified a held marker without a
  reservation, missing membership, and a completed handoff. Offline
  reviews distinguish held, changed and unknown observations and suppress
  scenario deltas without comparable controls. No worker or cloud action.
- The exact first file and prefix, UI-ASYNC acceptance, capacity,
  rollback and explicit pilot approvals remain outstanding.

### 2026-12-26 — Preserve prior dispatch evidence across source changes

- EXPRESS-04.14ab (isolated): reproduced both preparation and a new
  dispatch accepting a different source after a revoked one-file grant
  left a creation marker without an upload ID or a lane reservation.
  Both now check the previous grant's single member before replacement.
  The original transfer may still use its independent resume checks.
- SQLite and PostgreSQL cases cover a missing link, a delayed marker,
  an expired but unreleased lease, a partial receipt and completion with
  retained audit JSON. The preparation scope is suspended on a late
  hold. Both panels show a warning in EN-US and PT-BR. Revoking an
  existing decision remains independent of checkpoint reads.
- The PostgreSQL Raiju restart rehearsal with simulated providers
  confirmed that the previous upload held replacement across revocation.
  The urgent restore ran first. Reauthorizing the same batch sent only
  the final byte, committed once and cleared this check after revocation.
- This does not settle an ambiguous OCI call, reconstruct an overwritten
  grant, authorize a pilot or change the normal release's switches.

### 2026-12-26 — Distinguish first releases outside the Express grant

- EXPRESS-06.39 (isolated): the read-only PostgreSQL snapshot reported
  ordinary future availability at the exact end of a grant. It now uses
  the same exclusive cutoff as EXPRESS-03.39 for both release clocks.
  A revoked or mismatched grant remains a hold, not an automatic retry.
- Tested a release one microsecond before expiry, equality, later retry,
  mixed clocks, scope drift and revocation. Offline comparison keeps
  out-of-window files outside due-time percentiles, detects inconsistent
  inactive controls and rejects this reason on non-Express lanes.
- No changes to admission, grants or live transfers. UI-ASYNC acceptance,
  exact pilot scope and separate authorization remain outstanding.

### 2026-12-26 — Limit future restore pressure to the current dispatch window

- EXPRESS-03.39 (isolated): four SQLite/PostgreSQL reproductions
  deferred a new temporary restore for a P0 file unavailable until
  authorization expiry. Both the initial and locked checks now use
  the validated grant's exclusive deadline for availability and retry.
  The aggregate uses that same cutoff. The tests still charge a release
  one microsecond before expiry, detect a renewal across the barrier,
  hold on a failed control read, and protect live and unresolved work.
- Sei reused one manifest and issued one simulated job after the retry
  moved to the cutoff. The parked file retained its schedule and attempts.
  Focused regression: 64 passed, two SQLite variants skipped for PostgreSQL
  locks. Separate expanded checks: four grant-boundary cases and ten
  simulated Sei cases passed across SQLite and PostgreSQL 16.
  No change to the pilot switches, existing jobs, or provider requests.
  See the [admission rehearsal](express-pilot-readiness.md).

### 2026-12-26 — Recheck the first-file proposal after observation

- EXPRESS-04.14aa (isolated): the original shadow input was a prior
  preflight, so a local ownership change could go unnoticed even when
  the request fingerprint stayed the same. The integrated observer
  now checks both edges without holding a connection between polls.
  A PostgreSQL rehearsal shortened only the polling loop. Two exact-key
  lookups, no writes, and a redacted offline review succeeded. Inventory
  registration during sampling and a new drain both withheld the result.
  The reviewer rejected malformed or out-of-window review metadata.
- This is not live pilot evidence. The approved prefix, exact file and
  route, operational window and all existing gates remain outstanding.

### 2026-12-26 — Account for assisted Express completion without a second copy

- EXPRESS-06.38 (isolated): after a simulated lost commit response, the
  restart rehearsal delivered one 67,108,865-byte file but the historical
  report returned PARTIAL. The parked worker correctly recorded zero bytes.
  [Delivery evidence](express-pilot-readiness.md#delivery-window-report)
  now recognizes one matching assisted settlement independently of worker
  credit. Offline comparisons expose its file and byte subtotals without
  increasing throughput or attributing a new dispatch.
- PostgreSQL 16 and offline regression: 124 delivery, scenario, lane and
  panel comparison tests passed, nine SQLite variants skipped. The separate
  Raiju lost-commit process test passed: one delivery, the original segment
  still at zero, replay refused. The scenario test simulates both control
  timestamps to match its accelerated clock; real SQL still checks closure.
- No change to worker history, OCI verification, recovery actions, dispatch
  or UI readers. Local evidence does not establish absence of duplicate
  provider calls in production. Exact scope, operational measurements,
  reversal, UI-ASYNC acceptance and pilot authorization remain open.

### 2026-12-26 — Hand off the historical deadline to first-file observation

- EXPRESS-01.3f: reconciled the five wave subtotals against the historical
  cumulative volume. The model deadline is identified; calibration remains
  open. The next observation needs changed restore pressure and a specific
  STANDARD file, not another unbound 50 GB simulation.
- Updated the VM procedure to distinguish a proposal from an already
  prepared wave. Observer, first-file and offline evidence regression:
  278 passed locally, 19 PostgreSQL-dependent cases skipped. Documentation
  only; no new VM sample, pilot activation, UI-ASYNC acceptance or cloud I/O.

### 2026-12-26 — Distinguish effective dispatch from observed traffic

- EXPRESS-06.37 (isolated): reproduced a comparison accepting a baseline
  with changed dispatch evidence but no Express start. The [integrated
  scenario](express-pilot-readiness.md#one-capture-per-scenario) now
  brackets the whole 605-second interval with two additional read-only
  snapshots, checks grant revisions against both observer edges and
  distinguishes an active runtime grant from an unrevoked but expired one.
- An inactive baseline can use the same build as the pilot. A pilot
  requires effective dispatch and observed work. A conflict keeps the
  measured summaries but suppresses affected deltas. Historical refresh
  cannot supply missing controls. Standalone metrics are not control evidence.
- Tests exercised simulated 121-poll windows, conflicting grants and
  occupancy carried into a window without a new start. Disposable
  PostgreSQL 16 verified expiry, redaction and historical refresh with an
  open segment. Across the regression and focused runs, 382 distinct
  checks passed; two PostgreSQL-only checks skipped SQLite. No live
  campaign evidence or authorization is implied.
  UI-ASYNC acceptance, exact scope, rollback and pilot gates remain open.

### 2026-12-26 — Hold conflicting Express delivery evidence

- EXPRESS-06.36 (isolated): reproduced selection of a restored object
  with a resumable upload and an existing queue transfer timestamp.
  [Delivery checks](express-pilot-readiness.md) now hold even partial
  final receipts at reauthorization, scheduling, claim, window admission,
  OCI call boundaries, settlement and assisted recovery. Never infer
  success from a fragment or discard the conflicting receipt.
- Held files do not consume future Express capacity or enter first-dispatch
  wait measurements. Existing leases and reservations remain protected.
  A healthy multipart checkpoint can still resume.
- 82 distinct focused cases passed across SQLite and disposable PostgreSQL
  16, including conflicting writes during source reads, commit and recovery,
  and a bounded worker read against a long measurement history. Ten
  PostgreSQL-only cases skipped SQLite. Provider calls were simulated.
- No production activation, cloud operation or change to the UI-ASYNC,
  scope, rollback and explicit pilot approval requirements.

### 2026-12-26 — Collect aligned scenarios without manual pairing

- EXPRESS-06.35 (isolated): [one capture per scenario](express-pilot-readiness.md#one-capture-per-scenario)
  combines the 121-poll observer, one global midpoint backlog, local
  delivery and dispatch intervals and counted restore events. One file
  goes directly to the offline comparator. Optional diagnostic ZIPs use
  the same half-open 605-second window. No cloud or background job.
- An open segment or historical timeout need not cost another ten-minute
  observation. Refresh both historical reports for the recorded interval
  on the same build and boot, never resample the queue or change the
  observer evidence. Missing live data still requires new observation.
- Two simulated full windows compared successfully. Negative reserve
  remained visible; a late last sample was rejected. A synthetic HTTP
  error at second 600 blocked the affected panel delta. PostgreSQL 16
  exercised a shorter three-poll window with controlled poll times and
  real read-only queries. Closing a test segment after the interval
  restored its clipped busy time without replacing the backlog.
  Across the capture, shadow, comparator, HTTP and pilot evidence suites,
  385 distinct tests passed. The PostgreSQL-only case skipped SQLite.
- This comparison is not bound candidate evidence, production telemetry,
  rollback verification, UI-ASYNC acceptance or pilot authorization.

### 2026-12-26 — Capture a global backlog larger than 10,000 files

- EXPRESS-06.34 (isolated): the [first-dispatch snapshot](express-pilot-readiness.md#first-dispatch-backlog)
  streams a single consistent view of up to 32,768 open rows. The previous
  cap could not cover a queue of 28,416. A synthetic 30,000-row global
  read also timed out with the old query. Raising only its cap still
  took 2.60 s with JIT and 416 ms without it in local EXPLAIN ANALYZE.
- The new cursor probes object and history indexes, disables JIT only in
  this read transaction and retains the existing per-statement limits.
  No change to delivery or pilot caps. Nine focused checks passed,
  including concurrent cancellation between pages, exact cross-page
  percentiles, no partial totals on overflow, time budget and grant scope.
- PostgreSQL 16, 21,000 historical segments, 20 reads each: scoped
  8,000-file P95 231.37 ms; global 8,000 ordinary plus 22,000 restored
  P95 727.06 ms for the entire diagnostic. These are synthetic operator
  reads, not HTTP P95 or live worker performance. No change to the
  dispatcher, production or pilot gates.

### 2026-12-26 — Compare global panel latency inside each lane window

- EXPRESS-06.33 (isolated): optional [global panel P95](express-pilot-readiness.md#global-panel-p95)
  uses the diagnostic bundle for each scenario, the same revision, boot
  and half-open delivery interval. Keep real slow deltas visible. Do not
  infer a delta from insufficient or mixed reader evidence.
- 272 offline tests passed across the comparator, UI read analysis
  and pilot review. The actual timing snapshot producer preserved 120
  simulated global reads despite a one-row general sample. Synthetic
  pressure and pilot comparisons exercised all six panels, including
  the 500 ms boundary. No cloud requests or route changes.
- These results are not a production comparison, simultaneous-user
  validation or UI-ASYNC acceptance. Confirmed scope, real evidence
  and authorization are still required before a live pilot.

### 2026-12-26 — Separate deadline reapprovals from other restore signals

- EXPRESS-06.32 (isolated): [retained restore events](express-pilot-readiness.md#retained-restore-events)
  are counted once per dispatch interval. Distinguish Batch submissions,
  individual results and deadline transitions. Refuse a complete comparison
  for an unmatched or P0 event, or when capped. No extra collector needed.
- Six isolated PostgreSQL 16 cases and 49 offline comparison cases passed.
  The actual local deadline transition counted once, unrelated provider
  text stayed separate, and a single surviving P0 marker still triggered
  review. No live transfers, cloud calls or changes to admission.
- Still required: remote evidence for ambiguous outcomes and actual
  attribution, panel P95, real scenario comparison and pilot gates.

### 2026-12-26 — Compare the minimum sampled reserve before candidate work

- EXPRESS-06.31 (isolated): the [sampled restore reserve](express-pilot-readiness.md#sampled-restore-reserve)
  reuses the current observer reads. Reconcile positive windows and
  deficits separately, subtract publication age and distinguish missing
  input from no protected deadline. A partial veto still blocks work.
  Offline comparison requires aligned captures in all scenarios and
  withholds changes when the reserve cannot be compared.
- 89 observer cases passed including SQLite and PostgreSQL 16; 75
  reserve and comparison cases passed after extending the contract.
  The aged test crossed zero before expiry. No extra query or change
  to the dispatch policy, no cloud call and no pilot grant.
- Still needed: observed restore outcomes, comparable real workloads,
  UI-ASYNC acceptance, confirmed scope, rollback evidence and approval.

### 2026-12-26 — Compare delivery, dispatch and backlog evidence offline

- EXPRESS-06.30 (isolated): [compare scenarios](express-pilot-readiness.md#compare-lane-scenarios-offline)
  by lane without confusing completions with occupied worker time or
  first-dispatch backlog. Reject partial inputs and incompatible windows;
  preserve missing measurements instead of assuming zero.
- 28 offline tests passed. A PostgreSQL 16 integration test also passed
  using the three actual reader outputs for a synthetic window.
- No production baseline, pressure measurement or pilot inferred.
  UI-ASYNC acceptance, exact scope and pilot authorization remain open.

### 2026-12-26 — Account for files still awaiting first dispatch

- EXPRESS-06.29 (isolated): [current backlog](express-pilot-readiness.md#first-dispatch-backlog)
  complements the delivery and dispatch cohorts. Compare queue age and
  time since the last known release, by lane and current hold. Never
  infer first dispatch from an attempt counter or missing history alone.
  The bounded read-only snapshot supports a single wave and omits file
  identities. A cap does not yield a sample presented as a total.
- Five PostgreSQL 16 cases passed. With 21,000 historical segments,
  a synthetic wave of 8,000 ordinary files (400 TB) returned the exact
  pending volume. Local P95 for 20 scoped reads was 142.82 ms. The
  separately simulated one-file P0 grant test distinguished route drift
  and revocation from waiting without consuming attempts or leases.
- This measures current backlog, not historical eligibility, actual
  starvation, production panel performance or authorization. Real
  baseline, pressure, UI-ASYNC acceptance and live pilot gates remain open.

### 2026-12-26 — Measure work that crosses delivery windows

- EXPRESS-06.28 (isolated): the completion cohort alone missed ongoing
  copies. Use [dispatch intervals](express-pilot-readiness.md#dispatch-window-report)
  alongside completions to measure first-dispatch waits, repeat dispatches,
  checkpoint stops, automatic retry returns and mean busy workers per
  lane. The read-only command uses the same frozen classification, time
  bounds and SQL timeouts as delivery evidence. No queue mutation.
- PostgreSQL 16: adjacent windows split a spanning transfer without
  double-counting exits. Missing finalization, reconstructed segments,
  inconsistent clocks and overlaps cannot prove occupancy. With 20,000
  older segments and 1,000 in the sample, the 600-second window counted
  12,000 worker-seconds and an eight-second P95 first-dispatch wait.
  The Raiju process rehearsal reported one P0 checkpoint stop, one
  restored dispatch and one P0 redispatch without a retry return.
- Local fixtures and simulated providers only. Never-dispatched backlog,
  real worker capacity, production latency, rollback and live pilot
  acceptance require separate evidence. No switch or grant changes.

### 2026-12-26 — Screen changed routes before paging P0 work

- EXPRESS-02.21 (isolated): reproduced two scheduling failures despite
  the final scope check correctly refusing the changed route. A stale
  STANDARD preparation ran ahead of a restore poll, and 64 stale
  transfer tasks hid an ordinary dispatcher on another source.
- Check the frozen and live routes, literal configured S3 prefixes
  (including legacy scope), pipeline selection and STANDARD class in
  the shared wave query before paging and ready counts. An ineligible
  task stays parked without spending attempts. Restoring the approved
  route makes it visible again without recreating the task. The final
  scope verification, grant checks and restore budget remain mandatory.
- Passed 56 SQLite and 14 PostgreSQL 16 checks, including the four
  PostgreSQL-only cases. No provider calls or pilot activation. UI-ASYNC
  acceptance, exact operator-approved scope and live pilot gates remain
  outstanding.

### 2026-12-26 — Keep unsettled P0 uploads out of dispatcher slots

- EXPRESS-02.20 (isolated): after lease recovery, a pending part request
  or armed commit blocked the actual claim but still counted as runnable
  work. Apply the same singleton reservation check inside the dispatcher
  predicate, before counting local/global slots, scheduling a new task
  or paging existing tasks. No provider call, extra round trip, change
  to restore budget accounting or automatic release of reservations.
- Reproduced a false ready count of one in both cases. With the fix, 64
  parked task anchors no longer hide another source; an ordinary file on
  the same source can also use the dispatcher. In simulation, exact part
  settlement restores visibility while an armed commit retains its intent
  and remains blocked. The original upload survives without a new restore.
- Passed 70 SQLite and 12 PostgreSQL 16 checks, including the two cases
  skipped on SQLite and four mixed traffic scenarios on both engines.
  No change to pilot defaults or operational acceptance.

### 2026-12-26 — Compare confirmed deliveries across lane classes

- EXPRESS-06.27 (isolated): added a bounded, read-only PostgreSQL
  [delivery window report](express-pilot-readiness.md#delivery-window-report)
  for baseline, pilot and pressure comparisons. Count completed bytes
  once per local receipt, flag multiple segment credits, and separate
  preexisting objects, unsettled work and contradictory P0 membership.
  Wait percentiles describe completed files, not the pending queue.
- Three PostgreSQL 16 tests passed. The scale case separated 1,000
  recent deliveries from 20,000 older ones. The process rehearsal with
  simulated providers interrupted a five-part P0 file for an urgent
  restore, resumed it and observed the full file once despite redispatch.
  The simulated queue creation timestamp now uses the same clock as
  dispatch, without accepting negative waits in the report.
- No live comparison, cloud action or pilot activation. UI-ASYNC acceptance,
  exact first file and prefix, route, rollback rehearsal and explicit
  authorization remain separate requirements.

### 2026-12-26 — Keep a locked Express checkpoint out of ordinary scoring

- EXPRESS-02.19 (isolated): reproduced a PostgreSQL lock timeout in the
  full Raiju claim. Before reaching the nonblocking candidate query,
  priority refresh tried to replace a locked multipart resume reason with
  a FIFO reason. Exclude undated P0 rows using the same frozen wave
  evidence as ordinary dispatch, before the 1,000-row limit. Do not
  filter unexpected restore deadlines out of the evidence guard.
- The first-file regression holds the checkpoint in another transaction.
  An ordinary peer on the same source must advance while it is held.
  Only after release and a valid budget may P0 claim the original upload,
  with a separate lease and no AWS restore. A second regression parks
  8,000 synthetic P0 items (400 TB) with the switch off and checks that
  ordinary work still receives its score without consuming P0 attempts.
- Local results: 240 SQLite/offline checks passed; the ten skipped lock,
  plan and scale cases passed in the 39 PostgreSQL 16 checks. Four mixed
  simulations covered ordinary, Express, pressure and limited slack.
  With 30,001 objects the availability refresh took 56 ms cold and 12 ms
  warm. Ten claims on 10,001 ordinary items returned 40 distinct items
  (first 842.8 ms including commit, subsequent median 208.9 ms). These
  are isolated timings, not HTTP P95 or evidence of live throughput.
  UI-ASYNC acceptance, exact file, route, approved prefix, operational
  rehearsal and explicit pilot approval remain open.

### 2026-12-26 — Recheck exact first-file limits after observation

- EXPRESS-04.14z (isolated): six malformed final reports with matching
  byte counts and tags incorrectly cleared the first-file scope check.
  Use the same check for the prepared input and the final inspection:
  one object, one wave, exact byte cap, valid local IDs and consistent
  multipart-only counts and threshold. Missing or conflicting limits
  keep the scope check open. No new queries or provider requests.
- Local observer and evidence tests: 269 passed, plus all seven
  PostgreSQL-only cases run separately. Both prepared-file tests passed on
  PostgreSQL 16, including read-only CLI collection and offline pairing.
  This is not evidence for a real object. The approved non-root prefix,
  first STANDARD file and destination handoff are still needed on the VM.

### 2026-12-26 — Separate data retention from rollback evidence

- EXPRESS-06.26 (isolated): reproduced two false positives in format-15
  review. A same-revision restart and incompatible revisions of a shared
  configuration were reported as a single successful pairing. Compare
  configuration revision, route fingerprint and owner holds only for
  shared configurations. Report same-build and separate-execution gaps
  without invalidating the individual preservation checks or exposing
  private fingerprints. No new capture format or schema is needed.
- 181 offline review tests and 16 comparator tests passed. All five
  PostgreSQL 16 process scenarios passed across two runs (clean stop,
  lost creation, part and commit replies, operator pause). The last two
  ran in a fresh interpreter after a mid-suite import change. A local
  rehearsal cannot establish that the disabled artifact was installed
  on the host. Operational reversal, UI-ASYNC, scope and pilot approval
  remain required. No live activation or cloud operations.

### 2026-12-26 — Verify capacity at each restore deadline

- EXPRESS-01.3l (isolated): SQLite and PostgreSQL 16 reproduced a Raiju
  claiming a parked file on inconsistent evidence. The minimum and the
  only row both reported 600 s of slack for 1 TB due in two hours at
  810 Mbps or less. That backlog alone needs at least 9,877 s.
- Reconcile sorted deadlines, per-window and cumulative bytes, pending
  requests, occupancy, margin and copy cost against the independent
  forecast total. Empty windows do not establish an idle lane. Old
  incomplete points cannot grant work or count toward recovery.
- The same local claim now waits for two fresh measurements and retains
  the original multipart checkpoint. Tests cover deferred and due restores,
  missing final windows, part and commit reservations, and projection.
  For 150 local checks per case on decoded synthetic points, validation
  P95 was 0.083 / 1.813 / 12.887 ms at 5 / 128 / 1,024 deadlines,
  respectively. Queue preparation on disposable PostgreSQL 16 with
  800 closed and 16 active batches took 77.84 ms P95 over 20 iterations
  at 10 SQL commands each. No extra SQL for the deadline checks. These
  are not production latency measurements.
- No cloud or production activity. UI-ASYNC acceptance, exact handoff,
  live capacity evidence, operational reversal and pilot authorization
  are still pending.

### 2026-12-26 — Reconcile positive Express rates with their measurements

- EXPRESS-01.3k (isolated): a stored rate raised from 810 to 900 Mbps
  with unchanged 900 Mbps measurements could rearm a parked file and
  appear stable in shadow mode on SQLite and PostgreSQL.
- Reject rates above the measured or configured ceiling. When present,
  reconcile the three samples, cap and active forecast with the stored
  rate. This uses existing evidence, without extra reads. Hide invalid
  capacity in Queue without hiding batches or clearing risk warnings.
- Verified selection, shadow, restore admission, part and commit checks
  with isolated fixtures, including PostgreSQL reservation replay.
  No production or cloud changes. UI-ASYNC acceptance, approved prefix
  and file, live evidence, reversal rehearsal and pilot approval remain open.

### 2026-12-26 — Wake a waiting dispatcher for an eligible P0 file

- EXPRESS-06.2e (isolated): reproduced the inverse one-hour delay on
  SQLite and PostgreSQL 16. An ordinary retry owned the sole dispatcher
  when a file in the approved STANDARD batch became ready.
- Check the candidate and scope before locking an unclaimed task, then
  recheck task identity and readiness. Retain the original wave anchor,
  object retry time and all claim-time checks. No ad hoc archive support.
- 16 targeted tests passed across both databases, including revoked
  access, missing budget, mismatched scope, prior attempts, rollback
  and setup failures. No cloud operations or production activation.
  UI-ASYNC acceptance, first-file scope, live evidence, rehearsal and
  pilot approval remain pending.

### 2026-12-26 — Respect delayed P0 work without blocking ordinary copies

- EXPRESS-06.2d (isolated): reproduced a 64-task page hiding an ordinary
  dispatcher behind future P0 items or contradictory queue expiries.
  Filter before paging and in both ready counts. Schedule scoped work
  at the later of availability and retry; keep valid deferred demand in
  admission. Do not count a STANDARD item with a queue expiry as a
  future P0 copy. No change to live lease or reservation accounting.
- On both databases a delayed dispatcher held ordinary work on its
  source for an hour. Reuse an unclaimed P0 dispatcher during lane
  reconciliation, including after rollback, without advancing the
  file's retry. Leave attempts, backoff, errors and leased tasks alone.
- SQLite and disposable PostgreSQL 16: 35 targeted tests passed,
  including 100-file batches and operator pauses. Additional checks
  covered setup failures, expired leases and process restart: four
  simulated parts survived an urgent restore, followed by part five,
  one commit and an idle turn. No live I/O, activation or UI acceptance.
  First-file scope, operational measurements, rehearsal and approval
  remain required.

### 2026-12-26 — Distinguish observed input visibility from measurement time

- EXPRESS-01.3b (observation only): replaying lane cadence for the Dec 25
  21:06–21:16 UTC interval with matching build and boot found 28 physical
  measurements. Longest gap including edges: 23.082 s, below the 30 s TTL.
  Three polls still saw expired budgets and newer inputs. The historical
  summary cannot show whether those inputs were visible before expiry.
- Shadow diagnostics now correlate earlier reads of the same publication
  and measurement. Report only the count, with a consistency check in
  offline review. No new queries, pilot activation or scheduling changes.
  Use the next first-file collection, not a repeat generic sample. Keep
  UI-ASYNC, scope, rehearsal, capacity and pilot approval gates open.
- Validation: 285 shadow, evidence and restore-slack tests passed locally;
  seven PostgreSQL variants skipped. After tightening measurement identity,
  targeted reruns covered same-timestamp rate changes, publication changes,
  the read-only observation path and invalid visibility counts.

### 2026-12-26 — Keep Express source changes out of restore recovery

- EXPRESS-04.14y (isolated): reproduced the legacy reapproval transition
  for InvalidObjectState and RestoreNotAvailable after a P0 lease, even
  after pilot shutdown. Reproduced a late failure overwriting a successor
  lease and an inconsistent expired queue deadline requesting reapproval.
  Check the original lease and record STANDARD_SOURCE_MISMATCH instead.
  Keep existing checkpoints and AWS error codes. Unresolved OCI work
  takes precedence. Do not turn an expired P0 queue entry into a restore
  request or erase its deadline; ordinary restore reapproval is unchanged.
- Reject contradictory restore metadata in STANDARD listings, HEAD, direct
  GET and individual ranges. No new provider calls. The Queue uses its
  existing projected decision and both language catalogs.
- Validation with simulated providers: 75 SQLite/offline tests, 22
  PostgreSQL 16 tests (including restore preemption) and one Chromium
  language-switch test passed. The dispatcher tests compare the P0
  failure with ordinary Deep Archive reapproval under the same error.
- No live activation. UI-ASYNC, first-file scope and real file evidence,
  controlled measurement, operational rehearsal and approval remain open.

### 2026-12-26 — Bind the first Express listing to the approved request

- EXPRESS-04.14x (isolated): reproduced three incorrect previews on
  SQLite with identical file metadata but another bucket, another prefix
  or no bucket name. Require a matching bucket, prefix and two-entry
  request limit, exactly one result and no grouping, offset or cursor.
  Reject before staging, saving the first checkpoint or creating a wave.
  This only tightens single-file preparation; no new queries or provider
  calls, and no changes to ordinary paginated discovery.
- Local validation with simulated S3: 135 SQLite/offline checks passed
  (five PostgreSQL-only skips); eight targeted PostgreSQL 16 checks passed,
  including all three regressions, successful preview and revocation.
  Response fields: [S3 ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html).
- Live preparation and dispatch remain disabled. UI-ASYNC acceptance,
  exact approved scope, real file evidence, operational rehearsal and
  separate authorization are still required.

### 2026-12-26 — Separate ordinary and Express multipart calibration

- EXPRESS-02A.4b.3 (isolated): reproduced mixed batch percentiles, a
  duration extending outside the observer interval and an empty baseline
  checklist despite a settled Express reservation. Record the lane even
  when no part completed. Sample lanes and outcomes independently. Measure
  reservation admission through settlement. Pair only contained durations;
  retain activity and ambiguous-commit warnings independently of timing.
- PostgreSQL 16 with simulated providers: one pressure handoff, eight
  interrupted batches and six ordinary-path cases passed. The pressure
  case checkpointed four parts without a commit; missing responses and
  checkpoint failures did not become successful batch measurements.
- Offline, unpaired: the 20261225T211743Z and 20261226T122505Z bundles
  contained 58 and 693 successful legacy batch samples respectively,
  with zero invalid timing lines. No lane attribution can be inferred for
  them. These are not unique file counts. Real controlled timing, UI-ASYNC
  acceptance, approved scope, rehearsal and pilot approval remain open.
  No change to dispatch, retry, deadlines or provider requests.

### 2026-12-26 — Keep Express observations safe across projection upgrades

- EXPRESS-05.22 (isolated): reproduced an unknown validation scope for
  private observations during a full generation rebuild. Compare only the
  three known global Express keys using fresh derived inputs at a common
  instant, without publishing a sample, advancing a streak or clearing a
  veto. The switch fences the old estimate and requests an asynchronous
  observability refresh. Two distinct healthy post-switch measurements
  are required before the observer can return to STABLE.
- SQLite: the common-time comparison, readiness and full atomic switch
  passed. SQLite and PostgreSQL 16: the observation fence, remeasurement,
  historical upgrade, generation cleanup and rejection of unreceipted
  capacity tables passed. The historical fixtures now exclude later live
  inputs and include the project catalog needed by idle repair. No change
  to production migration rules, feature flags or cloud resources.
- This does not constitute UI-ASYNC acceptance. The approved prefix,
  first STANDARD file and route, operational rehearsal and explicit pilot
  authorization remain outstanding.

### 2026-12-26 — Distinguish Express pauses from dispatch history

- EXPRESS-05.21 (isolated): the global pilot Queue now separates paused
  wave IDs by batch, owner holds by configuration and global drain from
  earlier dispatch decisions. A paused wave may still have an active
  lease. Preserve the timestamped history and flag stale snapshots.
  No extra per-item reads. English and Portuguese Chromium checks covered
  live language changes, multiple pauses, expiry and clearing old holds.
- PostgreSQL 16: 800 closed runs, 16 open batches, eight paused waves and
  8,016 decisions. Twenty preparations and writes without commit took
  82.17 ms P95 and ten statements per cycle. The eight-reader HTTP test
  initially missed 500 ms (509.88 and 502.75 ms). Combining indexed clock
  and readiness probes into one statement reduced commands per request
  from 19 to 14. Across 40 authenticated ASGI requests the local P95 was
  328.71 ms (direct reads: 173.74 ms, 13 statements). No real network,
  pilot activation, cloud calls or production UI-ASYNC acceptance.
- Separate regression checks reproduced two fixture failures on both
  this change and the previous code (9cf0a230): SQLite schema-35 migration
  rejects unreceipted live capacity tables; PostgreSQL generation cleanup
  queries a missing migration_projects table in the minimal schema. Neither
  is counted as passed. The two-owner history guard and SQLite cutover
  checks passed.

### 2026-12-26 — Preserve operator holds across Express rollback

- EXPRESS-06.25 (isolated): reproduced matching rollback captures despite
  losing the event needed to resume a paused wave, or changing a source,
  project or global admission hold. Format 15 fingerprints the latest
  relevant marker for each paused wave, owner pause/archive/drain state
  and the global drain. Retake both sides of older captures. Pairing
  checks the shared drain and, for the same configuration, owner holds.
- A synthetic PostgreSQL 16 restart preserved four confirmed parts, an
  operator pause and a separate discovery cursor. Ordinary work could
  resume without another Express upload or commit. Matching evidence
  never releases a hold. No schema change, cloud call or live activation.
  The operational rehearsal, UI-ASYNC acceptance, exact approved prefix,
  first-file verification and pilot approval remain outstanding.

### 2026-12-26 — Pause a single-file P0 wave in place

- EXPRESS-04.14w (isolated): reproduced cancellation of STANDARD
  preparation, parked uploads and delayed retries on both engines. The
  operator pause now preserves these records and the original run. Project
  resume skips P0. Only a matching single-file dispatch artifact may lift
  a recorded wave pause; no grant, restore or replacement task is issued.
  An expired preparation lease can be reclaimed. An active lease or
  unsettled reservation blocks resume. A late confirmed delivery closes
  the wave without another copy.
- Reproduced a stale Raiju replacing PAUSED with TRANSFER_DRAINING across
  two PostgreSQL sessions. Reconciliation now rechecks the locked P0
  status and skips a busy or changed wave. 27 distinct P0 checks passed
  across SQLite and PostgreSQL 16, plus nine ordinary flow regressions
  and three Chromium checks including live locale switching. No schema
  change, provider access or operational authorization. The live rollback
  rehearsal, UI-ASYNC acceptance and exact first-file scope remain open.

### 2026-12-26 — Preserve the original batch during legacy recovery

- EXPRESS-04.14v (isolated): an unstarted paused P0 wave could be
  reassigned to a legacy successor on both engines. Deletion succeeded
  on SQLite and hit a foreign key violation on PostgreSQL. Refuse
  deletion and legacy import recovery before changing membership. Either
  frozen P0 record is sufficient, independently of dispatch activation.
- 23 integration and regression checks passed (SQLite and PostgreSQL 16),
  including missing-policy and missing-batch cases, ordinary recovery
  history and copy-only retry. Three Chromium tests passed including
  live language switching. No live pilot, provider or schema change.
  Direct wave resume remains unsupported; verify a safe in-place pause
  and resume path before operating the pilot.

### 2026-12-26 — Protect parked P0 copies from manual restore actions

- EXPRESS-04.14u (isolated): reproduced the legacy reprocess endpoint
  resetting parked queue entries even with the pilot off, plus manual
  scheduling of a restore task. Both SQLite and PostgreSQL 16 reproduced
  the four failures. A frozen P0 policy or batch now rejects these paths
  before mutation, including restore evidence refresh and individual
  recovery. A mixed manual queue request is atomic. Copy-only retry
  preserves the upload and does not authorize dispatch.
- 46 checks passed including eight focused cases across both databases,
  ordinary evidence recovery and the 66,000-object reprocessing regression.
  Twelve additional compatibility checks and three Chromium tests
  passed including the localized 409 before confirmation and no POST.
  No external provider call, activation or UI-ASYNC acceptance.

### 2026-12-26 — Keep observation windows on one measurement series

- EXPRESS-02A.1c (observe only): reproduced two stable polls spanning
  a cap change being counted as continuous, and a stale reading disappearing
  from the capacity checklist after recovery. Reset stable, whole-file and
  multipart streaks across incompatible inputs. Reuse the publisher's
  overlap rule; keep measurement IDs and context out of the JSON report.
  Retain unavailable-budget warnings without invalidating individual readings.
- Observer, restore slack, multipart and evidence suites: 285 passed, seven
  skipped in the SQLite run. Nine focused continuity cases passed including
  the added correction, disjoint history, generation and failure cases.
  The PostgreSQL 16 cap-change test also passed with the same bounded reads
  and no object scan. This is not a pilot approval. UI-ASYNC acceptance,
  approved prefix, real first-file evidence, operational rollback rehearsal
  and operator authorization are still required.

### 2026-12-26 — Honor wave reapproval holds across Express handoffs

- EXPRESS-02 / EXPRESS-04.14t (isolated): six reproductions on SQLite and
  PostgreSQL 16 showed that a reapproval flag without a status change could
  pass Sei enqueue, retain a ready slot and permit a new part. Screen the
  wave before paging, validate it again at handoff and before provider
  calls, and exclude held future demand without refunding live leases or
  unresolved reservations. Read-only scope identity stays independent of
  the temporary hold. No schema, ordinary dispatch or pilot switch change.
- 20 focused checks passed on both engines combined. Nine PostgreSQL
  boundary checks passed, including reapproval after creation marker,
  final source read and commit intent. The SQLite priority, admission and
  dispatch-window run passed 186 checks, with 347 database-specific
  variants skipped. Simulated providers only; no operational acceptance.
- Both PostgreSQL worker restart scenarios passed (full window and
  tail only). The held worker made no simulated S3 or OCI calls and
  preserved four parts. After the hold and restore pressure cleared,
  each run uploaded only the one-byte tail, committed once and stayed
  idle. Pilot disabled; UI-ASYNC, approved prefix and real first-file
  observation, operational rollback and explicit permission remain open.

### 2026-12-26 — Preserve P0 pipeline ownership across rollback

- EXPRESS-06.24 (isolated): reproduced a change to PAUSED passing the
  comparison on PostgreSQL 16. Format 14 requires verified run ownership
  on both sides, including at least one linked run for admitted batches.
  An unfinished listing without runs remains valid. Compare the run state,
  completion stamps, planner settings, child parameters and reapproval holds
  without exporting raw prefixes or parameters. Keep the 512-run limit
  and reject child parameters over 32,768 characters. Recapture both
  sides with the new SQL; no schema change is required.
- 175 evidence checks and 23 rollback checks passed; eight SQLite
  variants skipped because the SQL requires PostgreSQL. The isolated
  two-batch lost-commit rehearsal also passed across worker
  restarts. This is not an operational rollback or a grant. The pilot
  remains disabled pending UI-ASYNC acceptance, approved prefix and
  first-file evidence, capacity, operational rehearsal and authorization.

### 2026-12-26 — Enforce pipeline holds throughout P0 dispatch

- EXPRESS-02 / EXPRESS-04.14s (isolated): SQLite and PostgreSQL 16 both
  reproduced a paused run passing the last part check and a subsequent
  reauthorization. A 100-file SQLite batch also returned a claim candidate
  even though the ready count was zero. Require a scheduled or in-progress
  run with no completion stamp for new work. A paused run no longer creates
  future demand, but leases and unresolved reservations are not refunded.
- Tested the pause before Sei enqueue, after part reservation and before
  commit, resumption with the original checkpoint, and revocation while
  paused. The revoked panel distinguishes a lifecycle hold from a damaged
  checkpoint. Its existing singleton query also checks the wave, project,
  source and drains. Chromium passed the EN-US/PT-BR language switch.
- Final focused runs: 34 SQLite and 12 PostgreSQL checks passed; two SQLite
  variants of PostgreSQL-only tests skipped. Forty scope checks at 100
  files: eight SELECTs per check, local P95 60.40 ms. This is not service
  latency or production acceptance. Pilot remains disabled; no provider I/O.

### 2026-12-26 — Preserve post-commit audit and retry evidence

- EXPRESS-06.23 (isolated): reproduced three undetected changes in PostgreSQL:
  lost Deep Audit receipts after commit, altered retry context and changed
  working parts without an upload ID. Format 13 compares these fields even
  when queue counts are unchanged. Orphan parts do not satisfy checkpoint
  coverage. Neither raw receipt data nor retry text is exported.
- Both captures must use format 13. The comparator rejects older captures,
  impossible parked counts and incomplete evidence. The SQL refuses to
  fingerprint a batch over the 64 MiB combined variable payload limit.
- 22 capture/comparison checks passed across SQLite and PostgreSQL 16,
  including the three regressions and the size limit. All 175 offline
  pilot evidence checks passed. Four two-batch worker restart rehearsals
  passed on PostgreSQL 16 with simulated providers: clean stop and lost
  replies to create, part upload and commit. This does not replace the
  operational rehearsal, UI-ASYNC acceptance or pilot authorization.

### 2026-12-26 — Rollback after losing the multipart creation response

- EXPRESS-06 (isolated): exercised the Raiju copy path, two batches,
  PostgreSQL 16 and fresh worker processes with simulated providers.
  The creation marker was durable before the single request. No upload
  ID, part, commit or lane reservation was recorded. The retry report
  and Express history retained EXPRESS_CREATE_UNCONFIRMED independently
  of FIFO priority refreshes. No marker appeared in the four CSVs.
- The lost-create restart test passed in 83 s. Both staged discovery
  and the marker survived simulated maintenance and ordinary delivery.
  Reintroducing the test approval did not issue any provider request.
  The marker comparison passed while the pilot review correctly refused
  checkpoint coverage. Separate offline checks: 14 passed, 5 PostgreSQL
  checks skipped on SQLite. This does not establish OCI state or replace
  an authorized operational rehearsal, UI-ASYNC acceptance or pilot approval.

### 2026-12-26 — Keep the revocation panel usable during contention

- EXPRESS-05 / EXPRESS-06 (isolated): both configuration reads failed
  under PostgreSQL locks on reservations or multipart receipts, even
  though the revocation POST was independent. Bound the control read
  and retry only the exact decision after a lock or statement timeout.
  No incremental scope or new grant is offered from this partial read.
  Another source or batch never gets the revoke action. A locked
  decision itself fails closed. Stale revocation attempts were rejected.
- Two PostgreSQL reproductions failed before and passed after the fix.
  Targeted runs: 20 passing and 4 skips across both databases, then
  5 PostgreSQL checks passed (2 SQLite variants skipped), including
  a stricter 30 ms lock timeout and recovery of the outer transaction.
  SQLite scope/control regression: 57 passing, 5 skips. Chromium: 14
  passing including English/Portuguese switch and confirmation. Runs
  overlap. No production access or cloud calls. This does not replace
  the operational rollback rehearsal or authorize the pilot.

### 2026-12-26 — Block unsafe reauthorization without obstructing revocation

- EXPRESS-02A.3d.30 (isolated): reproduced acceptance of a second grant
  with a creation marker but no upload ID. For the same revoked singleton
  batch, check the indexed local member and multipart geometry again.
  Block an uncertain checkpoint and distinguish retained delivery history.
  Revocations acknowledge the decision without querying checkpoint tables.
- 26 targeted dispatch cases passed on SQLite and PostgreSQL; the final
  serial regression passed 10 cases (one skip), including both locked-table
  revocations and the worker restart. A concurrent suite had returned
  EXPRESS_REFRESH_REQUIRED during setup; the case passed in isolation.
  Chromium verified both languages. No real provider calls.
- In the PostgreSQL process exercise, revoke during four simulated
  part calls, retain four receipts, allow the urgent restored file first,
  and keep P0 parked through restart. Only after reauthorization did part
  five and a single commit run. The idle cycle issued no additional calls.
  This does not replace the operational rollback rehearsal, accepted
  UI-ASYNC metrics, exact handoff prefix, first-file evidence or pilot approval.

### 2026-12-26 — One preparation decision per configuration page

- EXPRESS-05 (isolated): an admin opening an incremental configuration
  issued four preparation reads. Reuse one grant snapshot for the panel,
  discovery availability, summary and row actions; no cross-request cache.
  A standard observer build still issues zero grant reads on this path.
  Actions and workers recheck independently. Do not send the proposal
  or fingerprint to the browser.
- Two runs of 14 focused tests on SQLite and PostgreSQL 16 passed,
  including the query budget, held and revoked states, role restrictions,
  frozen scope and pagination. This does not measure production HTTP P95.

### 2026-12-26 — Enforce the reservation hold during authorization

- EXPRESS-02A.3d.29 (isolated): reproduced three gaps with an expired
  commit reservation and a simulated lost part reply. Reject new
  preparation grants and suspend existing preparation while held.
  Both admin panels warn before a new grant. Keep revocation available
  and allow an active dispatcher to finish its own reserved batch.
- 61 preparation/dispatch tests passed across SQLite and PostgreSQL 16;
  the five PostgreSQL-only checks skipped SQLite. Four Chromium cases
  passed with English/Portuguese switching. No cloud calls or pilot.

### 2026-12-26 — Detect unresolved reservations in Express observations

- EXPRESS-02A.3d.28 (isolated): add a redacted multipart reservation
  flag to the existing control read. A bound capture must observe no
  hold at either edge, even after lease expiry or grant revocation.
  Offline review flags missing, held or changing evidence across both
  edges and the bundle. Samples cannot prove uninterrupted absence.
- 85 shadow and diagnostic tests and 175 offline evidence cases passed.
  The prepared-scope PostgreSQL check retained four reads, without
  inventory scans. No reservations were cleared and no pilot enabled.

### 2026-12-26 — Preserve Deep Audit evidence on assisted recovery

- EXPRESS-02A.3d.27 (isolated): reproduced a false Deep Audit failure
  after recovery with missing historical JSON. A changed part ETag
  during the simulated HEAD also went undetected. Compare the exact
  normalized receipts across both reads, then write their audit JSON
  in the delivery transaction. A read-only check does not repair data.
- 88 recovery cases passed on SQLite and PostgreSQL 16. A subsequent
  Deep Audit accepted the original bytes and rejected a modified tail.
  Running two restart fixtures against the same database caused a
  consolidator lock conflict at setup in one run. The five-part process
  rehearsal passed separately with one delivery, no replay, one wave
  completion and all five receipts retained for audit. Use a dedicated
  database for each concurrent bootstrap. No live provider or pilot.

### 2026-12-26 — Validate Express receipts before reserving commit

- EXPRESS-03.38 (isolated): reproduced a shared grant left behind after
  local SDK request assembly failed before any commit call. Also reproduced
  a short-tail selection based on a malformed receipt. Selection, demand,
  worker reuse and assisted recovery now agree on receipt shape.
- A five-byte synthetic resume reused the first four bytes and requested
  just the last byte under a fresh grant. A veto, an extra receipt or an
  assembly failure left no new reservation and sent no data. Valid receipts
  needed no re-upload. Unknown outcomes remain held; no automatic release.
- Local suites: 75 passed, 67 skipped. PostgreSQL 16: 35 distinct selected
  cases passed across dispatch, scope and recovery, including the six
  resume cases. Simulated providers only. UI-ASYNC acceptance, the approved
  prefix and the pilot decision remain separate gates.

### 2026-12-26 — Remaining scoped demand after multipart checkpoints

- EXPRESS-03.37 (isolated): reproduced an unnecessary hold on a new
  temporary restore with 1 GB spare and 512 MiB left in a 50 GiB file.
  Price the remaining part of unleased, scoped P0 work only when the
  local contiguous receipt prefix agrees with the progress counter.
  Keep full demand on gaps or malformed evidence. Keep active leases,
  unresolved part grants and unscoped accounting conservative.
- With 500 MB spare the restore still waits. Sei reused the staged
  manifest and issued one simulated job after receipt confirmation,
  without spending a retry. Local regression: 40 passed. PostgreSQL
  selection: 38 passed, two SQLite variants skipped. A separate scope
  cap test passed: 100 synthetic uploads, 9,900 receipts, one aggregate
  per decision, indexed part reads and P95 348.25 ms over 20 checks.
  The unscoped 400 TB control measured 160.96 ms P95 over 60 checks.
  Not production throughput, delivery evidence or pilot approval.

### 2026-12-26 — Destination ownership through issuance

- EXPRESS-04.14r (isolated): reproduced an archived identity owner
  passing first-file review and both an active conflict and an archived
  identity owner passing after reservation. Check across projects at
  route validation and frozen-batch verification, including the last
  SDK guard. Fail closed beyond 256 relevant peer routes. No cloud
  existence claim or change to dispatch authorization.
- Combined exact wave membership with the bounded wave query. PostgreSQL
  16 also chose a sequential scan of 8,113 objects during concurrent
  checks; a lateral primary-key lookup restored 100 indexed probes for
  100 members. Synthetic scope P95 81.30 ms (eight reads), complete
  preflight P95 315.29 ms (40 checks, four concurrent).
- Local regression: 137 passed, six skipped before the PostgreSQL join
  change; seven focused SQLite checks passed again. PostgreSQL-enabled
  selection: 19 passed, two SQLite variants skipped. No pilot activation.

### 2026-12-26 — Distinct sampled opportunities

- EXPRESS-02A.1b (isolated): four false continuities reproduced across
  positive observer polls. Break the run on a backwards measurement
  or publication, or if the prior budget cannot reach the next
  publication. Check the remaining file margin and the first part's
  strict checkpoint cutoff independently. Preserve individual poll
  totals. Use the dispatch deadline calculation with no extra SQL.
- Observer, multipart and offline review regression: 246 passed,
  six PostgreSQL variants deselected. Eight focused checks passed
  separately (overlapping selection), including the persisted observer,
  reservation parity and a 121-poll simulation with a checkpoint gap.
  The final opportunity showed one measurement rather than 121; the
  review flagged missing confirmation. No production evidence or
  authorization. Earlier summaries cannot establish this continuity.

### 2026-12-26 — Recovery after invalid observations

- EXPRESS-01.3j (isolated): reproduced six invalid histories counting
  toward a two-measurement recovery. With a one-second mismatch between
  the saved and embedded publication times, the SQLite consolidator
  reported STABLE after just one good measurement. Check history before
  carrying the streak forward, using the existing bounded snapshot read.
  Unreadable history does not suppress newly measured restore pressure.
- 26 local policy and SQLite checks, eight Queue, observer and mixed-load
  checks, and three PostgreSQL 16 checks passed. The real claim path held
  MULTIPART_RESUME with zero attempts on the first healthy input, then
  leased once with the same upload checkpoint on the second. Corrected
  inputs and failed publications still veto early claims. Synthetic data
  only; no provider calls, route promotion or pilot activation.

### 2026-12-26 — Physical measurement lifetime

- EXPRESS-03.36 (isolated): reproduced a restore allowance with a
  one-second mismatch between publication and observation. Reject that
  mismatch and prevent a new publication from extending the 30-second
  lifetime of the newest lane measurement. A simulation result is not
  an observed capacity grant. Cover restore admission, part and commit
  reservations, and both new and previously stored Queue projections.
  Keep batch data and existing risk warnings visible.
- PostgreSQL bootstrap exposed a test that republished an expired sample;
  the competition test now measures after bootstrap. Ten PostgreSQL
  checks passed. Both database backends verified the part/commit veto
  and recovery. Four Sei checks passed: hold without spending retries,
  reuse the manifest after recovery, issue one simulated request. The
  final local Queue, lifetime and reservation selection passed 23 checks.
  No live restore, pilot activation or UI-ASYNC acceptance.
- Eight local readers, 40 requests: PostgreSQL direct / authenticated
  ASGI P95 was 200.22 / 518.47 ms first (HTTP target missed), then
  183.29 / 332.00 ms in isolation. Both runs kept one measurement query
  per read and no object scan. A failed partial publication hid the
  rates and retained risk until expiry (HTTP P95 306.75 ms, no lane
  measurement query). All three rerun checks passed. The rerun does
  not establish a production latency guarantee.

### 2026-12-26 — Scoped worker reads

- EXPRESS-04.14q (isolated): read the 15 persisted identity fields
  without refreshing worker inventory instances. A database-only version
  change vetoed issuance even with the old object in memory. PostgreSQL 16
  used 100 indexed object probes for the 100-item batch. Kept four-way
  preflights, a separate snapshot per part and the original timeouts;
  the experimental two-reader throttle increased end-to-end latency.
- Local measurements (40 checks per run, 8,000 queued restores, 100,000
  samples): membership cursor P95 27.56 and 28.40 ms before, 23.08 ms
  after. Complete preflight P95 394.73 and 451.11 ms before, 444.64 ms
  after, 562.25 ms with another suite running. No general speedup or
  production timeout resolution established. Eight PostgreSQL checks
  passed in the combined safety run and 130 local tests passed with
  73 skips in the non-PostgreSQL selection. No network transfer or activation.

### 2026-12-26 — Short-circuit restore risk

- EXPRESS-03.35 (isolated): stop on the first veto without sorting the
  queue. Both probes retain one snapshot. PostgreSQL 16 checked all
  8,002 active items with no risk (26.525 ms in EXPLAIN ANALYZE);
  with all 8,000 archive copies urgent it needed two indexed probes
  (0.076 ms). The last-item, concurrent refill and 36 cost-boundary
  comparisons passed. Seven distinct PostgreSQL checks passed; the
  SQLite selection passed 54 with 24 skips.
- No general latency improvement demonstrated. Mixed-deadline P95 was
  140.60 ms before and 147.69 ms after; four-way full preflight P95
  was 693.77 ms on the rerun. Clean queues still require all probes.
  Keep the 250 ms per-statement limit and fail closed on timeout.
  Neither production capacity nor the pilot is approved.

### 2026-12-26 — Incremental run ownership

- EXPRESS-04.14p (isolated): reproduced acceptance of a frozen batch
  after deleting its run owner in SQLite. The bounded membership read
  now checks ownership, planner, STANDARD scope, child parameters and
  revision against the approved batch and wave policy. SQLite and
  PostgreSQL 16 both parked Sei on ownership loss immediately before
  enqueue, retained its receipt and resumed once on fixture repair.
  No restore or provider request. The disabled pilot remains disabled.
- Local PostgreSQL at 100 objects: eight reads, 143.93 ms P95 over
  40 scope checks. With concurrent test load one preflight hit the
  statement timeout in the restore risk query and blocked issuance.
  The isolated rerun passed 40 part checks at width four (587.92 ms P95
  end to end, 68.85 ms P95 for identity). This is not operational
  acceptance. Investigate query cost without relaxing the guard.

### 2026-12-26 — Worker acknowledgements during rollback

- EXPRESS-06.22 (isolated): PostgreSQL reproduced a false hold with a
  40-second-old Raiju acknowledgement. Format 12 applies the 30-second
  Express recovery bound to all six components in each phase, checks
  the open run and one revision per phase, and rejects different worker
  revisions across the two baseline captures. Recapture both sides.
  Passed 179 local checks and eight PostgreSQL 16 checks, including
  stop, lost part and lost commit across simulated worker restarts.
  These checks do not demonstrate a real installation or authorize
  resumption. UI-ASYNC, operational rollback and pilot gates remain open.

### 2026-12-26 — First-file metadata validation

- EXPRESS-04.14o (isolated): malformed offsets such as `+00:60` and
  unbalanced ETag quotes could reuse a valid first-file fingerprint.
  Six SQLite cases reproduced the issue across preparation, inventory
  and simulated listing. Reject ambiguous inputs without rewriting the
  observation. Valid UTC offsets and single-pair quoting retain their
  original identity. The read-only CLI, admin actions, inventory review,
  listing and frozen inspection passed nine PostgreSQL 16 checks.
  The broader SQLite run passed 128 tests with five skips. A focused
  rerun covered opaque tags and frozen scope (two passed). No listing
  or authorization on a live installation.

### 2026-12-26 — Restore protection during queue refill

- EXPRESS-03.34 (isolated): reproduced an Express claim and a new
  temporary restore decision that missed an urgent file under PostgreSQL
  READ COMMITTED. The file entered the queue between separate queue and
  inventory reads. Both decisions now see one snapshot of the handoff and
  defer without taking a lease or changing the multipart checkpoint.
- PostgreSQL 16 verified both concurrent cases and the 400 TB synthetic
  demand rehearsal. The SDK preflight used seven statements instead of
  eight, retaining the sparse expiry index and object primary-key probes.
  With 100,000 measurements and 8,000 waiting restores, 40 checks measured
  148.87 ms P95 locally. No provider I/O, pilot grant or production SLA.
- Independent Raiju processes served the urgent restore before resuming
  only part five and committing once with injected clients. The targeted
  PostgreSQL runs passed six tests. The local policy and SQLite regression
  passed 195 tests with 72 skips. See the [rehearsal](express-pilot-readiness.md).

### 2026-12-26 — First-file destination ownership

- EXPRESS-04.14n (isolated): reproduced four false passes when two S3
  keys resolved to one local OCI destination: a NEW result, an attempted
  listing, a successful admission after preview and a missing veto after
  part reservation. The first-file checks now block these cases. Tests
  use simulated clients; no production inventory, listing or transfer.
- PostgreSQL 16 exercised the exact source/destination and legacy key
  indexes with 4,000 additional synthetic records and no sequential scan.
  The preflight and frozen-batch checks reuse existing reads. This does
  not prove that the remote object is absent or reserve the destination.

### 2026-12-26 — Restore slack before queue insertion

- EXPRESS-03.33 (isolated): reproduced admission before refill at exactly
  six hours of viable slack, including after cancellation. At a ten-hour
  deadline, a three-hour buffer, one hour of copying and twelve minutes of
  retries leave only 5h48. The old wall-clock check also missed the risk
  before simulated multipart creation, upload and commit.
- The live guard now uses each object's planned service time and retry
  allowance before enqueue. The PostgreSQL index `ix_objects_express_slack`
  covers known and missing deadlines. The previous undated-only index does
  not qualify; neither index is built or dropped on an existing installation
  during an update. See the [operational check](express-pilot-readiness.md).
- Local PostgreSQL 16: 8,000 waiting files, 40 risk checks P95 151.03 ms;
  with 100,000 measurements, 40 full SDK preflights P95 188.40 ms. The
  indexed prequeue check required no extra SQL round trip. No production
  measurement, pilot activation or cloud operation.
- Independent Raiju processes with simulated providers: an urgent restore
  observed during four in-flight uploads parked the fifth part before
  refill. The ordinary copy finished first, all four checkpoints survived,
  and only the final part and one commit ran after recovery. The idle
  process issued no duplicate write. Final targeted runs: 72 passed, 14
  SQLite variants skipped for PostgreSQL-specific behavior.

### 2026-12-26 — Offline restore protection check

- EXPRESS-03.32 (isolated): diagnostic bundles include the catalog status
  of the sparse restore index. Offline review requires a matching build
  and boot before using that status. Missing evidence, catalog errors and
  unknown values do not confirm readiness. Tested diagnostic isolation,
  redaction and all six offline status cases. No index build, authorization
  or provider call is performed by this check.
- Five migration checks passed on SQLite and disposable PostgreSQL 16,
  including upgrade and reapplication without creating the optional index
  or seeding dispatch authority. The broader local Express run passed 506
  tests with 449 skips. This does not qualify a production runtime.

### 2026-12-26 — Dispatch prerequisite visibility

- EXPRESS-03.31 (isolated): the scoped admin panel shows missing or
  incompatible restore protection separately from the authorization.
  Existing grants remain revocable. No status query is added on the
  observer release. Tested missing and incompatible indexes, explicit
  preparation, risk checks and revocation on disposable PostgreSQL 16.
  Targeted regression: 22 passed, three PostgreSQL-only SQLite variants
  skipped. Five browser and catalog checks passed, including live language
  switching. No real grant, DDL on a live installation or provider access.

### 2026-12-26 — Undated restores before queue insertion

- EXPRESS-03.30 (isolated): reproduced missing protection in restore
  admission, upload creation, part upload and commit. A sparse index
  protects current undated GLACIER and DEEP_ARCHIVE restores outside the
  queue. Tested recovery with a confirmed safe expiry, cancelled rows,
  grant refusal, revocation, explicit online preparation and index plans.
  PostgreSQL 16: 40 pre-issue checks, 8,000 queued objects and 100,000
  measurements; local P95 137.21 ms. Not production evidence. Existing
  installations require the [index check](express-pilot-readiness.md)
  before dispatch. The authorization and UI-ASYNC gates remain closed.

### 2026-12-26 — Multipart commit timing boundaries

- 734c5dc6: the worker separates local checks, SDK time and receipt
  persistence. A veto without a commit attempt emits no sample.
- 8e936a49: offline review isolates legacy observations, excludes commits
  crossing the start of the paired interval and flags unconfirmed outcomes
  and Express attempts during baseline observation.
- Local checks: 71 parallel-worker and timing tests across SQLite and
  PostgreSQL; 184 calibration, telemetry and evidence checks including
  the additional sampling tests. The suites overlap. The synthetic
  SQLite veto rerun passed all seven cases. Two independent-process
  PostgreSQL cases passed with injected providers: lost commit response
  followed by assisted recovery, and urgent restore before commit followed
  by a commit-only restart without another part upload.
- EXPRESS-02A.4b still needs controlled evidence under load. No change
  to the guard or pilot. UI-ASYNC acceptance, the exact prefix and first
  STANDARD object, capacity evidence and operator approval remain required.

### 2026-12-26 — Observation across grant changes

- bd7f5408: a drained lane with a valid dispatch grant still refused
  missing, zero and stale throughput. Positive synthetic capacity
  permitted screening again without creating a lease. SQLite and
  PostgreSQL both passed.
- 5d02fa89: read the persisted preparation and dispatch states and
  revisions in one SELECT at each observation edge and in runtime.json.
  Bound first-file observations refuse uncertain or unrevoked controls
  before polling and discard changed evidence. Unbound reports retain
  capacity diagnostics. Offline review flags missing or changed decisions
  separately from the application switches. No scope fields exported.
- 38efa23f: the admin panel on scoped builds now warns about the
  opposite phase or a different batch before offering a decision.
  No new read on the ordinary build. Authorization tests passed
  40 cases (four PostgreSQL-only cases skipped on SQLite); the
  single-query dispatch panel rerun passed 14 cases. Three Chromium
  scenarios passed with EN-US/PT-BR switching and no page reload.
- Local results: 157 offline reviews passed; 84 observer and maintenance
  checks passed including locked-table isolation. The additional bound
  CLI and timing checks passed in a 57-test subset. Prepared-scope
  PostgreSQL CLI round trip passed (SQLite intentionally skipped).
  This does not establish uninterrupted revocation or real VM capacity.
  See the [operational checks](express-pilot-readiness.md). The live
  prefix, exact STANDARD file metadata, destination verification,
  UI-ASYNC acceptance, rollback and attended pilot remain outstanding.

### 2026-12-26 — Restart with persisted dispatch decisions

- 87bb9e76: reproduced NO_WORKER after revocation, urgent delivery and
  reauthorization. The drained controller recorded zero eligible work
  despite eight host slots. Screen one scoped multipart candidate only
  after a known idle decision with no live or observed leases, no active
  workers, positive host capacity and all existing guards. Neither
  unknown state nor a controller with no capacity qualifies.
- PostgreSQL processes with simulated providers: the urgent arrival,
  pre-commit and eight-reader tests passed using persisted grants. Queue
  P95 was 357.65 ms over 40 local ASGI reads (19 statements each).
  After fixing the drained-lane case its dedicated rerun passed: revocation
  with four parts in flight preserved all four, ordinary urgent delivery
  completed first, a fresh process stayed parked, a new grant and normal
  controller pass released one dispatcher, only part five was sent and
  one commit recorded. A final idle turn did not replay delivery.
  Capacity/controller regressions: 34 passed, one skipped. This does
  not measure the VM or establish UI-ASYNC acceptance or OCI integrity.

### 2026-12-26 — Revocation and rollback evidence

- d54dd2aa: reproduced preparation being allowed with a previous
  unrevoked transfer decision. Require reciprocal revocation, even for
  an expired decision on a different source. Serialize new decisions in
  PostgreSQL without blocking emergency revocation on the issuance lock.
  Authorization checks: 36 passed, four SQLite lock cases skipped; three
  Chromium tests passed across EN/PT.
- e507f534: rollback evidence format 11 requires schema 171, both grants
  absent or revoked and the same control fingerprint before and after
  maintenance and across paired jobs. Evidence tests: 154 passed, five
  PostgreSQL-only cases skipped on SQLite. Three additional PostgreSQL
  rehearsals passed (stop, lost part, lost commit) on an isolated database.
  Running two consolidators on the same test database initially failed
  to settle the projection; do not run these suites concurrently there.
- No production change. UI-ASYNC acceptance, exact prefix and STANDARD
  first-file evidence, route and capacity validation, operational reversal
  and attended pilot approval are still required.

### 2026-12-26 — Separate dispatch authorization

- Schema 171 (5bb65cbb) starts empty. A normal release still cannot authorize
  transfer. The scoped artifact additionally needs an explicit, audited
  ADMIN decision for the exact job and file. The one-hour grant is
  invalidated by revocation, release, boot or maintenance changes.
  A new grant cannot be used by a dispatcher holding the old revision.
- Exercised the actual controller, Sei preparation, queue selection and
  Raiju write checks with synthetic inputs. SQLite/PostgreSQL: 19 passed
  and one SQLite skip for a PostgreSQL lock test. Three browser tests
  passed in EN/PT, including confirmation, revocation and a lost web response.
  The broader local suite recorded 295 passes and 436 skips. Separate
  checks cover the empty migration and bounded SQL under long history.
  The final multipart boundary run passed 37 cases (one SQLite skip).
- With four simulated parts in flight, eight local ASGI clients reading
  Queue five times each measured 501.64 ms P95 under concurrent test
  load (above target) and 337.23 ms on repeat, both at 19 statements
  per request. This is not sustained production performance or UI-ASYNC
  acceptance. That benchmark simulated grant approval; the
  separate control suite exercised real local grant reads. Both initially
  failing scenarios passed on targeted rerun. All four cross-source
  refill scenarios passed together after isolating the timing poller.
- [Operator procedure](express-pilot-readiness.md#one-file-dispatch-authorization).
  Evidence is still needed for the actual prefix and first STANDARD file,
  destination, sustained spare capacity, UI-ASYNC acceptance, operational
  rollback and explicit supervised pilot authorization. No production
  operation, cloud request or pilot activation is part of this change.

### 2026-12-26 — Reauthorize an interrupted preparation

- After the preparation control (0d6251eb), the same file can be
  reviewed again after revocation. Pending work must match the original
  grant, revision, job, prefix and staged observation. The admin must
  confirm that specific job. No second batch or implicit transfer.
- 22 first-file and grant tests passed (2 skipped); the expanded
  interruption matrix passed 8/8 across PostgreSQL and SQLite. Both
  browser scenarios passed in EN/PT. The preview and the saved choice
  resumed without a second LIST. The pre-response interruption kept
  its original job, with no unverified data or wave. All checks isolated.

### 2026-12-26 — Operational control, preparation only

- Added the admin-only local review in Configure wave. Normal releases
  expose no preparation action. Schema 170 adds an empty singleton control.
  A separately approved preparation build can bind one listing for one hour
  to the reviewed file, route and build. No transfer authorization.
- Isolated checks: 10 Chromium cases (including EN/PT switching),
  9 authorization cases across SQLite/PostgreSQL (one SQLite row-lock
  case skipped), 14 targeted preparation/migration cases across both engines.
  The broader SQLite run passed 156 checks (137 skipped). Revocation during
  simulated LIST preserved the checkpoint without staging the response;
  the positive case materialized one wave and zero transfer or restore tasks.
- Still pending: UI-ASYNC acceptance, exact isolated non-root prefix,
  first-file identity and current destination validation, explicit live
  listing approval, independent dispatch authorization, stable capacity
  evidence and the monitored pilot. No live change or recurring release.

### 2026-12-26 — First-file handoff and pending operational input

- Local checks only: d098c877 preserves unassigned transfer evidence;
  a4cba789 adds the [read-only first-file check](express-pilot-readiness.md#check-the-proposed-file-before-creating-a-batch).
  The subsequent bound inspection checks the original request again.
  Both PostgreSQL restart scenarios passed with the frozen request:
  no dispatch while disabled, mismatched or under pressure; one final
  part and one commit after recovery, including the one-byte tail case.
  These are isolated runs, not VM capacity or real delivery evidence.
- The 2026-12-25 21:35 UTC bundle (a2c308f4) identified the planned
  Express source as project 2, source 71, region aligned, no recorded
  source scope conflict, and no matching configuration or pipeline run
  in either complete metadata export. Its whole-bucket inventory was
  last discovered on Dec 22. This is not a current file observation.
  The last ten minutes contain 28 rate samples averaging 779.47 Mbps,
  not a new shadow budget. Keep both approvals off. Obtain the private
  exact STANDARD metadata, non-root handoff prefix and intended route
  on the VM before preflight. Do not repeat a generic 50 GB observation.

### 2026-12-25 — Express observation and next gate

- Paired 21:06–21:16 UTC observation and 21:17 UTC bundle (a2c308f4,
  same boot, pilot off): 118 AT_RISK, 3 EXPIRED budgets, no stable
  interval. The worst window carried 24.72 TB at 446.229 Mbps; it
  would require at least 734 Mbps before any safety margin. Do not
  infer that restores expired from these budget states.
- The 121 reads covered only 599.947608 seconds. Schedule the last
  read from the first completed read, preserving actual timestamps
  and the ten-minute minimum. Observer, evidence, multipart simulation
  and slack regression: 127 passed, one skipped locally.
- No rollout. Wait for changed restore pressure and the exact first
  STANDARD file size before collecting new paired evidence. UI-ASYNC
  acceptance, scope approval and pilot authorization remain separate.

### 2026-12-25 — Scoped multipart selection (isolated)

- EXPRESS-02A: screen the first full part of an explicitly approved
  STANDARD upload instead of requiring space for the entire object.
  Use the stored size on resume unless the complete local receipt
  prefix supports a short tail or commit. Never infer receipts from progress.
  A positive screen does not grant I/O: the worker must still reserve
  each exact batch under the lane lock and recheck before issuance.
- Tested with SQLite and isolated PostgreSQL: two equal-size files
  with 512 MiB and 64 MiB parts, strict checkpoint and expiry boundaries,
  recovery, negative slack and a second P0 blocked between grants.
  Ordinary leases still count in full. The production switch remains off.
- The five-second guard is provisional. Observer evidence alone does
  not validate tail latency, authorize a pilot or resolve an uncertain
  provider response. Real load calibration remains pending.

- EXPRESS-02A observation: with the exact candidate size, count stable
  polls by the number of parts that fit a new upload (0–4 or unknown).
  Report partial-only opportunities without changing whole-file evidence.
  105 observer and evidence tests passed, including the two-SELECT
  read-only path on PostgreSQL and rejection of contradictory counts.
  See [pilot readiness](express-pilot-readiness.md) for interpretation.

### Publicação e situação operacional

- A trilha Express está na `main`. A revisão `0a5811aa` inclui a
  triagem conjunta e a validação do limite de banda vigente no
  observador, na Queue e nas decisões de despacho e admissão.
  O contrato de schema dessa revisão é 159 e
  `app/express_priority.py` mantém `PILOT_ENABLED = False`. A publicação
  não confirma instalação na VM nem habilita discovery ou despacho P0.
- Regressão na revisão `1379cb9c`: 36 casos aprovados em SQLite e
  PostgreSQL 16 isolado, incluindo observador somente leitura, admissão,
  Queue com leitores concorrentes e triagem do bundle. A variante
  PostgreSQL verifica duas consultas SELECT por leitura do observador,
  sem acesso ao inventário. Não confirma cadência ou latência da VM.

### Histórico da integração

- Candidata local: `integration/express-p0-current-main`. Integra a trilha
  Express até `60cb4776` e a correção do Status da main (`29ba3c7d`).
- O manifesto e a migração da candidata declaram a revisão 159. O piloto
  permanece desativado no código; a integração não autoriza instalação,
  mudança de configuração nem uso de AWS/OCI.
- No Chromium, passaram cinco cenários do modal incremental e o fluxo
  integrado de cadastro e listagem manual. Nesse fluxo de teste, o piloto
  foi habilitado somente por fixture; o cadastro não iniciou discovery.
- Os ensaios PostgreSQL que usam o consolidador devem ser executados em
  série ou em bancos separados: o lock consultivo é por banco, não por schema.
  Não confundir disputa entre suítes com falha de despacho do Express.
- Regressão dirigida em série: 17 testes passaram e um foi pulado (o
  reinício multiprocesso exige PostgreSQL). Passaram o upgrade 153→159
  reaplicável sem perda de checkpoints ou recibos, a retomada multipart
  com reversão e pressão de restore, e a comparação de carga mista.
  São testes isolados; ainda falta calibrar com tráfego real e obter o
  aceite UI-ASYNC antes de habilitar o piloto.
- Regressão ampliada local: 80 testes passaram e seis foram pulados
  (13 min 38 s, SQLite e PostgreSQL 16 em localhost). Cobriu observador,
  folga, admissão, prioridade, carga mista, reinício do Raiju, fila e
  retomada do discovery incremental. Em execuções dirigidas adicionais,
  os oito casos de barreiras operacionais e os dois casos cruzando a
  janela crítica com o claim passaram. Não é evidência da VM nem libera
  o piloto.

| Entrega | Situação | Próxima evidência |
|---|---|---|
| 1. Folga de restores | Janela crítica identificada; sem folga comprovada | Observar o primeiro arquivo STANDARD após mudança na carga de restores |
| 2. Despacho P0 | Publicado, piloto desativado | Ensaio autorizado sob carga real |
| 2a. P0 multipart por janela | Reserva ligada ao ciclo multipart em ensaio; sem despacho real | Obter evidência operacional de encerramento e confirmar a margem de drenagem |
| 3. Novos restores | Simulado localmente, piloto desativado | Calibração operacional e ensaio integrado |
| 4. Pipeline incremental | Retomada multiprocesso e entrega simulada validadas | Confirmação OCI autorizada |
| 5. Visibilidade | Decisões, alerta e oito leitores validados localmente | P95 e atualização com transferências reais |
| Piloto e reversão | Aguardando pré-requisitos | Evidências operacionais e autorização |

## Condições de início do piloto

**Decisão do piloto inicial: não habilitar.** A validação OCI da reconciliação assistida
foi concluída, e a integração da reserva ao despachante fica atrás do
piloto desativado. O ensaio integrado de reversão e a calibração continuam
pendentes. Ver [checklist de entrada, parada e reversão](express-pilot-readiness.md).

Decisão operacional de 24/12: postergar o aceite da UI-ASYNC e seguir com
diagnóstico e ensaios locais do Express. Isso não promove leitores, não
autoriza uso em produção e não enfraquece a proteção dos restores.
Para revisar o Express sem avaliar UI-ASYNC nesta fase:

```bash
python3 scripts/express-pilot-evidence.py express-shadow.json bundle.zip --express-only
```

O relatório marca a revisão da UI como adiada e não autoriza o piloto.

Coleta de 08:34–08:44 BRT (bundle `20261224T114953Z-a0cda17ff7ab`):
121 leituras; 95 em risco, 19 vencidas e 7 sem estimativa. A janela crítica
acumulou 25,78 TB. O ZIP conserva apenas uma amostra da fila de objetos e
não permite reconstruir as contribuições históricas por wave.
Nas próximas observações, `--explain` registra até as dez maiores
contribuições por ID de wave, separando bytes restaurados e pendentes,
com um subtotal para as demais. A soma precisa coincidir com o volume
cumulativo da mesma janela crítica. Não há nomes ou chaves de objetos
no diagnóstico, nem leitura adicional do inventário.

Triagem offline: `python3 scripts/compare_ui_reads.py --global-panels --minutes 10 bundle.zip`.
Para comparar o mesmo ambiente, acrescentar o segundo ZIP em ordem cronológica.
O bloco control conta horários distintos de STATEMENT_CANCELED vistos nos
bundles e identifica repetições e erros fora da janela HTTP. O controle só
retém o último erro: não contabilizar repetições do horário como novos eventos
nem concluir que uma consulta excedeu o tempo sem conferir os logs. Ausência
de controle não comprova sucesso. Validação local: 15 testes e reprocessamento
do bundle de 06:01 UTC, um horário distinto e zero falhas consecutivas.
O relatório usa apenas os metadados e as amostras HTTP globais de cada ZIP.
Compara o P95 dos HTTP 200 persistidos ao alvo estrito de 500 ms; menos de
20 respostas desse tipo ou janela incompleta exigem nova coleta. Não usar o
P95 LEGACY como se fosse do leitor persistido. A idade da tarefa atual não
mede o intervalo completo entre mudança e publicação. A lista de lacunas
vazia não certifica o aceite. Validar separadamente equivalência, mudanças,
concorrência e recorrência dos erros do consolidador.
Para cada painel, a triagem informa o maior intervalo sem uma leitura
persistida HTTP 200 ou 304, incluindo início e fim da janela. Um 304
confirma que o leitor foi exercitado, mas não conta para o P95 nem para
o mínimo de 20 respostas com corpo. Mesmo com 20 respostas,
um intervalo acima de 60 s sinaliza amostragem concentrada ou incompleta.
Esse limite avalia a distribuição da coleta, não o SLA de publicação de 30 s.
Sem requisição global na janela, a coleta não comprova uso daquele painel.
HTTP 202 é registrado separadamente como espera por publicação, não como
leitura persistida bem-sucedida nem como timeout do PostgreSQL.

Referência anterior ao piloto: 20261223T060144Z-d025064d6a2d, janela curta.
Seis snapshots presentes e compatíveis, seis políticas globais UNSET e
134 respostas globais HTTP 200 LEGACY, nenhuma PERSISTED. P95 LEGACY:
operations 13.048,04 ms, transfer-queue 629,02 ms, observability 516,04 ms,
active-operations 47,88 ms, discovery-queue 41,08 ms e deep-audits 28,29 ms.
Esperas pontuais entre 1 e 10 s. O controle registrava STATEMENT_CANCELED
às 05:59:39 UTC, sem falhas consecutivas na coleta. Não extrapolar para
outras revisões ou escopos, inclusive o projeto 1.

Referência anterior:
`20261223T214234Z-ef19a4625d0e`, de 21:32:34 a 21:42:34 UTC.
Operations global tem promoção registrada, mas só quatro respostas
persistidas (P95 197,29 ms); os outros cinco painéis globais não têm
promoção comprovada nesse bundle. O controle estava sem falhas consecutivas
na captura. Na série física limitada a 1.000 amostras, o P95 entre
medições foi 24,34 s e houve dez intervalos de pelo menos 30 s.
Esse bundle antecede a coleta de 24/12 às 03:14 UTC: não combinar os
dois como se fossem simultâneos nem usar o P95 de quatro leituras como
aceite do painel.

Referência anterior da UI-ASYNC, ainda sem aceite:
`20261224T210030Z-0ef815a5ce9e` (revisão `72cdb3f6`), janela de
20:50:30–21:00:30 UTC. Os seis snapshots estavam presentes e compatíveis.
Apenas `operations` global tinha promoção registrada: 37 respostas
persistidas HTTP 200, P95 de 247,85 ms. A série HTTP retida começa às
20:51:09, e as leituras persistidas de operations não cobrem bem a janela.
Os outros cinco painéis usaram exclusivamente o leitor tradicional nessa
amostra; `transfer-queue` teve P95 de 815,53 ms (13 respostas) e
`observability`, 512,49 ms (74 respostas). O controle não registrava
falhas consecutivas na coleta e o último cancelamento registrado era de
16:36:13 UTC, fora da janela. O bundle não comprova ausência de recorrência,
equivalência entre leitores, publicação em até 30 s nem desempenho dos
cinco leitores persistidos não exercitados. Não promover rotas com base
nessa coleta. O aceite da UI-ASYNC continua adiado para o trabalho do P0.

Próxima coleta: manter preparação e despacho desligados. Aguardar mudança
na carga de restores e identificar o primeiro arquivo STANDARD no prefixo
combinado. Seguir a [coleta vinculada ao arquivo](#coleta-na-vm-sem-habilitar-o-p0);
não repetir a simulação genérica de 50 GB. Para aproveitar
a janela também na UI-ASYNC, registrar os painéis globais efetivamente
exercitados e seus leitores; não promover rotas só para completar essa
coleta. Enviar os dois arquivos para a triagem descrita em EXPRESS-01.3f.
O observador inclui o tempo de consulta no intervalo entre inícios de
leitura. Quando uma leitura ultrapassa o intervalo, espera uma janela
inteira antes da próxima, sem fazer várias consultas para compensar.
O relatório inclui P95, máximo e quantidade de leituras que atingiram
ou ultrapassaram o intervalo para distinguir custo da coleta de atraso
do consolidador. Nenhuma consulta extra é feita para essa medição.

- [ ] Confirmar a conclusão de todas as pendências da UI-ASYNC no acompanhamento.
- [ ] Registrar evidência em produção dos seis painéis: equivalência sem divergências,
      leituras persistidas efetivas, atualização das mudanças em até 30 s, P95 HTTP
      abaixo de 500 ms e ausência de timeouts recorrentes sob uso simultâneo.
      Não interpretar conteúdo inalterado como atraso de publicação.
- [ ] Revalidar o cenário, a versão instalada e o [formulário de waves](wave-configurations.md).
      Confirmar prefixo exato, destino OCI, escopo autorizado e comportamento para
      substituição de chaves. Não assumir que o prefixo de exemplo é o real.
- [x] Conferência local de escopo: para um lote já materializado, o
      [checklist do piloto](express-pilot-readiness.md) inclui uma consulta
      somente leitura que cruza configuração, discovery e waves e compara
      os totais do lote aos tetos informados. Isso não concede autorização
      nem substitui uma trava de escopo no despacho.
- [x] Identidade comparável do lote: a conferência emite uma impressão
      digital da rota, da configuração, dos tetos e dos objetos exatos.
      Uma nova inspeção pode detectar alterações sem publicar chaves de
      objetos em logs ou tratar a impressão como autorização.
- [x] Trava de escopo no despacho (local): o artefato padrão não contém
      lote nem aprovação. Um artefato separado teria de fixar ambos.
      A seleção restringe o lote e compara a impressão no claim, no
      envio ao Raiju e antes de cada nova reserva. A proteção não mede
      folga real nem prova o encerramento de chamadas já emitidas.
- [x] Trava na emissão (local): a checagem do lote também roda
      imediatamente antes do envio de parte e do commit. Alterar a
      identidade de outro arquivo do mesmo lote após a reserva veta
      ambas as operações no ensaio; a reserva é liberada quando nenhuma
      chamada foi emitida. O caminho sem lote aprovado não faz leituras
      adicionais da composição do lote.
- [x] Snapshot da última barreira (local): na emissão Express com
      lote aprovado, lease, rota, escopo e medições são lidos no mesmo
      snapshot somente leitura do PostgreSQL. O snapshot termina antes
      do I/O. A checagem usa o estado visível no início da leitura,
      não mantém locks durante a chamada e não promete barrar
      mudanças feitas depois desse ponto.
- [x] Criação de multipart (local): antes de abrir um novo upload OCI,
      o Raiju reavalia a janela após ler metadados S3 e preparar o cliente.
      A chamada Express não usa repetição automática do SDK. Resposta
      perdida ainda pode deixar um upload vazio sem ID local; a trava
      não comprova o desfecho remoto nem executa limpeza automática.
- [x] Final pre-create check (local): reproduce a hold arriving after the
      upload marker commits. Recheck the persisted lease, scope, maintenance,
      restore pressure, publication and time for the first part before
      entering the SDK. In `test_create_rechecks_after_marker_commit`,
      no create, part or commit call is allowed. Clear only this process's
      unused marker with unchanged identity and no checkpoint evidence.
      Never infer that a marker left by another process is unused.
      Verified with SQLite and PostgreSQL, including marker drift and
      competing checkpoints. The PostgreSQL full-window restart rehearsal
      preserved parts 1–4, held under restore pressure and resumed with
      part 5 and one commit. Providers were simulated; pilot gates remain closed.
- [x] Criação incerta (local): persistir um marcador antes da chamada
      OCI e vinculá-lo ao ID de requisição. Sem o ID do upload, o
      marcador bloqueia nova criação mesmo fora do caminho Express.
      O ensaio de resposta perdida confere a evidência em outra sessão
      e comprova que não há novo pedido, parte nem commit.
- [x] Recibo tardio de criação (local): só vincular o ID recebido
      ao marcador e à identidade exatos, sem sobrescrever outro upload
      ou partes já gravadas. Divergências preservam o checkpoint local
      e interrompem o executor antes de qualquer envio de parte.
- [x] Diagnóstico pós-reinício (local): recuperar um lease vencido
      com marcador sem ID registra `EXPRESS_CREATE_UNCONFIRMED` no
      histórico de decisões do Express. Isso preserva a causa mesmo
      sem callback do Raiju e alimenta a projeção existente da Queue,
      sem fazer uma consulta nova no navegador ou reenviar a criação.
- [x] Retry/retomada (local): a criação sem confirmação aparece no
      relatório existente com motivo próprio e sem data de retry.
      A classificação usa o motivo persistido e reconhece registros
      anteriores que só tinham o código na decisão do despachante.
- [x] Encerramento abrupto durante a criação (isolado): teste
      multiprocesso em PostgreSQL mata o Raiju após o destino simulado
      aceitar a chamada, antes de devolver o ID do upload. A recuperação
      preserva o marcador, registra o bloqueio e não tenta copiar,
      inclusive com P0 desligado. Não prova o resultado de uma chamada
      real no OCI nem substitui o ensaio operacional de reversão.
- [x] Evidência na reversão (local): a captura inclui contagem e
      impressão digital de marcadores sem ID de upload, inclusive sem
      parte gravada. A comparação acusa perda ou substituição e pode
      exigir esse cenário com `--require-unconfirmed-create`.

## Cenário e decisão de produto

O cenário, a jornada e a política abaixo descrevem o piloto incremental
original, restrito a `STANDARD` sem restore. Para a evolução que inclui
arquivos arquivados em uma source ativa, ver o [plano vigente](#p0-por-waves-na-pipeline-contínua).

| | Pipeline principal | Pipeline Express |
|---|---|---|
| Source | varstation-static | grar-migracao-final-genesis |
| Volume | 620 TB | 400 TB estimados, cerca de 8.000 arquivos de 50 GB em média |
| Classe | DEEP_ARCHIVE | exclusivamente STANDARD |
| Entrada | restores contínuos por semanas | lotes sem tamanho ou frequência conhecidos |
| Prazo | expiração individual dos restores | sem prazo de negócio |

A equipe copia de outra conta AWS, valida manualmente e move os arquivos para
um prefixo fixo. Essa movimentação é a aprovação. Não copiar da área de entrada
nem criar uma segunda aprovação no Raijin. O operador recebe o aviso do lote.

## Jornada do operador

1. Uma vez: na source Express, configurar o **pipeline contínuo existente**
   com prefixo obrigatório, classe STANDARD, tamanho máximo por wave configurável,
   prioridade P0 e **Manter pipeline ativo para novos arquivos**. Desabilitar
   parâmetros de restore inaplicáveis. Manter a source em prioridade normal.
2. Por lote: clicar em **Executar discovery incremental** para o prefixo aprovado.
   Mostrar escopo, andamento e resultado. Não exigir recriação da configuração.
3. O Raijin seleciona novos objetos elegíveis, cria waves, prepara a transferência
   sem chamar restore AWS e despacha quando seguro. Zero novidades: zero waves.
4. Ao terminar, devolver toda capacidade livre ao trabalho normal e permanecer em
   `WAITING_FOR_FILES` sem ocupar Raijus ou vagas de restore. Erros ou pendências
   não podem aparecer como lote concluído. Aceitar outro lote com o anterior ativo.

## Política proposta

- Prioridade explícita do pipeline prevalece sobre a da source; sem ambas,
  preservar o padrão atual. P0 é uma nova opção, não um valor já suportado.
  Preservar P1–P20 e o comportamento legado. Não promover arquivos fora do
  escopo aprovado; evitar tratar zero como campo vazio. Não alterar waves anteriores.
- Ordem: proteger restores críticos, urgentes e capacidade necessária para os
  demais vencimentos; depois Express; depois trabalho normal. Sem Express,
  preservar a política atual. Sem risco, Express pode usar até 100% da capacidade
  livre. Sem cota fixa de 25%, workers exclusivos, outra fila física ou broker.
- Para cada vencimento, comparar tempo restante com o tempo conservador para
  escoar **todo o volume restante que vence até ali**, mais retentativas e margem
  operacional. Avaliar a menor folga, não apenas o primeiro arquivo. Considerar
  cópias em curso, carga multipart, restaurações já solicitadas, vazão efetiva
  e a ocupação prevista pelo próximo arquivo Express antes de despachá-lo.
  Evitar contar trabalho ou capacidade duas vezes.
- Se dados críticos faltarem, estiverem vencidos ou indicarem risco, não conceder
  capacidade Express que possa comprometer restores. Registrar motivo e reavaliar.
  Não interromper cópias em curso, cancelar restores nem remover itens da fila.
  Se a capacidade já for insuficiente, alertar mesmo com Express suspenso.

## Entregas pequenas, em ordem

### 1. feature/raikou-restore-slack-budget

- [x] EXPRESS-01.1 — estimativa privada `express/restore-slack`, escopo 0.
      Usa os bytes restantes por wave no vencimento mais próximo (conservador),
      agrupa vencimentos iguais e considera a carga acumulada em cada um.
      Publicação vinculada ao mesmo controle de versão de observabilidade,
      sem mudar o contrato HTTP, disparar SSE ou consultar o inventário.
      A versão e a geração estão no envelope do snapshot.
      Evidência local: 23 testes selecionados aprovados em test_restore_slack,
      test_console_restore_risk e test_console_observability (unitários e SQLite).
- Parâmetros experimentais: menor vazão das três medições globais recentes,
  limitada por banda e vazão ativa quando disponíveis, desconto de 10% para
  retentativas, margem de uma hora, validade até 30 s da última medição.
  Sem amostra válida, não estimar capacidade livre positiva. O leitor futuro
  deve invalidar o orçamento vencido. Nunca usar este resultado para autorizar P0.
- [x] EXPRESS-01.2a — incorporar restores pendentes de Glacier e Deep Archive.
      Pedido mais antigo + retenção é um limite conservador, não a expiração AWS.
      Sobreposição incerta com expirações observadas bloqueia a estimativa de
      folga livre. Nove testes locais passaram, incluindo a transição de pendente
      a restaurado e a pressão acumulada no mesmo vencimento.
- [x] EXPRESS-01.2b — no observador, reconciliar reservas e progresso multipart
      com o volume já protegido. Até 128 reservas; captura parcial, excesso ou
      divergência bloqueiam a estimativa positiva. Simulação de 50 GB considera
      idade e custo integral. Veto imediato e recuperação após duas medições
      distintas dentro da validade. Não equivale a reserva de capacidade.
- [x] EXPRESS-01.3a — testes de falha no cálculo e na escrita privada preservaram
      o snapshot anterior sem impedir atualização pública (SQLite). PostgreSQL 16
      isolado: transição pendente/restaurado e multipart passaram. P95 de 36,69 ms
      em 40 preparações locais com 16 waves e 800 GB sintéticos, sem incluir
      publicação, consolidação geral ou requisições HTTP. Não é P95 de produção.
- [x] EXPRESS-01.3i (isolated) — both calculation and publication errors
      left a one-second-old healthy budget eligible in the claim reader,
      even after a new restore arrived. This did not demonstrate an actual
      unsafe transfer. Record one private failure marker per tenant in the
      same consolidator transaction. Disqualify older points in that
      generation for observation, Queue, claims and pre-issue checks. A
      later successful version restarts the healthy streak. No marker
      write on successful publication or a Queue-only failure. SQLite and
      PostgreSQL covered both failures and recovery. The simulated part
      stopped before issue and its unused reservation was released.
      PostgreSQL pre-issue P95 142.65 ms over 40 checks with 8,000
      restored items and 100,000 measurements, still eight statements
      per check. No production measurements or provider actions.
      Reproduce with test_express_queue.py and test_express_dispatch_window.py
      using `-k 'failed_budget or budget-failure or sdk_boundary_reads'`.
- [x] EXPRESS-01.3j (isolated) — a queue change after an observation
      failure could count the old measurement again and make the first
      new input appear stable. Read the private failure timestamp with
      the previous budget. Require two distinct healthy measurements
      strictly after that timestamp. Rebuilding with unchanged traffic
      counts as zero; one new measurement still blocks a multipart claim
      without consuming an attempt or changing its checkpoint. SQLite and
      PostgreSQL passed both the recovery and worker claim checks. Local
      PostgreSQL preparation P95: 36.38 ms over 40 runs with 100,000
      historical cells, excluding publication and HTTP. Reproduce
      with tests/test_express_queue.py, tests/test_express_priority.py and
      tests/test_restore_slack.py using
      `-k 'failed_budget or sample_revision_vetoes or strictly_after_failure'`.
- [ ] EXPRESS-01.3b — medir cadência real, custos com histórico extenso e
      calibrar a política com evidências operacionais antes do piloto.
      PostgreSQL 16 local: 46,27 ms P95 em 40 preparações com mais 100 mil
      células históricas sintéticas. Medição sem índice dedicado de restore.
      Com o índice parcial v153, P95 de 34,95 ms no mesmo cenário. EXPLAIN
      confirmou o uso do índice para o filtro com 100 mil linhas históricas.
      Migração 152→153 e reaplicação verificadas em SQLite e PostgreSQL 16.
      A criação do índice lê a tabela derivada uma vez e requer janela de
      manutenção; não cria índice em objetos ou na fila operacional.
      O bundle de 23/12 às 06:01 UTC não contém a série física independente.
      Em bundles gerados com esta entrega, usar
      `python3 -m app.express_calibration caminho/do/bundle.zip` na raiz do
      projeto com suas dependências. São até 1.000 medições globais recentes,
      sem filtro por source. Lacunas podem incluir ociosidade: o controlador
      mede somente deltas positivos em intervalos de pelo menos 20 segundos.
      Pares elegíveis são um teto teórico, não admissões nem comprovação do
      tempo de publicação. Não extrapolar para o período anterior à amostra.
      Com o JSON da observação, adicionar `--observer-json express-shadow.json`
      para medir só entre o início e o fim da coleta, desde que o bundle
      e o observador tenham a mesma revisão e inicialização da VM.
      Sem essa correspondência, o comando não apresenta cadência pareada.
      A idade da última
      amostra passa a ser relativa ao fim da janela, não à captura do bundle.
      Se a retenção não alcançar o início, não interpretar ausência de
      medições como ociosidade. O bundle deve ser posterior à observação.
      No bundle `20261224T210030Z-0ef815a5ce9e`, a leitura avulsa cobriu
      as 1.000 amostras mais recentes: P95 de 24,29 s entre medições,
      cinco lacunas de pelo menos 30 s e última amostra com 0,38 s de
      idade. Não há JSON do observador para essa janela; esses números
      não comprovam folga, cadência de publicação ou aptidão para o piloto.

- [x] EXPRESS-01.3d (entrega isolada local, schema 153) — a medição física
      atualiza o orçamento mesmo sem mudança em objetos. A referência inclui
      identificador, horário e taxa das amostras. Validação: 30 testes do
      observador, diagnóstico, comparação e migração e 2 de manifesto e
      reconstrução passaram. Instalar em manutenção por causa do índice.
      Não altera o despacho nem habilita o piloto.

- [x] EXPRESS-01.3e — linha de base antes da instalação. Na raiz deste
      checkout, com acesso local ao contêiner PostgreSQL da VM, executar:

      `sudo podman exec -i raijin-postgres psql -X -U migration -d migration -v ON_ERROR_STOP=1 -P pager=off < scripts/measure-express-cadence.sql`

      O arquivo também pode ser copiado isoladamente para a VM. A consulta
      somente leitura tem timeout de 3 s e agrega as últimas 1.000 medições
      globais (uma extra para sinalizar truncamento). Capturar durante cópias
      ativas. Se possible_pairs for zero, faltam amostras. Se houver pares
      mas nenhum elegível, investigar cadência e lacunas antes do piloto.
      Um par elegível não prova a publicação do orçamento dentro da validade;
      ainda é necessária a coleta EXPRESS-01.3c. PostgreSQL 16: paridade com
      o analisador offline em série sintética de 1.001 medições, incluindo
      lacunas, duplicações e vazão zero. Não há medição de produção aqui.

- [x] EXPRESS-01.3d — observador isolado em `release/express-observer-only`
      (`5b9d4449`, schema 153, 32 testes passaram). Pendente autorização para
      publicar e instalar em manutenção. Não instalar sobre schema posterior.
      O bundle de 23/12 06:01 UTC confirma recuperação do polling de #114
      e #139 sem ressubmissão; não comprova a cadência do observador.

- [x] EXPRESS-01.3c (local) — coletor opcional de visibilidade do orçamento.
      Depois de instalar uma revisão com o observador, sem habilitar o piloto,
      executar em período com cópias ativas:

      `sudo podman exec -e PYTHONPATH=/app raijin-app python3 -m app.express_shadow --count 121 --interval 5`

      São cerca de dez minutos, duas consultas por rodada, transação PostgreSQL
      somente leitura com visão consistente e timeout de 1,5 s por instrução.
      A conexão é devolvida antes da espera. A saída contém apenas agregados.
      Nenhum discovery, envio, promoção ou alteração de configuração.
      `first_seen_p95_s` mede da amostra física à primeira observação do ponto
      que a referencia, incluindo a espera até a próxima consulta. Ignora a
      primeira amostra preexistente e republicações da mesma medição. Pode
      perder pontos entre consultas. `latest_inputs_seen` conta horários novos
      vistos na lane, `observed_inputs` conta os vistos no orçamento; os dois
      conjuntos podem diferir. Nulo não significa atraso zero.
      A triagem só atribui a cadência da lane à coleta se o bundle e o
      observador tiverem a mesma revisão e a mesma inicialização da VM.
      Uma janela coincidente com runtime diferente ou não confirmado
      fica sem evidência de cadência pareada.
      Com `--explain`, `first_seen_timing` separa a idade da medição no
      momento do cálculo do ponto (`sample_to_computed_*`) e o tempo do
      cálculo à primeira leitura que o enxergou (`computed_to_first_read_*`).
      O segundo inclui commit/visibilidade do ponto e espera pela rodada;
      não é a duração da consulta (`poll_read_timing`). Cada série tem P95
      e máximo para as mesmas medições; não somar os P95. Sem consultas
      adicionais e sem usar estes campos como autorização de despacho.
      A coleta de 25/12 (03:34–03:44 UTC), pareada com o bundle
      `20261225T034900Z-cdbfa41d350e`, registrou 67 leituras em risco,
      42 sem estimativa (33 por ocupação incerta) e 12 vencidas.
      Nenhuma janela estável. A telemetria mostra queda para perto de
      1 Mbps após 03:40 UTC, com arquivos pequenos em varstation-static
      e cessão de slots em prs-sabe-files. Os eventos confirmam seleção
      da wave #144 por risco/rotação de restores: 98.468 bytes no despacho
      amostrado às 03:36:46 UTC e 129.484 bytes às 03:41:47 UTC,
      ambos NORMAL. Isso não demonstra qual comparação manteve a cessão
      em cada ciclo nem que todos os slots estavam efetivamente ocupados.
      A revisão do Raiju identificou um bloqueio possível: após iniciar
      uma cópia na origem convidada, a checagem de vagas excedentes
      ainda podia vetar o preenchimento pela origem principal por mera
      rotação entre sources. A primeira vez da convidada continua
      protegida; após admitir uma cópia, a precedência sobre vagas
      excedentes exige restore urgente ou Express elegível. A política
      de seleção global e os limites de slots e banda foram preservados.
      A regressão local não prova que esse foi o único fator na VM.
      Referência para comparar depois da atualização: o relatório pareado
      contou 13 de 28 amostras de até 2 Mbps com workers ativos; a sequência
      mais longa sem uma lacuna de 30 s foi de 184,19 s. O limiar é
      diagnóstico, não muda a admissão nem comprova uso de todos os slots.
      Coleta posterior, 25/12 14:16–14:26 UTC, revisão `a2c308f4`,
      bundle `20261225T142748Z-b9fc6a9d7496`: três checagens e três
      inícios em slots excedentes, em oito janelas amostradas da telemetria
      após descontar cópias do journal. Confirma que a correção foi
      exercitada na VM, não que toda cópia terminou nem que ela elevou a
      vazão. Foram 26 medições, mediana de 793,31 Mbps e zero amostras
      de até 2 Mbps; a mistura de tamanhos não foi controlada entre coletas.
      Nenhuma leitura de ocupação incerta, mas 94 em risco e zero estáveis.
      Na pior janela havia 26,99 TB acumulados para 81,69 h, exigindo
      cerca de 734 Mbps sem reserva ou retentativas; o ponto usava
      47,664 Mbps conservadores. Não usar a mediana para liberar P0.
      No ponto de 14:18:26 UTC, as três taxas físicas mais recentes
      eram 869,81, 728,55 e 52,96 Mbps. O mínimo de 52,96 multiplicado
      pela margem de 0,9 reproduz exatamente 47,664 Mbps. A medição
      baixa anterior à janela (50,26 Mbps) e a lacuna até 14:17:32
      ajudam a contextualizar o início da recuperação; não demonstram
      falta de capacidade sustentada. O observador agora inclui as
      taxas exatas, o teto configurado e a taxa agregada do forecast
      quando aplicável no ponto crítico, sem mudar o cálculo de folga.
      Reconstituição offline da série física: a lacuna anterior à
      medição de 52,96 Mbps foi de 82,53 s, acima do limite de 60 s.
      Com essa amostra na série, as duas primeiras janelas de três
      medições falharam pela lacuna. A única janela válida ainda
      limitada por 52,96 Mbps começou às 14:18:20,60 UTC; às
      14:18:41,74 UTC (21,15 s depois), a amostra saiu das três mais
      recentes e o piso físico protegido subiu para 655,695 Mbps.
      Isso mede a base física, não o tempo de publicação do orçamento.
      Mantendo os 26,99 TB da janela crítica fixos e descontando 1 h
      de margem do prazo, mas sem cobrar ocupação, cap ou forecast,
      só 1 de 24 janelas físicas válidas após a lacuna cobria o volume
      (14:19:03 UTC, 782,829 Mbps). É um cenário de referência, não
      uma reprodução do orçamento: o volume real podia variar e
      faltam os pontos individuais publicados. Retirar a amostra
      baixa não demonstraria folga sustentada nem autorizaria o P0.
      `occupancy_uncertainty_reasons` expõe a verificação específica que
      vetou a estimativa, para pontos válidos e vencidos, sem revelar
      objetos, consultar inventário ou relaxar o veto.
      `NEW_INPUT` indica base de medições já alterada; `EXPIRED`, validade
      esgotada; `RECOVERING`, confirmação pendente; `STABLE`, base coincidente
      e duas observações saudáveis. Não atesta saúde integral da captura,
      capacidade para um arquivo específico ou aprovação para despacho.
      `NO_CURRENT_POINT`, `NO_ESTIMATE`, `INVALID_POINT` e `READ_ERROR` não
      significam folga disponível. `AT_RISK` exige atenção aos vencimentos.
      Testes: tests/test_express_shadow.py em SQLite e PostgreSQL 16.

- [x] EXPRESS-01.3f.costs — reconcile the critical window's cumulative
      restore demand, additional occupied bytes and safety margin at publication.
      The observer discloses only aggregate inputs; the offline review checks
      the published slack and distinguishes occupancy tipping a positive
      margin from an already unsafe restore backlog. Missing historical inputs
      remain unknown. No change to admissions or the pilot switch.
      Tests: tests/test_express_shadow.py and tests/test_express_pilot_evidence.py.

- [x] EXPRESS-01.3f (isolated, whole-file shortfall) — distinguish a
      protected backlog that already exceeds capacity from a stable point
      where the next whole file would exhaust the remaining slack. Reuse
      the snapshot for bounded wave attribution without additional reads.
      SQLite and PostgreSQL reproduced a candidate fitting initially but
      losing its last two seconds of slack at the next observation. Offline
      review checks protected load, file cost, age and expiry. A production
      observation and an approved pilot remain separate requirements.

- [x] EXPRESS-01.3f — identificar a janela que limita a admissão, sem habilitar
      o piloto. A coleta de 24/12/2026 (03:14–03:24 UTC) teve 121 leituras:
      89 `AT_RISK`, 21 `EXPIRED`, 11 `NO_ESTIMATE` e nenhuma `STABLE`.
      O P95 de primeira observação foi 12,75 s, com 23 medições vistas no
      orçamento e 24 vistas na lane.

      Seguir a [coleta na VM](#coleta-na-vm-sem-habilitar-o-p0) durante
      transferências ativas. Usar o coletor da revisão instalada;
      ter o contrato de orçamento 3 não garante que módulos Python
      mais recentes sejam compatíveis com o contêiner antigo.

      `worst_at_risk_window` mostra o vencimento com menor folga entre os
      pontos válidos observados, os bytes daquela janela, a parcela em restore
      pendente, a carga acumulada até o vencimento e a vazão conservadora.
      É a janela do modelo, não uma confirmação da AWS nem o ID de uma wave.
      `expired_with_newer_input` indica medição física mais nova que a usada
      no ponto vencido; não prova atraso do consolidador por si só.
      `changed_inputs_without_newer_timestamp` registra mudanças na base
      física quando o horário mais recente não mudou, sem expor as medições
      individuais. Os mapas de
      motivos contam leituras, não waves nem incidentes distintos. Pontos
      vencidos não entram na escolha da janela crítica. Se não houver evidência
      útil de folga, manter `OBSERVE_ONLY`; não ampliar o TTL ou reduzir a
      proteção com base apenas nas contagens.
      A duração da sequência mais longa de leituras `STABLE` e a
      quantidade de leituras estáveis no fim distinguem uma recuperação
      pontual de estabilidade repetida. São amostras; não provam
      estabilidade contínua entre duas leituras.
      A sequência é interrompida se o intervalo observado passar de
      duas vezes a cadência solicitada ou se o relógio não avançar.
      O relatório indica essas interrupções e o maior intervalo observado.
      `reference_file` simula o custo de um arquivo de 50 GB apenas
      nas leituras estáveis. `WOULD_FIT` indica folga no modelo publicado,
      sem verificar um objeto real, trabalho novo após a publicação,
      vagas de Raiju ou autorização. Não equivale a despacho ou aceite.
      Uma leitura estável sem simulação de referência não comprova folga
      para 50 GB (`REFERENCE_FILE_NOT_MEASURED`); um tamanho diferente
      é sinalizado como `REFERENCE_FILE_SIZE_NOT_COMPARABLE`.
      A triagem sinaliza `REFERENCE_FILE_FITS_ONLY_ISOLATED_POLLS`
      quando coube em pelo menos uma leitura, mas nunca em duas
      consecutivas. Registra a maior sequência observada; um intervalo
      acima de duas vezes a cadência encerra a sequência. Isso não
      comprova a continuidade entre amostras nem garante uma cópia real.
      A triagem também distingue uma sequência com medições físicas distintas
      da releitura do mesmo ponto (`REFERENCE_FILE_FIT_NOT_CONFIRMED_ACROSS_MEASUREMENTS`).
      A pior margem em segundos desconta o custo do arquivo e a idade
      da estimativa. Valor negativo indica quanto faltou no modelo;
      margem ausente não significa zero.
      Margem zero não cabe. Taxa zero, não finita ou margem inválida
      não contam como leitura estável, mesmo sem prazo de restore.
      Observador, despacho e admissão validam a mesma estrutura de
      janelas: a folga mínima deve corresponder ao menor valor publicado,
      e só uma lista de janelas vazia pode ter mínimo nulo.
      Regressão local: 122 casos aprovados em SQLite e PostgreSQL 16,
      um pulado e seis casos de carga/disputa fora desta execução.
      Na mesma revisão (`a9286845`), os três cenários complementares
      em PostgreSQL 16 passaram: disputa pela folga com claim real,
      risco entre 8.000 itens e admissão com 400 TB sintéticos.
      As variantes SQLite desses três testes foram puladas por desenho.
      Regressão na revisão `3568fea5`: 27 casos aprovados sem casos pulados,
      incluindo a variante do observador somente leitura em PostgreSQL 16.
      Em SQLite e PostgreSQL 16 locais, o coletor identificou a janela com
      1 TB em restore pendente durante a queda de vazão, usando o snapshot
      gerado pelo consolidador. O claim continuou vetado até duas medições
      saudáveis.

      VM evidence (observation only): paired report and bundle
      `20261225T211743Z-b4a9f8ca11d3`, build `a2c308f4`. At 21:12:21 UTC
      on Dec 25, the limiting model deadline was Dec 29 00:00 UTC.
      Wave #144 and the restored portion of #145 contributed
      8,606,287,628,878 bytes at that deadline. Including earlier deadlines,
      five waves (#140, #143–145, #147) accounted for 17,037,685,537,488
      restored and 7,682,130,608,635 pending bytes. At 446.229 Mbps the
      published shortfall was 177,519 seconds. This identifies the historical
      constraint only: 118 at-risk and three expired **budget** readings,
      no stable run, and less than 600 seconds of coverage. It does not
      establish object expiry, calibration or capacity for a real file.

      Após a coleta, guardar a última linha JSON como `express-shadow.json`.
      Gerar o bundle na mesma VM e revisão, no fim da janela dos testes.
      Para triagem conjunta, sem conexão com a VM:

      `python3 scripts/express-pilot-evidence.py express-shadow.json bundle.zip --express-only`

      O bloco `lane_cadence` já aplica o recorte da observação; não precisa
      rodar o calibrador separado. Se o bundle anteceder o fim da coleta,
      esse bloco fica indisponível em vez de apresentar uma janela parcial.

      O relatório destaca a janela crítica, incluindo os bytes daquela
      janela ainda em restore pendente, além das lacunas por painel global
      e do intervalo em comum. `concurrent_panel_gaps` lista as lacunas
      dos painéis nesse intervalo; `null` significa que não houve
      sobreposição, não que os painéis passaram. A triagem destaca controle
      do consolidador ausente ou degradado e o último erro se estiver
      no intervalo, sem inferir ausência de erros recorrentes.
      Se o controle foi coletado antes do fim da janela conjunta, a triagem
      sinaliza `CONSOLIDATOR_CAPTURE_BEFORE_CONCURRENT_END` sem ocultar
      falhas já registradas. A comparação usa o fim da observação conjunta,
      não o fim da geração do ZIP.
      A janela HTTP conjunta termina no fim da observação (ou da captura
      HTTP, se anterior). Se o ZIP for gerado depois, o relatório ainda
      usa as leituras retidas da janela original, sem tratar o período
      ausente antes da primeira amostra como cobertura.
      Bundles atualizados incluem as amostras dos seis painéis globais que
      ainda estão no anel da API, mesmo fora do recorte geral de 1.000.
      Esse histórico permanece em memória e não sobrevive ao reinício.
      Se ele começou depois do início do observador, a triagem sinaliza
      `HTTP_HISTORY_STARTED_AFTER_OBSERVER_START`, ainda que a VM e a
      revisão coincidam. Isso é evidência de cobertura incompleta;
      não invalida as medições do P0 que ainda estiverem disponíveis.
      Se o anel estiver cheio e seu registro mais antigo for posterior
      ao início da janela conjunta, a triagem sinaliza
      `HTTP_HISTORY_POSSIBLY_TRUNCATED`. A ausência de um painel nesse
      caso não comprova que ele não foi usado.
      Se o histórico estiver vazio, a triagem preserva o resultado
      do observador e sinaliza `UI_TIMING_HISTORY_UNAVAILABLE`.
      Se o teto da banda vigente diferir do registrado na estimativa,
      o observador não contabiliza a leitura como `STABLE` nem simula
      o arquivo de referência. `--explain` e a triagem registram
      `BANDWIDTH_LIMIT_CHANGED` sem aumentar o número de consultas.
      A triagem também sinaliza `BANDWIDTH_BASIS_CHANGED_DURING_OBSERVATION`
      mesmo que outras leituras tenham sido estáveis. Repetir a coleta
      com o teto constante para calibrar a folga nessa configuração.
      A verificação de rota registrada durante ou após essa janela
      é sinalizada. Ela não comprova que a rota já estava validada
      no início, mesmo quando as leituras registradas foram persistidas.
      `budget_reasons` preserva os motivos agregados das leituras
      sem estimativa ou vencidas; `null` indica que a coleta não
      trouxe o detalhamento.
      Para volume pendente incerto, `pending_uncertainty` distingue
      ausência de data, vencimento sobreposto e outros limites da
      projeção. Os códigos são agregados; não revelam a wave nem mudam o veto.
      O ensaio local retira a data de um pedido pendente, verifica
      `MISSING_REQUEST_TIME` sem folga livre e restaura a data para
      conferir que a janela é recomposta sem reiniciar o consolidador.
      Também preserva a idade máxima dos pontos
      vencidos e os contadores de observações com insumo mais novo; valores
      ausentes em coletas antigas não são zeros. Sobreposição não confirma uma coleta na mesma
      VM nem a equivalência das leituras. `pilot_authorized` é sempre falso
      neste relatório; seguir as verificações manuais indicadas. Dezenove
      casos do relatório e da comparação HTTP passaram com dados sintéticos.
      `concurrent_ui` separa o P95 e as contagens somente das requisições
      da janela comum. Sem sobreposição, esse bloco fica indisponível; com
      menos de dez minutos em comum, o relatório sinaliza janela curta.
      As políticas e os snapshots continuam sendo os observados no momento
      do bundle, não evidência histórica para cada requisição. Vinte testes
      passaram, incluindo um bundle que só atende a meta de amostragem
      quando se incluem requisições fora da janela do observador.
      A triagem também preserva as contagens de novas medições da fila e do
      observador, o P95 de primeira observação e sinaliza orçamento vencido
      ou amostragem insuficiente. Uma janela longa com um ponto repetido
      não comprova a cadência. Os dois contadores não são tratados como
      conjuntos equivalentes. Vinte e três testes de relatório passaram.
      O coletor informa a revisão do contêiner em execução. A triagem
      confere a revisão em runtime.json do bundle e sinaliza divergência
      ou revisão não confirmada; não exporta as configurações do runtime.
      A triagem compara também o identificador da inicialização Linux:
      `VM_BOOT_MISMATCH` indica outra inicialização ou VM;
      `VM_BOOT_UNCONFIRMED` indica que a comparação não foi possível.
      O resultado só mostra se houve correspondência, sem repetir os
      identificadores. Isso não substitui a confirmação do ambiente.
      Ao executar um coletor
      copiado via stdin, a revisão informada ainda é a do contêiner, não
      a do arquivo copiado. Trinta e um testes direcionados passaram.
      O relatório também separa a política ON da evidência de promoção
      registrada: lista versão e horário verificados e sinaliza ausência
      dessa informação, horário posterior à captura ou snapshot anterior
      à versão verificada. Isso ajuda a identificar quais painéis ainda
      precisam de validação; um registro de promoção não prova equivalência
      contínua. Vinte e sete testes de triagem e comparação passaram.

- [x] EXPRESS-01.3g (local) — uma medição reescrita invalida a confirmação
      anterior também após a republicação do orçamento. A nova base conta
      como primeira observação saudável; repetir o mesmo ponto não conta
      novamente e uma amostra posterior consistente completa a confirmação.
      Os testes cobrem correção durante o mesmo horário e durante o avanço da
      janela; 17 casos focados passaram em SQLite e testes de política.
- [x] EXPRESS-01.3h (local) — regressão ponta a ponta em SQLite e
      PostgreSQL 16. Após a correção de uma amostra persistida, o coletor
      observa NEW_INPUT e, após a republicação, RECOVERING. O claim real
      não cria lease nem gasta tentativa. A próxima medição saudável
      devolve STABLE e o Raiju reserva uma vez, com o checkpoint multipart
      original. Dois casos passaram; não houve conexão com AWS, OCI ou VM.

- [x] Reaproveitar a previsão incremental; consolidar em segundo plano volume por
      janela, vazão conservadora, folga mínima, capacidade protegida e livre,
      versão, validade e motivo. Não varrer inventário por arquivo ou pedido HTTP.
      O Kei publica o ponto privado no ciclo de observabilidade
      (`app/console_read_panels.py`, `app/restore_slack.py`);
      o observador lê o ponto e as amostras físicas sem consultar objetos.
- [ ] Rodar inicialmente só em observação. Calibrar reserva, validade, cadência
      e histerese com dados reais. Testar prazos simultâneos, queda de vazão,
      telemetria ausente e acúmulo cujo risco só surge na soma.

#### Coleta na VM sem habilitar o P0

Com transferências reais em andamento, verificar a revisão dentro do
contêiner. A leitura abaixo não importa a aplicação nem abre conexão com
o banco:

```bash
sudo podman exec -e PYTHONPATH=/app raijin-app python3 -c \
  'from app.runtime_context import RAIJIN_BUILD_REVISION; print(RAIJIN_BUILD_REVISION)'
```

Usar uma revisão aprovada que inclua o diagnóstico atual. Se o módulo ou
`--explain` não estiver disponível, registrar a revisão e planejar uma
atualização normal; não misturar arquivos Python de revisões diferentes.
Para um arquivo já reservado em uma wave ainda não iniciada, usar o
[procedimento após preparação](express-pilot-readiness.md#repeating-the-observation-after-preparation)
em vez do comando abaixo. Não repetir discovery.

Antes da preparação, validar localmente o
[primeiro arquivo e a rota](express-pilot-readiness.md#check-the-proposed-file-before-creating-a-batch).
Usar a mesma proposta privada do primeiro arquivo. A coleta repete a
verificação local antes e depois da amostragem. Para conferir também a
identidade anterior, adicionar `--expected-fingerprint HEX` com o valor
do relatório privado. Não enviar a proposta nem esse relatório.
Usar um caminho de saída novo. Se a validação ou a coleta falhar, parar;
não substituir por uma observação sem vínculo.

```bash
sudo podman exec -i -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_first_file --observe < candidate.json > express-shadow.json
```

A coleta dura cerca de 10 minutos. Manter o limite de banda e a revisão
instalada durante esse período. Usar a console normalmente e anotar os
painéis globais efetivamente exercitados:

- **Status:** Saúde da plataforma (`operations`) e Observabilidade
  operacional (`observability`).
- **Queue:** Atividade de migração (`operations`), Operações em andamento
  (`active-operations`), Restores e transferência contínua
  (`transfer-queue`), Fila de discovery (`discovery-queue`) e Auditorias
  profundas (`deep-audits`). Status e Atividade de migração consultam a
  mesma família, não dois painéis distintos para o aceite.

Uma coleta de rotina pode não exercitar todos os painéis ou pode registrar
principalmente HTTP 304 em painéis sem mudanças. Enviar o resultado mesmo
assim: isso ainda permite analisar a folga do P0. Não promover rotas,
forçar requisições sem cache ou iniciar um restore só para gerar amostras.
Logo ao terminar, gerar o [bundle pela console](diagnostic-bundle.md#telemetria-opcional-em-logs-da-aplicação)
na mesma VM, sem reiniciar a aplicação ou instalar outra revisão.
Enviar apenas `express-shadow.json` e o ZIP original. Esta coleta é somente observação, não o
aceite da UI-ASYNC nem a autorização para pilotar ou ensaiar a reversão.

- [x] Comparar também o tamanho exato do primeiro arquivo proposto:
      `--explain --candidate-bytes BYTES` publica `candidate_file`
      separadamente da referência de 50 GB. Registra quantas leituras
      estáveis comportaram o volume e por quanto tempo, sem novas
      consultas ao banco, acesso a objetos ou autorização de despacho.
      O bundle de 21:00 UTC contém 1.000 amostras físicas (P95 de
      24,29 s e 5 intervalos de pelo menos 30 s), mas não tem JSON
      pareado; essa cadência não comprova folga para nenhum candidato.

### 2. feature/raiju-express-priority

- [x] EXPRESS-02.1 — revisão 154: política explícita congelada na criação de
      cada nova wave, sem backfill. Prioridade e origem separadas da urgência.
      P0 só para escopo incremental STANDARD vinculado ao prefixo e rota;
      enquanto não houver admissão segura, não participa da seleção comum,
      inclusive retries e retomada multipart. Ainda não há criação P0 pela UI.
- [x] EXPRESS-02.2 — verificação isolada da folga compartilhada sob lock
      não bloqueante do controlador. O snapshot identifica os lotes já
      contabilizados, e reservas novas descontam o arquivo inteiro. Em duas
      transações PostgreSQL concorrentes para arquivos de 50 GB, apenas uma
      obteve a folga de 600 s a 800 Mbps. Não é teste do despacho completo.
- [x] EXPRESS-02.3 — reserva no claim real, em transação única. Testes locais
      com PostgreSQL: redução da folga publicada de 600 s para 10 s entre
      seleção e reserva bloqueou P0; ao recuperar, duas sources disputaram
      600 s a 800 Mbps para arquivos de 50 GB. Apenas uma obteve lease e
      ambas mantiveram os checkpoints. Em outro cenário, cópia simulada
      entre sources usou a vaga livre antes de terminar a cópia longa.
      Ver testes test_express_priority e test_raiju_refill_performance.
      PILOT_ENABLED permanece falso; só os testes habilitam essa política.

- [x] EXPRESS-02.4 (local) — verificar o prazo de cada item com sua própria
      duração de cópia e retentativa. Antes, a fila combinava o menor prazo
      com a maior duração, bloqueando P0 mesmo com dois restores seguros.
      Reproduzido em SQLite e PostgreSQL, com teste no limite de 6 h de folga
      conservadora. O orçamento cumulativo por vencimento permanece obrigatório.
      PostgreSQL 16 local, 8.000 itens sintéticos, 40 verificações: P95 de
      25,53 ms apenas para risk_pending, com outra suíte em execução. Detectou
      uma única retentativa em risco fora da página inicial. Não mede o claim
      completo nem o impacto em produção.

- [x] Persistir prioridade efetiva e origem da decisão. Integrar seleção global,
      reserva local, reposição entre sources e retomada multipart. Revalidar
      elegibilidade, expiração e orçamento compartilhado antes de cada admissão.
- [ ] Testar disputa simultânea, lotes grandes, falta de demanda normal,
      retorno de risco e recuperação automática. Respeitar banda, memória,
      concorrência, credenciais por source, pausas, drenagem e manutenção.
- [x] EXPRESS-02.6 (local) — um primeiro P0 com rota alterada ou objeto
      fora do escopo não esconde o próximo P0 saudável. A busca tenta até
      oito candidatos; pula a wave se a rota ou credencial não puder rodar,
      mas pula apenas o objeto se o conflito for individual. As sondagens
      não gravam decisões e o claim mantém locks e validação de folga.
      Nove testes passaram em SQLite/PostgreSQL, incluindo disputa de
      reservas, prioridade de restore e checkpoint preservado.
- [x] EXPRESS-02.6a (isolated) — verify the approved batch before
      giving it the global turn or draining a running dispatcher.
      A changed object version previously won the advisory selection
      even though claim refused it. SQLite and PostgreSQL now select
      ordinary work, preserve the active dispatcher's slots, and allow
      Express to compete again when the exact scope matches.
- [x] EXPRESS-02.6b (isolated) — recheck the first multipart charge
      against the current clock after advisory fingerprint inspection
      and the claim's live restore-risk check. Reject changed physical
      measurements even when their timestamps are unchanged. In SQLite
      and PostgreSQL, the exclusive six-second boundary vetoed both
      candidates without leasing or consuming retries. A valid new window
      preserved the existing upload and leased only the eligible file.
      Independent part and commit checks remain mandatory.
- [x] EXPRESS-02.6c (isolated) — avoid repeatedly spending all eight
      probes on equally oversized parts. In a 100-object approved batch,
      the selector reached a one-byte tail after 99 full-width peers
      with two capacity checks, verified the checkpoint and leased only
      that file. The oldest entry still wins when it fits. The worker
      must continue to reconcile and reserve before I/O.
- [x] EXPRESS-02.6f (isolated) — keep durable delivery out of retry
      when the lease expires within the 30-second settlement grace.
      On SQLite and PostgreSQL both TRANSFERRED and VERIFIED objects
      previously returned to MULTIPART_RESUME. Lock the object with its
      expired claim, skip a concurrent receipt, and use the persisted
      delivery time after grace. A second PostgreSQL connection held
      the delivery open while an interrupted peer retained its upload
      and resumed. A stale queue row for an already delivered file also
      produced false EXPRESS_PRESSURE. Scoped worker counts and future
      demand now require the same RESTORED state as selection. A live
      lease or unresolved reservation remains protected. Reproduce with
      `-k 'expired_express_lease or stale_resume_after_delivery or expiry_skips_committing'`.
- [x] EXPRESS-02.6e (isolated) — an upload without an ID or marker
      but with retained part evidence passed the scoped selector even
      though Raiju's conditional create would refuse it. SQLite and
      PostgreSQL reproduced a false EXPRESS_PRESSURE decision with
      80 GB spare and one runnable 50 GiB file. Share the worker's empty
      checkpoint predicate with dispatch and future demand. Preserve
      existing leases, reservations and receipts. Exclude resumptions
      requiring over 10,000 parts; exactly 10,000 still qualifies.
      The targeted read-only inspection distinguishes both conditions
      without printing upload IDs or part data. Reproduce with
      `-k 'scoped_orphan_parts or representable_part_count or parked_express or targeted_window_inspection'`.
- [x] EXPRESS-02.6d (isolated) — parked multipart uploads no longer
      consume the entire candidate probe budget or hide ordinary dispatchers.
      The scoped selector keeps the first hold, then filters peers with
      incomplete local evidence. A real 100-file incremental fixture on
      SQLite and PostgreSQL reproduced the missed last file before the
      change. With 99 parked uploads it now selects only the last file,
      without changing the parked checkpoints or spending retries.
      See `test_scoped_parked_uploads_do_not_hide_the_last_dispatchable_file`.
- [x] EXPRESS-02.7 (local) — após encontrar a primeira rota alterada,
      a próxima sondagem já filtra todas as waves com o mesmo tipo de
      incompatibilidade entre origem/destino congelados e atuais. Um
      bloqueio de credencial pula os demais itens daquela origem.
      Assim, muitas waves bloqueadas não esgotam o limite pela mesma
      causa; conflitos individuais continuam isolados por arquivo.
      Cinco testes SQLite passaram, sem criar leases nos itens retidos.
- [x] EXPRESS-02.8 (local) — ao encontrar bloqueio de credencial, as
      sondagens restantes ignoram origens do contexto AWS bloqueado.
      Uma conexão distinta na mesma região permanece elegível. Quatro
      casos SQLite passaram, incluindo três origens bloqueadas à frente
      de uma saudável com limite de duas sondagens; sem chamadas AWS.
- [x] EXPRESS-02.5 (local) — oito casos em SQLite e PostgreSQL 16 exercitam
      o claim real contra manutenção e drenagem global, de projeto e de
      origem. Enquanto a barreira está ativa, não existe nova reserva,
      lote de despacho ou tentativa. Após a liberação, o primeiro claim
      reutiliza o mesmo checkpoint multipart. O teste de manutenção usa
      a confirmação de repouso e a retomada reais; não substitui o ensaio
      de reinício dos processos em ambiente operacional.
- [x] EXPRESS-02.9 (local) — no PostgreSQL 16, o claim real cria a reserva,
      o lote de despacho e a decisão na mesma transação. O rollback não
      deixa lease, tentativa consumida, lote órfão ou decisão de reserva.
      Em seguida, dois Raijus disputam a mesma folga: apenas o vencedor
      registra a decisão e consome uma tentativa; ambos preservam o
      checkpoint multipart. Não substitui o teste de reinício na VM.
- [x] EXPRESS-02.10 (local) — seleção global e claim do Raiju vetam P0
      diante de um restore urgente de outra origem ainda fora da fila
      elegível. Após sair da faixa de urgência, P0 continua precisando de
      publicação válida; recupera o mesmo checkpoint sem consumir
      tentativa durante a espera. SQLite e PostgreSQL 16, sem AWS/OCI.
- [x] EXPRESS-02.11 (local) — o claim conserva o veto quando a data de
      expiração passou mas a fila ainda registra `READY`. A atualização
      real de prioridade registra `REAPPROVAL_REQUIRED`, preserva o
      checkpoint e exige aprovação sem criar outra tentativa de restore.
      Esse item deixa de bloquear o P0 por si só; a estimativa publicada
      ainda precisa ser válida. O teste não mede a cadência na VM.
- [x] EXPRESS-02.12 (local) — objetos aguardando reaprovação não
      entram como novos restores pendentes apenas porque retêm o
      estado e o horário do pedido anterior. A previsão mantém
      os vencimentos já observados e os pedidos em andamento
      de outras waves; não altera filas nem autoriza restore.
- [x] EXPRESS-02.13 (local) — a janela estimada para pedidos
      pendentes usa a data mais antiga entre objetos ainda pendentes.
      Um objeto já transferido não antecipa a janela dos pedidos
      em andamento na mesma wave, mesmo se conservar timestamps antigos.
- [x] EXPRESS-02.14 (local) — em waves mistas, pedidos
      Intelligent-Tiering ou Standard não antecipam a janela estimada
      de Glacier/Deep Archive. A classificação usa o índice e o
      histórico derivado; não consulta o inventário diretamente.
      Se faltar a classificação derivada de um pedido, sua data
      permanece no limite conservador em vez de ser descartada.
      PostgreSQL 16 local: 40 preparações, 16 waves mistas e 100 mil
      células históricas, P95 de 49,60 ms na preparação. Os 800 GB
      de Deep Archive mantiveram a janela estimada correta.
- [x] EXPRESS-02.15 (local) — em waves mistas, a checagem
      de dupla contagem distingue o pedido com retenção em dias
      do vencimento observado de outra classe. Mantém ambos os
      volumes, mas continua retendo o orçamento se um pedido
      Glacier/Deep Archive tiver as duas evidências ao mesmo tempo.
- [x] EXPRESS-02.16 (local) — o claim do Raiju verifica os vencimentos
      da fila depois de obter o lock global. Se um restore ficar urgente
      depois da seleção ou enquanto o snapshot é lido, o P0 permanece
      em espera com motivo RESTORE_RISK, sem gastar tentativa ou perder
      o checkpoint multipart. A seleção preliminar continua sem lock.
      No PostgreSQL 16 local, uma transação separada confirma o novo
      vencimento antes do claim, com e sem entrada na fila. Uma terceira
      transação verifica que o lock continua retido durante a checagem.
- [x] EXPRESS-02.17 (local) — se o primeiro P0 não cabe na folga,
      buscar no mesmo limite de sondagens o primeiro arquivo que cabe.
      Uma falha global (restore urgente, orçamento vencido ou falta de
      vaga) continua vetando todos. A reserva mantém uma transação por
      arquivo, registra a espera do maior e preserva seu checkpoint.
      Arquivos de tamanho igual ou maior não consomem novas sondagens
      no mesmo ciclo. Ao recuperar a folga, a fila reavalia o primeiro
      arquivo e retoma seu checkpoint anterior.

- [x] EXPRESS-02.18 (isolated) — check the source and project before
      scheduling, selecting STANDARD preparation, claiming a P0 item and
      issuing a new multipart operation. A paused source or archived
      project could still win the queue and defer an unrelated restore.
      A project pause after claim could strand preparation in RUNNING.
      Park owned preparation without spending a retry. A hold removes
      only unclaimed demand, never a live lease or unresolved reservation.
      SQLite and PostgreSQL tests exercise claim, checkpoint, resume and
      admission; PostgreSQL also checks the final part and commit fences
      with simulated providers. Both PostgreSQL restart cases in
      test_express_raiju_restart passed: after four parts, a new process
      with the original approval made no provider call under a source
      pause or project archive. Removing the hold did not bypass restore
      pressure. Only part 5 and one commit followed recovery, even when
      just the last byte fit. No production approval or cloud operation.

### 2a. P0 — transferência multipart por janela de folga

**Decisão:** para Express P0 em S3 STANDARD, admitir um lote pequeno de partes
quando o arquivo inteiro não couber. Não mudar a prioridade dos restores,
não reservar uma vaga enquanto espera e não liberar o piloto nesta etapa.
Objetos de arquivo que precisem de restore ficam fora desta entrega.

- Uma janela elegível exige orçamento vigente e estável, sem restore urgente,
  com proteções de capacidade, pausa, drenagem e manutenção intactas. O lote
  precisa caber na folga mais restritiva e terminar antes de vencer a base
  usada na reserva, com margem para gravar o checkpoint. Incerteza, expiração,
  pressão de restore ou ausência de folga para uma parte mantém o P0 em espera.
- Na implementação operacional, reservar atomicamente na lane global os
  bytes do lote, incluindo todas as partes que podem ficar em voo. Considerar
  reservas concorrentes ainda não representadas no orçamento, sem descontá-las
  duas vezes. Validar folga e barreiras novamente antes de disparar novas partes.
  Limitar a concorrência inicial a um P0; manter uma margem conservadora de
  drenagem, calibrada pela duração observada das partes e dos checkpoints,
  sem depender de cancelamento instantâneo de requisições em voo.
- Ao perder elegibilidade, parar de iniciar partes, confirmar as que
  terminaram, persistir o checkpoint e devolver a vaga. A pausa por janela
  não consome retry nem equivale a falha. Retomar com nova reserva, conferindo
  a identidade do objeto no S3, o mesmo upload no OCI e os recibos das partes.
  Não misturar versões, não contar uploads ausentes como progresso e não
  finalizar nem anunciar a entrega até comprovar todas as partes e o commit.
  Mudança de objeto não dá autorização para copiar a nova versão.
- [x] EXPRESS-02A.1 — comparação offline de arquivo inteiro vs. lote de
  partes em app/express_multipart_shadow.py. Cenário sintético: 50 GB, quatro
  partes de 64 MiB, vazão de 367,335 Mbps e janela saudável de 30 s com guarda
  de 5 s. O arquivo não cabe no orçamento de restore; as quatro partes
  cabem. A guarda é ilustrativa, não uma configuração operacional. A coleta
  de 12:15–12:25 UTC do bundle 20261224T123048Z-dc34cf1df97f teve zero
  leituras STABLE: nenhuma oportunidade elegível para a regra nova ou antiga.
- [x] EXPRESS-02A.1a (isolated) — compare the final shadow window for a
  new STANDARD upload with a durable first reservation. SQLite and PostgreSQL
  each matched 100 combinations of file geometry, restore slack and sample
  age, including the exclusive cutoff and short final parts. Record the
  uninterrupted final run and independent measurements separately from
  historical fits. This is not live capacity evidence or pilot approval.
- [x] EXPRESS-02A.2a — exercitar o coordenador multipart real com S3 e OCI
  simulados e banco isolado. A janela fecha durante o upload: o lote em voo
  termina, o worker persiste os recibos, não dispara outro lote e devolve
  o lease sem consumir retry. Se a janela fechar antes do commit, retomar
  apenas para finalizar. A injeção do controlador é feita somente no ensaio;
  o despachante ainda não a aciona.
- [x] EXPRESS-02A.2b (isolado) — o despachante e o coordenador multipart
  reais do Raiju são exercitados em PostgreSQL com provedores simulados.
  Uma segunda reserva é recusada enquanto a primeira está em voo. Um item
  restaurado se torna urgente durante o upload: o lote grava as quatro
  partes confirmadas e devolve a reserva e o lease sem consumir retry.
  A quinta parte e o commit não são iniciados. O teste registra duração do
  lote, fases de leitura/escrita/checkpoint e tempos até liberação; isso não
  calibra a guarda em produção. Uma resposta de upload perdida tem cobertura
  separada e continua retendo a reserva, sem retransmissão automática.
- [x] EXPRESS-02A.2b.1 (isolated) — a ready Deep Archive copy from a
  second source interrupted a scoped STANDARD transfer at two boundaries:
  four concurrent 16 MiB calls and the durable commit intent after the
  final byte. In both PostgreSQL rehearsals, the next Raiju process
  copied the urgent file before its simulated deadline, without another
  capacity sample. The saved receipts were unchanged. After two fresh
  measurements only the missing byte or just the commit was issued;
  no extra retry, duplicate commit or restore attempt. The clock and
  providers were simulated. This does not resolve an ambiguous response.
- [x] EXPRESS-02A.2b.2 (isolated) — a leased STANDARD file already charged
  against every restore deadline no longer spends the same bytes a second
  time at part admission. The observation records bounded per-dispatch
  evidence. Without a matching queue item, batch, source, wave, object and
  size, the reservation still charges the full part. SQLite and PostgreSQL
  reproduced a 16 MiB part fitting six seconds of net restore slack with
  five seconds of guard. The full physical cost must still fit the lease
  and sample validity. One unobserved peer byte exhausts that margin.
- [x] EXPRESS-02A.2c — armazenar uma reserva global, ligada ao lease e a
  um token próprio, na revisão de schema 160. Duas conexões não podem gastar
  a mesma janela. O prazo limita novos lotes; não libera uma reserva não
  conciliada. A política recebe o orçamento e o veto de restore por callback
  sob o lock da lane, sem acionar o despachante ou publicar configuração.
  PostgreSQL isolado: um concorrente é vetado antes e depois do commit; um
  novo processo também não reutiliza uma reserva vencida e não conciliada.
- [x] EXPRESS-02A.3a — em nova sessão do worker, reaproveitar a parte
  confirmada, reenviar a parte sem recibo local, reiniciar quando o upload
  não existe e recusar a troca de identidade S3. Commit único no caminho
  testado, sem usar o OCI real.
- [x] EXPRESS-02A.3b (isolado) — interromper o processo Raiju depois de o
  destino simulado aceitar a segunda parte, mas antes da resposta e do
  checkpoint. No PostgreSQL, a recuperação do lease preserva a primeira
  parte confirmada e mantém a reserva. Com o piloto desligado, o caminho
  comum também não toca o upload retido. O ensaio só libera a reserva depois
  da prova independente disponível no ambiente simulado: processo antigo
  encerrado e todas as requisições do destino simulado concluídas. Em seguida,
  confirma que um upload ausente não é recriado, que a mudança de identidade
  S3 impede a cópia, e que, recuperado o upload correto, a parte sem recibo
  é reenviada e o commit ocorre uma única vez. Não habilita recuperação
  automática para OCI real.
- [ ] EXPRESS-02A.3c — integrar a reserva ao ciclo real do worker e definir
  recuperação automática segura de reserva órfã. Nunca deduzir conclusão
  do upload pelo relógio. Verificar a identidade do lease, a parada do worker
  anterior e a evidência no OCI antes de liberar ou reconstruir o lote.
- [x] EXPRESS-02A.3c.1 — preparar evidência de suporte por parte (schema
  165): persistir IDs de rastreamento com a reserva antes do I/O e impedir
  retries do SDK no caminho Express. A reserva incerta segue bloqueada.
  A inspeção padrão não expõe os IDs. O
  [checklist do piloto](express-pilot-readiness.md#evidence-for-an-ambiguous-part-on-oci)
  registra o que as APIs e os logs do OCI não permitem provar. O passo
  seguinte depende de um contrato verificável do OCI para o encerramento
  das requisições exatas; não basta repetir o ensaio de commit já confirmado.
- [x] EXPRESS-02A.3d — integrar a reserva ao coordenador real por adaptador
  injetável. O lote só começa após o commit da reserva; a reserva do commit
  final fica ativa até a gravação do recibo de entrega. Em erro com resultado
  incerto, manter o registro e vetar a próxima janela. A recuperação assistida
  exige evidência independente de que o worker antigo não pode agir e de que
  não há operação remota em voo, vinculada ao token exato e sem o lease
  anterior ativo. Nenhuma rotina operacional produz essa evidência ainda;
  não reutilizar automaticamente a janela com base em TTL, reinício
  observado ou listagem de partes isolada.
- [x] EXPRESS-02A.3d.1 (local) — se a leitura S3 ou a preparação do
  cliente demora até o fim da janela, não iniciar uma nova chamada
  UploadPart. O worker vivo encerra a autorização em memória; se nenhuma
  thread atravessou a barreira do SDK, libera a reserva exata e preserva
  o upload para retomar. Se alguma thread chegou à barreira e o lote
  falhou, conserva a reserva e seus recibos. Depois de uma queda de
  processo, essa prova local não existe: a recuperação continua assistida.
- [x] EXPRESS-02A.3d.2 (local) — o Raiju verifica pausa e prazo novamente
  após persistir a intenção e imediatamente antes do commit no SDK.
  Se parar ali, remove apenas a intenção e a reserva comprovadamente
  não usadas; mantém as partes confirmadas para retomar. Se o commit
  for chamado e a resposta for incerta, preserva a proteção existente.
- [x] EXPRESS-02A.3d.3 (local) — uma leitura indexada no limite de
  UploadPart e commit verifica a posse do lease, as pausas e a drenagem
  global, de projeto e de origem persistidas durante a leitura S3.
  Somente no P0, sem manter transação aberta no OCI e sem cancelar
  chamadas em voo. A reserva permanece se o resultado de uma parte
  já iniciada não puder ser provado.
- [x] EXPRESS-02A.3d.4 (local) — a mesma leitura confere a identidade
  congelada do objeto e da rota, o vínculo P0 e o perfil regional vigente.
  Alteração da versão S3, do destino ou desativação do perfil durante
  uma leitura invalida a próxima gravação, sem novas consultas por peça
  além da checagem já existente e sem tocar o upload anterior.
- [x] EXPRESS-02A.3d.5 (local) — a checagem final também compara o ID,
  o marcador e o tamanho da parte do upload multipart com os usados
  pelo worker. Uma troca durante a leitura ou após a intenção bloqueia
  a gravação antiga sem sobrescrever o checkpoint novo. Nenhuma
  chamada ao destino é feita para investigar um resultado incerto.
- [x] EXPRESS-02A.3d.6 (local) — a última leitura compara o teto de banda
  vigente com o que foi validado na reserva. Se o operador mudar o teto
  durante a leitura S3 ou após a intenção de commit, nenhuma nova chamada
  usa a janela anterior. Chamadas em voo e checkpoints seguem preservados.
- [x] EXPRESS-02A.3d.7 (local) — a última leitura verifica também se
  o contexto exato AWS da janela foi bloqueado pelo circuito de
  autenticação durante a leitura ou entre intenção e commit. A consulta
  usa a chave indexada do contexto, sem enviar pedido à AWS nem bloquear
  outras conexões na mesma região.
- [x] EXPRESS-02A.3d.8 (local) — antes da escrita, o P0 confere as
  três medições físicas usadas pela janela. Uma nova amostra ou uma
  revisão da amostra anterior veta a próxima chamada mesmo antes de
  nova consolidação. A consulta é limitada às três linhas do índice;
  não recalcula a previsão, cancela a chamada em voo ou apaga partes.
- [x] EXPRESS-02A.3d.9 (local) — com 100.000 medições históricas
  sintéticas e 40 checagens no PostgreSQL, a barreira de parte executou
  dois SELECTs por chamada: item por ID e três medições mais recentes.
  Nesta execução, P95 de 42,37 ms e máximo de 51,94 ms, incluindo
  aquisição da sessão e consultas. Não é medida de rede, painel ou
  concorrência na VM. O teste fixa a forma e a quantidade das consultas,
  não um limite de latência dependente do host. Em nova execução,
  EXPLAIN ANALYZE confirmou que o índice leu quatro linhas para
  retornar três, em 0,078 ms no nó Limit (P95 completo de 33,57 ms).
  O histórico de 100.000 linhas não foi varrido.
- [x] EXPRESS-02A.3d.10 (local) — telemetria distingue preparação do
  cliente, checagem final Express e envio da parte. O calibrador resume
  esses tempos só nos lotes que registram as três fases, sem misturar
  o tempo antigo de upload, que incluía a preparação do cliente.
  São somas por lote de partes paralelas, não duração de parede
  nem recomendação de margem para produção.
- [x] EXPRESS-02A.3d.11 (local) — o calibrador separa o tempo local
  de admissão durável e de liberação da reserva Express da cópia
  das partes. Agrupa por quantidade de partes autorizadas e contabiliza
  a supressão separadamente. Só inclui lotes com liberação local concluída;
  não mede esperas por vaga no executor, lotes vetados, liberações
  incertas ou a duração remota de uma chamada.
- [x] EXPRESS-02A.3d.12 (local) — a triagem do piloto também lê as
  amostras multipart contidas no intervalo do observador, quando
  o bundle comprova a cobertura dos logs e coincide em boot e revisão.
  Ausência de telemetria não zera tempos nem impede a análise de
  cadência. Amostras da cópia comum não comprovam execução Express.
  Reprocessamento do par histórico de 24/12, 11:29–11:39 BRT
  (bundle `20261224T144137Z-eb482b900f9d`, revisão `efd7dd0f`):
  20 lotes multipart comuns concluídos, nenhum incompleto e nenhuma
  amostra de reserva Express no intervalo. Boot, revisão e janela
  conferem; o observador teve 118 leituras em risco e três vencidas.
  A coleta é uma referência histórica, não evidencia folga atual.
- [x] EXPRESS-02A.3d.13 (local) — a triagem verifica se a vida
  do container Raiju cobre o intervalo. Se o container capturado
  iniciou depois do começo da observação, não usa essas amostras
  como se fossem uma execução contínua. Metadados ausentes ou
  anteriores ao fim deixam a linha de base sem confirmação.
- [x] EXPRESS-02A.3d.14 (local) — preserve the checkpoint margin until
  each UploadPart and final commit. The exclusive start cutoff uses the
  earliest of the observation expiry, lease expiry and restore slack
  deadline, minus the full charged batch time and provisional guard.
  Preparation and source reads consume that time. A shortened lease
  invalidates the grant; renewal cannot extend it. Regression cases use
  simulated providers and isolated databases. A batch with any possible
  remote write stays fenced on error; elapsed time is not proof of
  settlement. No guard calibration, pilot activation or cloud operation.
- [x] EXPRESS-02A.3d.15 (isolated) — drain a partially issued window
  without stranding a confirmed upload. Each start consumes its own
  request ID. Only a successful response with a nonempty ETag and the
  coordinator's committed checkpoint clear that pending request.
  PostgreSQL rehearsal: part 1 completed while 2 and 3 missed the cutoff;
  the next lease sent only 2 and 3 and committed once. Lost response,
  empty ETag, failed persistence and process death still fence the upload.
  This is not orphan recovery or evidence from an OCI pilot.
- [x] EXPRESS-02A.3d.16 (isolated) — recheck restore pressure before each
  Express part and final commit, including after a slow source read or
  durable commit intent. Use the submissions captured by the original
  grant. Hold on new unaccounted submissions, urgent restored work
  (including backoff or unqueued objects), or an inconclusive SQL read.
  PostgreSQL with simulated providers: a new risk after the first part
  blocked both siblings and the next claim. After risk cleared, only
  parts 2 and 3 were sent, with one commit and no retry charged. Four
  already issued parts also drained safely in a separate rehearsal.
  No production activation, scope approval or guard calibration.
- [x] EXPRESS-02A.3d.17 (isolated) — recheck competing leases at the
  part and commit boundary. A newly leased 50 GB file previously allowed
  both simulated calls to start even though the batch no longer fit.
  Against the original observation, count only unaccounted peer bytes,
  keep the whole grant charged and never extend the original deadline.
  A changed dispatch batch or expired peer lease vetoes issuance.
  SQLite and PostgreSQL checks cover the exact time boundary, a small
  competing copy that still fits, and a departure before the cutoff.
  In the PostgreSQL worker rehearsal, a 70 GB competing lease after
  part 1 prevented parts 2 and 3 and the next claim. After the peer
  finished, only the two missing parts were sent and commit ran once.
  Fifteen targeted regression cases passed, including hard restart,
  timeout, scope drift and replacement of the reservation token.
  No automatic settlement, change to ordinary dispatch or pilot activation.
- [x] EXPRESS-02A.3d.18 (isolated) — combine the 100-object scope check
  with real queue selection, reservation and concurrent part preflights
  on PostgreSQL. Ten groups of four 64 MiB parts, 8,000 restored queue
  items, 100,000 measurements: per-check p95 195.97 and 257.27 ms,
  maxima 220.65 and 263.97 ms. A sibling version change vetoed commit.
  The clock, budget and receipts are synthetic; this does not time
  provider I/O or authorize a pilot.
- [x] EXPRESS-02A.3d.19 (isolated) — fence part and commit starts against
  the exact restore budget used for admission. Reuse the claim predicate
  inside the existing identity query. A later risk forecast with the
  same version and unchanged samples, a rebuild, suspension, failure or
  missing snapshot blocked the next part on SQLite and PostgreSQL.
  Disabling capture after the commit intent was saved also prevented
  the simulated provider call and retired the unissued intent on PostgreSQL.
  All 11 cases failed before the fix and passed after it. The PostgreSQL
  regression also covered replacement by the real consolidator, 40
  bounded checks without an additional statement, four concurrent
  starts, checkpoint resumption and a simulated worker crash. The pilot stays off.
- [x] EXPRESS-02A.3d.20 (isolated) — screen the last part or commit of
  an approved STANDARD upload against the remaining window. With only
  one byte outstanding and seven seconds of slack, the old screen held
  the file. SQLite and PostgreSQL now require matching local progress,
  consecutive part numbers, exact sizes, ETags and SHA-256 receipt shape.
  A commit still needs more than five seconds and a separate reservation.
  A missing full part cannot use that commit window. A PostgreSQL restart
  rehearsal with 10 GB of protected restores and a 6 Mbps recovery sample
  preserved four 16 MiB parts, sent just the last byte and committed once
  against simulated providers. No change to OCI verification, pilot
  authorization or the full-file observation gate.
- [x] EXPRESS-02A.3d.21 (isolated) — reduce PostgreSQL identity planning
  after a 250 ms statement timeout in the restart rehearsal. Keep the
  explicit join tree only for the final read-only transaction. No extra
  round trip or change to the timeouts, reservation, or approval check.
  On the same disposable database the concurrent identity p95 was 65.03 ms
  before and 24.71 / 40.03 ms after. Full preflight p95 varied from
  215.71 to 320.97 ms after the change (270.78 ms before); this is not
  evidence of a production SLA. Real-load calibration remains pending.
- [x] EXPRESS-02A.3d.22 (isolated) — latch the first final preflight veto
  for all unissued parts of that grant, even when a sibling's earlier
  positive read returns late. Keep accepting durable receipts for parts
  that crossed the SDK boundary. A missing receipt still blocks release.
  The Raiju rehearsal times out the second part on PostgreSQL, allows
  the third read to finish after recovery and checks that only part 1
  was sent. A fresh grant resumes parts 2 and 3 and commits once.
  No durable state change, ordinary transfer change or pilot activation.
- [x] EXPRESS-02A.3d.23 (isolated) — retire the exact Express commit
  reservation and intent in the same transaction as the accepted delivery.
  Reproduced a stranded reservation after loss of the database commit
  acknowledgment. SQLite and PostgreSQL now reconcile the surviving receipt
  without another upload. A failed write or changed intent retains the
  checkpoints and hold. No change to already stranded grants or pilot flags.
- [x] EXPRESS-02A.3d.24 (isolated) — distinguish an unacknowledged local
  commit after OCI acceptance from an unknown provider result. The running
  dispatcher rechecks the exact lease and receipt before closing the queue
  item and accounting for the bytes. A changed lease remains untouched.
  Reproduced an incorrect FAILED transition before this fix and verified
  the corrected path on SQLite and PostgreSQL. No additional provider call.
- [x] EXPRESS-02A.3d.25 (isolated) — recheck dispatch batch, queue size,
  absence of a restore deadline and object state in the existing preflight
  query. Five PostgreSQL races previously reached simulated upload or
  commit; all now stop before the call. No additional SQL round trip.
  Local P95: 59.66 ms over 40 checks with 100,000 samples and 8,000
  restored items; 235.98 ms over 40 scoped checks with four concurrent
  parts and a 100-object batch. Not production timing or guard calibration.
- [x] EXPRESS-02A.3d.26 (isolated) — bind each part start and settlement
  to every request in its grant. Reject mixed commit evidence and
  preserve replacement or extra traces during settlement. After worker
  death, require independent evidence for the exact set of requests;
  a blanket assertion no longer clears an untraced part batch.
  Tested with SQLite and disposable PostgreSQL, including nine reproduced
  failures, three settlement races and a simulated provider. Local P95
  was 73.77 ms for 40 boundary reads (eight statements each) and
  341.49 ms for 40 scoped checks with four siblings and 100 objects.
  Not production timing, provider verification or pilot authorization.
- [x] EXPRESS-02A.3d.27 (isolated) — reject nonzero progress without an
  upload identity through admission, reissue, creation and inspection.
- [x] EXPRESS-02A.3e — inspeção limitada e somente leitura para suporte:
  executar scripts/inspect-express-window.sql com psql. Mostra o item,
  a vigência, o vínculo com o lease anterior, o checkpoint e o recibo local,
  sem mostrar tokens, nomes de objetos ou segredos. A coluna
  remote_settlement_verified é sempre falsa: o banco local não comprova o
  encerramento de uma operação no OCI. Se houver reserva expirada, manter
  o piloto desligado e não remover o registro com SQL manual. A ausência da
  tabela indica schema anterior a 160, não uma lane livre.
  Com `-v queue_item_id=ID`, consulta também a criação sem confirmação
  do item, mesmo sem reserva global. O ID de rastreamento só aparece
  mediante opção explícita para suporte restrito.
- [x] EXPRESS-02A.3e.1 (isolated) — distinguish local part-request shape
  from checkpoint coverage in the read-only inspection. PostgreSQL and
  psql rehearsals found part 2 missing from four requests with three
  checkpoints. The default output omitted private identifiers, the explicit
  support option revealed only synthetic IDs during testing, and both
  reported no proof of remote settlement. Schema fallback also tested.
- [x] EXPRESS-02A.3e.2 (isolated) — reproduced two false classifications
  in read-only PostgreSQL inspection: malformed local checksums matched,
  and historical audit data on completed transfers appeared orphaned.
  Recheck part widths, short tails, blank identifiers and receipt shape;
  distinguish local delivery from remaining working checkpoints. Two
  PostgreSQL cases passed, including redaction and the five-row limit.
  Local delivery is not confirmation of remote settlement.
- [x] EXPRESS-02A.4a — sumarizar telemetria sem chamadas ao provedor:
  executar python3 -m app.express_window_calibration bundle.zip.
  Bundle 20261224T123048Z-dc34cf1df97f: 64 lotes concluídos, 1.537
  janelas suprimidas. Nos 19 lotes de quatro partes e até 256 MiB,
  P95 de 10,22 s por lote e 384 ms para a soma dos checkpoints do lote.
  Não usar o P95 dessa amostragem como limite operacional. Quando a
  telemetria Raiju estiver ligada, a revisão nova também amostra lotes
  incompletos após drenar os futuros locais, separadamente dos sucessos.
- [ ] EXPRESS-02A.4b — coletar o fim da cópia e do commit sob carga e falhas
  em cenário controlado. Tempo de drenagem local e leitura de partes no OCI
  não provam, por si só, que uma requisição com resultado ambíguo terminou.
  Não derivar desse relatório autorização de piloto nem guarda automática.
- [x] EXPRESS-02A.4b.1 (isolado) — distinguir o tempo até a resposta do
  commit do tempo após a resposta até o recibo local. O ensaio injeta
  falha na persistência após o destino simulado confirmar o commit:
  a entrega não é presumida e a reserva só sai pela reconciliação
  assistida. O relatório separa observações com resposta de timeouts sem
  resposta e não atribui a estes uma duração no provedor. A coleta real
  sob carga continua pendente.
- [x] EXPRESS-02A.4b.2 (isolated) — separate final admission, SDK call
  and receipt timing. Keep ordinary and Express samples distinct and
  flag ambiguous commits in the observer checklist. A synthetic 2 s
  guard followed by a 3 s SDK call previously attributed 5 s to the
  SDK. The worker now reports 2 s and 3 s separately and preserves the
  unconfirmed result if staging fails after the SDK returns. No changes
  to admission, retry, provider calls, or production authorization.
- Evidência operacional complementar: bundle
  `raijin-diagnostic-20261224T210030Z-0ef815a5ce9e.zip`, revisão
  `72cdb3f6`, sem pareamento com uma janela de observador. O leitor
  encontrou 1.099 registros de lote concluído, 1 incompleto e 113 commits
  registrados (P95 799,87 ms, máximo 7.505,50 ms), com 20.608 janelas
  suprimidas reportadas. São amostras do Raiju, não contagens únicas nem
  evidência de carga Express ou de desfecho remoto em caso de falha.
- [x] EXPRESS-02A.4c — em ensaio isolado, simular parte aceita e commit
  aplicado pelo destino, ambos sem resposta ao worker. O Raiju retém a
  reserva e os checkpoints, não presume entrega e bloqueia nova tentativa
  antes de consultar ou abrir outro upload. A telemetria distingue commit
  registrado (OCI respondeu e o recibo local foi gravado) de commit sem
  confirmação; esses eventos não liberam reservas por si mesmos.
- [x] EXPRESS-02A.4d — ensaio OCI isolado via VDI: uma parte de upload
  aberto foi consultada pelo ID e conferida por ETag; um commit feito uma
  única vez foi verificado independentemente, byte a byte. Ambos os
  artefatos sintéticos foram limpos. A resposta do commit foi ignorada,
  não houve queda real de conexão e nenhum restore AWS foi solicitado.
- [x] EXPRESS-02A.4e — implementar a reconciliação assistida de um commit
  Express com identidade durável (schema 161) e conferência por HEAD.
  Não há ativação automática do piloto.
- [x] EXPRESS-02A.4f — o HEAD real no OCI devolveu identidade e tamanho
  corretos e o SHA-256 esperado, seguido por `-2` num upload de duas
  partes; o artefato foi removido. A reconciliação aceita o hash com ou sem
  sufixo, mas, se presente, exige a contagem exata. Recalcula o checksum
  agregado dos recibos persistidos, verificando ordem, tamanho e cobertura
  das partes, antes e depois da consulta ao OCI.

  Em manutenção **QUIESCENT**, confirme no host que o Raiju original
  não pode mais emitir trabalho e identifique o item pela inspeção SQL.
  Execute a consulta com o ID da execução de manutenção ativa:

  ```bash
  sudo podman exec -e PYTHONPATH=/app raijin-app \
    python3 -m app.express_commit_recovery --item-id ITEM_ID --maintenance-id EXECUTION_ID
  ```

  `OCI_COMMIT_VERIFIED` indica somente uma conferência positiva. Para
  registrar a entrega, repita a chamada com `--apply --confirm-worker-fenced`.
  A chamada repete o HEAD, confere o endpoint, a chave, a identidade nova
  do upload e do objeto, o ETag de origem, o tamanho e o SHA-256 multipart;
  revalida a manutenção e a reserva e registra entrega e liberação na mesma
  transação. Não lê o conteúdo do objeto nem faz nova gravação no OCI.
  Não entra ou sai de manutenção, nem aborta uploads. Qualquer divergência,
  ausência ou erro deixa a reserva e o checkpoint intactos; reservas de
  partes ou criadas antes do marcador não podem ser conciliadas por esse
  procedimento. Não use a ausência após HEAD como autorização de reenvio.

  A preferência de Retry / Resumed da fila normal é independente do P0.
  Ela usa alternância persistida (schema 162), só depois do horário de
  retry e sem passar por cima de restore urgente ou crítico. Reservas
  Express não conciliadas permanecem fora das escolhas da fila normal.
- [x] EXPRESS-02A.4g (local) — simular a perda da resposta no caminho
  real de cópia do Raiju. O destino simulado deriva o checksum, o número de
  partes e o tamanho dos bytes que recebeu, sem consultar a intenção local.
  Após recuperar o lease e passar pela barreira de manutenção, verificar sem
  modificar os registros e aplicar uma única entrega, sem releitura S3,
  retransmissão, download ou exclusão OCI. Ausência do objeto e divergência
  no número de partes preservam a reserva e os checkpoints.
- [x] EXPRESS-02A.4h (OCI real) — repetir somente com um banco descartável,
  processos de teste e o prefixo sintético autorizado. Descartar a resposta
  depois de o SDK confirmar o commit, sem interromper rede, banco, workers ou
  manutenção de produção. Guardar a evidência de um commit e um único
  recibo aplicado; limpar somente o artefato sintético identificado. Se a
  VM não puder hospedar um banco isolado, não apontar o ensaio para o banco
  do Raijin. O ensaio não autoriza liberar reservas automaticamente.
  Usar `scripts/smoke-express-commit-recovery.py` pela VDI, com
  `--confirm-isolated-probe`. O script força SQLite em memória, limita o
  destino a `bkp-raijin` (Vinhedo) e só grava uma chave sintética no
  prefixo autorizado. Guardar os registros JSON `verify`, `applied` e
  `cleanup`. Se o resultado do commit for incerto, não executar novamente
  nem limpar manualmente: guardar a etapa, a chave e o ID de upload.
  Evidência via VDI, 24/12/2026 às 13:22 (horário exibido na VM):
  imagem instalada `0e8d40c1`, verificador e script carregados da revisão
  `2b9733bc` apenas no processo do ensaio, SQLite em memória,
  `verify.unchanged=true`, `receipts=1`, `uploads=2`, `commits=1`,
  `replay_blocked=true` e `cleanup.deleted=true`. O SDK recebeu
  a confirmação antes de ela ser descartada no processo de teste.
  Não repetir esta coleta para validar a conexão do despachante.
- [x] EXPRESS-02A.4i (isolated) — Reject mixed part and commit evidence
  before the assisted HEAD, after it and at settlement. A final object
  receipt cannot settle outstanding part requests or reserved bytes.
  `test_mixed_part_and_commit_evidence_never_releases` injects both
  conflicts at all three boundaries and checks the parked item, intent,
  upload, checkpoints and absence of a delivery event. This does not
  establish that orphaned requests have stopped at the provider.
- [x] EXPRESS-02A.4j (isolated) — Recheck the full durable intent and
  absence of part traces in the last read-only dispatch snapshot. In
  PostgreSQL the simulated SDK previously received one commit after
  replacement, removal or mixed evidence. A pause could discard the
  replacement. All four cases now preserve the hold and both checkpoints
  with no commit call. A clean pre-call veto can still release its own
  unchanged intent. Changes after that snapshot require receipt checks.
- [x] EXPRESS-02A.4k (isolated) — PostgreSQL 16 and separate Raiju
  processes: one simulated upload, five parts and one commit with a lost
  response. Restart preserved the parked item and all five checkpoints.
  The maintenance barrier rejected a 31-second-old heartbeat before HEAD.
  Independent verification and assisted application recorded one receipt,
  rejected replay, and two controller passes produced one wave completion.
  No further provider calls on the idle turn. See
  `test_lost_commit_fences_restart_until_assisted_delivery`; this does not
  certify an unsettled remote request or production recovery times.
- [x] EXPRESS-02A.4l (isolated) — Recheck the dispatched identity when
  the commit response arrives. Before the fix a concurrent change to the
  destination key allowed the worker to mark the wrong destination copied.
  In PostgreSQL 16 with simulated providers, changing either key, the
  destination bucket, current revision flag or queued size during commit
  preserved the grant, intent, upload and two checkpoints without a receipt.
  A source pause alone preserved the successful delivery. One commit per
  case; see `test_commit_response_only_confirms_the_dispatched_file`.
- [x] EXPRESS-02A.4m (isolated) — Preserve dispatch identity across
  restarts. A simulated recovery previously accepted a different S3 key
  with the same destination, size, version and ETag. Schema 169 stores
  a fingerprint in new intents. SQLite and PostgreSQL tests reject key,
  modification time, bucket, prefix, wave, project or part-size changes
  before or during HEAD. Upgrade from 168 preserves an outstanding intent
  without fabricating the missing fingerprint; both recovery modes refuse
  it. Rollback capture detects a changed fingerprint without exposing it.
  In the PostgreSQL restart rehearsal a changed timestamp blocked both
  modes before HEAD, retaining five checkpoints. With the original identity,
  one simulated commit yielded one receipt and one wave completion; replay
  was refused. The updated smoke script ran with a mock client only.
  No pilot, remote evidence collection or UI-ASYNC acceptance.
- Evidência operacional de 14:29–14:39 UTC, revisão efd7dd0f, bundle
  20261224T144137Z-eb482b900f9d: 118 AT_RISK, 3 EXPIRED, zero STABLE;
  20 lotes concluídos e nenhum incompleto observado. Dois lotes de
  quatro partes, máximo 5,01 s. A janela crítica continha 25,02 TB,
  incluindo 21,90 TB pendentes de restore. Só esse volume demandaria
  aproximadamente 107 h a 517,41 Mbps conservadores, para 57 h 23 min
  até o vencimento. O piso aritmético era 969 Mbps, sem ocupação,
  retentativas ou margem; não é recomendação de banda. Nessa janela,
  escolher um arquivo Express menor não resolveria o déficit existente.
  Releitura pareada da série física desse mesmo intervalo: 28 amostras,
  P95 de 24,51 s entre amostras, maior lacuna de 24,88 s (incluindo
  bordas), zero lacunas de 30 s e 25/25 pares teoricamente elegíveis.
  O histórico limitado do ZIP alcançou o início da janela. Portanto, nessa
  coleta a cadência física não explica, por si só, a ausência de folga.
  Os três pontos vencidos não demonstram falha de captura nem isolamento
  do atraso de publicação. A telemetria tem 20 lotes comuns, mas nenhum
  registro de commit na janela; não há base pareada para definir a margem
  de commit. Este resultado não é evidência do estado atual da VM.
  Não repetir coleta idêntica
  como condição de desenvolvimento; comparar quando a carga pendente
  mudar ou quando houver evidência nova sobre o fechamento da operação.
- [x] EXPRESS-02A.4d — o relatório aceita --observer-json express-shadow.json
  e limita as amostras ao intervalo observado somente quando o bundle
  cobre o período e a revisão e o boot coincidem. A saída continua sem
  recomendar guarda nem autorizar piloto.

### 3. feature/raikou-adaptive-restore-admission

- [x] EXPRESS-03.1 — decisão isolada em app/express_admission.py. Simulação
      de 400 TB pendentes, nova wave de 5 TB, retenção de um dia, prazos
      cumulativos e liberação de objetos pendentes. Ao atingir o limite de
      continuidade, apenas a demanda P0 ainda não reservada pode ceder.
      Nenhuma alteração no fluxo real de emissão de pedidos nesta etapa.
- [x] EXPRESS-03.2 — integração local ao agendador dinâmico e à reserva P0.
      Ambos usam o controlador da lane e descontam leases ainda não observados.
      A própria tarefa de submissão impede reutilizar a folga durante o envio
      e até o resumo reconhecer a conclusão da tarefa e a captura dos objetos.
      SQLite e PostgreSQL 16: nova sessão não repetiu admissão; após atualizar
      o resumo, uma nova tarefa foi liberada. Sem demanda P0 as duas vagas
      normais foram usadas. Testes em test_restore_release_units,
      test_console_observability e test_express_priority, sem AWS real.
- [x] EXPRESS-03.3a — PostgreSQL 16: com publicação persistida, manter a
      transação de admissão aberta impediu o claim e vice-versa. Novo processo
      Python, em outra conexão, reconheceu o bloqueio pela tarefa gravada.
      SQLite e PostgreSQL: progresso de outra wave na mesma origem não impede
      reconhecimento; mudança de vínculo ainda bloqueia. A verificação cobre
      até 512 mudanças por consulta, acima disso aguarda a consolidação.
      Pausa ou drenagem retiram demanda futura, sem devolver leases ativos.
- [x] EXPRESS-03.3b — teste local de 8.000 registros de 50 GB (400 TB),
      60 decisões a cada 20 s simulados. A pressão adiou 59 pedidos potenciais;
      o prazo de continuidade protegeu a principal e, após esvaziar a fila,
      a decisão retornou a NO_EXPRESS. P95 de preflight local de 84,23 ms
      na primeira execução e 34,77 ms após separar elegibilidade por wave.
      Resumo simulado, sem medir rede ou latência HTTP. Após reinício em
      processo Python novo, run_once('raikou-shin') passou pela admissão
      real sem duplicar a tarefa; preços, planejamento e chamadas externas
      isolados. Sem vazão, P0 continua retido: só a principal no prazo de
      continuidade, com preflight normal seguro, resumo recente e sem
      compromissos anteriores pode aquecer a lane.
- [x] EXPRESS-03.4a (local) — test_measured_capacity_veto_and_recovery_across_sessions:
      1 TB em RESTORING e P0 multipart de 50 GB. Antes da correção, a medição
      de 10 Mbps sem alterações de objetos podia deixar a previsão em 810 Mbps.
      A captura global passa a agendar observabilidade mesmo sem uma source
      alterada. O despacho confere as três medições que originaram o orçamento
      (ID, horário e taxa) antes de aceitá-lo. A mudança bloqueia P0 antes da
      consolidação, inclusive correção de amostra antiga. Em SQLite e PostgreSQL,
      com relógio simulado e sessões novas, 900 → 10 → 900 Mbps manteve o veto
      enquanto a amostra baixa estava na janela; a segunda leitura saudável
      distinta liberou o claim, sem apagar o checkpoint nem mudar o restore.
      Este ensaio não mede cadência de produção ou reinício de serviço.
- [x] EXPRESS-03.4b (local) — tests/test_express_raiju_restart.py -k postgres:
      cinco processos independentes executaram run_once('raiju') com PostgreSQL
      16 e clientes S3/OCI simulados. Com 1 TB ainda em restore, a parada
      cooperativa preservou quatro partes (16 de 17 bytes) sem lease. O segundo
      processo simulou a reversão descrita em EXPRESS-06.5. A queda
      de 900 para 10 Mbps reteve a retomada. Após recuperação a 900 Mbps,
      somente a parte 5 foi enviada, com um único commit OCI, OCI_ACCEPTED
      e nenhum restore Express. O quinto processo não repetiu a cópia.
      Telemetria de claim e janelas multipart conferida. Passos simulados de
      1 s para não adiantar o relógio além da tolerância de 15 s da captura
      PostgreSQL; sem alteração dos limites reais. Não mede vazão de rede.
- [x] EXPRESS-03.4c (local) — no PostgreSQL, dois processos Sei separados
      usam o mesmo manifesto e a publicação persistida. A 10 Mbps o
      primeiro adia o CreateJob sem consumir tentativa; após a recuperação
      a 900 Mbps, o segundo envia uma vez, sem reenviar o manifesto.
      O claim real do Raiju aguarda o consolidador contabilizar os bytes
      da tentativa nova e a anterior. Não é ensaio da VM nem executa
      chamadas à AWS ou OCI.
- [x] EXPRESS-03.4d (local) — o ensaio multipart anterior estacionou em
      `EXPRESS_OUTCOME_UNCONFIRMED` porque o banco de teste não tinha
      `express_multipart_commit_intents`, criada na migração 161.
      Após as quatro partes confirmadas, a limpeza da reserva encontrou
      a tabela ausente e tomou o caminho conservador. O ensaio agora
      instala o conjunto de tabelas Express e verifica a liberação da
      reserva no checkpoint, a intenção de commit visível em outra sessão
      antes do envio e a telemetria do recibo. Não altera o worker, o schema
      de produção ou a proteção em caso de resultado incerto.
- [ ] EXPRESS-03.4 — ensaio integrado com telemetria e reinício do serviço
      completo, incluindo a retomada do Raiju e a medição da cadência real.
- [x] EXPRESS-03.4a (isolated) — restart the Raiju entrypoint in six
      independent processes against PostgreSQL with one fixed, inspected
      STANDARD batch. Four 16 MiB parts survived rollback, a mismatched
      approval and restore pressure. The original approval and recovered
      throughput allowed only the final byte and one commit. No further
      calls on the idle turn. Providers and time are simulated; this is
      not a service deployment or a production cadence measurement.
- [x] EXPRESS-03.5 (local) — a decisão de um novo restore aguarda tarefa
      anterior READY/RUNNING ou restore ativo ainda não contabilizado.
      Uma submissão já contabilizada ou terminal e PREPARE_STANDARD não
      acionam essa barreira. A matriz verifica que o preflight não altera
      tarefas, tentativas ou jobs anteriores e não cria uma tarefa nova.
      Sete cenários nos dois bancos mais três testes de política passaram
      (17 casos). Não substitui um ensaio operacional nem chama AWS.
- [x] EXPRESS-03.5a (isolated) — a successful Batch submission with
      a job ID still requires capture if polling advances the wave to
      transfer, partial failure or pause before budget publication.
      Test the first claim, a new restore, a previously authorized part
      and the observer's transition from pending to expiring bytes.
      All 36 focused cases passed on SQLite and PostgreSQL, including
      the publication of exactly one expiry window for the same bytes.
      No pilot activation or provider operations.
- [x] EXPRESS-03.5b (isolated) — protect temporary restore capacity
      across a failed, cancelled or paused submission. A durable send
      intent may outlive the task even before the job ID is saved. Test
      interruption before issuance, during CreateJob, and after applying
      500 of 501 members, plus recovery of the same task and budget
      capture. No-demand ordinary admission stays available. The isolated
      PostgreSQL observer measured 58.00 ms P95 over 40 preparations with
      100,000 historical cells. This is not production acceptance.
- [x] EXPRESS-03.5c (isolated) — keep a known deadline shortfall visible
      when a different submission is uncertain. Two scenarios reproduced
      the missed warning: an interrupted submission and a second wave with
      no request time. At 72 Mbps, 45 MB restored plus 45 MB requested
      exactly consume the ten seconds left after the safety margin.
      Unknown work never counts as free capacity. Queue marks the known
      volume as partial, withholds residual rates and slack, and expires
      the warning with the measurement. No added HTTP reads or UI
      calculations. Both scenarios passed on SQLite and PostgreSQL 16;
      Chromium checked English, Portuguese and expiry. Queue preparation
      with 800 closed and 16 active batches measured 78.86 ms P95 over
      20 iterations including snapshot storage, not HTTP or commit time.
      This does not authorize the pilot or validate actual AWS deadlines.
- [x] EXPRESS-03.6 (local) — pressão futura considera apenas waves com
      vínculo congelado íntegro e rota regional compatível, como no claim.
      Uma rota invalidada deixa de penalizar novos restores pela fila P0
      ainda não reservada, mas leases ativos continuam contabilizados;
      nenhuma reserva, tentativa ou job existente é alterado. SQLite e
      PostgreSQL 16 passaram; P95 de 31,84 ms na admissão com 8.000 itens
      sintéticos (400 TB), sem chamada cloud.
- [x] EXPRESS-03.7 (local) — a admissão também exclui da pressão futura
      waves de origens com autenticação bloqueada, usando o mesmo contexto
      durável de credenciais do despacho. Leases ativos continuam
      contabilizados, mesmo durante o bloqueio. Dez casos dirigidos no
      SQLite passaram, incluindo erro STS simulado; não houve chamada AWS.
- [x] EXPRESS-03.8 (local) — a regressão em duas conexões na mesma região
      confirma que o bloqueio de uma não remove a pressão futura da outra.
      Um lease ativo da conexão bloqueada ainda protege a ocupação.
      Sete casos passaram em SQLite e PostgreSQL 16. No ensaio de 400 TB
      sintéticos com o filtro de credenciais na admissão, P95 de 51,52 ms;
      a variante SQLite da medição PostgreSQL foi pulada.
- [x] EXPRESS-03.9 (local) — a pressão futura também exige que bucket S3,
      bucket OCI e prefixo de destino coincidam com a política congelada.
      Alterar a rota não adia novos restores por causa de arquivos que o
      Raiju já não pode reservar; leases ativos continuam protegidos.
      Sete testes SQLite passaram, incluindo a revalidação do claim.
- [x] EXPRESS-03.10 (local) — a exceção de partida a frio só admite um
      restore comum com retenção válida e sem urgência na fila viva.
      Um arquivo restaurado que chega após o snapshot vazio veta a
      admissão; a verificação não altera tentativas nem reservas.
      Nove testes focados em SQLite passaram, sem chamar AWS.
- [x] EXPRESS-03.11 (local) — o preflight com vazão medida também verifica
      a urgência da fila viva após obter o lock da lane. Um restaurado
      urgente que chegou depois da consolidação adia a nova admissão,
      sem escrever na fila. A retenção de 1 a 30 dias é validada nos dois
      caminhos. Quatorze testes passaram (12 SQLite/política e 2 PostgreSQL);
      o P95 da admissão de 8.000 itens sintéticos foi 67,84 ms no PostgreSQL
      16 isolado. Não mede o ciclo integral do controlador na VM.
- [x] EXPRESS-03.12 (local) — a proteção viva também procura restaurados
      do inventário perto da expiração que ainda não entraram no próximo
      lote da fila (inclusive com entrada cancelada e elegível a recarga).
      Usa o intervalo indexado de expiração e a chave wave/objeto, sem
      estimar vazão por arquivo. Oito casos passaram nos dois bancos;
      P95 de 87,02 ms no preflight de 8.000 itens sintéticos e 36,69 ms
      na sondagem de risco em cenário separado no PostgreSQL 16 local.
- [x] EXPRESS-03.13 (local) — a checagem viva também segura o P0 e
      novas admissões se um restore vencer antes de entrar na fila, ou
      com a entrada cancelada e ainda elegível para voltar à fila.
      O veto devido ao vencimento antigo deixa de se aplicar quando
      a wave já aguarda reaprovação; Express não altera o arquivo nem
      solicita outro restore.
- [x] EXPRESS-03.14 (local) — se não houver demanda Express, a admissão
      ordinária continua sem exigir snapshot. Se o controlador da lane
      existir, o agendador confirma a ausência de demanda sob o lock
      compartilhado com o Raiju e o mantém até gravar a tarefa de restore.
      Se houver disputa ou surgir demanda durante a decisão, reavalia no
      ciclo seguinte. O primeiro restore continua possível antes da
      inicialização do controlador.
- [x] EXPRESS-03.15 (local) — se o operador reduzir o limite de banda,
      a seleção, o claim P0 e a admissão de novos restores com demanda
      Express reavaliam o limite persistido. Uma publicação cuja vazão
      conservadora exceda o novo teto aguarda consolidação, sem cancelar
      transferências em curso. A Queue localiza o motivo em EN-US/PT-BR.
- [x] EXPRESS-03.16 (local) — ao consolidar com um teto de banda
      diferente, a sequência de confirmações recomeça em RECOVERING.
      O ponto só volta a STABLE com nova medição física compatível;
      uma confirmação obtida sob o teto anterior não é reaproveitada.
      A alteração persistida do teto, sem nova amostra de tráfego,
      já republica o ponto com a mesma medição física em RECOVERING;
      só a publicação seguinte, com nova medição, retorna a STABLE.
- [x] EXPRESS-03.17 (local) — observador, Queue, claim e admissão
      invalidam a estimativa quando o limite registrado difere do
      vigente: queda, aumento ou remoção do teto. Pontos antigos
      sem esse campo ainda são vetados se excederem o teto atual.
      O último alerta de risco permanece até nova consolidação.

- [x] EXPRESS-03.19 (isolated) — recheck physical samples, bandwidth,
      live risk, lease expiry and the budget clock after inspecting scope
      and aggregating P0 demand. Six stale-input cases previously admitted
      a new restore. SQLite and PostgreSQL now reject them, including
      changes committed by an independent PostgreSQL writer. Sei parked
      the simulated request without a retry and reused one manifest for
      one submission on a fresh budget. The 400 TB rehearsal (8,000 queued
      files, 60 decisions) measured local preflight P95 114.67 ms with
      synthetic publications; not a production latency or pilot approval.
- [x] EXPRESS-03.20 (isolated) — charge unclaimed Express work only
      from the first protected deadline at or after both availability
      and retry time, accumulating it through every later deadline.
      Previously a retry deferred to day two could block day one even
      when all 16 TB fit within the two-day 16.92 TB budget. At 17 TB
      the same fixture still defers. Active leases and unsettled parts
      remain protected regardless of retry time. The query coalesces
      ready work; above 512 release groups it falls back to charging
      the entire horizon rather than truncating demand.
      Six reproductions failed before the change and passed afterwards
      on SQLite and PostgreSQL. The simulated Sei submission reused
      one manifest, spent no retry while held and issued exactly one
      request after the competing retry moved past the early deadline.
      Local PostgreSQL 16 preflight P95: 129.56 ms over 60 decisions
      on 8,000 synthetic files (400 TB). Not HTTP or production latency.
      Run the admission and retry horizon cases in test_express_priority,
      test_express_admission and test_restore_preparation. No pilot switch
      or provider changes.
- [x] EXPRESS-03.39 (isolated) — exclude unclaimed releases outside the
      current dispatch grant from new temporary restore pressure.
- [ ] Ajustar apenas novas solicitações à AWS à vazão residual e retenção.
      Preservar restores solicitados e acompanhar os que ainda serão liberados.
      Retomar gradualmente, sem oscilações nem bloqueio indefinido da principal.
- [x] EXPRESS-03.18 (isolado) — a admissão continua debitando os bytes de uma
      reserva de partes incerta após a recuperação do lease, mesmo se o
      item deixar a fila elegível. Quando o item aguarda retomada, a parte
      reservada sai da demanda futura e vira ocupação que não pode ser
      preemptada. Um lease original ativo já cobre o lote. O teste verifica
      os limites da retenção e bloqueia o atalho de partida sem amostras
      enquanto esses bytes estiverem retidos. Nenhum restore existente é
      modificado e o piloto permanece desligado.
- [x] Demanda futura do piloto (local): criações sem confirmação e
      lotes fora do escopo do artefato não pressionam a admissão de
      restores como trabalho futuro. Leases ativos e bytes já reservados
      continuam contabilizados, mesmo fora do escopo.
- [x] A admissão exclui também a demanda ainda não iniciada quando a
      impressão digital do lote autorizado diverge. Uma falha de banco
      ao consultar o escopo não é tratada como ausência de demanda.
- [x] Limite multipart do piloto (local): objetos no limite da cópia
      direta ou menores não disputam a seleção P0 nem pressionam
      a admissão de restores como demanda futura. Permanecem retidos
      sem cair na fila comum; escolher somente objetos multipart para
      o lote que precisa concluir no piloto.
- [x] Conferência do tamanho mínimo (local): a inspeção do lote
      informa a quantidade e o volume de arquivos que o piloto não
      despacha por tamanho. A opção `--require-all-multipart`
      rejeita esse lote sem emitir impressão digital.
- [x] Triagem da coleta (local): mesmo quando a previsão indica
      `WOULD_FIT`, o relatório do observador sinaliza se o candidato
      não alcança o tamanho mínimo para despacho multipart. O limite
      padrão é compartilhado com o executor, sem importar o banco
      nem alterar os resultados da simulação de folga.
- [x] Pareamento por tamanho (local): a triagem pode cruzar a coleta
      com o JSON da inspeção do primeiro lote. Exige um objeto para
      comparar bytes e separa falta de candidato, divergência e tamanho
      sem suporte. Tamanho igual não comprova identidade nem autoriza
      o piloto.
- A triagem exige também boot e revisão iguais no observador, bundle
  e inspeção do primeiro lote. Relatório antigo sem essa evidência fica
  explicitamente sem confirmação, mesmo que o tamanho seja igual.
- A captura de escopo agora inclui horário do snapshot. A triagem
  sinaliza se a inspeção não comprova uma leitura após o fim do
  observador; isso não garante que o lote permaneça igual depois.
- [x] Checklist consolidado (local): `operational_checklist` separa
  pareamento, capacidade, cadência, referência multipart e escopo.
  Reversão, UI-ASYNC e aprovação permanecem explícitas mesmo quando
  os arquivos passam na triagem.
- [x] Estado do P0 no bundle (local): a triagem registra a chave
  observada no processo da aplicação. Bundle antigo indica estado
  não confirmado; a revisão sozinha não comprova a chave e o campo
  não substitui a verificação dos workers na reversão.
- [x] Estado no observador (local): registrar o estado da chave no
  processo da coleta no início e no fim. A triagem distingue ausência,
  ativação e mudança sem presumir o estado dos workers durante a janela.
- [x] Consultas de escopo no caminho operacional (local): no PostgreSQL,
      cada instrução tem teto de 250 ms e a espera por lock tem teto de
      100 ms, respeitando limites menores do chamador. O savepoint
      restaura a configuração após sucesso ou timeout e mantém válida a
      transação externa. Isso não é um SLA para toda a admissão.
- [x] Custo da checagem de escopo no teto (isolado): 40 leituras em
      sessões independentes para lote sintético de 100 arquivos no
      PostgreSQL, 13 SELECTs por checagem; P95 de 88,95 ms e máximo de
      100,90 ms nesta execução. O teste limita a quantidade de
      consultas e exige LIMIT nas leituras de objetos. Não inclui
      concorrência de produção, o restante da barreira nem I/O OCI.
      A revisão seguinte agrupou as leituras e limitou as colunas
      de objetos à identidade e elegibilidade, mantendo o formato
      da impressão. No mesmo ensaio: 8 SELECTs, P95 de 78,17 ms e
      máximo de 80,29 ms.
- [x] EXPRESS-03.19 (isolado) — o preflight não adia um novo restore só
      por demanda Express que ainda não poderá rodar até o último
      vencimento considerado (nova retenção ou restore já protegido).
      Inclui o limite exato do horário de liberação e não desconta leases
      ou reservas incertas dessa ocupação.
- [x] EXPRESS-03.20 (local) — o Sei revalida a folga do piloto antes do
      primeiro CreateJob de restore temporário de uma wave agendada.
      Se a janela piorar durante a espera ou preparo, preserva manifesto
      e recibo, sem gastar retentativa. A tarefa adiada e comprovadamente
      não enviada não impede o avanço do P0. Antes de chamar a AWS, o
      worker grava a intenção e libera o lock da lane; uma resposta perdida
      ou um recibo antigo sem marcador preserva o replay do mesmo pedido
      e token. Sem migração de schema, mudança no piloto ou chamada cloud.
- [x] EXPRESS-03.21 (local) — com o piloto habilitado, o orçamento de
      retenção conta apenas Glacier e Deep Archive, sem atribuir
      expiração a Standard ou Intelligent-Tiering. Mesmo um Glacier
      de zero bytes mantém a proteção do novo pedido. O Sei soma os
      bytes por família nas páginas de preparação e usa o volume do
      manifesto congelado; recibos parciais antigos sem esse total
      consultam apenas os membros da tentativa. Com o piloto desligado,
      o agendador conserva a regra anterior.
- [x] EXPRESS-03.22 (isolated) — filter unclaimed scoped demand using the
      same local multipart evidence as Raiju. With 80 GB spare and a single
      runnable 50 GiB file, the old preflight incorrectly deferred a new
      restore. SQLite and PostgreSQL now report WITHIN_CAPACITY; a tighter
      deadline still yields EXPRESS_PRESSURE. Active leases and orphaned
      reservations still veto a restore when their cost exhausts the margin.
      See `test_scoped_parked_uploads_only_charge_committed_work`. Targeted
      PostgreSQL inspection identifies missing fields without disclosing keys
      or upload IDs. No remote settlement, pilot activation or UI acceptance.
- [x] EXPRESS-03.23 (isolated) — charge a live multipart reservation
      beyond the matching STANDARD remainder when Raiju reconciles more
      missing parts after publication. The scheduler and Sei previously
      allowed a temporary restore with 200 MB spare for a 256 MiB grant
      and 64 MiB published. Four reproductions failed on SQLite/PostgreSQL
      before the fix. The protected path now holds without spending a retry
      and reuses the manifest once the reserving worker settles the grant.
      Eighteen focused regressions passed. Separate local PostgreSQL 16
      timing: P95 109.60 ms for 60 preflights with 8,000 synthetic queued
      files (400 TB), not physical throughput or production acceptance.
- [x] EXPRESS-03.24 (isolated) — exercise the reopened-part reservation
      with four Raiju and two Sei process turns on PostgreSQL 16. A
      published one-byte remainder became four in-flight 16 MiB parts.
      Sei held the restore without consuming an attempt. After the final
      byte and one commit, the scheduled retry reused its manifest and
      submitted one simulated job. The observer covered that job and the
      previous 1 TB of pending restores before the idle turn. Simulated
      providers and time; no live pilot or production timing evidence.
- [x] EXPRESS-03.25 (isolated) — protect the earlier live deadline when
      an existing queue row lacks the expiry observed by polling or has
      a later one. Reproduced unsafe restore admission, P0 claim, part
      issuance and commit with simulated providers. The fix retains the
      queue deadline if earlier and uses the same file's predicted copy
      and retry time, without changing the normal queue or AWS requests.
      PostgreSQL 16: 8,000 waiting restores, 40 risk probes P95 74.47 ms;
      40 complete preflights P95 132.02 ms with 100,000 measurements.
      Four concurrent parts with a synthetic 100-object approval measured
      440.45 ms P95 over 40 preflights. Separate 400 TB admission rehearsal:
      164.63 ms P95 over 60 decisions. Local results only, not production
      timing or pilot approval. See [rehearsal](express-pilot-readiness.md).
- [x] EXPRESS-03.26 (isolated) — read the live operating reserve before
      assessing risk and reject an increase during the decision. In two
      PostgreSQL reproductions an independent writer raised the buffer
      from three to five hours; stale cached settings previously allowed
      both a P0 claim and a new restore. Both now wait. SQLite and
      PostgreSQL also exercised a change during the risk read: no lease,
      lost checkpoint or retry charge, then one successful claim on a
      stable setting. This is not a change to the configured margin,
      existing restore jobs, pilot authorization or production state.
- [x] EXPRESS-03.27 (isolated) — preserve the urgent restore veto while
      another Raiju owns the lease, including the handoff from RESTORED
      to TRANSFERRING. Previously, leasing removed the file from both
      waiting and unqueued checks. Eight failing reproductions covered
      restore preflight and simulated part and commit issuance. The same
      risk statement now checks leased work; a delivered object awaiting
      reconciliation stops competing for priority without refunding
      occupancy. PostgreSQL 16 with 8,000 synthetic restores: risk P95
      80.35 ms; pre-issue P95 143.84 ms with 100,000 measurements (40
      checks each). No cloud calls, production changes or pilot approval.
- [x] EXPRESS-03.28 (isolated) — verified an independently committed
      increase from three to five hours of reserve before each simulated
      Express write. An unchanged ten-hour restore deadline moved into the
      protected band. PostgreSQL blocked creation after the marker, part
      upload after the source read and commit after intent. Two confirmed
      parts survived. Each check uses its own repeatable-read snapshot;
      no guarantee is made about changes after that snapshot.
- [x] EXPRESS-03.29 (isolated) — veto Express when a queued or leased
      GLACIER or DEEP_ARCHIVE copy has no expiry on either its queue
      entry or its current RESTORED/TRANSFERRING object. Reproduced
      unsafe admission and simulated create, upload and commit before
      the fix. Verified all five queue states, recovery after polling,
      and a single missing deadline among 8,000 queued copies. Local
      PostgreSQL risk P95 75.26 ms; separate SDK pre-issue P95 148.16 ms
      with 100,000 measurements (40 checks each). No live pilot or
      cloud requests. This check does not scan unqueued inventory.
- [x] Simular lote Express prolongado, término do lote, novas liberações AWS e
      reinício. Não ativar Express em produção antes desta proteção.

### 4. feature/incremental-continuous-pipeline

- [x] EXPRESS-04.14 (isolated) — prepare one exact STANDARD multipart
      observation with transfer approval absent. Bind the route, listing
      identity and byte size, cap LIST at two entries and reject overflow.
      Reuse one request per configuration and retain the historical preview.
      Check the final fingerprint inside the materialization transaction;
      the scheduler still requires independent approval. See
      [the rehearsal contract](express-pilot-readiness.md#preparing-the-first-file-without-authorizing-dispatch)
      and `tests/test_express_first_batch.py`. All 12 new scenarios passed
      on both SQLite and PostgreSQL, including withdrawal after claim,
      rollback on failed inspection and rejection of a changed fingerprint.
      The shipped release has no
      scope or approval. No live listing, restore or transfer was run.
- [x] EXPRESS-04.14b (isolated) — distinguish transfer permission from
      preparation permission in the bundle, shadow collector and paired
      evidence review. Treat missing preparation evidence as unconfirmed;
      do not disclose the route, file or approval details. The review
      never authorizes the pilot, even with both switches disabled.
- [x] EXPRESS-04.14c (isolated) — reject restore tasks on a frozen STANDARD
      wave before a job ID exists, and reject object links to restore
      attempts even on other waves. Verified inspection and the pre-part
      and pre-commit checks on SQLite and PostgreSQL. A local PostgreSQL 16
      rehearsal at the 100-object cap used eight SELECTs per inspection
      (40 runs, P95 73.39 ms). This is not production timing or approval.
- [x] EXPRESS-04.14d (isolated) — do not reuse prior multipart work as
      a fresh incremental admission. A discovered object without a queue
      owner but with a creation marker was previously admitted in SQLite.
      Classify unowned transfer evidence as REVIEW_STATE and preserve it.
      Existing queue ownership and delivery checks retain precedence.
- [x] EXPRESS-04.14e (isolated) — [check a proposed first file](express-pilot-readiness.md#check-the-proposed-file-before-creating-a-batch)
      without listing or creating anything. Reuse the incremental route,
      prior work and inventory classifiers and bind the observation to
      the local FirstBatch route. SQLite and PostgreSQL covered route
      conflicts, an occupied source, prior delivery and changed input.
      PostgreSQL enforced a read-only snapshot and a bounded exact-key
      lookup. No production candidate or authorization was supplied.
- [x] EXPRESS-04.14f (isolated) — bind the prepared first batch to the
      proposed request across materialization and subsequent scope checks.
      Changing only the saved request previously passed a frozen approval.
      Reject a changed request, extra page or staged row, or coordinated
      same-size ETag replacement. The evidence review flags older or
      unbound scope reports. No additional database query or cloud call.
- [x] EXPRESS-04.14g (isolated) — correlate the proposed first file
      with the shadow measurement and the later singleton inspection.
      Three offline cases previously passed on size alone: a different
      request, an unbound simulation and an older scope without a tag.
      Read the successful local check on stdin with `--candidate-report`.
      No additional polls, object reads, dispatch or approval. Retain
      `--candidate-bytes` for unbound sizing only.
- [x] EXPRESS-04.14h (isolated) — recheck source availability before
      opening the first listing client and before reserving the observed
      file. Six SQLite reproductions exposed changed source activity or
      drains after preflight. A hold now defers the same discovery without
      consuming an attempt or discarding an accepted preview. Checks on
      SQLite and PostgreSQL cover recovery, cancellation and replacement
      claims. Chromium covers the hold notice in both locales. No change
      to ordinary incremental batches or authorization.
- [x] EXPRESS-04.14i (isolated) — [repeat observation for a prepared
      first file](express-pilot-readiness.md#repeating-the-observation-after-preparation)
      after a build or VM boot change. With both approvals absent,
      require the original request and batch fingerprints and confirm the
      assigned wave has no execution or copy evidence before and after.
      The PostgreSQL CLI rehearsal uses read-only snapshots, two SELECTs
      per sample and no new listing. Four offline reproductions previously
      matched on file identity despite a changed batch, different job,
      started work or missing state check. The reviewer now distinguishes
      these cases and still flags a short observation. No operational
      evidence was collected. This does not waive the initial handoff.
      A paused source previously passed the initial check, opened a
      listing and materialized a preview in three separate SQLite cases.
      Hold before either operation and preserve the preview and attempt
      count until the source is available again.
- [x] EXPRESS-04.14j (isolated) — use the same prior-copy evidence
      check at first-file preflight, materialization and prepared-file
      restart. Four regressions reproduced false eligibility, admission
      after a multipart timestamp or destination receipt appeared, and
      a false clean restart. Keep the evidence for review; inventory
      checksums and planning estimates alone do not indicate a copy.
      No production observation or approval is implied.
- [x] EXPRESS-04.14k (isolated) — require an observer-only build
      before reading either kind of bound report and before emitting
      its observation tag. Five first-file cases previously began polling
      with an approval or scope configured. A sixth still emitted bound
      evidence after the approval changed. Generic sizing remains
      diagnostic only; no real capacity, scope or approval was observed.
- [x] EXPRESS-04.14l (isolated) — add an optional [exact-key inventory
      lookup](express-pilot-readiness.md#optional-exact-key-inventory-lookup)
      for the operator-proposed route and key. A single eligible local
      revision supplies size and a comparison fingerprint, not a candidate
      report. Require independent handoff metadata for bound observations.
      Local tests cover ambiguous, missing, stale and occupied records,
      a same-size replacement, redaction and read-only PostgreSQL access.
      No VM inventory was inspected or live scope inferred.
- [x] EXPRESS-04.14m (isolated) — distinguish the single-use first-file
  preview from repeatable incremental discovery. Reuse the page query
  to match the approval without exposing its fingerprint. Show both
  choices and their consequences, hide replay actions, and keep an
  unrelated approval read-only. Local PostgreSQL and Chromium tests
  cover historical exclusion without a wave, approval changes, and
  EN-US/PT-BR switching. No live listing or transfer authorization.
- [x] EXPRESS-04.14n (isolated) — check the first file against other
      known S3 keys mapped to the same destination in the same source.
      Check again before listing, when reserving the file, on frozen
      scope review and at the SDK boundary. Keep the pending upload
      intact. Verify redaction and EN-US/PT-BR warnings.
- [x] EXPRESS-04.14aa (isolated) — verify local eligibility and control
      continuity at the edges of the proposed first-file observation.
- [x] EXPRESS-04.14ab (isolated) — a new scope cannot replace the
      previous dispatch while its worker or upload is unresolved.
- [x] EXPRESS-04.14ac (isolated) — include the previous dispatch hold
      in first-file, bundle and scenario evidence after revocation.
- [x] EXPRESS-04.14ad (isolated) — require a complete local multipart
      receipt for completion and replacement. Report invalid receipts
      separately from confirmed deliveries.
- [ ] EXPRESS-04.14a — obtain the exact first-file observation and route,
      review source availability, and record separate authorization before
      any real preparation. The UI-ASYNC, capacity, rollback and transfer
      gates remain open.

- [x] EXPRESS-04.13 (isolated) — a frozen transfer approval cannot
      register a new incremental configuration, choose a preview, start or
      resume a listing, or admit an unrelated incremental run. Inspect
      the run against the exact batch before scheduling it. The Queue
      dispatcher still verifies the same fingerprint before transfer.
      SQLite reproduced a new request, a pending page taking the ordinary
      discovery slot, and scheduling after a version change. Targeted tests
      on SQLite and PostgreSQL cover these paths and a claim stopped before
      AWS client creation. The real configuration modal switched from
      “Somente consulta” to “View only” in Chromium. No pilot activation.

- [x] EXPRESS-04.1: cadastro idempotente via POST /api/sources/{source_id}/waves/incremental.
      Apenas operador/admin, opt-in explícito, STANDARD e prefixo não raiz.
      Congela projeto, conexão, região e rota; recusa sobreposição. Não dispara
      discovery nem cria waves. O endpoint dinâmico recusa os campos exclusivos
      do incremental para não ampliar o escopo por engano. Testes em
      tests/test_incremental_pipeline.py. Cadastro bloqueado fora do piloto.

- [x] EXPRESS-04.5 (local, schema 156): formulário de pipeline contínuo com
      opção incremental desmarcada, somente no piloto. Configure uma URI S3
      terminada em / e confira o destino; o modo substitui os filtros comuns.
      Salvar não inicia discovery. Use Executar discovery incremental na linha
      da configuração e Atualizar lista para acompanhar o lote. A prévia
      inicial só aparece quando há STANDARD com LastModified até o cadastro.
      Somente novos exclui o histórico; Incluir histórico listado limita a
      exceção às chaves, datas, ETags e tamanhos da primeira listagem. A escolha
      vale para a configuração, sem nova aprovação por lote. A prévia não
      reserva objetos. O resumo da última listagem é persistido pelo worker,
      lido em uma consulta por página, sem varrer o inventário. Discovery de
      prefixo não comprova inventário completo no relatório ou encerramento.
      Testes: test_incremental_pipeline_browser.py, test_incremental_pipeline.py,
      test_import_pipeline_full_console_browser.py e test_production_migrations.py.
- [x] EXPRESS-04.2 (local, schema 155): discovery limitado ao prefixo, com
      identificador idempotente por solicitação e checkpoint atômico por página
      no executor de discovery. Cada novo lote começa sem cursor. Não altera
      o inventário nem dispara restore. LISTED significa apenas listagem completa,
      não entrega. Testes com S3 simulado: paginação, cancelamento, perda de posse,
      troca de destino, classe excluída, página inválida e lote vazio. Migração
      repetida com preservação do histórico em test_production_migrations.py.
- [x] EXPRESS-04.3 (local): após LISTED, conferir em blocos de 500 chaves a
      revisão, rota, evidência OCI e reservas. Uma chave alterada ou ambígua
      requer revisão; não substituir registros históricos. Ignorar marcadores
      de pasta, destacar classes incompatíveis e preservar reservas existentes.
      Estados ADMITTED e NO_NEW_FILES não comprovam entrega. REVIEW significa
      que há exceções, mesmo que outros itens tenham sido admitidos.
- [x] EXPRESS-04.3a (isolated): after INCLUDE_LISTED, a historical key with
      a different ETag, size or modification time from the approved preview
      requires REVIEW_REVISION. Previously the mismatch was silently excluded
      and the batch could report NO_NEW_FILES. Compare identities in the same
      bounded join (up to 500 keys), without another query per file. NEW_ONLY,
      unlisted historical files and former folder markers remain excluded.
      The SQLite/PostgreSQL regression in test_incremental_pipeline.py checks
      both choices across three reconciliation blocks, preserves the original
      inventory and reservations, and verifies that no restore is requested.
- [x] EXPRESS-04.4a (local): cada bloco com itens elegíveis vincula uma execução
      de importação ao lote e à configuração original, respeitando o horizonte
      compartilhado. Inventário, reservas e criação inicial das waves do bloco
      são atômicos. Não permitir fallback de PREPARE_STANDARD para Batch.
      Testes: test_incremental_pipeline.py (repetição, novo lote antes do
      término, chave anterior, revisão alterada, falha e retomada por nova
      listagem). Duplo clique simultâneo com duas sessões PostgreSQL: um job
      e um lote. SQLite e PostgreSQL: PREPARE_STANDARD até READY na fila P0
      sem restore ou acesso externo. Validação OCI real depende do piloto.
- [x] EXPRESS-04.4b.1 (range validation, isolated) — a simulated S3 GET
      returned bytes 4–7 for a request for 0–3 and the worker previously
      advanced to the next part. Check the requested interval, total,
      length, ETag, modification time, version and STANDARD class before
      uploading each incremental or Express part. Refuse a version
      mismatch at the initial read when discovery pinned a version.
      SQLite and PostgreSQL cover malformed or mismatched responses.
      With parallel part reads and PostgreSQL, only the valid sibling part
      reached the simulated destination; its receipt survived without
      a commit. No provider calls added or pilot activation.
- [x] EXPRESS-04.4b (local) — validar ETag, tamanho, classe e LastModified da
      revisão incremental antes da entrega direta ou retomada multipart.
      Em SQLite e PostgreSQL, discovery → seleção → reserva → PUT simulado →
      nova sessão após gravação da evidência → reconciliação → nova listagem
      reconheceu DELIVERED sem segunda cópia. Multipart preservou três partes
      diante de revisão alterada e reutilizou-as ao retomar a original.
      Testes test_incremental_pipeline e test_raiju_parallel; serviços externos
      simulados, sem equivalência a validação real do destino ou do piloto.
- [x] EXPRESS-04.4c (local) — test_incremental_process_recovery.py: em cada
      uma de quatro etapas, dois processos com conexões PostgreSQL independentes
      disputaram o mesmo job. Após saída do primeiro dono da segunda página,
      o processo com a identidade anterior retomou o cursor. Duas páginas,
      duas reservas distintas, uma execução e uma wave, sem tentativa de restore.
      test_incremental_pipeline.py também cobre os dois executores Kō, dedicado
      e legado, e impede que um processo antigo libere o claim de um substituto
      durante a manutenção ou sob pressão de recursos, inclusive após refresh ORM.
- [x] EXPRESS-04.6 (local, schema 158) — a execução de cada bloco tem índice
      por configuração mãe, preenchido também para os blocos anteriores.
      A consulta paginada lê os estados persistidos das execuções na mesma
      consulta dos resumos; não lê objetos nem chaves da listagem. Uma busca
      vazia não esconde trabalho anterior. O modal separa o resultado da
      listagem do estado do pipeline, permite nova busca durante a cópia e
      retorna a WAITING_FOR_FILES após a última execução concluída, desde que
      a listagem não esteja pendente ou em revisão. Testes locais em SQLite e
      PostgreSQL: dois lotes, bloqueio, migração repetida e entrega simulada
      com retomada do recibo; Chromium: busca vazia com execução anterior.
- [x] EXPRESS-04.7 (local) — no modal, configurações incrementais precedem
      o histórico, por ID decrescente em cada grupo. O cursor carrega grupo e
      ID; a API sem incremental_first mantém ordenação e cursor anteriores.
      O backend consulta os bloqueios dos blocos incrementais em conjunto,
      reutilizando os predicados do agendador. SQLite e PostgreSQL: 3 pais
      e 52 lotes, sem omissões ou repetições; página de 50 blocos ativos com
      menos de 10 comandos SQL e sem leitura de objetos ou itens do discovery.
      Chromium: dois cliques em Mais configurações mantêm uma ação de discovery
      para o único pai do teste, sem solicitações extras de totais.
- [x] EXPRESS-04.6 (local) — LISTING mantém o token S3; em LISTED, a
      reconciliação usa a última chave efetivamente processada, gravada na
      transação do bloco. O próximo bloco usa a chave primária (job_id,
      object_key). Ao terminar, uma consulta confere pendências, exceções e
      admissões. Cursor inconsistente impede conclusão; falha não avança
      o checkpoint. PostgreSQL 16, tabela temporária sintética, última página
      de 500 em 8.000: EXPLAIN ANALYZE passou de 187 para 18 blocos locais
      acessados (1,936 para 0,462 ms em uma execução, sem medir materialização).
      tests/test_incremental_pipeline.py e tests/test_incremental_process_recovery.py:
      59 passaram, duas variantes SQLite não aplicáveis; concorrência e
      reinício executados no PostgreSQL. Sem alteração do schema.
- [x] EXPRESS-04.9 (local) — auditoria com falha após recibo OCI prevalece
      na próxima listagem. Antes, o arquivo aparecia como DELIVERED apesar
      da divergência. O discovery registra REVIEW_FAILURE, preserva a wave
      e o recibo, mantém o segundo arquivo reservado e admite só o novo.
      Após nova verificação bem-sucedida, reconhece a entrega sem duplicar
      a reserva. Dez casos focados em SQLite e PostgreSQL 16 passaram,
      incluindo retomada após recibo e lotes simultâneos. Sem chamada cloud.
- [x] EXPRESS-04.10 (local) — aceita sobreposições idênticas dentro de uma
      página ou entre páginas do mesmo discovery, contando uma vez por chave.
      Divergência de ETag, tamanho, classe ou data rejeita a página inteira;
      o cursor, as observações anteriores e os contadores permanecem
      preservados. Até duas leituras pelo índice do staging por página de
      1.000 chaves, sem nova chamada S3. Dezesseis casos em SQLite e PostgreSQL
      16 passaram, incluindo rejeição atômica e reversão durante a listagem.
- [x] EXPRESS-04.11 (local) — conflito de identidade no LIST fica
      distinguível de uma falha genérica. Na configuração e no histórico,
      PT-BR/EN-US explicam o checkpoint preservado e orientam verificar o
      prefixo antes de uma nova listagem. O resumo usa o job existente,
      sem expor a chave, detalhes do provedor ou exigir outra consulta.
      Cinco testes focados em SQLite e Chromium passaram.
- [x] EXPRESS-04.12 (local) — mudança do destino antes da próxima página,
      durante o LIST em trânsito ou antes da reconciliação preserva o
      checkpoint anterior, marca o lote como falho e não cria wave, item
      de transferência ou tentativa de restore. SQLite e PostgreSQL 16,
      com S3 simulado e mudança persistida em outra sessão.
- [x] Criar waves automaticamente com vínculo ao lote, histórico e evidências OCI
      simuladas em ambiente local.
      Garantir idempotência em duplo clique, nova execução, concorrência, falha
      parcial e reinício. Testar chegada de lote antes do término do anterior.
- [ ] Confirmar essa jornada no piloto autorizado, com evidência OCI real.
      Não usar recibos simulados como aceite do destino.

### 5. feature/express-queue-visibility

- [x] EXPRESS-05.1 — ponto privado express/queue no ciclo de observabilidade,
      sem leitura por objeto. Soma blocos de uma mesma importação por discovery,
      configuração e fila P0. Progresso OCI usa o total aceito, incluindo
      arquivos fora do horizonte. Reservas e cópias em andamento são distintas.
      Exibição só na Queue global promovida com piloto habilitado; snapshot
      com 30 s ou saúde degradada não informa folga atual. Cobertura parcial
      ou excesso de 256 blocos / 512 waves não publica totais truncados.
      Testes: test_express_queue.py e test_restore_statistics_browser.py.
      PostgreSQL 16 isolado: comparação e promoção locais da Queue, 8 leitores,
      40 chamadas em transações somente leitura, P95 299,21 ms, 19 comandos
      por chamada (incluindo SET); não é medição HTTP nem aceite em produção.
- [x] EXPRESS-05.2 — histórico v157 de bloqueios do candidato P0 e reservas
      efetivas. Repetições do mesmo bloqueio por arquivo agrupadas por 30 s.
      Sondagens de prioridade não gravam. Sem tarefa escolhida, desfazer a
      seleção antes de registrar a espera; com reserva, confirmar o registro
      junto do lease. Última decisão por lote com horário e identificadores,
      sem chaves ou credenciais. Testes de rollback, retomada, migração,
      projeção e Chromium. PostgreSQL local: 169,84 ms P95 em 40 leituras
      com 8 leitores; 19 comandos por chamada, sem busca por arquivo.
      Não representa o tempo HTTP nem inclui o custo de consolidação.
- [x] EXPRESS-05.3 (local, schema 159) — índice de execução por discovery e
      prioridade. Queue apresenta lotes P0 em aberto, incluindo os blocos já
      concluídos do mesmo lote. O histórico encerrado permanece no modal da
      origem e não ocupa os limites do resumo (256 blocos / 512 waves).
      PostgreSQL 16 isolado, test_projection_cost_with_closed_history_and_active_batches:
      800 execuções encerradas + 16 lotes ativos de 500 arquivos de 50 GB,
      400 TB nominais em células sintéticas. 20 preparações + serialização e
      gravação do ponto Express: P95 51,82 ms sem commit, 9 comandos por ciclo
      incluindo a leitura de controle, sem varrer objetos. Não mede o ciclo
      completo do consolidador. Ensaio separado com 8 leitores e 40 consultas
      de Queue em base pequena: P95 219,04 ms sem HTTP, 19 comandos por chamada.
      Migração, projeção, navegador e criação de lotes: 14 casos aprovados.
- [x] EXPRESS-05.4 (local) — na Queue global promovida com piloto habilitado,
      AT_RISK mostra um aviso fora dos detalhes Express, mesmo sem lote aberto
      ou quando o número de lotes excede o limite do resumo. Sem consulta extra.
      A leitura descarta a folga e o alerta no vencimento da medição original,
      não apenas 30 s após a publicação. Testes SQLite e Chromium cobrem o
      vencimento antecipado, ausência de lote, limite e detalhes recolhidos.
      O modo de observação privado continua sem alterar a interface pública.
- [x] EXPRESS-05.6 (local) — o leitor global devolve a validade restante
      calculada pelo servidor. Na Queue já aberta, a folga e o aviso vermelho
      deixam de aparecer no vencimento mesmo sem outra resposta HTTP. O
      navegador só aplica o prazo recebido; não calcula folga nem autoriza
      despacho. Mantém o resumo já recebido como desatualizado, preserva a
      expansão e o foco no resumo. Três testes em SQLite e Chromium cobrem
      validade, alerta sem lote aberto e expiração na mesma tela.
- [x] EXPRESS-05.7 (local) — o alerta de risco mostra o prazo com menor
      folga, o volume acumulado até esse prazo e a vazão conservadora.
      O consolidador extrai esses três campos do orçamento já calculado;
      a Queue não faz nova consulta nem recalcula a folga. Sem janela válida,
      mantém o aviso sem os detalhes. O prazo mostrado é a janela do modelo:
      pode incluir restores pendentes e não equivale a uma expiração AWS
      confirmada. Cinco casos em SQLite e Chromium cobrem a seleção entre
      dois prazos, os dois idiomas e a remoção dos detalhes após expiração.
- [x] EXPRESS-05.8 (local) — na Queue, o resumo de lotes mostra a vazão
      conservadora, protegida e sem reserva do mesmo orçamento persistido,
      com ajuda em PT-BR/EN-US. Zero é mostrado quando medido; não se
      mostra vazão sem reserva com orçamento em recuperação, incompleto
      ou vencido. O resumo não promete um Raiju livre nem autoriza um
      arquivo. Quatro testes focados em SQLite e Chromium passaram.
- [x] EXPRESS-05.9 (local) — a Queue reaproveita o menor prazo já
      observado para o mesmo ponto (geração, versão e data). Renderizar
      uma cópia de uma resposta antiga não reativa um alerta vencido; ao
      voltar à aba, revalida o prazo sem pedir nova leitura. Uma publicação
      nova usa seu próprio prazo. Três casos em SQLite e Chromium passaram.
- [x] EXPRESS-05.10 (local) — na Queue global promovida, a folga e as
      vazões de um orçamento saudável ou em confirmação só aparecem se a
      base ainda coincidir com as três medições atuais. Uma correção ou nova
      medição não esconde os lotes já publicados: mostra espera pela próxima
      consolidação. Validação faz uma leitura indexada e limitada por painel,
      sem ler arquivos, e a base interna não sai no JSON. Quatro casos
      focados passaram; P95 operacional continua pendente.
- [x] EXPRESS-05.11 (local) — com a revalidação ativa, oito leitores
      concorrentes fizeram 40 leituras diretas e 40 requisições HTTP
      autenticadas no PostgreSQL 16 isolado. P95 de 183,47 ms direto
      (18 comandos por leitura) e 337,04 ms em ASGI (19 comandos).
      Cada leitura executou uma consulta de medições, sem acesso ao
      inventário, e não expôs a base interna. Passaram duas variantes
      do teste (SQLite e PostgreSQL). Não é o P95 da VM sob transferência.
- [x] EXPRESS-05.12 (local) — mesmo sem lote aberto, a Queue promovida
      informa que a vazão aguarda medição ou consolidação. O resumo distingue
      escopo incompleto, limite de lotes, preparação e falha de leitura em
      PT-BR/EN-US. Motivos novos não aparecem como códigos internos.
      Três testes de Chromium e catálogo passaram; não há leitura adicional.
- [x] EXPRESS-05.5 (local) — o histórico preserva o motivo da espera quando
      a publicação é recente e as medições faltam, venceram ou não mostram
      vazão positiva. Nove casos em SQLite, PostgreSQL e Chromium, incluindo
      bloqueio sem consumir tentativas e retomada após injetar orçamento válido.
      Se só houver P0 e a fila estiver fria, não há tráfego para gerar uma
      nova medição: o lote pode permanecer retido indefinidamente. Não confundir
      retomada após medição com partida autônoma. Antes do piloto, decidir se
      deve existir sondagem limitada sem trabalho normal. Esta entrega não
      autoriza exceções de despacho nem gera tráfego de teste na nuvem.
- [x] EXPRESS-05.13 (local) — o resumo Express distingue arquivos em cópia
      de arquivos reservados e informa volume com falha em PT-BR/EN-US.
      As colunas usam o ponto persistido existente, não contam processos
      ou conexões multipart e não devem ser somadas. Sem dado, mostra
      traço, não zero. Sem consultas ou agregações novas.
- [x] EXPRESS-05.14 (local) — o resumo mostra o horário persistido de
      publicação, inclusive quando a estimativa de folga vence. A leitura
      formata somente o horário retornado no ponto existente, sem nova consulta.
- [x] EXPRESS-05.15 (local) — se a base muda enquanto a última estimativa
      indica risco, a Queue preserva o alerta até o vencimento, identifica
      a janela como a última publicada e não mostra folga nem taxas como
      atuais. Reusa a checagem indexada e limitada da base do orçamento;
      não altera a admissão de arquivos ou restores.
- [x] EXPRESS-05.16 (local) — a validação de janelas também roda na
      publicação do resumo Express da Queue. Se o orçamento for
      inconsistente, mantém os lotes e omite a folga e a vazão sem
      fazer consultas adicionais na UI.
      PostgreSQL 16 isolado: 20 publicações alternando orçamento
      válido e inválido, com 800 blocos encerrados e 16 ativos
      (400 TB sintéticos). Mesmos totais, nove comandos por
      publicação e P95 de 55,53 ms sem commit; sem leitura de
      objetos nem de itens de discovery. Não é latência HTTP da VM.
- [x] EXPRESS-05.17 (local) — a Queue distingue a última reserva do lote
      e a espera anterior registrada para outro arquivo. O consolidador
      consulta até 16 decisões recentes por wave pelo índice existente;
      o navegador não consulta histórico nem trata uma espera anterior
      como estado atual. Exibição em inglês e português.
      Ensaio PostgreSQL 16: 800 execuções encerradas, 16 lotes ativos e
      8.016 decisões. A espera na 16ª posição foi preservada e a 17ª
      ficou fora do recorte, inclusive com empates de horário.
      Em 20 preparações e gravações sem commit, P95 de 75,74 ms e
      10 comandos por ciclo, sem consultar objetos ou chaves do discovery.
- [x] EXPRESS-05.18 (local) — ao baixar o limite de banda, a Queue
      deixa de mostrar a folga e a vazão calculadas com um teto maior.
      O motivo fica visível enquanto o novo ponto é consolidado;
      o resumo dos lotes e o último alerta de risco são preservados.
      O teto é lido na mesma consulta do snapshot global, sem consulta
      extra ou cálculo de capacidade no navegador.
- [x] UI-ASYNC primeiro: publicar resumos persistidos por lote, pipeline e fila.
      Mostrar arquivos, bytes, progresso, falhas, folga e motivo
      da espera ou redução de capacidade. Usar componentes e popups do Raijin.
      A Queue distingue arquivos em cópia de arquivos reservados;
      reservas não representam uma contagem de Raijus por lote.
- [x] EXPRESS-05.19 (local) — a Queue exibe Raijus ativos no resumo
      de lote, pipeline e fila, separados dos arquivos em cópia e reservados.
      O Kei usa o contador persistido da wave na consulta de membros.
      Se a contagem exceder as reservas observadas, ou o snapshot estiver
      vencido, a interface não presume zero nem mostra a contagem como atual.
      A regressão também cobre republicação após alterar somente a
      alocação da wave: zero confirmado, valor indisponível quando as
      reservas divergem e retorno ao valor consistente. Não requer nova
      amostra de vazão nem altera os totais dos arquivos.
- [x] EXPRESS-05.20 (isolated) — reproduced a positive Queue estimate
      after the budget switched to AT_RISK with unchanged measurements.
      Match both private snapshot identities in the existing read. Failure
      of either write suppresses positive capacity, keeps batch history
      and preserves the last warning only through its original expiry.
      SQLite and PostgreSQL covered recovery; Chromium covered both
      locales. Eight operators, five rounds per case against isolated
      PostgreSQL: HTTP ASGI P95 390.01 ms when paired (19 SQL statements
      per read), 489.70 ms after a failed Queue write (18 statements;
      earlier run 315.53 ms). No inventory or per-file reads. No production
      latency claim. This reader does not grant dispatch permission.
- [ ] Confirmar a precisão do contador de Raijus com tráfego real no piloto.
- [x] EXPRESS-05.HTTP (local) — tests/test_express_queue.py: quatro casos
      aprovados. Oito operadores autenticados fizeram cinco rodadas simultâneas
      de GET /api/transfer-queue?operational=true&managed_read=true via ASGI
      e PostgreSQL 16, com Express habilitado somente no teste. Todas as 40
      respostas usaram a publicação AVAILABLE. Antes: 20 comandos/leitura,
      P95 497,14 ms. Depois: 18 comandos/leitura, P95 462,62 ms. A barreira
      global consulta pendências por tenant sem enumerar as origens. Leituras
      diretas: 17 comandos incluindo SET, P95 161,95 ms. Base pequena, sem
      rede, proxy ou navegador; não comprova P95 em produção. Em ensaio
      separado de preparação com 800 lotes encerrados e 16 ativos: 57,95 ms
      no P95, nove comandos. Não confundir com latência HTTP sob carga real.
- [x] EXPRESS-05.HTTP (local, multipart) — eight authenticated readers,
      five rounds during a single simulated Raiju copy on PostgreSQL.
      Four concurrent parts counted as one file, one active slot and one
      free slot. All 40 reads used the published global Queue without
      scanning operational sources, objects or queue items. HTTP ASGI P95
      431.22 ms, 19 SQL commands/read. The same reservation survived the
      reads. An urgent restore ran first after checkpointing, then only
      the last byte was uploaded and the file committed once. Frozen lane
      clock and simulated providers; not production or UI-ASYNC acceptance.
- [ ] Testar com múltiplos usuários, sem consultas por item nem cálculos de
      negócio na UI. Registrar decisões e medir custo para o PostgreSQL.

## Aceite e implantação

- [x] EXPRESS-06.6 (local) — a passagem 158→159 e sua reaplicação
      preservam o cursor e as contagens de discovery, a fila estacionada,
      o checkpoint multipart e o histórico de decisões. O backfill cria
      apenas o vínculo do bloco já existente ao lote; não ativa piloto
      nem cria novas políticas de wave. Ver `test_express_membership_upgrade_preserves_partial_discovery_and_parked_copy`.

- [x] EXPRESS-06.4 (local) — manifesto da branch completa corrigido de
      157 para 159, tanto no contrato quanto na revisão exigida. A entrega
      isolada do observador continua em 153. No teste de migração, a base
      simulada em 153 não tinha tabelas Express posteriores. Atualização
      e reaplicação preservaram os recibos anteriores, o objeto em cópia e
      sua parte multipart, sem criar decisões ou lotes. Cinco testes de
      contrato, migração e vínculos passaram em SQLite e PostgreSQL 16.
      Isto não substitui manutenção nem autoriza instalação ou downgrade.

- [x] EXPRESS-06.3 (local) — tests/test_express_mixed_load.py, seis casos
      em SQLite e PostgreSQL. Dois arquivos por origem (64 KiB e 50 GB),
      uma vaga, vencimento em 10 h. Seleção global, reserva e reconciliação
      reais; publicação injetada com observe/stabilize, relógio e recibos
      simulados, sem custo de I/O, latência por arquivo ou espera de conciliação.
      A 900 Mbps, STANDARD terminou em 888,89 s sem P0 e 444,45 s com P0;
      DEEP_ARCHIVE restaurado terminou em 444,45 s e 888,89 s, respectivamente.
      A antecipação não aumentou a vazão total. Folga mínima 31.906 s e
      30.972 s. A 10 Mbps nos primeiros 60 s, a projeção chegou a −12.045 s;
      ambos os restaurados saíram primeiro. P0 aguardou a cópia em curso,
      iniciou em 503,78 s e terminou em 948,22 s. Nenhuma vaga ociosa,
      repetição, expiração ou novo restore nos cenários. O teste emite também
      espera máxima e Mbps por classe até a última entrega. Não extrapolar
      para produção: faltam medições reais e P95 simultâneo sob transferência.

- [x] EXPRESS-06.7 (local) — com só 100 s de folga inicial no
      enlace simulado, o P0 de 64 KiB saiu primeiro; o P0 de 50 GB
      aguardou as duas cópias Deep Archive. A folga mínima ficou
      positiva (~30 s); quatro entregas, uma tentativa por arquivo,
      ocupação integral e nenhum novo restore. A medição não
      representa throughput de AWS/OCI ou latência da UI na VM.
- Regressão em `b277bde3`: 69 casos passaram em SQLite e PostgreSQL
  isolado; 27 variantes SQLite foram puladas por exigirem PostgreSQL.
  Incluiu carga mista, reinício do Sei e Raiju, queda durante criação ou
  envio de parte multipart e reversão. Confirma os invariantes nesses
  ensaios locais, não cadência, vazão ou recuperação remota em produção.
- [ ] Comparar sem Express, com lote piloto e sob pressão: vazão por classe,
      tempo até primeiro despacho, espera, folga mínima, expirados, novos restores,
      retries, ocupação e P95 dos painéis. Incluir arquivos pequenos e grandes.
- [ ] Exigir ausência de duplicações, perda de checkpoints, restores Express
      e expirações atribuíveis à política nos cenários de teste. Confirmar
      retomada automática e histórico íntegro antes da expansão.
- [x] EXPRESS-06.1 (local) — com o piloto desligado, o Kō ignora jobs
      incrementais antes do limite de seleção. Se a desativação coincidir
      com uma página em trânsito, o dono devolve o job sem avançar o cursor,
      inclusive em timeout. O planejador não admite novos blocos de um lote
      incremental. Cobertura: test_rollback_during_list_preserves_cursor_and_blocks_new_batches.
- [x] EXPRESS-06.2 (local) — test_express_priority.py reproduziu em SQLite
      e PostgreSQL o bloqueio da tarefa comum atrás de 64 tarefas P0 prontas.
      A seleção agora ignora âncoras P0 retidas antes do limite, sem perder
      a tarefa da origem se houver trabalho comum nela. O checkpoint multipart
      permanece retido. test_incremental_pipeline.py desliga o piloto após o
      claim, conclui uma cópia direta simulada e recupera o recibo OCI uma só
      vez após reinício. 12 casos focados passaram nos dois bancos, somados.
- [x] EXPRESS-06.2a (isolated) — apply scoped queue eligibility before
      the 64-task limit, dispatcher creation and bounded ready counts.
      Out-of-batch P0 work and files at the direct-copy threshold previously
      hid the next ordinary task. Keep anchors that can serve ordinary work
      on their source and leave running task recovery untouched. The strict
      scope, budget and lease checks still run separately. Twenty targeted
      cases passed on SQLite and PostgreSQL, including an approved batch
      creating its own task and claiming only one multipart object.
- [x] EXPRESS-06.2b (isolated) — preserve the P0 fence when a wave
      priority is missing or downgraded but the batch still records P0.
      Both faults reproduced ordinary selection with the switch off.
      Tested with the one-file preparation, scheduler and STANDARD path on
      SQLite and PostgreSQL. The ordinary file on the same source remains
      eligible, the P0 lease still counts against capacity, and an ungated
      multipart attempt stops before S3 HEAD. The PostgreSQL handoff probes
      with 10,000 ordinary entries also passed. This is a local fault
      injection, not evidence of damaged production data.
- [x] EXPRESS-06.2c (isolated) — stop queued STANDARD preparation on
      rollback or a different approved batch. Recheck membership and
      fingerprint at Sei checkpoints and before queue insertion. A recovered
      lease may only park while disabled; the legacy worker cannot claim
      protected preparation or transfer tasks. No fallback to a paid restore
      if the configuration link and wave policy disappear but the P0 run
      remains. Four failures reproduced locally before the change. See
      test_express_first_batch.py for replay, held attempts and ordinary
      restore polling. This is not a live rollback rehearsal.
- [x] EXPRESS-06.5 (local) — reinício de um Raiju com piloto desligado após
      interrupção multipart. Mesmo com orçamento saudável, nenhuma chamada
      aos clientes simulados S3/OCI. As partes, configurações, política,
      decisões, itens e vínculos do lote permaneceram idênticos. Reativação
      apenas no teste: sob pressão não houve retomada; com folga o envio
      terminou uma vez. Não substitui o ensaio de manutenção do serviço inteiro.
- [x] EXPRESS-06.8 (local) — ensaio da reversão com o despachante integrado:
      resultado de commit incerto deixa o item estacionado. As barreiras
      reais de manutenção bloqueiam claims antes da troca simulada para
      uma revisão com P0 desligado. A reserva, a intenção de commit, as
      partes e o histórico permanecem inalterados. Depois de liberar a
      manutenção, a fila normal conclui uma cópia simulada sem a reserva
      Express e o discovery incremental preserva seu checkpoint sem
      receber novo claim. Não executa o atualizador nem usa AWS/OCI.
      A regressão em SQLite e PostgreSQL confirma ainda que os seis
      executores registram repouso pela barreira de admissão após a
      transição simulada para a revisão de destino. Um acompanhamento de
      restore já agendado mantém estado, horário e tentativas durante a
      reversão e após a fila comum voltar a copiar.
- [ ] Reversão: impedir novas admissões Express e o disparo incremental automático,
      preservar configurações e concluir cópias iniciadas; retornar à política
      normal sem excluir backlog, evidência ou histórico. Documentar para operação.
- [x] EXPRESS-06.9 (isolado) — capturas de reversão com PostgreSQL reconhecem
      a troca de um ID de requisição mantendo a contagem, distinguem uma
      intenção de commit armada e detectam mudanças na reserva global
      pertencente a outro lote. Nenhuma dessas capturas aprova a retomada.
- [x] EXPRESS-06.10 (isolado) — formato 4 compara a identidade necessária
      para retomar o multipart: marcador, tamanho de parte, progresso e
      identidade/rota do objeto. Alterar esses campos invalida a comparação
      mesmo com as mesmas partes, contagens e upload ID. Os valores não
      saem na captura; recapturar ambos os lados com o mesmo formato.
- [x] EXPRESS-06.11 (isolado) — formato 5 compara os registros de discovery
      ainda em staging, antes de entrarem na fila. A impressão digital muda
      se a identidade, o tamanho, a classe ou o estado de um registro mudar
      sem alterar os contadores agregados. A leitura aceita até 10.000
      registros do lote; acima disso a captura é marcada como truncada.
- [x] EXPRESS-06.12 (isolado) — formato 6 verifica a prioridade do run,
      o escopo congelado da wave, o vínculo da fila com o objeto, a rota
      de destino e os prazos de elegibilidade e retry. Em PostgreSQL local,
      mudar só o prefixo, adiar o retry ou trocar a versão associada a
      uma criação não confirmada mudou a impressão digital sem alterar os
      totais. Não comprova a reversão operacional nem autoriza retomada.
- [x] EXPRESS-06.17 (isolated) — rollback capture format 7 covers import
      membership before queue insertion and the Sei preparation checkpoint.
      With the old query an object version change passed as preserved on
      PostgreSQL. The new comparison detects that change, link resequencing,
      endpoint drift, a changed attempt count and receipt replacement or
      loss. It rejects an unexpected Batch task, oversized receipts and
      excess tasks. See test_rollback_tracks_prequeue_membership_and_sei_checkpoint.
      Both PostgreSQL process rehearsals passed again with format 7:
      ordinary traffic resumed with P0 disabled after a clean stop and
      a simulated lost part response. The unresolved reservation still
      blocked replay after approval was restored in the test. No host
      update or provider operation was performed.
- [x] EXPRESS-06.18 (isolated) — rollback capture format 8 rejects restore
      polling tasks, object restore links, request and expiry timestamps,
      and queue-only restore deadlines. On local PostgreSQL the old capture
      missed both a poll before queue insertion and a queue-only deadline.
      Verified rejection with the same bounded member, task and lane reads;
      unrelated waves with restore attempts do not invalidate the batch.
      Both PostgreSQL worker restart rehearsals passed with format 8,
      including the lost-part case with replay still fenced. This checks
      local evidence only and cannot authorize resumption.
- [x] EXPRESS-06.19 (isolated) — rollback format 9 binds the queue snapshot
      to its dispatch batch and lease context. Local PostgreSQL reproduced a
      missed dispatch change under format 8. Regression tests mutate the
      batch, owner, token and expired lease separately with zero active
      leases and an unchanged commit intent. Only the digest is exported.
      Recapture both sides; this comparison cannot clear a reservation.
- [x] EXPRESS-06.20 (isolated) — added a lost commit response to the
      two-batch PostgreSQL rollback rehearsal. After simulated maintenance
      and worker restarts, the ordinary copy completes, staged discovery
      keeps its cursor and the parked copy retains all five parts, the
      original dispatch identity, commit intent and reservation. Restoring
      approval alone causes no provider call. Both format-9 capture pairs
      distinguish this from an unconfirmed part without exposing the
      reservation token. Mock providers do not establish a live OCI result.
- [x] EXPRESS-06.21 (isolated) — rollback capture format 10 compares
      discovery request identity, job scope, exclusions and the current
      configuration summary, including the historical preview and choice.
      Local PostgreSQL reproduced an undetected request replacement on
      format 9 with the same cursor and staged keys. The regression now
      detects request, preview, choice and checkpoint prefix changes
      without exporting those values. A reconciliation key does not
      satisfy listing coverage. All three PostgreSQL two-batch restart
      scenarios passed: normal stop, lost part response and lost commit
      response. Recapture both sides; a match does not authorize resumption
      or prove operational rollback.
- [x] EXPRESS-06.13 (isolado) — o relatório rejeita a associação de
      evidências incompatíveis à mesma manutenção. Exige dois lotes
      distintos, mesma geração, mesmo schema e histórico de migrações,
      reserva global consistente e ambas as capturas iniciais anteriores
      às duas finais. Uma reserva não pode pertencer aos dois lotes.
- [x] EXPRESS-06.14 (isolated) — `test_two_batch_rollback_across_worker_restarts`
      ran the six worker admission paths in a fresh process for each
      simulated revision against PostgreSQL 16. The same maintenance
      execution preserved a listing cursor and a separate scoped upload
      parked after four 16 MiB parts. Both format-6 CSV pairs passed
      the operational comparator. After release, two Kō/Raiju turns
      copied the ordinary file once with no Express listing, restore,
      part or commit. Twelve checks passed across the rollback and Raiju
      restart tests, including three PostgreSQL-only checks skipped on
      SQLite. Storage, schema receipt and revision changes were simulated;
      this did not install an artifact or exercise a production service.
- [x] EXPRESS-06.16 (isolated) — two PostgreSQL process rehearsals now
      start at manual first-file preparation with transfer off. Keep the
      original fingerprint through scheduling, STANDARD preparation, four
      confirmed 16 MiB parts, rollback, incorrect approval, pressure and
      resumption. At both 900 Mbps and 6 Mbps only the final byte was
      uploaded on resume; one commit and no work on the idle turn.
      No restore request or real cloud I/O. These synthetic rates are
      not calibration data for the pilot.
- [x] EXPRESS-06.15 (isolated) — simulate a lost reply for part 2 of 4.
      The worker retains all four request identities and the full 64 MiB
      reservation, but records only parts 1, 3 and 4 (48 MiB). The paired
      rollback captures identify the parked batch without exposing request
      IDs. Ordinary work resumes with Express disabled. A fresh worker with
      the original approval cannot replay the part or commit the upload.
      This is evidence of local preservation, not proof of remote acceptance
      or permission to release the reservation.
- Triagem de reversão: os pares ausentes aparecem no checklist. Se os
  dois pares comprovarem preservação e coincidirem com a revisão em
  análise, o relatório distingue uma só atualização de dois ensaios
  separados, sem mostrar o ID da execução. Nenhum resultado comprova
  que a fila comum avançou depois de liberar a manutenção.

Procedimento de reversão para ensaio: bloquear novos disparos e drenar cópias
antes de trocar a versão de todos os processos em manutenção. Usar a mesma
versão de schema com o piloto desligado; não fazer downgrade, limpar leases
ou reclassificar P0. Conferir checkpoints, evidências OCI e tarefas de restore
antes de liberar a manutenção. Verificar que a fila normal avança e que o
backlog P0 permanece retido. Só retomar o lote após nova autorização, com
escopo e folga revalidados. O artefato de transferência exige também a
autorização administrativa do arquivo. Revogar cada permissão no respectivo
artefato antes da troca. Não apagar registros para desbloquear a reversão.

#### Evidências do ensaio de reversão

Preparar uma revisão aprovada que mantenha a versão de schema e deixe
`PILOT_ENABLED = False`. Usar o [procedimento de manutenção e atualização](maintenance-and-safe-update-runbook.md);
não trocar processos isoladamente com a fila aberta. Anotar o ID do **job de
discovery incremental** do lote de ensaio, não o ID da wave ou da configuração.

Após a drenagem e antes de instalar, a partir do checkout na VM:

```bash
sudo podman exec -i raijin-postgres psql -X -q --csv -U migration -d migration \
  -v ON_ERROR_STOP=1 -P pager=off -v job_id=123 \
  < scripts/inspect-express-rollback.sql > before.csv
```

Substituir `123` pelo ID do lote. Repetir a mesma leitura para `after.csv`
depois da instalação e **antes** de encerrar a manutenção. Rodar
`python3 scripts/compare-express-rollback.py before.csv after.csv`.
Código 0 indica evidências iguais, 1 indica divergência e 2 indica captura
inválida ou não quiescente. O comparador não autoriza retomada.
`baseline_coverage` mostra o que de fato existia antes da atualização.
Uma captura sem divergências de um lote ainda em discovery não comprova
preservação da fila ou de checkpoints multipart. Para cobrir ambos os
cenários, comparar um lote com cursor e outro com item estacionado e
checkpoint multipart; registrar separadamente se havia partes normalizadas
e histórico de decisões para conferir.
No ensaio do lote estacionado, adicionar `--require-checkpoint` ao
comparador. Código 3 indica capturas iguais, mas sem comprovação de
partes normalizadas no item estacionado. Use o SQL atualizado nos dois
lados; refazer as duas capturas se alguma for anterior ao formato 15.
O modo sem a opção continua comparando o
lote em discovery sem exigir partes.
No ensaio do discovery pausado, usar `--require-staged-discovery`.
O comparador exige itens preparados e cursor gravado nos dois lados:
capturas iguais de um lote vazio não comprovam retomada de uma listagem.
A triagem Express aceita os pares CSV originais para discovery e
multipart e roda o comparador com a cobertura exigida por cenário.
A preservação no banco não comprova retomada operacional nem libera P0.
`completed_transfer_stamps` indica se havia ao menos um item já
transferido com data de entrega na captura inicial. Comparar um lote
que já tenha entregas se for necessário validar essa preservação;
datas locais não confirmam a presença do objeto no OCI.
Após a atualização, cada executor precisa registrar `HELD` na revisão
de destino depois da transição para `PAUSED_AFTER_UPDATE`. Um
reconhecimento anterior nessa mesma revisão não comprova a retenção.
As capturas devem pertencer à mesma execução e geração de manutenção:
`QUIESCENT` antes da instalação e `PAUSED_AFTER_UPDATE` após uma
instalação bem-sucedida. Ainda é necessário conferir a confirmação de
repouso dos processos na VM. O comparador exige que a mesma revisão
de destino apareça nas duas capturas e que a manutenção registre sucesso
na instalação dessa revisão; só o estado `PAUSED_AFTER_UPDATE` não basta.
As duas capturas exigem os seis executores em `HELD` na geração atual
e ausência de operações locais, tarefas, discovery ou transferências em
execução. Após a instalação, os executores também devem registrar a
revisão de destino. Conferir o estado no host antes de liberar a manutenção.
O comparador também exige a revisão do schema e compara a impressão digital
dos recibos de migração. Um downgrade ou uma alteração na linhagem é
divergência, mesmo que os dados do lote permaneçam iguais.
Confirmar `active_transfer_leases = 0`
no lote e comparar wave, prioridade, estado do lote e contagens de itens,
tentativas, checkpoints e registros de entrega. No discovery, conferir
`active_discovery_lease = false`, estado, tentativas, contadores e
`cursor_fingerprint`; `has_cursor` sozinho não comprova que o checkpoint se
manteve. Se o job não for encontrado, o lease fica indisponível, não falso.
Conferir se `current_configuration_revision` corresponde à revisão do lote
e se `configuration_scope_fingerprint` permaneceu igual. A impressão
digital inclui a configuração e a rota atual da origem sem mostrar
prefixos ou destinos. Valor nulo não comprova preservação.
Comparar também `wave_membership_fingerprint` e
`queue_membership_fingerprint`: eles detectam trocas de vínculos,
estados ou datas de entrega mesmo sem mudança nas contagens.
O fingerprint da fila também cobre status, algoritmo, checksum e data
da evidência de integridade da entrega. Não exibe os checksums individuais.
Usar a mesma revisão do SQL nas duas capturas. O comparador exige formato
14 (schema 171 ou posterior). Os dois controles globais devem estar ausentes
ou revogados. Expiração não basta. A impressão digital das autorizações
deve ser igual nos dois lados e entre lotes da mesma manutenção.
Além do checksum de entrega, o formato cobre a
reserva global Express, a intenção de commit e os IDs de requisição por parte
por impressão digital, sem expor nenhum desses valores. A reserva é conferida
mesmo se pertence a outro lote, porque seu desaparecimento desbloquearia a
lane. Formatos antigos não comprovam essa preservação.
`decision_history` compara a contagem e a impressão digital do histórico
de decisões de despacho das waves do lote, sem listar os registros.
Para multipart, comparar
`multipart_parts.parts`, `multipart_parts.parts_fingerprint` e
`multipart_uploads_fingerprint`: uma peça ou upload substituído pode
manter a mesma contagem, mas muda a impressão digital. A janela de captura deve
estar em repouso: antes da drenagem, uma cópia concluída normalmente pode
alterar os totais. `job_id` nulo indica lote não encontrado;
`truncated=true` invalida a comparação. A leitura é limitada a 512 runs,
512 waves, 10.000 itens de fila do lote, 20.000 partes normalizadas e
20.000 decisões de despacho.
O resultado não inclui chaves, tokens, identificadores de upload ou
checksums individuais. As impressões digitais cobrem apenas os checkpoints
locais da fila, incluindo o formato legado; não substituem o recibo nem
a conferência de partes no OCI. Contar registros de entrega também não
comprova a entrega no destino.

Se aparecer restore, prioridade diferente de P0 numa wave do lote, ou
diferença não explicada, manter a manutenção e investigar. Após liberação
autorizada, verificar em duas observações que a fila comum avança e que
as waves P0 não ganham tentativas, leases ou novos jobs de discovery. Para
o aceite, registrar também o resultado da revisão no host e a retomada
dos processos. Este SQL não inicia nem autoriza reversão em produção.

Fora da primeira versão: discovery periódico (ex.: 60 min), eventos AWS,
novos prazos de negócio ou infraestrutura de mensageria. Reavaliar após o piloto.
