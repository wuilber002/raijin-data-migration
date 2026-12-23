# Pipeline contínuo incremental com prioridade P0 — Express

23/12/2026 · Desenvolvimento isolado iniciado por solicitação do operador.
O aceite integral da [UI-ASYNC](ui-async-delivery-tracker.md) permanece
obrigatório para o piloto. Este documento não autoriza
ativação, restore, discovery ou mudanças em produção.

## Tarefa interna EXPRESS-01 — em andamento

Base: main 15d82b3a. Acompanhar nesta tarefa até o aceite, registrando
testes por entrega. Código local, integração, piloto e aceite são etapas distintas.

| Entrega | Situação | Próxima evidência |
|---|---|---|
| 1. Folga de restores | Em desenvolvimento, só observação | Cálculo cumulativo, publicação e calibração |
| 2. Despacho P0 | Pendente | Concorrência e retomada sem comprometer vencimentos |
| 3. Novos restores | Pendente | Pressão prolongada e recuperação da capacidade |
| 4. Pipeline incremental | Pendente | Discovery isolado e lotes idempotentes |
| 5. Visibilidade | Pendente | Snapshots e testes multiusuário |
| Piloto e reversão | Aguardando pré-requisitos | Evidências operacionais e autorização |

## Condições de início do piloto

Triagem offline: `python3 scripts/compare_ui_reads.py --global-panels --minutes 10 bundle.zip`.
O relatório usa apenas os metadados e as amostras HTTP globais de cada ZIP.
Compara o P95 dos HTTP 200 persistidos ao alvo estrito de 500 ms; menos de
20 respostas desse tipo ou janela incompleta exigem nova coleta. Não usar o
P95 LEGACY como se fosse do leitor persistido. A idade da tarefa atual não
mede o intervalo completo entre mudança e publicação. A lista de lacunas
vazia não certifica o aceite. Validar separadamente equivalência, mudanças,
concorrência e recorrência dos erros do consolidador.

Referência anterior ao piloto: 20261223T060144Z-d025064d6a2d, janela curta.
Seis snapshots presentes e compatíveis, seis políticas globais UNSET e
134 respostas globais HTTP 200 LEGACY, nenhuma PERSISTED. P95 LEGACY:
operations 13.048,04 ms, transfer-queue 629,02 ms, observability 516,04 ms,
active-operations 47,88 ms, discovery-queue 41,08 ms e deep-audits 28,29 ms.
Esperas pontuais entre 1 e 10 s. O controle registrava STATEMENT_CANCELED
às 05:59:39 UTC, sem falhas consecutivas na coleta. Não extrapolar para
outras revisões ou escopos, inclusive o projeto 1.

- [ ] Confirmar a conclusão de todas as pendências da UI-ASYNC no acompanhamento.
- [ ] Registrar evidência em produção dos seis painéis: equivalência sem divergências,
      leituras persistidas efetivas, atualização das mudanças em até 30 s, P95 HTTP
      abaixo de 500 ms e ausência de timeouts recorrentes sob uso simultâneo.
      Não interpretar conteúdo inalterado como atraso de publicação.
- [ ] Revalidar o cenário, a versão instalada e o [formulário de waves](wave-configurations.md).
      Confirmar prefixo exato, destino OCI, escopo autorizado e comportamento para
      substituição de chaves. Não assumir que o prefixo de exemplo é o real.

## Cenário e decisão de produto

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

- [x] EXPRESS-01.3d (entrega isolada local, schema 153) — a medição física
      atualiza o orçamento mesmo sem mudança em objetos. A referência inclui
      identificador, horário e taxa das amostras. Validação: 30 testes do
      observador, diagnóstico, comparação e migração e 2 de manifesto e
      reconstrução passaram. Instalar em manutenção por causa do índice.
      Não altera o despacho nem habilita o piloto.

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
      `NEW_INPUT` indica base de medições já alterada; `EXPIRED`, validade
      esgotada; `RECOVERING`, confirmação pendente; `STABLE`, base coincidente
      e duas observações saudáveis. Não atesta saúde integral da captura,
      capacidade para um arquivo específico ou aprovação para despacho.
      `NO_CURRENT_POINT`, `NO_ESTIMATE`, `INVALID_POINT` e `READ_ERROR` não
      significam folga disponível. `AT_RISK` exige atenção aos vencimentos.
      Testes: tests/test_express_shadow.py em SQLite e PostgreSQL 16.

- [ ] Reaproveitar a previsão incremental; consolidar em segundo plano volume por
      janela, vazão conservadora, folga mínima, capacidade protegida e livre,
      versão, validade e motivo. Não varrer inventário por arquivo ou pedido HTTP.
- [ ] Rodar inicialmente só em observação. Calibrar reserva, validade, cadência
      e histerese com dados reais. Testar prazos simultâneos, queda de vazão,
      telemetria ausente e acúmulo cujo risco só surge na soma.

### 2. feature/raiju-express-priority

- [ ] Persistir prioridade efetiva e origem da decisão. Integrar seleção global,
      reserva local, reposição entre sources e retomada multipart. Revalidar
      elegibilidade, expiração e orçamento compartilhado antes de cada admissão.
- [ ] Testar disputa simultânea, lotes grandes, falta de demanda normal,
      retorno de risco e recuperação automática. Respeitar banda, memória,
      concorrência, credenciais por source, pausas, drenagem e manutenção.

### 3. feature/raikou-adaptive-restore-admission

- [ ] Ajustar apenas novas solicitações à AWS à vazão residual e retenção.
      Preservar restores solicitados e acompanhar os que ainda serão liberados.
      Retomar gradualmente, sem oscilações nem bloqueio indefinido da principal.
- [ ] Simular lote Express prolongado, término do lote, novas liberações AWS e
      reinício. Não ativar Express em produção antes desta proteção.

### 4. feature/incremental-continuous-pipeline

- [ ] Estender formulário, API e persistência com opções desativadas por padrão.
      Validar prefixo dentro da source, conflitos, permissões e destino. Preservar
      filtros, imports e discovery existentes. Definir prévia do primeiro lote
      para evitar incluir histórico não aprovado.
- [ ] Executar discovery limitado ao prefixo com paginação e checkpoints, sem
      substituir o inventário do restante da source. Não confiar apenas na última
      chave listada. Reconciliar revisões, excluir entregas já comprovadas e
      objetos reservados; sinalizar classes não STANDARD sem solicitar restore.
- [ ] Criar waves automaticamente com vínculo ao lote, histórico e evidências OCI.
      Garantir idempotência em duplo clique, nova execução, concorrência, falha
      parcial e reinício. Testar chegada de lote antes do término do anterior.

### 5. feature/express-queue-visibility

- [ ] UI-ASYNC primeiro: publicar resumos persistidos por lote, pipeline e fila.
      Mostrar arquivos, bytes, progresso, falhas, Raijus alocados, folga e motivo
      da espera ou redução de capacidade. Usar componentes e popups do Raijin.
- [ ] Testar com múltiplos usuários, sem consultas por item nem cálculos de
      negócio na UI. Registrar decisões e medir custo para o PostgreSQL.

## Aceite e implantação

- [ ] Comparar sem Express, com lote piloto e sob pressão: vazão por classe,
      tempo até primeiro despacho, espera, folga mínima, expirados, novos restores,
      retries, ocupação e P95 dos painéis. Incluir arquivos pequenos e grandes.
- [ ] Exigir ausência de duplicações, perda de checkpoints, restores Express
      e expirações atribuíveis à política nos cenários de teste. Confirmar
      retomada automática e histórico íntegro antes da expansão.
- [ ] Reversão: impedir novas admissões Express e o disparo incremental automático,
      preservar configurações e concluir cópias iniciadas; retornar à política
      normal sem excluir backlog, evidência ou histórico. Documentar para operação.

Fora da primeira versão: discovery periódico (ex.: 60 min), eventos AWS,
novos prazos de negócio ou infraestrutura de mensageria. Reavaliar após o piloto.
