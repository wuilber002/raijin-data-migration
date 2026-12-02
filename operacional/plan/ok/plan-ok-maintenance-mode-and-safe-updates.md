# OK — Plano de manutenção e atualização segura do Raijin

**Criado em:** 01/12/2026.

**Status:** CONCLUÍDO — implementação publicada, instalada e aceita operacionalmente na VM.

**Rodada final:** R04 — encerrada em 02/12/2026; operador confirmou que a VM voltou pausada após reboot e só houve retomada após liberação manual. Revisão funcional aceita: `8a015bf`.

**Responsáveis:** operador/proprietário do produto nas decisões; desenvolvimento na implementação e validação técnica.

## 1. Objetivo e autorização desta etapa

Permitir que uma atualização apresente o trabalho existente, solicite autorização
para entrar em manutenção, bloqueie novas admissões, aguarde checkpoints seguros,
instale a revisão aprovada e volte com o processamento suspenso até liberação manual.

Este é o registro de implementação, decisões e evidências. Após o registro
inicial, o operador autorizou implementar este plano autonomamente até a conclusão
ou necessidade de decisão material, incluindo publicação em `main`. Essa
autorização cobre código, documentação e ensaios isolados locais; não cobre parar
serviços na VM, alterar suas filas, fazer rollout nem submeter restores reais.
Implantação e aceite operacional continuam separados da implementação local.

Este trabalho é independente do [plano de resumos persistidos da console](../plan-console-persisted-read-models.md).
A manutenção deve validar estado operacional real, nunca um resumo eventualmente atrasado.

## 2. Caso que motivou o plano

No último retrato enviado pelo operador em 01/12/2026:

| Informação | Evidência relatada |
| --- | --- |
| Drenagem global | `continuous_transfer_drain_requested = t` |
| Transferências com lease | 0 |
| Backlog | 35.000 itens de `varstation-netskope-bucket` |
| Discovery ativo | 0 |
| Tarefa pendente | #407, wave #64, `POLL_RESTORE`, `READY`, sem expiração de lease |
| Próxima elegibilidade da tarefa | 02/12/2026 05:15:20, horário de Brasília |
| Wave #64 | `RESTORING`, com Job ID AWS persistido |

O atualizador rejeitou a operação porque sua exceção de repouso ainda exige
ausência de tarefas `READY/RUNNING` e de waves em determinados estados de restore.
O backlog também aparece na mensagem genérica, embora não represente cópia em curso.
Esse retrato é histórico, não uma consulta atual à VM.

**Resultado esperado para esse caso:** reter a tarefa de polling e o backlog,
confirmar que não há execução local em curso e permitir a atualização sem esperar
todos os arquivos do restore se tornarem disponíveis. Ao encerrar a manutenção,
a drenagem global anterior deve continuar ativada.

## 3. Requisitos do fluxo

- Exibir um modal antes da instalação com transferências, restore, discovery,
  auditorias e demais trabalhos relevantes, separando execução de espera/backlog.
- Oferecer **Entrar em manutenção e atualizar** ou **Cancelar** antes de mudar o runtime.
- Persistir a trava e impedir novas admissões em todos os executores e na API.
- Aguardar término ou checkpoint retomável comprovado do trabalho já atribuído.
- Não exigir fila vazia: preservar trabalhos pendentes, IDs, agendamentos e checkpoints.
- Não usar a ação atual de pausar wave como mecanismo global de manutenção.
  Não cancelar tarefas nem reescrever estados de domínio em massa.
- Fazer backup, instalar somente a revisão autorizada, reiniciar e validar saúde.
- Voltar em manutenção, com aviso persistente em todas as telas, sem sobrepor conteúdo ou modais, e liberação manual.
- Manter a trava em falha, rollback, reboot, queda do navegador ou perda do SSE.
- Encerrar manutenção restaura a política anterior; não significa liberar tudo.
- Não adicionar opção de forçar atualização ignorando execução ou evidência desconhecida.

## 4. Experiência proposta

### 4.1. Inspeção e confirmação

O modal deve mostrar, por categoria:

- em execução local: tarefa, responsável, source/wave e último checkpoint conhecido;
- trabalho atribuído/reservado, ainda sem execução confirmada;
- pendentes, aguardando retry, agendados e retidos por políticas existentes;
- operações externas já aceitas, como restore aguardando disponibilidade na AWS;
- motivos que impedem a entrada em repouso e situações sem evidência suficiente.

Informar revisão instalada/alvo, componentes afetados, estratégia de atualização,
impacto esperado, necessidade de novo login e política de retomada. Estimativas
incertas devem aparecer como tal; não exibir ETA inventada para drenagem.

Separar **backlog preservado** de **bloqueios efetivos** nas mensagens. Consultas
de segurança devem usar índices e verificações limitadas; não recontar milhões de
itens a cada atualização do modal. Contagens exatas custosas não são pré-requisito
para comprovar ausência de execução.

### 4.2. Drenagem e instalação

Mostrar o avanço: bloquear admissões, aguardar executores, confirmar repouso,
criar backup, instalar, reiniciar e validar. A interface acompanha uma operação
durável no servidor; fechar o modal não pode desfazer nem reiniciar essa operação.

Se houver demora, listar o executor e o checkpoint ainda aguardado. Um timeout
não declara a máquina segura: mantém a manutenção e oferece diagnóstico.

### 4.3. Após retorno

Banner persistente, inclusive após novo login:

> Raijin em manutenção — processamento suspenso, aguardando liberação manual.

Em **Configurações → Manutenção**, apresentar:

- execução de manutenção, autor, motivo, horário e resultado da atualização;
- versões instalada/alvo, saúde dos componentes e trabalhos preservados;
- políticas anteriores de pausa/drenagem e o que continuará bloqueado;
- idade da pausa e riscos conhecidos de expiração de restores;
- botão **Encerrar manutenção**, com prévia e confirmação dos efeitos.

Se a drenagem global já era `t`, explicar: **Encerrar manutenção não retoma as
transferências globais; a drenagem anterior será mantida.** Liberá-las continua
sendo uma ação operacional distinta e explícita.

## 5. Contrato técnico proposto

### 5.1. Trava persistente e identidade

Criar uma execução de manutenção com ID, geração/epoch, autor, motivo, timestamps,
revisão aprovada, política anterior e vínculo com a solicitação do atualizador.
A R02 adotou `maintenance_control`, `maintenance_runs`,
`maintenance_participants` e `maintenance_operations`, na migração aditiva 19.

Manter uma trava de admissão separada dos estados de waves/tasks. Registrar as
políticas anteriores para auditoria, mas preferir uma sobreposição de manutenção:
removê-la não deve sobrescrever pausas preexistentes nem mudanças posteriores
válidas. Definir versionamento e tratamento de conflitos antes da implementação.

Somente uma execução de manutenção/atualização pode controlar o runtime por vez.
Entrada, consulta, cancelamento e saída devem ser idempotentes, autorizados e auditados.
Sem acesso à evidência necessária, falhar de modo fechado: não admitir trabalho.

### 5.2. Estados propostos

| Estado lógico | Significado |
| --- | --- |
| NORMAL | Nenhuma sobreposição de manutenção; outras pausas/drenagens podem existir |
| DRAINING | Admissões bloqueadas; execuções anteriores atingem fronteiras seguras |
| QUIESCENT | Repouso comprovado, com backlog e operações externas preservados |
| UPDATING | Backup/instalação/reinício/validação sob a mesma trava |
| PAUSED_AFTER_UPDATE | Plataforma disponível, ainda aguardando liberação manual |
| ERROR_PAUSED | Falha ou rollback; manutenção preservada para análise |
| RESUMING (lógico) | Validação da saída manual; implementada como checagem seguida de transação atômica para NORMAL, sem estado intermediário recuperável |

Estado terminal da atualização e estado da manutenção são distintos. Atualização
`SUCCEEDED` não equivale a processamento liberado; `NORMAL` não equivale a todas
as sources habilitadas para transferir.

### 5.3. Barreira de admissão sem corrida

- Controller, claim de tasks/discovery/auditoria, despacho de transferências,
  submissão de novos jobs e ações equivalentes da API devem respeitar a barreira.
- A verificação da trava e a admissão não podem ser duas operações desprotegidas.
  Definir transação/lock ou protocolo de geração que feche a corrida entre ambas.
- Cada executor confirma a geração observada e a liberação segura de seu trabalho.
  Heartbeat recente sozinho não prova repouso; heartbeat ausente não prova parada.
- Não admitir retries ou trabalho por caminhos legados de recuperação de leases.
  A recuperação automática no startup também deve respeitar a manutenção.
- Revalidar a condição imediatamente antes de migrar/reiniciar, mantendo a barreira
  ativa durante backup e build, que podem demorar.
- API e console continuam disponíveis para leitura, diagnóstico e comandos
  administrativos permitidos; bloquear comandos que iniciem trabalho incompatível.
- Incluir processos auxiliares como exportação e refresh de custos/preços na matriz
  de admissão, sem bloquear o backup/migrador exclusivo do próprio atualizador.

### 5.4. Fronteiras de segurança por tipo de trabalho

| Trabalho | Tratamento proposto |
| --- | --- |
| Transferência em curso | Concluir a unidade ou persistir checkpoint suportado; liberar leases com evidência, sem apagá-los artificialmente |
| Transferência pendente/reservada | Impedir início; devolver reservas com segurança, preservando identidade e checkpoint |
| Discovery | Não iniciar outro job; suspender o atual em checkpoint durável quando suportado, ou aguardar uma fronteira comprovada |
| Auditoria | Preservar progresso e interromper em fronteira retomável; não declarar validação concluída |
| Submissão AWS em execução | Aguardar resultado e persistência; resultado ambíguo exige reconciliação, não nova submissão automática |
| `POLL_RESTORE` pendente | Reter tarefa e agendamento; não bloquear apenas por estar `READY` |
| Restore já aceito externamente | Preservar Job ID/tentativa; não exigir disponibilidade de todos os objetos para atualizar |
| Operação auxiliar longa | Definir conclusão/checkpoint e reconhecimento explícito de parada |

Não presumir que todos os tipos já suportam suspensão cooperativa. A F0 deve
identificar lacunas; até serem resolvidas, aguardar a conclusão segura ou recusar
a atualização com diagnóstico específico.

O modo de manutenção não solicita cancelamento de jobs AWS nem congela os prazos
de suas cópias temporárias. O Batch inicia pedidos de restore; isso não equivale
aos objetos já estarem disponíveis. Referência: [restore com S3 Batch Operations](https://docs.aws.amazon.com/AmazonS3/latest/userguide/batch-ops-initiate-restore-object.html).

### 5.5. Condição de liberação para atualização

Sob a barreira ativa e reconhecida pelos componentes:

- nenhum lease de transferência ainda representa trabalho em execução/reserva não liberada;
- nenhum executor local segue alterando o estado operacional fora dos passos
  exclusivos e autorizados da manutenção;
- checkpoints, resultados de chamadas e liberações relevantes estão persistidos;
- não há admissão anterior à barreira ainda sem reconhecimento ou desfecho conhecido.

Não usar como bloqueio isolado: tamanho do backlog, tarefas futuras `READY`,
`worker_id` histórico ou o status de wave `RESTORING`. Tampouco aceitar somente
`leases = 0`: submissão AWS, discovery e auditoria precisam de confirmação própria.

### 5.6. Retomada, cancelamento e falha

- Antes de confirmar entrada: Cancelar não muda nada.
- Depois de entrar: cancelar a atualização não libera o processamento implicitamente.
  Mostrar separadamente manter manutenção ou solicitar sua saída manual.
- Durante migração/reinício: não oferecer cancelamento imediato inseguro. Aplicar
  somente a transição suportada pelo estágio e explicá-la na tela.
- Após sucesso, falha ou rollback: permanecer em manutenção; não restaurar flags
  de uma fotografia antiga indiscriminadamente.
- Na saída, reconciliar tarefas/checkpoints e identidade de jobs existentes,
  considerando agendamentos e expiração. Retomar acompanhamento não autoriza um
  novo restore pago; expiração continua exigindo aprovação conforme o fluxo atual.
- Preservar pausas de projeto/source/wave e drenagens que existiam antes ou foram
  alteradas validamente durante a manutenção.
- Estados/resultados devem sobreviver a reinício, sessões expiradas e falha de SSE.
  O agente do host precisa conseguir relatar falha mesmo se a API não iniciar.

## 6. Integração com o atualizador e primeiro rollout

Pontos atuais a revisar:

- `scripts/process-update-request.sh`: inspeção, gates de repouso, revalidação,
  backup/build/migração, reinício e rollback.
- `scripts/start-runtime.sh` e bootstrap: iniciar componentes sem liberar trabalho
  enquanto houver manutenção, inclusive em reboot/rollback.
- `app/real_worker.py`, entrypoints de componentes e controller: claims, criação
  de trabalho, checkpoints, recuperação e reconhecimento da barreira.
- `app/main.py`: endpoints administrativos, autorização e bloqueio de comandos.
- `app/static/console-auth-ui.js` e shell: modal, progresso, reconexão, banner e
  tela de manutenção; consultas pequenas e notificações sem tempestade de mensagens.

**Primeira instalação é um caso especial:** workers antigos não conhecem a nova
trava. Não habilitar o fluxo pela interface até todos os componentes necessários
comprovarem suporte à versão do protocolo. Preparar instalação inicial via
procedimento supervisionado, com executores efetivamente parados em ponto seguro.

Rollback para revisão que não entende manutenção não pode iniciar todos os
workers automaticamente. Definir baseline compatível ou contenção pelo host;
na falta de garantia, manter processamento parado e exigir recuperação manual.
Não fazer downgrade destrutivo do schema para contornar essa incompatibilidade.

Atualizações seletivas podem preservar componentes não afetados somente quando
a classificação, o manifesto e a política aprovados permitirem. Não usar esse
caminho para contornar uma manutenção solicitada pelo operador. Manter a revisão
alvo vinculada à autorização; mudança de alvo exige nova validação/confirmação.

## 7. Fases de implementação

Nenhum item fica concluído apenas por estar descrito. Registrar commit, testes,
implantação e validação na VM separadamente.

### F0 — desenho e baseline

- [x] Inventariar todos os pontos de admissão e execução, incluindo tarefas auxiliares.
- [x] Mapear os checkpoints existentes e lacunas por tipo de trabalho.
- [x] Definir estados, papéis autorizados, cancelamento e retomada com políticas anteriores.
- [x] Definir consultas leves para distinguir execução local, espera externa e backlog.
- [x] Registrar decisões técnicas R01/R02 e procedimento supervisionado da primeira instalação; autorização da janela real continua em R04.

### F1 — fundação de manutenção e executores

- [x] Criar migração aditiva, execução durável, geração da barreira e auditoria.
- [x] Integrar claims, controller e comandos da API à mesma regra de admissão.
- [x] Implementar reconhecimento de repouso, checkpoints e tratamento de execução desconhecida.
- [x] Proteger startup, recuperação de leases, reboot e rollback no código; comprovação na VM em F4.
- [x] Expor entrada/status/saída idempotentes e impedir manutenção concorrente.
- [x] Manter o novo fluxo de atualização desativado até comprovar suporte dos componentes.

### F2 — fluxo administrativo de atualização

- [x] Implementar prévia e modal por categoria, sem contagens globais caras.
- [x] Integrar drenagem → repouso → backup → instalação → validação.
- [x] Substituir gates baseados apenas em estados por evidência de execução/barreira no fluxo de manutenção; rollouts legados não são bypass desse fluxo.
- [x] Implementar revalidações, erros por estágio e permanência em manutenção.
- [x] Preservar resultado administrativo no host e correlação por execução/revisão.
- [x] Revisar a classificação de planos versionados em `operacional/plan`: apenas
  documentação não deve exigir restart funcional por si só, sem relaxar a
  classificação de código ou scripts desconhecidos.

### F3 — retorno pausado e retomada manual

- [x] Banner persistente e sempre visível em todas as telas; estado relido após login/reconexão, persistido no banco. Na R04 passou a ocupar faixa reservada abaixo do cabeçalho, com rolagem independente do conteúdo central, sem sobreposição.
- [x] Configurações → Manutenção: estado, bloqueios, resultado e prévia da saída.
- [x] Encerramento manual com confirmação e preservação das políticas anteriores.
- [x] Preservar/reconciliar tarefas, agendamentos e evidências cloud sem criar outro restore na saída; não executar novo restore real para validar.
- [x] Distinguir sucesso da atualização de liberação do processamento na UI.

### F4 — validação, rollout e operação

- [x] Concluir matriz local final: 735 testes aprovados, sem skips; ensaio PostgreSQL real e Chromium incluídos.
- [x] Ensaiar migração v18→v19, workers retidos e contenção de protocolo antigo localmente; host exercitado com adaptadores inertes, não com systemd/OCI reais.
- [x] Validar cenário equivalente à #64 e backlog retido em PostgreSQL isolado.
- [x] Aprovar janela e executar implantação supervisionada; operador confirmou revisão `9d8d24d` instalada por CLI, sem submissão de restore neste procedimento.
- [x] Publicar [runbook CLI de recuperação](../../../docs/maintenance-and-safe-update-runbook.md) e limites conhecidos.
- [x] Validar na VM o bootstrap, serviço ativo e liberação manual; revisão `8a015bf`, manutenção NORMAL, drenagem `f` e conclusões avançando em duas amostras, com Job ID da #64 preservado.
- [x] Confirmar com o operador que, após reboot, a VM voltou em manutenção e só retomou após liberação manual. Em 02/12/2026 o operador confirmou explicitamente: "sim, voltou pausada"; os logs anexados comprovam a retomada posterior.
- [x] Atualizar arquitetura com a implementação e distinção de aceite pendente.
- [x] Aceitar o plano operacionalmente e arquivar em `ok/` após confirmação do último critério pelo operador em 02/12/2026.

## 8. Testes e critérios de aceite

- Barreira impede novas admissões de todos os tipos, inclusive retry e recuperação.
- Concorrência entre confirmar manutenção e claim não deixa um trabalho novo escapar.
- Repouso exige confirmação real; lease expirado/heartbeat ausente não basta.
- Checkpoints sobrevivem a interrupção e não duplicam entrega, auditoria ou submissão AWS.
- Tarefa `POLL_RESTORE` futura e wave `RESTORING` com evidência persistida não
  bloqueiam por si sós; chamada local em execução continua protegida.
- O backlog permanece íntegro após update/reboot/rollback e não precisa ser esvaziado.
- Reproduzir drenagem global anterior `t` e `f`, pausas de source/projeto e alterações
  concorrentes permitidas; sair da manutenção não libera escopos previamente retidos.
- Duplo clique, duas sessões administrativas e repetição de requisição não criam
  duas execuções, dois backups concorrentes ou revisão não aprovada.
- Cancelamento antes/depois da entrada, falha de backup/build/migração/startup e
  perda do navegador deixam estado explícito e recuperação segura.
- Banner sobrevive a login e reboot; resultado do update não anuncia retomada automática.
- Falta de evidência, autorização ou acesso ao banco mantém a barreira.
- Testar expiração durante manutenção: avisar e preservar o fluxo de reaprovação.
- Medir duração da drenagem por categoria e carga das consultas; não aumentar a
  pressão no PostgreSQL com polling agressivo ou contagens integrais repetidas.

Usar testes de contrato e unidade, integração PostgreSQL e validação em navegador.
Para promoção, anexar evidências de corrida/falha e ensaio operacional; inspeção
textual e testes SQLite, sozinhos, não comprovam a barreira transacional.

## 9. Rodadas de decisão

Estados: **aberta**, **em análise**, **decidida**, **reaberta**. Recomendação não
equivale a aprovação; registrar responsável, data, consequências e evidência.

| Rodada | Estado | Decisão / entrega esperada |
| --- | --- | --- |
| R00 — registro | Decidida em 01/12/2026 | Criar plano persistido para controle, sem iniciar implementação |
| R01 — produto e segurança | Decisão técnica registrada | Confirmação antes da entrada, cancelamento cooperativo, banner e sobreposição que não sobrescreve pausas |
| R02 — contrato e rollout | Decisão técnica registrada | Protocolo 1, schema 19, barreira por lock, primeira instalação CLI e contenção de rollback antigo |
| R03 — aceite técnico | Validada localmente em 01/12/2026 | 735 testes aprovados, incluindo PostgreSQL real e Chromium; não equivale ao aceite na VM |
| R04 — implantação e aceite | Concluída em 02/12/2026 | Instalação CLI, update pela console, retorno pausado após reboot confirmado pelo operador e retomada de cópias comprovada por SQL |

### Registro inicial — R00

- **Data:** 01/12/2026.
- **Decisor:** usuário responsável pela operação.
- **Decisão:** criar plano em `operacional/plan`, como os demais, para controle.
- **Limite:** não autoriza ativar manutenção, mudar filas ou atualizar a VM nesta etapa.

### Modelo de registro de decisão

```text
Rodada / decisão:
Data, estado e responsável:
Pergunta e escopo:
Alternativas e recomendação:
Decisão efetiva:
Consequências, riscos e reversão:
Tarefas afetadas:
Evidências / commit / implantação:
Pendências e próxima revisão:
```

### R01/R02 — decisões da implementação autorizada

- **Data/responsável:** 01/12/2026, desenvolvimento sob autorização de execução
  autônoma do operador. Não é aprovação da janela de produção.
- **Admissão:** lock curto na linha singleton + registro da operação até seu
  desfecho, inclusive commits intermediários e respostas de streaming. Controller,
  workers dedicados/legados, claims e mutações da API usam a mesma barreira.
- **Exceções explícitas:** autenticação/presença, leitura diagnóstica, comandos
  administrativos de manutenção/update e liquidação de tarefas pelo dono do lease.
  Claims e recuperação de leases não são exceções. Exports e GETs auxiliares com
  chamadas cloud/custos são registrados/rejeitados como trabalho.
- **Repouso:** cinco componentes `HELD` na geração atual, nenhum RUNNING/LEASED,
  nenhum registro de operação sem confirmação. Operações de processo perdido não
  vencem automaticamente; exigir reconciliação, sem botão de force.
- **Checkpoints:** cópia retorna READY/MULTIPART_RESUME preservando partes; discovery
  descarta apenas página não commitada e preserva cursor/checkpoint; auditoria
  mantém objetos concluídos e relê objeto incompleto; submissão/polling concluem
  a unidade local e persistem resultado antes do reconhecimento.
- **Consulta:** verificações de existência indexadas e amostras de 21 (20 exibidas
  + indicador de mais), sem somar/contar inventário ou backlog no modal.
- **Retomada:** sobreposição independente; não escrever flags de pausa/drenagem
  na entrada/saída. A saída valida repouso, é atômica e não submete restore.
- **Cancelamento:** sem efeito antes da confirmação; depois, solicitação
  correlacionada ao request ID, atendida pelo host antes da migração/reinício.
  Backup em curso não é morto. Cancelamento tardio não promete interromper migração.
- **Compatibilidade:** protocolo 1 deve ser reconhecido por todos antes do update
  pela console. Janela global sempre usa restart completo, mesmo com diff elegível
  a rollout seletivo. Target da manutenção não muda implicitamente; uma manutenção
  manual sem alvo pode receber uma única revisão mediante confirmação do update.
- **Primeira instalação:** launcher entra retido antes dos executores quando a
  baseline é anterior a 19/desconhecida (inclui instalação nova). Marker/preflight
  root-owned fora do checkout impede rollback automático para código sem protocolo.
- **Riscos/limites:** systemd/Podman reais da VM e chamadas cloud não foram alterados
  por estes ensaios. Repositório pronto não significa implantação/aceite concluídos.

## 10. Diário de execução e próxima ação

| Data | Rodada/fase | Registro | Evidência / situação |
| --- | --- | --- | --- |
| 01/12/2026 | R00 | Plano criado a pedido do operador | Somente documentação; F0–F4 pendentes |
| 01/12/2026 | R01/R02 | Operador autorizou implementação autônoma e publicação | Execução local; não inclui intervenção na VM |
| 01/12/2026 | F0–F3 | Barreira, executores, update, cancelamento, banner, menu Configurações e CLI implementados | Arquivos/testes no commit de implementação; validação final R03 em andamento |
| 01/12/2026 | R03 | Testes de corrida reais, migração v18→v19 e polling/backlog preservados | `tests/test_maintenance_postgres.py`; PostgreSQL local isolado |
| 01/12/2026 | R03 | Fluxo do host com falhas e rollback contido | `tests/test_maintenance_host.py`; adaptadores inertes, sem systemd real |
| 01/12/2026 | R03 | Rodada final integrada concluída | `735 passed, 4 warnings in 251.12s`; nenhum skip; warnings de depreciação FastAPI/on_event existentes |
| 01/12/2026 | Publicação | Implementação enviada para `origin/main` | Commit `14d3d5e1020d5b9a17cbd55e9fa7ec382bc6c1e7`; push confirmado; nenhuma intervenção na VM |
| 01/12/2026 (BRT) | R04 — implantação | Operador enviou saída da instalação CLI e screenshot da manutenção | Revisão `9d8d24d`, schema 19, serviço ativo, `/healthz` 200, cinco executores HELD na geração 1, QUIESCENT, nenhum bloqueio e drenagem `t`; logs UTC de 02/12/2026 |
| 01/12/2026 (BRT) | R04 — ajuste visual solicitado | Banner flutuante cobria o modal; substituído por faixa no fluxo da página abaixo do cabeçalho | Sem mudanças na barreira, nas pausas, nos agendamentos ou no restore AWS; validação visual automatizada em desktop/celular |
| 01/12/2026 (BRT) | R04 — regressão do ajuste visual | 5 testes Chromium aprovados (incluindo 1920, 1024, 390 e 320 px) e 248 testes de manutenção/host/contrato frontend aprovados | Sintaxe JavaScript aprovada; navegador com respostas simuladas, sem acessar produção/cloud; 4 warnings FastAPI preexistentes |
| 01/12/2026 (BRT) | R04 — atualização pela console comprovada | Operador confirmou `b5690db`, resultado SUCCEEDED e estado PAUSED_AFTER_UPDATE; banner deixou de sobrepor, mas rolava junto com a página | Manutenção e drenagem `t` preservadas; aceite de saída/reboot ainda pendente |
| 01/12/2026 (BRT) | R04 — aviso congelado solicitado | Faixa do banner reservada no viewport durante manutenção; apenas o main ativo rola, sem passar por trás da faixa | Modais continuam acima, rodapé separado, navegação reinicia rolagem e saída restaura layout normal; sem mudanças de fila/restore |
| 01/12/2026 (BRT) | R04 — regressão da rolagem | 5 testes Chromium aprovados com roda do mouse, conteúdo longo, navegação e encerramento; 248 testes de regressão aprovados | Resoluções 1920, 1024, 390 e 320 px; posição do banner invariável, conteúdo acessível acima do rodapé e modal sem sobreposição; sintaxe JavaScript aprovada |
| 02/12/2026 (BRT) | R04 — retomada operacional | Operador respondeu "feito" ao ensaio de atualização/reboot/retomada e enviou duas amostras SQL posteriores à liberação | Serviço ativo, sete containers Up, cinco executores em `8a015bf`, manutenção `f`/NORMAL e drenagem `f`; conclusões da wave #67 avançam de 03:05:13 para 03:07:03 UTC; leases ativos nas waves #57/#67 |
| 02/12/2026 (BRT) | R04 — evidência externa preservada e limite | Mesmo Job ID `d96b9e75-dfe2-4fba-9d98-1a55525ee805`, wave #64 RESTORING e tarefa #407 POLL_RESTORE READY, prevista para 08:15:20 UTC (05:15:20 BRT) | Não exige terminar o restore para aceitar manutenção; a mensagem de indisponibilidade é do polling anterior. Falta somente confirmação explícita do operador sobre a retenção antes de encerrar manutenção após reboot |
| 02/12/2026 (BRT) | R04 — aceite final | Em resposta à pergunta sobre retenção após reboot até o encerramento manual, o operador confirmou: "sim, voltou pausada" | Último critério operacional atendido por confirmação do operador; retomada comprovada pelos logs anteriores. Plano concluído e arquivado; fechamento apenas documental, sem nova intervenção na VM |

### Evidências da R03

| Critério | Evidência executada |
| --- | --- |
| Corrida admissão/entrada, chamada anterior e processo sem desfecho | Três testes concorrentes em `tests/test_maintenance_postgres.py`, com transações/locks PostgreSQL reais |
| Upgrade, reconexão e wave equivalente à #64 | Migração v18→v19 com modelos reais; cinco entrypoints retidos; polling futuro, Job ID, 30 itens de backlog e drenagem `t` preservados |
| Consulta leve | `EXPLAIN (ANALYZE, BUFFERS)` com 100.000 itens READY: checagem de ausência de LEASED usa índice de estado, sem filtrar o backlog inteiro |
| Checkpoints e políticas | `tests/test_maintenance.py`: rollback da página não commitada, multipart preservado, tentativa não consumida, espera pelo heartbeat, drain `t/f` e alteração posterior de política preservada |
| Autorização e concorrência administrativa | `tests/test_maintenance_http.py`: middleware real ADMIN/CSRF, stream rastreado, cancelamento correlacionado, duas sessões/pedido atômico, lock do host e resultado terminal preservado |
| Falhas e rollback | `tests/test_maintenance_host.py`: backup/build/migração/startup, trabalho desconhecido, revalidação, cancelamento e preflight de protocolo incompatível; comandos de host substituídos por adaptadores inertes |
| Navegador | `tests/test_maintenance_browser.py`: Chromium, funções reais do modal de Configurações, menu visível após autenticação, confirmação cancelada/aceita, proteção contra HTML injetado e retenção após recriar documento |
| Sintaxe e regressão | 735 testes na suíte completa; `scripts/check_javascript_syntax.py` aprovou 20 scripts inline e assets; `bash -n`, compilação Python e `git diff --check` sem erro |

Ambiente local: PostgreSQL 16 isolado em loopback (banco `maintenance_test`, schemas
temporários), Python 3.10.12, Node v26.13.1 e Chromium 159. Ferramentas de navegador
instaladas temporariamente, sem novas dependências no runtime. A rodada integrada
habilitou `RAIJIN_TEST_POSTGRES_URL` e `RAIJIN_TEST_BROWSER=1`, disponibilizou Node
no PATH e executou `python3 -m pytest -q --tb=short --disable-warnings`.

**Limite das provas:** o operador executou build/restart e comprovou bootstrap,
saída da manutenção e cópias retomadas na revisão `8a015bf`; desenvolvimento
apenas analisou as saídas recebidas. A retenção em manutenção depois do reboot
foi observada e confirmada explicitamente pelo operador em 02/12/2026; os logs
SQL anexados comprovam o estado e progresso depois da liberação, não o intervalo
anterior. Essas duas fontes compõem o aceite, sem atribuir aos logs uma prova
que não contêm.
Rollback em produção não foi provocado; os ensaios de falha/rollback são locais.
Não foram submetidas chamadas AWS/OCI reais por desenvolvimento.
Não foi implantado o modelo de resumos persistidos, que segue no plano separado.

**Encerramento:** todos os itens F0–F4 concluídos; não há pendência neste plano.
O último estado validado é NORMAL com drenagem `f` e cópias avançando.
Não é necessário outro reboot, manutenção ou atualização da VM para este
fechamento documental. O restore da wave #64 segue seu fluxo operacional e não
bloqueia a conclusão; não submeter outro restore para validar a entrega.
A evolução de resumos persistidos permanece em plano separado e não foi
iniciada por este encerramento.
