# Plano — modo de manutenção e atualização segura do Raijin

**Criado em:** 01/12/2026.

**Status:** PLANEJAMENTO REGISTRADO — implementação não iniciada por este documento.

**Rodada atual:** R01 — contrato de manutenção, fronteiras seguras e experiência do operador.

**Responsáveis:** operador/proprietário do produto nas decisões; desenvolvimento na implementação e validação técnica.

## 1. Objetivo e autorização desta etapa

Permitir que uma atualização apresente o trabalho existente, solicite autorização
para entrar em manutenção, bloqueie novas admissões, aguarde checkpoints seguros,
instale a revisão aprovada e volte com o processamento suspenso até liberação manual.

Este é o registro de implementação, decisões e evidências. A solicitação atual
autoriza criar o plano, não alterar filas, executar migrações, parar serviços,
submeter restores ou atualizar a VM. Os detalhes técnicos propostos abaixo ainda
precisam das rodadas de decisão e validação indicadas.

Este trabalho é independente do [plano de resumos persistidos da console](plan-console-persisted-read-models.md).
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
- Voltar em manutenção, com banner fixo em todas as telas e liberação manual.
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
Nomes de tabelas e estados físicos serão definidos na R02.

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
| RESUMING | Saída manual e reconciliação controlada antes de remover a trava |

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

- [ ] Inventariar todos os pontos de admissão e execução, incluindo tarefas auxiliares.
- [ ] Mapear os checkpoints existentes e lacunas por tipo de trabalho.
- [ ] Definir estados, papéis autorizados, cancelamento e retomada com políticas anteriores.
- [ ] Definir consultas leves para distinguir execução local, espera externa e backlog.
- [ ] Aprovar R01/R02 e o procedimento da primeira instalação.

### F1 — fundação de manutenção e executores

- [ ] Criar migração aditiva, execução durável, geração da barreira e auditoria.
- [ ] Integrar claims, controller e comandos da API à mesma regra de admissão.
- [ ] Implementar reconhecimento de repouso, checkpoints e tratamento de execução desconhecida.
- [ ] Proteger startup, recuperação de leases, reboot e rollback.
- [ ] Expor entrada/status/saída idempotentes e impedir manutenção concorrente.
- [ ] Manter o novo fluxo de atualização desativado até comprovar suporte dos componentes.

### F2 — fluxo administrativo de atualização

- [ ] Implementar prévia e modal por categoria, sem contagens globais caras.
- [ ] Integrar drenagem → repouso → backup → instalação → validação.
- [ ] Substituir gates baseados apenas em estados por evidência de execução/barreira.
- [ ] Implementar revalidações, erros por estágio e permanência em manutenção.
- [ ] Preservar resultado administrativo no host e correlação por execução/revisão.
- [ ] Revisar a classificação de planos versionados em `operacional/plan`: apenas
  documentação não deve exigir restart funcional por si só, sem relaxar a
  classificação de código ou scripts desconhecidos.

### F3 — retorno pausado e retomada manual

- [ ] Banner fixo em todas as telas, inclusive depois de login/reboot.
- [ ] Configurações → Manutenção: estado, bloqueios, resultado e prévia da saída.
- [ ] Encerramento manual com confirmação e preservação das políticas anteriores.
- [ ] Reconciliação de tarefas, agendamentos e evidências cloud sem restore duplicado.
- [ ] Distinguir sucesso da atualização de liberação do processamento na UI.

### F4 — validação, rollout e operação

- [ ] Executar matriz de testes e ensaio PostgreSQL com concorrência real.
- [ ] Ensaiar primeira instalação, rollback compatível e contenção de versão antiga.
- [ ] Validar cenário equivalente à #64 e backlog retido, preferencialmente em ambiente isolado.
- [ ] Aprovar janela e executar implantação supervisionada; nenhum novo restore real sem autorização.
- [ ] Validar na VM, publicar runbook CLI de recuperação e registrar limites conhecidos.
- [ ] Atualizar arquitetura e aceitar o plano antes de mover para `ok/`.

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
| R01 — produto e segurança | Aberta | Categorias do modal, fronteiras por trabalho, cancelamento, banner e preservação das pausas |
| R02 — contrato e rollout | Aberta | Estado persistido, barreira transacional, compatibilidade, primeira instalação e rollback |
| R03 — aceite técnico | Aberta | Provas de concorrência, checkpoints, falhas, carga e preservação de evidências |
| R04 — implantação e aceite | Aberta | Janela, ensaio da VM, runbook de recuperação e liberação do fluxo |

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

## 10. Diário de execução e próxima ação

| Data | Rodada/fase | Registro | Evidência / situação |
| --- | --- | --- | --- |
| 01/12/2026 | R00 | Plano criado a pedido do operador | Somente documentação; F0–F4 pendentes |

**Próxima ação proposta:** F0/R01 — levantar admissões/checkpoints e apresentar
a matriz de segurança por componente para decisão. Prioridade do desenho:
permitir atualizar com backlog e restore externo preservados, sem confundir
ausência de lease de transferência com repouso de todos os executores.
