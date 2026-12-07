# Manutenção e atualização segura

Protocolo 1, schema 19. O rollout na VM exige janela e acompanhamento do operador;
testes locais não substituem essa validação. Não executar novos restores para
testar a atualização. O plano e as evidências estão em
[plano concluído](../operacional/plan/ok/plan-ok-maintenance-mode-and-safe-updates.md).

Os limites da API aplicados pelo launcher e a verificação obrigatória de cgroups
estão descritos em [proteção de memória da console](console-memory-protection.md).
Eles exigem controladores disponíveis no host e não substituem a drenagem segura.

## Operação pela console (após a primeira instalação)

1. Em **Configurações → Atualizações**, verificar a revisão aprovada e clicar em
   instalar. A prévia distingue execução local, tarefas futuras, backlog e
   restores externos. As listas são amostras de até 20 registros; não totais.
2. **Cancelar**, antes da confirmação, não altera o runtime. **Entrar em manutenção
   e atualizar** cria a barreira persistente e autoriza a revisão exibida.
3. Aguardar os cinco executores reconhecerem a geração e liberarem seu trabalho.
   A barreira também acompanha operações de API/exportações já admitidas.
   `READY`, `RESTORING`, `worker_id` histórico e backlog não bloqueiam sozinhos.
   `RUNNING`, transferências `LEASED` e operações sem desfecho comprovado bloqueiam.
4. O host revalida o repouso depois de backup/build e antes do reinício. O timeout
   de drenagem é 900 s, configurável apenas no host com
   `RAIJIN_UPDATE_DRAIN_TIMEOUT_SECONDS` (5–86400). Timeout mantém a manutenção;
   não existe opção de ignorar os bloqueios.
5. Durante validação/drenagem/backup é possível **solicitar cancelamento**. O host
   confirma no próximo ponto seguro, sem interromper backup em andamento. A
   solicitação pode chegar depois do último ponto cancelável; nesse caso a
   instalação continua e o resultado final é a autoridade. Durante migração ou
   reinício não se oferece interrupção imediata.
6. Após sucesso, falha, cancelamento ou rollback, o processamento permanece retido.
   Fechar navegador/modal, perder SSE ou fazer login novamente não libera nada.
   O aviso ocupa uma faixa reservada abaixo do cabeçalho, sempre visível:
   somente o conteúdo central rola durante a manutenção, sem passar atrás do
   aviso. Rodapé e modais permanecem independentes; encerrar a manutenção
   restaura a rolagem normal da página.
7. Em **Configurações → Manutenção**, revisar revisão, resultado, participantes,
   bloqueios, trabalho preservado e políticas anteriores. **Encerrar manutenção**
   exige ADMIN e confirmação; remove somente a sobreposição de manutenção.

Se a drenagem global já era `t`, continuará `t` após encerrar manutenção. Pausas
de projeto/source/wave e auditoria também não são desfeitas. Retomar as
transferências globais é uma ação operacional independente.

Restore já aceito na AWS continua fora da VM. Job ID, tentativa, tarefa de
polling e agendamento são preservados. A validade das cópias temporárias continua
correndo; expiradas, seguem o fluxo existente de reaprovação, sem novo restore
pago autorizado pela simples saída da manutenção.

## Primeira instalação: revisão antiga sem protocolo

Não usar o atualizador antigo para instalar esta versão com trabalho ativo.
Workers antigos não conseguem reconhecer a barreira nova. Reservar uma janela
supervisionada e registrar revisão, backup e políticas antes de começar.

### 1. Preparar sem parar o serviço

```bash
sudo git -C /opt/raijin-data-migration/release status --short
sudo git -C /opt/raijin-data-migration/release rev-parse HEAD
sudo git -C /opt/raijin-data-migration/release fetch origin
sudo git -C /opt/raijin-data-migration/release rev-parse origin/main
sudo systemctl is-active raijin-update-request.service
sudo ls -l /var/lib/raijin-data-migration/update-control/request.json /var/lib/raijin-data-migration/update-control/request.json.processing
```

Escolher e registrar o SHA completo aprovado; não usar um alvo móvel no checkout.
Worktree deve estar limpo. Se houver atualizador em execução/solicitação pendente,
aguardar seu desfecho; não apagar seus arquivos de controle. A inexistência dos
dois arquivos é normal quando não há solicitação pendente.

Solicitar a drenagem global pela UI, registrar as demais pausas e fechar os
navegadores para encerrar streams. Não pausar/cancelar waves em massa.

### 2. Parar admissões antigas e aguardar os executores

Parar o timer não interrompe uma atualização já iniciada; a etapa anterior deve
ter confirmado que não existe uma em andamento.

```bash
sudo systemctl stop raijin-update-request.timer
sudo podman stop --time=-1 raijin-app raijin-raikou-shin
sudo podman stop --time=-1 raijin-transfer-worker raijin-raikou-sei raijin-raikou-ko raijin-raikou-kai
```

`--time=-1` aguarda saída sem conversão automática para SIGKILL, conforme a
[documentação do Podman](https://docs.podman.io/en/latest/markdown/podman-stop.1.html).
Em outra sessão SSH, acompanhar `sudo podman ps` e os logs. Uma chamada antiga
pode precisar terminar; não substituir a espera por `rm -f`, SIGKILL ou edição de
leases. Se a versão instalada do Podman não aceitar essa opção, interromper o
procedimento e validar sua alternativa antes de parar executores.

Com todos os escritores parados e PostgreSQL ainda disponível:

```bash
sudo podman ps --format 'table {{.Names}}\t{{.Status}}'
sudo podman exec raijin-postgres psql -U migration -d migration -c "
SELECT continuous_transfer_drain_requested FROM runtime_settings WHERE id=1;
SELECT EXISTS (SELECT 1 FROM tasks WHERE state='RUNNING') AS tarefa_em_execucao,
       EXISTS (SELECT 1 FROM discovery_jobs WHERE state='RUNNING') AS discovery_em_execucao,
       EXISTS (SELECT 1 FROM transfer_queue_items WHERE state='LEASED') AS transferencia_atribuida;"
```

Os três `EXISTS` devem ser `f` e nenhum escritor pode continuar rodando. Uma linha
`RUNNING`/`LEASED` remanescente exige diagnóstico e reconciliação de evidência;
não limpar essas linhas para permitir instalação. Backlog e `POLL_RESTORE READY`
podem permanecer. Registrar o Job ID existente da wave #64, se ainda aplicável.

### 3. Backup e troca da revisão

```bash
sudo /usr/local/sbin/raijin-backup-postgres --reason update
sudo ls -lht /var/lib/raijin-data-migration/backups/
```

Prosseguir somente com exit code zero e o novo dump finalizado. Registrar seu
caminho. Em seguida, substituir `SHA_COMPLETO_APROVADO` pelo SHA registrado:

```bash
sudo systemctl stop raijin-data-migration.service
sudo git -C /opt/raijin-data-migration/release checkout --detach SHA_COMPLETO_APROVADO
sudo systemctl reset-failed raijin-data-migration.service
sudo systemctl start raijin-data-migration.service
```

O launcher migra para schema 19 e entra em manutenção antes de iniciar API e
workers quando a baseline anterior é menor que 19 ou desconhecida. Uma instalação
nova também começa retida para revisão e liberação manual. Nenhuma flag de
drenagem ou pausa existente é desligada.

### 4. Validar antes de encerrar a manutenção

```bash
sudo systemctl is-active raijin-data-migration.service
sudo podman ps --format 'table {{.Names}}\t{{.Status}}'
sudo podman exec raijin-app env PYTHONPATH=/app python3 scripts/maintenance-control.py status
sudo podman exec raijin-postgres psql -U migration -d migration -c "
SELECT max(version) AS schema FROM raijin_schema_revisions;
SELECT active, state, execution_id, generation FROM maintenance_control WHERE id=1;
SELECT continuous_transfer_drain_requested FROM runtime_settings WHERE id=1;"
```

Validar `/healthz` no endereço/protocolo efetivamente configurado na VM, usando
a CA aprovada para HTTPS; não desabilitar TLS. Esperar `active=true`, schema 19,
os cinco participantes `HELD` na mesma geração, `quiescent=true` e a revisão
instalada correta. Comparar polling, horário, Job ID, backlog e políticas com o
registro anterior. Confirmar o banner após novo login. O bootstrap volta a
habilitar o timer do atualizador.

Somente então usar **Encerrar manutenção** na console. Não clicar em reprocessar
restore para validar a instalação. Anexar as evidências à R04 do plano.

## Diagnóstico e recuperação CLI com protocolo instalado

```bash
sudo podman exec raijin-app env PYTHONPATH=/app python3 scripts/maintenance-control.py status
sudo journalctl -u raijin-data-migration.service -n 150 --no-pager
sudo journalctl -u raijin-update-request.service -n 150 --no-pager
sudo cat /var/lib/raijin-data-migration/update-control/result.json
```

O CLI aceita `enter --confirm`, `check --execution-id ID`, e
`resume --execution-id ID --confirm`. O encerramento continua exigindo repouso e
rejeita `UPDATING`; não é uma opção de forçar. Não executar `resume` enquanto o
agente de atualização estiver ativo. O ID tem 32 caracteres hexadecimais e deve
ser copiado do status atual.

Se a API não iniciar, a barreira continua no PostgreSQL. Preservar banco/dumps e
diagnosticar logs antes de corrigir a revisão. O resultado do host sobrevive à
indisponibilidade da API. A marcação administrativa de falha pelo CLI (`failed`)
somente deve ocorrer após comprovar que o agente terminou; ela não elimina
bloqueios nem reconhece operações abandonadas.

Uma operação em `maintenance_operations` sem dono vivo NÃO expira por relógio.
Conferir processo/container, tarefa e resultado cloud/checkpoint. Não apagar o
registro nem recuperar leases artificialmente: a reconciliação de uma execução
ambígua exige decisão operacional específica, fora do botão de atualização.

### Recuperação assistida de exportação de inventário interrompida

Só usar o comando abaixo após instalar uma revisão que o contenha.
Ele não é executado pelo status, pelo atualizador nem
automaticamente na inicialização. Não há expiração por tempo de inatividade.

Um incidente confirmou esta sequência: uma exportação HTTP de inventário ficou
registrada, o processo/container da API terminou, a API reiniciou, mas o registro
continuou bloqueando `ERROR_PAUSED`. O reconhecimento normal usa o UUID do
processo original; o processo novo não pode reconhecer trabalho alheio. Além
disso, o exportador HTTP legado monta o CSV inteiro em memória antes de responder.
Esse caminho é um candidato à pressão de memória, mas o registro órfão sozinho
não prova a causa de um OOM nem atribui todo o consumo ao discovery.

Antes da recuperação, o operador precisa comprovar que o **container dono da
exportação** reiniciou depois do início da operação e que o processo antigo não
existe mais. Conferir `podman inspect`/eventos/logs e a topologia real: uma API
adicional em outro container/host invalida a suposição de dono único. Banco sem
consultas ativas, heartbeat vencido ou duração longa NÃO comprovam morte. O
`process_id` da tabela é um UUID, não um PID do Linux.

Usar o status para obter os IDs e verificar a manutenção atual. Registrar as
evidências e substituir os quatro valores abaixo, usando o instante de reinício
com fuso em ISO 8601 (por exemplo `2026-12-07T06:57:35.684744Z`):

```bash
sudo podman exec raijin-app env PYTHONPATH=/app python3 scripts/maintenance-control.py recover-http-export \
  --execution-id ID_DA_MANUTENCAO \
  --operation-id ID_DA_OPERACAO \
  --process-id UUID_DO_PROCESSO_ANTIGO \
  --owner-restarted-at INSTANTE_COMPROVADO_DO_REINICIO
```

Sem `--confirm`, apenas valida e retorna a prévia JSON. Revisar e guardar a saída;
repetir exatamente o comando com `--confirm` para reconhecer o registro. Guardar
também a saída final com a evidência original. O instante passado é uma
**atestação do operador**, não uma inspeção automática do host feita pelo CLI.

A validação/transação exige a mesma manutenção ativa em `ERROR_PAUSED`,
`PAUSED_AFTER_UPDATE` ou `QUIESCENT`, os cinco executores `HELD` na geração atual,
nenhuma tarefa/discovery `RUNNING` nem transferência `LEASED`, IDs exatos e uma
operação anterior ao reinício. Recusa um dono ainda registrado nos participantes,
geração futura e qualquer componente diferente de
`HTTP GET /api/sources/{source_id}/inventory.csv`. Não recupera workers, restores,
chamadas cloud, outras exportações ou operações ambíguas. PostgreSQL usa timeout
de lock de 3 s e de instrução de 5 s. Uma falha faz rollback, sem limpar o bloqueio.

A confirmação remove **somente esse registro de admissão**, preservando filas,
waves, checkpoints, políticas, evidência da atualização e a própria manutenção.
Não equivale a sucesso do CSV nem da atualização. Não é um `resume --force`.
Depois, atualizar o estado na UI e revisar os demais bloqueios. Só encerrar a
manutenção após validar memória disponível, proteções de recursos e o trabalho
que será retomado. A recuperação do registro não corrige o exportador legado nem
instala limites de memória/CPU; não repetir uma varredura grande por causa dela.

Validação local desta recuperação: 58 testes passaram em SQLite/PostgreSQL,
incluindo prévia e confirmação pelo CLI, preservação de políticas/backlog,
rollback após falha, recusa de dono vivo e mudança concorrente para `UPDATING`.
Outros quatro testes existentes da barreira PostgreSQL passaram na base `main`. Isso não
substitui homologação do procedimento na VM nem é aceite das proteções de OOM.

## Rollback e limites

O marker root-owned `maintenance-protocol-required` e o preflight instalado fora
do checkout impedem startup automático de revisão sem protocolo 1. Não remover
essa proteção, não editar manifestos e não fazer downgrade destrutivo do schema.
Rollback para uma versão anterior ao schema 19 pode exigir recuperação manual:
instalar revisão compatível/corretiva mantendo o banco e a barreira, não iniciar
workers antigos. Um rollback compatível continua em manutenção.

Esta entrega preserva o modelo de domínio e não implanta os resumos persistidos
da console. A prévia evita `COUNT/SUM` sobre inventário/backlog, mas leituras
gerenciais existentes continuam sob o plano separado de desempenho.
