# Manutenção e atualização segura

Protocolo 1, schema 19. O rollout na VM exige janela e acompanhamento do operador;
testes locais não substituem essa validação. Não executar novos restores para
testar a atualização. O plano e as evidências estão em
[plano concluído](../operacional/plan/ok/plan-ok-maintenance-mode-and-safe-updates.md).

Os limites da API aplicados pelo launcher e a verificação obrigatória de cgroups
estão descritos em [proteção de memória da console](console-memory-protection.md).
Eles exigem controladores disponíveis no host e não substituem a drenagem segura.

## Coordenação sem fila global entre trabalhos normais

A admissão/finalização de operações e as cercas de reserva dos workers usam
`SELECT ... FOR SHARE` no singleton de manutenção. Trabalhos normais podem
coexistir, inclusive enquanto outra reserva consulta o domínio. Entrar, marcar
ou encerrar manutenção continua usando `FOR UPDATE`, incompatível com essas
cercas: a ativação aguarda o commit/rollback das admissões anteriores, e as
seguintes releem `active`/geração antes de admitir trabalho. Não trocar por
`FOR KEY SHARE`, que permitiria alterações não chave de `active`/geração.

O helper mantém exclusividade por padrão para chamadores administrativos;
somente cercas que não alteram o controle solicitam compartilhamento explícito.
A inicialização concorrente dos participantes usa upsert atômico. A guarda
existente da tabela de histórico é preservada; se faltar evidência durável ou
o singleton sumir após uma manutenção, continua sendo erro, nunca recriação
silenciosa em NORMAL.

Consultar status em NORMAL apenas lê o controle, sem travá-lo durante as
inspeções de backlog. Uma resposta iniciada antes de outra sessão entrar em
manutenção pode estar desatualizada; com `active=false` ela nunca atesta repouso
nem autoriza processamento. A admissão efetiva consulta sua própria cerca. Em
manutenção ativa, a inspeção/reconciliação e a transição para QUIESCENT continuam
serializadas e exigem as mesmas evidências de operações, executores e leases.

Motivação observada no bundle `20261209T065241Z-542322a7a3e6`: revisão `741b94d`,
seis janelas depois da liberação, 445,69 s de parede, 334,50 s em admissão/finalização,
79,85 s em processamento e 30,80 s entre ciclos. A espera de coordenação consumia
75% da janela, sem OOM ou saturação global de CPU nas amostras. Esses números descrevem a
versão ANTERIOR a esta correção, não um ganho medido depois dela. As métricas
`console preparation telemetry` permanecem sem mudança para comparar após
atualização controlada e liberação manual da manutenção.

Na comparação, usar janelas posteriores à liberação e deduplicar a mesma linha
coletada do contêiner e do journal do host. `processed` conta entidades do Root,
não exclusivamente arquivos. Os contadores de vazão por source atravessam
atualizações/checkpoints e podem conter esperas anteriores; comparar deltas de
capturas com a mesma origem da medição, não atribuir toda a média acumulada à
revisão nova. Turnos pulados por lock de source continuam evidenciados à parte.

Nenhum timeout foi removido/aumentado, nem limite de entidades, CPU ou memória.
Operações órfãs de workers não expiram automaticamente, e o protocolo comprovado
de recuperação dos snapshots de inventário permanece inalterado. A barreira
ainda pode aguardar trabalho realmente ativo: a correção remove a serialização
desnecessária entre operações normais, não ignora evidências de execução.

Validação local final: **170 casos distintos aprovados, sem skips/falhas**,
em quatro recortes: 47 de barreira/concorrência/retomada, 17 de snapshots e HTTP,
58 de turnos executivos/telemetria/claims/drenagens, 48 de Chromium. Não é suíte
integral, teste cloud ou aceite operacional. Os relatórios são, respectivamente,
`/tmp/raijin-maintenance-shared-fences-final.xml`,
`/tmp/raijin-maintenance-shared-final-fences-http.xml`,
`/tmp/raijin-maintenance-shared-final-neighbors.xml` e
`/tmp/raijin-maintenance-shared-browser.xml`.

A prova PostgreSQL inclui entrada aguardando commit compartilhado, admissão
aguardando uma ativação exclusiva, recusa de snapshot antigo, bloqueio até para
UPDATE não chave, quatro inicializações simultâneas, histórico ausente, status
lento concorrendo com a entrada e o Root real concluindo/confirmando trabalho
com outra reserva aberta. Depois de `active=true`, o Root não altera o ledger.
Operações estrangeiras/sem comprovação continuam bloqueando repouso. A primeira
fixture Root assumia incorretamente que o primeiro turno já alcançaria objetos;
foi corrigida para percorrer os catálogos iniciais e substituída pela confirmação.
As instruções de teste exigem `RAIJIN_TEST_POSTGRES_URL` apontando apenas para
`maintenance_test` em loopback; os testes recusam outro destino.

## Retenção automática de imagens — sem adotar o backlog

A retenção roda exclusivamente após `SUCCEEDED`, depois da validação do runtime,
no mesmo lock do atualizador. Não roda em `FAILED`, `ROLLED_BACK`, `REJECTED`,
boot comum ou timer próprio. Não encerra a manutenção, não toca em backups,
PostgreSQL/WAL, volumes, containers ou checkpoints. Falha da limpeza gera aviso,
sem converter uma atualização saudável em falha ou rollback.

O bootstrap instala o helper root-owned `/usr/local/sbin/raijin-image-retention`.
Na primeira atualização **subsequente** com o novo atualizador, `prepare`
registra todos os IDs preexistentes, inclusive intermediários, como baseline
excluído permanentemente da limpeza automática. O acúmulo já existente será
tratado manualmente com o operador; instalar este recurso NÃO libera os
135,4GB estimados no levantamento de09/12. A estimativa do Podman não garante
espaço efetivamente recuperável, pois há camadas compartilhadas.

Somente novas imagens `localhost/raijin-data-migration:<SHA40>`, identificadas
pelos labels `io.raijin.image-retention=1` e `io.raijin.revision=<SHA40>`, podem
entrar no gerenciamento. Pais intermediários novos e sem tag entram apenas com
prova de pertencimento à árvore de uma dessas imagens; seu ownership é salvo
antes de remover a imagem-filha, permitindo continuar a limpeza em outro turno.
Pais do baseline, imagens sem identificação e aliases de outros repositórios
nunca são adotados. Não há `system prune`, `image prune`, `--all` de exclusão ou
`--force`.

São preservados todos os containers, inclusive parados e externos ao Raijin,
a revisão validada atual e as duas anteriores **por componente**, a candidata
da atualização e toda a ancestralidade dessas imagens. Outros filhos/aliases
também protegem seus pais. Atualizações seletivas de web não descartam os
rollbacks de workers antigos. O histórico é construído a partir das imagens
realmente substituídas e validadas, não da data de criação das tags; revisões
anteriores à ativação continuam protegidas pelo baseline manual.

O estado privado fica em `/var/lib/raijin-data-migration/image-retention/`,
0700/root, sem montagem nos containers. JSON é escrito atomicamente, com fsync;
arquivo ausente/incompatível, symlink, permissões inseguras, metadados incompletos
ou perda do contexto da atualização bloqueiam a limpeza. O fd9 herdado mantém
o lock do atualizador inclusive durante reinício completo. O helper não libera
esse lock do processo pai. Cada remoção revalida containers, referências,
ownership, pais e ID; usa referência exata ou ID completo do pai comprovado,
sempre com `podman image rm --no-prune`, sem força. A opção é necessária porque
o comando comum pode remover pais implicitamente; ver a
[documentação oficial do Podman](https://docs.podman.io/en/v4.4/markdown/podman-rmi.1.html).
Sem suporte a `--no-prune`, a coleta registra `PODMAN_NO_PRUNE_UNSUPPORTED` e
não remove nada. O operador confirmou esse suporte na VM em09/12.

Limites por rodada: inventário de até10.000 imagens/1024 containers, JSON privado
de até2MiB, árvore gerenciada de até128 níveis,20 remoções,45s de orçamento
cooperativo e timeout externo de60s
(mais5s para encerramento). Cada chamada Podman tem até10s ou o saldo restante.
Trabalho excedente permanece registrado para outra atualização bem-sucedida.
Nenhum timer de limpeza pesada é adicionado.

Política opcional no arquivo root-owned `/etc/raijin-data-migration/update.env`:

```bash
RAIJIN_IMAGE_RETENTION_ENABLED=true
RAIJIN_IMAGE_RETENTION_KEEP_PREVIOUS=2
```

O padrão é ativo e duas anteriores; o número aceita2–10, nunca menos de duas.
`false` suspende novas rodadas, sem apagar estado ou mudar o runtime. Configuração
inválida falha fechada. `prepare` não remove imagens; `success` é uma operação
interna do atualizador, não um comando de limpeza manual a ser executado fora
do fluxo validado. Para consulta sem Podman, DB ou mutação:

```bash
sudo /usr/local/sbin/raijin-image-retention status
```

O resumo allowlisted também sai em `host-status.json.runtime_image_retention`
nos bundles: estado, timestamp, motivo seguro e contadores de candidatos,
removidos e adiados, sem credenciais ou inventário completo. Relatório privado:
`image-retention/report.json`; pins/baseline/ownership em `state.json`.

Validação local:188 casos selecionados aprovados, sem skips/falhas finais,
incluindo baseline de2306 imagens, rollback por componente, pais intermediários,
retomada limitada de pais órfãos novos, aliases/filhos externos, mudança de
container entre leituras, limites/erros do Podman, fd9 herdado, corrupção/symlink,
gates do atualizador e limites de recursos. O recorte principal tem155 casos;
outros33 confirmam a prontidão HTTP da atualização, inclusive prova PostgreSQL
em transação read-only. JUnit local: `/tmp/raijin-image-retention-complete.xml`
e `/tmp/raijin-image-retention-readiness.xml`. Não são suíte integral ou aceite na
VM. Todos os testes de exclusão usam adaptador inerte; a integração local com
Podman real foi somente leitura de metadados, sem remover imagens/containers.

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

O painel lateral da atualização lista as etapas reconhecidas na ordem do fluxo:
revisão, checkpoints, espaço/dump/catálogo/envio/finalização do backup,
instalação e confirmações de inicialização e prontidão. Os tempos do processo
do host vêm de registros auxiliares vinculados à solicitação (e, no backup, à
execução). Esses registros são melhores esforços: após falha de telemetria ou
interrupção, um item pode ficar sem confirmação; isso não é prova de que foi
ou não executado. Tempos observados apenas pelo navegador são identificados.
Os controles de login, manutenção, migração e integridade continuam usando as
provas próprias, nunca esses registros auxiliares. A primeira atualização que
instalar esta funcionalidade pode usar o host anterior e exibir apenas os
detalhes disponíveis; a instrumentação completa depende da release já estar
instalada antes da próxima atualização. Nenhum desses indicadores substitui um
teste de restauração do backup ou uma validação operacional da plataforma.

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

Após liberar a manutenção, o Raikō::Shin pode recolocar em READY o mesmo
`POLL_RESTORE` legado que falhou com `RestorePollMaintenancePause`. A recuperação
exige wave em RESTORING ou RESTORE_DRAINING, tentativa atual com Batch Job
concluído sem rejeições e ausência de uma etapa de restore que a substitua.
O evento `RESTORE_POLL_MAINTENANCE_RECOVERED` identifica a tarefa e a tentativa.
O Raikō::Sei volta a verificar disponibilidade; isso não cria outro Batch Job.
Conferir o avanço de `waves.last_poll_at` e `waves.availability_head_requests`.
Se a tarefa continuar FAILED, conferir pausas, região, tentativa e evidência de
aceite antes de qualquer intervenção. Não editar leases nem reenviar o restore.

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

O Shin verifica a barreira entre unidades confirmadas de reconciliação,
replanejamento, materialização e liberação por source. O Sei verifica antes
da passagem e entre páginas de disponibilidade já confirmadas, devolvendo a
task apenas se ainda for seu dono. O job externo AWS não é cancelado. Essas
verificações não interrompem SQL ou chamadas AWS em andamento, nem garantem um
prazo máximo: algumas etapas anteriores, relatórios e uma unidade individual
podem continuar demoradas. Não force repouso se um executor ainda estiver ativo.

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

### Inventário CSV direto: memória limitada e reconciliação automática

O incidente de 08/12/2026 deixou uma exportação iniciada às 21:02:21 UTC
registrada após o reinício do `raijin-app` às 21:02:57 UTC (`OOM=true`). A
manutenção posterior esperou esse registro até rejeitar a atualização. O bundle
`raijin-diagnostic-20261208T222234Z-1f5fd5667daf.zip` cobre logs a partir de
21:21:49 UTC: confirma a revisão instalada e o contexto posterior, mas não
contém o instante do OOM. Não é prova de que a exportação foi sua única causa.
O exportador legado, porém, carregava o resultado e o CSV inteiro na memória.

O fallback de `GET /api/sources/{source_id}/inventory.csv` agora:

- Usa um único snapshot PostgreSQL `REPEATABLE READ READ ONLY`, sem reconectar
  nem repetir uma tentativa após perder a conexão.
- Lê somente as colunas do CSV em páginas indexadas de 64 linhas, por chave e
  ID; limita no SQL o transporte de metadados/tags a 65.537 caracteres por célula.
  Uma célula acima de 65.536 é recusada, nunca truncada silenciosamente.
- Escreve em arquivo temporário em disco, não em `StringIO` do inventário todo.
  Só envia cabeçalhos de download depois de concluir o arquivo; informa seu
  tamanho e fecha o arquivo também em desconexão anterior ao primeiro chunk.
- Usa orçamento de preparação e timeout de download de 120 s e limite de
  arquivo de 512 MiB por padrão, SQL a 2 s, espera de lock a 250 ms e
  inatividade de transação a 15 s. Há um preparador por banco e até
  dois arquivos/downloads por processo API. Não há chamadas AWS/OCI.
- Verifica a manutenção entre páginas e antes de publicar. Uma manutenção
  interrompe a preparação com HTTP 423; não entrega CSV parcial. O download
  de um arquivo já pronto não mantém snapshot nem bloqueio de manutenção.

`RAIJIN_INVENTORY_CSV_SECONDS` aceita 1–600 s;
`RAIJIN_INVENTORY_CSV_MAX_BYTES` aceita 1.024–2.147.483.648 bytes. São limites
do fallback direto, não uma ativação da infraestrutura de exportação assíncrona.
Essa infraestrutura, quando explicitamente configurada, mantém prioridade e
seu redirecionamento existente. Exportações de projeto e outros CSVs não são
migrados implicitamente por esta correção.
Os logs `INVENTORY_EXPORT_STARTED`, `INVENTORY_EXPORT_PREPARED`,
`INVENTORY_EXPORT_ABORTED` e `INVENTORY_EXPORT_ACK_PENDING` identificam tentativa,
source, volume/tempo ou falha sem registrar chaves dos objetos nem metadados.

A nova operação possui componente
`HTTP READONLY v1 /api/sources/{source_id}/inventory.csv`. **Antes** de registrá-la,
o exportador mantém um advisory lock transacional próprio, na mesma conexão que
lerá os objetos. Só ele usa esse marcador. Após queda/OOM ou falha de confirmação,
o status de manutenção pode obter esse lock e comprovar que o snapshot terminou.
Nesse caso, remove apenas a operação desse protocolo e grava, na mesma transação,
um evento `HTTP_INVENTORY_EXPORT_RECOVERED`, incluindo os identificadores e a
evidência `readonly-snapshot-transaction-ended`. Não é uma inferência de morte por
tempo, PID reutilizado ou heartbeat. Um snapshot vivo conserva seu bloqueio,
mesmo que seja antigo. Erro na auditoria ou no banco faz rollback da recuperação.

A recuperação não desativa manutenção, não marca atualização como concluída,
não altera pausas, filas, leases ou jobs AWS e não atua durante `UPDATING`.
O atualizador pode continuar sua checagem normal de repouso após a reconciliação.
Registros legados `HTTP GET ...`, workers, protocolos desconhecidos e gerações
futuras nunca são recuperados automaticamente. Para eles continuam valendo as
evidências e o procedimento assistido acima. SQLite de desenvolvimento mantém
o caminho conservador, sem a reconciliação PostgreSQL.

### Diagnóstico disponível durante manutenção e atualização

O fluxo administrativo de logs é independente da admissão de trabalho. Coletar
logs, consultar/baixar a coleta, gerar/enviar o ZIP e cadastrar/renovar a PAR
continuam permitidos em `DRAINING`, `QUIESCENT`, `UPDATING`, `ERROR_PAUSED`,
`PAUSED_AFTER_UPDATE` e estados desconhecidos. Esses endpoints exatos não criam
tokens em `maintenance_operations`; o próprio diagnóstico não deve deixar outro
bloqueio órfão. Nenhum prefixo administrativo genérico é liberado.

Use **Diagnóstico / enviar logs pela PAR** no painel de manutenção ou na tela
bloqueante da atualização. Também é possível abrir diretamente **`/diagnostics`**
no mesmo endereço do Raijin. A página é leve e independente do dashboard, dos
leitores de estatísticas e do acompanhamento normal da atualização. Exige ADMIN,
sessão válida e CSRF nas mutações. Sessão expirada leva ao login dedicado
`/login?diagnostics=1`, preservando MFA e troca obrigatória de senha. Esse caminho
não apaga o acompanhamento da atualização nem desbloqueia a console operacional.
Não há parâmetro de redirecionamento arbitrário.

O botão **Gerar e enviar pela PAR** usa o coletor existente de todos os
componentes/níveis. **Enviar coleta já disponível** permite repetir apenas o
upload após falha de rede ou renovação de PAR, sem coletar tudo novamente. A
validação de período, coleta completa, frescor e PAR continua obrigatória. Um
envio por processo API evita ZIPs/uploads concorrentes; concorrência é informada
como HTTP 409, não como bloqueio de manutenção. Arquivos temporários e a coleta
seguem a regra de limpeza existente: o log só é apagado após confirmação OCI.

Falha em uma coleta opcional do banco não impede o ZIP: cada conjunto tem
rollback independente, timeout SQL de 2 s/lock de 250 ms e marcação explícita de
indisponibilidade, sem substituir informações desconhecidas por zero. O ZIP
inclui `maintenance.json` (leitura direta, sem reconciliar/retomar operações) e
`collection-errors.json`. O manifesto e a resposta indicam `partial` e
`unavailable_datasets`; a interface avisa quando o bundle é parcial. Os logs
coletados continuam completos. Transações de coleta são encerradas antes do
upload para não conservar locks de tabelas durante acesso à PAR.

"Disponível em qualquer estado" não significa funcionamento sem infraestrutura:
a API e o banco de autenticação/configuração precisam responder, o coletor do
host precisa estar operacional, e PAR, rede OCI e espaço temporário devem estar
válidos. Durante o reinício efetivo da API, aguarde sua volta e autentique-se
novamente se necessário. Não se deve desligar autenticação, retirar a manutenção
nem liberar workers para obter diagnóstico.

A cobertura das evidências, limites e uso para OOM, locks, restore, importação
e CSV estão em [Evidências do bundle de diagnóstico](diagnostic-bundle.md).

Validação local desta recuperação: 58 testes passaram em SQLite/PostgreSQL,
incluindo prévia e confirmação pelo CLI, preservação de políticas/backlog,
rollback após falha, recusa de dono vivo e mudança concorrente para `UPDATING`.
Outros cinco testes existentes da barreira PostgreSQL passaram na feature;
quatro foram confirmados separadamente na base `main`. Isso não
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

## Proteções de recursos do discovery — implementação privada, não aceite operacional

Esta seção descreve o pacote da `feature/console-persisted-read-models`, não
uma proteção já instalada na VM. Não repetir o re-discovery grande até concluir
a janela supervisionada e comprovar os limites no host de destino.

O perfil padrão exige pelo menos 8 GiB e calcula tetos por capacidade física.
Percentuais de RAM/CPU: PostgreSQL 28/20; transferência 20/25; API 8/7,5;
controlador 6/5; estatísticas (Raikō::Kei) 4/7,5;
restore, discovery, audit e exportador 4/5 cada; build 8/5.
Mesmo com exportador e build simultâneos, a soma é 90% ou menos. Os 10%
externos aos tetos preservam espaço para OS/SSH; tetos não são reservas de RAM
nem garantia contra pressão de outros programas. Não há fallback ilimitado.
Cada contêiner usa memória+swap iguais, sem swap adicional; Buildah exige uma
diferença positiva e recebe somente 1 MiB extra. O build tem prazo padrão de
1800 s, configurável em `RAIJIN_UPDATE_BUILD_TIMEOUT_SECONDS` entre 30 e7200 s.

O launcher confere os limites efetivos de RAM/swap/CPU nos cgroups do PID
exato após iniciar cada serviço. Se o kernel/runtime não os aplicar, interrompe
somente esse contêiner e recusa continuar. Validar suporte/delegação de CPU,
memória e swap no ambiente Podman, especialmente rootless/cgroup v1; não
suprimir erros nem remover flags para "fazer funcionar". Migrations/CLI usam
o teto da API; o banco recebe teto somente ao ser recriado pelo bootstrap,
nunca uma redução de quota in-place em um PostgreSQL ativo.

Antes do backup, o updater reconfirma a barreira de manutenção, os acks de
repouso e a ausência de discovery RUNNING, além de consultar recursos por
processo local independente da API. Telemetria ausente/pressão recusa a
atualização, preservando manutenção e checkpoints. Repete a checagem de
recursos antes do build e o repouso antes de migração/reinício.

Durante validação, retenção ou backup, o cancelamento é um pedido até o host
publicar `CANCELLED`. O host encerra o dump em andamento pelo identificador
da própria execução e só descarta o arquivo local não publicado após o
processo sair. Se o envio ao OCI já começou, o host aguarda o resultado da
verificação em vez de apagar objetos remotos. O painel informa se o backup
não foi iniciado, foi descartado, foi verificado e preservado, ou ficou sem
confirmação. A instalação não avança após um cancelamento aceito.

Após confirmar cancelamento e verificar a revisão instalada, o banco e a
mesma janela de manutenção, a interface volta à página anterior com a sessão
existente, se válida. A manutenção não é liberada automaticamente. Uma nova
revisão aprovada pode ser instalada nessa janela sem liberar as migrações:
em Configurações → Atualização, verifique atualizações e confirme a instalação.
O host ainda exige checkpoints e rejeita solicitações simultâneas.

A primeira instalação precisa ser supervisionada: um updater antigo não pode
adquirir retroativamente as novas proteções enquanto constrói esta revisão.
Não iniciar a primeira construção com a VM sem memória, nem concorrer com
discovery ainda não retido. Confirmar recuperação do host, backup verificável,
suporte aos controladores, plano compatível de recuperação de schema e só então
seguir a atualização autorizada. Não limpar volumes, recibos ou inventário.

No discovery remoto/S3 Inventory, RAM disponível, swap sob pressão, headroom
do próprio contêiner, carga e I/O wait recente são verificados nos checkpoints.
PSI não é requisito. Pressão/telemetria inválida devolvem o mesmo job a READY
com `RESOURCE_*`, tentativa não consumida e nova avaliação em 30 s. A retomada
exige folga maior (histerese), usa o cursor S3/arquivo já salvo e não cria outro
job. SIGTERM e manutenção devolvem trabalho ao checkpoint; backoff verifica
essas condições pelo menos a cada segundo, fora de chamadas SDK em andamento.
SDK do discovery: conexão 5 s, leitura 20 s, no máximo duas tentativas. Essas
medidas não prometem interrupção instantânea de um pacote de rede já enviado.

Cada commit de ingestão tem no máximo uma página S3 (1000 chaves) ou 1000
linhas de shard. PostgreSQL recebe prazos locais: lock 500 ms, statement 5 s,
idle-in-transaction 60 s. Timeouts SQL recuperáveis pausam o job, sem marcar
conclusão nem avançar cursor. O orçamento cooperativo de escrita é15 s por
lote, verificado também durante merges; statements já enviados continuam sob
seu timeout. O tempo da chamada SDK não consome esse orçamento de escrita.
O manifesto JSON tem orçamento explícito de8 MiB;
shards continuam streaming. O cálculo de capacidade de transferência considera
também o headroom do próprio contêiner, preservando o piso legado do pool; o
teto físico continua sendo a proteção final contra crescimento desse serviço.

Schema109 cria somente recibos vazios de estatísticas. Inventários legados sem
recibo confiável são percorridos uma vez ANTES da listagem, por seek no índice
existente `(source_id, object_key, id)`, até500 linhas físicas por transação,
incluindo revisões antigas antes do filtro. Esse baseline é retomável. Não há
backfill no startup/migração/GET. Se o índice de seek não existir, a operação é
recusada antes da varredura, sem criar um índice grande automaticamente.
Scans seguintes reutilizam o vetor certificado;
inclusões e alterações elegíveis compensam-no na mesma transação do cursor.
Objetos de waves já processadas mantêm tamanho/classe históricos no total.
Conclusão copia o vetor pequeno, sem GROUP BY integral sobre objetos. Outros
escritores numéricos da mesma source são bloqueados enquanto houver job
READY/RUNNING; após cancelamento/conclusão, invalidam o recibo quando necessário.
Importação CSV manual síncrona mantém seu fluxo legado separado; não confundir
esse endpoint explícito com os dois executores protegidos ou com refresh da UI.

Schema110 prepara somente os insumos privados de objetos do bordo: adiciona
`board_cursor`/`board_done` ao controle de preparação existente, sem reabrir o
checkpoint global de fatos. A passagem do ledger aplicado usa a fila/orçamento
do Root; apenas IDs legados atribuídos retornam à outbox normal. Jobs em
preparação cedem posição, erros têm backoff e o cursor sobrevive à interrupção.
O preflight recusa os novos campos receitados ausentes/incompatíveis, sem
recriá-los silenciosamente. Não ativa um leitor, não altera o GET público da
timeline e não libera implantação: tarefas/tentativas, lane/fila/previsões,
paginação e comparação ainda precisam ser conectadas. Essa passagem pode
abranger milhões de entradas; medir o custo e a interferência em F4 antes do
aceite. Manter a publicação somente na feature até nova autorização.

Schema111 acrescenta os dois campos `board_attempt_cursor`/`board_attempt_done`
nesse mesmo controle para preparar datas de tentativas de restore. A inscrição
na fila Root e a resemeadura paginada de waves são somente de metadados, sem
scan de originais na migração. Mantém intactos o cursor de objetos e o
checkpoint global de fatos. O protocolo de captura dos objetos permanece1;
a evolução do DTO privado para2 não solicita outro replay de milhões de
objetos. O novo preflight exige os dois campos após o recibo111 e recusa reparo
silencioso. Publicação somente na feature; o GET público do bordo ainda não
foi migrado nem ativado por essa revisão. Não é autorização de implantação.
Fechamento local111:159 casos distintos aprovados; a variante de plano
exclusiva do PostgreSQL foi não aplicável no SQLite e aprovada no PostgreSQL.
JUnit `/tmp/raijin-flight-metadata-{regression,local-final,plans-exact,migration,main23}.xml`,
com dois heads válidos reutilizados e sobreposição descontada conforme a
documentação dos modelos. Migrações110/111, main23→111 e guardas readonly
aprovados; isso não substitui quotas efetivas, carga representativa ou F4/F5.

Schema112 cria VAZIA a seleção derivada `console_flight_positive_segments`
(IDs/data, sem chaves/corpos), com dois índices próprios; não cria índice no
histórico original. Os campos `board_lane_cursor`/`board_lane_done` e um job
na fila existente permitem replay limitado só dos segmentos. Cursor de objetos,
tentativas, fatos globais, flags e recibos anteriores são preservados. Preflight
exige a família após recibo112, recusando perda de tabela/índice antes de DDL.
GC45 remove a seleção por namespace e preserva políticas/cursores antigos.
DTO privado3 fornece cobertura e candidatos por wave/fila, não uma timeline
pública pronta. Sem fallback ao histórico para suprir preparação.86 casos
distintos aprovados em SQLite/PG, artefatos `raijin-flight-lane-*.xml` e detalhes
na documentação dos modelos. Não habilitar flags ou implantar por esse recibo;
continua restrito à feature e sujeito aos gates operacionais abaixo.

Após112, o kernel privado de união observada e a leitura de até8 segmentos por
unidade reutilizam os índices/packets existentes. Não há nova migração ou
ativação.89 casos distintos locais aprovados (SQLite/PG, comparação original,
Root real e planos); o kernel não é coordenador nem snapshot entre transações.
Publicação pública ainda depende de congelamento/ordenação/EOF e gate próprio,
além de fila/previsões/capacidade/idle. Não habilitar o GET por esse resultado.

Schema113 instala vazios os quatro journals do coordenador da lane observada,
com três índices próprios. Não admite builds, muda quotas ou ativa leitores.
Preflight após recibo113 recusa perda/parcialidade/tipo/índice/predicado alterado
antes de DDL; GC46 traduz só cursores conhecidos da política45. Replay limita-se
a metadados de expiração de segmentos pelo cursor existente, preservando objetos
e tentativas. Célula de cobertura incompleta/inválida bloqueia admissão, sem
produzir uma geração defeituosa durante a primeira preparação.

O build privado usa a fila/orçamento/barreira do Root, conserva primeiras
imagens antes do flush e persiste saída com cursor. Falha de captura aborta só
o artefato; suspensão preserva o progresso. DONE ainda não é timeline pública
nem comprovante de promoção.93 casos distintos locais aprovados em SQLite/PG,
incluindo fila Root real/alteração concorrente, recibos e corrupção, documentados
em `docs/console-persisted-read-models.md`. Sem ativação main/VM. Retenção por
build e integração pública continuam pendentes; não confundir GC de namespace
com esses controles ou com aceitação de reboot/quotas físicas.

Aceite ainda exige: host com controladores efetivos, interrupção/reboot e
retomada, manutenção durante listagem/baseline, cancelamento concorrente,
pressão e recuperação sem loop de falhas, custo/interferência com inventário
representativo, builds com falha/timeout e prova de ausência de filhos órfãos.
O host local de testes recusou o contêiner isolado limitado porque não delega
o controlador CPU; isso comprova a recusa, NÃO a aplicação de quotas. Os ensaios
SQLite/PG e probes sintéticos não substituem esse aceite nem autorizam deploy.
