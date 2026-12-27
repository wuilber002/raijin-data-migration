# Recuperação operacional

Este roteiro recupera o plano de controle local do Raijin: inventário, fontes,
ondas, fila, checkpoints multipart, eventos, duração acumulada do discovery e evidências de integridade. Ele
**não** remove nem altera objetos S3 ou OCI.

## Reinício manual com identificação

Com o serviço ativo, entre em manutenção, aguarde o repouso e execute na VM:

```bash
sudo python3 /opt/raijin-data-migration/release/scripts/restart-raijin.py --confirm
```

O comando usa a conta de origem do sudo e não libera a manutenção. Valide os
serviços e a fila antes de sair da manutenção. O card no Status informa o tempo
da aplicação web na última coleta e mostra a solicitação no ícone de informação.
Cada partida registra `RAIJIN_STARTED` na auditoria. A comparação entre dois
inícios registrados distingue um novo boot da VM de um reinício da aplicação.
Um comando direto via systemctl ou Podman não fornece o autor ao Raijin.
Origem não confirmada não comprova falha nem reinício não programado.

## Recuperação após reboot ou parada acidental

Para releases com protocolo de manutenção (schema 19), consultar também o
[runbook de manutenção e atualização segura](maintenance-and-safe-update-runbook.md).
Reboot não remove uma manutenção ativa; serviço saudável pode estar corretamente
retido até encerramento manual. Não confundir saúde com autorização para transferir.

1. Conecte-se à VM por SSH e confirme que a porta web continua local.
2. Execute `sudo systemctl start raijin-data-migration.service`.
3. Confirme saúde com `curl -fsS http://127.0.0.1:1604/healthz`.
4. Abra a console pelo túnel SSH e revise **Status → Observabilidade** e a
   fila. Tarefas cujo lease venceu voltam a ser elegíveis; uploads multipart
   consultam as partes OCI já aceitas antes de enviar partes faltantes.
5. Para uma source que falhou em discovery, execute novamente **Run discovery**.
   Se existir checkpoint, o worker continua no `ContinuationToken` salvo, sem
   relistar páginas que já foram confirmadas no PostgreSQL.

Não reprocese uma wave de Archive apenas por causa de reboot: primeiro confira
o relatório da wave e a tentativa Batch preservada.

## Restauração de backup lógico PostgreSQL

Use somente depois de confirmar que o volume de boot ou o banco local não pode
ser recuperado normalmente. A restauração devolve o banco ao instante do backup
e, portanto, pode exigir reconciliação OCI e revisão das tarefas posteriores.

1. Liste backups: `sudo ls -lht /var/lib/raijin-data-migration/backups/`.
2. Registre o arquivo escolhido e a razão da restauração no ticket operacional.
3. Execute, com caminho absoluto:

   ```bash
   sudo raijin-restore-postgres \
     --backup /var/lib/raijin-data-migration/backups/migration-daily-YYYYMMDDTHHMMSSZ.dump \
     --confirm-restore
   ```

Backups produzidos imediatamente antes de uma atualização completa usam o
prefixo `migration-update-`; somente os sete mais recentes desse tipo são
mantidos. Os backups diários usam `migration-daily-` e seguem a retenção por
dias configurada no host.

O comando exige confirmação explícita, aceita somente arquivos do diretório de
backups e cria um backup adicional do estado atual. Ele mantém o PostgreSQL em
execução, interrompe somente os processos capazes de escrever no banco-alvo,
recria exclusivamente esse banco vazio e importa o dump via `stdin`. Os
escritores só são retomados depois de uma importação bem-sucedida; em qualquer
falha permanecem parados para impedir operação sobre estado parcial. Quando os
escritores estavam ativos no início, o utilitário também aguarda `/healthz`
voltar a responder. Se isso não ocorrer, não reenvie restores AWS: investigue
`sudo journalctl -u raijin-data-migration.service -n 200`.

Após a recuperação, execute **Validate OCI destination** nas sources com ondas
concluídas e revise a fila antes de retomar qualquer wave.

## Retentativa seletiva de cópia pela interface

Na lista de waves de uma source, abra **… → Retentar cópia com falha**.
A mesma ação está no relatório da wave. Não use **Reprocessar** como substituto:
essa ação pertence ao fluxo de restore e pode exigir nova autorização AWS.

A prévia lista até 100 itens `FAILED` por página. Selecione os itens elegíveis,
confirme que corrigiu a causa e clique **Desbloquear e retentar cópia**.
Nenhum item vem selecionado inicialmente. A validação do servidor é atômica:
se algum item selecionado mudar desde a prévia, atualize a prévia antes de
confirmar novamente. Operadores precisam de sessão autorizada e CSRF válido
quando a autenticação web estiver habilitada. Manutenção ativa impede a ação.

A ação mantém tentativas, erros anteriores, checkpoints multipart, jobs AWS e
pausas/drenagens anteriores. Recoloca somente as cópias selecionadas em
`READY`/`MULTIPART_RESUME`; `RESTORED` no objeto é o estado interno de
disponibilidade, não um novo pedido de restore. A fila normal fará o despacho
quando as políticas permitirem. Objetos entregues, revisões antigas, reservas
ativas, waves históricas/pausadas e restores expirados ou sem evidência de
validade não são desbloqueados por esta ação. Atualizar evidências e aprovar
outro restore continuam sendo ações separadas, nunca implícitas.

Novas falhas **HTTP 401 do SDK OCI durante a cópia**, após a recuperação do
próprio SDK, recebem no máximo três retentativas duráveis por ciclo, com
intervalos mínimos de **1, 5 e 15 minutos** a partir da falha anterior.
Pausas, manutenção, prioridade e capacidade podem adiar a execução além
desses intervalos. Se a terceira retentativa também falhar, o item passa a
`FAILED` até correção e desbloqueio manual. O contador persiste entre processos,
recálculos de prioridade e reinícios; uma entrega bem-sucedida zera a sequência.
O desbloqueio manual autoriza um novo ciclo limitado. Itens já `FAILED` antes
da atualização não são retomados automaticamente. HTTP 403, falhas de
integridade e outras classes não recebem esta nova política de recuperação.

Eventos auditáveis: `COPY_RETRY_SCHEDULED`, `COPY_RETRY_BLOCKED` e
`SELECTIVE_COPY_RETRY_APPROVED`. A prévia usa apenas informações locais e
**não comprova** que a autenticação ou permissão cloud já foi corrigida.
`HEAD_BUCKET 200` também não comprova autorização para gravar um objeto.

## Exercício obrigatório antes de produção

Em ambiente de teste, execute um `pg_dump` manual, faça uma alteração inofensiva
na console, restaure o dump e confirme que o inventário, uma wave e o histórico
voltaram ao estado esperado. Registre data, operador, arquivo e resultado.

O exercício de pré-produção de 25/09/2026 restaurou o dump
`migration-20260925T122710Z.dump`, confirmou os 9.317 objetos da source ativa
como `TRANSFERRED` e recuperou a API saudável. O ensaio também detectou e
corrigiu os casos de schema evoluído e de writers previamente parados.
