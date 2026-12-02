# Recuperação operacional

Este roteiro recupera o plano de controle local do Raijin: inventário, fontes,
ondas, fila, checkpoints multipart, eventos, duração acumulada do discovery e evidências de integridade. Ele
**não** remove nem altera objetos S3 ou OCI.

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

## Exercício obrigatório antes de produção

Em ambiente de teste, execute um `pg_dump` manual, faça uma alteração inofensiva
na console, restaure o dump e confirme que o inventário, uma wave e o histórico
voltaram ao estado esperado. Registre data, operador, arquivo e resultado.

O exercício de pré-produção de 25/09/2026 restaurou o dump
`migration-20260925T122710Z.dump`, confirmou os 9.317 objetos da source ativa
como `TRANSFERRED` e recuperou a API saudável. O ensaio também detectou e
corrigiu os casos de schema evoluído e de writers previamente parados.
