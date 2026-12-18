# Backup de atualização: otimização em validação

Esta branch trata apenas do backup normal do workflow de atualização. Ela não
reutiliza backups anteriores e não altera os backups diários ou de restauração.

O upload de atualização usa multipart paralelo, por padrão com quatro
trabalhadores, limitado de 1 a 16 por `RAIJIN_UPDATE_BACKUP_UPLOAD_WORKERS` no
ambiente do script host. Definir `1` desativa o paralelismo. O ajuste deve ser
medido na VM: disco, CPU e rede podem limitar o ganho ou afetar outros serviços.

O arquivo local é lido uma vez para calcular CRC32C. Após upload,
o processo exige ETag, tamanho e `opc-content-crc32c` do OCI obtidos com HEAD
condicionado ao ETag. Falta ou divergência encerra com erro e preserva o dump;
não há fallback silencioso. CRC32C identifica corrupção acidental, não
autentica o objeto contra um agente malicioso. A verificação não substitui um
teste de restauração. A revisão 130 adiciona evidência CRC32C sem modificar os
registros anteriores; a restauração reconhece backups antigos com SHA-256 e
novos com CRC32C. Ainda existe uma leitura local anterior ao upload. A revisão
deve ser conciliada com outras branches que também usam o número 130 antes de
uma integração; nunca alterar recibos existentes.

Bloqueio de publicação confirmado: a versão anterior chama o migrador na
inicialização e rejeita a revisão 130 como mais nova que a suportada. A
atualização aplica essa revisão antes de reiniciar e, se a nova versão falhar,
o rollback tenta iniciar a versão anterior com o banco já migrado. Assim, o
rollback automático não é seguro nessa transição. Também é necessário garantir
uma ferramenta de recuperação que compreenda o comprovante CRC32C. Não se deve
alterar nem excluir recibos de migração para contornar esse bloqueio.

No SDK Python 2.182.0, o assembler ainda lê cada parte para calcular o CRC32C
e o MD5 antes de transmiti-la; não se deve descrever o fluxo inteiro como uma
única leitura local. A necessidade e o custo dessas passagens adicionais
devem ser medidos antes de substituir a implementação do SDK.
O cálculo local usa `crc32c`, já exigido pelo próprio SDK. Em uma amostra de
256 MiB repetidos em memória neste ambiente, SHA-256 levou 0,289 s e CRC32C
0,019 s; essa amostra não mede disco, rede, outros processos ou a VM.

O comando `pg_restore --list` ainda permanece no fluxo. Ele só verifica a
leitura do índice do arquivo, não todos os dados nem uma restauração completa;
antes de retirá-lo é necessário medir seu custo e avaliar o risco residual.
O log de execução informa `BACKUP_TIMING` para dump, leitura do catálogo e
upload com verificação, em segundos; a última medida agrega checksum, upload
e HEAD, e não identifica esses três custos separadamente. Essas medições só
existem ao executar esta versão do script.
Também faltam ensaios com OCI real, interrupções e medições representativas de
tamanho, disco e concorrência. Não promover esta branch sem essas validações.

Validação local: o SDK OCI 2.182.0 foi exercitado com transporte simulado,
inclusive com duas partes executando simultaneamente. Os formatos SHA-256 e
CRC32C passaram por `pg_dump` e `pg_restore` reais em PostgreSQL descartável,
com transporte OCI em memória. A migração foi ensaiada em SQLite e PostgreSQL
com recibos e registro SHA-256 anteriores preservados. Isso não comprova HEAD,
checksum multipart, rede, desempenho ou rollback no ambiente OCI real.
