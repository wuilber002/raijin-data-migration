# Backup de atualização: otimização em validação

Esta branch trata apenas do backup normal do workflow de atualização. Ela não
reutiliza backups anteriores e não altera os backups diários ou de restauração.

O upload de atualização usa multipart paralelo, por padrão com quatro
trabalhadores, limitado de 1 a 16 por `RAIJIN_UPDATE_BACKUP_UPLOAD_WORKERS` no
ambiente do script host. Definir `1` desativa o paralelismo. O ajuste deve ser
medido na VM: disco, CPU e rede podem limitar o ganho ou afetar outros serviços.

O arquivo local é lido uma vez para calcular CRC32C e SHA-256. Após upload,
o processo exige ETag, tamanho e `opc-content-crc32c` do OCI obtidos com HEAD
condicionado ao ETag. Falta ou divergência encerra com erro e preserva o dump;
não há fallback silencioso. CRC32C identifica corrupção acidental, não
autentica o objeto contra um agente malicioso. A verificação não substitui um
teste de restauração. O SHA-256 permanece registrado no banco e nos metadados
para recuperação pelas versões anteriores; o CRC32C adicional é comparado com
o valor calculado pelo OCI. Não há nova migração ou alteração de recibos.
Ainda existe uma leitura local anterior ao upload.

A proposta anterior de schema 130 impediria o rollback para a versão 129, pois
o migrador anterior rejeita esquemas mais novos. Esta implementação mantém o
schema 129 e os metadados SHA-256 legados. Ainda é necessário testar o caminho
de rollback completo de serviço; não remover recibos para contorná-lo. Em
transporte simulado, o código de download da main anterior recebeu o objeto
novo e validou seu SHA-256. Um PostgreSQL descartável também executou dump e
restauração completos dos dois formatos. A orquestração do host passou por
26 cenários com comandos simulados, incluindo falha no primeiro start e
rollback; isso não substitui rollback real de serviço. O migrador da revisão
instalada `4c3043b` foi executado após o migrador atual em SQLite e PostgreSQL
isolados, preservando os recibos e um backup novo com SHA-256 registrado.

No SDK Python 2.182.0, o assembler ainda lê cada parte para calcular o CRC32C
e o MD5 antes de transmiti-la; não se deve descrever o fluxo inteiro como uma
única leitura local. A necessidade e o custo dessas passagens adicionais
devem ser medidos antes de substituir a implementação do SDK.
O cálculo local usa `crc32c`, já exigido pelo próprio SDK. Em uma amostra de
256 MiB repetidos em memória neste ambiente, SHA-256 levou 0,289 s e CRC32C
0,019 s; essa amostra não mede disco, rede, outros processos ou a VM.

O comando `pg_restore --list` ainda permanece no fluxo. Ele só verifica a
leitura do índice do arquivo, não todos os dados nem uma restauração completa.
O operador baixou do OCI um backup de atualização existente de 7.100.443.473
bytes, comparou o SHA-256 com o registro do banco e executou o catálogo local:
download com SHA-256 em 42,43 s e catálogo bem-sucedido com tempo de 0 s no
contador de resolução de um segundo. É uma medição, possivelmente aquecida
pelo download, não uma duração exata ou teste de restauração. Nessa amostra,
não há evidência de que retirar a leitura do catálogo traria ganho relevante.
Na verificação posterior do operador, o dump baixado não foi encontrado no
caminho temporário informado; a causa não foi identificada. O PostgreSQL de
produção informou 198 GB e a mesma partição dos contêineres tinha 661 GB livres.
Não se conclui daí que uma restauração desse dump caiba com segurança ou não
afete a transferência: índices, WAL, temporários e concorrência precisam ser
considerados.

O operador depois localizou novamente o dump e o restaurou na VM atual em um
contêiner PostgreSQL isolado, sem rede. O SHA-256 voltou a coincidir com o
registro; a restauração foi concluída em 3.027 s, e consultas básicas retornaram
65 sources, 11.135 tasks, banco restaurado de 127 GB e revisão 129. O contêiner
`raijin-restore-check-20261218183228-3876520` foi preservado. O dump utilizado
era um backup anterior feito pela versão instalada, não um dump gerado por esta
branch. O resultado comprova a restauração e as consultas executadas nesse
ensaio, não uma comparação completa dos dados, o desempenho de produção nem o
rollback completo do serviço após uma atualização com a branch.

Após esse ensaio, a branch foi integrada sem conflitos em uma área isolada
sobre a `main` `dd5312c`. A regressão focada de código e scripts de backup
teve 81 testes aprovados e um ignorado; o cenário PostgreSQL ignorado passou
separadamente em banco descartável. Na validação a integração ainda não estava
instalada na VM e não substitui um ensaio real de rollback do serviço.
Passaram também quatro testes de configuração/migração e 11 contratos HTTP;
estes últimos foram executados fora do sandbox após uma tentativa interrompida.
O log de execução informa `BACKUP_TIMING` para dump, leitura do catálogo e
upload com verificação, em segundos; a última medida agrega checksum, upload
e HEAD, e não identifica esses três custos separadamente. Essas medições só
existem ao executar esta versão do script.
No OCI real, o operador enviou 129 MiB com SDK 2.182.0: o serviço retornou
CRC32C, tamanho e metadados correspondentes, em 1,80 s de upload/commit. Foram
duas partes com até quatro workers; não comprova quatro partes simultâneas nem
performance de um dump real. Em seguida, o operador executou o código exato da
branch em contêiner isolado usando a imagem instalada `4c3043b`: upload e HEAD
foram concluídos em 1,45 s, seguidos de download e validação em 0,88 s; tamanho,
CRC32C e SHA-256 conferiram. Os dois objetos de teste foram preservados. Isso
não é um benchmark de dump real. A perda de processo antes do commit e um upload
de dump real foram posteriormente ensaiados conforme abaixo. Ainda não foram
testadas perda de rede e rollback completo do serviço. Não considerar esses
cenários validados. O operador autorizou a publicação após ser informado dessas
limitações; a primeira atualização real deve ser acompanhada cuidadosamente.

O ensaio opcional `scripts/smoke-update-backup-interruption.py` injeta uma
falha controlada depois do envio de duas partes e antes do commit, pelo próprio
`UploadManager` da branch. Ele verifica a resposta ao abort do ID recém-criado,
ausência de commit e callback de sucesso, preservação local até o fim da
checagem e respostas 404 para objeto e upload. São criados apenas dados de
teste; não se remove objeto existente. Uma falha ao abortar é explicitamente
reportada, e pode deixar um upload incompleto. Não testa perda de processo,
ambiguidade de resposta de `new_upload`, queda de rede ou rollback do serviço.
O operador executou esse ensaio no OCI real com o pacote da revisão `b84f032`
e a imagem instalada `4c3043b`: a falha foi propagada, o abort retornou,
commit e callback de sucesso não ocorreram, e o OCI respondeu 404 tanto para
o objeto quanto para o upload específico. O ensaio terminou em `PASS`. Isso
comprova o caso de exceção controlada, não uma interrupção do processo.

O operador executou também um ensaio com SIGKILL de um processo filho isolado
após o envio de duas partes e antes do commit. O OCI respondeu 404 para o
objeto concluído, confirmou duas partes no multipart e respondeu 404 para o
upload e o objeto após abortar apenas o ID criado pelo teste. O arquivo
sintético foi preservado em `/var/tmp/raijin-crash-check.oqXO6OOp`. O ensaio
usou os módulos verificados da branch e terminou em PASS; não simulou queda de
rede, perda durante uma parte ou rollback completo do serviço.

Em medição operacional separada, com SDK OCI 2.182.0 na imagem instalada
`4c3043b`, um arquivo sintético de 1 GiB foi enviado com partes de 128 MiB:
um worker levou 14,51 s (591,82 Mbps) e quatro workers levaram 4,09 s
(2.099,36 Mbps). Em ambos, ETag, tamanho, CRC32C OCI e metadados conferiram;
a leitura local conjunta SHA-256/CRC32C levou 0,71 s. Os dois objetos de
teste foram preservados em prefixo isolado. A ordem foi fixa (1 depois 4),
sem repetições ou controle de carga/cache, e o comando usou diretamente o
SDK com a política da branch, não o módulo da branch nem um `pg_dump` real.
Os números não garantem a duração do backup ou atualização completos.

O operador também executou os quatro módulos da branch, conferidos por SHA-256,
com o dump existente de 7.100.443.473 bytes no OCI real. Com quatro workers,
hashes locais, upload e HEAD de verificação levaram 33,03 s, média combinada
de 1.719,58 Mbps; SHA-256 e CRC32C conferiram. O objeto de teste foi
preservado em `raijin/throughput-validation/`. O código foi carregado
explicitamente no processo de teste; isso não executa o workflow completo nem
comprova rollback de serviço ou comportamento diante de morte do processo.

Validação local: o SDK OCI 2.182.0 foi exercitado com transporte simulado,
inclusive com duas partes executando simultaneamente. Os formatos SHA-256 e
CRC32C passaram por `pg_dump` e `pg_restore` reais em PostgreSQL descartável,
com transporte OCI em memória. A migração foi ensaiada em SQLite e PostgreSQL
com recibos e registro SHA-256 anteriores preservados. Passaram 72 testes
focados de backup, 21 de configuração/inventário/identidade/recuperação e
dois de concorrência e cercas de manutenção no PostgreSQL isolado. Essas
simulações não substituem os ensaios reais de OCI descritos acima, nem comprovam
desempenho de backup completo ou rollback real de serviço.
