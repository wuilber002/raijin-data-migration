# Backup em nova tentativa de atualização completa

Apenas o host serializado pode reaproveitar o backup. Não há ação manual de
pular dump. Uma atualização seletiva, um backup diário ou uma restauração
continuam usando o caminho anterior. Não há DDL, extensão ou alteração de WAL.

O primeiro backup normal registra, antes do pg_dump, uma posição de WAL em
backup-control/update-window.json no diretório privado do host. O recibo não
autoriza nada sozinho. É necessário um backup update SUCCEEDED, da última
tentativa FAILED (não rollback, cancelamento ou resultado desconhecido),
mesmos commits de origem e destino, mesma janela e geração em UPDATING,
configuração inalterada e nenhuma operação ou execução concorrente. Uma
nova tentativa que reutiliza não cria um backup fictício: o diário do host
registra BACKUP_REUSED execution=... request=... verified=true. Se também
falhar, a tentativa seguinte fará dump novo, pois o último pedido já não
corresponde ao que criou o backup.

Uma nova solicitação pela interface grava UPDATE_REQUESTED; verificar
atualizações grava UPDATE_CHECK_REQUESTED. Esses eventos de auditoria são
dados persistentes. Se gravados após o recibo, exigem um novo dump, mesmo
com os mesmos commits. O reuso fica restrito ao caso em que o host recebe
uma repetição autorizada sem tais gravações. Não existe repetição automática
nova nem bypass de autenticação. Não contar com economia ao repetir pela UI.

O host lê via pg_waldump do contêiner PostgreSQL 16 o intervalo entre o
recibo e a nova decisão. Verifica outra vez após ler o objeto completo no
OCI com If-Match, tamanho e SHA-256. Não transmite conteúdo do WAL ao OCI.
O intervalo máximo é 64 MiB de WAL e cada decodificação tem limite de 45 s.
A identidade do cluster, reinício, timeline e arquivos de controle precisam
coincidir. Consideram-se efêmeras apenas as gravações nos registros de
manutenção, participantes, execuções de backup e seus índices/TOAST.
Escritas nas demais tabelas, inclusive sessões, mudança de schema, transações
pendentes, WAL reciclado, formato inesperado, falta da ferramenta ou dúvida
na verificação fazem o host voltar ao dump. O caminho normal ainda precisa
terminar com sucesso. Não ajustar retenção de WAL para forçar um acerto.
Mesmo nas tabelas permitidas, mutações desconhecidas são recusadas.
Ambas as verificações devem retornar o mesmo identificador de execução.

A prova se encerra no instante de coleta do último marcador, sob a barreira
de manutenção. Não protege contra um administrador que altere o host ou
grave diretamente após a decisão. O modelo pressupõe o banco dedicado do
Raijin, a barreira ativa e a serialização do host. Não usar para recuperação
de desastre. A verificação não equivale a um teste de restauração.

## Validação local

Integração sobre 05439cb9: 77 testes aprovados, incluindo suporte,
PostgreSQL 16 exclusivo, dump e catálogo reais e OCI em memória.
Os testes cobrem o repasse de janela, revisões e pedido pelo host,
recusa por escrita equivalente a UPDATE_REQUESTED em tabela de auditoria
de teste, operação desconhecida e divergência entre as duas verificações.
O simulador de interrupção após backup observa agora a chamada do dump,
não o número de verificações de repouso.

### Rodada anterior na branch de origem

50 testes passaram no conjunto de reutilização, execução, scripts do host,
ordem do build e suporte. PostgreSQL 16.2 descartável com pg_waldump real:
recusa de alteração de mesmo tamanho, TRUNCATE e escritor simultâneo;
janela real com pg_dump do schema descartável, catálogo conferido com
pg_restore --list e cliente OCI em memória recebendo os bytes do dump.
O pg_waldump encontra o WAL via PGDATA, sem argumento de diretório.
Script com Podman simulado:
reutilização, falhas, alteração durante o GET e caminho seletivo. A primeira
execução sem PYTHONPATH da árvore falhou em dois subprocessos do simulador;
a suíte foi repetida com a raiz explícita. O teste com outro processo
gravando no mesmo cluster recusou a reutilização por escritor concorrente.
A rodada final foi feita em cluster dedicado, com checagem do fim exato
do intervalo e das continuações de registros em páginas de 8 KiB e
segmentos de 16 MiB. Outros formatos exigem backup novo.
Não foi feita atualização na VM.
Antes da promoção, verificar no ambiente de destino disponibilidade e
permissões do pg_waldump, registro da falha anterior e duração do GET.
Não provocar falhas na produção para este ensaio.
