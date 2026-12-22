# Automation — agenda e publicação do CSV executivo

## Report Executivo - Export (schema 123)

O botão **Automation** abre a seção de configurações independentes. Cada linha
mostra LED e texto de ativação, nome, agendamento amigável, fuso, próxima execução,
**Última execução** e menu **…**
com **Editar**, **Deletar**, **Export** e **Ativar/Desativar**. O botão acima da
lista abre o mesmo formulário utilizado na edição.

As células ficam alinhadas à esquerda e centralizadas na vertical. A agenda é
descrita pelo mesmo parser que a executa: `0 * * * *` significa **Executar a cada
1 hora**, enquanto `0 1 * * *` significa **Executar todos os dias à 01:00**.
Listas, intervalos, meses e a semântica OR entre dia do mês/dia da semana são
preservados no texto. `*/45` nos minutos é descrito como minutos 00 e 45 de cada
hora, nunca como um intervalo constante de 45 minutos. O cron salvo não muda.

A última execução distingue preparação, espera de envio, envio em andamento,
sucesso, falha e substituição por edição. Mostra horários no fuso da configuração,
progresso por projeto e, quando presentes, código, HTTP, request ID e próxima
tentativa. Sucesso na geração local não é apresentado como envio confirmado à OCI.
Uma configuração ainda não executada informa isso explicitamente. A lista mantém
a atualização automática e o download do último CSV disponível.

No formulário, defina nome da configuração e do CSV, adicione os projetos pelo
combobox e configure os cinco campos do cron. Remover um projeto da lista o
devolve ao seletor. Projetos arquivados podem ser escolhidos explicitamente.
Criação e edição usam o mesmo layout: título central, ativação e LED no canto
superior direito, quatro dados gerais no topo, projetos à esquerda, cinco campos
da agenda ao centro e próximas execuções em lista à direita. A PAR ocupa a faixa
inferior, com remoção ao lado do campo. Os projetos são retirados por um **×**
vermelho à esquerda de cada nome. Em telas estreitas as seções se empilham.

Os combos oferecem valores individuais, sem atalhos de frequência ou grupos de
dias; as opções gerais “Todos…” permanecem. Meses aparecem como **01 - Janeiro**
até **12 - Dezembro**. Ao editar uma agenda antiga com expressão composta, o valor
existente é mantido como “agenda atual”, sem oferecer novos atalhos nem alterar o
cron ao salvar outros campos. Esse valor temporário não passa para novos cadastros.

Os padrões são agenda desativada, `0 * * * *` e `America/Sao_Paulo`; o intervalo
mínimo continua sendo 15 minutos. Horários perdidos são condensados em uma única
execução, sem reproduzir todos os horários anteriores.

Cada configuração gera **um único CSV**, com `PROJECT_ID` e `PROJECT_NAME`
seguidos das 14 colunas v2 existentes. O formato manual por projeto e a agenda
anterior continuam inalterados. Impedimentos por source continuam isolados,
com situação/motivo e números desconhecidos em branco. Projetos cujo primeiro
resumo ainda não foi publicado aguardam a preparação; outras configurações
continuam progredindo. O arquivo anterior só é substituído após gerar a nova
versão completa. A validade mínima global (padrão 10 minutos, configurável) é
respeitada também para o arquivo combinado. Edições do formulário invalidam a
cópia anterior; apenas ativar/desativar ou remover a PAR preserva o CSV local.

**Export** funciona com a agenda desativada e disponibiliza download local.
Se houver PAR configurada, também envia o mesmo arquivo para a OCI. A agenda
não pode ser ativada sem PAR. A PAR é criptografada, nunca retorna na API e não
fica no armazenamento do navegador. Removê-la exige confirmação e desativa a
agenda, preservando cron e projetos. A remoção local **não revoga** a credencial
remota: para isso use a OCI. É possível cadastrar uma nova PAR no mesmo modal.

O destino é `<prefixo>/report/<arquivo-normalizado>.csv`, sem sufixo de versão.
Nome, bucket e prefixo identificam o destino; duas configurações não podem
disputar esse mesmo objeto, mesmo usando tokens PAR diferentes. Renomear ou
deletar a configuração não apaga objetos antigos. Versionamento/retenção do
bucket permanecem sob controle da OCI.

Limites explícitos: 16 configurações, 500 projetos por configuração, 5.000 no
catálogo do seletor, 8 MiB/100.000 linhas por arquivo e 32 recibos por configuração.
Há no máximo um pedido ativo por configuração. Os corpos persistidos atuais e
os fragmentos em construção consomem, juntos, no máximo 256 MiB lógicos; não há
histórico de corpos CSV. Apenas o consumidor do controlador lê os resumos já
publicados, um projeto por turno; não cria outro consolidador nem varre objetos.
Listar configurações não carrega os corpos CSV.
O bundle inclui recibos de execução, checkpoints, agenda e IDs dos projetos
selecionados, sem corpos CSV, prefixos de destino nem PAR, mesmo criptografada.

O publicador compartilha a exclusão mútua e as barreiras de manutenção existentes.
Nenhuma transação fica aberta durante HTTP. São até três tentativas com espera
crescente (60 e 300 segundos); após resultado ambíguo na terceira, há somente
reconciliação HEAD, nunca um quarto PUT. O envio usa condições ETag e sequência
para evitar sobrescrever versões mais novas. Edição/exclusão/remoção de PAR são
recusadas enquanto há envio ativo. Um recibo órfão sem operação ativa pode ser
reconciliado automaticamente; uma operação ainda registrada exige a recuperação
protegida `recover-csv-publication`, com comprovação de reinício do controlador.

A migração 123 é aditiva: cria tabelas vazias, não agenda exports nem altera a
agenda anterior. Esta permanece acessível por **Revisar automação anterior**;
se estiver ativada, a nova tela avisa explicitamente para evitar envios duplos.

## Automação anterior preservada

Entrega técnica de 08/12/2026, schema 121. Complementa o
[CSV manual e validade mínima](executive-csv-automatic.md). A revisão de08/12
adota o CSV v2 de14 colunas no mesmo pipeline, com impedimentos isolados por
source, sem alterar o controle de acesso ou habilitar a agenda automaticamente.

## Configuração e uso

Em **Configurações → Automation → Exportação do Resumo Executivo**, ADMIN e OPERATOR podem:

1. Cadastrar uma PAR de bucket/prefixo com leitura, criação e sobrescrita. É uma
   credencial separada da PAR dos bundles; depois de salva, a URL não é retornada.
2. Definir o prefixo, cron numérico de cinco campos e fuso IANA. O formulário
   mostra a prévia antes de salvar. Padrões: `0 * * * *`, `America/Sao_Paulo`,
   prefixo `raijin`, projetos arquivados incluídos e **agenda desativada**.
3. Salvar e habilitar a agenda somente quando desejar. O intervalo mínimo é de
   15 minutos. **Sem PAR não é possível habilitar/executar a agenda.**
4. Usar **Publicar CSVs agora** para um ciclo explícito, mesmo com cron
   desativado. Essa ação gera/reutiliza o CSV e envia; não é o download manual.
5. Usar **Testar leitura e sobrescrita da PAR** somente após confirmar a escrita:
   o teste cria e sobrescreve `<prefixo>/report/_raijin-access-test.csv`.

Editar cron/prefixo não inicia trabalho. Cadastrar a PAR preserva edições ainda
não salvas, mas publicar/testar exige salvar o formulário primeiro. O cron e o
fuso não são alterados implicitamente pelo cadastro/remoção da PAR. Remover a
PAR exige confirmação e remove apenas o segredo local: não revoga a PAR OCI,
não altera IAM e não apaga objetos. Uma requisição externa já iniciada pode
concluir; os próximos envios são barrados pela revisão da configuração.

O modal mostra geração e envio separadamente, últimas tentativas/sucesso,
referência dos dados, duração, próxima tentativa, HTTP e Request ID. Estado de
um sucesso de configuração anterior é identificado. São até 50 projetos por
página; abrir/atualizar a tela não lê CSVs/inventários nem acessa a nuvem.

**Exportar CSV** no projeto permanece independente de agenda/PAR. Ambos usam o
mesmo artefato completo persistido no PostgreSQL e os mesmos bytes. A validade
mínima global continua configurável no modal do CSV, padrão10 minutos desde o
schema122 (configurações personalizadas preservadas). A agenda não ignora esse
prazo: se ele for aumentado, pode reutilizar o arquivo entre execuções.

## Nome fixo e retenção

O destino é `<prefixo>/report/<nome-normalizado>-report.csv`, sem data ou pastas
extras. Na primeira solicitação, o nome é normalizado para ASCII minúsculo,
acentos removidos e separadores convertidos em hífen. O nome reservado por ID de
projeto é estável inclusive após renomear o projeto; não acrescentamos IDs nem
geramos arquivos históricos. Colisões de nomes são bloqueadas e identificadas,
sem sobrescrever o arquivo de outro projeto. Um projeto sem nome normalizável
também fica bloqueado, sem impedir os demais.

Cada publicação sobrescreve a mesma chave. Uma mudança explícita de
prefixo/bucket passa a usar outro destino; não apagamos o destino anterior.
Versionamento/retenção já impostos pelo bucket OCI não são desligados: uma
chave lógica única não promete remover versões mantidas pelo provedor.

O PostgreSQL conserva apenas o corpo CSV executivo atual por projeto, conforme
a quota/retenção do fluxo manual. A automação armazena referências, não outra
cópia do corpo: até 5.000 projetos e 32 recibos recentes de ciclo. Há uma linha
de trabalho e um registro de nome estável por projeto. Projetos arquivados são
incluídos por padrão e podem ser excluídos explicitamente na configuração.

## Execução, recursos e falhas

- O mesmo controlador alterna turnos de Root, CSV manual, metadados da agenda e
  publicação. Não há segundo consolidador, novo inventário ou worker paralelo.
  A admissão por pressão de recursos continua valendo para todos os turnos.
- Migração 121 cria somente quatro tabelas pequenas e configuração inativa,
  sem PAR. Não inicia backfill, captura, cron nem upload. A imagem declara
  `tzdata` para garantir o fuso IANA independentemente do fuso do host.
- Um ciclo enumera até 16 projetos/turno, com limite de tempo de 1s para esse
  lote. Processa geração/envio sequencialmente; erros são isolados por projeto.
- Horários perdidos viram uma única execução presente. Não há avalanche após
  reinício. UTC é persistido; o modal usa o fuso configurado, com fallback UTC
  explícito se o navegador não reconhecer um alias IANA.
- A geração usa a disponibilidade **do projeto**, não a baseline global. Uma
  source bloqueada/em preparação não retém as demais: o CSV inclui sua linha,
  situação/motivo e números desconhecidos em branco. Pode
  aguardar a preparação inicial por mais de 15 minutos; o ciclo tem prazo de
  24h, sem reiniciar checkpoints. Corpo incompleto ou produtor globalmente
  desatualizado não é publicado como novo; o arquivo remoto anterior não é
  apagado em caso de falha. Relatório parcial explicitamente identificado não
  significa corpo truncado: todas as sources continuam representadas.
- Até três tentativas de envio, com esperas de 60s e 300s. Um novo ciclo permite
  tentar novamente após corrigir acesso/PAR. Sem PAR, a agenda fica bloqueada,
  em vez de repetir falhas de envio. O cron armazenado permanece intacto.
- Lock de sessão PostgreSQL e sequência por projeto impedem dois publicadores
  locais. HEAD valida sequência/hash; PUT usa `If-Match`/`If-None-Match` e
  Content-MD5. Uma sequência remota mais nova nunca é sobrescrita à força.
  O ETag é opaco e recebido do OCI, nunca derivado do MD5 do arquivo.
- Uma resposta ambígua é reconciliada com HEAD. Após a terceira tentativa, uma
  recuperação tem somente HEAD, sem um quarto PUT. O objeto recebe metadados
  `raijin-sequence`, `raijin-sha256` e `raijin-data-as-of` para rastreabilidade.
- Cada chamada roda em filho Linux limitado, sem credenciais de banco em argv
  ou ambiente. Timeout total: HEAD 6s e PUT 12s. Em expiração, o filho é morto e
  aguardado; ele também recebe SIGKILL se o controlador morrer. TLS é validado,
  DNS é fixado em IPs públicos e redirects não são seguidos. Somente endpoints
  comerciais nativos `objectstorage.<região>.oraclecloud.com` são aceitos.
- Erros/respostas não retornam a URL PAR, texto do provedor ou segredo cifrado.
  Comandos exigem ADMIN ou OPERATOR + CSRF, corpos limitados e confirmações explícitas; o teste
  não é disparado por abertura, refresh, cadastro ou download manual.

## Manutenção e recuperação

Todos os turnos entram na barreira existente. Upload usa a operação
`executive-csv-publication`: a atualização não avança enquanto ela estiver em
curso, mesmo que o executor principal já tenha confirmado HELD. Não se mantém
transação/lock de linha de banco aberto durante a rede; apenas o lock de sessão
e a operação admitida. O fechamento do controlador aguarda o término do turno.

Se a operação sumiu e o lock do publicador está livre, o próximo turno pode
reconciliar o trabalho. **Idade/heartbeat não comprovam morte do dono.** Depois
de queda brusca que deixou operação registrada, há recuperação protegida por
CLI, com preview antes de `--confirm`:

```bash
sudo podman exec raijin-app env PYTHONPATH=/app python3 scripts/maintenance-control.py recover-csv-publication \
  --execution-id <manutencao-id> --operation-id <operacao-id> --process-id <processo-antigo-id> \
  --owner-restarted-at '<reinicio-comprovado-do-controlador-ISO8601-com-fuso>'
```

Exige a mesma manutenção ativa em estado recuperável, executores em HELD da
geração atual, ausência de tarefas/leases ativos, lock livre, dono antigo fora
dos participantes e reinício posterior à operação. A confirmação audita a
ação, mantém a manutenção e deixa o envio pendente para HEAD/reconciliação. Não
libera a manutenção, não declara upload concluído e não faz chamada OCI.

## APIs e referências

ADMIN ou OPERATOR: GET `/api/admin/executive-automation` (estado paginado) e
`/preview?cron=...&timezone=...`; POST `/settings`, `/par`, `/par/remove`, `/run`
e `/test`. Revisão otimista evita usar configuração antiga. Pedidos de execução
têm chave idempotente; resposta perdida não precisa gerar outro envio.

Permissões de leitura/criação/sobrescrita e uso de PAR por prefixo seguem a
[documentação OCI de PAR](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/usingpreauthenticatedrequests.htm).
As condições de envio e checksums seguem
[PutObject](https://docs.oracle.com/en-us/iaas/tools/python/latest/api/object_storage/client/oci.object_storage.ObjectStorageClient.html)
e o [controle otimista por ETag](https://docs.oracle.com/en-us/iaas/Content/API/Concepts/usingapi.htm).
A [documentação de criação do bucket](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/managingbuckets_topic-To_create_a_bucket.htm)
explica a opção de versionamento, que esta automação não altera.

## Validação técnica — 08/12/2026

962 casos distintos aprovados nos recortes selecionados, sem falhas ou skips
finais:

- 98 de cron, transporte isolado, publicação, HTTP/ADMIN/CSRF e recuperação,
  mais 2 do limite de recibos, em SQLite/PostgreSQL quando aplicável;
- 12 de integração/migração e produtor real: projeto pequeno publica durante
  baseline global incompleta, e o download manual recebe exatamente os mesmos
  bytes do envio simulado;
- 713 de regressões do serializador, artefatos, preparação automática,
  controlador, resumo executivo, frontend e recuperação de manutenção;
- 20 de Chromium, cobrindo Automation e o fluxo manual;
- 84 de migração, incluindo convergência da main24 sem reescrever recibos,
  auditoria ou domínio, e 33 de readiness da atualização segura.

Evidências locais: `/tmp/raijin-agenda-{backend-accepted,cycle-cap,integration,regressions,browser-final,schema,update-readiness}.xml`.
Repetições de casos não são somadas. As falhas intermediárias foram corrigidas
na instrumentação: o helper precisava reconhecer um recibo já READY
pelo cache e o seletor de status passou a distinguir a prévia do cron da mensagem
do comando. Os recortes finais correspondentes passaram. Depreciações existentes
de eventos FastAPI permanecem não bloqueantes.

Transporte OCI simulado, incluindo PUT antigo atrasado sobre bytes idênticos,
ETag opaco, terceira tentativa ambígua sem quarto PUT, erro isolado por projeto,
troca/remoção da PAR entre HEAD e PUT, lock ativo e retomada protegida. O ensaio
real do produtor usa inventário de outro projeto com 20.000 registros, não um
benchmark físico de milhões. Não é execução de toda a suíte nem aceite global
da refatoração; não foi feito build da imagem nesta rodada.

Publicação de código não configura PAR, habilita cron, atualiza VM nem executa
ensaio OCI. O aceite operacional, os custos/planos SQL no ambiente e o teste de
reboot em homologação/produção continuam dependendo de janela e autorização
próprias. A instalação deve aplicar o schema 121 antes de iniciar o runtime.
