# Configurações de ondas por source

Em **Migrações**, selecione a source e clique em **Configurar onda**.
O botão fica à direita do resumo da source, abaixo de **Resultado final**.
Acima ficam os ícones de objetos, custo (quando habilitado), parar/retomar
transferências e auditoria profunda, nessa ordem. Passe o mouse ou use o foco
do teclado para identificar a ação; a drenagem mantém seus avisos e confirmações.
O modal lista configurações cadastradas, seus parâmetros e as waves criadas.
Use **Nova configuração** para acessar os métodos de criação existentes.
A antiga seção **Criar ondas** não é mais exibida na tela de Migrações;
o formulário existe somente dentro desse modal.

**Cancelar**, Escape, clique fora do modal ou troca de source descartam o
rascunho local: restauram os valores iniciais, limpam os arquivos selecionados,
buffers de importação, prévias e avisos. Respostas de prévias e leituras de
arquivo atrasadas não repopulam a próxima abertura. As configurações já salvas
não são removidas nem alteradas por esse cancelamento. Uma solicitação de
gravação já enviada ao servidor não pode ser desfeita fechando a janela; o
cancelamento fica bloqueado até a confirmação, exceto a troca de contexto da
console, que não interrompe a operação no servidor.

## Coluna Dados

Entre **Configuração** e **Estado**, cada linha mostra **Arquivos** e **Tamanho**
da seleção completa da configuração, não o progresso nem apenas o horizonte
de waves já criadas. Usa os formatadores da console (por exemplo, `16.008` e
`35 TB`, incluindo MB/GB/TB/PB) e mantém as duas linhas alinhadas.

Imports incluem toda a lista aceita, inclusive os objetos ainda sem wave.
Modos finitos novos salvam seus totais no cadastro, junto aos metadados da
configuração; conclusão e edição dos cinco parâmetros não reduzem esses totais.
No pipeline normal, a seleção inclui suas próprias waves e todos os objetos
ainda elegíveis, respeitando prefixo, classe S3 e reservas de outros imports.
Não apresenta um total parcial como se fosse o total da configuração.
Adicionar/remover reservas de import invalida os totais de pipelines normais
ainda abertos, sem mudar parâmetros/revisões ou apagar o histórico fechado.

Configurações sem totais registrados mostram **Calculando seleção total…**.
O navegador solicita o cálculo separadamente, um por vez, sem bloquear o modal
e reaproveitando uma solicitação pendente durante refresh. O resultado fica
salvo no PostgreSQL, sem novo schema, para as próximas leituras. O cálculo não
cria configuração/wave/tarefa e não acessa AWS/OCI. `VIEWER` também pode solicitar
essa atualização de cache, com sessão e CSRF válidos; isso não autoriza edição.
A manutenção bloqueia novos cálculos e acompanha os que já foram admitidos.

O PostgreSQL admite apenas um agregado desse tipo por vez, com lock da source
sem espera e limite de instrução de 15 s. A listagem não calcula a seleção
normal inteira: usa o cache e, para dados legados finitos, agrega somente os
vínculos das configurações da página, com orçamento de 1,5 s. Em falha/timeout,
mantém o modal utilizável e mostra indisponibilidade, nunca zero fictício.
Listas históricas movidas em recuperação não recebem um tamanho inventado
quando não há snapshot original comprovado. Esta validação funcional não é
prova de desempenho de uma source real de milhões de objetos.

Validação local da coluna: 25 testes de seleção/cache em SQLite/PostgreSQL,
51 de ciclo de configurações, quatro HTTP/RBAC/CSRF/manutenção e dois Chromium
(incluindo refresh durante cálculo, formato real e layouts desktop/mobile).
Sem alteração da VM nem chamadas AWS/OCI reais.

## Pipelines contínuos

É possível cadastrar vários pipelines (normais e por import de arquivo) para
o mesmo discovery. A ordem das listas é preservada por source. Por exemplo:

1. Import de 16.008 arquivos.
2. Import de 1.288 outros arquivos.
3. Pipeline normal para os arquivos elegíveis restantes.

A primeira configuração elegível inicia pelo processo normal do controlador.
Entre **imports contínuos**, quando a anterior já atribuiu todos os seus arquivos
a waves e possui validação inicial de restore, a próxima pode ocupar as vagas
livres da source, mesmo que a anterior ainda esteja restaurando ou transferindo.
A primeira aceitação AWS (ou disponibilidade comprovada, para fluxos sem restore)
continua necessária: um erro inicial de controle/IAM não deve gerar uma cascata
de novas tentativas pagas entre listas. O isolamento de validação manual continua
impedindo a passagem até a liberação explícita do operador.

O horizonte é compartilhado por todas as configurações de import da source:
duas waves não concluídas no início, até três após o restore completo da primeira,
sempre com no máximo duas futuras/pendentes de disponibilidade. Até dois slots de
restore são compartilhados, incluindo tarefas de submissão já enfileiradas. Os
limites globais/projeto, os buffers e a proteção de expiração continuam vigentes;
a projeção do estoque também é compartilhada durante a passagem do controlador.
Cadastrar mais configurações não multiplica esses limites.

**Uma wave nunca mistura arquivos de configurações diferentes.** O último grupo
pequeno de uma lista permanece separado do primeiro grupo da seguinte, mesmo
que coubessem juntos no tamanho-alvo. Lista, ordem dos arquivos, configuração de
origem, retenção, tier e estratégia pertencem à wave correspondente. Waves e jobs
AWS existentes não são repacotados nem reenviados por esta mudança.

Pipelines **normais** mantêm a fila por conclusão das transferências; eles não
aderem ao pool de listas importadas. Pausas, falhas e reaprovação de restore de
uma configuração anterior impedem novas admissões à frente. Recuperações mantêm
suas validações conservadoras existentes; não são disparadas automaticamente.
Uma submissão da próxima configuração já enfileirada, mas ainda não iniciada,
também aguarda se surgir esse bloqueio: permanece pronta, sem gastar tentativas.
Polling de jobs aceitos e operações já em execução não são cancelados por isso.
Uma configuração sem waves aguardando vaga continua em fila e pode ser removida;
ativação e primeira wave são gravadas juntas. O modal distingue espera de vaga do
bloqueio/validação em um pipeline. A política usa metadados já existentes, sem
migração de banco, alteração de listas ou varredura do inventário para admitir
uma configuração.

Cadastro não é um modo de rascunho: pode resultar em restore AWS conforme a
programação e as políticas já configuradas.

Validação local desta política em SQLite/PostgreSQL: listas e parâmetros
separados, cauda pequena sem mistura, horizonte compartilhado após reinício,
dois materializadores concorrentes, estoque projetado entre configurações,
limites globais/projeto, pausas, falhas, validação isolada, retenção de submissões
enfileiradas e continuidade do polling. Chromium cobre os novos motivos de espera
no modal, junto às regressões de cadastro, edição e remoção. Nenhuma chamada AWS/OCI
real nem atualização da VM faz parte dessa validação.

Os arquivos de uma lista importada ficam reservados mesmo quando o pipeline
está em fila. Outro import não pode reservar os mesmos objetos; um pipeline
normal deixa essas reservas para seu proprietário. Não é necessário executar
novo discovery apenas para cadastrar o próximo pipeline.

### Cadastro de import: isolamento e conflitos temporários

O cadastro por arquivo bloqueia e valida somente a source selecionada e pode
materializar seu horizonte inicial. Não executa a rotina global de liberação
de restores dentro dessa transação: essa passagem continua pertencendo ao
controlador, após o commit do cadastro. Assim, cadastrar uma configuração não
precisa adquirir locks das outras sources nem disparar tarefas de restore no
próprio request HTTP. A ordem da fila, reservas e proteção de configurações já
iniciadas permanecem inalteradas.

Somente conflitos comprovados do PostgreSQL (`55P03`, `40P01`, `40001`) ou a
rejeição identificada de source ocupada recebem retentativa automática. São
no máximo três tentativas no servidor, com esperas de 200 ms e 500 ms, sempre
depois de rollback e sem transação aberta durante a espera. Cada tentativa
revalida source ativa, objetos elegíveis, reservas, discovery pontual e o CSV
entregue/aceite de exclusões. A admissão de manutenção cobre todo o request.
Ao esgotar, retorna HTTP 409 com `X-Raijin-Error-Code: SOURCE_CONFIGURATION_BUSY`.
Conflitos de negócio, timeout de instrução e falhas de conexão/resultado incerto
não são reenviados automaticamente. Não há repetição de chamadas AWS nesse fluxo.

O modal mostra a validação, o envio e os erros de cadastro localmente. Uma falha
não limpa o TXT, os parâmetros ou os aceites ainda válidos; um novo envio passa
novamente pelas verificações. Se a confirmação de gravação for incerta, consulte
**Atualizar lista** antes de reenviar. A interface impede envios simultâneos e
verifica se o rascunho mudou enquanto a confirmação estava aberta. Detalhes de
erro da prévia do pipeline aparecem também junto ao arquivo, não apenas nas
notificações globais que ficam ocultas com o modal aberto.

Validação desta correção: 387 testes distintos aprovados em recortes de domínio,
PostgreSQL local, HTTP/RBAC/CSRF/manutenção, contratos e Chromium. Inclui conflito
real de row lock, transação PostgreSQL abortada, revalidação após rollback,
ausência de leituras após commit, liberação posterior pelo controlador e
preservação do arquivo/parâmetros em erros. Não é comprovação de desempenho em
produção nem confirmação da causa da oscilação original do botão fora do envio.

### Estabilidade do botão no import por arquivo

O diagnóstico posterior reproduziu uma causa da oscilação na página completa:
`populateWaveStorageClasses` zerava o filtro quando o catálogo de classes do
resumo mudava. A prévia aceita continuava aparecendo, mas já não correspondia
ao filtro e a próxima sincronização desativava **Salvar nova configuração**.
Além disso, o leitor do filtro usava o primeiro select do documento, que podia
pertencer ao método manual oculto, em vez do formulário visível.

Agora o filtro é lido do método ativo e preservado nos refreshes da mesma
source, mesmo se o catálogo vier temporariamente vazio ou perder uma classe.
Nesse último caso a opção aparece como seleção preservada: o servidor ainda
valida a classe e todos os objetos antes de cadastrar. Trocar de source não
herda o filtro anterior; respostas de resumo atrasadas não alteram a nova
source. Refresh de estatísticas não dispara outra prévia nem nova geração AWS.

Uma única autoridade mantém a disponibilidade do botão; o refresh genérico
não o habilita por cima das travas de negócio. Quando estiver desativado, o
motivo aparece no modal: validação pendente/falha, arquivos indisponíveis,
filtro incompatível, CSV obrigatório, aceite pendente, discovery em andamento,
perfil sem permissão, source desativada ou envio já em curso. **Revalidar lista**
repete somente a prévia local, sem cadastrar nem iniciar restore/transferência.
A espera da prévia no navegador tem limite de 60 s e permite retentativa
explícita após timeout; isso não garante cancelar uma consulta já em andamento
no servidor. Respostas antigas não substituem a validação mais recente.

A validação integrada carrega a página e todos os scripts reais, com endpoints
de import reais, sessão/CSRF, SQLite isolado e 1.288 arquivos sintéticos. Cobre
refresh com catálogo igual/adicionado/removido/vazio, filtro All/específico,
cadastro único em fila atrás de um pipeline de geração anterior, ausência de
novas waves enquanto o predecessor trabalha, materialização posterior somente
da lista importada e CSV/aceite auditado de ausentes. Nenhuma AWS/OCI é chamada.
Validação final: 336 testes distintos aprovados, incluindo 17 cenários da
página completa, 87 outros casos de navegador e contratos HTTP/RBAC/CSRF e de
admissão operacional. A VM de produção não foi alterada por essa validação.

## Discovery pontual no import de pipeline contínuo

Em **Nova configuração → Pipeline contínuo por import de arquivo**, a prévia
oferece **Descobrir N objetos no S3** quando há chaves ausentes. Carregar o
arquivo e calcular a prévia não acessam a AWS. Somente a confirmação desse
botão agenda consultas `HeadObject` às chaves ausentes, usando a conexão AWS
da source. Não há `ListObjectsV2`, download de conteúdo, restore ou transferência
nesse discovery; a autenticação STS normal da conexão continua necessária.

O andamento e o resultado por chave aparecem no modal, em páginas de até100
resultados. `403` significa acesso negado/existência não confirmada, nunca prova
de ausência; `404` é apresentado como não encontrado. Falhas temporárias não
viram metadados fictícios. Uma retentativa explícita consulta apenas as chaves
com falha, mantendo as anteriores encontradas protegidas. `InvalidClientTokenId`
continua acionando o bloqueio de autenticação existente; corrija e desbloqueie
a conexão antes de retentar. Não há ciclo automático infinito de consultas.

Os novos registros entram no inventário atual sem substituir o discovery,
alterar sua geração/data de conclusão ou modificar waves e objetos já existentes.
Os totais conhecidos são incrementados por diferença, sem nova varredura do
inventário. Cada inclusão e sua reserva temporária são atômicas. Durante até30
minutos desde a solicitação, os objetos encontrados ficam indisponíveis para
outros seletores. A conclusão recalcula a prévia; ainda é necessário confirmar
**Salvar nova configuração**, que troca essas reservas pela associação definitiva
ao pipeline na mesma transação. Os demais objetos do inventário não são reservados
por esse botão e continuam sujeitos às validações normais do import ao salvar.

**Cancelar**, Escape, clique fora, troca de source/arquivo ou nova configuração
limpam campos, arquivo e prévia e solicitam o cancelamento do discovery. Resultados
atrasados são descartados. Os metadados já gravados permanecem no inventário;
somente as reservas temporárias são liberadas. Se o navegador desaparecer ou
o cancelamento não puder chegar à API, a expiração libera a seleção sem depender
de um processo de limpeza. Após expirar, revalide o import. O acompanhamento
no modal é local à visita; jobs/checkpoints continuam duráveis no banco, mas
recarregar a página não recupera o arquivo local nem cria uma configuração.

Os jobs usam o executor de discovery existente, em lotes de até5 chaves e com
checkpoint por chave. Esse probe usa timeout de conexão5s/leitura20s e no máximo
duas tentativas SDK, sem alterar os limites dos demais fluxos AWS. Respeita o
limite de requisições de discovery da conexão. Parada/manutenção preservam o ponto de retomada; uma
resposta de executor sem posse da reserva não pode gravar. Nenhuma conexão de
banco ou lock da source é mantido durante `HeadObject`. Alterações de bucket,
prefixos, região, roteamento ou geração invalidam o rascunho. A API aplica
RBAC/CSRF e vínculo de proprietário, arquivo, source e prazo. O cancelamento,
que não admite trabalho cloud, continua permitido durante manutenção.

Implantação: exige atualização completa de aplicação/executor e migração
expand-only23 (três tabelas novas, vazias; sem leitura/backfill do inventário).
Não distribuir somente o JavaScript. Nenhuma mudança em VM nem teste AWS real
é necessária para as suítes locais dessa funcionalidade.

Validação local:436 casos distintos aprovados (53 backend/HTTP em SQLite e
PostgreSQL,30 Chromium,296 regressão,25 prontidão da atualização e32 contratos
de import/discovery/credenciais). Três variantes SQLite de locks não se aplicam;
os mesmos contratos foram executados no PostgreSQL. Sem chamadas AWS/OCI reais.
Evidências no workspace em `.worktrees/test-env/`:
`targeted-import-discovery-backend-timeouts-final.xml`,
`targeted-import-discovery-browser-closed.xml`,
`targeted-import-discovery-regression.xml`,
`targeted-import-discovery-readiness-final.xml` e
`targeted-import-discovery-operational-imports-final.xml`.
As rodadas anteriores não são somadas: a fixture de prontidão fixava o schema22
e foi corrigida para usar a revisão suportada atual; HTTP/Chromium exigiram
execução local fora do sandbox. Isso não constitui homologação em produção.

## Import com objetos ausentes: download obrigatório e aceite

Nos métodos de import prioritário e pipeline contínuo por arquivo, a prévia
separa os objetos encontrados dos ausentes no discovery. Para continuar com
somente os encontrados, o usuário precisa baixar **o CSV completo dos
ausentes** e marcar a declaração explícita de exclusão. Apenas preparar o
relatório ou conhecer seu endereço não libera a criação. A API também aplica
essas regras, independentemente dos controles do navegador.

O CSV contém `s3_uri` e `motivo`, em UTF-8 com BOM. As URIs preservam as chaves
com escape percentual e não executam fórmulas em planilhas. Ausência no
discovery não comprova ausência no bucket. Preparar/baixar o CSV e registrar
o aceite não consulta AWS nem inicia restore ou transferência. A criação
continua sendo uma ação separada e não ignora objetos indisponíveis ou fora
da classe selecionada.

O servidor registra a entrega completa da resposta CSV; não pode comprovar
que o navegador gravou o arquivo no disco. Por isso, a declaração do usuário
de que baixou o CSV é uma segunda evidência obrigatória. Download, aceite e
aplicação registram responsável, horários, contagens, hashes do arquivo de
carga e do CSV e a configuração resultante. O relatório fica preservado no
PostgreSQL e pode ser baixado novamente nos parâmetros da configuração pelo
responsável ou por um administrador. Os logs comuns não duplicam a lista de
chaves.

O aceite é individual, vinculado à source, método, conteúdo, classe e seleção
atual, com validade de 30 minutos e uso único. Mudança da seleção exige novo
download/aceite. Cancelar ou trocar o arquivo limpa a tela e revoga o relatório
abandonado sem apagar a evidência; expiração impede seu uso se a revogação de
rede falhar. Nenhuma configuração é criada apenas com o download ou aceite.

A migração aditiva **v24** cria somente a tabela de auditoria, sem varrer o
inventário. O CSV tem limite de 32 MiB; o armazenamento total tem teto de
512 MiB e rejeita novos relatórios ao atingir o limite, sem apagar evidências
automaticamente. A retenção deve ser revisada pelo administrador antes de
atingir esse teto.

### Entrega do CSV e bloqueio do formulário

O registro de entrega bloqueia somente o relatório, nunca a linha operacional
da source. Isso evita que um pipeline em execução interrompa um download já
iniciado com HTTP 200. O evento `IMPORT_MISSING_CSV_DELIVERED` mantém os IDs
imutáveis de source e relatório, responsável, contagens e hashes no JSON de
auditoria; propositalmente não usa a FK de source (que também exigiria um
bloqueio). A confirmação e a aplicação continuam vinculadas à source pela FK
normal. A transação de leitura é liberada antes de enviar o CSV, sem reservar
uma segunda conexão do pool até o fim do download.

A recepção tem prazo total de 30 segundos, limite de 32 MiB e validação do
tamanho informado pelo servidor. Interrupção, cancelamento, corpo incompleto
ou mudança da seleção não liberam o aceite. Uma nova tentativa reutiliza o
relatório válido e nunca cria uma configuração por conta própria.

O botão Salvar permanece bloqueado enquanto a prévia está pendente ou não
foi validada, e, havendo ausentes, até concluir o download e registrar o
aceite. Refreshes de autorização só podem restringir controles, não remover
esses bloqueios. A API reaplica todas as exigências independentemente da UI.

Evidência: no bundle `raijin-diagnostic-20261207T172655Z-afc394f11604.zip`,
o GET do CSV da source 34 começa com HTTP 200 às 14:15:26 -03; às 14:15:29,
`delivered()` falha com `LockNotAvailable` ao executar `SELECT sources.id …
FOR UPDATE`. A exceção interrompe o corpo e aparece no navegador como
`Failed to fetch`. O bloqueio foi reproduzido em PostgreSQL isolado, com uma
transação mantendo a source travada durante todo o download. Outra regressão
cobre o pool com apenas uma conexão disponível. O teste de Chromium também
reproduz a habilitação indevida do Salvar na rotina antiga de permissões.
## Edição

O botão **Editar** preenche o formulário com os parâmetros atuais. Somente
pipelines contínuos que ainda têm waves por criar permitem alterações de:

- tamanho máximo por wave e unidade;
- retenção do restore e tier;
- estratégia de transferência.

Prefixo, classe S3, source e lista importada não podem ser trocados por edição.
Alterações valem somente para waves futuras; os parâmetros originais e as
alterações ficam registrados. A criação da última wave encerra a edição, mesmo
que ainda falte transferir seus arquivos.

Ao salvar, o formulário mostra **Salvando…**, um indicador de atividade e
bloqueia alterações/envios duplicados até a resposta. Após dez segundos,
explica que ainda aguarda confirmação, sem inventar porcentagem ou prazo.
Depois da confirmação, informa **Atualizando lista…** até reler o histórico.
Falha nessa releitura não é apresentada como falha de gravação. Em erro de
rede/timeout, a mensagem orienta conferir a lista antes de reenviar, pois a
gravação pode ter ocorrido. Valores digitados são preservados em caso de erro.
Esse feedback não muda as validações, locks ou duração do processamento no
servidor, nem solicita novos restores.

Os indicadores do botão e do aviso giram durante a espera. Se o navegador
solicitar movimento reduzido, ambos usam pulsação suave, sem rotação, em vez
de ficarem estáticos. A animação termina com a confirmação ou falha da operação.

A console vincula todos os arquivos JavaScript e CSS à revisão instalada,
incluindo o módulo deste modal. Uma nova abertura após atualização busca essa
revisão mesmo que o navegador tenha guardado a URL antiga. Os arquivos também
exigem revalidação de cache. Isso evita HTML novo usando código antigo que
preservava rascunhos ou desativava a animação em movimento reduzido; não é
necessário limpar manualmente o cache para carregar a correção.

O link **Visualizar parâmetros** abre um modal de consulta, preservando a
tela de configuração ao fundo. Ele reúne os parâmetros atuais, os originais
ou o aviso de registro legado, os relatórios disponíveis e a lista de waves.
Os parâmetros usam uma grade compacta de dois pares de rótulo/valor por linha
no desktop e um par por linha em telas menores, sem omitir os valores completos.
O único botão de fechamento fica no canto inferior direito; Escape fecha
somente esse modal. Trocar a source ou atualizar a lista fecha a consulta,
descartando respostas atrasadas de outra configuração.

**Ver waves e seus parâmetros** mostra os valores recebidos por cada wave.
A lista pode ser expandida e recolhida dentro desse modal, e só
é consultada ao expandir pela primeira vez. Cada wave mostra a data e hora
de criação no fuso do navegador, em vez do estado operacional. **Mais waves**
continua carregando as próximas páginas sem perder os itens já exibidos.
Os demais métodos de criação permitem somente consultar os parâmetros.

No **Histórico de bordo**, as **Janelas de restore por wave** e a tabela de
waves mostram a mais nova no topo, pela data de criação e ID decrescente em
caso de empate. A coluna **Totais** mostra arquivos e tamanho real dos objetos
vinculados à wave, usando os mesmos ícones de contorno e unidades do
acompanhamento de waves; não representa o tamanho-alvo da configuração.
Os totais reaproveitam a agregação já existente da timeline. O limite de 500
waves seleciona as mais recentes, sem mudar a ordem interna de cálculo das
projeções nem a posição temporal das barras. Em telas estreitas, a tabela
permite rolagem horizontal sem comprimir os valores.

## Remoção

**Remover da fila** existe apenas enquanto a configuração nunca iniciou e
não criou nenhuma wave. Isso inclui a primeira configuração ainda aguardando
admissão do controlador. A remoção libera as reservas da lista importada e
registra um evento; não apaga arquivos ou solicita restore.

Após o início, a configuração não pode ser removida, mesmo que suas waves
estejam pausadas. Essa regra é validada no servidor com o mesmo lock usado
pela materialização. Edições e exclusões com revisão antiga são rejeitadas.

Se outra transação estiver usando a source, o servidor rejeita imediatamente
o lock (`409` com `X-Raijin-Error-Code: SOURCE_CONFIGURATION_BUSY`), sem remover
a configuração. O modal mostra o estado e tenta novamente após 1s e 2s, no
máximo três solicitações ao todo. Não há espera segurando uma transação:
cada solicitação passa novamente por autenticação/CSRF, manutenção, lock,
revisão, início, existência de waves e demais regras de elegibilidade.

Só esse conflito temporário identificado é repetido. Conflito de revisão,
configuração já iniciada, manutenção, autorização e falhas de rede não geram
reenvio automático. O aviso de falha permanece dentro do modal, mesmo sem
o formulário de edição aberto, e informa quando a solicitação não removeu nada.
Falha de rede/servidor com resultado incerto pede atualização da lista antes
de outra tentativa; não afirma falsamente que nada foi removido. Se a exclusão
foi confirmada e apenas a atualização da lista falhou, isso é informado
separadamente. A proteção existente mantém o modal aberto enquanto houver
solicitação em curso. Se o contexto deixar de estar visível ou a source mudar,
as próximas tentativas são interrompidas; uma solicitação já enviada ao servidor
não é cancelada por essa mudança.

## Histórico legado e atualização

A atualização usa migração aditiva v21, pelo processo habitual de manutenção
e backup. Pipelines existentes são preservados. Onde o Raijin antigo não
registrou o formulário ou agrupamento original, a interface sinaliza essa
limitação em vez de reconstruir uma origem sem evidência.

Não há cancelamento/reenvio automático de jobs AWS nem alteração das pausas e
drenagens existentes. A fila e os marcadores de início/término são persistidos
e sobrevivem à reinicialização. A recuperação autorizada de um pipeline
preserva sua posição original na fila da source.
