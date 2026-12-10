# Plano — automação da exportação do resumo executivo

**Criado em:** 02/12/2026, America/Sao_Paulo.

**Recorte de desempenho em 09/12/2026:** a separação do produtor Raikō::Kei,
o trabalho sobre contenção/carga inicial e a continuidade diferencial estão no
[plano KEI-01](plan-raikou-kei-statistics-performance.md). Preservam CSV v2,
isolamento por source e reutilização configurável de 10 minutos. A extração
local `ff111ea` separa estatísticas dos consumidores CSV/PAR; não é publicação,
instalação ou aceite operacional da automação. Em 10/12 foi criada a tarefa
interna para preparar a primeira candidata técnica do Kei, após nova autorização
do operador; medição na VM e publicação continuam com gates próprios.

**Candidata KEI-01-RC1 em 10/12:** funcional, com regressão local e aquisição
das mudanças em lote em `f90c729`. Espera e consultas reduziram, mas as duas
séries PostgreSQL não confirmaram menor mediana total. A evidência e o roteiro
estão no KEI-01. O operador autorizou publicar a candidata na main para teste
controlado, ciente desse limite; a publicação integra esta entrega. Não altera
CSV, cron/PAR, não instala a VM nem significa aceite operacional.

**Status:** ENTREGA TÉCNICA VALIDADA — marco manual/fundação e preparação automática já publicados. Agenda/PAR/Automation publicadas na main `4409f76`, schema121; rodada R06 de isolamento por source validada localmente, com publicação autorizada. Aceite operacional continua pendente; VM não atualizada.

**Rodada atual:** R09 — operador aprovou rodízio igual entre sources pendentes,
sem preferência por tamanho. Implementação e validação local concluídas:
ponteiros duráveis para enumeração/deltas/publicação, reserva alternada para
alterações diferenciais, retomada dos checkpoints e último turno separado de
avanço efetivo. Limites/worker e schema122 preservados; sem promover outros
leitores, atualizar VM, habilitar cron ou chamar cloud real.365 casos distintos
selecionados aprovados/zero skips ou falhas finais, em SQLite/PostgreSQL reais
locais e Chromium; não constitui aceite operacional ou regressão integral.
[Contrato](../../docs/executive-csv-automatic.md).

**Decisão R06 —08/12, validada localmente:** erro ou falta de informação de uma
source não pode bloquear o resumo das demais. O operador aprovou explicitamente
CSV v2 com14 colunas: as12 originais mais situação e motivo. Todas as sources
permanecem listadas; números desconhecidos ficam vazios, totais disponíveis
são identificados como parciais. Isso substitui o gate de completude de todas
as sources para este consumidor, não saúde global/cobertura dos números nem
autorização de VM/cloud.439 casos distintos aprovados/0 skips/falhas pendentes,
incluindo produtor/inventário privados, cobertura/retomada SQLite/PG, READ ONLY,
CSV/cache/agenda simulada e navegador. Sem migração adicional; schema121.
[Contrato e evidências](../../docs/executive-csv-automatic.md).

**Correção pontual R05 — 08/12:** após análise do bundle `20261208T115611Z-a26934ba1998`,
o operador autorizou corrigir contenção em `sources ... FOR SHARE` e o estado
genérico de preparação. Admissão não bloqueante/rotativa e impedimentos por
source implementados, sem relaxar tokens ou liberar inventário desconhecido.
458 casos distintos selecionados aprovados, sem skips finais; publicação de
código autorizada na main, sem VM/cloud. As seis sources com discovery falho do
HIAE-Varstation precisam de regularização operacional separada. Detalhes e
evidências no [runbook do preparo](../../docs/executive-csv-automatic.md).

**Prioridade em07/12:** o operador reforçou que a entrega prioritária é liberar
as dependências para implementar ESTE plano e APROVOU trocar o aceite integral
da refatoração pelo aceite específico do contrato executivo compartilhado
(E-CSV), mantendo os outros leitores no escopo posterior. A aprovação do gate
não comprova sua conclusão nem autoriza deploy/agenda/uploads reais. CSVs
detalhados de milhões de objetos são outra frente e não bloqueiam esta entrada.

**Responsáveis:** operador/proprietário do produto nas decisões; desenvolvimento no desenho, implementação autorizada e testes.

## 1. Objetivo e limites

Gerar periodicamente um CSV por projeto cadastrado, com uma linha por source,
e publicar a versão mais recente em OCI Object Storage usando PAR configurada
no Raijin. A exportação manual do resumo executivo deve usar o mesmo pipeline
e o mesmo contrato CSV, independentemente da configuração do agendador e da PAR.

Este documento é o registro de acompanhamento, decisões, fases e evidências.
Em 02/12/2026 o operador autorizou implementar este plano autonomamente até sua
conclusão ou decisão material, inicialmente **depois** do plano de modelos
persistidos. Em07/12 autorizou antecipar sua entrada pelo gate executivo E-CSV.
Criada em07/12 a tarefa interna **ECSV-01**, após comprovar esse gate. O objetivo
é implementar integralmente este plano, começando pelo pipeline comum manual;
não substituir seu escopo pela existência de um serializador. A refatoração dos
demais leitores continua aberta no plano predecessor. A autorização não inclui agendamentos
reais, upload cloud, alteração de IAM ou intervenção na VM sem janela específica.
Não criar tarefas de restore/discovery para produzir relatórios.

Dependência do [plano de resumos persistidos da console](plan-console-persisted-read-models.md).
A ordem inicial de02/12/2026 exigia aceitar todos os modelos antes da automação;
a decisão de07/12 substituiu essa dependência pelo aceite focado E-CSV. Este plano consome os resumos
versionados já prontos, sem criar outro consolidador, outbox ou cálculo paralelo.
O predecessor continua em andamento; E-CSV foi atendido localmente e esta
automação não deve duplicar a fundação nem aguardar os demais leitores/F5.
Respeitar o [modo de manutenção e atualização segura já aceito](ok/plan-ok-maintenance-mode-and-safe-updates.md).

## 2. Requisitos confirmados pelo operador

**R09 — rodízio igual aprovado em08/12:** cada source elegível recebe um lote e
vai para o fim da fila; as concluídas deixam a fila inicial, liberando capacidade
para as restantes. Marcadores persistidos independentes de tamanho/versão global;
oportunidades alternadas para deltas de sources cobertas, cedidas à outra fila
quando vazias. Publicação também rotativa. Falhas de discovery, pausas e linhas
ocupadas não prendem o prefixo; erros globais continuam com rollback/gates.
Preserva trabalho anterior, orçamento e política CSV de10min. Acompanhamento
distingue último turno de último avanço, sem fabricar percentual ou gravar no
GET. Não há nova tabela/migração, produtor paralelo, VM/cloud ou promoção F5.
Validação:46 protocolo/rodízio,221 navegador/contratos,27 integração/CSV e71
worker/inventários/modelos, sem repetir casos. Evidências
`/tmp/raijin-round-robin-{protocol-final,browser-final,integration,shared-final}.xml`.

**R08 — prazo de10min aprovado em08/12:** substitui a sugestão de5min e o padrão
original120min. Novas instalações usam10min; migração122 reconhece o seed por
120min/ator0/preparação ativa, sem reescrever valores personalizados, alterações
por ADMIN identificado ou pausa. Aplicada apenas uma vez; não muda cron/PAR ou
inicia geração/inventário. Legados sem autenticação que regravaram exatamente
o seed como ator0 não têm como distinguir o salvamento da inicialização; ver
ressalva explícita no runbook.260 casos distintos selecionados aprovados em
SQLite/PostgreSQL reais e Chromium; não é regressão integral ou aceite na VM.
Evidências `raijin-csv-ten-minutes-{backend,browser,pg-check}.xml` no runbook.

**R07 — eficiência e diagnóstico executivo,08/12/2026 (validado localmente):**
recomposição restrita aos projetos afetados, com associação anterior/nova e
importação histórica preservadas; prioridade rotativa para alterações de
sources já cobertas durante bootstrap, sem ampliar orçamento; etapa/checkpoint
e relógio de avanço na tela e no bundle. Telemetria em cursor separado, sem
mudar a prova de cobertura, migração, VM/cloud ou liberação de outros leitores.
O prazo120min do CSV não determina o ritmo das estatísticas diferenciais.
Medição local do serializador fundamenta recomendação5min; configuração salva
permanece preservada até decisão explícita. Detalhes no runbook executivo.
383 casos distintos selecionados aprovados/0 skips ou falhas finais, em
SQLite/PostgreSQL locais e Chromium; não é suíte integral ou aceite operacional.
Schema121 mantido. Nenhuma atualização de VM, chamada cloud ou ativação de
outros leitores. Evidências `raijin-executive-efficiency-*.xml` no runbook.

- Uma configuração global da automação, com arquivo individual por projeto cadastrado.
- Menu **Automation**, modal com subseção **Exportação do Resumo Executivo**.
- Configurar periodicidade semelhante a crontab, PAR e prefixo de destino.
- Remover a configuração da PAR no Raijin para cadastrar outra: neste escopo,
  "revogar" NÃO significa invalidar/deletar a PAR no OCI.
- Objeto final: `<prefixo-configurado>/report/<projeto-name>-report.csv`.
- Substituir o objeto pela versão mais recente, sem timestamp no nome final.
- Exportar a mesma informação e formato pelo botão **Exportar CSV** do projeto.
- Nome do indicador: **Entregue/confirmado no OCI (%)**, calculado por tamanho.
- Quantidade AWS significa **total files**, não "tiles".
- Cabeçalhos do CSV em inglês, UPPERCASE, normalizados em `SNAKE_CASE`.
- Coluna obrigatória com Unix timestamp da última transferência concluída com
  sucesso da source, persistida no resumo e exportada em segundos UTC.
- Duas representações obrigatórias de tamanho para AWS e OCI: número em GB
  decimal para cálculos e campo DISPLAY com unidade adequada para leitura humana.
- Evitar novas consultas pesadas ao abrir telas ou solicitar download.

## 3. Geração manual sem agendamento ou PAR

**Comportamento do marco manual aprovado:** a execução manual é independente
da execução agendada e não depende de OCI para funcionar.

1. **Exportar CSV** solicita um job manual somente para o projeto selecionado.
2. O controlador prepara automaticamente os modelos compartilhados para projetos
   ativos, em lotes/checkpoints, conforme autorização de07/12. O job aguarda um
   ponto completo/coerente. HTTP não agrega inventário nem executa bootstrap.
3. Persiste o CSV completo e sua versão; então oferece o download autenticado.
4. CSV com menos de10min(padrão configurável desde R08/schema122): reutiliza os mesmos bytes, com a
   referência visível, mesmo com mudanças de estatísticas no intervalo. Na
   igualdade ou após o limite, gera sob demanda após consolidação. Não é cron.
5. Geração manual não liga o agendador, não exige cron/PAR e não faz upload
   implícito. Falha de upload não impede baixar um artefato local válido.
6. O worker é um recurso do runtime; desabilitar a agenda não deve desligar a
   capacidade de atender jobs manuais. A janela de manutenção, porém, bloqueia
   novos jobs manuais e agendados conforme a barreira existente.

Se não houver configuração de automação, agenda habilitada ou qualquer CSV
anterior, esse fluxo ainda deve produzir o primeiro relatório sob demanda a
partir dos resumos disponíveis. Independência de cron/PAR não significa
independência da disponibilidade dos modelos de leitura. Não devolver 404
silencioso, arquivo vazio ou falha por ausência de PAR; ausência de dados é um
estado explícito, nunca motivo para cair no cálculo pesado antigo.

Manual e agendado compartilham leitura do snapshot/serialização/artefato. A mesma
versão deve resultar nos mesmos bytes para download e upload. Execuções em
momentos diferentes podem ter dados diferentes; cada arquivo informa sua
referência pela interface/metadados e, se aprovada, por coluna no CSV.

## 4. Contrato de dados e formato CSV

### 4.1. Semântica

- Uma linha por source do projeto, inclusive sources sem objetos quando houver
  evidência de inventário completo vazio. Nunca confundir ausência de discovery
  com inventário vazio.
- Escopo: inventário descoberto dos prefixos configurados da source, não uma
  nova listagem de todo o bucket AWS/OCI durante a exportação.
- OCI: cobertura confirmada dos objetos desse inventário, incluindo cópias
  concluídas, verificadas e presença preexistente confirmada, sem dupla contagem.
  Não são necessariamente todos os objetos existentes fisicamente no bucket OCI.
- Percentual = `100 × OCI_CONFIRMED_BYTES / AWS_INVENTORY_BYTES`, calculado
  antes de arredondar unidades de apresentação.
- Inventário completo com tamanho zero: propor `0` para manter compatibilidade;
  inventário ausente/incompleto: explicitar indisponibilidade, não usar `0`.
- Account ID a partir da identidade AWS persistida aplicável à source; nunca
  consultar STS por linha nem deduzir a conta pela credencial da VM.
- Lista de tiers AWS ordenada, sem duplicatas; propor separador interno `|`.
- Ordenação estável das linhas e identificação consistente da geração de dados.

### 4.1.1. Última transferência da source

Campo obrigatório: `SOURCE_LAST_TRANSFER_UNIX_TIMESTAMP`.

- Inteiro Unix epoch em **segundos UTC**, sem frações e sem conversão pelo fuso
  do navegador; não usar milissegundos.
- Representa o horário da última transferência de objeto concluída com sucesso
  e persistida pelo Raijin para a source. Enquanto parcial, informa a última
  cópia; após a última cópia da source, permanece com esse mesmo marco final.
- Não confundir com data de geração/upload do relatório, descoberta, início de
  transferência, heartbeat, atualização administrativa ou conclusão de auditoria.
- Se não houve transferência conhecida, célula vazia (`null` no resumo), não
  `0`, horário atual ou um timestamp inventado. Presença preexistente confirmada
  no OCI, sem cópia feita pelo Raijin, não cria uma data de transferência.
- Manter o máximo conhecido no resumo por evento de sucesso; preservar o marco
  em reboot, reprocessamento e atualização de geração do inventário. Não fazer
  `MAX(transferred_at)` varrendo objetos a cada download ou abertura de tela.
- Backfill de evidência histórica, se necessário, é controlado e em segundo
  plano, com estado explícito; não deve bloquear startup ou chamadas da console.
- É evidência de última cópia, não prova isolada de que a source está completa.
  Uma eventual data de certificação/conclusão lógica seria outro indicador.

### 4.2. Unidades e duas representações — aprovadas em 02/12/2026

Decisão do operador: "ok fechado", após a proposta de manter número calculável
e apresentação legível para sources de KB a TB/PB.

Manter inteiros exatos em bytes internamente e exportar duas colunas por cloud:

- `AWS_BUCKET_TOTAL_SIZE_GB` e `OCI_BUCKET_TOTAL_SIZE_GB`: **GB decimal**, com
  unidade fixa (`1 GB = 1.000.000.000 bytes`), ponto decimal, sem notação
  científica e até 9 casas decimais para não zerar arquivos pequenos.
- `AWS_BUCKET_TOTAL_SIZE_DISPLAY` e `OCI_BUCKET_TOTAL_SIZE_DISPLAY`: texto de
  apresentação com unidade apropriada, por exemplo `6.4 KB`, `379.7 MB` ou
  `14.4 TB`. Formatação decimal SI consistente (base 1000), não GiB rotulado GB.

Não alternar unidades na coluna numérica. Não usar DISPLAY para cálculos,
percentuais, ordenação numérica ou fonte de verdade; a apresentação é
arredondada. Exemplo de conversão exata da coluna numérica: 5 TB = 5000 GB.

Bytes não são um problema do formato CSV, que é textual. Planilhas podem
converter números longos e perder precisão: Excel trabalha com 15 dígitos
significativos. A conversão para GB é apresentação, não substituição do total
exato armazenado. Referência: [Microsoft — números longos e zeros à esquerda](https://support.microsoft.com/en-us/excel/keeping-leading-zeros-and-large-numbers).

Usar aritmética decimal sem introduzir perda por `float`. A precisão da coluna
numérica fica estabelecida acima. Em07/12 foram aprovados percentual até6 casas
e DISPLAY até2, com arredondamento HALF_UP e remoção de zeros finais.
Percentuais sempre usam os bytes exatos originais.

### 4.3. Cabeçalho aprovado, na ordem solicitada

```csv
OCI_CONFIRMED_SIZE_PERCENT,AWS_ACCOUNT_ID,AWS_REGION,AWS_BUCKET_NAME,AWS_TIER_LIST,AWS_BUCKET_TOTAL_FILES,AWS_BUCKET_TOTAL_SIZE_GB,AWS_BUCKET_TOTAL_SIZE_DISPLAY,OCI_BUCKET_TOTAL_FILES,OCI_BUCKET_TOTAL_SIZE_GB,OCI_BUCKET_TOTAL_SIZE_DISPLAY,SOURCE_LAST_TRANSFER_UNIX_TIMESTAMP,SOURCE_STATUS,SOURCE_STATUS_REASON
```

As14 colunas obrigatórias incluem as12 anteriores e `SOURCE_STATUS`/`SOURCE_STATUS_REASON`
(adição aprovada em08/12; `AVAILABLE`, `BLOCKED`, `PREPARING`, com motivo controlado).
Números desconhecidos ficam vazios. As12 originais incluem os nove indicadores iniciais, o timestamp
e as duas colunas DISPLAY aprovadas. Os sufixos `_GB` e `_DISPLAY` distinguem
cálculo de apresentação. Não confundir o timestamp de transferência com
`GENERATED_AT_UTC`. A ordem e o formato manual foram aprovados em07/12.

Sugestões adicionais, **fora deste contrato aprovado sem colunas opcionais**:
`SOURCE_NAME`, `SOURCE_ID` e `GENERATED_AT_UTC`. A identificação da source ajuda
quando duas sources usam o mesmo bucket com prefixos diferentes. Acrescentá-las
somente após decisão sobre o contrato; IDs/data também ficam nos metadados.

Usar UTF-8 com BOM, um único cabeçalho, delimitador vírgula, ponto decimal e
sem agrupadores de milhar. Compatibilidade regional do Excel deve ser testada
e documentada, sem mudar o formato conforme o idioma do navegador. Account ID
é identificador textual de 12 dígitos, preservando zeros iniciais; orientar a
importação como texto. Não usar fórmulas Excel para forçar formatação. Aplicar
escaping CSV e proteção contra CSV/formula injection em campos textuais.

## 5. Arquitetura proposta

### 5.1. Componentes lógicos

- **Configuração persistida:** agenda, timezone, enabled, PAR cifrada, prefixo e
  revisão da configuração; migração apenas após autorização de implementação.
- **Agendador persistente:** calcula próximo vencimento, registra execução e
  enfileira projetos sem depender de navegador conectado.
- **Leitor de resumos compartilhados:** usa as definições e versões por
  source/projeto entregues pelo plano predecessor. Não mantém outro consolidador
  nem outro total; usa seus estados de preparação/atraso/erro e contratos.
- **Gerador CSV único:** recebe snapshot coerente e emite o artefato versionado.
- **Publicador PAR:** envia o artefato aprovado e registra resultado sem segredo.
- **API/UI:** comandos administrativos, estados e download do artefato pronto.

O endpoint CSV atual agrega `objects` por source/storage class e é chamado pelo
download. Não colocar essa mesma agregação em cada requisição ou repetir a
varredura de todos os projetos a cada minuto. API e startup não fazem backfills.
O plano predecessor migra essa leitura para resumos persistidos sem antecipar
o novo layout público de CSV ou implantar cron/PAR. Esta automação acrescentará
o contrato CSV acordado, artefatos, agenda, publicação e interface Automation.
Definir separadamente o acoplamento do modal visual de resumo ao snapshot, para
não exibir números de gerações incompatíveis com o arquivo baixado.

### 5.1.1. Gate de entrada e contrato do plano predecessor

Antes de iniciar a implementação da automação, comprovar o aceite específico
E-CSV do produtor compartilhado (decisão de07/12), incluindo resumo executivo por projeto e
source, totais AWS, cobertura OCI sem dupla contagem, tiers, identidade AWS,
última transferência UTC/epoch, geração/versão e data de referência.
O restante da refatoração permanece aberto; F5 global e implantação na VM/cloud
não são implicitamente aprovados por esse gate de desenvolvimento.

O relatório lê um snapshot coerente desse contrato; não junta novamente
`objects`/backlog para preencher campo faltante. Novos campos necessários
devem ser evoluídos no contrato compartilhado, com migração/versionamento e
testes no produtor, em vez de corrigidos por cálculo isolado no exportador.

### 5.2. Execução e durabilidade

- Cron de cinco campos, timezone IANA `America/Sao_Paulo`, aprovado em07/12.
  Validar expressão e mostrar próximas execuções antes de salvar.
- Frequência mínima15min, padrão `0 * * * *` inicialmente desativado e uma
  execução coalescida após horários perdidos, aprovados em07/12.
- Persistir execuções, versão de configuração, projeto, gatilho manual/agendado,
  referência dos dados, tempos, tentativas e resultado de geração/upload separados.
- Impedir concorrência duplicada por projeto e publicação atrasada sobre versão
  mais nova, inclusive entre processos, reinício e solicitações manuais.
- Processar projetos sequencialmente inicialmente; falha em um não bloqueia os
  demais. Fazer retries limitados com backoff, sem tempestade após retomada.
- Agrupar horários perdidos em uma execução de recuperação, não uma por minuto
  perdido. Alteração de agenda/timezone e horário de verão precisam de regra
  explícita; relógio persistido em UTC, exibição no fuso configurado.
- Artefato local em armazenamento durável, não no filesystem efêmero do container.
  Decidir banco versus volume com publicação atômica antes da implementação;
  conservar ao menos a última versão válida e a versão necessária ao job ativo.
- Salvar geração validada por inteiro antes de publicar. Falha não substitui
  CSV anterior por arquivo truncado, vazio por erro ou zeros artificiais.
- Limitar retenção de histórico/metadados; impedir crescimento ilimitado.
- Entrar na barreira global antes de gerar/publicar; reconhecer pausa apenas
  após terminar a unidade em curso ou checkpoint retomável. Upload em curso
  bloqueia atualização até desfecho comprovado. Download pronto não inicia cálculo.
- Integrar o executor escolhido ao protocolo de manutenção, inclusive capability,
  reconhecimento de repouso, bootstrap e testes; não criar worker invisível à barreira.

### 5.3. Nomes e destino OCI

- Exatamente `<prefixo>/report/<nome-normalizado>-report.csv`, sem pastas extras
  por projeto e sem timestamp no objeto final.
- Normalização do nome de projeto deve ser determinística, segura para caminho
  e com colisões tratadas explicitamente. Não anexar ID silenciosamente mudando
  o formato solicitado; definir como rejeitar/resolver colisões na R01.
- Cada projeto cadastrado recebe seu relatório; não excluir projetos arquivados
  silenciosamente. Decidir política explícita para arquivo vazio, sources
  desativadas, renomeação de projeto e objetos antigos que não serão mais usados.
- Upload por PUT com timeout, validação de resposta e TLS ativo. Sem listagem de
  bucket, discovery ou novas chamadas AWS para gerar o resumo.
- Prever bucket com versionamento/retenção: sobrescrever a chave lógica não
  promete excluir versões históricas nem contornar retenção imposta no OCI.

## 6. PAR: gestão local e segurança

Reutilizar o padrão de cadastro, armazenamento criptografado e ocultação da PAR
dos bundles de diagnóstico. Extrair componente comum quando apropriado, com
credencial/configuração de relatórios **independente** da PAR de logs.
Não reproduzir validação frouxa de URL ou mensagens que exponham tokens.

- Ação e rótulo: **Remover PAR configurada**; exige confirmação e ADMIN/CSRF.
- Remover apenas a configuração local; não alterar IAM, invalidar a PAR OCI nem
  apagar relatórios já enviados. Nenhum recurso cloud é revogado pelo botão.
- Sem PAR, bloquear agenda, conforme decisão de07/12. Manual permanece
  independente. Cadastro/remoção da PAR não altera a expressão cron.
- Troca/remoção usa revisão da configuração e bloqueia novos envios com segredo
  removido. Upload já iniciado pode concluir; informar esse limite sem prometer
  cancelar uma requisição externa já enviada.
- Não retornar o segredo após salvar, nem expô-lo em logs, erros, eventos ou
  diagnósticos. Proteger URLs em exceções de transporte e em redirects.
- Validar HTTPS, destino OCI permitido, prefixo e permissões necessárias. Não
  desabilitar TLS nem aceitar redirects que vazem a credencial da URL.
- Teste de acesso usa objeto controlado no prefixo e avisa que haverá escrita;
  geração manual não testa PAR implicitamente.
- Propor PAR exclusiva para o prefixo de relatórios. Não ampliar o escopo
  solicitado para todo o bucket apenas por conveniência de validação.

## 7. Interface Automation

Modal **Automation**, subseção **Exportação do Resumo Executivo**:

- Habilitar/desabilitar geração agendada.
- Expressão cron, timezone, próximas execuções e validação legível.
- Cadastrar/substituir/remover PAR, prefixo e testar acesso explicitamente.
- Executar geração/publicação agora, distinguindo isso de download manual.
- Última tentativa/sucesso, próxima execução, duração e resultado por projeto.
- Informar geração local pronta e upload pendente/falho separadamente.
- Exibir data de referência, estado desatualizado e motivo de indisponibilidade.
- Abertura do modal apenas lê configuração e estados pequenos persistidos;
  não agrega inventário, gera arquivo nem faz chamada cloud.
- Respeitar RBAC: administrar exige ADMIN; download preserva os acessos atuais
  do projeto, sem URL pública ou acesso cruzado indevido.

O botão existente **Exportar CSV** passa a iniciar/acompanhar o job manual e
baixar seu resultado, sem exigir que Automation esteja configurado. Mudança do
CSV atual de dois cabeçalhos para um cabeçalho normalizado exige nota de release.

## 8. Fases de implementação e acompanhamento

### F0 — contrato e decisões

- [x] Criar plano persistido, sem iniciar implementação.
- [x] Registrar nome do indicador, total files, UPPERCASE, remoção local da PAR e Unix timestamp da última transferência por source.
- [x] Registrar aceite de GB numérico e DISPLAY para ambas as clouds, preservando bytes exatos internamente.
- [x] Registrar sequência atual: aceite específico E-CSV do contrato compartilhado primeiro, automação consumidora depois, sem duplicação de consolidador; F5 global deixa de bloquear a entrada conforme aprovação de07/12.
- [x] Fechar precisão de apresentação/percentual, ausência de opcionais e comportamento manual, aprovados em07/12.
- [x] Política aprovada: bloquear agenda sem PAR; mínimo 15min, padrão horário desativado/São Paulo; coalescer horários perdidos. Nome único/fixo por projeto, sem histórico: reserva inicial estável após renomeação, colisões bloqueadas sem acrescentar IDs.
- [x] Comprovar gate executivo E-CSV do produtor: dois fluxos completos SQLite/PG e seis casos vizinhos aprovados em07/12, sem encerrar a refatoração inteira nem autorizar VM/cloud. Evidências no plano predecessor, seção1.2.
- [x] Registrar autorização de implementação após o gate E-CSV, conforme decisão explícita de07/12; não inferir autorização de deploy ou cloud.

### F1 — dados e artefato comum

- [x] Integrar o contrato aceito ao job/artefato/API manual, sem outro consolidador nem fallback para inventário.
- [x] Validar a referência da última transferência persistida pelo produtor, sem manter outro contador/backfill: gate E-CSV e gerador cobrem UTC/segundos, epoch0, ausência, adoção e preservação ao reprocessar.
- [x] Schema 121: quatro tabelas de configuração/ciclos/trabalho/destino; referências ao mesmo artefato do manual, sem segundo corpo CSV ou consolidador. Até 5.000 projetos e 32 recibos de ciclo.
- [x] Testar ausência/atraso/erro do snapshot no gerador e nos jobs, sem fallback para inventário.
- [x] Implementar serializador único e testes de contrato, precisão e segurança CSV, conectado ao consumidor manual.
- [x] Substituir export manual por fluxo assíncrono independente de cron/PAR.

**Checkpoint local — gerador comum em07/12:** `app/executive_summary_csv.py`
recebe somente o ponto executivo publicado. Doze cabeçalhos obrigatórios,
UTF-8/BOM/vírgula, GB decimal com9 casas exatas, DISPLAY SI, percentual calculado
dos bytes inteiros e não do float de apresentação, tiers únicos/ordenados e
epoch inteiro/vazio. Conta permanece textual nos bytes do CSV; importar como
texto na planilha ainda é necessário para preservar zeros. Defaults técnicos
propostos emR01: percentual6/DISPLAY2 casas, HALF_UP, sem colunas opcionais;
a política acompanha a referência e ainda não muda o formato público.

Objeto de resultado imutável inclui hash, geração/versão/data UTC e gerações
dos inventários. Pontos STALE/incompletos/em re-discovery, contrato inválido,
totais contraditórios e sources faltantes/duplicadas são recusados antes de
retornar qualquer corpo. Arquivo anterior válido continua sendo responsabilidade
do próximo lifecycle; não é apagado nem anunciado como atual por este módulo.
Escaping CSV e defesa de fórmulas em textos inclusive após whitespace/BOM.
Sem banco, clock, SDK, filesystem, cadastro, DDL ou serviço no renderizador.

Validação composta:58 casos distintos aprovados/0 skips/falhas pendentes nos
XMLs /tmp/raijin-executive-csv-renderer-{final,integration}.xml.57 casos puros,
mais o fluxo real PG promovido em transação READ ONLY e guarda sem leitura de
objects/cells/ledger/credenciais. As56 observações puras repetidas na integração
foram descontadas. Contexto Decimal externo hostil não altera saída; atéYB e
bytes>2^53 preservados. Nenhum teste vivo. Não é entrega manual/Automation
completa, teste de carga ou disponibilidade na main/VM.

**Decisão recebida do operador em07/12:** PostgreSQL para os pequenos artefatos
executivos, com limite de tamanho e retenção, sem novo volume na VM. A resposta
explícita foi “PostgreSQL para os CSVs executivos (recomendado)”. Essa decisão
não altera o armazenamento separado dos CSVs detalhados de milhões de linhas.
Não permanece bloqueada por escolha de banco versus volume.

**Checkpoint manual — implementação em07/12:** geração manual → artefato
persistido → download/estado agora conectados. A migração118 concilia o recibo
canônico main24 com a linhagem privada117, preservando evidências e recibos;
a119 instala somente a família executiva vazia e a quota. Migrações não
inscrevem sources, não promovem leitores e não iniciam bootstrap/backfill.
O operador autorizou publicar essa base junto ao CSV manual após testes,
mantendo demais leitores desligados. Nenhuma intervenção na VM foi autorizada.

Jobs duráveis por projeto/usuário e chave idempotente; um turno limitado no
consolidador existente, alternado com o produtor. Manutenção barra novos pedidos
e geração, sem impedir baixar arquivos já prontos. Reinício/falha antes do commit
não publica arquivo parcial. Status/histórico não leem corpos nem inventários.
Sem resumo promovido/completo/atual, espera explícita com backoff; até360
tentativas, depois falha visível. Novo pedido não apaga o último CSV válido.

Limites do marco:5.000 sources, snapshot até16MiB, CSV até8MiB,
armazenamento global até64MiB, catálogo até128 jobs/32 ativos, histórico7 dias.
Último artefato por projeto e recibo proprietário são preservados além da
retenção; ao atingir quota a geração aguarda, sem remoção destrutiva automática
do último válido. Em produção, preparação e promoção explícitas do resumo
executivo por projeto continuam necessárias em janela própria. Não ativar os
demais leitores para atender este consumidor. Runbook/contrato público em
`docs/console-persisted-read-models.md`, seção do CSV executivo manual.

**Validação selecionada do marco manual e integração —07/12:**617 casos
distintos aprovados, sem falhas/skips pendentes. São552 casos com resultado
final aprovado nos XMLs abaixo, sem contar duas vezes os5 casos Chromium
repetidos, mais65 casos iniciais da rodada ampliada de migração registrados no
log da execução. Os100 casos de main24/migrações fecharam em partes:
65 iniciais +17 da retomada +2 de v49 +16 finais. As primeiras execuções
pararam em expectativas antigas de testes; foram alinhadas ao checkpoint de
metadados runtime v116, contrato de limpeza v50 e novo botão assíncrono, sem
relaxar a proibição de ler/capturar inventários. Não é execução de toda a suíte
do repositório, F5 global, benchmark de produção ou validação na VM.

Evidências locais em `/tmp/raijin-executive-*.xml`: `csv-backend-final`89,
`http-browser-final`44, `main-regressions`69, `delivery-scale`8,
`browser-stack-final`7(5 repetidos do HTTP/browser), `ui-resource-final`302,
`import-lock-regression`3, `migrations-tail`17, `migrations-last`2 e
`migrations-conclusion`16. Falhas intermediárias foram substituídas pelos
resultados aprovados do mesmo caso; não foram somadas como aprovações.

Cobertura: bytes exatos/12 colunas, ponto executivo real SQLite/PG→job→download,
proprietário/RBAC/CSRF, intenção concorrente idempotente, falha antes do commit
e reentrada, manutenção/cancelamento, quotas/retenção/último válido, esquema
ausente/incompatível, source desconhecida e re-discovery. Carga sintética de
5.000 sources representando cada uma7.654.322 objetos: pico rastreado do
renderizador2.276.312 bytes(SQLite)/2.264.651(PG), sem hidratar esses inventários.
Não é RSS total do serviço nem teste com bilhões de registros físicos.
Também cobre empilhamento real dos modais, resposta atrasada após troca de
projeto e as regressões de atualização/reconexão e download sob lock da main.
Avisos de depreciação FastAPI e de propriedades JUnit permanecem não bloqueantes.

### F2 — scheduler e publicação

- [x] Agenda persistente, cron/timezone, lock, coalescência e retomada durável após reinício do processo (ensaio da VM separado).
- [x] Upload PAR separado da geração, três tentativas com 60s/300s e preservação da versão válida; HEAD/PUT condicionais e sequência/hash.
- [x] Gestão local da PAR cifrada, segredo oculto e revisão de configuração em voo; confirmação de substituição/remoção/teste.
- [x] Executor na mesma lane, admissão por recursos, barreira e operação de publicação; recuperação CLI com morte comprovada, sem expiração por idade.

### F3 — interface e operação

- [x] Modal Automation, subseção, configuração e prévia dos próximos horários antes de salvar; somente ADMIN.
- [x] Estado paginado por projeto, geração/envio separados, publicação explícita, teste PAR e remoção com confirmação.
- [x] Atualizar download manual do resumo executivo e informar referência dos dados.
- [x] Documentar contrato CSV, fluxo manual e runbook Automation/PAR, incluindo nomes fixos, permissões e recuperação protegida.

### F4 — validação, publicação e aceite

- [x] Testes unitários, PostgreSQL local real de concorrência/migração e Chromium; evidências e limites no runbook.
- [x] Geração manual sem configuração, agenda desativada/sem PAR e independência da remoção; nenhum upload implícito.
- [x] Fonte ausente/vazia/incompleta, adoção, arquivo pequeno e escala lógica TB/PB cobertos no contrato/artefato comum; sem varredura física de milhões nesta rodada.
- [x] Timestamp Unix em segundos e semântica de ausência/adoção/reprocessamento preservados pelo serializador/produtor comuns e regressões.
- [x] Falhas isoladas, três tentativas, resposta ambígua e PUT antigo atrasado mesmo com bytes idênticos, usando transporte simulado.
- [x] Manutenção, recuperação após morte comprovada, lock ocupado, deduplicação, cron e remoção em voo testados localmente; reboot/OCI da VM não ensaiados.
- [ ] Validar SQL/planos das leituras dos modelos e custo de geração/publicação por projeto, sem repetir bootstrap/consolidação do predecessor.
- [x] Publicar o marco manual e sua fundação em main conforme autorização específica: `80442620c78953886870dc52e547d1d40632f3c4`. Publicação das fases restantes permanece pendente.
- [ ] Implantação/ensaio OCI somente com autorização operacional específica.
- [ ] Registrar aceite e arquivar em `ok/` somente após conclusão comprovada.

## 9. Rodadas de decisão

| Rodada | Estado | Registro |
| --- | --- | --- |
| R00 — escopo | Confirmada em 02/12/2026 | Um CSV por projeto, agenda, PAR local, Automation e download comum |
| R01 — contrato e independência | Formato manual aprovado em07/12/2026 |12 colunas sem opcionais; GB até9/percentual até6/DISPLAY até2; manual independente de cron/PAR. Agenda e nomes fechados em R04 |
| R01-D02 — sequência | Planejada em 02/12/2026 | Proposta do operador e recomendação técnica: aceitar modelos de leitura antes da automação, que será apenas consumidora dos indicadores |
| R01-D03 — prioridade | Aprovada em07/12/2026 | Aceite focado E-CSV substitui o F5 global como entrada; demais leitores permanecem no escopo, sem deploy/cloud implícitos |
| E-CSV — entrada | Atendida localmente em07/12/2026 |8 casos distintos aprovados/0 skips, contrato exato/READ ONLY e fronteiras transacionais; tarefa ECSV-01 ativa, sem F5 global ou deploy |
| R02 — implementação | Marco manual e publicação autorizados em07/12 | Fundação compartilhada/migrações e CSV manual na main após testes; demais leitores desativados e sem atualizar VM |
| R02-M — entrega manual | Publicada em07/12/2026 | main `8044262`, schema119;617 casos distintos aprovados. Dados exigem preparação/promoção explícita do executivo por projeto; nenhum deploy ou chamada cloud |
| R03 — aceite técnico/operacional | Aceite local parcial; operacional pendente | Testes e publicação de código não equivalem à validação da VM/OCI |
| R04 — agenda/PAR | Decisões aprovadas em07/12; implementação retomada em08/12 | Cron horário desativado, mínimo15min, São Paulo e uma recuperação coalescida; agenda bloqueada sem PAR; nome estável único por projeto, sem histórico de corpos; testes locais não autorizam VM/cloud |

## 10. Diário e próxima ação

| Data | Registro | Limite |
| --- | --- | --- |
| 02/12/2026 | Operador pediu plano após revisão do modelo e esclareceu remoção local da PAR, indicador e cabeçalhos | Apenas planejamento e publicação documental; nenhuma alteração do runtime |
| 02/12/2026 | Operador acrescentou Unix timestamp da conclusão/última transferência da source | Incluído como coluna obrigatória SOURCE_LAST_TRANSFER_UNIX_TIMESTAMP, persistida por sucesso e vazia quando não há evidência |
| 02/12/2026 | Operador aprovou colunas GB + DISPLAY para ambas as clouds e propôs implementar os modelos de leitura primeiro | Contrato atualizado para 12 colunas obrigatórias; dependência e gate de aceite registrados, sem início de implementação |
| 07/12/2026 | Operador aprovou precisão/formato e publicação da fundação junto ao CSV manual | Aceite focado E-CSV; sem ativar outros leitores, agenda/PAR ou atualizar VM |
| 07/12/2026 | Publicado o marco manual/fundação na main `8044262`, integrado à antiga ponta `00723cf` |617 casos distintos selecionados aprovados; trabalho aberto original preservado em sua árvore. Demais leitores OFF, nenhuma intervenção na VM |

**Publicação R03:** código automático/validade mínima publicado na main em
`f02d84ccef0fb15b4a29898ee5d722382bde9cc7`, schema120, após521 casos distintos
selecionados aprovados. VM não atualizada. [Runbook](../../docs/executive-csv-automatic.md).

**Entrega R04:** 962 casos distintos selecionados aprovados, sem skips finais,
incluindo SQLite, PostgreSQL local real, Chromium, migração main24→121,
readiness, produtor por projeto e publicação simulada com concorrência/retry.
Evidências e limites no [runbook](../../docs/executive-csv-agenda-par.md).

**Próxima ação após publicação do código:** solicitar janela própria para atualização/ensaio operacional,
configuração da PAR e ativação voluntária da agenda. Não anunciar aceite global
ou arquivar em `ok/`: SQL/planos e custos na VM, reboot e OCI real não foram
ensaiados nesta rodada. Não atualizar VM, ativar cron ou fazer upload cloud
implicitamente. O [runbook](../../docs/executive-csv-agenda-par.md) é a referência
operacional desta entrega.
