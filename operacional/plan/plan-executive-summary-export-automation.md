# Plano — automação da exportação do resumo executivo

**Criado em:** 02/12/2026, America/Sao_Paulo.

**Status:** PLANEJAMENTO — implementação não iniciada.

**Rodada atual:** R01 — contrato CSV, geração manual independente e arquitetura de execução.

**Responsáveis:** operador/proprietário do produto nas decisões; desenvolvimento no desenho, implementação autorizada e testes.

## 1. Objetivo e limites

Gerar periodicamente um CSV por projeto cadastrado, com uma linha por source,
e publicar a versão mais recente em OCI Object Storage usando PAR configurada
no Raijin. A exportação manual do resumo executivo deve usar o mesmo pipeline
e o mesmo contrato CSV, independentemente da configuração do agendador e da PAR.

Este documento é o registro de acompanhamento, decisões, fases e evidências.
A solicitação atual autoriza criar e publicar o plano; não iniciar código,
migração, agendamentos reais, upload, alteração de IAM ou intervenção na VM.
Não criar tarefas de restore/discovery para produzir relatórios.

Relacionado ao [plano de resumos persistidos da console](plan-console-persisted-read-models.md).
Reutilizar seus princípios e contratos para os indicadores deste relatório, sem
declarar concluída ou iniciar implicitamente a migração de toda a console.
Respeitar o [modo de manutenção e atualização segura já aceito](ok/plan-ok-maintenance-mode-and-safe-updates.md).

## 2. Requisitos confirmados pelo operador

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
- Evitar novas consultas pesadas ao abrir telas ou solicitar download.

## 3. Geração manual sem agendamento ou PAR

**Proposta de comportamento para revisão:** a execução manual é independente
da execução agendada e não depende de OCI para funcionar.

1. **Exportar CSV** solicita um job manual somente para o projeto selecionado.
2. O job obtém uma versão coerente dos resumos persistidos e chama o gerador
   comum. Se ainda não houver resumo, prepara-o em segundo plano com orçamento
   controlado; a interface informa "Preparando relatório", nunca zeros inventados.
3. Persiste o CSV completo e sua versão; então oferece o download autenticado.
4. Se a mesma versão dos dados já tiver artefato válido, pode reutilizá-lo,
   informando a data de referência. Relatório antigo não é anunciado como atual.
5. Geração manual não liga o agendador, não exige cron/PAR e não faz upload
   implícito. Falha de upload não impede baixar um artefato local válido.
6. O worker é um recurso do runtime; desabilitar a agenda não deve desligar a
   capacidade de atender jobs manuais. A janela de manutenção, porém, bloqueia
   novos jobs manuais e agendados conforme a barreira existente.

Se não houver configuração de automação, agenda habilitada ou qualquer CSV
anterior, esse fluxo ainda deve produzir o primeiro relatório sob demanda.
Não devolver 404 silencioso, arquivo vazio ou falha por ausência de PAR.

Manual e agendado compartilham consolidação/serialização/artefato. A mesma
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

### 4.2. Unidade de tamanho — recomendação ainda sujeita a confirmação

Manter inteiros exatos em bytes internamente. Recomenda-se **GB decimal** no
CSV gerencial (`1 GB = 1.000.000.000 bytes`), para números legíveis e unidade
uniforme. Exemplo: 5 TB decimais = 5000 GB. Não alternar GB/TB/PB na mesma coluna,
não misturar unidade com número e não confundir GB com GiB.

Bytes não são um problema do formato CSV, que é textual. Planilhas podem
converter números longos e perder precisão: Excel trabalha com 15 dígitos
significativos. A conversão para GB é apresentação, não substituição do total
exato armazenado. Referência: [Microsoft — números longos e zeros à esquerda](https://support.microsoft.com/en-us/excel/keeping-leading-zeros-and-large-numbers).

Propor representação decimal com precisão suficiente para pequenos arquivos
(até 9 casas em GB, sem notação científica), usando aritmética decimal, sem
introduzir perda por `float`. Percentuais devem preservar valores pequenos;
propor até 6 casas, com arredondamento documentado. Precisão e unidade serão
fechadas na R01 antes de alterar o contrato público.

### 4.3. Cabeçalho proposto, na ordem solicitada

```csv
OCI_CONFIRMED_SIZE_PERCENT,AWS_ACCOUNT_ID,AWS_REGION,AWS_BUCKET_NAME,AWS_TIER_LIST,AWS_BUCKET_TOTAL_FILES,AWS_BUCKET_TOTAL_SIZE_GB,OCI_BUCKET_TOTAL_FILES,OCI_BUCKET_TOTAL_SIZE_GB,SOURCE_LAST_TRANSFER_UNIX_TIMESTAMP
```

Os sufixos `_GB` dependem do aceite da unidade recomendada acima. Se bytes forem
preferidos, usar `_BYTES`, sem nomes ambíguos como `SIZE` sem unidade.
As dez colunas obrigatórias incluem os nove indicadores iniciais e o timestamp
adicionado pelo operador. Não confundir esse campo com `GENERATED_AT_UTC`.

Sugestões adicionais, **não aprovadas como colunas obrigatórias**:
`SOURCE_NAME`, `SOURCE_ID` e `GENERATED_AT_UTC`. A identificação da source ajuda
quando duas sources usam o mesmo bucket com prefixos diferentes. Acrescentá-las
somente após decisão sobre o contrato; IDs/data também ficam nos metadados.

Propor UTF-8 com BOM, um único cabeçalho, delimitador vírgula, ponto decimal e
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
- **Consolidador:** responsável pelas definições dos indicadores e versões por
  source/projeto. Atualização incremental preferencial; bootstrap/reconciliação
  em lotes, sem varredura global periódica disfarçada de cache.
- **Gerador CSV único:** recebe snapshot coerente e emite o artefato versionado.
- **Publicador PAR:** envia o artefato aprovado e registra resultado sem segredo.
- **API/UI:** comandos administrativos, estados e download do artefato pronto.

O endpoint CSV atual agrega `objects` por source/storage class e é chamado pelo
download. Não colocar essa mesma agregação em cada requisição ou repetir a
varredura de todos os projetos a cada minuto. API e startup não fazem backfills.
Definir separadamente o acoplamento do modal visual de resumo ao snapshot, para
não exibir números de gerações incompatíveis com o arquivo baixado.

### 5.2. Execução e durabilidade

- Cron de cinco campos, timezone IANA explícito; recomendar `America/Sao_Paulo`.
  Validar expressão e mostrar próximas execuções antes de salvar.
- Definir frequência mínima e orçamento de CPU/tempo/consulta na R01, antes de
  escolher o padrão; não habilitar agenda automaticamente na atualização.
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
- Entrar na barreira global antes de consolidar/publicar; reconhecer pausa apenas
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
- Sem PAR, upload fica indisponível/identificado; geração e download manual
  continuam possíveis. Não gerar falhas repetidas em cada tick do agendador.
- Definir separação entre habilitar geração agendada e habilitar publicação:
  propor agenda gerando localmente mesmo sem PAR, com status de envio não
  configurado. Cadastro/remoção de PAR não deve alterar cron implicitamente.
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
- [ ] Fechar unidade/precisão, colunas opcionais e comportamento manual proposto.
- [ ] Fechar política de agenda sem PAR, nomes/colisões/renomeação e mínimo de frequência.
- [ ] Obter autorização para implementar; não inferir da criação deste documento.

### F1 — dados e artefato comum

- [ ] Mapear fontes de totais/tier/conta e integração com resumos persistidos.
- [ ] Persistir última transferência bem-sucedida por source e backfill controlado, sem recalcular no download.
- [ ] Definir persistência de configuração, runs, snapshots e artefatos.
- [ ] Implementar bootstrap/consolidação com limites e sem queries pesadas na UI.
- [ ] Implementar serializador único e testes de contrato, precisão e segurança CSV.
- [ ] Substituir export manual por fluxo assíncrono independente de cron/PAR.

### F2 — scheduler e publicação

- [ ] Agenda persistente, cron/timezone, lock, coalescência e retomada após reboot.
- [ ] Upload PAR separado da geração, com retries limitados e preservação da versão válida.
- [ ] Gestão local da PAR, proteção do segredo e revisão de configuração em voo.
- [ ] Integrar executor/claims/checkpoints ao protocolo de manutenção existente.

### F3 — interface e operação

- [ ] Modal Automation, subseção, configuração e próximos horários.
- [ ] Estado por projeto, geração manual, teste PAR e remoção com confirmação.
- [ ] Atualizar download do resumo executivo e informar referência dos dados.
- [ ] Documentar novo contrato CSV e runbook, sem regressão no resumo visual.

### F4 — validação, publicação e aceite

- [ ] Testes unitários, PostgreSQL real de concorrência/migração e navegador.
- [ ] Testar geração manual sem configuração, agenda desativada, sem PAR e após remoção.
- [ ] Testar fonte ausente/vazia/incompleta, adoção OCI, arquivo pequeno e escala TB/PB.
- [ ] Testar timestamp Unix em segundos: source sem cópia, parcial, finalizada, adoção sem cópia, reprocessamento, eventos fora de ordem e fuso do navegador.
- [ ] Testar falhas parciais por projeto, upload/retry e versão velha concorrente.
- [ ] Testar manutenção, reboot, deduplicação, alteração de cron e remoção em voo.
- [ ] Validar SQL/planos e custo de bootstrap/consolidação com inventário grande.
- [ ] Publicar em main conforme orientação permanente do operador.
- [ ] Implantação/ensaio OCI somente com autorização operacional específica.
- [ ] Registrar aceite e arquivar em `ok/` somente após conclusão comprovada.

## 9. Rodadas de decisão

| Rodada | Estado | Registro |
| --- | --- | --- |
| R00 — escopo | Confirmada em 02/12/2026 | Um CSV por projeto, agenda, PAR local, Automation e download comum |
| R01 — contrato e independência | Em revisão | Manual sem agenda/PAR; GB recomendado, cabeçalhos propostos, colunas opcionais, política sem PAR e nomes |
| R02 — implementação | Não autorizada nesta solicitação | Consolidar decisões antes de DDL, worker e alteração do CSV público |
| R03 — aceite técnico/operacional | Pendente | Registrar testes, publicação e validação da VM/OCI separadamente |

## 10. Diário e próxima ação

| Data | Registro | Limite |
| --- | --- | --- |
| 02/12/2026 | Operador pediu plano após revisão do modelo e esclareceu remoção local da PAR, indicador e cabeçalhos | Apenas planejamento e publicação documental; nenhuma alteração do runtime |
| 02/12/2026 | Operador acrescentou Unix timestamp da conclusão/última transferência da source | Incluído como coluna obrigatória SOURCE_LAST_TRANSFER_UNIX_TIMESTAMP, persistida por sucesso e vazia quando não há evidência |

**Próxima ação:** revisar a R01 com o operador, sobretudo GB no CSV e fluxo manual
sob demanda, e obter autorização explícita de implementação. Não ativar cron,
alterar a exportação existente ou enviar arquivo ao OCI nesta etapa.
