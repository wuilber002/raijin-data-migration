# Arquitetura

Proposta futura, ainda não implementada: [despacho dos Raijus com filas em memória, ZeroMQ e PostgreSQL](raiju-mq-plan.md).

Uma única VM Linux em OCI hospeda a aplicação, PostgreSQL, orquestrador, workers e interface web. A interface escuta exclusivamente em `127.0.0.1`; a operação remota é feita por túnel SSH.

O PostgreSQL é a fonte de verdade e a fila durável. As tarefas usam reserva transacional, lease e heartbeat. Após uma queda ou reboot, tarefas com lease expirado são retomadas de forma idempotente.

## Princípios## Princípios

- O encerramento do projeto é uma fronteira probatória própria. A aplicação
  revalida todos os gates em transação, congela um snapshot canônico e persiste
  os bytes exatos do PDF e do ZIP no PostgreSQL. Downloads posteriores nunca
  recalculam dados mutáveis. A unicidade `(project_id, revision)` serializa
  emissões concorrentes; toda revisão posterior referencia a anterior e exige
  justificativa. O manifesto cobre as evidências técnicas, seu SHA-256 é
  impresso no PDF e `checksums.sha256` cobre manifesto e documento. Secrets e
  configuração interna não entram no snapshot.

- A camada web possui um componente compartilhado para formatar toda duração
  operacional recebida em segundos. Ele é usado pelas consoles RAIJIN e SEPARADO,
  incluindo cards, relatórios, filas, estimativas e tooltips, e mantém separado
  o tratamento de timestamps absolutos. O formato incremental omite unidades
  vazias e zeros residuais (`12:32:12`, não `0d 12:32:12`; `48h`, não
  `48h 00:00:00`) e usa meses fixos de 30 dias e anos fixos de 365 dias.

- O autoscaler valida coortes com 12 janelas de baseline e 12 janelas depois
  da estabilização do worker experimental. Um P95 operacional só substitui o
  alvo configurado após 180 medições independentes e próximas do contrato; o
  limite configurado permanece como teto físico.
- O reforecast persiste apenas deslocamentos de pelo menos 15 minutos ou 5%
  da duração da wave e coalesce sua narrativa em intervalos de uma hora.
  Previsões distinguem tempo de serviço exclusivo da wave de tempo de
  calendário observado na lane compartilhada.

- Uma onda tem no máximo 10 TB.
- Ondas podem ser criadas uma a uma, automaticamente para toda a origem ou automaticamente para um prefixo S3. A seleção é determinística por chave S3; a prévia informa objetos, bytes, estimativa de ondas e objetos acima do tamanho alvo.
- Um objeto maior que o alvo não bloqueia o planejamento: ele recebe uma onda exclusiva sinalizada no histórico. A criação automática é limitada a 10.000 ondas por ação como proteção operacional.
- Uma onda só pode ser excluída antes de uma tarefa ser assumida; a exclusão devolve seus objetos a `DISCOVERED`. Depois de restore, polling, transferência ou verificação iniciados, os dados são preservados para auditoria.
- A transferência é uma lane contínua, durável e orientada a objeto. Uma wave continua sendo a fronteira de restore, custo, manifesto e auditoria, mas não reserva com exclusividade os Raiju: objetos restaurados de waves distintas podem compartilhar a lane da mesma source. O scheduler inicia no piso de cinco Raijus e reinicia com, no máximo, o coorte produtivo conservador de oito; só experimenta outro slot após 12 janelas novas de 20 s abaixo de 90% do limite agregado. Com 90% ou mais, conserva o coorte produtivo e não adiciona pressão somente para perseguir os últimos pontos percentuais. Cada experimento exige ganho marginal robusto. Uma experiência rejeitada volta ao último coorte aprovado e bloqueia novas sondagens por seis horas; depois disso, somente 12 amostras independentes ainda abaixo de 90% autorizam uma única nova prova serial. A console separa o limite configurado do teto efetivo P95 observado nas seis horas recentes. Host, memória e pool PostgreSQL impõem teto de admissão. Arquivos já em cópia não são interrompidos.
- A origem é lida uma única vez por objeto e enviada em streaming para OCI Object Storage. `GetObject` fornece simultaneamente conteúdo e metadados, evitando uma chamada `HeadObject` adicional por arquivo. A consulta de tags pode ser desabilitada em Configurações quando não for requisito de migração, eliminando também `GetObjectTagging`.
- SHA-256 é calculado durante a leitura do S3. Para objetos pequenos, o valor é enviado ao `PutObject` e validado pelo OCI antes da aceitação. Para objetos grandes, cada parte multipart recebe SHA-256 próprio e o OCI valida todas as partes antes do commit. O tamanho-base da parte é configurável na console (64 MiB por padrão) e é gravado no checkpoint do objeto; para respeitar o máximo OCI de 10.000 partes, a plataforma o aumenta automaticamente em objetos muito grandes. A evidência nativa de entrega fica no PostgreSQL sem reler o destino.
- A reconciliação OCI sob demanda lista o destino paginado e compara chaves e tamanhos com o discovery persistido. Nos itens equivalentes, faz `HeadObject` somente no OCI para comparar a proveniência imutável gravada na cópia: ETag e data de última modificação da versão S3. Uma divergência reabre apenas os objetos e ondas afetados; não relê payload nem chama AWS.
- A onda recebe o estado **CONCLUÍDO** somente quando todos os seus objetos foram transferidos e possuem evidência criptográfica de aceitação pelo OCI. Após uma auditoria profunda sem divergências, ela passa para **CONCLUÍDO (AUDITADO)** (`VERIFIED` internamente).
- `VERIFY_WAVE` é uma **auditoria profunda** excepcional: ela relê integralmente o OCI e compara o SHA-256 linear calculado na origem. A criação exige confirmação explícita, o progresso por objeto é persistido e um heartbeat independente renova o lease durante toda a releitura. Enquanto a tarefa estiver `READY` ou `RUNNING`, a wave permanece `VERIFICATION_QUEUED` mesmo que a reconciliação da lane confirme que a transferência terminou. O resultado terminal permanece visível no histórico e uma wave integralmente auditada preserva o estado `VERIFIED` nas reconciliações posteriores da lane.
- O Status mostra taxa atual de 15 segundos, throughput concluído, e arquivos transferidos por minuto/hora, todos calculados a partir de uma janela de até cinco minutos. Para restores, mantém o total acumulado de objetos arquivados solicitados e disponíveis. Objetos STANDARD não entram nas métricas de restore.
- As medições independentes da lane persistem, no mesmo instante, throughput
  agregado e quantidade de Raijus ativos. O endpoint histórico consolida uma
  única série limitada: prioriza essas medições e completa apenas o período
  legado com bytes e concorrência reconstruídos dos segmentos duráveis. Cada
  ponto carrega sua proveniência. O Resultado final desenha throughput em Mbps
  e workers nos mesmos intervalos; trechos medidos são sólidos e reconstruídos
  são tracejados. Para não inventar picos pela sobreposição retrospectiva de
  segmentos, somente a reconstrução é limitada ao contrato congelado; uma
  medição direta pode comprovar valor superior. O mesmo limite congelado impede
  que uma alteração posterior nas configurações reescreva o histórico.
- Durante o polling de restore, o worker persiste o instante em que cada objeto ficou disponível e a data de expiração da cópia temporária retornada pelo S3 (`Restore`/`RestoreStatus`). Esses dados alimentam a fila, o relatório e a própria lista de waves: após a conclusão, a coluna **Restore** mostra a duração entre a solicitação e a disponibilidade de todos os objetos; enquanto houver objetos pendentes, mostra `Restore em andamento`. Isso permite medir o tempo real de restore e a primeira expiração iminente sem chamadas AWS adicionais. A expiração representa somente a cópia temporária em S3 Standard; o objeto arquivado original permanece preservado.
- A VM executa dois workers reais isolados pela mesma fila durável: **governança** (discovery, Batch Operations, polling, agendamento e auditoria profunda) e **transferência** (cópia e retomada multipart). Cada papel só reivindica seus tipos de tarefa; uma cópia longa não posterga o polling de restore.
- A política de liberação pertence à wave: `AFTER_ALL_RESTORED` mantém o comportamento conservador e só libera a cópia quando todos os objetos estiverem disponíveis; `AS_OBJECTS_AVAILABLE` libera cada objeto assim que o polling identifica sua disponibilidade. Waves dinâmicas usam obrigatoriamente `AS_OBJECTS_AVAILABLE`; uma wave pode permanecer `RESTORING` enquanto seus objetos disponíveis são transferidos.
- Quando existem waves criadas pelo planejador `DYNAMIC`, a tela **Queue** oferece o **Inventário de bordo**. Ele constrói uma linha do tempo local com as fases fila, restore e transferência, distinguindo janelas previstas de tempos efetivamente observados. Cada criação dinâmica gera uma execução persistente de pipeline, com versão do planejador, parâmetros, estratégia, amostras históricas e vínculo imutável a todas as suas waves. Após a conclusão, esse registro deixa de depender da fila: fica disponível na própria origem em **Histórico de bordo**, incluindo a linha do tempo e os estados observados da execução. As consultas leem somente PostgreSQL, sem chamadas AWS ou OCI.
- Após a evidência individual de aceitação do Batch, o polling de disponibilidade evita chamadas agressivas. Sem histórico, preserva a cadência pública do tier: **2 horas**, **1 hora** após metade da janela e **30 minutos** no último quarto. Quando o Raijin possui previsão própria de primeira disponibilidade, usa checkpoints de no máximo **12 horas** no trecho inicial e faz o último intervalo terminar exatamente no início da guarda conservadora de até seis horas antes da previsão. Na guarda passa para uma hora e, próximo da previsão, trinta minutos. O algoritmo usa somente observações do Raijin e o contrato público AWS; nunca consulta datas internas do separado. Após disponibilidade parcial, `AS_OBJECTS_AVAILABLE` mantém 5, 10 ou 30 minutos conforme o volume pendente. A evidência Batch é idempotente: depois que o relatório de conclusão foi importado, o worker não volta a chamar `DescribeJob` nem a reler o relatório a cada polling.
- A **criação dinâmica** não congela todas as waves do inventário. Ela calcula a janela útil de cópia a partir da retenção solicitada, descontando uma reserva operacional para retries, oscilações e interrupções recuperáveis. Em seguida, empacota cada próxima wave com previsões por objeto: P75 da própria source por faixa de tamanho (`até 1 MiB`, `até 16 MiB`, `até 256 MiB`, grande e multipart) quando há pelo menos cinco amostras; sem histórico, usa overhead por objeto, tamanho, workers, throughput e partes multipart. O operador pode limitar o volume agrupado por wave (até 10 TB); a duração prevista e a quantidade de objetos continuam adaptativas. Um objeto individual maior que o limite forma uma wave exclusiva. Medições com falha ou duração ausente não entram no aprendizado.
- O agendador dinâmico é obrigatório para esse modo e mantém um horizonte de no máximo duas waves com restore pendente. Cada ciclo de governança cria a próxima wave apenas quando uma anterior libera espaço no horizonte, já usando as medições observadas; portanto tamanho, quantidade e horários das futuras waves são recalculados progressivamente. Uma wave não submetida que já alcançou sua elegibilidade preserva esse instante histórico; a espera por slot aparece separadamente como projeção. Uma wave posterior bloqueada apenas pelo teto máximo de estoque somente pode ultrapassar anteriores se o estoque projetado cair abaixo do mínimo operacional; preenchimento opcional até o alvo respeita a ordem. A ultrapassagem e sua contenção registram estoque, limiar e waves envolvidas, sem reescrever datas planejadas. Ciclos sem mudança material são idempotentes. O deadline seguro é monotônico e cada violação gera uma única evidência durável. Jobs aceitos, restores e transferências nunca são reescritos. A observabilidade expõe tanto risco de expiração quanto waves que perderam o deadline de submissão.
- Cada conexão AWS possui limites persistentes de requisições por segundo para discovery e polling, além da concorrência máxima do polling. Isso permite adequar a plataforma aos limites e acordos operacionais de cada conta sem reduzir a segurança dos checkpoints.
- A **criação dinâmica** usa obrigatoriamente o agendamento antecipado: a primeira janela usa somente o limite de serviço do tier (48 h para BULK ou 12 h para STANDARD), e a reserva operacional antecipa a submissão das waves seguintes em relação ao início previsto de sua cópia. O **horizonte progressivo** começa com até duas waves não concluídas. Somente depois da disponibilidade total da primeira wave da pipeline pode chegar a três no total, mantendo no máximo duas em restore/agendamento e espaço para uma em transferência. Aceitação pelo Batch, disponibilidade parcial ou restore de uma wave posterior não abrem essa fase. O marco persistido de disponibilidade completa (ou evidência integral dos objetos em instalações legadas) preserva a decisão após reinício. O planejamento das duas próximas waves não depende do estoque já pronto, mas a submissão efetiva à AWS continua respeitando buffer, capacidade compartilhada e validação manual. Não se apagam waves nem se reenviam jobs aceitos; pipelines anteriores acima do teto apenas deixam de criar mais waves até abrir espaço.
- A fila de transferência no Status lista a onda ativa, seus workers, os bytes e arquivos concluídos e o tempo acumulado de cópia; as ondas restantes aparecem em ordem de processamento.
- Auditorias profundas aparecem separadamente no Status, com progresso de releitura, taxa, estimativa restante e divergências. A fila apresenta primeiro a wave `RUNNING`, permanentemente expandida; depois as tarefas `READY` em ordem de enfileiramento; e, por fim, resultados terminais pela conclusão mais recente. Waves aguardando ou concluídas ficam recolhidas por padrão e podem ser abertas sem perder esse estado durante as atualizações automáticas. A identidade compacta usa projeto, número e nome da wave e status.
- Uma source é considerada ativamente transferindo quando a lane possui itens `LEASED` por uma tarefa `TRANSFER_CONTINUOUS`. Um objeto que permaneça em `TRANSFERRING` após falha, pausa ou retry não mantém indevidamente a source no quadro de atividade: leases expirados são recuperados e itens pendentes retornam à fila durável.
- Ao concluir uma wave, a console exibe sua duração operacional de cópia: do primeiro arquivo iniciado ao último arquivo concluído, incluindo eventuais interrupções e retomadas.
- O bloco **Atividade de migração** é independente da saúde da VM. Sua atualização automática pode ser desativada ou configurada entre 5 segundos e 5 minutos; essa preferência fica persistida no PostgreSQL da plataforma.
- O mesmo bloco mostra CPU e memória da VM. A CPU é uma média host-wide entre as execuções do timer de estado (normalmente um minuto); a memória usa `MemAvailable` do Linux para calcular a parcela efetivamente ocupada. O snapshot expira após três minutos: dados antigos deixam de ser apresentados como estado atual, e todo deploy reinstala, reinicia e valida o timer de coleta.
- Uma origem recebe a marca **Concluído** quando discovery e transferência terminarem e todos os objetos tiverem evidência de entrega validada pelo OCI; `VERIFIED` identifica adicionalmente objetos que passaram por auditoria profunda.
- Se a validação explícita do destino OCI detectar objeto ausente ou tamanho divergente, os objetos afetados voltam para `WAVE_ASSIGNED`, suas ondas para `READY_FOR_RESTORE` e a origem deixa de ser concluída. Nenhum restore ou retransferência é iniciado automaticamente; o operador usa **Reprocessar** quando decidir corrigir a divergência.
- Discovery usa somente `ListObjectsV2` e campos retornados pelo S3; não faz restore nem leitura de conteúdo. Até dez páginas (no máximo 10.000 objetos) são persistidas em uma transação junto com o `ContinuationToken`, total de páginas e objetos inseridos. Isso limita memória e commits do PostgreSQL; após uma interrupção, a source retoma do último checkpoint confirmado e pode reler, no máximo, nove páginas ainda não confirmadas. A duração persistida é tempo de execução acumulado, sem somar espera na fila. Uma falha de AWS pode ser retomada pelo operador sem relistar páginas confirmadas.
- Cada discovery remoto possui um `DiscoveryJob` independente das tarefas de wave. O job possui lease, tentativas, erro e conclusão; a tela Queue lê apenas o PostgreSQL para acompanhá-lo. A listagem tem teto de dez chamadas de API por segundo e backoff exponencial para `SlowDown`/throttling. A lista de objetos da console usa cursor `(object_key, id)`, não `OFFSET`; assim navegar por inventários grandes não obriga o banco a percorrer as páginas anteriores.
- Chamadas AWS são minimizadas. Restore usa S3 Batch Operations por onda; depois da aceitação comprovada pelo relatório da Batch, o polling consulta somente os objetos arquivados ainda pendentes da própria wave com `HeadObject`, em lotes concorrentes limitados. A execução possui teto explícito de 10 consultas por segundo e 10 consultas simultâneas, além dos retries do SDK. Isso evita varrer o prefixo inteiro da source e não produz leitura de payload. O timestamp `restored_at` é sempre a hora em que o Raijin observou disponibilidade; a data de expiração retornada pela AWS é guardada separadamente e nunca é usada para inferir a hora real de restore. Para fontes sem histórico, a previsão dinâmica usa 1,25 s de overhead por objeto como premissa conservadora; após cinco transferências na mesma faixa de tamanho, passa a usar P75 observado da própria origem.
- O aceite pelo Batch mantém a primeira consulta imediata e a espera crescente de 6 até 30 minutos. O primeiro `HeadObject` continua logo após a confirmação. Os intervalos de disponibilidade são esperas após cada ciclo, não prazos de entrega. A fila usa os horários persistidos do último ciclo e da próxima tentativa; atrasos do worker podem aumentar o tempo efetivo.
- Apenas se todos os pendentes forem Deep Archive (inclusive Deep Archive Access), BULK, com evidência completa, sem disponibilidade observada: consultar próximo de 12h e 24h desde a primeira solicitação pendente, entrando na fase frequente 6h antes da previsão, no máximo em 30h. Referência local de 36h, antecipada por previsão menor. Até 2h antes da referência, esperar 30 min; nas últimas 2h, 15 min; depois, 10 min. Não existe mínimo garantido de 12h: a [AWS descreve tempos típicos por classe](https://docs.aws.amazon.com/AmazonS3/latest/userguide/restoring-objects-retrieval-options.html). Waves mistas usam a classe mais rápida (Flexible Retrieval/Archive Access: referência 12h BULK, 5h STANDARD). Fora do perfil Deep Archive BULK, manter a guarda preditiva, ou 2h/1h/30 min no início, metade e último quarto da janela sem previsão.
- Fora do trecho inicial espaçado, até 10/100 pendentes limitam a espera normal a 15/30 min e a P0 a 2/5 min. Antes do primeiro restore, P0 usa 10/5/2 min no início, metade e último quarto da previsão, respeitando o piso por volume abaixo.
- Após a primeira disponibilidade de um arquivo solicitado, inclusive se já transferido, `AS_OBJECTS_AVAILABLE` normal espera 5 min para menos de 1.000 pendentes, 10 min até 50.000 e 15 min acima disso. P0 usa 2/3/5/10/15 min até 100/1.000/10.000/50.000/acima de 50.000, respectivamente. `AFTER_ALL_RESTORED` preserva 30 min. Arquivos de acesso direto não acionam essa aceleração. Continuam valendo os limites de requisições e concorrência por conexão, além das proteções específicas para evidência incompleta.
- Cada wave e cada source possuem uma estimativa de custo sob demanda. Ela calcula jobs/tarefas Batch, manifests, requests de discovery/polling/leitura, retrieval por classe e tier, retenção temporária, saída AWS, operações multipart OCI e armazenamento mensal. A plataforma coleta as AWS Price Lists públicas regionais de Amazon S3 e AWS Data Transfer sem usar credenciais, por padrão a cada sete dias e também sob comando manual; a saída AWS→OCI usa apenas a entrada regional `AWS Outbound` → `External`. Os valores mostrados ao operador preservam a unidade publicada no Price List (GB decimal, 1.000 requests e 1.000.000 de objetos Batch); conversões para GiB e unidade são internas ao cálculo e não alteram o valor apresentado. Para cada campo, uma tarifa contratual da conexão substitui a tarifa pública; campos OCI permanecem configuráveis por conexão. Uma tarifa ausente torna o componente e o total correspondente explicitamente não estimados, em vez de assumir preço zero.
- O manifesto CSV gerado para Batch Operations usa estritamente os campos AWS `Bucket`, `Key` e, quando necessário, `VersionId`; as chaves são URL-encoded antes de serem gravadas.
- Os clientes AWS têm timeout explícito de conexão (10 segundos), leitura (120 segundos) e até quatro tentativas padrão do SDK. Depois disso, a tarefa durável entra em retry e preserva o checkpoint multipart OCI; uma conexão de rede travada não deve ocupar indefinidamente o único worker real.
- A chave do S3 é preservada no OCI. Metadados e tags são preservados no destino quando compatíveis e sempre no manifesto imutável da migração.

## Dimensionamento inicial

Para o caso inicial de 600 TB, ondas de 10 TB e rota de 1,2 Gbps:

| Recurso | Recomendação |
| --- | --- |
| Shape | VM.Standard.E5.Flex, ou flex x86 equivalente disponível |
| CPU | 8 OCPUs em produção; 2 OCPUs na validação inicial de 220 MB |
| Memória | 32 GB em produção; 8 GB na validação inicial de 220 MB |
| Boot volume | 500 GB |
| Raijus iniciais | 5 |

Em 1,2 Gbps, 10 TB levam cerca de 18,5 h no limite teórico; planeje 22–30 h. A retenção padrão de restore deve ser 4 dias.

O tamanho mínimo de operação é 2 OCPUs/8 GB. Ele suporta PostgreSQL, a interface e poucos workers para validar o fluxo, mas não é indicado para ondas de 10 TB nem para usar todo o link de 1,2 Gbps.

## Pendência: resumos persistidos da console

O planejamento foi retomado em 01/12/2026 e está registrado no
[plano da console leve e dos resumos persistidos](../operacional/plan/plan-console-persisted-read-models.md),
com fases, critérios de aceite e rodadas de decisão. Essa retomada documenta o
trabalho; não inicia a mudança do modelo nem comprova a conclusão das prioridades abaixo.

Em 01/12/2026, foi priorizada a restauração da fila detalhada de transferência
para entrega de informações gerenciais e execução do teste de restore. Essa
restauração mantém o modelo de dados e os cálculos existentes da fila.

Após essas duas atividades, retomar a implementação dos resumos persistidos:

- um consolidador interno dedicado atualiza os indicadores de forma incremental;
- a console lê resultados persistidos, sem varrer inventário ou backlog ao abrir;
- totais, progresso, Raijus, despachos, detalhes Batch e controles de drenagem
  devem permanecer disponíveis, sem regressão para a tabela simplificada;
- publicar a data da consolidação e distinguir informação ausente de zero;
- mudanças no inventário, reprocessamentos e validações OCI devem ajustar os
  resumos, preservando a distinção entre cópia do Raijin e presença preexistente;
- os comandos operacionais continuam validando o estado real no servidor.

Em 02/12/2026 o operador autorizou a implementação sequencial dos modelos e,
depois do aceite, da automação de CSV. A fundação schema 20/21/22 está em validação:
outbox transacional, contribuições incrementais, bootstrap explícito e snapshots
versionados, **OFF por padrão**. A decisão aprovada mantém a última geração
completa no gerencial e o parcial separado; pertencimento, hash de revisão,
reconstrução e troca atômica estão no contrato de projeção 2. O piloto executivo/CSV exige promoção explícita
por projeto. O schema 22 acrescenta fatos temporais esparsos, trabalhos isolados
de publicação e leitores opt-in de projetos, sources, resumos e waves; custos,
fila rica, status/séries e relatórios grandes ainda precisam ser migrados. A
abrangência confirmada pelo operador é a ferramenta toda. Não considerar o plano
concluído nem ativar carga na VM automaticamente. Ver
[matriz, desenho e runbook](console-persisted-read-models.md).

Atualização de desenvolvimento em 04/12/2026: a feature
`feature/console-persisted-read-models` chegou ao schema 77, sem promoção à
main ou à VM. A fundação já inclui reconstrução paralela, provas duráveis e
troca de geração; custos e relatórios de wave têm produtores e leitores
dedicados opt-in. O pai assinado de relatório CURRENT/SAVED publica evidência
coerente com detalhes paginados. Sua comparação não redata snapshots e o
cutover revalida a política de captura/assinatura após MATCH. Registro público
e CLI continuam distintos de ativação: preparar não habilita flags, e ler
uma rota promovida sem publicação retorna preparação, nunca recálculo pesado.
O modal conserva a versão aberta e SSE somente oferece a releitura explícita.
O índice temporal privado por source é mantido na transação do Root, sem
duplicar textos de relatórios; seu replay é explícito, paginado e continuado
pelo orçamento do Root, com recibos exatos da página em vez de espera por
ociosidade global. Ainda não
substitui os GETs legados de estatística final e série da source.
Frames temporais privados preservam before-images na aplicação do Root e
enumeram pertencimento por ID, antes de ordenar a cópia selada por horário.
São apenas os insumos numéricos temporais; ainda não o documento final da source.
Contextos privados agora congelam configuração e vínculos nesse mesmo ponto.
Seu catálogo de pertencimento é completo, separado dos fatos temporais esparsos:
inclui objetos sem timestamps e revisões antigas. A preparação de cobertura em
namespaces existentes é explícita; o Root paga páginas finitas da ledger aplicada,
sem aguardar a inbox global esvaziar. A migração cria apenas tabelas vazias.
O produtor privado da conclusão já persiste contadores de objetos, extrema
independente de restore por wave e intervalos da lane, com união temporal
retomável. O fecho reverso segmento→fila tem cobertura explícita e before-images;
prefixos por disponibilidade classificam lacunas sem recontar histórico para
cada uma. A série histórica da source já tem materializador privado retomável,
com medições reais e reconstrução, no mesmo contexto congelado. Não há
acionamento automático nem promoção pública. O produtor privado v3 acrescentou estatísticas
de decisões e libera a captura depois do fecho de dependências, antes da etapa
pesada de séries; outra source pode congelar seu ponto enquanto a primeira
materializa apenas cópias. Migração/GET/startup não iniciam esse processamento.
Ainda faltam consumidores, relatórios finais de source, séries/flightboard,
artefatos grandes e ensaios de escala/UX/operação; o gate F5 não foi encerrado
e a automação de exportações ainda não foi iniciada.

Textos integrais das decisões têm captura canônica admitida independente do
namespace: triggers apenas versionam atribuições, sem copiar/interpretar Texts.
O Root lê revisão e números no mesmo SELECT e fixa a referência imutável no
contexto; normalização posterior não conserta um ponto antigo indisponível.
Partes e metadados têm leituras limitadas e checksums. A preparação é explícita,
não um efeito de GET/startup. Leitor/UX da curva, produtor público completo, normalização
automática admitida e retenção por artefato ainda precisam de seus gates.

A curva privada materializa páginas cronológicas desse ponto selado com cursor
durável, reproduzindo stride e a igualdade dos valores originais do ponto final,
inclusive textos completos e sem usar IDs/arredondamentos como substitutos.
Leituras são limitadas a 121 pontos e partes de texto, com referências verificadas
contra o contexto congelado, sem reparação/consulta operacional. O produtor v4
original parava em COMPLETION_DOCUMENT, ainda BUILDING; a estatística final
pública da source não foi declarada migrada por essa fundação.

O contador de recuperação agora tem índice esparso e contadores compensáveis
por owner direto do Event, antes da inferência de source pela wave. Namespaces
existentes exigem preparação explícita de replay finito com recibos por ID;
namespace novo só recebe certificado vazio na ativação explícita. Não espera
a inbox global esvaziar. O produtor privado v5 congela o valor no mesmo ponto
da configuração e geometria; ausência/incompatibilidade não vira zero. O passo
final privado agora persiste todas as seções escalares da conclusão e referências
integrais da curva, confirmando documento+DONE na mesma transação. Leitura valida
checksum/ponto/insumos selados e não reabre inventário/configuração atuais.
Schema76 só cria sua tabela vazia e GC28 cobre o namespace aposentado. Essa
etapa não promoveu a estatística final pública nem seus leitores.

O driver privado agora continua pedidos administrativos de uma source no Root,
com orçamento e barreira de manutenção compartilhados. Prepara somente os
textos das decisões amostradas, sob admissão de bytes/tempo, espera recibos dos
IDs aplicados e captura um novo ponto; não repara um contexto antigo. Não há
enrollment automático por GET/startup nem promoção de leitores. Em erros
repetidos, uma unidade paga libera somente sua captura antes do bloqueio.
Schema77/GC29 acrescenta jobs e recibos derivados, vazios por instalação.
A inscrição explícita por source agora pode acompanhar mudanças relevantes dos
insumos aplicados. Enquanto o inventário não satisfaz o predicado exato de
conclusão, aguarda sem reconstruir seu histórico; um ponto parcial manual não
substitui seu último completo. As dependências estrangeiras realmente lidas,
inclusive ausências, têm interesses reversos por ponto e proteção contra corrida
de registro tardio. Configuração global/fanout excessivo usa rodadas paginadas
coalescidas, sem reiniciar o cursor a cada alteração. Nenhum GET/startup inscreve
sources. Schema79/GC31 é exclusivo da feature, sem ativar leitores públicos.
Retenção individual inclui interesses derivados e protege também o último
completo da inscrição. Ainda faltam séries ativas, retenção canônica e os demais
consumidores/ensaios de toda a ferramenta. O plano não está concluído.

O Root também já publica um pai assinado da conclusão, com estatística e gráfico
histórico180 do mesmo ponto. O adaptador HTTP verifica um único corpo limitado,
sem recompor contexto/série ou consultar inventário. Textos completos têm páginas
canônicas de8KiB, com autorização HMAC pequena, vinculada a source/ponto e com
expiração limitada pela carência real; fragmentos só leem cabeçalhos pequenos e
sua página. Modal mostra frescor, preserva a versão aberta diante de notificações
e cancela respostas de seleção antiga. A promoção é explícita por source e
exige comparação independente integral corrente com fence original completo;
MATCH histórico de rebuild não substitui esse gate. Não houve promoção na VM
nem autorização para ativação por SQL. A série ativa
geral24–360 continua pendente.

O rebuild agora agenda comparações históricas por source, com pares duráveis
por execução e unidade paga no mesmo orçamento Root. Reconstitui o ponto antigo
na candidata a partir de insumos congelados, copia dependências (inclusive
ausências observadas) por PK e preserva o estado de inscrição e a distinção
entre revisão desejada e último completo. `BUILDING`/`DIRTY` e invalidação global
em curso aguardam, sem publicar zeros nem exigir repouso de toda a ferramenta.
Snapshots e política derivada invalidam apenas o par correspondente; mudança de
assinatura ou lacuna nos triggers exige uma rodada finita de invalidação dos
comprovantes. O fence de promoção é somente leitura. Pares obsoletos são limpos
por ponto/página antes de um novo replay, preservando protocolos desconhecidos.
Publicação, igualdade do conteúdo assinado/amostragem/política, comprovante e
liberação do pin original confirmam na mesma transação. A candidata não executa
um produtor independente que possa substituir o ponto histórico em comparação.
Schema84/GC36 só acrescentam controles derivados e tradução de cursores conhecidos,
sem ativação automática de leitores nem alteração da história já registrada.
Isso não encerra os leitores restantes, reconciliação do schema com a main,
ensaios de escala/UX e aceite operacional F5; nenhuma VM foi atualizada.

Para séries de sources ainda ativas, há agora uma captura específica de
segmentos e amostras de throughput. Não congela objetos, waves, fila nem textos
de decisões; por isso seu selo nunca é evidência de conclusão da source.
O Root guarda primeiras imagens antes de substituir o ledger/pertencimento,
conservando exclusões, reparenting e IDs baixos inseridos depois do ponto.
O mesmo kernel numérico aceita esse protocolo explícito e mantém resoluções
24–360, autoridade de medidas reais, reconstrução e limite de rede congelado.
Schema85/GC37 é uma expansão inativa: ainda faltam driver/agendamento coalescido,
publicação/frescor/comparação e migração do endpoint público de séries ativas.
Não há leitor promovido nem nova ação por GET/startup.

Schema86/GC38 acrescenta inscrições privadas de throughput, continuação no
Root e pais por resolução24–360. Captura uma vez, compartilha os intervalos e
medidas canônicos e descarta os eventos temporários de cada resolução em
páginas, sem apagar bins publicados. Mudanças relevantes coalescem enquanto o
ponto finito termina; pausa/captura ocupada/falha não apagam o último pai.
Reserva de serviço usa contador durável módulo3 para não roubar sempre a mesma
família antiga dos slots potência-de-dois. O produtor pode gastar vários passos
pagos na mesma cota Root, com savepoints e prazo compartilhado por página.
CLI administra somente inscrições privadas. O endpoint público não foi trocado:
ainda faltam assinatura/frescor/prova independente, ponte de geração e UX.
Enquanto essa ponte não existe, inscrições/pais presentes impedem a promoção
de geração com `SOURCE_SERIES_GENERATION_PENDING`, nunca são descartados.

Schema87/GC39 prepara essa ponte com certificados densos dos insumos de
throughput. Após congelar os históricos, o Root libera a cabeça de captura e
calcula, em páginas pagas, um digest de todas as imagens armazenadas, inclusive
ausências e owners estrangeiros. Cabeçalho e certificado só chegam a `SEALED`
juntos. O replay na candidata copia os insumos, não bins/pais antigos, refaz o
certificado e exige igualdade semântica antes de liberar o kernel numérico.
Pins indexados protegem o original contra retenção até liberação explícita.
Selos legados continuam legíveis, mas não recebem retroativamente essa prova.
Esse certificado verifica a cópia do ponto congelado; não é comparação contra
as tabelas originais nem a ponte completa de política/publicação. Essa ponte,
a assinatura/frescor e a migração HTTP/UX continuam pendentes, com a guarda
de promoção mantida e nenhum leitor ativado por essa migração.

Schema88/GC40 acrescenta o produtor privado da matriz histórica de throughput:
cada resolução conserva sua referência ao ponto original, e referências ao
mesmo ponto compartilham uma cópia certificada. A candidata reconstrói bins e
pais, verifica checksum/horário e rebasa revisões preservando a diferença entre
atual e desatualizado. Eventos temporários são podados com cursor durável;
cancelamento libera pins e registra retenção dos pontos privados em páginas.
Somente a próxima captura da source pareada é retida; trabalho finito em curso
pode terminar. O scheduler usa prefixos por estado/backoff, no máximo oito
candidatos, sem varrer filas inteiras para pular sources retidas. A migração
instala apenas metadados/índice: esse produtor ainda não está registrado no
validador automático. Seu `DONE` privado não é autorização de cutover; a guarda
temporária continua obrigatória até a integração de tracking/invalidação,
prova final e rollback, além dos gates públicos e operacionais pendentes.

Schema89/GC41 integra esse produtor ao validador Root com provas por source.
Triggers somente em pais/inscrições derivados invalidam a tentativa exata;
contador de tráfego já desatualizado e cursores de execução não reiniciam a
prova. O escritor bloqueia a linha da prova antes de publicar na candidata e
restaura apenas sua própria tentativa na mesma transação. Reparo de tracking
ou troca da chave dispara revalidação paginada. O gate de cutover é READ ONLY,
exige cobertura e MATCH e usa índice parcial de provas não confirmadas; o
diagnóstico conservador antigo do produtor não é mais a entrada de promoção.
O Root real já foi validado localmente reconstruindo uma matriz parcial
pausada, revertendo uma falha transacional e promovendo a cópia correta.
Isso ainda não promove o leitor HTTP de throughput nem substitui sua prova
nativa independente. Pontos legados sem selo denso/ABORTED, demais consumidores,
envelopes/frescor/UX/escala e aceite operacional continuam gates separados.

## Manutenção persistente e atualização segura (protocolo 1)

O [plano concluído de manutenção e atualização segura](../operacional/plan/ok/plan-ok-maintenance-mode-and-safe-updates.md)
registra a implementação e o aceite operacional em 02/12/2026. O schema 19 adiciona uma
barreira separada dos estados de domínio: `maintenance_control`, `maintenance_runs`,
`maintenance_participants` e `maintenance_operations`. Admissão e entrada em
manutenção usam a mesma linha bloqueada transacionalmente. Cada operação permanece
registrada inclusive entre commits e chamadas cloud; desconhecimento não expira
por heartbeat. Os cinco executores reconhecem a geração em repouso.

O atualizador aguarda checkpoints e revalida a barreira, preservando backlog,
polling e jobs AWS já aceitos. Sucesso/falha/rollback não liberam processamento.
Banner fixo e Configurações → Manutenção oferecem encerramento manual ADMIN+CSRF,
sem sobrescrever pausas/drenagens anteriores. Consultas de segurança são verificações
de existência e amostras limitadas, não totalizações de milhões de objetos.

O [runbook de manutenção](maintenance-and-safe-update-runbook.md) distingue a
primeira instalação supervisionada dos updates subsequentes. Um preflight
persistente no host contém rollback para executores antigos sem protocolo.
O aceite da VM foi registrado separadamente na R04: atualização pela console,
retenção da manutenção após reboot confirmada pelo operador e retomada de cópias
comprovada por SQL na revisão `8a015bf`. Ensaios locais não autorizam novas
intervenções na VM; rollback em produção não foi provocado para esse aceite.

## Bloqueio persistente de autenticação AWS (schema 20)

`aws_auth_blocks` interrompe novos despachos após a primeira falha estruturada
`InvalidClientTokenId` em `AssumeRole`/`GetCallerIdentity`, inclusive quando
encadeada por outra exceção. O contexto é a conexão + região + endpoint STS/CA
efetivos da source (respeitando seu snapshot congelado). Sources que compartilham
esse contexto aguardam juntas; outras conexões/perfis continuam operando.
Um 403 genérico, AccessDenied, ExpiredToken e OCI 401 não acionam essa política.
O tratamento limitado de OCI 401 permanece separado.

Não existe timer de desbloqueio nem criação periódica de tarefas para o contexto
bloqueado. Reservas não iniciadas são liberadas e erros de renovação STS durante
a cópia preservam checkpoints multipart. Falha de setup/controle conserva a
tarefa existente em READY; um dispatcher já concluído não implica entrega dos
objetos pendentes. O bloqueio é separado das pausas de operador e não cancela
tarefas pendentes.
Leases próprios/expirados podem ser recuperados para liberar checkpoints sem I/O
AWS. A prioridade de restores continua válida entre fontes executáveis.

ADMIN acessa **Configurações → Conexões AWS → 🔐 Bloqueios de autenticação AWS**.
A prévia é local e não lê Secrets nem chama AWS. Após corrigir a causa, confirmar
o checkbox e clicar **Validar credenciais e desbloquear**. O POST usa a versão
atual do Secret OCI e o mesmo caminho de autenticação do worker: migration role,
região/perfil congelado, AssumeRole e GetCallerIdentity com conta esperada.
Não testa cada permissão S3. CSRF, confirmação e barreira de manutenção são
obrigatórios. Configuração ou incidente alterado durante a validação invalida
o desbloqueio; um pré-check genérico bem-sucedido não libera esse contexto.

Eventos de bloqueio (um por abertura), validação falha, retenção do trabalho e
desbloqueio são auditados sem chaves, tokens ou mensagens arbitrárias do provider.
O desbloqueio não solicita restore nem reenvia jobs aceitos: o processamento
normal retoma o trabalho pendente, respeitando agendamentos, validade das cópias,
pausas e drenagens existentes. Falhas históricas anteriores não são varridas nem
reprocessadas automaticamente. Após atualizar uma instalação antiga, a próxima
falha estruturada abre o bloqueio; não se interpreta texto histórico como prova.

Migração expansiva: uma tabela vazia, sem backfill de inventário ou ativação de
cloud, preservando os checksums anteriores. Esta correção é independente dos
modelos persistidos da console.

Validação local da correção: suíte específica/HTTP/isolamento/migração/discovery
com **95 aprovados e 1 ignorado** (concorrência PostgreSQL na variante SQLite),
contrato operacional **311 aprovados** e Chromium **3 aprovados**. O complemento
de abertura pelo botão real da lista passou separadamente (**1 aprovado**,
sobreposto ao teste do modal). As chamadas a AWS/OCI foram simuladas; não houve
validação de credenciais reais nem intervenção na VM. A regressão ampla inicial
apontou um simulador de SQL sem suporte à nova consulta de bloqueios; ele foi
ajustado no teste focado, mantendo a exigência de `FOR UPDATE OF` nas tabelas de
claim. Os checkpoints de discovery e o bloqueio confirmam juntos na mesma
transação, inclusive no SQLite de conexão compartilhada.

## Presença concorrente e diagnóstico PostgreSQL

O heartbeat anônimo de `console_presence` usa um único `INSERT ... ON CONFLICT
DO UPDATE` por sessão. Requisições concorrentes não disputam um INSERT após um
SELECT; `first_seen_at` é preservado e um heartbeat atrasado não faz
`last_seen_at` retroceder. Não há mudança de schema para essa correção.

O bundle detecta a extensão opcional `pg_stat_statements`, seu schema e as
colunas de tempo disponíveis antes de consultar até 20 fingerprints. Aceita os
nomes de tempo atuais e legados, sem exportar o texto SQL. A ausência da extensão
é declarada em `optional.statement_fingerprints`, não como erro de programação.
Quando a coleta falha, mantém a classe em `errors` e acrescenta SQLSTATE e motivo
sanitizados em `error_details`; cada consulta continua isolada em savepoint.
Os demais contadores, locks e estatísticas de tabelas permanecem disponíveis.

Esta correção **não habilita a extensão automaticamente**. Se o bundle indicar
`EXTENSION_NOT_INSTALLED`, `PRELOAD_REQUIRED` ou `INSUFFICIENT_PRIVILEGE`, a coleta
de fingerprints depende da configuração/permissão correspondente do PostgreSQL,
em uma intervenção administrativa separada. Não há instalação de extensão,
alteração de grants ou reinício de serviços pelo coletor. Serviços ativos na
coleta são evidência de saúde, não um defeito a corrigir.

Validação específica: **17 testes aprovados**, incluindo oito heartbeats
concorrentes da mesma sessão no PostgreSQL, timestamp atrasado em PostgreSQL e
SQLite, savepoint após erro SQL real, extensão ausente, falta de privilégios,
preload ausente e consulta atual/legada em view isolada com limite de 20 linhas.
Sem chamadas AWS/OCI ou alteração da VM.

## Recuperação

PostgreSQL, backups lógicos locais, WAL, logs e releases residem no boot volume persistente. Uma policy automática de backup do boot volume deve ser associada à VM, com retenção padrão de 35 dias para cobrir a quarentena do ambiente antigo. Backup local acelera restauração, mas o backup do volume protege contra perda da VM ou do disco.

O `user_data` do cloud-init é intencionalmente ignorado em atualizações Terraform: ele só executa no primeiro boot. Uma atualização de release nunca pode substituir uma VM que contém o banco de controle.
