# Despacho dos Raijus: filas em memória, ZeroMQ e PostgreSQL

**Registro de decisão e plano de retomada · 20/12/2026 · base `9a0221c8`**

**Decisão de direção:** começar com filas em memória, prototipar ZeroMQ para comunicação entre processos e manter o PostgreSQL como fonte oficial. Isolar o transporte para poder adotar NATS, inclusive JetStream, sem reescrever o planejamento ou a cópia. **Não implementado.** A escolha definitiva do transporte depende dos testes. Este plano não autoriza uma migração, nem altera o comportamento da versão instalada.

**Por onde retomar:** medir o fluxo atual, depois testar um planejador local que mantém uma janela de candidatos. Não começar instalando um broker nem removendo tabelas. A primeira pergunta é quanto trabalho por arquivo conseguimos evitar mesmo sem mudar o transporte.

## Problema e evidências

Em um projeto de quase 2 PB, a rede pode ficar ociosa mesmo havendo milhares de objetos prontos. Para objetos de poucos KiB, escolher, reservar e concluir um trabalho pode demorar mais que a cópia. O indicador principal nesse perfil é **arquivos distintos confirmados no OCI por minuto**; Mbps continua essencial para objetos grandes. Vagas aprovadas, slots distintos observados e o marcador +N da interface não medem ocupação média.

Já reduzimos retenção de segmentos na sessão, custo de reserva e operações da cópia direta. O finalizador assíncrono separou o fechamento de fila, segmento e lote da gravação da evidência pelo worker. Ele permanece limitado a um lote pendente por despachante; erros e trocas de vaga por prioridade seguem o fluxo síncrono. Ver [despachante](../app/real_worker.py), [finalizador](../app/transfer_finalizer.py) e [telemetria](raiju-transfer-timing.md).

No [ensaio sintético do finalizador](../tests/test_raiju_refill_performance.py), com PostgreSQL isolado, duas fontes e cópias simuladas, observamos:

| Objetos | Síncrono (arquivos/min) | Assíncrono (arquivos/min) |
| ---: | ---: | ---: |
| 25 | 323 | 428 |
| 64 | 303 | 453 |
| 97 | 304 | 303 |
| 97, repetição sem outras suítes | 302 | 394 |

A variação impede prometer um ganho fixo. Esses números **não** medem ZeroMQ nem produção. O banco pode ser um gargalo, mas mudar o transporte mantendo as mesmas consultas, gravações e locks por arquivo pode até piorar o desempenho. Agrupar 600 decisões em seis chamadas de 100 reduz as idas ao banco nessa etapa, não necessariamente as linhas modificadas, o WAL ou a carga total. Não assumir redução de 99% da carga.

## O que pode ser perdido e reconstruído

| Classe | Conteúdo | Regra de recuperação |
| --- | --- | --- |
| Volátil | Candidatos, ranking, fila urgente e normal, disponibilidade, estimativas, notificações de trabalho, amostras intermediárias | Recalcular a partir do estado oficial; exigir novo registro dos executores. |
| Híbrida | Progresso, métricas, contadores, previsões, histórico de segmentos e lotes | Consolidar em lotes limitados. Diferenciar amostras descartáveis de checkpoints e histórico recuperável. |
| Durável | Inventário e revisão, projeto, source, wave, aprovações, prazos de restore, bloqueios, manutenção, geração, tentativa, lease, checkpoint multipart, evidência OCI, resultado, falha e retry | Persistir transições críticas antes de reconhecê-las. A fila em memória nunca é a única prova de trabalho devido ou realizado. |

**Teste para retirar uma fila do banco:** se o processo perder toda a memória agora, é possível descobrir com segurança o que falta, o que está em andamento e o que já foi entregue? Se não, manter o registro durável. Começar pela transferência contínua; avaliar discovery, restore, auditoria e outras filas separadamente. Não colocar solicitações externas com custo ou efeitos irreversíveis numa fila apenas volátil.

## Arquitetura proposta

```text
PostgreSQL → Raikō::Shin (planejamento em lotes)
                 ├── candidatos urgentes ─┐
                 └── candidatos normais ──┴→ dispatcher → adaptador → Raijus
                                              │                       │
                                     reservas duráveis           S3 → OCI
                                              │                       │
PostgreSQL ← finalizador e reconciliação ← resultados via adaptador ──┘
```

O diagrama é lógico; os componentes não precisam nascer como serviços separados. O transporte leva controle, identificadores e resultados, nunca o conteúdo dos arquivos ou segredos. Na primeira etapa, manter a gravação atual de evidência pelo worker. Antes de remover o acesso remoto ao banco, transferir essa responsabilidade para um serviço central com protocolo durável de confirmação.

### Planejamento e reabastecimento

1. O planejador lê páginas limitadas, elimina duplicatas por objeto e revisão e calcula prioridade antes da demanda. Não carrega o inventário inteiro. Reutilizar o ranking existente, não criar dois algoritmos concorrentes.
2. Uma fila urgente tem precedência integral enquanto houver risco real de expiração. Considerar prazo, tamanho, taxa estimada e margem para terminar. Fora do risco, preservar a preferência de restores e a rotação justa entre sources. Alertar se a fila comum ficar represada. Ver [política de troca](restored-transfer-handoff.md).
3. A validade de uma decisão não é o prazo do restore nem a validade do lease. Ao vencer o TTL, descartar o candidato e reavaliar, sem alterar o objeto ou solicitar restore. Promover candidatos sem duplicá-los. Invalidar decisões ao mudar a configuração relevante.
4. O dispatcher atende vagas disponíveis sem esperar a coorte. Antes de reservar, revalidar individualmente estado, revisão, prioridade, expiração, rota, autorização, pausa, drenagem, manutenção e capacidade. Reservar em transação curta, com identidade por item e tentativa. Somente publicar trabalho após commit. Não manter locks durante a comunicação.
5. Limitar filas, admissões e resultados pendentes. Ao atingir o máximo, suspender a produção; sob pressão do finalizador, reduzir ou parar novos despachos sem descartar resultados. Não usar pré-seleção como reserva antecipada de centenas de objetos.

**Hipóteses para ensaio, não parâmetros de produção:** com 16 vagas, experimentar janela de 512 candidatos, reabastecimento abaixo de 128, teto de 1.024 e heartbeat a cada 5 s. Reavaliar o risco entre fontes em no máximo 30 s, limite aceito para o planejamento, ou antes se o prazo exigir. Nunca relaxar a verificação individual. Dimensionar a janela pelo consumo e custo de reposição. Para pequenos, testar mais concorrência apenas se arquivos/min crescerem sem saturar banco, CPU, memória, provedores ou prejudicar multipart; não elevar o teto automaticamente.

## Contrato independente do transporte

O domínio decide prioridade, propriedade, prazos, retry e conclusão. Definir portas para registrar capacidade, solicitar e atribuir trabalho, transmitir controle, reportar resultados e confirmar persistência. Implementar primeiro um adaptador local de teste, depois ZeroMQ e, se necessário, NATS. Não expor sockets, tópicos, envelopes específicos, confirmações de broker ou bibliotecas ao planejamento e à cópia.

| Mensagens propostas | Semântica |
| --- | --- |
| `REGISTER`, `READY`, `HEARTBEAT` | Identidade autenticada da instância, grupo, capacidades e vagas. Heartbeat não concede propriedade. |
| `ASSIGN`, `ACK`, `STARTED` | Atribuição autorizada, recebimento e início são eventos diferentes. ACK não prova entrega no OCI. |
| `PROGRESS` | Progresso observável; não substitui checkpoints necessários à retomada. |
| `COMPLETED`, `FAILED`, `COMMITTED` | Resultado com evidência ou erro classificado; confirmação definitiva somente após transação durável. |
| `DRAIN`, `STOP` | Suspender admissões e encerrar em limite seguro. Confirmar o estado central ao reconectar. |

Envelope versionado: ID de mensagem, correlação, tipo, geração do controlador, executor e instância, grupo, projeto, source, wave, item, objeto e revisão, tentativa, token de reserva, validade e dados mínimos conforme o tipo. Deduplicar pelo efeito de negócio, não apenas pelo ID da mensagem. Não registrar tokens ou credenciais em logs. Negociar compatibilidade durante atualizações.

**Semântica mínima:** admitir perda, duplicação, atraso e reordenação no transporte. Recuperar trabalho por reavaliação, timeout e reenvio; garantir uma única conclusão lógica por entrega válida. Não prometer uma única chamada ao OCI. ACK do broker, se houver, não substitui COMMITTED. Executar a mesma suíte de contrato contra cada adaptador, inclusive desconexão, pressão e encerramento. Ao trocar de transporte, drenar o antigo e trocar a geração antes de habilitar o novo; nunca permitir dois despachantes independentes para o mesmo trabalho.

### Escolha da tecnologia

| Opção | O que fornece | O que fica no Raijin |
| --- | --- | --- |
| Fila em memória | Ordenação e comunicação local sem serviço adicional | Limites, justiça, reconstrução e sincronização. Não conecta pods por si só. |
| ZeroMQ, candidato inicial | Comunicação sem broker obrigatório; estudar ROUTER/DEALER para atribuição por identidade e vagas, em vez de distribuição cega por PUSH/PULL | Protocolo de ACK, repetição, detecção de falhas, pressão, reconexão, observabilidade e recuperação. |
| NATS JetStream, alternativa | Consumo por demanda, ACK, reentrega e armazenamento em memória ou arquivo | Definir retenção, limites e momento do ACK; manter as regras de negócio. NATS Core sozinho não equivale ao JetStream. |
| RabbitMQ, alternativa | ACK de consumidor, confirmação de publicação, prefetch e reentrega | Configurar durabilidade e consumidores; manter identidade de execução, reconciliação e integridade. |

Persistência, replicação e replay de toda mensagem não são indispensáveis para candidatos reconstruíveis. Recuperar trabalho, controlar duplicatas e pressão, autenticar executores e verificar a entrega são indispensáveis. Integrar falhas permanentes ao fluxo operacional existente em vez de reenviar indefinidamente um AccessDenied. Considerar JetStream se a manutenção do protocolo, a alta disponibilidade ou a necessidade de replay superar a vantagem do ZeroMQ. Não há equivalência de confiabilidade ou superioridade de desempenho comprovada.

Referências: [padrões de confiabilidade ZeroMQ](https://zguide.zeromq.org/docs/chapter4/), [RabbitMQ: confirmações](https://www.rabbitmq.com/docs/confirms), [JetStream: consumidores](https://docs.nats.io/learn/jetstream/pull-consumers) e [armazenamento](https://docs.nats.io/learn/jetstream/your-first-stream).

## Falhas, retomada e operação distribuída

Reaproveitar `renew_lane_leases`, `recover_expired_continuous_item_leases`, `recover_expired_continuous_lane_leases`, `reconcile_completed_continuous_item_leases`, checkpoints multipart, política de retry e o finalizador. Hoje o token protege o fechamento assíncrono da fila; **não impede por si só uma escrita tardia no OCI**.

| Falha a injetar | Resultado exigido |
| --- | --- |
| Queda após reservar, antes de enviar; ASSIGN ou ACK perdido | Reconciliar tentativa e reserva antes de reatribuir. Ausência de ACK não prova que a cópia não iniciou. |
| Mensagem duplicada, fora de ordem ou de geração antiga | Não iniciar cópia indevida, regredir progresso ou contabilizar duas vezes. |
| Executor isolado, pod removido ou queda durante multipart | Parar novas atribuições, confirmar propriedade e retomar em checkpoint seguro. |
| OCI aceitou, mas o executor caiu antes de registrar | Consultar identidade, revisão, tamanho e evidência confiável no destino antes de reenviar. Se inconclusivo, bloquear para reconciliação; não confirmar por tamanho apenas. |
| COMPLETED ou COMMITTED perdido | Reter e repetir resultado até confirmação; após perda do executor, reconciliar pelo estado durável e pelo destino. Repetir confirmação sem duplicar efeitos. |
| PostgreSQL indisponível ou finalizador saturado | Suspender admissões, limitar pendências, não confirmar sem commit. Validar recuperação após perda simultânea da memória. |
| Reinício, atualização, partição ou dois controladores | Garantir autoridade única por escopo com geração persistente. Recusar comandos antigos, preservar manutenção e drenagem. |
| Restore expirado, troca de rota, 401 ou acesso negado | Bloquear despacho inválido, aplicar tratamento específico e exigir nova aprovação quando aplicável. |

**Bloqueador para execução remota:** escolher e provar proteção da escrita final no destino, inclusive commit multipart, contra um executor antigo ainda vivo. Avaliar escrita condicional ou destino temporário por tentativa com publicação controlada. Se não houver garantia, não autorizar tentativa concorrente enquanto a anterior estiver ambígua. Proteger o banco não basta.

Na retomada: adquirir autoridade, reconciliar execuções e resultados incertos, recuperar leases vencidos, registrar novamente workers e reconstruir apenas a primeira janela de trabalho seguro. Medir o tempo até a primeira confirmação; reinício em segundos é objetivo, não garantia.

Para VMs e Kubernetes, respeitar o [plano de grupos de Raijus](raiju-groups-implementation-plan.md): associação exclusiva, drenagem antes de troca e credenciais locais. Autenticar mutuamente, cifrar o canal e autorizar por grupo e projeto. Planejar registro dinâmico, identidade por instância, prontidão, encerramento cooperativo, remoção abrupta e atualização gradual. Avaliar grupos por localização e perfil de tamanho. A meta é permitir Raijus sem conexão direta com o PostgreSQL, não expor o banco a cada pod.

## Entregas independentes e critérios de decisão

| Etapa | Entrega e evidência para avançar |
| --- | --- |
| 0 | Repetir a linha de base com o finalizador atual, sem trocar transporte. Registrar versão, carga e condições. |
| 1 | Planejador independente em modo de comparação, sem reservar. Verificar divergências de elegibilidade, justiça e urgência. |
| 2 | Filas locais limitadas, TTL e reconstrução. Demonstrar reabastecimento sob pressão, sem candidatos inválidos admitidos. |
| 3 | Reservas em pequenos lotes. Medir SQL, locks e custo de escrita por confirmação; preservar recuperação individual. |
| 4 | Dispatcher com contrato independente e adaptador local. Testar protocolo e falhas antes da rede. |
| 5 | Adaptador ZeroMQ entre processos. Comparar com o local sob a mesma carga e decidir se vale manter. |
| 6 | Recuperação distribuída, proteção no destino e testes da matriz de falhas. Bloquear expansão se houver resultado ambíguo sem tratamento. |
| 7 | Piloto com Raiju remoto em VM, sem acesso direto ao banco, com identidade, autorização e drenagem. |
| 8 | Pods Kubernetes: escala horizontal, partições, substituição de pods e atualização sem perda de trabalho. |

**Medição:** repetir janelas comparáveis com pequenos (incluindo zero bytes e 4 KiB), grandes, multipart, carga mista, múltiplas fontes e restores urgentes. Separar simulação de produção. Comparar mediana e p95 de claim, espera por vaga, intervalo entre cópias, fechamento e locks; ocupação média ponderada pelo tempo, arquivos distintos confirmados/min, Mbps, profundidade e idade das filas, descartes por TTL, retries, duplicatas, falhas, reconciliações, SQL por arquivo, WAL, conexões, CPU e memória. Monitorar também o impacto nas leituras gerenciais.

**Antes do piloto:** acordar metas numéricas de ganho, tolerância para arquivos grandes e tempo de recuperação com base na etapa 0. Exigir zero confirmação falsa, perda silenciosa, sobrescrita indevida ou violação de pausa, autorização e integridade nos testes. Não avançar só por aumento de Mbps ou de vagas ocupadas. Se houver regressão, interromper admissões, drenar, reconciliar, invalidar a geração e retomar pelo caminho anterior com o estado oficial preservado.

**Pendências para a retomada:** definir dono e eleição do dispatcher por escopo, proteção da escrita OCI, retenção segura de resultados sem acesso ao banco, limites de memória, timeouts e orçamento de conexões. Não criar novos parâmetros operacionais antes de medir a necessidade.

Leituras locais: [validação de pequenos objetos](raiju-small-object-throughput-validation.md), [contenção do replanejamento](replan-dispatch-contention.md), [observabilidade do despacho](raiju-dispatch-observability.md) e [ensaio de objetos grandes](large-object-test-runbook.md).
