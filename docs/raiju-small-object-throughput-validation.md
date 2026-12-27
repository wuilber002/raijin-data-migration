# Transferência de objetos pequenos — validação e limites

## Fast Claim — comparação local com a base f0a8e493

PostgreSQL 16 isolado, sem AWS/OCI. No teste de 10.001 itens, cada lote
reservou quatro objetos distintos, com commit. A primeira reserva passou
de 505 para 551 ms; a mediana das nove seguintes caiu de 210 para 154 ms.
Para repetir, execute `test_repeated_small_claims_on_large_queue` com
`pytest -s` e a fixture PostgreSQL. Na base use `main.WaveAvailabilityCache()`
em vez de `worker.DispatchPriorityWindow()` no mesmo teste.

Em uma execução de `test_two_source_small_object_cohort_measurement` (96 + 1,
drenagem completa, quatro vagas, cópias simuladas), os retornos passaram
de 255 para 324/min, com 39 contra 25 reservas e 0,24 contra 0,30 cópias
ativas em média. O custo médio por reserva subiu de 106 para 116 ms.
São amostras locais sujeitas a ruído, não confirmações de entrega no OCI.
Na VM compare objetos distintos confirmados por minuto na mesma faixa
de tamanho, com a mesma concorrência e sem misturar períodos de manutenção.

Base: `67f5673`. O bundle de 18/12 mostrou troca recorrente de coortes,
reserva demorada e baixa ocupação em amostras; não mede a operação posterior à
atualização das 18:47 nem representa todas as cópias.

## Alterações em validação

- Depois de preencher a primeira coorte, o Raiju verifica a cada reposição
  se há P0 elegível ou restore urgente, crítico ou com duração desconhecida.
  Esses casos não aguardam o turno de equilíbrio. A autorização, a folga
  e os checkpoints não são substituídos por esse controle de rotação.
- Para um restore concorrente com folga, o turno inicial é de 64 admissões
  ou 15 s. Com a última coorte inteira de objetos de até 1 MiB, passa a
  256 admissões ou 45 s. Entre sources comuns são 512 ou 1.024 admissões,
  respectivamente, com o mesmo limite de 120 s. Vale o primeiro limite
  atingido, sempre entre lotes. Esses valores não são um intervalo de espera
  nem um prazo de entrega. Sem trabalho local, vagas podem ser emprestadas
  antes disso. Mudanças de perfil não reiniciam o relógio.
- Com duas sources aptas e sem urgência, a convidada pode usar até metade
  das vagas (arredondada para cima). Se a principal não tem fila pronta ou
  a convidada é prioritária por risco ou P0 elegível, o limite é a capacidade
  livre. Não há retirada de cópias em andamento. A escolha da convidada é
  revista após 64 admissões ou 15 s, ou antes disso se houver trabalho
  protegido. A renovação considera também as demais sources aptas.
- Para comparar cargas semelhantes, relacionar as cessões por mil entregas
  com `source_switch`, `guest_setup`, ocupação e entregas/minuto. Cessão
  não significa reinício. Medir também espera das demais sources e prazos
  dos restores; os testes sintéticos não demonstram ganho na VM.
- Depois de um turno produtivo com cessão ou nova tarefa, o Raiju tenta
  uma nova seleção global sem a pausa fixa de 5 s. A entrada passa pela
  barreira de manutenção e pela seleção normal de tarefas. Se não conseguir
  reservar trabalho, volta a esperar 5 s. Erros de execução mantêm o recuo.
  Não há mudança de lease nem cancelamento de cópias para cumprir o turno.
- Referência 692c6a6c, bundle 82bff86e6296: entre 07:02:47 e 07:04:58 UTC
  houve três intervalos de 5,68/5,32/5,68 s entre TASK_SUCCEEDED e o próximo
  TASK_CLAIMED de transferência. Depois da instalação comparar novamente
  esses intervalos, tempo até a primeira cópia, entregas/minuto por source
  e espera de restores urgentes sob carga equivalente. A retirada do sono
  fixo não elimina o custo da reconciliação e da nova seleção.
- O despacho carrega objetos de uma coorte delimitada em uma consulta, mas
  mantém estados, reservas, confirmação, integridade e tentativas individuais.
- Conclusões prontas são tratadas antes do próximo abastecimento, sem forçar
  uma rodada vazia só porque outro futuro terminou; handoffs continuam pelo
  caminho dedicado e verificações de pausa, região e expiração são mantidas.
- Uma source com rota regional não apta não é considerada concorrente apta,
  alinhando esse filtro à regra usada para assumir a tarefa.

## Evidências e pendências

- Linha de base antes das alterações: 71 testes passaram em SQLite; 80 casos
  foram ignorados, inclusive PostgreSQL. Não é prova de desempenho.
- Quatro testes de quantum e precedência passaram em SQLite e PostgreSQL;
  12 cenários do laço real com duas sources comuns passaram nos dois bancos.
- Reserva em lote, concorrência e expiração: cinco testes passaram e um caso
  SQLite foi ignorado por exigir locks PostgreSQL. Reabastecimento, expiração,
  alteração de região e handoff: 14 cenários passaram nos dois bancos.
- A matriz de 48 cenários de decisão entre sources passou em ambos os bancos
  após o cache de risco; a reserva individual de urgentes foi ajustada depois,
  com testes direcionados adicionais executados sobre essa alteração.
- Após as alterações de reserva e reabastecimento, 22 testes críticos passaram
  em SQLite/PostgreSQL e dois casos SQLite foram ignorados por exigir PostgreSQL.
- O probe de concorrência urgente não ordenou a fila comum de 10 mil itens no
  PostgreSQL isolado; os planos observados usaram menos de 200 blocos cada.
  Isso não certifica o plano nem o custo com a distribuição da VM operacional.
- Comparação sintética local com duas sources comuns, objetos de 1 byte e cópias simuladas: uma
  execução da tarefa concluiu 4 objetos em 2,529 s na base e 24 em 5,736 s
  na candidata. Isso compara uma tarefa, não a drenagem integral: a base cria
  outras tarefas depois da cessão. Não são taxas reais de AWS/OCI ou da VM.
- Com 4 KiB por objeto simulado, uma tarefa processou 4 objetos em 1,371 s na
  base e 24 em 6,262 s na candidata. Como a base precisa de tarefas seguintes,
  esse teste também não compara drenagem completa nem vazão de produção.
- Outra execução com instrumentação registrou 1 reserva em 645 ms na base e
  9 reservas com média de 162 ms na candidata; as quantidades e os momentos de
  cache não são equivalentes. Uma amostra não comprova redução do custo.
- Seis testes de concorrente regional inválido, quantum e precedência passaram
  em SQLite e PostgreSQL após incluir o filtro regional. A matriz de 48 cenários
  anterior a essa última alteração passou nos dois bancos.
- Após o filtro regional, 46 testes de isolamento de autenticação, métricas e
  cópias simuladas com falha/interrupção passaram; quatro casos SQLite foram
  ignorados por exigir PostgreSQL. A matriz maior ainda precisa ser repetida.
- Em uma execução local por caso com tamanhos mistos, sucesso, timeout e
  desligamento passaram na base e na candidata. No caso sem falha, a média
  amostrada de ocupação foi 0,54 na base e 0,41 na candidata, enquanto as
  durações foram 2,672 s e 2,358 s; amostra insuficiente para inferir ganho.
- Pendente: repetir a matriz completa após a reserva individual final e medir
  consultas, ocupação e vazão na VM com a distribuição real de filas. Os
  cenários direcionados de arquivos grandes, falhas e interrupção foram repetidos
  localmente; resultados sintéticos não substituem observação operacional.
- A decisão entre sources recalcula a urgência usando
  `transfer_priority`, sem depender apenas da pontuação persistida. Com prazo
  temporário e duração desconhecida, a decisão é conservadora. Sem risco
  urgente, o histórico persistido de seleção permite alternância; a cópia em
  andamento nunca é interrompida para fazer a troca. A consulta de limites
  combina a menor expiração e a maior previsão para evitar declarar uma source
  segura apenas pelo primeiro item. Quando esse limite indica risco, a decisão
  confirma a menor folga de um objeto real para evitar que uma combinação de
  objetos diferentes atrase uma source realmente urgente. Uma duração
  desconhecida continua sendo tratada conservadoramente.
- Testes novos de urgência com pontuação antiga, duração desconhecida,
  alternância e arquivo grande posterior passaram em SQLite e PostgreSQL.
  Uma amostra sintética isolada de 10.001 itens mediu 6,36 ms na agregação e
  61,20 ms na seleção completa, com 216 blocos na agregação. Não extrapolar
  para a distribuição e a carga da VM; a matriz final permanece necessária.
- A verificação foi estendida à concorrência entre duas sources com restores,
  após um teste encontrar um objeto grande urgente atrás de outro com prazo
  anterior. Nesse caminho ela pode ocorrer durante o reabastecimento. Os
  valores agregados são reutilizados por até um segundo, decisão autorizada
  pelo operador com limite máximo de 30 segundos. Novo risco ou elegibilidade
  que altera esses valores pode demorar até um segundo para ser reconhecido;
  o cálculo de risco é refeito com a hora atual. A autorização, pausa, região,
  estado, lease e expiração do objeto reservado continuam verificados fora do
  cache. O período não garante um prazo para iniciar a transferência, pois
  cópias já iniciadas chegam ao checkpoint seguro antes da cessão.
- Em nova execução local com 100.001 itens sintéticos, a seleção inteira levou
  231,31 ms; a agregação isolada levou 58,56 ms e acessou 2.015 blocos. A mesma
  execução mediu 24,08 ms e 216 blocos na agregação de 10.001 itens. A diferença
  de carga invalida extrapolações diretas, mas repetir essa leitura em cada
  conclusão pode recriar o gargalo que este fix pretende eliminar. A repetição
  com 10.001 itens e cache confirmou uma agregação em seis decisões; seleção
  completa sem cache 175,56 ms e média de 136,93 ms nas cinco repetições, sob
  carga local variável. Isso demonstra redução de consultas, não ganho de
  throughput real nem evidência de que o prazo de 30 segundos seria melhor.
- Com a janela de um segundo, os cenários de limite exato, novo risco e pausa
  passaram em SQLite e PostgreSQL. Isolamento de autenticação, tamanhos mistos,
  timeout e desligamento tiveram 38 testes aprovados e quatro ignorados.
  Em uma amostra por versão de drenagem completa de 25 cópias simuladas em duas
  sources, a candidata levou 8,510 s e a base 8,514 s; ambas atingiram quatro
  cópias simultâneas, com médias de 0,18 e 0,20 respectivamente. A amostra não
  comprova aumento de vazão ou ocupação e não usa AWS/OCI. A carga da VM e a
  comparação entre janelas de um e 30 segundos continuam não medidas.
- Uma execução por versão com 97 objetos pequenos em duas sources, incluindo
  todas as trocas de tarefa até a drenagem, levou 40,364 s na candidata e
  49,900 s na base. Ambas chegaram a quatro cópias simultâneas; ocupação média
  0,17 e 0,13 respectivamente. São dados sintéticos de uma única amostra por
  versão, com arquivos de 4 KiB e cópia simulada de 40 ms; não estabelecem
  distribuição estatística nem garantem melhora na VM com AWS e OCI.
- O teste de falso positivo entre sources passou em SQLite e PostgreSQL após
  confirmar a folga de um objeto real. A medição PostgreSQL sintética com
  10.001 itens registrou 228,06 ms para uma seleção que precisou confirmar
  risco; cinco seleções com cache tiveram média de 199,41 ms sob carga local.
  São amostras individuais; a consulta de confirmação e a consulta agregada
  ainda precisam ser avaliadas na distribuição e carga da VM operacional.
- A reserva da source também consulta o objeto de menor folga real quando a
  avaliação identifica risco. Os candidatos urgentes usam página limitada de
  até 64 IDs por no máximo um segundo, mas estado, prazo e lock são revistos
  no momento da reserva. O ID reservado é retirado da página; não se trata a
  página em memória como lease nem como confirmação de entrega. Os testes
  direcionados cobriram urgências sucessivas, reserva em grupo, disputa entre
  duas transações PostgreSQL e ausência de varredura em fila STANDARD: seis
  passaram e dois casos SQLite foram ignorados por exigirem locks PostgreSQL.
- Após o ajuste de pontuação individual, sete testes PostgreSQL passaram para
  urgência escondida, lote de urgentes, caches, prioridade entre sources e
  duas transações concorrentes. Outros quatro testes SQLite equivalentes
  passaram; não houve acesso aos serviços de produção.
- Após a reserva individual de urgentes, oito ciclos completos direcionados
  de transição entre sources passaram em SQLite e PostgreSQL. O conjunto de
  48 ciclos havia passado antes dessa alteração; não foi repetido integralmente
  após ela. Os testes são locais e não comprovam a vazão em produção.
- A repetição final dos três cenários de tamanhos mistos no PostgreSQL passou:
  sucesso, timeout e checkpoint de desligamento. As cópias são simuladas; não
  há validação real de conectividade AWS/OCI ou da taxa sob a carga da VM.

### Sobreposição de duas origens durante a cessão (21/12/2026)

Um único executor físico usa as vagas restantes quando a origem original
cede ou não tem itens prontos. A origem convidada requer tarefa elegível,
credenciais próprias e reservas individuais. Não há um segundo orçamento de
banda. Ao terminar a última cópia original, as convidadas em curso terminam
sem reposição antes de retornar ao seletor global. A reavaliação da origem
convidada ocorre nas oportunidades de reposição, com intervalo de 1 s.

Reprodução local: uma cópia de 10 GiB e sete itens de outra origem
(0, 0, 0, 0, 115, 114 e 115 B). Em SQLite e PostgreSQL foram testados
sucesso, falha de credenciais, timeout, parada e drenagem. Em PostgreSQL,
com threads reais e I/O de nuvem simulado, o teste
`test_cross_source_delivery_before_long_copy_returns` mantém a primeira
cópia aguardando a confirmação de 344 B da segunda origem e confere o
limite compartilhado de 100 Mbps. Não mede o desempenho dos provedores.

Na VM, comparar o horário de liberação dos objetos com o primeiro segmento
da nova origem, conferir sobreposição com a cópia inicial e ausência de
leases vencidos. Um evento SOURCE_YIELD continua válido: refere-se ao fim
da reposição na origem original, não à ociosidade de todo o executor.
