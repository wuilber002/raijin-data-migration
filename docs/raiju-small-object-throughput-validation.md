# Transferência de objetos pequenos — fix em andamento

Base: `67f5673`. As mudanças desta branch ainda não estão aprovadas para
produção nem publicadas. O bundle de 18/12 mostrou troca recorrente de coortes,
reserva demorada e baixa ocupação em amostras; não mede a operação posterior à
atualização das 18:47 nem representa todas as cópias.

## Alterações em validação

- Uma source comum pode continuar reabastecendo por até 64 admissões ou 30 s
  antes de ceder a outra source comum; esse limite é verificado entre ciclos,
  não é um prazo rígido durante consulta ou cópia bloqueada. Um concorrente
  restaurado continua sujeito à precedência existente sem aguardar o quantum.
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
  antes da última alteração de reabastecimento e deve ser repetida no código final.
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
- Pendente: repetir a matriz após todas as alterações, testar falhas, interrupção
  e arquivos grandes, medir consultas e ocupação/vazão comparando a base com a
  nova implementação; revisar custo de probes de concorrência em fila grande.
  Resultados locais sintéticos não substituem observação na VM operacional.
- A precedência atual pode fazer trabalho comum aguardar indefinidamente quando
  restauração continua chegando; o quantum comum não resolve esse caso. É
  preciso implementar e testar justiça limitada sem comprometer restores urgentes.
  O operador decidiu que, em risco iminente, restores têm prioridade integral
  até o risco diminuir; portanto, espera prolongada durante risco contínuo é
  admitida, e a alternância deve ocorrer quando não houver risco iminente.
  As regras existentes classificam risco por folga, previsão de transferência,
  orçamento de retry e reserva operacional; não se deve trocar esse cálculo por
  um prazo fixo independente do tamanho ou usar pontuação antiga sem validar.
