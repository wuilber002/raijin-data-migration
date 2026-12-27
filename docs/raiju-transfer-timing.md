# Diagnóstico de ocupação do Raiju

Em **Configurações → Operacional**, habilite **Diagnóstico de despacho Raiju**
e salve. A opção vem desativada e pode ser desativada novamente sem reiniciar
transferências. Cada despachante ativo verifica a configuração aproximadamente
a cada 30 segundos, entre ciclos; uma operação lenta pode atrasar essa leitura.
Se a leitura falhar, a coleta é desativada até a próxima consulta bem-sucedida.
Desativada, não há relógio, callback ou contagem por objeto; permanece apenas
uma consulta pequena e periódica, em uma thread independente, para detectar a
reativação sem bloquear o despachante. A fila e a thread
de log só são criadas quando uma amostra é emitida. Após desligar, uma última
amostra agregada pode ser emitida, e a thread já criada permanece ociosa.

O despachante emite amostras agregadas `RAIJU_TRANSFER_TIMING` no log do
container. A instrumentação usa relógio monotônico, não grava
novas linhas no PostgreSQL e não altera leases, prioridades ou a concorrência.
Ela não substitui as evidências duráveis de entrega OCI.

Depois de instalar a revisão, com a transferência ativa, coletar por exemplo:

```bash
sudo podman logs --timestamps --since 30m raijin-transfer-worker 2>&1 | rg 'RAIJU_TRANSFER_TIMING'
```

O nome do container acima é o utilizado pelo script de implantação da VM;
em Compose, confirme o nome com `sudo podman ps`. Os logs podem conter dados
operacionais: revise-os antes de compartilhar. As amostras de telemetria
contêm ID da source, mas não incluem chaves, nomes de objetos, credenciais,
mensagens de erro ou endpoints.

## Interpretação

- `completion_observation`: fim da função de cópia até o despachante observar
  o Future concluído. A marca de término vem de callback; uma corrida sem marca
  é contada em `unobserved_completions`, sem inventar duração.
- `slot_reuse`: fim observado da função até a próxima submissão no mesmo slot,
  dentro da mesma tarefa. Slots ainda sem sucessor aparecem em `open_slots`;
  drenagem, pausa ou redução deliberada de capacidade também podem alongar o
  intervalo. Não é uma medida isolada de gargalo.
- `executor_wait`: submissão até o início da função no executor local, não o
  início comprovado da primeira requisição de rede.
- `source_switch`: do commit final de um turno produtivo à primeira submissão
  do próximo turno de outra source no mesmo despachante. Inclui seleção e
  preparação; não mede o intervalo desde a última entrega OCI. Não contabiliza
  nova seleção da mesma source, pausa por ociosidade ou recuo após erro.
- `guest_setup`: tempo para obter o cliente AWS de uma source que compartilha
  vagas. É medido no turno da source principal e pode coincidir com cópias em
  andamento. Não somar esse valor como tempo ocioso da rede.
- `settle` e `settle_commit`: tratamento do resultado e commits identificados
  na conciliação; um commit pode englobar vários objetos. `claim`, `ready_count`,
  `priority_refresh`, `bandwidth_refresh`, `wave_reconcile`, `lease_renewal`,
  `capacity`, `capacity_policy`, `yield_check`, `critical_handoff`, `submit` e
  `refill_commit` medem as chamadas identificadas no
  ciclo. Não representam todo o trabalho de cada tarefa nem devem ser somadas
  como se fossem fases exclusivas de um único objeto. `claim` inclui a reserva
  inicial após a admissão da tarefa; a escolha da tarefa e a configuração dos
  clientes AWS/OCI permanecem fora dessas fases.
- Cada fase informa contagem, soma e máximo em milissegundos e contagens em
  faixas não cumulativas (`bucket_upper_ms`; a última faixa excede o último
  limite). A média é `sum_ms / count`; os percentis só podem ser estimados pela
  faixa. `occupancy_samples` são amostras feitas nas decisões de capacidade,
  não uma média ponderada no tempo. Combine-as com as medições de ocupação e
  vazão existentes no banco.
- `worker_calls.returned` indica retorno sem exceção da função, não aceite
  durável no OCI. `requested_bytes_by_size` corresponde aos tamanhos dos
  objetos associados às chamadas observadas, inclusive eventuais falhas; não é
  volume copiado. Consulte segmentos concluídos e evidência OCI para vazão.
- `ready_samples` resume a contagem usada pelo despachante, limitada ao teto de
  slots; não é a quantidade total de objetos na fila nem confirma que cada
  candidato possa ser reservado. `no_claim_reasons` contabiliza motivos
  observados por decisão; `claim_empty` pode incluir condições concorrentes e
  não comprova que toda a fila esteja vazia.
- `previous_cycle_gap_ms` mede, no mesmo processo e source, o intervalo entre
  o fim do contexto instrumentado anterior e o início do próximo. Inclui a
  finalização do ciclo anterior, a escolha seguinte e a preparação dos clientes;
  não significa necessariamente tempo com todos os Raijus ociosos. É ausente
  após reinício, ausência de referência ou intervalo superior a um dia.

Prioridade para cada reserva continua sendo atualizada e validada no caminho de
admissão. Atualização adicional de prioridades, banda e reconciliação das waves
é agrupada em intervalos curtos, sem substituir as verificações de manutenção,
drenagem, região, autenticação, estado e expiração em cada reserva.

A emissão é assíncrona, limitada em memória e a aproximadamente uma linha por
source por minuto por processo. Janelas podem ser omitidas por limitação ou
fila de log cheia; `suppressed_windows` indica omissões conhecidas desde a
última emissão. A saída é best-effort e pode se perder em interrupção. Não some
essas amostras como se fossem uma série completa ou use ausência de linhas para
concluir que não houve transferências.
