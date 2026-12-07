# Proteção imediata da API contra consumo excessivo de memória

Esta entrega é independente da refatoração dos modelos persistidos. Não altera
schema, waves, tarefas, credenciais, políticas AWS/OCI ou a trava de manutenção.

## Contenção no launcher de produção

`scripts/start-runtime.sh` calcula o orçamento da API antes de executar migrações
ou substituir contêineres. O contêiner `raijin-app` e o processo temporário de
migração recebem limites finitos de memória e CPU:

- RAM: 8% da memória física do host, arredondados para baixo em MiB. Num host de
  30 GiB, aproximadamente 2,4 GiB, em vez de toda a memória da VM.
- CPU: 7,5% da capacidade lógica do host. Não é um limite para os workers.
- Memória + swap: igual ao teto de RAM; a API não recebe uma reserva adicional
  de swap capaz de voltar a esgotar a swap do host.

O perfil padrão requer pelo menos 8 GiB de RAM. Falha de leitura da capacidade,
argumentos inválidos ou limites não confirmados impedem a inicialização sem
limites. Após iniciar a API, o launcher consulta o PID e lê os limites reais de
memória, swap e CPU em cgroups v1/v2. Se a conferência falhar, tenta parar somente
`raijin-app` e encerra com erro; não remove dados nem para PostgreSQL/workers.
Hosts sem controladores disponíveis precisam de correção administrativa; não
há fallback silencioso para execução ilimitada.

O Compose possui um padrão separado de desenvolvimento para a API: 2 GiB de
RAM, sem swap adicional e 1 CPU. Os demais serviços não herdam esses valores.

Limites são contenção, não uma garantia de sucesso de toda operação: uma
alocação acima do teto pode encerrar/reiniciar a API e interromper requisições.
Eles não dispensam corrigir leituras grandes nem limitam outros processos.

## Leituras automáticas da console

- A lista de sources informa `inventory_objects` usando apenas o contador
  confiável já persistido. `null` significa desconhecido. Não executa uma nova
  contagem integral para preencher esse campo.
- O refresh da lista de waves usa somente `/waves/heads` quando a contagem é
  desconhecida ou maior/igual a um milhão. Um re-discovery com zero objetos
  novos não pode desativar essa proteção. As ações e identidades continuam
  disponíveis; totais não calculados não são apresentados como zero.
- A leitura detalhada de waves consulta apenas o relatório resumido dos
  snapshots, sem buscar `objects_json` ou `manifest_csv`. Os históricos são
  preservados no banco.
- O acompanhamento de auditorias calcula contagens, bytes e taxas no SQL,
  sem materializar a lista de objetos em Python. Mantém os resultados e aplica
  o prazo de consulta operacional já usado na API.

## Validação e aplicação

Os testes usam históricos sintéticos de 32 MiB em PostgreSQL isolado, verificam
a projeção SQL e o pico de alocações Python, exercitam o JavaScript real no
Chromium e simulam conferência cgroup v1/v2 e falhas dos adaptadores do launcher.
Nenhuma carga de validação é enviada a AWS, OCI ou produção.

Depois da atualização controlada, conferir no host:

```bash
sudo podman stats --no-stream raijin-app
sudo podman inspect --format '{{.State.Pid}}' raijin-app
```

O limite da API deve ser muito inferior à RAM total da VM. O launcher também
confere o cgroup; apenas `Up` não comprova aplicação dos limites nem saúde da API.
Um reinício simples de um contêiner antigo não adiciona os novos limites: a
atualização precisa recriá-lo pelo launcher novo. A manutenção continua exigindo
liberação manual após os probes e a revisão operacional.

Esta entrega não ativa a pausa cooperativa de discovery por pressão, não
modifica limites dos workers/PostgreSQL e não torna todos os exports históricos
streaming. Essas proteções continuam como trabalho separado; não repetir um
re-discovery de milhões de objetos supondo que já estejam concluídas.

Referência: [limites do Podman](https://docs.podman.io/en/stable/markdown/podman-run.1.html).
