# Evidências do bundle de diagnóstico

O objetivo é explicar falhas reais, não copiar toda a instalação. O formato ZIP
v1 permanece compatível; `manifest.json.evidence_revision=2` identifica a captura
ampliada. Não há migração de banco nem ativação de leitores ou serviços novos.

## Brechas cobertas pelos incidentes

| Incidente | Evidência acrescentada | O que permite distinguir |
| --- | --- | --- |
| API com dezenas de GB, OOM e reinício | `container-resources.json` e `container_evidence` no histórico do host | Pressão global versus limite do container; OOM, contagem e horário do reinício; RSS/swap/pico do processo e cgroup |
| Atualização presa em 15% / exportação órfã | `update-control.json`, manutenção já existente e início/identidade do processo | Revisão instalada/alvo, pedido, etapa, motivo e operação sobrevivente ao processo; não depende do período selecionado para os logs |
| Lock timeout e deadlock entre sources | `postgres-diagnostics.json.queries.blocking_sessions` | Arestas PID → bloqueadores, início do backend/transação, idade e espera, inclusive bloqueador ocioso em transação; sem SQL ou valores |
| Restore aceito pela AWS, mas polling falhou | `restore-attempts.json`, waves/tarefas enriquecidas | Job AWS aceito e contagens versus falha local, datas observadas, tentativas/falhas, executor, lease e reaprovação; não reenvia restore |
| Cadastro/remoção/importação falhando | Configurações, pipelines, recibos de ausentes e drafts de discovery | Ordem/fase do pipeline, ativação/revisão, entrega do CSV, aceite, consumo e progresso do discovery pontual; sem listas de arquivos |
| Botão salvar oscilando, sem requisição | `browser-gates.json` | Últimas transições do motivo do bloqueio, classe S3, método, source e revisão do JS; sem nome/conteúdo do TXT, caminho ou DOM |
| HTTP 422/500 sem causa útil | `http-errors.json` e linhas persistentes `HTTP_DIAGNOSTIC` no log | Request ID retornado em `X-Raijin-Request-ID`, rota-template, recurso, tipo/código e SQLSTATE quando disponível; validações por tipo/campo, import por categoria/linha |
| Resumos/CSV em preparação por horas | Jobs recentes e pendentes, metadados de artifacts e política de CSV | Trabalho aguardando, erro, tentativas, prazo, versão e TTL efetivo; complementa os checkpoints/turnos por source já existentes |
| Horários/revisões divergentes | UTC e hora local do host, NTP/fuso, boot/uptime, timezone/início do PG e recibos recentes do schema | Mudança de timezone versus relógio não sincronizado, reinício/processo diferente ou implantação incompatível |

As linhas `AWS_API_CALL` já incluem mensagem AWS sanitizada, código, HTTP status,
request ID e contexto disponível de source/wave. Foram preservadas, sem nova
chamada a AWS. Uma mensagem que o serviço não retornou não pode ser inventada
(por exemplo, determinados erros HEAD). Falhas antigas sem mensagem gravada não
podem ser reconstruídas pelo novo coletor.

## Telemetria opcional em Logs da aplicação

Ao gerar o bundle, a console consulta os processos e a configuração atual.
Sem telemetria ativa, segue sem pedir confirmação. Caso contrário, marque
as medições desejadas e clique em **Continuar**. Escape cancela antes da
coleta. A seleção vale só para esse envio, inclusive se a PAR for renovada;
não liga nem desliga a instrumentação. Hoje a mesma configuração habilita
Raiju (transferência) e Raikō::Shin (replanejamento).

O host coleta e sanitiza o período como antes. Durante a montagem, os
registros de telemetria são separados de `application-log.txt`. Somente
os selecionados com dados geram `telemetry/transfer.log` e/ou
`telemetry/controller.log`. O manifesto indica o tamanho inicial em
`collected_log_bytes`, o tamanho do log geral em `application_log_bytes`
e as linhas por processo selecionado em `telemetry_samples`. Zero significa
que não havia registros identificados no período. Podman e journal podem
conter o mesmo evento: os totais são de linhas, não de eventos únicos.
Os registros não selecionados ficam fora do ZIP. Clientes antigos e a
página de emergência, sem `telemetry_processes`, mantêm o log integral.

## Limites e interpretação

- `api-latency.json` inclui uma seleção dos seis painéis globais a
  partir do mesmo anel de 2.000 requisições. A triagem usa essa seleção
  para não perder leituras ainda no anel, mas fora das últimas 1.000.
  Reiniciar a aplicação limpa o anel; não há histórico persistido novo.

- Capturas são independentes, não um snapshot atômico de toda a plataforma.
  `dataset-coverage.json` registra duração/disponibilidade, campos ausentes ou
  truncados e cobertura dos conjuntos legados. Os conjuntos novos trazem seu
  próprio `coverage`: `more=true` significa amostra, não coleção completa.
- Consultas operacionais antigas: até 1.000 linhas; novas: até 100, mais uma
  linha de prova de truncamento, sem `COUNT(*)`. A política tem uma linha.
  Células textuais são limitadas no SQL a 8.192 caracteres antes de chegar à API.
  Tarefas e CSVs pendentes têm seleção própria, para trabalho antigo não sumir
  atrás de sucessos recentes. Não há varredura de `objects` nem de resultados
  de restore por objeto, corpos de CSV, manifests ou snapshots históricos.
- Cada conjunto do banco tem timeout SQL de 2 s e lock de 250 ms, com rollback
  antes do próximo. Erro opcional não interrompe os logs/ZIP; o manifesto marca
  `partial` e `unavailable_datasets`. Desconhecido não vira zero.
- O timer existente coleta os containers fixos uma vez por minuto, por uma
  única chamada Podman com timeout de 4 s e campos explicitamente permitidos.
  O histórico mantém 120 amostras (duas horas), sem dar acesso Podman à API.
  Cgroup v2 ausente é informado; RSS/limites/reinícios ainda podem estar disponíveis.
  OOMKilled refere-se ao estado que o runtime retém; uma amostra não prova qual
  requisição causou OOM. Contadores cgroup se referem à vida daquele cgroup.
- Para OOM seguido de reinício entre amostras, o mesmo snapshot consulta até
  40 registros de memória do kernel nas últimas 24 h (timeout de 2 s). Guarda
  somente eventos de kill reconhecidos, data, boot, PID, nome curto e bytes;
  nunca a mensagem livre, paths/cpuset ou argumentos. Journal indisponível é
  informado, e ausência de evento não prova ausência de OOM. NTP/fuso usam uma
  consulta separada de até 1 s.
- A captura do host sobrevive ao reinício da API, mas não ao reboot da VM
  (`/run`). Captura antiga preserva sua data; arquivo ausente/corrompido é
  explicitamente indisponível. Só haverá o novo histórico depois da instalação.
- O navegador guarda até 40 transições por 24 h no armazenamento local da
  mesma origem/perfil. É evidência opcional e não confiável do cliente, não
  confirmação do estado atual do servidor. Storage bloqueado/corrompido não
  impede uso da tela nem upload; sem histórico válido o bundle informa ausência.
- Em `application-log.txt`, filtre `HTTP_ACTIVITY` e pareie `BEGIN` e `END` por
  `instance` (processo) e `request_id`. O início registra método, rota parametrizada
  e IDs numéricos permitidos antes do processamento; o fim inclui a duração até
  a saída do handler, inclusive streaming. O RSS é do processo, não da requisição.
  Um início sem fim perto de um OOM é um candidato, não prova de causalidade:
  confira o intervalo coletado, a retenção e eventuais perdas no journal.
  O mesmo evento pode aparecer no Podman e no journal. O fim não indica sucesso.
- O buffer HTTP tem 200 falhas por processo; linhas `HTTP_DIAGNOSTIC` também
  seguem o journal existente e sobrevivem ao reinício conforme sua retenção.
  Não se retêm bodies, query strings, cookies, tokens, SQL, binds nem texto bruto
  da exceção. Detalhes HTTP não classificados devem ser cruzados com os logs.
- Metadados passam por limpeza recursiva de credenciais, PARs, URLs assinadas e
  tokens. O coletor não inclui environment, mounts, command lines nem dados dos
  objetos. O log completo continua usando o coletor/período e proteção já existentes.

O envio pela PAR continua acessível em todos os estados de manutenção, com
ADMIN, autenticação e CSRF. API, banco de autenticação/configuração, coletor,
espaço temporário e rede OCI precisam funcionar. Coletar nunca retoma workers,
libera manutenção, reconcilia operações nem modifica o inventário.
