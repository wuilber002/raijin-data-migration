# Raikō::Kei — estatísticas persistidas

Nome na interface: **Raikō::Kei**. Identificador: `raikou-kei`.
Container: `raijin-raikou-kei`. Entrada: `python3 -m app.statistics_worker`.

## Retomada experimental da timeline

Em teste isolado, o produtor único pode ser iniciado com
`python3 -m app.statistics_worker --resume-private-timeline GERACAO`.
Informe o identificador de uma geração já cadastrada (32 dígitos
hexadecimais minúsculos). Use essa entrada no lugar do comando normal
do Kei, nunca em paralelo. Ela não habilita leitores nem promove dados.
Sem a opção, a inicialização continua sem solicitação privada.

## Responsabilidade e isolamento

Kei é o único produtor de estatísticas do runtime. Shin continua responsável
pelo planejamento e hospeda somente os consumidores de CSV/agendamento/PAR;
seu processo não chama a consolidação nem a ativação de resumos. Uma entrega
lenta ou uma PAR inválida não ocupa um turno do Kei.

O produtor usa um pool próprio de duas conexões PostgreSQL, sem overflow, e
não recebe o arquivo de configuração OCI. O lock transacional advisory do
consolidador continua obrigatório. Não há um segundo banco, fila externa ou
segundo algoritmo de contagem. O modo Python `combined` existe apenas para
compatibilidade de chamadas embutidas/testes, não para o launcher de produção.
As conexões se identificam como `raikou-kei` no PostgreSQL. Conexão e consultas
têm prazo padrão de cinco segundos; espera de lock, um segundo. As unidades
de consolidação preservam seus limites locais mais restritivos.

## Continuidade e segurança

- Reutiliza geração, recibos, contribuições, rodízio e checkpoints existentes.
  Instalar/reiniciar o Kei não dispara rebuild nem zera progresso.
- A construção inicial continua limitada por lote, memória e prazo; após a
  publicação, mantém o caminho diferencial já existente.
- O ledger e os fences de discovery continuam transacionais; a extração não
  elimina locks de source para aparentar ganho de desempenho.
- Cada unidade tem admissão de manutenção como `raikou-kei`. Durante a trava,
  publica `HELD`, sem preparar ou consumir. A unidade admitida termina antes
  de confirmar repouso; falha na confirmação encerra o processo, sem READY.
- SIGTERM/SIGINT pedem parada entre unidades. O supervisor pode reiniciar o
  container usando os checkpoints duráveis. Operação sem confirmação não é
  apagada automaticamente por idade ou por heartbeat.
- A primeira instalação exige atualização completa; alterações no produtor
  também não são elegíveis para o rollout exclusivo do controller.
- Readiness exige heartbeat recente do Kei, na revisão esperada, e os mesmos
  comprovantes de banco/manutenção dos demais participantes.
- Parada, restore, bootstrap, diagnóstico e retenção de imagens incluem o
  container. A preparação da retenção admite a ausência do Kei na versão
  anterior; a validação da nova versão exige sua presença.

## Cadência e recursos

Preserva os parâmetros `RAIJIN_CONSOLE_READ_BATCH_SIZE` (200),
`RAIJIN_CONSOLE_READ_MAX_BATCH_SIZE` (1000),
`RAIJIN_CONSOLE_READ_BUDGET_SECONDS` (2) e
`RAIJIN_CONSOLE_READ_IDLE_SECONDS` (5), agora encaminhados ao Kei.
O aumento adaptativo mantém os mesmos tetos e as barreiras de admissão.

A redução por I/O moderado (15% a menos de 35%) exige três segundos de amostras
consecutivas acima do limiar e ocorre no máximo uma vez a cada cinco segundos.
Uma amostra abaixo de 15%, ausente ou uma condição de pressão alta interrompe
essa sequência. Durante I/O moderado não há crédito para crescimento. Os
intervalos usam relógio monotônico, não número de turnos ou horário civil.
Memória baixa, carga alta e I/O a partir de 35% continuam provocando redução
imediata; a admissão de recursos preserva seus limiares de pausa e retomada.
Um pico curto isolado não equivale a pressão sustentada.
Pausas de manutenção/recursos, falhas e passagens sem produção interrompem a
duração observada e descartam o crédito anterior de crescimento.

Uma unidade produtiva aguarda 50 ms para o próximo turno. Pode doar até duas
passagens rápidas para fases intermediárias sem progresso, evitando cobrar
cinco segundos em cada troca entre leitura/publicação/catálogos. Esgotado esse
crédito, volta à espera ociosa. Não há giro rápido ilimitado numa source travada.
Admissão e pressão de recursos são verificadas a cada unidade.

Se uma pressão transitória reduzir o lote abaixo do tamanho base, duas
publicações rápidas com cópias reais confirmadas e recursos saudáveis permitem
recuperação gradual até essa base. Não é necessário haver nova enumeração de
objetos. Publicação não aumenta o lote acima da base nem reduz crescimento
anteriormente conquistado por entradas. Trabalho vazio, lento, scan-only,
rollback ou telemetria ausente não ganha crédito de recuperação. A checagem de
pressão e o limite de memória continuam valendo em todo turno.

O perfil padrão reserva 4% da memória e 7,5% da CPU para estatísticas. Redistribui
os tetos de controller (6% memória/5% CPU) e build (8%/5%), preservando a soma
máxima de 90%, os tetos de PostgreSQL/transferência e a reserva de 10% do host.
Compose tem limite independente de 1 GiB/1 CPU para desenvolvimento.

## Evidência e aceite operacional

O [roteiro da candidata inicial](raikou-kei-validation.md) reúne evidência
reproduzível, limites conhecidos e conferências para a instalação controlada.

Os bundles incluem os logs e limites/reinícios/OOM do container. As janelas
`console preparation telemetry` identificam `worker_mode=producer` no Kei e
`consumers` no Shin. Conservam contagens e segundos de trabalho, admissão,
publicação e espera; as métricas duráveis por source continuam incluindo
vazão efetiva, espera, último avanço e reinícios reais da preparação.

As janelas incluem `adaptive_batch`: menor, maior e último lote solicitado,
próximo limite, turnos com crescimento, maior carga/I/O wait observados e menor
folga de memória. São extremos da janela, não uma amostra atômica nem um
histórico por objeto. Os campos não incluem SQL, credenciais ou PAR.
O mapa limitado `adaptive_batch.decisions` distingue observação de I/O,
redução, intervalo entre cortes, pressão alta e telemetria ausente. Não inclui
motivos livres nem uma entrada por objeto.

`preparation_timing` separa tempo e número de execuções SQL por fase e tipo
de turno. As fases são exclusivas: seleção de source, cópia, consultas de
catálogos, leitura/aplicação do lote, gravação de contribuições, índices,
inventário, trabalho auxiliar, publicação, painéis, checkpoint e finalização
da transação. Os tempos incluem espera de banco e tentativas em savepoints;
não são consumo de CPU nem contagem de linhas confirmadas. `sql_calls` conta
execuções DBAPI, não linhas, commits ou pacotes de rede. Não guarda texto SQL,
parâmetros, IDs, nomes de source ou credenciais.

Cada tipo de turno informa `measured_units`, `unmeasured_units` e
`failed_units`. Tentativas com exceção recebem `outcome=FAILED`: seu tempo e
consultas continuam mensurados, sem contar objetos abortados como progresso.
Uma falha sem amostra não é convertida em duração zero. Um retorno normal
(`RETURNED`) não é, por si só, prova de trabalho confirmado. Unidades que
incluem trabalho de rebuild medem o Root inteiro, incluindo as tentativas privadas; o rótulo
do turno não atribui cada consulta exclusivamente ao executivo. Admissão e
confirmação da manutenção e espera entre turnos continuam fora dessas fases.
Os antigos totais `input_seconds`/`publication_seconds` não devem ser somados
ao novo detalhamento nem usados para deduzir o custo restante de turnos de
versões anteriores, que não cobriam integralmente `SHARED`.
Tentativas `ERROR` podem ter fases medidas sem retornar o agregado antigo
`processing_seconds`; comparar somente amostras com a mesma cobertura.

Durante a construção executiva inicial, turnos compartilhados já conhecidos
como `BUILDING` adiam apenas as consultas globais que montariam os indicadores
de pendência do retorno. Indicam `pending_checks_deferred=true`, sem anunciar
essas famílias como prontas. Contadores de trabalho efetivamente realizado e
o indicador de passagem sem progresso são preservados. A execução das famílias
auxiliares, provas de completude e barreiras de publicação permanecem iguais;
na transição para `SHADOW`, o retorno completo de pendências continua obrigatório.
O caminho privado de rebuild não recebe esse atalho adicional.

A remoção de facts esparsos no PostgreSQL usa páginas de até 1.000
identidades, em lotes de até 8.192 já selecionadas pelo Root, com até 32
tipos. Após uma falha do Root, cada página passa a ter no máximo 64 pares;
após duas ou mais, 16. O limite normal retorna ao zerar as falhas seguidas.
O mínimo de 64 vale apenas para lotes de um tipo: mesmo quando o
Kei reduz o lote após um timeout, dois tipos ou mais usam a busca por pares
se a média ficar abaixo de 64. Fora desses limites, em formatos não suportados e no SQLite mantém
a consulta anterior. Com média de pelo menos 64 identidades por tipo, cada
página contém um único tipo. Abaixo dessa média, uma página carrega os pares
(tipo, ID) em dois arrays alinhados, sem multiplicar consultas por tipo
nem combinar IDs de tipos diferentes.
Cada busca fixa tenant, tipo e ID na chave primária; o plano
preserva essa busca também após a preparação genérica da consulta.
O local físico da tupla (`ctid`) existe somente dentro da instrução SQL,
após bloquear a linha encontrada; não é checkpoint nem dado persistido.
Não há `SKIP LOCKED`: uma disputa respeita o timeout existente e exige
rollback da unidade inteira, sem confirmar uma remoção esquecida.

Essa mudança atua somente nas exclusões auxiliares de `console_read_facts`.
Campos, precisão, histórico, captura e compensação continuam iguais.
Uma limpeza antes expressa como milhares de parâmetros passa a usar poucas
instruções com arrays limitados. O número de chamadas DBAPI pode aumentar
mesmo com menos texto/parâmetros e menor custo de preparação; não interpretar
esse contador isoladamente como regressão de desempenho.

`publication_metrics_scope=ALL_EXECUTIVE_PATHS_V1` identifica as janelas que
contabilizam cópias derivadas também nos turnos `SOURCE_INPUT` e `SHARED`, além
do turno `PUBLICATION`. Nas versões anteriores, esses contadores cobriam apenas
o último caminho. Não comparar suas taxas como se fossem vazão total.
`publication_copied_objects` conta linhas copiadas, não objetos únicos nem
arquivos transferidos. `publication_pages` conta passos produtivos, incluindo
finalização e invalidação de metadados; não é uma contagem de páginas físicas
do PostgreSQL. Janelas `MIXED` não têm cobertura uniforme.

A cópia limitada da geração inicial privada pode avançar enquanto há alterações
capturadas, desde que a enumeração daquela geração/discovery esteja comprovada.
O escritor diferencial existente compensa inclusões, exclusões, mudanças de
source e alterações dos dois lados do cursor. A ativação continua exigindo a
fila capturada conciliada e a cerca da source; a última publicação válida não
é substituída por uma versão incompleta. Espera vazia nessa barreira não conta
como progresso nem dá crédito de recuperação do lote.

O grafo PostgreSQL de bloqueadores inclui `component` e `stage`, obtidos por
lista exata de rótulos internos. Não serializa nomes livres de aplicação:
conexões desconhecidas recebem campos nulos. As etapas do controller distinguem
reconciliação, replanejamento, materialização, liberação de restore, liberação
de transferência, discovery e tarefa. O rótulo da etapa é local à transação;
commit/rollback o remove da conexão, e a próxima transação da mesma sessão
reaplica sua intenção. Threads auxiliares sem etapa mantêm apenas o componente.

PID, início do backend/transação e os relacionamentos de bloqueio continuam
necessários: a amostra é não atômica e um rótulo não prova sozinho a posse de
uma linha de source. A etapa é a corrente; uma trava pode ter sido adquirida
em etapa anterior da mesma transação. `SKIP LOCKED` não cria espera no grafo.
Não remover cercas nem encurtar outra transação com base somente na coincidência
de horários.

O controller encerra a transação de materialização mesmo quando a admissão é
recusada ou nenhuma wave é criada. Assim, sua trava da source não acompanha
essa tentativa até outra source ou a próxima etapa global. Os validadores,
travas durante o planejamento e rollback em falha permanecem iguais.

A liberação de restores no controller também confirma cada source antes de
admitir a próxima. Configurações da mesma source continuam na mesma unidade,
com listas separadas e projeção compartilhada. Cada unidade relê os estados,
as configurações e a ocupação global; a concessão inicial de cada projeto é
um teto para a passagem inteira. O saldo global limita cada concessão, e uma
trava transacional de admissão serializa controladores concorrentes. Falha
na aquisição cede a oportunidade, sem espera bloqueante. Falha de processamento
desfaz somente a unidade corrente; tarefas já confirmadas das sources anteriores
permanecem duráveis e não são duplicadas na tentativa seguinte. A função de
domínio continua sem commits internos para seus demais chamadores.
Replanejamento e outras transações ainda podem causar contenção; não remover
a cerca de discovery do Kei. O custo de recalcular admissão por source deve
ser acompanhado na VM, junto com os benefícios das travas mais curtas.

Após instalar, comparar janelas de pelo menos dez minutos fora da manutenção:
objetos confirmados por segundo de relógio, tempo ocioso, skips de lock,
progresso por source e saúde/vazão das transferências. Não usar só a vazão
em trabalho nem o número do checkpoint como prova de aceleração. A extração
e a cadência não prometem eliminar contenção no domínio ou o custo por objeto;
esses gargalos precisam de medição posterior antes de novos caminhos SQL.

## Regravações e leituras operacionais

O ledger, os facts, o pertencimento de conclusão e o inventário vivo evitam
substituir uma linha quando todos os valores de atualização são idênticos.
A comparação do conflito é segura para NULL e preserva o lock normal da linha:
um conflito bloqueado continua exigindo rollback, sem ignorar identidades.
O Root ainda executa observadores, aliases, remoções, notificações, checkpoints
e confirmação na mesma transação. Outros upserts mantêm a semântica anterior.
O objetivo é reduzir atualizações físicas redundantes, índices e WAL, não
eliminar WAL de locks nem reduzir automaticamente arquivos já alocados.
A inserção inicial de dados novos continua consumindo espaço.

Enquanto o leitor persistido não está elegível, `/api/operations` reúne totais
históricos de inventário e de restores na mesma agregação e no mesmo escopo,
evitando uma segunda leitura integral apenas para esses contadores.
Os demais cálculos e a elegibilidade do leitor não mudam; isso não garante que
o fallback inteiro seja rápido em inventários grandes.
O monitor legado PostgreSQL agrega cada uma das no máximo cinco waves
selecionadas com uma consulta correlacionada em uma única ida ao banco.
Os testes conferem buscas pelo índice de wave em planos normal e genérico,
totais inteiros exatos e preservação da paginação. SQLite mantém o IN/GROUP BY
anterior. Leituras já promovidas continuam usando somente dados persistidos.
