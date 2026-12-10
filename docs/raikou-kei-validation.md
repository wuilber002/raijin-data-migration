# Raikō::Kei — candidata inicial e validação na VM

Esta entrega separa a produção de estatísticas do planejamento e das entregas
CSV/PAR. É uma candidata técnica para instalação controlada: os testes locais
não constituem aceite de desempenho com milhões de objetos na VM.

## Identificação e alcance

- Branch: `feature/raikou-kei`, baseada na main `8cc70ab`.
- Extração do processo: `ff111ea`. Plano inicial: `4c17414`.
- Consultas em lote, medição e regressões adicionais: `f90c729`.
- Schema permanece **123**, sem migração nova nesta entrega.
- Processo/container: `raikou-kei` / `raijin-raikou-kei`.
- Entrada: `python3 -m app.statistics_worker`.

A main remota foi conferida em 10/12/2026 antes da publicação e apontava para
`8cc70ab`, a mesma base testada. O operador autorizou o envio desta candidata
à main para teste controlado; esta entrega inclui a publicação, não a instalação
na VM. O ganho global PostgreSQL continua não demonstrado.
O [plano KEI-01](../operacional/plan/plan-raikou-kei-statistics-performance.md)
registra as decisões e etapas abertas. A [descrição técnica](raikou-kei.md)
detalha cadência, recursos e barreiras.

O Kei é o único produtor. O Shin passa a executar os consumidores de CSV/PAR,
além de suas responsabilidades de planejamento. Não iniciar somente o novo
container sobre um Shin antigo que ainda produza estatísticas.

Os checkpoints, contribuições, geração, captura de alterações e atualização
diferencial são reutilizados. Não executar rediscovery, reset ou reconstrução
integral para instalar o Kei. Leitores privados e agendas não são ativados por
esta entrega; cache CSV continua configurável, com o padrão aprovado de 10 min.

## Evidência local reproduzível

A evidência permanente fica em
[raikou-kei-rc1.json](evidence/raikou-kei-rc1.json). O ensaio compara o scheduler
`combined` mantido no código com o `producer`, usando o mesmo Root e a mesma
otimização de captura em ambos. **Não é uma execução da imagem antiga**.

São duas repetições por variante/backend, em ordem AB/BA, com SQLite e
PostgreSQL locais, inventários sintéticos de 1.000 e 2 objetos, lote de 200 e
orçamento de 2 s. A conclusão exige a publicação real dos dois projetos e
verificação independente dos totais, não apenas avanço de um cursor. As esperas
são reais. Não há consumidores cloud nem carga de transferência em nenhum lado.
O perfil de admissão é uma amostra fixa de teste, não um limite de container.

### Resultado e limite para promoção

Medianas de publicação dos mesmos 1.002 objetos, em segundos:

| Série local | Referência `combined` | Kei `producer` | Leitura |
| --- | ---: | ---: | --- |
| SQLite, um processo pytest | 15,30 | 11,22 | Menor tempo nesta série pequena. |
| PostgreSQL, um processo pytest | 18,90 | 23,45 | Kei mais lento; resultado preservado. |
| PostgreSQL, processo novo por caso | 12,86 | 13,43 | Não confirmou aceleração total. |

Na repetição PostgreSQL, a espera entre turnos caiu de 3,02 s para 0,60 s,
mas o custo total ainda inclui processamento, publicação e confirmação segura
da manutenção. Não retirar essas confirmações para melhorar o benchmark.
Houve variação entre casos inclusive com processos novos; a causa dessa
variação não foi comprovada. Não descartar a primeira série, escolher só os
melhores casos ou agrupar silenciosamente métodos distintos.

**Conclusão:** aquisição em lote e redução de espera foram demonstradas;
aceleração global PostgreSQL não foi. A candidata é funcional, para validação
controlada, não uma liberação por aceite de desempenho. Publicá-la para esse
teste exige autorização ciente dessa limitação. K3 e o aceite na VM seguem
abertos; não há promessa de resolver a demora de horas nesta entrega.

Uma segunda comparação mede a aquisição de mudanças capturadas: para 200
objetos, a referência por chave faz **201 consultas** e o lote faz **2**.
Testes adicionais cobrem mudanças concorrentes, exclusão, rollback, namespaces
e prefixos ocupados sem exceder o orçamento. Os planos PostgreSQL literal e
genérico preparado devem usar buscas indexadas. O acesso correlacionado
`VALUES`/`LATERAL` evita o Seq Scan observado no protótipo com `IN`, preservando
os locks por chave e `SKIP LOCKED`.

A seleção das mudanças não as confirma: confirmação, ledger e cursor continuam
na transação existente. As cercas da linha de source não foram removidas.
Referência de semântica SQL: [PostgreSQL 16 — SELECT](https://www.postgresql.org/docs/16/sql-select.html).

### Reexecutar sem dados de produção

Usar somente o PostgreSQL **local de testes**, banco `maintenance_test`, com o
fixture que isola cada teste em schema descartável. Não apontar estas variáveis
para o banco do Raijin em produção. O servidor local deve estar previamente
disponível; os comandos abaixo não o criam nem acessam AWS/OCI.

Na raiz da worktree, com as dependências de teste instaladas:

```sh
env DATABASE_URL=sqlite+pysqlite:///:memory: \
  POSTGRES_PASSWORD_FILE=/tmp/raijin-maintenance-test-password \
  RAIJIN_TEST_POSTGRES_URL='postgresql+psycopg://migration:local-tests-only@127.0.0.1:55439/maintenance_test?connect_timeout=5' \
  RAIJIN_KEI_BENCHMARK=1 \
  python3 -m pytest -q -s \
  tests/test_statistics_benchmark.py tests/test_executive_input_batches.py \
  --disable-warnings --maxfail=1 \
  --junitxml=/tmp/raijin-kei-measurements.xml

python3 scripts/kei_benchmark_report.py /tmp/raijin-kei-measurements.xml
```

Para repetir apenas a comparação PostgreSQL com um processo novo por caso,
mantendo o mesmo código e a ordem AB/BA, executar separadamente da primeira
série. Os testes de entrada geram um XML próprio, sem duplicar as medições de
publicação passadas ao agregador:

```sh
raijin_kei_results="$(mktemp -d /tmp/raijin-kei-isolated.XXXXXX)"
for raijin_kei_case in AB1-combined AB2-producer BA1-producer BA2-combined; do
  env DATABASE_URL=sqlite+pysqlite:///:memory: \
    POSTGRES_PASSWORD_FILE=/tmp/raijin-maintenance-test-password \
    RAIJIN_TEST_POSTGRES_URL='postgresql+psycopg://migration:local-tests-only@127.0.0.1:55439/maintenance_test?connect_timeout=5' \
    RAIJIN_KEI_BENCHMARK=1 \
    python3 -m pytest -q -s \
    "tests/test_statistics_benchmark.py::test_initial_executive_publication[postgresql-${raijin_kei_case}]" \
    --disable-warnings --maxfail=1 \
    "--junitxml=${raijin_kei_results}/${raijin_kei_case}.xml" || break
done

env DATABASE_URL=sqlite+pysqlite:///:memory: \
  POSTGRES_PASSWORD_FILE=/tmp/raijin-maintenance-test-password \
  RAIJIN_TEST_POSTGRES_URL='postgresql+psycopg://migration:local-tests-only@127.0.0.1:55439/maintenance_test?connect_timeout=5' \
  python3 -m pytest -q tests/test_executive_input_batches.py \
  --disable-warnings --maxfail=1 "--junitxml=${raijin_kei_results}/inputs.xml"

python3 scripts/kei_benchmark_report.py \
  "${raijin_kei_results}/AB1-combined.xml" \
  "${raijin_kei_results}/AB2-producer.xml" \
  "${raijin_kei_results}/BA1-producer.xml" \
  "${raijin_kei_results}/BA2-combined.xml" "${raijin_kei_results}/inputs.xml"
```

Não reutilizar XMLs de uma tentativa anterior se algum comando falhar. O
agregador verifica conteúdo, não prova sozinho que todos os arquivos pertencem
à tentativa que o operador acabou de executar.

Executar sem outras suítes concorrentes. O relatório recusa comparação
incompleta, falhas nos casos de medição, hashes diferentes ou totais distintos.
Tempo de CPU e RSS também são registrados, mas RSS é o máximo do processo
pytest inteiro, incluindo setup; não representa pico isolado do container Kei.
Consultas de observação da conclusão entram no tempo e na contagem SQL.

A regressão desta rodada também exercita processo Python real, fragmentos do
launcher com comandos inertes, PostgreSQL local e Chromium. Não houve build e
boot de uma nova imagem de produção nesta rodada, nem instalação na VM. Esses
ensaios não substituem as conferências operacionais abaixo.

## Procedimento de instalação após autorização

1. Publicar a revisão revisada e testada na main somente com autorização.
   Confirmar qual revisão exata será instalada e guardar a anterior para rollback.
2. Usar o fluxo normal de atualização completa da plataforma, com manutenção,
   checkpoints seguros, backup do PostgreSQL, instalação e validação. A primeira
   instalação do Kei não é rollout exclusivo do controller.
3. Preservar pausas, drenagens e backlog existentes. Não fazer prune de imagens,
   limpeza de checkpoints, alteração de PAR ou execução manual de jobs junto
   com esta instalação; isso prejudicaria recuperação e comparação.
4. Antes de sair da manutenção, conferir revisão e saúde da API, banco e dos
   seis executores, incluindo Kei. Em manutenção, o participante do Kei no
   banco deve reconhecer `HELD`; o heartbeat de saúde pode continuar `READY`.
   O fluxo só aceita a versão nova com heartbeat recente na revisão esperada.
5. Revisar o resultado e encerrar a manutenção pelo procedimento normal.
   A atualização não deve liberar automaticamente a trava administrativa.

Se a atualização parar por uma operação sem confirmação, recolher diagnóstico
e identificar o dono. Heartbeat vencido ou idade da operação não provam morte.
Não apagar registros nem executar recuperação de export HTTP para uma operação
do Kei. A candidata não introduz expiração automática de operações desconhecidas.

### Conferências somente de leitura no host

```sh
sudo podman ps -a --filter name=raijin \
  --format '{{.Names}}\t{{.Status}}\t{{.Image}}'

sudo podman inspect \
  --format 'Inicio={{.State.StartedAt}} OOM={{.State.OOMKilled}} Reinicios={{.RestartCount}} Memoria={{.HostConfig.Memory}}' \
  raijin-raikou-kei

sudo podman stats --no-stream \
  raijin-raikou-kei raijin-raikou-shin raijin-transfer-worker raijin-postgres

sudo cat /run/raijin-data-migration/raikou-kei.json

sudo podman exec raijin-app env PYTHONPATH=/app \
  python3 scripts/maintenance-control.py status
```

Os comandos não liberam a manutenção. Não compartilhar configuração completa
dos containers, URLs de conexão, arquivos de credenciais ou a PAR. Preferir o
bundle sanitizado para enviar evidência.

## Janela de validação operacional

Após a liberação autorizada, observar pelo menos **10–15 minutos úteis**, fora
de atualização/manutenção. Colher bundles no início e no fim, com intervalo e
revisão identificados. Para comparar com a versão anterior, usar janelas e carga
semelhantes; o bundle imediatamente após um restart não é baseline estável.

Conferir:

- Logs do Kei com `worker_mode=producer` e do Shin com `worker_mode=consumers`;
  um único produtor, heartbeat recente e ausência de reinícios/OOM repetidos.
- Progresso por source: objetos confirmados no intervalo, vazão por tempo de
  relógio, tempo em trabalho/espera, fase, último avanço e skips por contenção.
  ID do checkpoint não é contagem. Vazão em trabalho sozinha não prova ganho.
- Sources pequenas recebem turnos; bloqueadas por discovery têm motivo próprio
  e não impedem as demais. Sources já prontas e sem mudanças não recomeçam a
  enumeração. Alterações reais seguem o diferencial.
- Totais, percentuais, arquivos e bytes OCI mantêm consistência. Desconhecidos
  ficam vazios; totais parciais não são anunciados como o projeto inteiro.
- CPU, memória, I/O e latência do banco, além da vazão/erros das transferências.
  Acelerar estatísticas à custa de degradar transferências não é aceite.
- Executivo mantém a posição de rolagem, exibe progresso real e último avanço.
  CSV local pode ficar pronto mesmo com erro de envio PAR, sem confundir os
  dois estados nem ativar agenda para testar.

Se não houver avanço repetidamente, registrar a fase e a causa antes de subir
limites. Se houver erro de integridade, perda de checkpoint, OOM/restarts,
contenção contínua ou regressão de transferência, interromper o aceite, coletar
bundle e usar o fluxo controlado de manutenção/rollback quando necessário.
Não mudar tags ou reiniciar parte dos executores como substituto do rollback.
Preservar a última publicação válida e as evidências.

## O que permanece aberto

Esta entrega não promete tempo para concluir milhões de objetos. A contenção
da linha de source e otimizações adicionais da enumeração inicial continuam em
K3, dependendo de medição representativa. O benchmark não mede disputa real
com transferências nem uma base antiga integral. Recuperação de propriedade
desconhecida continua conservadora; não há limpeza por timeout como atalho.

Aceite operacional, publicação e instalação são marcos separados da conclusão
da candidata local. Nenhum deles encerra os planos globais PRM ou E-CSV.
