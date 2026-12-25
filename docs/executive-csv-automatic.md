# CSV executivo automático e validade mínima

## CSV v3 — estimated copy times

The manual export from Executive summary preserves the 14 existing columns,
including `AWS_BUCKET_NAME`, and appends `ESTIMATED_REMAINING_SECONDS` and
`ESTIMATED_TOTAL_COPY_SECONDS`. Values come from the persisted estimate for
the matching source inventory generation. Missing estimates are blank; zero
is retained when the estimate actually is zero. Scheduled combined reports
and PAR deliveries retain their existing format.

Preparação automática desde o schema120; agenda no schema121. A decisão de
08/12/2026 abaixo substitui a exigência anterior de cobertura integral para CSV
e amplia o formato de12 para14 colunas. Não requer migração adicional.

## Isolamento por source e CSV v2 — decisão de08/12/2026

Uma source com erro, discovery incompleto, consolidação pausada ou preparação
pendente **não bloqueia as demais**. O resumo mantém uma linha para cada source
atual do projeto, inclusive membros recém-adicionados que ainda não possuem
ponto. Cada linha informa `AVAILABLE`, `BLOCKED` ou `PREPARING`, com motivo.
O bundle `raijin-diagnostic-20261208T124147Z-40cd3d71df7d.zip` confirma seis
`PermanentRedirect` no HIAE-Varstation; região/endpoint ainda precisam de ajuste
operacional. O código não executa correção AWS nem novo discovery por conta própria.

Somente números com cobertura própria comprovada são apresentados como atuais.
Sources sem prova têm números nulos em JSON, traços na tela e campos vazios no
CSV — **não zero**. A última publicação íntegra permanece preservada no banco;
ela não é reclassificada como inventário atual após falha/novo discovery.
Os totais integrais ficam nulos enquanto faltar qualquer membro. O campo
`available_totals` e os cards identificados como **parciais** somam apenas as
sources disponíveis. Se nenhuma estiver disponível, os parciais também são
desconhecidos; projeto genuinamente vazio continua com zero conhecido.

O CSV v2 contém as12 colunas anteriores, na mesma ordem, mais `SOURCE_STATUS`
e `SOURCE_STATUS_REASON`. Inclui **todas** as sources; inclusive um relatório
com todas bloqueadas pode ser gerado para informar os impedimentos. O motivo
usa códigos/descrições controlados; para erros conhecidos, inclui código AWS
seguro e orientação, não o texto bruto da exceção nem credenciais. Manual e
agenda consomem o mesmo serializador. O prazo continua configurável; o padrão
passou a10min no schema122, conforme decisão administrativa abaixo;
arquivos antigos de12 colunas continuam acessíveis, mas não satisfazem um novo
pedido v2 pelo cache. Nenhuma chamada cloud é iniciada ao ler ou gerar o CSV.
Corrigir a source atualiza a tela após publicação de sua cobertura. Um CSV v2
já gerado, mesmo parcial, continua reutilizável dentro do prazo configurado;
a recuperação não ignora implicitamente a política de validade mínima.

A reconciliação lê até5.001 linhas de metadados e provas indexadas de cada
source, nunca inventários. Respeita geração/token/checkpoint e limites do ponto.
Uma recuperação passa de bloqueada para preparação e depois disponível sem
reiniciar a carga das outras sources. O ETag e a chave visual consideram também
a composição/situação atual, mesmo antes de mudar a versão Root. Os gates
globais de captura, saúde, suspensão e inputs relevantes às sources disponíveis
continuam válidos; erro global do produtor não vira declaração de atualização.

As seções históricas abaixo que exigiam **todas** as sources foram substituídas
por esta decisão. Elas documentam a implementação anterior, não o contrato atual.

**Validação R06:**439 casos distintos selecionados aprovados, sem skips ou
falhas pendentes, por união dos XMLs finais abaixo. Incluem fontes falhas ou
novas, todas bloqueadas, números inconsistentes isolados, campos desconhecidos
vazios, recuperação automática, ETag/DOM sem mudança da versão Root, proteção
contra HTML/fórmulas, compatibilidade do cache v1/v2 e preservação histórica.
SQLite/PostgreSQL reais e Chromium; CSV real antes da baseline de20mil objetos
de outro projeto; barreira temporal/rediscovery e READ ONLY sem inventário/DML.
Os leitores privados mantêm o comportamento anterior para suas comparações;
somente resumo público e pipeline comum de exportação usam `isolate_sources`.

Evidências locais: `/tmp/raijin-partial-frontend-final2.xml`,
`/tmp/raijin-partial-cache-final.xml`,
`/tmp/raijin-source-isolation-{final,browser-final,history-browser,automation-final,baseline-final,contract-final2}.xml`
e os41 casos aprovados em `/tmp/raijin-source-isolation-producer-final.xml`.
A falha restante dessa rodada inicial do produtor foi substituída pelo contrato
final: retirou-se reflexão desnecessária do refresh público e o teste admite
somente enquadramento de savepoint, além de SELECT/SET LOCAL já permitidos.
Não se permitiu DML/DDL em READ ONLY. Helpers iniciais que reativavam preparação
já ativa ou confundiam renovação autenticada de sessão com escrita de projeção
também foram corrigidos e repetidos. Duas rodadas antigas foram interrompidas
durante contenção de fsync; não contam como sucesso. Depreciações FastAPI
preexistentes permanecem. Não é suíte integral, benchmark ou aceite na VM;
nenhuma chamada AWS/OCI, novo discovery, cron real ou upload foi executado.

## Utilização

### Validade mínima aprovada:10min — schema122

O operador aprovou10 minutos, em vez dos5 sugeridos ou das2h originais.
Instalações novas recebem10min. A migração122 altera uma única linha somente
quando ainda contém a combinação inicial `minimum_age_minutes=120`,
`updated_by=0` (ator de inicialização/sistema) e `automatic_summaries=true`.
Prazo personalizado, salvamento por ADMIN identificado (inclusive120min) ou
preparação pausada são preservados, incluindo sua referência de auditoria.
O prazo continua configurável de1 a43.200min, sem modificar o cron ou a PAR.

A mudança é aplicada uma vez, pela migração explícita. Não é reparo em cada
startup/GET. Salvar120min depois dela será respeitado, inclusive com ator local0.
Legados sem autenticação que regravaram exatamente a combinação inicial como
ator0 não possuem marca que distinga esse salvamento do seed; são tratados
como política original. Valores diferentes e pausas continuam preservados.
Não há nova tabela, leitura de inventário, bootstrap, geração ou upload durante
a migração. Nenhum CSV já pronto é excluído: o novo prazo é usado no próximo
pedido, reaproveitando arquivos com menos de10min e atualizando a partir desse
limite. A espera por um resumo elegível continua independente desse prazo.

**Validação R08:**260 casos distintos selecionados aprovados, zero skips ou
falhas finais, por união de `/tmp/raijin-csv-ten-minutes-{backend,browser,pg-check}.xml`.
Cobrem SQLite/PostgreSQL reais, Chromium, manifesto/recibos, instalação nova,
políticas preservadas, migração única/idempotente, manutenção/RBAC/CSRF e
reutilização até9:59,999999 versus atualização a partir de10:00. A migração não
lê inventário nem altera checkpoints/pedidos existentes. Uma rodada falhou no
preparo PostgreSQL, em `CREATE TRIGGER` de uma migração antiga, antes da122;
o mesmo caso passou isoladamente com os limites originais, substituindo esse
resultado. Não é regressão integral ou aceite na VM. Sem deploy, cron ou cloud.

### Rodízio igual e persistido por source — R09,08/12/2026

A preparação inicial concede um lote por vez a cada source elegível, em ordem
circular por ID, independentemente de tamanho ou contagem informada pelo
discovery. A source atendida vai para o fim da fila; ao concluir a enumeração,
sai dessa fila. As restantes passam a receber turnos mais frequentes. Não há
estimativa de conclusão baseada em bytes: estes lotes processam metadados.

As oportunidades para enumeração e alterações diferenciais de sources já
cobertas alternam por marcador persistido, não pela versão global do Root.
Cada fila mantém sua própria posição; se uma não tiver trabalho, cede a
oportunidade à outra. A publicação inicial dos inventários também possui um
rodízio independente. A captura continua usando o mesmo ledger/outbox: não há
recálculo integral a cada transferência nem um novo produtor.

Discovery falho/incompleto e sources pausadas não consomem turnos de enumeração
ou deltas. Após regularização, voltam a ser elegíveis sem zerar outras sources.
Linhas ocupadas são puladas com `SKIP LOCKED`, até oito probes por admissão;
o ponteiro avança pelos candidatos considerados, inclusive quando todos esses
oito estiverem ocupados, permitindo alcançar os seguintes na próxima unidade.
Isso não transforma erro de integridade ou indisponibilidade global do banco
em sucesso: esses erros continuam sujeitos aos gates e ao rollback existentes.

Mantêm-se os limites globais do worker (padrão200 entradas/2s por unidade),
sem aumentar concorrência ou reservar um worker por source. Igualdade de
oportunidades não é igualdade exata de tempo de CPU, nem garantia de prazo.
Checkpoints anteriores de objeto e geração são preservados. Os ponteiros e
relógios são confirmados com a transação do trabalho; rollback também desfaz
a admissão. Não há nova tabela, migração ou reconstrução; schema122 mantido.

A tela e o bundle distinguem **último turno recebido** (`last_turn_at`) de
**último avanço efetivo** (`last_progress_at`). Um turno pode aguardar entradas
sem avançar o checkpoint. A interface mostra a idade do turno ao atualizar o
modal; consultar/reabrir não grava esses relógios. Ausência de marca anterior
permanece desconhecida até a próxima admissão. Há uma única marca de turno por
source, em `executive-turn-v1`, sem histórico crescente ou chave de objeto.
As novas marcas não alteram o formato da prova de cobertura anterior.

**Validação R09:**365 casos distintos selecionados aprovados, zero skips ou
falhas finais:46 de protocolo/rodízio,221 de navegador/contratos frontend,27 de
integração executiva/CSV e71 de regressão do worker/inventários/modelos. SQLite
e PostgreSQL locais reais, Chromium, retomada, rollback, entrada/saída de
sources, pausas, deltas contínuos, mais de oito linhas ocupadas, relógio de
admissão sem falso progresso e leitura de diagnóstico READ ONLY. O fluxo real
inclui20mil objetos em outro projeto sem impedir o CSV pequeno.

Evidências: `/tmp/raijin-round-robin-{protocol-final,browser-final,integration,shared-final}.xml`.
Contagem sem repetições. A primeira sincronização do relógio virtual do novo
teste browser foi corrigida; a regressão compartilhada foi repetida com o
arquivo de senha do ambiente de teste, ausente na primeira coleta. Resultados
supersedidos não entram na contagem. Não é suíte integral, benchmark de escala
ou aceite na produção. Nenhum deploy, cron, acesso AWS/OCI ou promoção F5.

### Atualização diferencial e acompanhamento por source —08/12/2026

Gerar o CSV não recalcula o inventário. Serializa uma linha por source do ponto
persistido; limites de5.000 sources/8MiB continuam válidos. O prazo de120min é
uma política de reutilização, não uma necessidade técnica do serializador nem
o intervalo de atualização das estatísticas. A sugestão inicial de5min foi
substituída pelo aceite de10min acima; permanece configurável por ADMIN no
modal do CSV, sem novo discovery/bootstrap. O prazo
não garante que uma consolidação pendente estará pronta ao vencer.

Medição local isolada (cinco repetições, dados sintéticos já em memória): mediana
de2,05ms/20 sources e7,13ms/65 sources; no teto de5.000,703,32ms. Não inclui
PostgreSQL, admissão, fila ou rede; não é benchmark de produção nem SLA. Mostra
a diferença entre serialização pequena e a primeira consolidação de milhões
de objetos, que continua em lotes fora do HTTP.

Publicações executivas agora recompõem somente os projetos afetados. Alteração
de associação da source atualiza tanto o projeto anterior quanto o novo;
importação da evidência histórica informa explicitamente as sources tocadas.
Turnos auxiliares apenas semeiam projetos ainda sem ponto, sem desserializar
inventários persistidos de todos os outros projetos. Nada limita a captura às
duas sources hoje em transferência: mudanças legítimas continuam capturadas.

Durante a carga inicial, os turnos reservados aos deltas de sources já cobertas
rotacionam entre as que possuem trabalho capturado. Sources prontas sem
alterações não consomem esses turnos. Uma entrada de bootstrap pode ter recebido
uma transferência posterior coalescida e por isso não é ignorada. Mantêm-se
o teto total por unidade, os checkpoints, a parte para enumeração e as demais
lanes. Não é um novo worker nem um recálculo integral por transferência.

A tela distingue espera pela enumeração, leitura inicial, publicação em lotes
e espera pela publicação. Mostra checkpoint ID e último avanço registrado,
quando conhecido. **ID não é contagem nem percentual**; reabrir/consultar não
avança o relógio. O registro `executive-progress-v1` usa o catálogo de cursores
existente, na mesma transação do trabalho, separado da prova de cobertura:
checkpoints anteriores continuam válidos, inclusive numa reversão de código.
Não há nova tabela, migração ou reconstrução para habilitar o acompanhamento.

O bundle acrescenta `executive-preparation.json`, até1.000 sources, com etapa,
cursor da leitura, cursor da geração em publicação, última publicação da source,
geração e saúde do consolidador. Não contém chaves de objetos ou exceções brutas
e não varre inventários. Compare dois bundles para comprovar avanço por source;
heartbeat/versão global, sozinhos, não são essa prova. Checkpoint antigo sem
relógio informa nulo até o próximo avanço efetivo. Falha de coleta é explícita
e não impede produzir o restante do ZIP.

**Validação R07:**383 casos distintos selecionados aprovados, zero skips e
falhas finais, com SQLite/PostgreSQL locais e Chromium. Incluem deltas sem
republicar projeto inativo, mudança de associação, seed de projeto vazio,
recuperação/rediscovery, fonte ocupada, retomada/rollback, formato CSV v2 e
download real durante a carga de20mil objetos em outro projeto. Bundle testado
com coleta READ ONLY sem inventário/DML e com log de5MiB preservado integralmente.
Semântica de campos desconhecidos, controle de acesso e limites preservados.

Evidências: `/tmp/raijin-executive-efficiency-{baseline,browser,final,integration,format-final,e2e-final}.xml`.
Repetições foram descontadas; casos unitários supersedidos foram substituídos
pelos equivalentes finais SQLite/PG. Uma importação faltante na primeira rodada
e campo obrigatório ausente no fixture foram corrigidos e repetidos. Não é
regressão integral, prova de escala operacional ou aceite F5. Sem VM/cloud;
schema121 e política de validade mínima configurada permanecem inalterados.

No resumo do projeto, **Exportar CSV** abre o acompanhamento. **Obter CSV atual**
aplica a política global:

- Menos de **10 minutos** desde a geração, no padrão atual: reutiliza os mesmos bytes, sem ler
  ou reconstruir o resumo. Alterações de estatísticas nesse intervalo não geram
  outro arquivo. Cada usuário recebe seu recibo autenticado.
- Idade igual ou superior ao limite, ou primeiro pedido: consome o resumo
  atualizado, com impedimentos isolados por source, e substitui o CSV atomicamente.
- ADMIN configura o prazo no próprio modal, em **Validade mínima do CSV
  (minutos)**, entre 1 e 43.200 minutos. Padrão:10 minutos; valores personalizados são preservados.
- Interface distingue referência dos dados, instante da geração e validade da
  reutilização. Comparações usam UTC; apresentação usa o fuso do navegador.

É validade **por pedido**, não cron: completar dez minutos sozinho não dispara
geração/upload. Manual independe de PAR. A etapa complementar de schema 121
acrescenta [agenda e publicação via PAR](executive-csv-agenda-par.md), inicialmente
desativadas. Configurar ou abrir o download manual não habilita essa agenda.

## Preparação automática

O controlador existente prepara a fundação compartilhada quando há projetos não
arquivados. Para gerar CSV, não é mais necessário executar bootstrap ou promover
o leitor executivo manualmente. Nenhuma flag de outros leitores é promovida.
Novos projetos/sources entram pela captura existente, sem reiniciar a baseline.

### Modal de resumo executivo

A abertura do resumo também consome a publicação persistida automaticamente,
sem exigir a antiga promoção manual do leitor executivo. O GET não inicia carga,
não promove leitores e não agrega `objects`, mesmo se o ponto estiver ausente,
incompatível ou fora da cobertura inicial. Não altera o prazo configurado do
CSV: o resumo visual acompanha as publicações incrementais do consolidador.

Sem ponto completo, a API retorna **202**, `PREPARING` e `Retry-After: 10`;
com preparação desativada ou consolidador suspenso, informa `PAUSED`.
Nenhuma dessas respostas fabrica totais zero. Ponto incompatível continua
sendo erro **503**, sem fallback. Ponto anterior válido e desatualizado é
exibido como `STALE`, com versão e data.

O modal acompanha a primeira publicação a cada 10s e verifica uma versão pronta
a cada 30s enquanto aberto e visível. Reabrir reapresenta imediatamente a última
resposta recebida nesta página e verifica a publicação em segundo plano.
São mantidos no máximo dois projetos no cache visual. Falha de atualização
preserva os dados com aviso, nunca um carregamento vazio permanente.
Fechar (inclusive Escape), reabrir ou trocar o projeto cancela a leitura anterior
e impede respostas atrasadas de substituir o projeto atual. Fechar a tela não
cancela a preparação no controlador. Não há segundo produtor, DDL ou escrita de
checkpoint em HTTP. Leitura do ponto limitada a 16MiB; statements PostgreSQL
limitados a 2s e espera de lock a 250ms.

Na primeira ativação, a carga percorre o PostgreSQL em lotes com checkpoints e
pode demorar em inventários grandes. Não é re-discovery S3, não ocorre no HTTP e
não é repetida a cada pedido. Pilotos restritos são ampliados uma vez: preservam
contribuições aplicadas, mas reenumeram para comprovar a cobertura ampliada.
A captura compartilhada pode incluir metadados de entidades arquivadas; isso
não agenda nem publica CSV delas. Não há outro consolidador ou total paralelo.

Após a carga inicial, as estatísticas são atualizadas incrementalmente por
gatilhos/outbox existentes. Antes de gerar um arquivo vencido, o produtor confere
a composição do projeto e mudanças anteriores ao pedido por metadados e buscas
indexadas na outbox. Não usa agregação de objects nem o validador integral de
`promote-executive`. Alterações posteriores podem entrar no próximo ponto;
geração/versão/data identificam o corte utilizado.

### Liberação independente por projeto (08/12/2026)

O resumo e o primeiro CSV não precisam mais esperar o inventário de **todos os
projetos**. Durante a primeira carga, o mesmo Root atende sources em rodízio
igual (R09 substitui a antiga prioridade por tamanho de discovery), pagina pelo índice
`(source_id, object_key, id)` e aplica cada objeto pelo ledger compensado existente.
Reserva parte do mesmo orçamento para publicar as gerações de inventário já
utilizadas pelo CSV. Não soma inventário novamente nem cria totais paralelos.

Os checkpoints `executive-objects-v1` no catálogo de cursores existente guardam
geração Root, token de conclusão do discovery e última chave aplicada. Cursor e
contribuições são confirmados na mesma transação; reiniciar ou pausar não zera o
trabalho. A outra parte do orçamento continua atendendo captura/carga global.
Sources já enumeradas recebem turnos rotativos para drenar suas alterações, sem
ficarem atrás das milhões de entradas de outro projeto.

Na regra atual (R06), cada source é liberada quando tem cobertura comprovada,
inventário completo publicado e tokens compatíveis com o discovery atual.
Membros ainda sem cobertura ou com discovery falho permanecem explicitamente
em preparação/bloqueados, sem impedir os demais; seus números desconhecidos
não entram nos subtotais nem viram zero. Isso substitui o gate histórico de
todas as sources do projeto. Erros globais, suspensão e heartbeat continuam
respeitando seus gates. Leitores não executivos mantêm suas regras anteriores.

Projeto grande ainda exige a preparação de suas próprias sources. O avanço é
visível em `scripts/console-read-models.py status`, campo
`executive_preparation` (até 20 sources; `last_applied_object_id` é checkpoint,
**não** contagem). Não exige migração nova, bootstrap manual ou reinício da carga
existente. Atualizar o código retoma o Root e preserva os checkpoints globais.

### Sources ocupadas e impedimentos explícitos (08/12/2026)

O bundle `raijin-diagnostic-20261208T115611Z-a26934ba1998.zip`, da revisão
`96d3c91`, revelou timeouts repetidos em `SELECT * FROM sources ... FOR SHARE`
até 08:55:35 de Brasília. O erro abortava o lote do consolidador. O mesmo projeto
tinha seis sources sem discovery concluído (`18, 20, 22, 23, 27, 32`), com
`PermanentRedirect`; só corrigir a contenção não torna esse inventário completo.

O Root e o publicador das gerações congeladas agora tentam até oito sources por
turno com `FOR SHARE SKIP LOCKED`. Sources ocupadas voltam em turnos posteriores,
com rotação para uma sequência ocupada maior que oito não reter indefinidamente
as demais. A proteção SHARE continua mantida até o commit da publicação: um
discovery concorrente não pode atravessar a troca atômica de geração. Não se
reduziu o lock nem se aumentou timeout/transação/orçamento de inventário.

Uma linha pulada não significa source removida: não se apaga a geração ativa,
não se invalida sua cobertura, não se avança o checkpoint nem se declara EOF.
Só metadados de escalonamento podem mudar. A existência é conferida por MVCC
antes de retirar uma source realmente ausente do catálogo. O uso para admissão,
nunca para comprovar completude, segue as ressalvas do
[PostgreSQL sobre SKIP LOCKED](https://www.postgresql.org/docs/16/sql-select.html).

Antes da primeira publicação, o HTTP mantém `202`/`availability: PREPARING`, mas
o estado operacional distingue `BLOCKED` (discovery incompleto/falho), `ERROR`
(falhas consecutivas do consolidador), `PAUSED` e preparação normal. O modal
mostra até 20 sources com ID/nome/motivo, total de impedimentos, código seguro e
horário da última falha. Consulta somente até 5.001 registros do catálogo; não
carrega inventários, campos de erro bruto/histórico, nem altera a preparação.
Nomes são texto, nunca HTML. A última versão recebida permanece identificada
como anterior até recuperar; os avisos somem na próxima publicação válida.

Novas falhas PostgreSQL podem ser identificadas por códigos seguros
`LOCK_NOT_AVAILABLE`, `STATEMENT_CANCELED`, `DEADLOCK_DETECTED` e
`SERIALIZATION_FAILURE`, em vez de apenas `OperationalError`, sem expor SQL,
parâmetros ou segredos. Fontes antigas continuam com seu código genérico.

Não há liberação de CSV incompleto, substituição de desconhecidos por zero,
desativação/exclusão silenciosa de sources ou correção automática de endpoint
AWS. O operador precisa regularizar os discoveries falhos para obter o resumo
completo desse projeto. Instalar o ajuste retoma os checkpoints existentes,
sem novo bootstrap. Sem migração adicional; a main mantém o schema 121 da agenda.

**Validação local:** 458 casos distintos selecionados aprovados, sem skips
finais: 38 de impedimentos/cobertura/protocolo e concorrência PostgreSQL, 261 de
resumo/inventário/controlador/frontend, 141 de CSV/cache/automação/produtor real e
18 de Chromium. Não é a suíte integral, benchmark de produção ou ensaio na VM.

As provas mantêm locks reais em outras conexões: uma source com checkpoint
parcial fica intacta, outra source avança/publica, oito ocupadas não bloqueiam
uma nona e o lock SHARE continua protegendo a publicação contra novo discovery.
Incluem retenção da geração anterior, publicação de inventário com 10 mil
membros, corte por projeto com 20 mil objetos em outro projeto, orçamento por
lote, discovery falho sem CSV READY e recuperação após regularização. O HTTP é
instrumentado contra SQL de inventário e escritas. O navegador cobre nomes com
HTML malicioso, estado de erro/bloqueio, cache anterior e recuperação automática.

Evidências locais: `/tmp/raijin-executive-locks-{initial,rotation,regression,csv,browser,final,candidate}.xml`.
A execução inicial registrou uma falha no helper de teste que pressupunha uma
única source; foi restringido à source pretendida e o cenário passou. As
conferências finais repetem casos (incluindo checkpoint parcialmente aplicado),
sem contá-los novamente. Depreciações FastAPI existentes são não bloqueantes.
Nenhum upload, chamada AWS/OCI, deploy ou correção de discovery em produção.

## Proteções

- Mesma lane do controlador, alternando produção e CSV; orçamento padrão de
  200 entradas/2s. Nenhum novo processo, thread ou worker.
- Ativação checada no máximo uma vez por minuto, com barreira de lock de 1s e
  statements de 3s. Timeout reverte a unidade, sem zerar checkpoints confirmados.
- Pressão de memória/swap/load/I/O ou telemetria indisponível pausa os turnos.
  Histerese evita oscilações; a retomada usa os checkpoints.
- Manutenção bloqueia mutações e preserva o último CSV pronto. Suspensão
  administrativa explícita `SUSPENDED` nunca é revertida automaticamente.
- ADMIN pode desativar a preparação automática para CSV. Isso não desliga a
  fundação já ativa que atende outros consumidores.
- Espera com backoff de 5–60s, até 10.080 tentativas e retenção de 7 dias. A
  primeira carga grande não falha pelo antigo teto de 360 tentativas.
- Falha, inventário desconhecido, re-discovery ou snapshot incompleto não
  substituem o arquivo válido por zeros. Referência antiga permanece explícita.
- Após substituição, apenas o último corpo por projeto é mantido. Recibos
  anteriores ficam “Substituído ou expirado”; não há histórico de corpos CSV.
- Pedidos concorrentes reutilizam o primeiro resultado confirmado. Quota e
  substituição são atômicas; falha não apaga o corpo anterior.
- Download lê um snapshot transacional coerente e libera a conexão antes do
  envio, inclusive se outro pedido substituir o arquivo durante a leitura.

Tetos existentes: 5.000 sources, snapshot 16MiB, CSV 8MiB, total 64MiB, 128
recibos e 32 ativos. Metadados comuns: 7 dias; o último recibo válido por
usuário/projeto pode sobreviver à retenção. Quota cheia é erro explícito.

## API e implantação

- GET `/api/executive-export-settings`: VIEWER, política sem segredos.
- POST no mesmo caminho: ADMIN+CSRF, JSON estrito
  `{"minimum_age_minutes":10,"automatic_summaries":true}`.
- POST `/api/migration-projects/{id}/executive-exports`: idempotência/recibo
  por usuário; pode retornar READY imediatamente quando reutiliza o arquivo.
- Downloads autenticados, privados e `no-store`, sem depender de PAR.

A migração 120 semeia somente a política: não varre inventário, altera rotas,
reinicia checkpoints ou habilita capture. A ativação é trabalho admitido do
controlador após partida e liberação da manutenção. Publicar na main não
atualiza a VM automaticamente.

## Validação desta entrega

521 casos selecionados distintos aprovados em 07/12/2026: 133 de backend,
378 de migração/regressões/recursos e 10 de Chromium. A conferência final de
cache/fila e produtor real repete quatro casos, sem somá-los novamente.
Sem falhas ou skips pendentes nesses recortes; não é a suíte integral/F5.

A prova automática usa 1.001 objetos reais em schemas SQLite/PostgreSQL
isolados: primeiro pedido aguardando, ativação sem CLI, lotes interrompidos
pela manutenção, checkpoints preservados, retomada, alteração de cobertura,
barreira de mudanças anteriores ao pedido e projeto/source novos sem reinício.
Outra prova mantém um download PostgreSQL em snapshot enquanto um escritor
substitui o corpo, sem erro ou mistura de versões.

Carga sintética do renderizador: 5.000 sources com contagens de milhões de
objetos representadas por linha; pico Python rastreado de até 2.278.256 bytes.
Não equivale ao RSS total nem a benchmark físico de sete milhões de objetos.
Migrações testadas desde main24 e 119 para 120, idempotência e recusa de schema
receipted perdido; limites de memória/CPU e contratos operacionais regredidos.
Não houve deploy na VM, ativação de agenda ou chamadas AWS/OCI reais.

### Aceite do ajuste do modal

Correção isolada sobre a publicação anterior, sem incluir agenda/PAR e sem
migração adicional (schema 120). Foram aprovados 424 casos distintos nos recortes:

- 8 HTTP SQLite/PostgreSQL do primeiro preparo, reabertura, ETag/304,
  atualização incremental, pausa, corrupção e preservação do último ponto;
- 23 de integração/contrato, incluindo mais 2 HTTP de expansão de cobertura
  e limite de leitura de 16MiB;
- 74 de regressão do CSV automático, validade mínima, autorização e controlador;
- 210 contratos frontend, 6 contratos operacionais e 25 testes Chromium;
- 78 da fundação/escopos/memória/PostgreSQL, incluindo carga de 100 mil registros
  e dez leitores simultâneos sem consultar o inventário.

No último grupo, 77 passaram na execução conjunta. O teste SSE recebeu uma
notificação `executive` de outro schema de testes executado em paralelo no
mesmo banco/canal global. Repetido isoladamente, passou sem alteração no código;
não é contabilizado duas vezes. Os XMLs locais preservam tanto a ocorrência
quanto a repetição. As primeiras verificações também exigiram corrigir a
instrumentação dos testes para proibir a promoção somente em HTTP (não no
produtor) e atualizar o contrato de ausência de ponto de 503 para 202.
Não houve skips nos recortes finais. Não é a suíte integral nem benchmark de
sete milhões de objetos. A VM não foi atualizada.

### Aceite da liberação por projeto — 08/12/2026

439 casos distintos aprovados nos recortes, sem skips finais: 18 novos de
cobertura/checkpoints e fluxo real SQLite/PostgreSQL/HTTP/CSV; 26 de publicação
transacional PostgreSQL e pilotos; 30 do Root; 51 de resumo/automação/inventário;
314 de CSV/controlador/frontend. As repetições finais não são somadas novamente.

A carga comparativa semeia 20.000 objetos em outro projeto, com IDs anteriores
aos da source pequena. Com a baseline global ainda `BUILDING`, o projeto pequeno
publica 2 arquivos/400 bytes e disponibiliza um CSV autenticado real. Também
foram verificados pausa/retomada, rollback após checkpoint, re-discovery, novos
membros, geração incompatível, estimativa de tamanho incorreta, alterações antes
e depois do corte e precedência da comprovação local sobre o fallback de um
piloto ampliado. Leituras HTTP são instrumentadas contra SQL de inventário e
escritas. A regressão PostgreSQL inclui inventário de 10 mil membros e locks.

Os primeiros testes ajustaram a precisão de segundos do relógio SQLite no
cenário de corte e revelaram a necessidade de preservar adaptadores mínimos
sem vínculo de conta AWS; os recortes corrigidos passaram. Não é suíte integral
nem benchmark físico de milhões de objetos. Sem migração adicional, deploy na
VM, ativação de agenda ou chamadas AWS/OCI reais.

### Progresso de preparação por source

O texto da source em preparação exibe **Leitura processada** ou **Publicação
processada**, com percentual e objetos processados/total conhecido, e **Último
avanço registrado** em linha própria. Não é o percentual de transferência AWS →
OCI, nem uma previsão do tempo restante. Cada etapa tem seu próprio percentual;
concluir a leitura não significa que a publicação já terminou.

A leitura contabiliza somente o prefixo contíguo do lote efetivamente aplicado,
considerando revisões atuais, na mesma transação do checkpoint. Rollback e
repetição não aumentam o contador. A publicação utiliza os totais já persistidos
da geração em construção, validando source e token. O denominador vem do cache
exato do discovery concluído (ou checkpoint inserido apenas no primeiro discovery).
Não há `COUNT(*)`, varredura de inventário ou escrita ao abrir/atualizar o report.

Checkpoints que já existiam sem contagem continuam de onde estavam, sem reinício
nem recálculo para descobrir sua posição anterior. Depois do próximo lote,
exibem `≥ X%` como **mínimo confirmado; contagem anterior indisponível**. Antes
disso, ou quando não existe total confiável, o percentual fica explicitamente
indisponível. Uma etapa ainda em execução não arredonda para 100%; o fim da
leitura é comprovado pelo EOF. Atualizar a tela/heartbeat não altera a data do
último avanço; ausência de data é exibida como **ainda não registrado**.

As contagens ficam nos metadados de telemetria já existentes, separados do
protocolo do cursor, sem migração de banco, reset de fontes, novo worker ou
mudança no contrato de 14 colunas do CSV. O bundle também inclui esses campos
nos diagnósticos de preparação das sources.

### Turnos dedicados e diagnóstico de espera — 09/12/2026

Durante a baseline global, o produtor alterna um turno compartilhado com um
turno de entrada por source. O turno dedicado usa o lote inteiro disponível
(até o teto adaptativo já configurado), sem pagar novamente a enumeração
global e os catálogos de pendências de todas as famílias auxiliares. Não há
novo worker: ambos mantêm o mesmo lock de escritor, deadline, limites de SQL,
apply/flush, compensação, recibos, revisão e commit. Sem trabalho local, o
turno é imediatamente doado à fila compartilhada. Os consumidores de CSV
mantêm suas oportunidades alternadas, e a publicação continua tendo uma
oportunidade anterior ao flush nos turnos compartilhados.

O feedback do lote dedicado usa o tempo de processamento da transação, não
a espera anterior pela admissão de manutenção. A lentidão dos catálogos em
um turno compartilhado não desfaz o crescimento conquistado pelos turnos
dedicados. Pressão de recursos é verificada a cada iteração; erro/rollback e
turno dedicado lento continuam reduzindo o lote. Nenhum limite de memória,
CPU, tamanho máximo ou timeout de SQL foi aumentado.

O bundle preserva dois tipos novos de evidência:

- `executive-preparation.json`, campo `sources[].admission`: contagem de pulos
  por source ocupada/removida, pausada ou discovery alterado, com motivo e
  horário. Esses registros são transacionais e nunca avançam checkpoint,
  contagem de objetos ou data do último progresso. Um pulo por lock não é
  prova de erro, nem permite tratar inventário desconhecido como zero.
- `application-log.txt`, linhas `console preparation telemetry:`: janelas
  agregadas aproximadamente a cada minuto e no encerramento normal. Contam
  turnos dedicados, compartilhados e de consumidores, manutenção, escritor
  ocupado, pressão de recursos e erros. Separam admissão, processamento,
  finalização, entrada, pós-entrada e espera entre polls. As durações de fases
  são subconjuntos do tempo total, não parcelas para somar novamente. Pausas
  longas só aparecem quando a chamada termina; a janela é por processo e não
  é um contador de uptime entre reinícios. Não há SQL, URLs ou logs por objeto.

Os diagnósticos antigos de objetos/segundo continuam medindo trabalho por
source; `objects_per_wall_second` também inclui os intervalos entre turnos,
inclusive manutenção. A geração de checkpoints existente não é reiniciada.
Em turnos dedicados, a resposta administrativa do tick informa
`pending_checks_deferred=true`: famílias não consultadas não são declaradas
ociosas. Não há alteração do CSV, prazo de reutilização ou migração de banco.

O ensaio local de turno completo (`test_executive_preparation_quantum`) usa
o mesmo teto de 200 entidades: no PostgreSQL, o turno compartilhado processou
100 objetos com 210 instruções SQL em 0,676 s, e o dedicado processou 200 com
128 instruções em 0,449 s. São aproximadamente 70% menos instruções por objeto
e 3 vezes a vazão **nesse ensaio**, incluindo admissão e publicação. A asserção
é sobre custo SQL por objeto, não tempo, que varia com cache/carga. Não mede
rodízio completo de milhões de objetos, períodos de manutenção nem vazão da VM.

Aceite local: 483 casos distintos aprovados nos recortes de produtor,
preparação/CSV/HTTP SQLite e PostgreSQL, diagnósticos, recursos, controlador e
contratos operacionais. Incluem rollback de fase/checkpoint/versão, distribuição
do quantum, retomada de source bloqueada, menor custo SQL por objeto, doação
de turno vazio e preservação do contrato completo de pendências ao concluir a
baseline. A telemetria é testada contra vazamento e falha da saída de logs.
Os XMLs finais estão em `/tmp/raijin-effective-preparation-{focused,regression,
worker-contract,worker-final,closing}.xml`; repetições não são somadas.
Duas execuções no sandbox ficaram presas no portal assíncrono do TestClient,
foram interrompidas e substituídas pelas regressões locais fora dessa restrição,
sem falhas ou skips finais nesses recortes. Não é suíte integral nem aceite de
carga/interferência na VM. Nenhum deploy, reset ou chamada AWS/OCI foi realizado.
