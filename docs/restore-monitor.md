# Acompanhamento de restores e transferência

“Acompanhamento de waves” acompanha waves processáveis e as que já tiveram uma
tentativa de processamento. A seleção do projeto é respeitada. A ordem é:
transferência (inclusive restore + transferência), restore, agendadas/prontas
para restore, tentativas interrompidas e, ao final, concluídas. Dentro de cada
grupo, o ID da wave é crescente. Quantidade restaurada e expiração não mudam
a ordenação. Uma mudança real de estado pode mudar o grupo da wave.

Cada página tem no máximo **5 waves**. O controle centralizado `< 1/5 >`
mostra a página atual/total. A API aceita `page=1&limit=5`, aplica a seleção e
ordenação globais antes da paginação e calcula o total na mesma consulta SQL.
Se a última página diminuir, retorna a nova última página válida.

Waves pausadas, drafts, planejadas ainda não enfileiradas ou com outro estado
impeditivo não aparecem sem evidência de tentativa. Evidência inclui tarefa
executada/falha, restore attempt, marcos observados, segmento de transferência
ou evento de execução/falha; criar/cancelar uma tarefa nunca iniciada não basta.
Isso usa metadados indexados, sem varrer objetos para decidir a elegibilidade.
Waves que falharam ou foram pausadas após uma tentativa continuam acompanhadas.
Uma wave COMPLETED permanece até um operador usar **Remover da lista**.

Waves SUPERSEDED são sempre excluídas deste acompanhamento, mesmo com
tentativas anteriores ou outros marcos de processamento. São waves
substituídas pela reassimilação, não trabalho aguardando retomada. A exclusão
ocorre no backend antes da contagem e da paginação; não ocupa páginas nem
exige remoção manual. Seus registros, snapshots, relatórios e histórico
continuam disponíveis em Migrações. Nenhum objeto ou trabalho é alterado.

O refresh e a navegação mantêm a última página confirmada até a nova resposta.
Falhas de rede preservam os dados com aviso de desatualização; respostas de
outro projeto ou anteriores a uma remoção confirmada não substituem a lista.
O renderer não reordena nem acrescenta waves de um segundo snapshot da fila.

A troca do projeto invalida o acompanhamento imediatamente, sem esperar a
consulta da fila terminar: cancela a leitura anterior e descarta sua resposta,
inclusive ao sair e voltar ao mesmo projeto. A resposta precisa identificar o
projeto solicitado e trazer página, contagem e quantidade de linhas coerentes.
Respostas incompatíveis preservam a última página válida do mesmo projeto, com
aviso; nunca a substituem por um subconjunto. Durante a troca, dados de outro
projeto são limpos. A validação não impede reduções legítimas de contagem após
conclusão/remoção ou mudança real de estado.

A remoção é somente visual, compartilhada e persistida: vale após recarregar,
reiniciar o Raijin ou abrir outra sessão. A wave continua em Migrações, nos
relatórios e na timeline. Não apaga objetos, tarefas ou eventos, não muda o
pipeline, não solicita restore e não altera pausas/drenagens. Uma wave que
voltar a um estado não concluído reaparece no acompanhamento.

Somente OPERATOR/ADMIN podem remover e apenas se o banco ainda confirmar o
estado COMPLETED. Há confirmação explícita, proteção CSRF, lock transacional,
idempotência e evento `WAVE_RESTORE_MONITOR_DISMISSED`. VIEWER pode acompanhar,
mas não remover. Falhas de rede não são apresentadas como remoção confirmada.

## Compact completed-wave action

Eligible completed waves use a 24 × 24 px eye-off icon beside the wave ID.
The 16 px outline glyph inherits the panel palette, with cyan hover/focus
feedback and a localized accessible name and standard Raijin button popup.
The action is positioned outside the table-sizing flow: it adds no text line
and does not change the existing row slots, data columns or pagination.
The generic text-button padding rule excludes this icon action.

Confirmation, OPERATOR/ADMIN access, the existing list-only POST and persisted
acknowledgement remain unchanged. A pending removal disables the control and
sets its busy state without replacing the icon with expanding text. Language
changes do not submit another action or trigger an additional read.

Browser layout checks compare the existing headers, counters, wave IDs,
states, metrics, cells and pagination with and without an eligible action at
390, 709 and 1440 px in both locales and for operator/viewer access. Keyboard
help, cancel, pending acknowledgement and the complete production page have
separate regression coverage. These tests do not remove production waves.
Local validation for this change: 331 tests passed and two existing backend
cases were skipped; JavaScript syntax and release checks also passed.

Migração aditiva v22: adiciona `waves.restore_monitor_dismissed_at`, inicialmente
nulo. Waves antigas, inclusive concluídas, começam visíveis. Nenhum inventário
é percorrido pela migração. A instalação usa o fluxo normal de backup e
manutenção; esta mudança não contém o desenvolvimento de persisted read models.

A API `/api/restore-monitor` pagina as waves antes de agregar as estatísticas
dos objetos dessas waves. É a implementação operacional existente, não uma
declaração de que as estatísticas já migraram para os futuros read models.

## Integração privada na feature de modelos persistidos

Na branch `feature/console-persisted-read-models`, o acompanhamento herda a
flag `transfer-queue` do projeto/global, inclusive rollback explícito por
projeto, e exige comprovante de comparação próprio da geração atual. Uma
aprovação antiga apenas da fila não habilita automaticamente a nova leitura.
Sem promoção da fila, continua usando o caminho operacional acima. Com a
leitura promovida, o GET não consulta objetos/fila, ledger ou células: lê no
máximo 5 pontos numéricos publicados, com corpos limitados, e a página de
metadados de navegação. Nomes, estado atual e elegibilidade de remoção vêm
dos metadados reais; divergência de estado deixa a publicação desatualizada.

A elegibilidade e a prioridade usam recibos incrementais indexados, sem
consultar tarefas, eventos ou segmentos originais no GET. A revisão privada
v102 solicita replay limitado de tarefas/eventos nas gerações com captura
ativa. Não inicia captura nem aprova leitores; a comparação da geração deve
ser refeita para o contrato de navegação `rm2`. A comparação verifica também
pertencimento e prioridade, não apenas os valores numéricos das waves.

O consolidador mantém `ui/restore-monitor-wave` por wave usando as mesmas
células incrementais de objetos/bytes, em unidade limitada, sem percorrer os
objetos. Mudanças de transferência, bootstrap paginado de waves e barreira de
pertencimento integram essa publicação. Pontos ausentes, incompatíveis ou
de outra geração/owner retornam preparação/503: nunca recalculam o inventário
nem fabricam zero. A interface preserva a última página em falha e mostra a
referência temporal/desatualização. Remover/reabrir é visível antes mesmo da
próxima consolidação; a autorização continua no estado operacional real.

A convergência privada v101 conserva os dois históricos conhecidos da revisão
22, adiciona somente o campo canônico quando ausente e solicita republicação
limitada de metadados de projetos/waves nas duas gerações ativas. Não ativa
captura, não troca flags e não lê inventários na migração. A instalação canônica
da main permanece em v22; não usar a v101 como autorização de promoção do PRM.

A validação/promoção administrativa existente de `transfer-queue` agora compara
também TODOS os pontos históricos, inclusive os dispensados, contra contagens
independentes dos objetos originais, na transação de comparação. Essa varredura
é exclusiva do comando administrativo, nunca do GET/Root. São páginas de25
waves com admissão lógica de30s/16MiB; exceder limites ou encontrar ponto
ausente/divergente impede aprovação parcial. A operação participa da manutenção
e grava flag/comprovante atomicamente apenas após a comparação completa.
