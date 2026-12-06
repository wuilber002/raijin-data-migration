# Acompanhamento de restores e transferência

“Restores por wave” inclui waves em todos os estados, mesmo sem tarefas ou
arquivos pendentes na fila contínua. Uma wave COMPLETED permanece visível até
um operador usar **Remover da lista** e confirmar. A seleção do projeto é
respeitada. O histórico prioriza as páginas mais recentes e tem até 25 waves
por página, com navegação anterior e próxima; não há um limite silencioso de
registros históricos.

A remoção é somente visual, compartilhada e persistida: vale após recarregar,
reiniciar o Raijin ou abrir outra sessão. A wave continua em Migrações, nos
relatórios e na timeline. Não apaga objetos, tarefas ou eventos, não muda o
pipeline, não solicita restore e não altera pausas/drenagens. Uma wave que
voltar a um estado não concluído reaparece no acompanhamento.

Somente OPERATOR/ADMIN podem remover e apenas se o banco ainda confirmar o
estado COMPLETED. Há confirmação explícita, proteção CSRF, lock transacional,
idempotência e evento `WAVE_RESTORE_MONITOR_DISMISSED`. VIEWER pode acompanhar,
mas não remover. Falhas de rede não são apresentadas como remoção confirmada.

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
máximo 25 pontos numéricos publicados, com corpos limitados, e a página de
metadados de navegação. Nomes, estado atual e elegibilidade de remoção vêm
dos metadados reais; divergência de estado deixa a publicação desatualizada.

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
