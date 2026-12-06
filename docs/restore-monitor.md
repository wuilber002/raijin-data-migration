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

Migração aditiva v22: adiciona `waves.restore_monitor_dismissed_at`, inicialmente
nulo. Waves antigas, inclusive concluídas, começam visíveis. Nenhum inventário
é percorrido pela migração. A instalação usa o fluxo normal de backup e
manutenção; esta mudança não contém o desenvolvimento de persisted read models.

A API `/api/restore-monitor` pagina as waves antes de agregar as estatísticas
dos objetos dessas waves. É a implementação operacional existente, não uma
declaração de que as estatísticas já migraram para os futuros read models.
