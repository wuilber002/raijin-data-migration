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
