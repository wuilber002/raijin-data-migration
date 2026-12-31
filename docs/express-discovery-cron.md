# Discovery recorrente P0 — P0-32 a P0-37

- P0-32/33: o editor e o calendário são compartilhados com Automation.
  Relatórios e backups mantêm a política anterior de 15 minutos.
- P0-34/35: o discovery exige autorização persistente de administrador e
  pelo menos seis horas entre disparos da mesma configuração. Não há
  autorização implícita ao atualizar. O bloqueio por source continua
  impedindo dois escritores do inventário ao mesmo tempo.
- P0-36: o servidor valida o rascunho e calcula três datas no fuso escolhido.
  O GET de prévia é limitado, sem acesso ao inventário nem à nuvem, com
  atraso de 300 ms e cancelamento da leitura anterior. A previsão nominal
  pode ser adiada por manutenção, concorrência ou restrições operacionais.
- P0-37: a configuração existente mantém o próximo horário salvo. Horários
  fixos são convertidos na leitura (segunda 0 → 1; domingo 6 → 0) e gravados
  em cron no próximo ciclo autorizado. Intervalos relativos de 6, 12 e 24 h
  continuam relativos, pois alinhá-los à meia-noite mudaria o contrato.
  Não há alteração de schema, reaprovação automática ou reset de checkpoint.

Novas agendas usam cinco campos numéricos. O padrão é `0 3 * * *` em
America/Sao_Paulo. `0 */6 * * *` indica 00h, 06h, 12h e 18h. Ao definir
dia do mês e da semana, basta que um dos dois coincida. O controlador
reúne atrasos em uma execução e calcula a próxima a partir do horário real.
Não confundir as retentativas internas e páginas de um ciclo com novos ciclos.

Para uma reversão, revogue as agendas novas antes de instalar uma versão que
não leia políticas cron. Preserve o histórico e os checkpoints.
