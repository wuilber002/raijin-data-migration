# Matriz de autorização — console web do Raijin

**Estado:** baseline P0. Esta matriz descreve a política a ser aplicada em P3;
o release de compatibilidade permanece em `RAIJIN_WEB_AUTH_MODE=disabled`.

| Superfície | Rotas | Política final | Observações |
| --- | --- | --- | --- |
| Health local | `/healthz`, `/metrics` | Sem cookie, somente bind/rede local | Exclusivamente systemd e monitoramento local; nunca publicar pelo proxy. |
| Readiness cloud | `GET /api/readiness`, `POST /api/readiness/validate` | `VIEWER` para histórico, `OPERATOR` para validar | Não é healthcheck público. |
| Login | `/login`, `/api/auth/login` | Pública com rate-limit | Sem redirecionamento para origem externa; respostas genéricas. |
| Sessão | `/api/auth/logout`, `/api/auth/me`, troca de senha | Usuário autenticado + CSRF nas mutações | Cookie opaco, `HttpOnly`, `SameSite=Lax`. |
| Console HTML/estáticos | `/`, `/static/*` | Sessão válida, exceto ativos mínimos da tela de login | A console serve exclusivamente ao Raijin. |
| Consulta operacional | `GET /api/*`, CSV, relatórios e downloads | `VIEWER` | Exceto rotas explicitamente administrativas ou internas nesta tabela. |
| Conclusão persistida de source | `GET /api/sources/{id}/completion-statistics` e `/completion-statistics/text` | `VIEWER` | Família opt-in; promoção aguarda comparação independente. Token de texto não autentica usuário, é vinculado ao ponto/source e expira antes da retenção. Sem cálculo/backfill no GET promovido. |
| Atualização operacional em tempo real | `GET /api/stream/operations` | `VIEWER` | SSE autenticado; entrega apenas dicas compactas de invalidação, nunca logs, credenciais, chaves de objeto ou snapshots. |
| Operação de migração | mutações de sources, discoveries, waves, queue, audit e pause/resume | `OPERATOR` | Inclui reprocessamento e ações que alteram filas ou waves. |
| Configurações exclusivas | Usuários e sessões, Operacional, Geral, Atualização, Backup, Manutenção | `ADMIN` | Inclui alterar limites operacionais e administrar projetos. |
| Configurações compartilhadas | Auditoria de autenticação, AWS, OCI, Logs, Automation e Exportações CSV | `OPERATOR` ou `ADMIN` | Auditoria somente para consulta. Inclui configurar PAR e enviar diagnósticos. Exportações pessoais fora do menu preservam as permissões anteriores. |
| Custos AWS | `PUT /api/global-aws-pricing/settings` | `OPERATOR` ou `ADMIN` | Apenas estimativa e atualização de preços. O PUT completo de /api/settings exige ADMIN. |
| Executive CSV policy | `GET/POST /api/executive-export-settings` | `VIEWER` reads effective policy; `OPERATOR` or `ADMIN` edits | Applies to CSV reuse and automatic summary preparation. Editing requires CSRF and maintenance admission. |
| Worker interno legado | `/api/tasks/claim`, `/api/tasks/*/{heartbeat,succeed,fail}`, `/api/tasks/recover` | Canal interno, não browser | P3 definirá credencial de serviço ou bloqueio de rede explícito; nunca será liberado por papel humano. |
| Presence/polling | `/api/console-presence/heartbeat`, runtime clock, status/observability | `VIEWER` | Deve falhar de maneira leve quando a sessão expirar, sem loop de UI. |

## Regras de precedência

1. Uma rota não classificada é negada por padrão quando `auth_mode=local`.
2. A autorização é sempre decidida no servidor; ocultar controles da UI é só
   uma melhoria de usabilidade.
3. A origem encaminhada (`X-Forwarded-*`) é considerada somente quando o peer
   pertence a `RAIJIN_WEB_AUTH_TRUSTED_PROXY_CIDRS`.
4. Workers não recebem cookie de console nem dependem de uma sessão humana.
