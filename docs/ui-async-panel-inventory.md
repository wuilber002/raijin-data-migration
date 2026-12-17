# Inventário parcial das leituras da console assíncrona

Revisão de desenvolvimento UI-ASYNC-01. Este inventário descreve a worktree
`feature/ui-assincrona`, não uma versão implantada. Não é uma certificação de
cobertura ou desempenho: outros painéis, modais e caminhos legados ainda
precisam ser inventariados e exercitados.

| Painel | Leitura e escopo | Proteção e atualização | Pendência conhecida |
| --- | --- | --- | --- |
| Histórico de bordo | `/api/sources/{id}/pipeline-history`, cursor e source | Leitor coordenado da aba e modo gerenciado no servidor; publicações da source e reconexão da aba acionam atualização; recuperação própria para resultado parcial | A referência persistida completa e sua promoção ainda exigem prova; validar reconexão autenticada ponta a ponta e paginação sob carga. |
| Resumo de projeto | `/api/migration-projects/{id}/summary`, projeto | Leitura coordenada; atualização por publicação e recuperação de falhas transitórias | Comparação independente é parcial e privada; projetos grandes e publicação certificada não estão prontos. |
| Operações e observabilidade | `/api/operations` e `/api/observability` | Leitores independentes, fila da aba e modo gerenciado; publicações selecionam somente consumidores afetados | Verificar cobertura completa dos dados persistidos e carga de fallback. |
| Fila de discovery | `/api/discovery-queue`, opcionalmente job em foco | Fila da aba e modo gerenciado; atualiza na publicação da família | Validar cobertura e carga com projetos e jobs concorrentes. |
| Discovery pontual de importação | `/api/sources/{id}/waves/import-discovery/{draft}`, source, draft e cursor | Acompanhamento usa fila da aba, suspende início em aba oculta, cancela leituras ultrapassadas e preserva resultados confirmados diante de falha ou resposta inválida; comandos de criação, retry e liberação não são repetidos automaticamente | A persistência e execução do draft são independentes da leitura; falta teste autenticado do acompanhamento sob carga. |
| Prévia de importação | `POST /api/sources/{id}/waves/prioritized-import/preview`, source e conteúdo | A rota aceita admissão PostgreSQL opt-in antes da agregação; a interface usa fila da aba, espera 202, avisa e cancela ao abandonar o draft. A repetição automática é restrita à rota de prévia, sem repetir gravações. | O cálculo continua na conexão HTTP; teste autenticado com contenção real cobriu a admissão, mas o cálculo foi simulado. Faltam carga e preparação durável. |
| Tarefas e eventos recentes | `/api/tasks?limit=8`, `/api/events?limit=8` | Páginas limitadas, fila da aba e modo gerenciado | Inventariar atualizações dos demais consumidores desses endpoints. |
| Saúde do host | `/api/platform/status` | Leitura independente; não ocupa vaga de agregação da aba; atualização periódica quando visível | Não confundir disponibilidade do host com prova de saúde dos dados ou de consultas SQL. |
| Sessões e auditoria | `/api/admin/sessions`, `/api/admin/active-sessions`, `/api/admin/sessions/history`, `/api/admin/auth-audit` | Leitores independentes e canceláveis; fallbacks solicitam admissão PostgreSQL compartilhada | Validar autenticação, espera e retomada em todas as rotas; falta carga sustentada. |
| Alertas de segurança | `/api/admin/auth-security-summary` | Requisições sobrepostas são agrupadas; projeção publicada não usa vaga legada e o fallback usa admissão PostgreSQL; alertas conhecidos são preservados com avisos de espera ou falha | O horário é do recebimento, não comprova atualização do dado; validar carga de múltiplas abas e transporte autenticado de ponta a ponta. |
| Usuários administrativos | `/api/admin/users` | Fila da aba, modo gerenciado PostgreSQL e retentativa transitória; fechamento invalida resposta | A consulta legada sem `managed_read` continua disponível; não é preparação persistente. |
| Catálogo de metadados de Secrets AWS | `/api/aws-secrets` | Leitura compartilhada por aba e admissão PostgreSQL; falhas preservam valores conhecidos; atualização explícita invalida somente a leitura antiga do próprio catálogo | A consulta ainda carrega o catálogo completo; falta medir cardinalidade e validar a integração com dados e carga reais. A atualização explícita no OCI não é repetida automaticamente. |
| Configuração de rede | `/api/admin/web-bind` e `/api/admin/web-bind/addresses` | Leituras independentes; somente a primeira, que conta trabalhos no banco, usa modo gerenciado PostgreSQL; ações bloqueadas até ambas responderem | A consulta de endereços depende do arquivo do host; falhas permanentes exigem ação do operador. |
| Backup PostgreSQL | Configuração, inventário de buckets e status de execução | Abertura independente; configuração e buckets usam modo gerenciado; gravações não são repetidas automaticamente | Testar ponta a ponta autenticado com contenção real e sem executar backup involuntário. |
| Estimativas de custo | `/api/waves/{id}/cost-estimate` e `/api/sources/{id}/cost-estimate`, com paginação por source | Leitura sob demanda com fila da aba e admissão PostgreSQL no fallback; versão aberta preservada, publicações oferecem atualização manual; avisos aos dois e cinco minutos | O fallback ainda executa cálculo durante a requisição; falta cobertura integral da projeção e teste de carga com múltiplos usuários. |
| Detalhes de tarefa ativa | `/api/task-details/{id}`, tarefa selecionada | Fila da aba e admissão PostgreSQL; troca de tarefa invalida a resposta anterior; espera suspensa com seção oculta | O fallback real foi testado com sessão VIEWER e contenção, mas a via de projeção e carga ainda precisam de integração completa. |
| Detalhes de relatórios de wave | Páginas de falhas, motivos de restore e arquivo histórico, por wave e cursor | Leitura sob demanda, fila da aba e admissão PostgreSQL; página anterior preservada enquanto aguarda; fechar cancela a espera | Validar as três rotas com sessões reais, dados persistidos e contenção simultânea; links para arquivos completos não usam esse mecanismo de paginação. |
| Waves por configuração | `/api/sources/{id}/wave-configurations/{id}/waves`, source e cursor | Fila da aba, admissão PostgreSQL e cancelamento no fechamento do modal; usuário solicita cada próxima página | A espera e retomada HTTP autenticadas foram testadas com página vazia; testar paginação preenchida sob contenção e carga. |
| Histórico e textos do relatório de wave | Páginas persistidas de histórico, trechos de texto e diagnóstico de tentativa | Leitura limitada sob demanda, fila da aba, indicação imediata de espera e cancelamento ao fechar ou trocar de seção; aba oculta aguarda; página anterior preservada; sem vaga PostgreSQL de agregação | As rotas de página/trecho são limitadas, mas ainda faltam integração autenticada do navegador sob contenção e medição da carga conjunta. |

As publicações SSE são sinais de invalidação/atualização, não uma garantia de
que toda a informação já chegou à tela. O roteador em
`app/static/console-publication-refresh.js` seleciona consumidores por família
e contexto; mecanismos de reconexão devem consultar novamente o estado. Os
testes atuais de muitos painéis usam transporte simulado e não demonstram carga
de produção. A expiração do cliente e um timeout efetivo do PostgreSQL são
eventos distintos: retentativas devem ser limitadas e não podem transformar
uma falha permanente em espera indefinida.
