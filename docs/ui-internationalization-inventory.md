# Raijin — inventário da interface para revisão em inglês

[Plano de internacionalização e histórico](ui-internationalization-audit.md) · UI-I18N-FULL-AUDIT
· Base: `0426fdd8` · 29/12/2026

## Retomada

**165 de 165 itens revisados nesta rodada.** Nenhum item aberto.
Revisão por cenário com inspeção de código, catálogos e testes automatizados em Chromium.
As evidências são agrupadas por fluxo; não representam todas as combinações de
perfis, resoluções e estados nem um aceite manual em produção.
Na revisão complementar G16–G17 (`8bbc4dd1`), a bateria com o relatório preenchido,
os catálogos e os contratos do frontend passou em 241 casos.
As 56 entregas anteriores são evidências reutilizáveis, não etapas a somar ao total.
Uma caixa aberta não significa defeito confirmado.

| Data | ID | Estado | Última verificação e próximo passo | Evidência / teste / commit |
| --- | --- | --- | --- | --- |
| 29/12/2026 | C07, C08 | Validado | PT/EN · próximo: B01 | test_console_observability_details_browser.py: 35 casos; paginação, erro, tarefa, troca de idioma sem releitura, foco e trechos em 390 px |
| 29/12/2026 | H09, H10, H11, H12, H13, H14, H15, H16, H17, H18 | Validado | PT/EN · próximo: fim da rodada | Operador/admin · pipeline_prefix, import_missing_reports, incremental_configuration_locale, import_discovery, express_authorization, express_dispatch, import_configuration_feedback, console_pipeline_history: 170 casos. Sem operações reais na nuvem. |
| 29/12/2026 | M01, M02, M03, M04, M05, M06, M07, M08 | Validado | PT/EN · próximo: H09 | Admin/operador · console_locale_audit, diagnostic_telemetry, diagnostic_context e diagnostics. Histórico literal, configuração PAR, upload simulado, cópia, falha, telemetria e acesso no bloqueio de atualização. |
| 29/12/2026 | L01, L02, L03, L04, L05, L06, L07, L08, L09, L10, L11, L12 | Validado | PT/EN · próximo: H09 | Admin · maintenance, maintenance_banner_independent, regional_maintenance, update_session, update_release_notes, update_confirmation_layout e console_locale_audit. Sessão simulada, checkpoints, backup, instalação, validação, reconexão e cancelamento. |
| 29/12/2026 | I01, I02, I03, I04, I05, I06, I07, I08, I09, I10, I11, I12, I13, I14 | Validado | PT/EN · próximo: H09 | Waves · operador: wave_action_menu, wave_control, wave_tier, wave_report_*, restore_diagnosis, wave_failure, queued_restore_live, restore_observation, copy_retry, source_deep_audit_context e console_cost_modal (417 casos). Paginação, histórico, publicação e lista: 76 casos adicionais. |
| 29/12/2026 | J01, J02, J03, J04, J05, J06, J07, J08, J09, J10, J11, K03, K04 | Validado | PT/EN · próximo: H09 | Configurações · admin/operador: console_locale_audit, console_sessions, backup_settings, aws_configuration_local, aws_region_catalog, aws_regional_layout, s3_endpoint_rollout. 200 casos conjuntos com manutenção e diagnóstico, dois testes corrigidos e repetidos: opção bloqueada e download CSV seguro. |
| 29/12/2026 | K01, K02, K05, K06, K07, K10, K11, K12, K13 | Validado | PT/EN · próximo: H09 | Integrações · admin: console_locale_audit, async_source_project e frontend_contract; Secret e política mantidos literalmente, cópia única, preços regionais e edição sem repetir gravação. Três casos específicos repetidos após o ajuste. |
| 29/12/2026 | H01, H02, H03, H04, H05, H06, H07, H08 | Validado | PT/EN · próximo: H09 | Waves · operador: wave_configurations, wave_configuration_draft, layout, save_feedback, removal e automatic_wave_confirmation. 124 testes anteriores à confirmação + 8 após carregar o catálogo no teste isolado; identidade e bloqueio de reenvio preservados. |
| 29/12/2026 | K08, K09 | Validado | PT/EN · próximo: H01 | Integrações · admin: import_pipeline_full_console (IAM), console_locale_audit e console_panel_reads. Verificados dados históricos, retenção após erro e remoção após 403, sem nova validação na troca de idioma. |
| 29/12/2026 | F01, F02, F03, F04, F05, F06, F07, F08, F09 | Validado | PT/EN · próximo: H01 | Permissões · admin/operador · permission_*_locale, restore_certification_locale, tiering_probe_locale e import_pipeline_full_console: confirmações simuladas, histórico, CSV/JSON, teclado e troca de idioma. Após isolar o cenário de certificação, 127 testes passaram; 218 contratos do frontend passaram. |
| 29/12/2026 | G01, G02, G03, G04, G05, G06, G07, G08, G09, G10, G11, G12, G13, G14, G15, G16, G17 | Validado | PT/EN · próximo: F01 | Sources · operador/admin: console_locale_audit, source_selector, async_source_catalog, source_region, source_reconciliation, async_discovery_changes, async_inventory, async_object_detail, console_source_completion_publication e source_editor_layout. 78 casos + 25 de gráfico, catálogos e relatório. G12 coberto por console_discovery_panel. |
| 29/12/2026 | E01, E02, E03, E04, E05, E06, E07, E08, E09, E10, E11, E12, E13, E14 | Validado | PT/EN · próximo: F01 | Projetos · admin/operador: console_locale_audit, project_summary_locale, project_wave_locale, transfer_drain_locale, executive_*, console_exports e async_project_closure; 263 casos na bateria de projetos, mais 8 após localizar gates, contagens e emissão. |
| 29/12/2026 | D13 | Validado | PT/EN · próximo: E01 | Discovery · console_discovery_panel e discovery_queue_integrity: seleção, cancelamento, retorno incompleto, catálogo atrasado; 11 casos de integridade passaram. |
| 29/12/2026 | D09, D10, D11 | Validado | PT/EN · próximo: D13 | Operador/visualizador · restore_monitor, restore_monitor_popup_locale, restore_monitor_dismiss_layout, import_pipeline_full_console e restore_statistics: posição do botão corrigida em 390/709/1440 px, paginação, ordenação, filtros e retry. |
| 29/12/2026 | D01, D02, D03, D04, D05, D06, D07, D08, D12, D14, D15, D16, D17, D18, D19 | Validado | PT/EN · próximo: D09 | Queue · operador/admin: console_health_panels, operational_locale_refresh, transfer_history, restore_statistics, wave_completion_preference, active_operations_integrity, console_flight_board, deep_audit_queue_locale, console_locale_audit, async_operational_modals, aws_auth_blocker. Dados literais preservados no histórico. |
| 29/12/2026 | C06 | Validado | PT/EN · próximo: D01 | Operador · test_status_indicator_accessible_actions e operational_locale_catalogs: 8 casos; seis indicadores com dica e nome acessível, gravidade preservada. |
| 29/12/2026 | C01, C02, C03, C04, C05, C09, C10, C11 | Validado | PT/EN · próximo: C06 | Status · console_health_panels, status_uptime, console_sessions, console_locale_audit e console_panel_reads: operador/admin, leituras lentas e indisponíveis, relógios, backups, notificações, credenciais e sessões. active-transfers é contêiner vazio; resumo ativo em Queue. |
| 29/12/2026 | B02, B03, B04, B05, B06, B07, B08, B09, B10, B11, B12 | Validado | PT/EN · próximo: C01 | Admin e operador · Chromium: console_locale_audit, update_release_notes, action_menu, button_tooltips, list_pagination, console_freshness_locale; título e foco do menu corrigidos, confirmação, alertas, teclado, navegação e Sobre. |
| 29/12/2026 | A01, A02, A03, A04, A05, A06, A07 | Validado | PT/EN · próximo: B02 | test_console_export_login_browser.py e test_console_locale_audit_browser.py: credenciais, senha, desafio, inscrição, conta, perfil e foco; 9 casos Chromium |
| 29/12/2026 | B01 | Validado | PT/EN · próximo: A01 | test_import_pipeline_full_console_browser.py e test_console_locale_audit_browser.py: clique CSV, teclado JSON, alertas operacionais e segurança (4 casos) |

Ao parar, atualizar o ponto de retomada, o contador e a tabela. Registrar ID, perfil,
idioma, cenário, última ação, próximo passo e, se houver, texto residual ou bloqueio.
Usar **Em revisão**, **Correção pendente**, **Bloqueado** ou **Validado**.
Marcar somente itens validados com evidência de teste. Manter IDs estáveis;
novas superfícies entram ao fim do grupo. Progresso = caixas marcadas / total de caixas.

## Escopo e método

Levantamento estático das rotas em `app/main.py` e de 3 HTML e 59 JS próprios
na raiz de `app/static`. Entradas: `/login`, `/` e `/diagnostics`.
O console inclui Status, Queue, Migrations, Settings e About.
O inventário cobre 35 modais identificados na marcação e 22 superfícies adicionais
criadas em JavaScript. Os 165 itens são cenários de revisão, não páginas distintas:
uma tela pode ter vários fluxos. Cada referência é um ID ou arquivo relativo a
`app/static`. Não inclui bibliotecas externas, documentação automática da API ou PDFs.

Para cada item, conforme aplicável:

1. Abrir diretamente em inglês, recarregar e verificar persistência. Trocar PT → EN
   e EN → PT → EN com a tela aberta, preservando filtros, foco e rascunhos.
2. Conferir títulos, campos, opções, placeholders, botões, tabelas, paginação,
   dicas, popups, nomes acessíveis, datas, unidades, plurais e textos dinâmicos.
3. Exercitar carregamento, vazio, sucesso, validação, erro, atraso, bloqueio por
   permissão e recuperação. Checar teclado e largura reduzida.
4. Usar dados simulados para ações com efeitos externos. A troca de idioma não deve
   repetir requisições nem disparar ações. Preservar nomes de clientes, chaves,
   logs brutos, códigos técnicos e respostas literais de provedores.
5. Registrar o resultado no diário acima e testar novamente após qualquer correção.

## A — Acesso e conta (7)

- [x] **A01** — Login: credenciais, mostrar senha, idioma, erros e sessão expirada · `login`
- [x] **A02** — Troca obrigatória e confirmação de senha · `login.js`
- [x] **A03** — MFA: desafio, recomendação, adiamento e recuperação · `login.js`
- [x] **A04** — MFA: inscrição, QR, chave manual, códigos de recuperação e conclusão · `login.js`
- [x] **A05** — Menu do usuário, permissões, sair e bloqueios por perfil · `console-user-menu`
- [x] **A06** — Perfil, senha, autenticadores, remoção e alertas · `console-profile-modal`
- [x] **A07** — Inscrição MFA no console e confirmação dos códigos · `console-mfa-enrollment-modal`

## B — Console compartilhado (12)

- [x] **B01** — Faixa de alertas, sobreposição com botões de modal e avisos de segurança · `alerts`
- [x] **B02** — Navegação, relógio, presença, conexão e idioma · `banner-clock`
- [x] **B03** — Menu de configurações, itens administrativos e descrições · `settings-menu-options`
- [x] **B04** — Abertura de tópicos, títulos, fechar, retorno e foco · `settings-topic-modal`
- [x] **B05** — Rodapé, ações de migração e mensagens rotativas · `operational-statusbar`
- [x] **B06** — Avisos transitórios, erro de API, timeout e ação de recuperação · `notification-stack`
- [x] **B07** — Confirmação comum, ações destrutivas, cancelar e teclado · `confirm-modal`
- [x] **B08** — Ajuda de campo e botão, ícones, atributos acessíveis e atalhos · `button-tooltips.js`
- [x] **B09** — Menus de ação, indisponibilidade, teclado e foco · `action-menu.js`
- [x] **B10** — Paginação, primeira e última página, contagens e limites · `list-pagination.js`
- [x] **B11** — Preparação, dados preservados, atraso, nova tentativa e falha de leitura · `console-freshness.js`
- [x] **B12** — Sobre, versão, princípios, imagens e presença anônima · `view-about`

## C — Status (11)

- [x] **C01** — Entrada, atualização de cartões e ausência de dados · `view-dashboard`
- [x] **C02** — Saúde, uptime, CPU, memória, disco, sessões e totais · `health`
- [x] **C03** — Serviços, workers, timers, reinícios e detalhes · `services`
- [x] **C04** — Resumo de transferências em execução · `active-transfers`
- [x] **C05** — Backups PostgreSQL, validação, inventário, paginação e falhas · `status-backups`
- [x] **C06** — Indicadores operacionais, gravidade, unidades e encerramento de alertas · `observability`
- [x] **C07** — Evidências por indicador, paginação e retorno · `observability-details`
- [x] **C08** — Detalhe de tarefa, texto completo, navegação por trecho e recuperação · `console-observability-details.js`
- [x] **C09** — Notificações persistidas, filtros, paginação e mensagens do servidor · `notification-center`
- [x] **C10** — Credenciais, integrações e estados de prontidão · `readiness-dashboard`
- [x] **C11** — Sessões autenticadas: navegação, revogar e permissões · `console-active-sessions-modal`

## D — Queue (19)

- [x] **D01** — Entrada, atualizações manual e automática, intervalo e bloqueios · `view-queue`
- [x] **D02** — Cartões de atividade, limites, taxas e carregamento após reinício · `activity`
- [x] **D03** — Histórico de taxa: gráfico, amostras, datas e navegação por teclado · `transfer-history-modal`
- [x] **D04** — Histórico de arquivos por minuto e hora, vazio e amostras inválidas · `transfer-history.js`
- [x] **D05** — Transferência contínua, consumo recente e motivos de decisão · `index.html`
- [x] **D06** — Raijus ativos e ociosos, prioridades, P0, waves e sources · `priority-badge.js`
- [x] **D07** — Operações em andamento e detalhe: polling, transferência e evidência · `active-operations`
- [x] **D08** — Fila de transferência, estoque, previsões, admissão e drenagem · `transfer-queue`
- [x] **D09** — Monitor de waves: estados, legenda, expiração, contadores e remoção · `monitor-overview-open`
- [x] **D10** — Tabela de waves: ordenação, tiers, expirações e regras de inclusão · `monitor-overview`
- [x] **D11** — Motivos de retry e retomada, filtro, horários e paginação · `transfer-retry-report`
- [x] **D12** — Inventário de bordo, projeções, linhas do tempo e sobreposições · `flight-board-modal`
- [x] **D13** — Fila de discovery, busca de job, checkpoint, progresso e cancelamento · `discovery-queue`
- [x] **D14** — Auditorias profundas, pausar, retomar, expandir e erros · `deep-audits`
- [x] **D15** — Tarefas recentes e links para histórico · `daily-queue`
- [x] **D16** — Eventos recentes e evidência operacional · `daily-events`
- [x] **D17** — Fila durável, filtros, recuperação, tarefas vencidas e confirmações · `durable-queue-modal`
- [x] **D18** — Histórico operacional, source, evento e detalhe · `operational-history-modal`
- [x] **D19** — Autenticação AWS bloqueada, motivo, revalidação e recuperação · `aws-auth-blocks-modal`

## E — Migrações e projetos (14)

- [x] **E01** — Entrada, seletor de projetos, carregamento e catálogo vazio · `view-migrations`
- [x] **E02** — Criar projeto, nome duplicado e falha · `migration-project-create-modal`
- [x] **E03** — Renomear projeto e conflitos · `migration-project-rename-modal`
- [x] **E04** — Resumo, cartões, legenda e atualização incompleta · `migration-project-summary`
- [x] **E05** — Prévia de arquivamento, impedimentos e confirmação · `migration-project-archive`
- [x] **E06** — Waves do projeto, filtro de source, status e paginação · `migration-project-waves`
- [x] **E07** — Drenagem, pausa e retomada do projeto · `project-transfer-drain`
- [x] **E08** — Resumo executivo, estimativas, tabela por source e exportação · `project-executive-summary-modal`
- [x] **E09** — CSV executivo, geração, download e política de reutilização · `executive-exports-modal`
- [x] **E10** — Automação de CSV, cron, PAR e prévia · `executive-automation-modal`
- [x] **E11** — Relatórios multiprojeto, histórico, menu e exclusão · `executive-reports-modal`
- [x] **E12** — Editor de relatórios, projetos, agendamento e credenciais · `executive-report-editor`
- [x] **E13** — Gates de encerramento, justificativa, prévia PDF e emissão · `project-closure-modal`
- [x] **E14** — Exportações de projeto, source, wave, tarefas e eventos; cancelar e remover · `console-exports-modal`

## F — Permissões AWS por projeto (9)

- [x] **F01** — Entrada, resumo, carregamento, atualização e avisos de histórico · `project-aws-permissions-modal`
- [x] **F02** — Execuções salvas, paginação e modo somente leitura · `permission-report-history`
- [x] **F03** — Tabelas, capacidades, evidências, ajuda, região e tempos · `aws-permission-report-locale.js`
- [x] **F04** — Verificações individuais, confirmação, andamento, falha e reconexão · `permission-watch.js`
- [x] **F05** — Verificações em lote por escopo, confirmação e resultado · `data-permission-run`
- [x] **F06** — Certificação operacional, custos, permissões, etapas e navegação · `data-connection-restore-test`
- [x] **F07** — Intelligent-Tiering, escopo regional, preço, job novo ou reutilizado · `data-intelligent-tiering-archive-probe`
- [x] **F08** — CSV de testes individuais e mensagens de geração · `permission-individual-export.js`
- [x] **F09** — Ações de download do relatório CSV e JSON, erros e ajuda · `permission-report-download-json`

## G — Sources e descoberta (17)

- [x] **G01** — Seleção de source, contexto, ações e pesquisa vazia · `source-combobox`
- [x] **G02** — Resumo, inventário, cartões, alertas e atualização · `source-summary`
- [x] **G03** — Nova source e edição, conexão, região, prioridade e validações · `source-modal`
- [x] **G04** — Prefixos, lista de inclusão, rejeições e remoção · `source-prefix-control`
- [x] **G05** — Destino OCI, bucket, prefixo e identidade · `source-destination-prefix-field`
- [x] **G06** — Troca de projeto, elegibilidade e confirmação · `source-migration-project`
- [x] **G07** — Aplicação de alteração e retorno de operação · `source-mutation-modal`
- [x] **G08** — Pausa, reativação, remoção e impedimentos · `source-lifecycle-action`
- [x] **G09** — Validação OCI, divergências e reconciliação · `source-validate-destination`
- [x] **G10** — Discovery remoto, redescoberta, justificativa e alertas de custo · `discovery-modal`
- [x] **G11** — Discovery por arquivo e manifesto S3, validação e envio · `inventory-file-field`
- [x] **G12** — Histórico de discovery e resultado por execução · `discovery-history-modal`
- [x] **G13** — Alterações detectadas, contagens e navegação · `discovery-changes-modal`
- [x] **G14** — Inventário, filtros, tiers, estados, paginação e CSV · `discovered-objects-modal`
- [x] **G15** — Detalhe do objeto, integridade, metadados e tags · `object-detail-modal`
- [x] **G16** — Resultado da migração, fechamento, evidências e totais · `source-completion-modal`
- [x] **G17** — Gráficos da source, desempenho, ociosidade, telemetria e overhead · `source-throughput-chart`

## H — Configuração de waves (18)

- [x] **H01** — Lista, totais, estados, carregamento e atualização · `wave-configurations-modal`
- [x] **H02** — Parâmetros salvos, descrição e métodos · `wave-configuration-parameters-modal`
- [x] **H03** — Editar, validar, salvar, conflitos e remoção · `wave-configuration-editor`
- [x] **H04** — Nova configuração, método, restrições, descrição e envio · `wave-creation-card`
- [x] **H05** — Wave manual, classes, estratégia e limites · `wave-method-manual`
- [x] **H06** — Automática, prévia, avisos e erro · `wave-method-automatic`
- [x] **H07** — Por prefixo, prévia, validações e limites · `wave-method-prefix`
- [x] **H08** — Importação prioritária, leitura e resultado · `wave-method-priority-import`
- [x] **H09** — Pipeline contínua, estimativa, duração e proteção da janela · `wave-method-dynamic`
- [x] **H10** — Filtros de pipeline, seleção e múltiplos prefixos · `pipeline-filter`
- [x] **H11** — Pipeline por arquivo, validação, prioridade normal e P0 · `wave-method-import-pipeline`
- [x] **H12** — Objetos ausentes, consentimento, relatório e download · `import-missing-reports.js`
- [x] **H13** — Incremental, rotas, frequência e escopo inicial · `incremental-fields`
- [x] **H14** — Discovery direcionado por chaves exatas, consentimento, progresso e nova tentativa · `import-discovery.js`
- [x] **H15** — P0 por objeto, seleção, verificação local, S3 e revogação · `express-preparation`
- [x] **H16** — Autorização, capacidade, expiração e bloqueios P0 · `express-dispatch`
- [x] **H17** — Recibo de criação, espera, processamento e falhas · `continuous-pipeline-launch-status`
- [x] **H18** — Histórico de pipeline, recuperação e liberação de restore · `pipeline-history`

## I — Waves, relatórios e restore (14)

- [x] **I01** — Lista da source, paginação, ações, enfileirar todas e progresso · `waves`
- [x] **I02** — Menu de wave, ações desabilitadas, pausar, retomar e reprocessar · `source-waves.js`
- [x] **I03** — Resumo, estado, distribuição e progresso por tier · `wave-report-modal`
- [x] **I04** — Atualização do relatório, avisos e dados preservados · `wave-report-publication.js`
- [x] **I05** — Histórico, timeline, tempos e evidências · `wave-report-history-pages.js`
- [x] **I06** — Arquivos em archive, amostras e paginação · `wave-report-archive-pages.js`
- [x] **I07** — Diagnóstico de restore, motivos AWS e recibos ausentes · `wave-report-reason-pages.js`
- [x] **I08** — Falhas de cópia, exemplos e recuperação · `wave-report-failure-pages.js`
- [x] **I09** — Acompanhamento do restore, totais por tier e progresso · `wave-restore-modal`
- [x] **I10** — Job Batch, fila, polling, navegação, horários e tentativas · `queued-restore.js`
- [x] **I11** — Janelas de expiração, observações S3 e aprovações de recuperação · `restore-monitor.js`
- [x] **I12** — Repetir cópias, escopo, confirmação e resultado · `copy-retry-modal`
- [x] **I13** — Auditoria SHA-256, custos, consentimento e início · `audit-modal`
- [x] **I14** — Custo estimado, componentes, unidades e preços indisponíveis · `wave-cost-modal`

## J — Configurações e administração (11)

- [x] **J01** — Navegação entre tópicos e restrições por perfil · `view-settings`
- [x] **J02** — Transferência, multipart, restore, limites, buffers e telemetria · `settings-operational`
- [x] **J03** — Políticas de senha, acesso, timeline e endpoint · `console-general-section`
- [x] **J04** — Mudança de endpoint, manutenção, confirmação e reversão · `console-web-bind-workflow-modal`
- [x] **J05** — Usuários locais, pesquisa, permissões, ações e restrições · `console-users-section`
- [x] **J06** — Criação, senha temporária e resultado · `console-create-user-modal`
- [x] **J07** — Edição, perfis, MFA, bloqueios e redefinições · `console-edit-user-modal`
- [x] **J08** — Redefinir senha, confirmação e feedback · `console-reset-user-password-modal`
- [x] **J09** — Sessões atuais e anteriores, paginação e revogação · `console-session-history`
- [x] **J10** — Auditoria de autenticação, filtros e eventos · `console-audit-section`
- [x] **J11** — Destino OCI, agendamento, validação e falha de backup · `postgres-backup-modal`

## K — Integrações e preços (13)

- [x] **K01** — Conexões, segredos, atualização, registro e rejeições · `settings-aws`
- [x] **K02** — Modelo JSON de segredo, cópia e instruções · `aws-secret-template-modal`
- [x] **K03** — Detalhes de conexão, roles, regiões e controles · `aws-connection-configuration-modal`
- [x] **K04** — Perfil regional, endpoints, certificados e validação · `aws-connection-profile-modal`
- [x] **K05** — Limites de API, concorrência e persistência · `aws-connection-limits-modal`
- [x] **K06** — Templates de permissão, seleção e download · `aws-connection-permission-template-modal`
- [x] **K07** — Inventário de buckets, cache e atualização · `settings-oci`
- [x] **K08** — Pré-validação IAM, grupo dinâmico, policy e erros · `oci-iam-preflight`
- [x] **K09** — Prontidão das integrações e credenciais · `readiness`
- [x] **K10** — Ativação de estimativas, escopo e alertas · `settings-cost-estimation`
- [x] **K11** — Atualização de tarifas públicas, intervalo e status · `global-pricing-settings`
- [x] **K12** — Lista pública AWS por região e saída de dados · `public-pricing-modal`
- [x] **K13** — Preços contratuais, moeda, requisições, tráfego e OCI · `cost-pricing-modal`

## L — Manutenção e atualização (12)

- [x] **L01** — Iniciar e liberar manutenção, participantes, bloqueios e recuperação · `console-maintenance-section`
- [x] **L02** — Aviso global de manutenção, idade e ações permitidas · `raijin-maintenance-banner`
- [x] **L03** — Manutenção regional, etapas, reconexão e resultado · `regional-maintenance-session`
- [x] **L04** — Verificar atualizações, revisões, schema, impacto e rejeições · `console-update-section`
- [x] **L05** — Commits disponíveis, intervalo e truncamento · `console-update-commits-modal`
- [x] **L06** — Notas instaladas, vazio e falhas de leitura · `console-release-notes-modal`
- [x] **L07** — Confirmação de instalação, backup, cancelamento e encerramento · `console-update-workflow-modal`
- [x] **L08** — Progresso principal, diagnósticos, ação de cancelar e conexão · `raijin-update-session`
- [x] **L09** — Painel lateral: checkpoints, tempos e operações bloqueantes · `update-session.js`
- [x] **L10** — Painel lateral: dump, catálogo, upload OCI, validação e tamanho · `update-session.js`
- [x] **L11** — Painel lateral: instalação, host, containers e reinício · `update-session.js`
- [x] **L12** — Painel lateral: prontidão da API, banco, workers, falha e retorno ao login · `update-session.js`

## M — Logs e diagnóstico (8)

- [x] **M01** — Logs: filtros, período personalizado, leitura e download · `console-application-logs-section`
- [x] **M02** — Bundle, período, envio, recibo, cópia e tamanho · `console-diagnostic-bundle`
- [x] **M03** — Configurar PAR, prefixo, validação e avisos · `console-diagnostic-par-modal`
- [x] **M04** — Substituir PAR, confirmação e falha · `console-diagnostic-par-replace-modal`
- [x] **M05** — Diálogo de telemetria, ajuda e mensagens de coleta · `console-diagnostic-telemetry`
- [x] **M06** — Diagnóstico independente, idioma, período e estado da PAR · `diagnostics.html`
- [x] **M07** — Gerar, repetir, enviar, recibo, dados indisponíveis e erros · `diagnostics.js`
- [x] **M08** — Diagnóstico independente: editar PAR, salvar e atualizar · `par-form`
