# Configurações de waves por source

Status: implementado e validado localmente. Aguarda autorização de publicação e
aceite em homologação; não publicado nem aplicado em VM.

Branch: `feature/wave-configurations`, baseada em `main` (`baac7a9`), independente de `feature/console-persisted-read-models`.

## Decisões aprovadas

- Trocar a entrada “Criar onda” por “Configurar onda”, com modal por source,
  histórico de configurações, parâmetros e ação “Nova configuração”.
- Permitir múltiplos pipelines na mesma geração de discovery. Exemplo:
  import de 16.008 arquivos → import de 1.288 → pipeline normal do restante.
- Execução sequencial por source, por ordem de cadastro, confirmada pelo usuário.
  A seguinte aguarda a conclusão das transferências da anterior. Falhas ou
  pausas da anterior não autorizam ultrapassagem.
- Reservar os objetos de cada import enquanto aguarda em fila. Uma nova lista
  não pode reivindicar objetos já reservados; um pipeline normal não os consome.
- Editar somente os pipelines contínuos (normal/import), antes da criação da
  última wave, mesmo que a transferência dessa última wave ainda não terminou.
- Campos editáveis: tamanho máximo por wave, unidade, retenção do restore,
  tier e estratégia de transferência. Seleção, lista, prefixo, classe e source
  ficam imutáveis. Edição vale apenas para waves futuras.
- Decisão adicional: depois de iniciada/processada, a configuração não pode
  ser excluída. Somente configurações ainda em fila, nunca iniciadas, podem
  ser removidas, liberando suas reservas. Validar isso na API, não só na UX.
  A primeira configuração ainda aguardando admissão do controlador também
  está em fila: não é considerada iniciada apenas por estar na primeira posição.
- Não reenviar/cancelar restore, não alterar jobs AWS nem transferências
  existentes, não retomar pausas/drenagens automaticamente.

## Implementação

- [x] Registro de configurações e vínculo de waves/pipelines; parâmetros
  originais, revisão e instante de início persistidos.
- [x] Migração aditiva v21 e manifesto; importar histórico legado sem varrer
  objetos ou inventar agrupamentos que não eram registrados.
- [x] Fila por source e reserva de listas importadas; serializar criação,
  materialização, edição e exclusão com lock da source.
- [x] Selo persistente de última wave criada; edição com revisão otimista,
  allowlist estrita e eventos antes/depois.
- [x] Exclusão somente de configurações em fila/nunca iniciadas, com auditoria
  e liberação atômica dos itens importados.
- [x] Modal, listagem paginada, consulta, nova configuração, edição e exclusão.
- [x] Regressão SQLite/PostgreSQL, concorrência, RBAC/CSRF/manutenção.
- [x] Teste real de navegador, desktop/mobile e respostas atrasadas.
- [x] Revisão final na branch isolada.

## Ajuste de UX solicitado — ações da source

- [x] Ações no canto superior direito do resumo: ícones de objetos, custo
  (quando habilitado), parar/retomar transferências e auditoria profunda.
- [x] “Resultado final” na segunda linha e “Configurar onda” na terceira,
  alinhados à esquerda. Removido o card separado de configurações.
- [x] Preservar confirmações, estados de drenagem, nomes acessíveis e tooltips;
  ordem de tabulação acompanha a ordem visual.
- [x] Preservar um único botão de configuração em atualizações do resumo e
  trocas de source, sem duplicação ou perda do acesso ao modal.
- [x] Chromium real: layout em 1470, 1280, 390 e 320 px; ações, alternância
  de drenagem, custo opcional, recarga e acesso ao modal. **2 testes aprovados**
  em `/tmp/source-actions-browser.xml`.
- [x] Contratos de interface: **206 aprovados** em
  `/tmp/source-actions-contracts.xml`.
- [x] Regressão conjunta de interface, ciclo de vida SQLite/PostgreSQL e HTTP:
  **260 aprovados** em `/tmp/source-actions-regression-host.xml`. Junto aos
  dois testes de navegador, são **262 testes distintos aprovados** neste ajuste.

Sem mudança na lógica de pipelines, banco de dados ou publicação em main.

### Confirmação: criação somente no modal

A antiga seção “Criar ondas” já foi removida da tela principal nesta branch.
O único formulário foi mantido dentro de “Configurar onda” → “Nova configuração”.
Adicionada regressão estrutural do HTML e verificação no navegador para assegurar
que ele não aparece fora do modal, antes de abrir a nova configuração ou depois
de fechar o modal. **207 contratos e 2 testes Chromium aprovados** em
`/tmp/wave-creation-modal-only-contracts.xml` e
`/tmp/wave-creation-modal-only-browser.xml`. Nenhuma alteração adicional de
runtime foi necessária; o print apresentado corresponde ao layout anterior.

## Evidências de validação local

- Regressão de API, contratos, migrações e HTTP: **536 aprovados**;
  `/tmp/wave-configurations-api-regression-pass.xml`.
- Ciclo de vida, corrida edição/materialização, remoção/materialização e
  migração real PostgreSQL v20 → v21: **55 aprovados, 4 skips**;
  `/tmp/wave-configurations-lifecycle-final.xml`. Os skips correspondem às
  variantes SQLite de contratos que exigem locks/DDL PostgreSQL; as variantes
  PostgreSQL foram executadas.
- Chromium real desktop/mobile, formulário original, JSON, seleção da source,
  segurança da renderização e sintaxe dos scripts: **1 aprovado**;
  `/tmp/wave-configurations-browser-final.xml`.
- Horizonte progressivo 2 → 3 waves também exercitado em regressão com
  SQLite/PostgreSQL, sem alteração da política de admissão de restore.
- `py_compile` e `git diff --check` sem erros.

A recuperação de pipeline mantém a posição original na fila, para que uma
configuração nova não ultrapasse o trabalho retomado. A API rejeita uma source
ocupada pela materialização com conflito explícito em vez de aguardar um lock
por minutos. Registros legados não agendados continuam somente para consulta.

## Compatibilidade / limites explícitos

Pipelines existentes são exibidos como legados, mantendo seus parâmetros atuais.
Waves avulsas antigas não guardavam seu agrupamento original: a migração preserva
uma configuração legada por wave sem atribuir um modo de formulário inventado.
A lista de import já é persistida como itens do pipeline; o novo registro guarda
quantidade e SHA-256 da lista recebida, não duplica o conteúdo textual.
As waves de cada configuração podem ser consultadas de forma paginada, incluindo
os parâmetros efetivamente recebidos por cada wave ao nascer.

Atualização requer backup e manutenção via processo normal da plataforma. Esta
branch não contém o desenvolvimento de persisted read models. A futura integração
com essa branch precisará conciliar as migrações ainda não publicadas dela.

## Aceite em homologação (após autorização de publicação/atualização)

1. Abrir “Configurar onda” e conferir o pipeline atual da source e as waves ligadas.
2. Cadastrar dois imports disjuntos e um pipeline normal sem novo discovery;
   confirmar que somente o primeiro gera/submete waves.
3. Editar os cinco campos e verificar preservação das waves existentes.
4. Remover um import ainda em fila; conferir liberação de sua lista sem
   alterar a configuração em processamento.
5. Tentar excluir configuração iniciada e editar uma que criou a última wave:
   ambas as operações devem ser negadas no servidor.
6. Conferir avanço FIFO após conclusão e preservação de fila/bloqueios em reboot.

Nenhuma publicação em main, migração de produção ou operação cloud está autorizada
automaticamente por este documento.
