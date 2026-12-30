# Raijin — diretriz global de desenvolvimento

## Evidência de erros AWS

- Sempre que uma operação AWS falhar, apresentar ao operador a mensagem
  original da AWS sanitizada, código, operação, horário e Request ID quando
  disponíveis, com opção de cópia. Não substituir a evidência por uma
  tradução ou por um estado genérico. Se ausente, truncada ou protegida,
  indicar explicitamente essa limitação. Nunca expor credenciais, tokens,
  URLs assinadas, chaves privadas ou dados sensíveis em telas, logs ou cópias.
- Bloqueios ativos de conexão com impacto operacional devem permanecer
  visíveis em toda a console e nas waves afetadas até recuperação comprovada.
  Testar ausência de vazamentos e a remoção de alertas históricos.

## Regra obrigatória de entrega — GitHub Actions / Validate

- Antes de cada commit, revise o diff e o workflow `.github/workflows/validate.yml`
  vigente. Execute `git diff --cached --check`, os testes afetados e as checagens
  locais aplicáveis do workflow (schema, sintaxe JS, compilação Python, manifesto
  sem credenciais e Terraform). Alterações de rotas exigem também
  `python3 -m pytest -q tests/test_ui_async_route_inventory.py`. Após o commit,
  valide as notas com `python3 scripts/release_notes.py BASE_SHA HEAD_SHA`.
  Registre checagens não executadas. Testes focados não substituem a suíte.
- Antes de integrar na `main`, confira a situação da base. Trabalhe em branch
  separada e prefira validar em pull request. O workflow atual só é disparado
  por PR ou push na main; commit local ou push isolado em outra branch não
  gera essa comprovação. Aguarde o Validate do HEAD do PR antes de integrar.
  A publicação exige FAST, TARGETED e Terraform quando aplicáveis, não a
  regressão inteira. Sem PR, reproduza esses mesmos checks localmente
  antes do push autorizado. Após 10 min sem resultado, revise o bloqueio;
  timeout nunca significa aprovação. Consulte docs/ci-delivery.md.
- Full regression roda separadamente. Uma regressão crítica confirmada
  interrompe novas entregas até a correção. Falhas repetidas não são
  automaticamente aceitas: registre evidência, responsável e decisão.
  Não aguarde o Full para publicar se não houver bloqueio confirmado.
- Se a base ou a alteração estiver vermelha, interrompa publicações em série.
  Identifique a primeira etapa com falha, compare com a base, corrija e
  revalide em branch. Não ignore falhas anteriores, não suprima testes,
  notificações ou etapas para obter sucesso. Não publique com validação
  incompleta sem autorização explícita para a exceção.
- Após cada push coberto pelo workflow, inclusive após integrar na main,
  acompanhe o **SHA completo efetivamente enviado**. Exemplo para main
  (substitua SHA_COMPLETO e RUN_ID; para PR use a branch de origem e
  `--event pull_request`):

  ```sh
  gh run list -R wuilber002/raijin-data-migration -w validate.yml --branch main --event push --commit SHA_COMPLETO --json databaseId,headSha,status,conclusion,url
  gh run view RUN_ID -R wuilber002/raijin-data-migration --json headSha,status,conclusion,url,jobs
  gh run view RUN_ID -R wuilber002/raijin-data-migration --log-failed
  ```

  Repita a consulta até o término; use a última linha em caso de falha.
  Não confunda outro SHA, uma tentativa anterior ou um push aceito com CI
  aprovado. Um novo commit exige nova verificação.
- Só declare a entrega validada e recomende atualização quando a execução
  correspondente estiver `completed` com `conclusion: success` e os jobs
  obrigatórios tiverem passado. Informe SHA, link e resultado. Se a execução
  não aparecer, estiver pendente, cancelada ou inacessível, comunique a
  pendência e o impedimento; não declare sucesso. Em caso de falha, informe
  a etapa, causa conhecida e próxima ação, sem expor segredos dos logs.

## Internationalization (EN-US and PT-BR)

- Develop new code, identifiers, comments, and tests in English. Write new
  user-facing copy in US English and provide its Brazilian Portuguese
  translation in the same change.
- Use the existing i18next flow in `app/static/i18n.js` and keep both catalogs
  (`app/static/locales/en-US.json` and `app/static/locales/pt-BR.json`) in sync.
  For new components, resolve text explicitly with the existing translation
  helper. When extending a legacy component that uses Portuguese text as a
  lookup key, preserve its key convention and add the English translation
  under the same key; do not rename existing keys as part of unrelated work.
- Localize all user-facing strings, including labels, errors, placeholders,
  tooltips, and accessibility text. Use interpolation for complete messages
  and the selected locale for numbers, dates, and quantities.
- Before delivery, verify the changed flow in both languages, including
  switching languages and rendering dynamic content. Do not require a
  reload unless the existing flow explicitly does.

## Popups de ajuda

- A ajuda de botões aparece após 5 segundos contínuos de hover ou foco.
  Não atrasar ações, abertura de menus ou avisos operacionais.

- Sempre use os popups do Raijin, nunca o tooltip nativo do navegador
  (`title` em HTML ou `<title>` em SVG). Para botões use
  `RaijinButtonTooltips.set`; para texto simples use `data-popup-text`.
- Dimensione a caixa pelo conteúdo, respeite os limites da tela e ofereça
  acesso por mouse e foco de teclado, com descrição acessível.

## UI assíncrona primeiro (UI-async first)

Aplica-se a toda a interface, tanto em novas funcionalidades quanto em correções.

- Antes de implementar, verifique os modelos de leitura, contratos e fluxos de
  atualização existentes. Reutilize dados persistidos no escopo correto.
- Prepare e persista agregações e cálculos no backend, de forma assíncrona.
  Prefira leituras leves e limitadas. Não transfira varreduras ou cálculos
  pesados para o caminho síncrono de abertura ou atualização de uma tela.
- A UI deve apresentar e formatar os dados. Evite consultas adicionais por
  item, card ou interação e cálculos de negócio no navegador. Só abra exceção
  após avaliar e documentar por que é a melhor ou única opção e seu custo.
- Mantenha a interface responsiva durante atualizações. Preserve a última
  versão válida do mesmo contexto com indicação de defasagem ou falha.
  Diferencie dados indisponíveis de valores iguais a zero.
- Valide a consistência dos dados, o comportamento durante atualização e o
  impacto em consultas, tempo de resposta e carga antes de entregar.
