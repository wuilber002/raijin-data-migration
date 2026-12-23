# Raijin — diretriz global de desenvolvimento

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
