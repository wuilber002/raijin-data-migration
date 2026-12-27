# Notas de atualização

Inclua as notas no próprio commit funcional, após uma linha em branco:

```text
fix(inventory): unifica contadores de tiers S3

Release-Title: Contadores de inventário
Release-Note: Os resumos usam os mesmos totais por classe S3.
 Inventários antigos são recuperados em segundo plano.
```

Use um título de até 120 caracteres e uma descrição de até 600. Indente
continuações com um espaço. Em squash, mantenha as notas no commit final.
Commits apenas de testes ou documentação podem usar `Release-Skip: true`
sozinho no último parágrafo. Merges sem notas não repetem as mudanças
dos commits originais. O histórico técnico continua incluindo esses commits.

Antes da publicação, atualize a referência remota e valide:

```sh
git fetch origin main
python3 scripts/release_notes.py origin/main HEAD
python3 scripts/check_release_schema.py HEAD
```

O workflow Validate verifica o intervalo em PRs e pushes na main. Para
bloquear antes do merge, exija esse check na proteção da branch. Para
validar também pushes diretos antes do envio, em clones sem hooks próprios,
ative `git config --local core.hooksPath .githooks` após revisar o hook.
Essa configuração afeta todas as worktrees do clone. Se já houver hooks,
integre o validador ao pre-push existente em vez de substituí-los.

O hook também compara a versão do esquema no commit a enviar com os dois
campos de `release-manifest.json`, sem carregar a aplicação. Ao criar uma
migração, atualize `contracts.database_schema` e
`database_migration.required_revision` no mesmo commit e preserve
`EXPAND_ONLY`. Para verificar a importação isolada usada pelo CI, execute
`python3 -m pytest -q tests/test_production_migrations.py::test_release_manifest_declares_current_production_schema_revision`.
Os testes usam SQLite em memória na importação e não precisam de credenciais
da instalação.

O catálogo `app/static/release-notes.json` permanece apenas para revisões
antigas. Não crie outro commit para cadastrar o hash. Sem nota ou entrada
histórica, o console usa o assunto do commit. Isso também pode ocorrer na
primeira instalação feita com o agente antigo.

O host registra os commits entre a revisão anterior e a instalada após uma
atualização bem-sucedida. O console mostra apenas entradas que correspondem a
esse intervalo. Atualizações antigas, ou executadas por um controlador de host
que ainda não registra esse intervalo no resultado final, podem não ter notas
disponíveis; não é seguro presumir que o catálogo inteiro foi aplicado.
