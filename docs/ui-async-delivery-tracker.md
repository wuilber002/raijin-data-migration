# UI assíncrona — entregas incrementais

O plano completo continua ativo. Para entregar valor sem aguardar a conclusão
de todas as telas, trabalhar em pacotes independentes a partir da `main`, com
critérios de aceite e evidências próprios. Não criar uma tarefa concorrente
para cada pacote: atualizar este quadro e o plano operacional local.

| Entrega | Escopo e aceite | Situação |
| --- | --- | --- |
| 0 — recuperação do Kei | Reduzir lote após timeout mantendo checkpoint íntegro. | Publicada na `main` em `b1fb9e4`; instalação e observação no ambiente operacional pendentes. |
| 1 — resumos da source e executivo | Dados atualizados ou estado claro de preparação, preservando último resultado válido; leituras gerenciadas coordenadas para limitar cálculos simultâneos. | Validada localmente na branch `fix/async-summary-recovery`. A recuperação integral do resumo executivo depende também da observação do Kei em produção. |
| 2 — demais painéis prioritários | Definir por tela, mantendo contexto e resultado anterior enquanto aguarda ou em falha. | Pendente; não bloqueia os resumos. |
| 3 — timeline e previsão duráveis | Completar cobertura, consistência e desempenho antes de habilitar o leitor público. | Trabalho privado preservado em `feature/ui-async-recovery`; não bloqueia os resumos. |
| 4 — auditoria do plano completo | Conferir todos os requisitos, concorrência, reconexão, custo e comportamento no ambiente de uso. | Pendente; entregas parciais não equivalem à conclusão do plano. |

Cada pacote deve delimitar escopo e exclusões, ser isolado sobre a `main`
atual, executar os testes pertinentes e registrar resultados e limitações.
Problemas que não impedem o aceite corrente ficam para uma entrega posterior.
Publicar somente com a autorização aplicável e acompanhar o ambiente após a
instalação; testes locais não comprovam desempenho ou recuperação em produção.

## Evidências da entrega 1

- O resumo leve aguarda o bootstrap do escopo; tarefas com dependências
  pendentes cedem posição na fila. Atualizações concorrentes preservam a versão
  solicitada mais recente e impedem a publicação de uma preparação antiga.
- A primeira execução dos 16 cenários de concorrência teve 15 aprovações e uma
  expectativa incompatível com a preservação da solicitação nova. Após ajustar
  essa expectativa, o cenário falho passou em PostgreSQL; outros três testes de
  espera e resultado publicado passaram na mesma repetição.
- Quatro cenários adicionais passaram: bootstrap até publicação em SQLite e
  PostgreSQL, API autenticada e vagas compartilhadas PostgreSQL. Cinco testes
  Chromium verificaram apresentação de versões antigas e valores desconhecidos.
  Uma rajada local de 20 leituras de catálogos respeitou duas vagas globais; ela
  não é teste de carga sustentada nem representa a distribuição da VM.
- O hotfix do Kei já está na `main`. Este pacote não instala alterações na VM,
  não recria snapshots e não garante que todo atraso do resumo executivo será
  eliminado; é preciso observar a evolução e eventuais erros após instalação.
