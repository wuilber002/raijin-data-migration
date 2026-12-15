# Saúde de rotas regionais AWS

## Escopo e limites

- A validação manual registra TCP/TLS separadamente para S3 e STS, com validade de cinco minutos e identificação da configuração examinada. Ela não valida credenciais, autorização ou objetos.
- Seleções automáticas priorizam rotas com evidência válida de sucesso, aceitam as não verificadas e evitam as declaradas indisponíveis até expirar a evidência. Nunca modificam a região do bucket por inferência.
- A revalidação da source usa até duas sondas simultâneas por processo, prazos menores e orçamento total; operações de rede que continuam após o retorno mantêm suas vagas até terminar.
- A tabela distingue tipo de verificação e serviço para futura automação de rotas e autenticação. Este fluxo não instala agendamento nem interrompe operações existentes.

## Validação

- Criação/revalidação: 41 testes SQLite e 29 PostgreSQL; sondas paralelas, prazo, lotação e descarte de configuração alterada também têm testes direcionados.
- Interface: 18 testes Chromium, incluindo estado de espera e distinção entre conectividade e autorização. O teste HTTP confirmou permissão ADMIN e CSRF.
- Migração incremental 126→127 validada em SQLite e PostgreSQL descartáveis, com preservação de dados, idempotência e falha segura para tabela ausente.
- A branch independente `feature/ui-assincrona` também usa provisoriamente a revisão 127: sua integração posterior requer convergência explícita para não sobrescrever ou confundir históricos.
- Não houve teste contra endpoints AWS reais nesta implementação; a validação operacional deve ser feita pelo administrador após atualização da VM.
