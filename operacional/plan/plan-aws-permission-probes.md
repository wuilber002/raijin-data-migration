# Testes modulares de permissões AWS

Status: implementação e validação local concluídas na branch
`feature/aws-permission-probes`; aceite operacional com a AWS permanece
pendente. Sem promoção à main.

## Objetivo

Permitir testes por capacidade, source ou conexão, com resultados independentes
e atualização progressiva, sem repetir o relatório completo ao testar uma linha.

## Contrato

- Cada capacidade possui implementação e metadados próprios: operação real ou
  simulada, leitura ou alteração, possibilidade de custo e necessidade de aprovação.
- Testes individuais executam somente a capacidade solicitada e os pré-requisitos
  necessários. Os agrupamentos reutilizam os mesmos módulos.
- Usar o perfil, a região e os endpoints efetivos da source; distinguir falha de
  rede, permissão negada e impossibilidade de obter evidência. Não inventar chave
  de objeto nem interpretar ausência de inventário como permissão negada.
- Ações que criam recursos ou podem produzir efeitos não são disparadas sem
  confirmação explícita. Respeitar manutenção e não registrar credenciais.
- Guardar execução e resultados individualmente, evitar duplicação concorrente
  por teste e contexto e não substituir resultados de outros testes.
- Fornecer progresso e resultados assim que disponíveis via SSE, com retomada e
  consulta persistida quando a conexão for interrompida.
- Mostrar ícones acessíveis e explicações para tipo, efeitos e possível custo;
  consultas reais também podem gerar cobrança de requisições.

## Etapas

1. Extrair catálogo e operações independentes com testes unitários.
2. Implementar fila persistente, isolamento de contexto e execução segura.
3. Disponibilizar API de execução, histórico, eventos SSE e recuperação.
4. Integrar botões individuais e conjuntos, feedback e ícones acessíveis.
5. Validar concorrência, manutenção, falhas AWS, segurança e regressões antes
   de considerar a entrega pronta para publicação.

## Andamento

- Fila e conjuntos persistidos, deduplicação por contexto, lease e SSE em
  implementação integrada ao Raikō::Kō; testes locais e de concorrência em
  PostgreSQL iniciados.
- Testes de localização, listagem, leitura e identidade executam operações reais;
  PutObject, CreateJob e PassRole usam simulação IAM explicitamente inconclusiva.
- O relatório histórico permanece imutável; evidências individuais possuem
  armazenamento próprio. Ações Batch produtivas continuam sob aprovação explícita.
- A suíte de regressão teve 60 aprovações e três skips dependentes de ambiente;
  testes específicos adicionais de HTTP/SSE, Chromium, concorrência e migração
  PostgreSQL foram executados. Não houve teste na AWS ou implantação no cliente.
