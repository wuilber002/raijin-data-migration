# Limite de rede

Em **Configurações → Configuração operacional → Limite de throughput (Mbps)**:

- `0`: sem limitação de taxa de rede imposta pelo Raijin.
- Inteiros a partir de `100`, inclusive: limite agregado configurado em Mbps.
  Não há mais o teto de 1.200 Mbps no formulário ou na API.
- Negativos, valores entre 1 e 99, fracionários e não finitos são inválidos.

O zero chega ao leitor de bytes como sinal de não aplicar espera por pacing;
não é convertido em uma taxa de 1 byte/s ou 1 Mbps. Os limites de concorrência,
as proteções de memória/CPU/banco e a prioridade dos objetos restaurados
continuam ativos. A expansão de workers ainda exige ganho medido e ocorre
um slot por experimento, respeitando a capacidade segura do host.

Sem limite configurado, as medições não são truncadas em zero e percentuais
de utilização de um limite inexistente aparecem como indisponíveis. A auditoria
não inventa um tempo mínimo teórico a partir de um link não especificado.
O limite congelado no relatório histórico é preservado, inclusive quando zero.

## Previsões não são limitadores

Capacidade física não é infinita. As previsões usam suas observações de lane
quando disponíveis; sem evidência, preservam a referência conservadora inicial
de **1.100 Mbps**, identificada como `UNCAPPED_COLD_START_ESTIMATE`.
Essa referência serve somente para previsão/prioridade; **não limita os bytes**
copiados. Não equivale a comprovar a velocidade física da VM.

## Aplicação e validação

A mudança não exige migração de schema: permanece na versão 19 da base estável.
Salvar a configuração persiste o valor. O dispatcher carrega a política ao
iniciar sua execução; um dispatcher já em curso pode manter a política anterior
até o próximo ciclo. Para trocar de forma previsível, fora da manutenção,
solicite a drenagem global, aguarde o repouso das transferências, salve a
configuração e retome manualmente. A API bloqueia alterações operacionais
enquanto a manutenção estiver ativa; não tente contornar essa proteção para
salvar a configuração. Não é preciso cancelar restores AWS nem descartar backlog.

Depois da atualização, validar `0`, `100` e um valor acima de `1200` no formulário
e conferir `GET /api/settings`. Com `0`, observar taxa real e saúde da VM; a
remoção do limite não assegura uma velocidade mínima de rede.

Esta correção é independente de `feature/console-persisted-read-models` e não
inclui migrações, tabelas ou leitores dessa refatoração.

## Evidência local — 03/12/2026

- Cenários específicos: **30 aprovados**, SQLite/PostgreSQL e Chromium;
  `/tmp/raijin-unlimited-throughput-current-focused.xml`.
- Regressão ampliada de contratos operacionais, interface, prioridade dos
  restores e manutenção: **633 aprovados e 1 ignorado** em 253,69 s;
  `/tmp/raijin-unlimited-throughput-regression-final.xml`. O ignorado é somente
  a variante SQLite de uma checagem de plano PostgreSQL, também executada na
  variante PostgreSQL. Os 30 específicos se sobrepõem à regressão; não somar.
- A regressão já estava carregada antes do último ajuste do fallback de
  previsão sem perfil. Os 30 específicos foram executados depois desse ajuste
  e o cobrem. Não é uma execução integral de todos os testes do repositório.
- Sintaxe JavaScript: 21 scripts inline e assets próprios aprovados.
- Nenhuma VM atualizada, configuração operacional alterada ou chamada AWS/OCI
  real executada nesta validação.
