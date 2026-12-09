# Barreira da console durante atualizações

A instalação aprovada pela console mantém o processamento em manutenção.
Essa trava operacional só é removida manualmente depois do login; nenhum
resultado de atualização, probe HTTP ou botão de navegação a encerra.

## Acompanhamento

Antes de enviar a instalação, a console guarda no `sessionStorage` um ID
aleatório da solicitação e a revisão aprovada completa. A API valida esse ID
sob ADMIN + CSRF e o publica no canal existente do host. Se a resposta ao POST
se perder, o acompanhamento conserva a identidade e continua consultando o
host; não conclui que a operação falhou nem envia outra instalação.

O componente `update-session.js` carrega antes das consultas da página e também
na tela de login. Enquanto houver atualização acompanhada:

- mantém uma barreira própria, sem botão de fechar, inclusive durante falhas
  de conexão; Escape e a perda da sessão antiga não a removem;
- suspende requisições normais, cancela leituras pendentes e fecha SSEs do
  painel; os controles de atualização permanecem acessíveis;
- suprime os avisos transitórios do painel, evitando `Failed to fetch` repetidos;
- durante uma reconexão, conserva o último percentual e a etapa recebidos para
  a mesma solicitação, sem zerar a barra. As confirmações de prontidão são
  descartadas e o cancelamento fica oculto até uma nova resposta válida;
- recupera ID/revisão ao recarregar quando a aplicação puder servir HTML;
- permite cancelar somente nos pontos seguros já aceitos pelo host, mediante
  confirmação, mantendo a manutenção ativa;
- verifica automaticamente a prontidão; não oferece uma verificação manual
  duplicada. O único botão durante o processo é o cancelamento, apenas nas
  etapas em que ele é seguro. As regras visuais da console não podem tornar
  visível um cancelamento marcado como oculto.

Uma recarga completa durante a parada total do único servidor web pode mostrar
a página de conexão recusada do navegador: a aplicação não consegue servir
HTML nesse intervalo. Assim que a página voltar a carregar, o ID salvo retoma
o acompanhamento. Por isso a barreira não força recargas durante a instalação.

## Condição para abrir o login

`/healthz` continua sendo apenas liveness. Mudança de SHA, HTTP 200 ou um 401
isolado não comprovam conclusão. O probe mínimo `/api/update-readiness` permite
acompanhar uma solicitação conhecida sem a sessão revogada no reinício e exige:

1. Mesmo ID do resultado do host e mesma revisão aprovada, sem arquivo pendente.
2. Resultado SUCCEEDED e revisão da API igual ao SHA completo esperado.
3. PostgreSQL acessível, schema igual ao exigido pelo código instalado e a mesma
   manutenção ainda ativa.
4. Os seis executores (incluindo Raikō::Kei) em READY, com revisão exata e heartbeat de até 30 segundos.
   Seus reconhecimentos HELD também devem corresponder ao protocolo, à geração
   de manutenção e à revisão instalada; arquivos READY sozinhos não bastam.
5. Resultado do host ainda igual após os probes.

O navegador exige duas confirmações seguidas e verifica que a API de autenticação
responde 200 ou 401. Só então encerra a sessão antiga e navega ao login. A barra
não mostra 100% nem libera o painel antes disso. O endpoint não altera banco,
manutenção ou filas e não expõe mensagens administrativas, usuários ou caminhos.
FAILED/REJECTED/ROLLED_BACK nunca viram sucesso; somente após comprovar prontidão
da plataforma encaminham automaticamente ao login para revisar a manutenção,
sem exigir um segundo botão. A revisão validada nesses casos é a que o host
registrou como instalada, não a nova revisão que não foi concluída. A mensagem
continua indicando a interrupção/falha, sem apresentar conclusão bem-sucedida.
Se não houver comprovação (inclusive após rollback para código sem esse probe),
a barreira não inventa sucesso; a recuperação precisa de verificação no host.

## Imagem e launcher

Bootstrap e instalador usam a mesma tag pelo SHA completo. A imagem construída
antes da parada é reutilizada no bootstrap, sem uma segunda compilação causada
por divergência de tags curtas/completas. O launcher valida a revisão da API,
container em execução e heartbeat recente da revisão esperada antes de terminar.

## Validação

Testes locais cobrem READY precoce, estado VERIFYING apesar de `/healthz` válido,
sessão expirada, perda de conexão, revisão/ID incorretos, heartbeat antigo/ausente,
schema incorreto, manutenção diferente, recarga, rollback e duas confirmações
antes do login. Os testes do host executam as funções reais com comandos locais
simulados, sem Podman, cloud ou atualizações da VM.
