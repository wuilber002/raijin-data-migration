# Configurações de ondas por source

Em **Migrações**, selecione a source e clique em **Configurar onda**.
O botão fica à direita do resumo da source, abaixo de **Resultado final**.
Acima ficam os ícones de objetos, custo (quando habilitado), parar/retomar
transferências e auditoria profunda, nessa ordem. Passe o mouse ou use o foco
do teclado para identificar a ação; a drenagem mantém seus avisos e confirmações.
O modal lista configurações cadastradas, seus parâmetros e as waves criadas.
Use **Nova configuração** para acessar os métodos de criação existentes.
A antiga seção **Criar ondas** não é mais exibida na tela de Migrações;
o formulário existe somente dentro desse modal.

**Cancelar**, Escape, clique fora do modal ou troca de source descartam o
rascunho local: restauram os valores iniciais, limpam os arquivos selecionados,
buffers de importação, prévias e avisos. Respostas de prévias e leituras de
arquivo atrasadas não repopulam a próxima abertura. As configurações já salvas
não são removidas nem alteradas por esse cancelamento. Uma solicitação de
gravação já enviada ao servidor não pode ser desfeita fechando a janela; o
cancelamento fica bloqueado até a confirmação, exceto a troca de contexto da
console, que não interrompe a operação no servidor.

## Pipelines contínuos

É possível cadastrar vários pipelines (normais e por import de arquivo) para
o mesmo discovery. Eles executam sequencialmente por source. Por exemplo:

1. Import de 16.008 arquivos.
2. Import de 1.288 outros arquivos.
3. Pipeline normal para os arquivos elegíveis restantes.

A primeira configuração elegível inicia pelo processo normal do controlador;
as seguintes aguardam a conclusão das transferências da anterior. Cadastro não
é um modo de rascunho: pode resultar em restore AWS conforme a programação e
as políticas já configuradas. Falhas ou pausas não autorizam ultrapassagem.

Os arquivos de uma lista importada ficam reservados mesmo quando o pipeline
está em fila. Outro import não pode reservar os mesmos objetos; um pipeline
normal deixa essas reservas para seu proprietário. Não é necessário executar
novo discovery apenas para cadastrar o próximo pipeline.

## Edição

O botão **Editar** preenche o formulário com os parâmetros atuais. Somente
pipelines contínuos que ainda têm waves por criar permitem alterações de:

- tamanho máximo por wave e unidade;
- retenção do restore e tier;
- estratégia de transferência.

Prefixo, classe S3, source e lista importada não podem ser trocados por edição.
Alterações valem somente para waves futuras; os parâmetros originais e as
alterações ficam registrados. A criação da última wave encerra a edição, mesmo
que ainda falte transferir seus arquivos.

Ao salvar, o formulário mostra **Salvando…**, um indicador de atividade e
bloqueia alterações/envios duplicados até a resposta. Após dez segundos,
explica que ainda aguarda confirmação, sem inventar porcentagem ou prazo.
Depois da confirmação, informa **Atualizando lista…** até reler o histórico.
Falha nessa releitura não é apresentada como falha de gravação. Em erro de
rede/timeout, a mensagem orienta conferir a lista antes de reenviar, pois a
gravação pode ter ocorrido. Valores digitados são preservados em caso de erro.
Esse feedback não muda as validações, locks ou duração do processamento no
servidor, nem solicita novos restores.

Os indicadores do botão e do aviso giram durante a espera. Se o navegador
solicitar movimento reduzido, ambos usam pulsação suave, sem rotação, em vez
de ficarem estáticos. A animação termina com a confirmação ou falha da operação.

A console vincula todos os arquivos JavaScript e CSS à revisão instalada,
incluindo o módulo deste modal. Uma nova abertura após atualização busca essa
revisão mesmo que o navegador tenha guardado a URL antiga. Os arquivos também
exigem revalidação de cache. Isso evita HTML novo usando código antigo que
preservava rascunhos ou desativava a animação em movimento reduzido; não é
necessário limpar manualmente o cache para carregar a correção.

**Ver waves e seus parâmetros** mostra os valores recebidos por cada wave.
Os demais métodos de criação permitem somente consultar os parâmetros.

## Remoção

**Remover da fila** existe apenas enquanto a configuração nunca iniciou e
não criou nenhuma wave. Isso inclui a primeira configuração ainda aguardando
admissão do controlador. A remoção libera as reservas da lista importada e
registra um evento; não apaga arquivos ou solicita restore.

Após o início, a configuração não pode ser removida, mesmo que suas waves
estejam pausadas. Essa regra é validada no servidor com o mesmo lock usado
pela materialização. Edições e exclusões com revisão antiga são rejeitadas.

## Histórico legado e atualização

A atualização usa migração aditiva v21, pelo processo habitual de manutenção
e backup. Pipelines existentes são preservados. Onde o Raijin antigo não
registrou o formulário ou agrupamento original, a interface sinaliza essa
limitação em vez de reconstruir uma origem sem evidência.

Não há cancelamento/reenvio automático de jobs AWS nem alteração das pausas e
drenagens existentes. A fila e os marcadores de início/término são persistidos
e sobrevivem à reinicialização. A recuperação autorizada de um pipeline
preserva sua posição original na fila da source.
