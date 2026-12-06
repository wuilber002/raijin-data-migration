# Tooltips de botões

`app/static/button-tooltips.js` e `.css` controlam uma única camada de ajuda
para ações da console. O título é o nome do botão, em destaque; abaixo fica
a explicação. A paleta padrão é a do Raijin. Drenagem de transferências e
ações explicitamente perigosas usam a variante vermelha.

Para novas ações:

```javascript
RaijinButtonTooltips.set(button, {
  title: 'Nome da ação',
  description: 'Explicação do efeito, limites e cuidados.',
  tone: 'default' // 'danger' para ações perigosas
});
```

Não definir `title` nativo do navegador nem criar outro popup CSS para o mesmo
botão. O componente aceita texto simples, nunca HTML executável. O nome
acessível (`aria-label`, quando necessário) continua sendo responsabilidade
do botão; o componente acrescenta e retira apenas sua própria referência de
`aria-describedby`, preservando referências existentes.

A compatibilidade com botões existentes lê `data-help`, `data-cost-help`,
`data-drain-help`, ajuda de um ícone filho e o antigo atributo `title`. Esse
atributo fica vazio para impedir também tooltips herdados de elementos pais.
Mudanças assíncronas de custo, drenagem, idioma e recriação dos botões são
reconhecidas sem alterar seus handlers ou iniciar operações de negócio.

Hover e foco abrem a mesma camada, Escape fecha e a remoção do botão fecha
avisos órfãos. A camada fica no `body`, fora de cards/tabelas com overflow,
e sua posição respeita os limites da janela. A ajuda de campos e estados
continua no componente existente, que não disputa ícones dentro de botões.
