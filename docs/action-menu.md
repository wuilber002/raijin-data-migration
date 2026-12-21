# Menu de ações

O shell carrega `action-menu.js` e `action-menu.css`. Use o componente para
ações de uma linha, não para navegação:

```js
cell.append(RaijinActionMenu.create([
  {name: 'Editar', action: () => edit(row), position: 2},
  {name: 'Detalhes', action: () => showDetails(row), position: 1},
  {name: 'Adicionar à fila', action: () => enqueue(row)},
  {name: 'Excluir', action: () => confirmDelete(row), disabled: !row.can_delete}
], 'Ações de ' + row.name));
```

A posição é baseada em 1 e vale dentro do grupo de prioridade. Sem posição
usa-se o índice de cadastro mais um; empates mantêm a ordem de cadastro.
Ativação e inclusão precedem as ações comuns, seguidas de remoção e
desativação, conforme o primeiro verbo em português ou inglês.

Para reaproveitar um botão com listeners e permissões já configurados,
passe `{name: 'Excluir', control: button}` em vez de `action`. O elemento
original é movido para o menu, não clonado. Permissões e confirmações
continuam sob responsabilidade da tela e do servidor.
