# LED de status

Inclua `status-led.css` e `status-led.js` antes dos consumidores. Crie ou atualize um indicador com `RaijinStatusLed.create(opções)` e `RaijinStatusLed.update(elemento, opções)`.

```js
const colors = {ready: '#22c55e', waiting: '#f59e0b', blocked: '#ef4444'};
const labels = {ready: 'Pronto', waiting: 'Aguardando', blocked: 'Bloqueado'};
const led = RaijinStatusLed.create({state: 'waiting', colors, labels});
container.append(led);
RaijinStatusLed.update(led, {state: 'ready', colors, labels});
```

Os estados incorporados são `success`, `error`, `warning`, `muted` e `off`. `colors` pode sobrescrever suas cores ou acrescentar um estado; forneça os mapas novamente ao atualizar. `label` substitui o rótulo do estado e é exposto a leitores de tela. O mesmo texto aparece ao passar o mouse; `tooltip` permite outro texto para o popup. Valores são atribuídos como texto, não HTML. O LED decorativo aceita `decorative: true` quando o texto adjacente já comunica o estado.
