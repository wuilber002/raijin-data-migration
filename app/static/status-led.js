(() => {
  'use strict';
  const states = new Set(['success', 'error', 'warning', 'muted', 'off']);
  function update(element, {state, label, tooltip, colors = {}, labels = {}, decorative = false}) {
    const own = (obj, key) => Object.prototype.hasOwnProperty.call(obj, key);
    if (typeof state !== 'string' || !/^[a-z][a-z0-9_-]{0,31}$/.test(state) ||
        (!states.has(state) && !own(colors, state))) throw new TypeError('Estado de LED inválido');
    const color = own(colors, state) ? colors[state] : null;
    if (color !== null && (typeof color !== 'string' || !color.trim() ||
        (globalThis.CSS?.supports && !CSS.supports('color', color)))) throw new TypeError('Cor de LED inválida');
    const description = label ?? (own(labels, state) ? labels[state] : undefined);
    const popup = tooltip ?? description;
    if (!decorative && (typeof description !== 'string' || !description.trim()))
      throw new TypeError('LED informativo exige descrição');
    if (!decorative && (typeof popup !== 'string' || !popup.trim()))
      throw new TypeError('LED informativo exige texto de status');
    element.classList.add('raijin-status-led');
    element.dataset.state = state;
    if (color === null) element.style.removeProperty('--raijin-led-color');
    else element.style.setProperty('--raijin-led-color', color);
    if (decorative) {
      element.setAttribute('aria-hidden', 'true');
      element.removeAttribute('role');
      element.removeAttribute('aria-label');
      element.removeAttribute('title');
    } else {
      element.removeAttribute('aria-hidden');
      element.setAttribute('role', 'img');
      element.setAttribute('aria-label', description);
      element.title = popup;
    }
    return element;
  }
  function create(options) { return update(document.createElement('span'), options); }
  window.RaijinStatusLed = Object.freeze({create, update});
})();
