/* Express is an identity, not a lifecycle state or a scheduling score. */
(() => {
  const label = id => window.t(id ? 'priorityBadge.configuration' : 'priorityBadge.express', {id});
  function crown(configurationId) {
    const id = Number.isSafeInteger(configurationId) && configurationId > 0 ? configurationId : null;
    const text = escape(label(id));
    return `<span class="p0-crown" role="img" tabindex="0" data-configuration="${id || ''}"
      aria-label="${text}" data-popup-text="${text}"><svg viewBox="0 0 24 24" aria-hidden="true"
      fill="none" stroke="currentColor" stroke-width="1.75" stroke-linejoin="round" stroke-linecap="round">
      <path d="M3 7l5 4 4-7 4 7 5-4-2 10H5zM6 20h12" fill="currentColor" fill-opacity=".14"/>
      <circle cx="12" cy="13" r=".85" fill="currentColor" stroke="none"/></svg></span>`;
  }
  const wave = row => row?.express_p0 === true
    ? crown(row.express_configuration_id ?? row.creation_configuration_id) : '';
  const configuration = item => item?.scheduling_policy === 'EXPRESS_IMPORT'
    || item?.express_import || item?.parameters?.pipeline_priority === 0 ? crown(item.id) : '';
  function prepend(node, markup) {
    if (!node) return;
    node.querySelector(':scope > .p0-crown')?.remove();
    if (markup) node.insertAdjacentHTML('afterbegin', markup);
  }
  document.addEventListener('raijin:language-changed', () => {
    for (const icon of document.querySelectorAll('.p0-crown')) {
      const text = label(Number(icon.dataset.configuration) || null);
      icon.setAttribute('aria-label', text);
      icon.dataset.popupText = text;
    }
  });
  // :checked follows programmatic changes (draft resets included).
  for (const node of document.querySelectorAll('.field > .priority-label')) prepend(node, crown());
  const markWave = (node, row) => prepend(node, wave(row));
  window.RaijinPriorityBadge = {crown, wave, configuration, prepend, markWave};
})();
