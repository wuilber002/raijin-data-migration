/* On-demand global history charts. No background polling. */
(() => {
  'use strict';
  const modalId = '#transfer-history-modal';
  const modal = document.querySelector(modalId);
  const content = document.querySelector('#transfer-history-content');
  const refresh = document.querySelector('#transfer-history-refresh');
  if (!modal || !content || !refresh) return;
  let metric = 'rate';
  const rateDescription = () => ['rateHelp','rateScope','noSample'].map(key =>
    window.t?.('transferHistory.'+key, {defaultValue:''})).filter(Boolean).join(' ');
  const tr = (key, values = {}) => window.t?.(key, {defaultValue:key, ...values})
    ?? key.replace(/{{(\w+)}}/g, (_, name) => values[name]);
  const unit = () => metric === 'files' ? tr('arquivos/min') : 'Mbps';
  const amount = value => metric === 'files'
    ? tr(value === 1 ? '{{n}} arquivo' : '{{n}} arquivos', {n:number(value)})
    : number(value) + ' Mbps';
  let localizeView = null;
  const locale = () => window.raijinLocale?.() || 'pt-BR';
  const number = value => value.toLocaleString(locale(), {maximumFractionDigits: 2});
  const stamp = value => new Date(value).toLocaleString(locale());
  const historyButtonCopy = {
    label: ['transferHistory.footer.label', 'Ver histórico · 6h'],
    rate: ['transferHistory.footer.rate', 'Ver histórico de transferência das últimas 6 horas'],
    files: ['transferHistory.footer.files', 'Ver histórico de arquivos transferidos das últimas 6 horas'],
  };
  const buttonText = ([key, fallback]) => window.t?.(key, {defaultValue:fallback}) ?? fallback;
  function localizeHistoryButton(button, kind) {
    const label = button.closest('.rate-row') ? tr('queueRate.' + kind) : buttonText(historyButtonCopy.label);
    const description = buttonText(historyButtonCopy[kind]);
    if (button.closest('.rate-row')) {
      const path = kind === 'files'
        ? 'M14 2H5a1 1 0 0 0-1 1v18a1 1 0 0 0 1 1h10M14 2v6h6l-6-6M20 8v3M10 16h12m-4-4 4 4-4 4'
        : 'M3 7h18m-5-5 5 5-5 5M21 17H3m5-5-5 5 5 5';
      button.innerHTML = `<svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor"
        stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${path}"/></svg>`;
    } else button.textContent = label;
    button.setAttribute('aria-label', `${label} — ${description}`);
    if (window.RaijinButtonTooltips) window.RaijinButtonTooltips.set(button, {title:label, description});
    else button.dataset.popupText = description;
  }
  const node = (tag, text, className) => {
    const element = document.createElement(tag);
    if (text !== undefined) element.textContent = text;
    if (className) element.className = className;
    return element;
  };
  const svgNode = (tag, attributes, text) => {
    const element = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, String(value));
    if (text !== undefined) element.textContent = text;
    return element;
  };

  function render(data) {
    if (!data || typeof data !== 'object' || !Array.isArray(data.points) || data.points.length > 10000)
      throw new Error('Invalid history response');
    const start = Date.parse(data.window_start), end = Date.parse(data.window_end);
    if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start) throw new Error('Invalid window');
    if (data.gap_seconds != null && (typeof data.gap_seconds !== 'number' || !Number.isFinite(data.gap_seconds * 1000) || data.gap_seconds <= 0))
      throw new Error('Invalid history gap');
    if ((data.truncated != null && typeof data.truncated !== 'boolean') ||
        (data.invalid_samples != null && (!Number.isSafeInteger(data.invalid_samples) || data.invalid_samples < 0)))
      throw new Error('Invalid history metadata');
    const key = metric === 'files' ? 'files' : 'mbps';
    if(metric === 'files' && (!Number.isSafeInteger(data.total_files) || data.total_files < 0 ||
      data.points.some(p=>!Number.isSafeInteger(p?.files)||p.files<0)))
      throw new Error('Invalid file counts');
    const points = data.points.map(p => ({at: typeof p?.at === 'string' ? Date.parse(p.at) : NaN,
      mbps: typeof p?.[key] === 'number' ? p[key] : NaN, partial:p?.partial === true}))
      .filter(p => Number.isFinite(p.at) && Number.isFinite(p.mbps) && p.mbps >= 0 && p.at >= start && p.at <= end)
      .sort((a,b) => a.at - b.at);
    const view = document.createDocumentFragment();
    // Reformat only the labels. Keep the plot, keyboard focus and selected point.
    const bindings = [];
    function bind(element, text, attribute) {
      bindings.push(() => {
        if (attribute) element.setAttribute(attribute, text());
        else element.textContent = text();
      });
      return element;
    }
    function publish() {
      const translate = () => bindings.forEach(update => update());
      translate();
      content.replaceChildren(view);
      localizeView = translate;
    }
    const files = metric === 'files';
    const range = files
      ? (points.length === 1 ? '{{start}} — {{end}} · {{n}} intervalo' : '{{start}} — {{end}} · {{n}} intervalos')
      : (points.length === 1 ? '{{start}} — {{end}} · {{n}} amostra' : '{{start}} — {{end}} · {{n}} amostras');
    const paragraph = (text, tone = 'hint') => bind(node('p', undefined, tone), text);
    view.append(paragraph(() => tr(range, {start:stamp(start), end:stamp(end), n:number(points.length)})));
    const total = data.total_files;
    if (files) view.append(paragraph(() => tr(total === 1
      ? 'Total nas últimas 6 horas: {{n}} arquivo' : 'Total nas últimas 6 horas: {{n}} arquivos', {n:number(total)})));
    if (data.truncated) view.append(paragraph(() => tr('Limite de amostras atingido: apenas as mais recentes estão representadas. O início da janela pode estar incompleto.'), 'warning'));
    if (data.invalid_samples || points.length !== data.points.length)
      view.append(paragraph(() => tr('Há amostras inválidas omitidas nesta janela.'), 'warning'));
    if (!points.length) {
      view.append(paragraph(() => tr(files ? 'Nenhum intervalo válido nesta janela.'
        : 'Nenhuma amostra válida de taxa nesta janela. Isso não comprova ausência de transferências.')));
      publish();
      return;
    }
    const last = points[points.length - 1];
    let low = Infinity, peak = 0, mean = 0;
    points.forEach(({mbps: value}, i) => {
      low = Math.min(low, value);
      peak = Math.max(peak, value);
      mean += (value - mean) / (i + 1);
    });
    view.append(paragraph(() => tr('Última amostra: {{value}} ({{time}})', {value:amount(last.mbps), time:stamp(last.at)})));
    const stats = node('dl', undefined, 'transfer-history-stats');
    bind(stats, () => tr('Pontos exibidos'), 'aria-label');
    const labels = ['Mínimo','Máximo','Média'];
    [low, peak, mean].forEach((value, i) => {
      const item = node('div');
      item.append(bind(node('dt'), () => tr(labels[i])), bind(node('dd'), () => number(value) + ' ' + unit()));
      stats.append(item);
    });
    view.append(stats);
    const wrap = node('div', undefined, 'transfer-history-chart-wrap');
    const svg = svgNode('svg', {viewBox:'0 0 960 340', class:'transfer-history-chart', tabindex:0,
      role:'img',
      'aria-describedby':'transfer-history-instructions transfer-history-reading'});
    bind(svg, () => tr(files ? 'Arquivos transferidos por minuto nas últimas seis horas'
      : 'Taxa de transferência observada em Mbps nas últimas seis horas'), 'aria-label');
    const left = 85, right = 935, top = 25, bottom = 290;
    const ceiling = metric === 'files' ? 4 * Math.max(1, Math.ceil(peak / 4))
      : peak > 0 ? (Number.isFinite(peak * 1.1) ? peak * 1.1 : peak) : 1;
    const x = at => left + (at - start) / (end - start) * (right - left);
    const y = rate => bottom - rate / ceiling * (bottom - top);
    svg.append(bind(svgNode('text', {x:left, y:15}), unit));
    for (let i = 0; i <= 4; i++) {
      const rate = ceiling * i / 4, py = y(rate);
      svg.append(svgNode('line', {x1:left, x2:right, y1:py, y2:py, class:'transfer-history-grid'}));
      svg.append(bind(svgNode('text', {x:left - 10, y:py + 4, 'text-anchor':'end'}), () => number(rate)));
    }
    for (let i = 0; i <= 6; i++) {
      const at = start + (end - start) * i / 6, px = x(at);
      svg.append(svgNode('line', {x1:px, x2:px, y1:top, y2:bottom, class:'transfer-history-grid'}));
      svg.append(bind(svgNode('text', {x:px, y:bottom + 25, 'text-anchor':i === 0 ? 'start' : i === 6 ? 'end' : 'middle'}),
        () => new Date(at).toLocaleTimeString(locale(), {hour:'2-digit', minute:'2-digit'})));
    }
    // Separate traces across gaps; no synthetic zeroes or carry-forward values.
    const gap = (data.gap_seconds ?? 60) * 1000;
    let path = '';
    for (let i = 0; i < points.length; i++) {
      const p = points[i], previous = points[i - 1], next = points[i + 1];
      path += `${!previous || p.at - previous.at > gap ? 'M' : 'L'}${x(p.at).toFixed(2)},${y(p.mbps).toFixed(2)} `;
      if ((!previous || p.at - previous.at > gap) && (!next || next.at - p.at > gap)) {
        svg.append(svgNode('circle', {cx:x(p.at), cy:y(p.mbps), r:3, class:'transfer-history-dot'}));
      }
    }
    svg.append(svgNode('path', {d:path.trim(), class:'transfer-history-line'}));
    const cursor = svgNode('line', {y1:top, y2:bottom, class:'transfer-history-cursor', visibility:'hidden'});
    const dot = svgNode('circle', {r:4, class:'transfer-history-dot', visibility:'hidden'});
    svg.append(cursor, dot);
    wrap.append(svg);
    const reading = node('p', undefined, 'hint');
    reading.id = 'transfer-history-reading';
    reading.setAttribute('aria-live', 'polite');
    const instructions = paragraph(() => tr('Passe o mouse ou toque no gráfico. Pelo teclado, use as setas ← e → para percorrer as amostras.'));
    instructions.id = 'transfer-history-instructions';
    view.append(wrap, reading, instructions);
    let selected = points.length - 1;
    const show = index => {
      selected = Math.max(0, Math.min(points.length - 1, index));
      const p = points[selected], px = x(p.at);
      cursor.setAttribute('x1', px); cursor.setAttribute('x2', px); cursor.setAttribute('visibility','visible');
      dot.setAttribute('cx', px); dot.setAttribute('cy', y(p.mbps)); dot.setAttribute('visibility','visible');
      updateReading();
    };
    function updateReading() {
      const point = points[selected];
      const message = tr(files ? '{{time}} · {{value}} · intervalo de 1 minuto {{position}} de {{total}}'
        : '{{time}} · {{value}} · amostra {{position}} de {{total}}',
        {time:stamp(point.at), value:amount(point.mbps), position:number(selected + 1), total:number(points.length)});
      reading.textContent = point.partial ? message + ' · ' + tr('intervalo parcial') : message;
    }
    bindings.push(updateReading);
    svg.addEventListener('focus', () => show(selected));
    svg.addEventListener('keydown', event => {
      if (!['ArrowLeft','ArrowRight','Home','End'].includes(event.key)) return;
      event.preventDefault();
      show(event.key === 'Home' ? 0 : event.key === 'End' ? points.length - 1 : selected + (event.key === 'ArrowLeft' ? -1 : 1));
    });
    const pick = event => {
      const position = new DOMPoint(event.clientX, event.clientY).matrixTransform(svg.getScreenCTM().inverse());
      const at = start + (position.x - left) / (right - left) * (end - start);
      let lo = 0, hi = points.length - 1;
      while (lo < hi) {const mid = Math.floor((lo + hi) / 2); if (points[mid].at < at) lo = mid + 1; else hi = mid;}
      show(lo > 0 && Math.abs(points[lo - 1].at - at) < Math.abs(points[lo].at - at) ? lo - 1 : lo);
    };
    svg.addEventListener('pointermove', pick);
    svg.addEventListener('pointerdown', pick);
    publish();
  }

  function status(element, key) {
    element.dataset.historyMessage = key;
    element.textContent = tr(key);
    return element;
  }
  let request = 0, controller = null, loaded = false;
  async function load() {
    const current = ++request;
    controller?.abort();
    const active = new AbortController();controller=active;
    refresh.disabled = true;
    content.setAttribute('aria-busy', 'true');
    if(!loaded)content.replaceChildren(status(node('p', undefined, 'hint'), 'Carregando amostras persistidas…'));
    document.getElementById('transfer-history-read-status')?.remove();
    const note=node('p',undefined,'hint');note.id='transfer-history-read-status';note.setAttribute('role','status');content.before(note);
    const slow=setTimeout(()=>{status(note, 'O histórico continua carregando e será exibido quando estiver disponível.');},120000);
    const pending=setTimeout(()=>{status(note, 'O carregamento ainda está pendente. O histórico será exibido quando estiver disponível.');},300000);
    try {
      const visible=()=>!modal.classList.contains('hidden');
      const path=metric==='files'?'/api/transfer-file-history':'/api/transfer-throughput-history';
      const read=()=>RaijinPanelReads.fetchLong(path,{
        signal:active.signal,managedRead:true,visible,visibilityTarget:modal});
      const data=RaijinPanelReads.retryTransient
        ?await RaijinPanelReads.retryTransient(read,active.signal,{visible,visibilityTarget:modal}):await read();
      if (current === request && !active.signal.aborted && !modal.classList.contains('hidden')) {render(data);loaded=true;}
    } catch (_) {
      if (current === request && !active.signal.aborted) {
        if(loaded){note.className='warning';status(note, 'Atualização indisponível; histórico anterior preservado. Clique em Atualizar para tentar novamente.');}
        else content.replaceChildren(status(node('p', undefined, 'warning'), 'Não foi possível carregar o histórico. Clique em Atualizar para tentar novamente.'));
      }
    } finally {
      clearTimeout(slow);clearTimeout(pending);
      if(!note.classList.contains('warning'))note.remove();
      if (current === request) {controller=null;refresh.disabled = false; content.setAttribute('aria-busy', 'false');}
    }
  }
  new MutationObserver(()=>{
    if(modal.classList.contains('hidden')&&controller){++request;controller.abort();controller=null;refresh.disabled=false;content.setAttribute('aria-busy','false');}
  }).observe(modal,{attributes:true,attributeFilter:['class']});
  function localizeHeader() {
    const title=document.querySelector('#transfer-history-title');
    if(title)title.textContent=tr(metric==='files'?'Arquivos transferidos · últimas 6 horas':'Histórico de transferência · últimas 6 horas');
    const description=modal.querySelector('.modal-panel > p');
    if(description)description.textContent=metric==='files'
      ?tr('Contagem global por minuto, pelo horário de transferência registrado no inventário. Inclui arquivos vazios e revisões anteriores ainda registradas. O primeiro e o último minuto podem ser parciais. O card mostra a média recente.')
      :rateDescription();
  }
  function enhanceCard(kind, selector, index) {
    // The managed renderer identifies this card explicitly; retain support
    // for the legacy activity renderer, which has a fixed card order.
    const card = document.querySelector(selector)
      || document.querySelectorAll('#activity > .metric')[index];
    if (!card || card.querySelector('.transfer-history-trigger')) return;
    card.classList.add('transfer-history-card');
    card.dataset.history = kind;
    const button = node('button', undefined, 'transfer-history-trigger');
    button.type = 'button';
    button.setAttribute('aria-haspopup', 'dialog');
    button.setAttribute('aria-controls', 'transfer-history-modal');
    button.addEventListener('click', () => {
      if(metric!==kind){loaded=false;localizeView=null;content.replaceChildren();}
      metric=kind;
      localizeHeader();
      openModal(modalId); load();
    });
    if (card.matches('.rate-row')) card.prepend(button);
    else card.append(button);
    localizeHistoryButton(button, kind);
  }
  function enhance(){
    enhanceCard('rate','#activity [data-activity-metric="transfer-live"]',2);
    enhanceCard('files','#activity [data-activity-metric="transfer-files"]',4);
    window.raijinRateHour?.();
  }
  const baseRender = window.renderActivity;
  window.renderActivity = function(...args) {const result = baseRender.apply(this, args); enhance(); return result;};
  window.raijinEnhanceTransferHistory = enhance;
  const localizeHistoryButtons = () => {
    localizeHeader();
    localizeView?.();
    modal.querySelectorAll('[data-history-message]').forEach(el => { el.textContent = tr(el.dataset.historyMessage); });
    document.querySelectorAll('#activity .transfer-history-trigger').forEach(button => {
      localizeHistoryButton(button, button.closest('[data-history]').dataset.history);
    });
  };
  document.addEventListener('raijin:language-changed', localizeHistoryButtons);
  window.raijinI18nReady?.then(localizeHistoryButtons);
  refresh.addEventListener('click', load);
  modal.addEventListener('keydown', event => {
    if (event.key !== 'Tab') return;
    const controls = [...modal.querySelectorAll('button:not(:disabled), [tabindex="0"]')];
    const first = controls[0], last = controls[controls.length - 1];
    if (event.shiftKey && document.activeElement === first) {event.preventDefault(); last.focus();}
    else if (!event.shiftKey && document.activeElement === last) {event.preventDefault(); first.focus();}
  });
  enhance();
})();
