/* Shared pagination chrome; the caller owns the rows, sort order and data source. */
(() => {
  'use strict';
  const DEFAULT_PAGE_SIZE = 10;
  const instances = new WeakMap();
  const actions = [
    ['first', 'M10 4 6 8l4 4M4 4v8', 'Primeira página', 'First page'],
    ['previous', 'M10 4 6 8l4 4', 'Página anterior', 'Previous page'],
    ['next', 'm6 4 4 4-4 4', 'Próxima página', 'Next page'],
    ['last', 'm6 4 4 4-4 4m6-8v8', 'Última página', 'Last page'],
  ];
  function actionIcon(path) {
    const namespace = 'http://www.w3.org/2000/svg';
    const icon = document.createElementNS(namespace, 'svg');
    for (const [name, value] of Object.entries({
      viewBox: '0 0 16 16', fill: 'none', stroke: 'currentColor', 'stroke-width': '1.6',
      'stroke-linecap': 'round', 'stroke-linejoin': 'round', 'aria-hidden': 'true', focusable: 'false',
    })) icon.setAttribute(name, value);
    const contour = document.createElementNS(namespace, 'path');
    contour.setAttribute('d', path);
    icon.append(contour);
    return icon;
  }
  const copy = (key, pt, en) => {
    const id = 'pagination.'+key, value = window.t?.(id);
    return value && value !== id ? value : window.raijinLocale?.() === 'en-US' ? en : pt;
  };
  const pageCount = (count, size = DEFAULT_PAGE_SIZE) => Math.max(1, Math.ceil(count / size));
  const slice = (rows, number, size = DEFAULT_PAGE_SIZE) => rows.slice((number-1)*size, number*size);

  function mount(viewport, {id, onRequest, className = ''} = {}) {
    if (instances.has(viewport)) return instances.get(viewport);
    viewport.classList.add('raijin-list-viewport');
    const nav = document.createElement('nav');
    nav.className = 'raijin-list-pagination '+className;
    const label = document.createElement('span');
    label.className = 'raijin-page-number';
    label.tabIndex = -1; label.setAttribute('aria-live', 'polite');
    if (id) label.id = id+'-page';
    const notice = document.createElement('div');
    notice.className = 'raijin-page-notice';
    const status = document.createElement('span');
    status.setAttribute('role', 'status');
    const retry = document.createElement('button');
    retry.type = 'button'; retry.className = 'secondary'; retry.hidden = true;
    notice.append(status, retry);
    const buttons = new Map();
    let state = null, pending = false, failed = null, epoch = 0;
    const target = action => ({first:1, previous:state.number-1, next:state.number+1, last:state.pages})[action];
    for (const [action, path] of actions) {
      if (action === 'next') nav.append(label);
      const button = document.createElement('button');
      button.type = 'button'; button.className = 'secondary'; button.append(actionIcon(path));
      button.dataset.pageAction = action;
      if (id) button.id = id+'-'+(action === 'previous' ? 'prev' : action);
      button.addEventListener('click', () => { if (!button.disabled && !button.hidden) void go(target(action)); });
      buttons.set(action, button); nav.append(button);
    }
    nav.append(notice); viewport.after(nav);
    retry.addEventListener('click', () => { if (failed) void go(failed.number); });
    function render() {
      nav.hidden = !state;
      if (pending) viewport.setAttribute('aria-busy', 'true');
      else viewport.removeAttribute('aria-busy');
      if (!state) return;
      const focused = document.activeElement;
      const number = value => new Intl.NumberFormat(window.raijinLocale?.() || 'pt-BR').format(value);
      const pageWord = copy('page', 'Página', 'Page');
      const known = state.pages != null;
      nav.setAttribute('aria-label', copy('navigation','Paginação','Pagination'));
      label.textContent = known ? number(state.number)+'/'+number(state.pages) : pageWord+' '+number(state.number);
      label.setAttribute('aria-label', known ? pageWord+' '+number(state.number)+' / '+number(state.pages) : label.textContent);
      for (const [action, , pt, en] of actions) {
        const button = buttons.get(action), name = copy(action,pt,en);
        button.hidden = !known && (action === 'first' || action === 'last');
        button.disabled = pending || state.disabled === true || (action === 'first' || action === 'previous'
          ? state.number <= 1 : known ? state.number >= state.pages : state.hasNext !== true);
        button.setAttribute('aria-label', name);
        window.RaijinButtonTooltips?.set(button,{title:name,description:copy('go','Navegar na lista','Navigate the list')});
      }
      status.textContent = pending ? copy('loading','Carregando página…','Loading page…')
        : failed ? copy('error','Não foi possível carregar a página.','Could not load the page.') : '';
      notice.hidden = !pending && !failed;
      retry.hidden = !failed || pending;
      retry.textContent = copy('retry','Tentar novamente','Retry');
      if (nav.contains(focused) && (focused.disabled || focused.hidden)) label.focus({preventScroll:true});
    }
    async function go(number) {
      if (!state || pending || number === state.number || typeof onRequest !== 'function') return;
      const generation = epoch, previous = state;
      const focus = nav.contains(document.activeElement) ? document.activeElement : null;
      failed = null; pending = true; render();
      try {
        const result = await onRequest(number);
        if (generation !== epoch) return;
        // Synchronous and async adapters may commit with update() once their
        // rows are visible, or return the committed page metadata here.
        if (result && typeof result === 'object') update(result);
        if (state === previous && result !== false) throw Error('Page was not committed');
        if (state !== previous) viewport.scrollTop = 0;
      } catch (error) {
        if (generation === epoch && state === previous && error?.name !== 'AbortError')
          failed = {number};
      } finally {
        if (generation === epoch) {
          pending = false; render();
          if (focus && document.activeElement === label && !focus.disabled && !focus.hidden)
            focus.focus({preventScroll:true});
        }
      }
    }
    function update(next) {
      const pages = next.pages == null ? null : Math.max(1, next.pages);
      state = {...next, pages, number: Math.min(Math.max(1,next.number), pages ?? Infinity)};
      failed = null; render();
    }
    const api = {update, reset() {epoch++; state=null; failed=null; pending=false; render();},
      destroy() {api.reset(); document.removeEventListener('raijin:language-changed',render);
        nav.remove(); viewport.classList.remove('raijin-list-viewport'); instances.delete(viewport);}};
    instances.set(viewport,api);
    document.addEventListener('raijin:language-changed',render);
    render();
    return api;
  }
  function mountHeight(viewport, {renderRow, renderEmpty, getKey = row => row}){
    const table = viewport.querySelector('table'), body = table.tBodies[0];
    viewport.classList.add('raijin-height-pages');
    let records = [], rows = [], starts = [0], page = 1, frame = 0, dimensions = '';
    const pager = mount(viewport, {onRequest: number => paint(number)});
    const box = () => [viewport.clientWidth, viewport.clientHeight].join(':');
    function paint(number){
      page = number;
      const start = starts[number-1], end = starts[number] ?? rows.length;
      body.replaceChildren(...rows.slice(start, end));
      if (!rows.length) renderEmpty?.(body);
      // A single row taller than the whole viewport stays readable.
      viewport.classList.toggle('raijin-height-oversize', rows.length > 0 &&
        end - start === 1 && table.getBoundingClientRect().height > viewport.clientHeight + .5);
      dimensions = box();
      viewport.scrollTop = 0;
      pager.update({number, pages: starts.length});
    }
    function layout(anchor){
      if (!viewport.clientWidth || !viewport.clientHeight) return;
      // Measure each page using the normal width, not a scrollbar from an
      // oversized row on the previous page.
      viewport.classList.remove('raijin-height-oversize');
      viewport.scrollTop = 0;
      body.replaceChildren(...rows);
      const top = viewport.getBoundingClientRect().top + viewport.clientTop;
      const bounds = rows.map(row => row.getBoundingClientRect());
      const footer = bounds.length ? Math.max(0, table.getBoundingClientRect().bottom - bounds.at(-1).bottom) : 0;
      const available = Math.max(0, viewport.clientHeight - (bounds.length ? bounds[0].top - top : 0) - footer);
      starts = [0];
      let first = 0;
      for (let index = 1; index < bounds.length; index++){
        if (bounds[index].bottom - bounds[first].top > available + .1){
          starts.push(index);
          first = index;
        }
      }
      const anchorIndex = anchor == null ? -1 : records.findIndex(row => getKey(row) === anchor);
      paint(anchorIndex < 0 ? Math.min(page, starts.length) : starts.filter(start => start <= anchorIndex).length);
    }
    const anchor = () => {
      const row = records[starts[page-1]];
      return row === undefined ? null : getKey(row);
    };
    function schedule(){
      if (frame) return;
      frame = requestAnimationFrame(() => {frame = 0; layout(anchor());});
    }
    const observer = new ResizeObserver(() => {if (box() !== dimensions) schedule();});
    observer.observe(viewport);
    document.fonts?.addEventListener('loadingdone', schedule);
    return {
      set(next, {reset = false} = {}){
        const key = reset ? null : anchor();
        if (reset) page = 1;
        records = next;
        rows = records.map(renderRow);
        layout(key);
      },
      destroy(){
        cancelAnimationFrame(frame);
        observer.disconnect();
        document.fonts?.removeEventListener('loadingdone', schedule);
        viewport.classList.remove('raijin-height-pages', 'raijin-height-oversize');
        pager.destroy();
      },
    };
  }
  window.RaijinListPagination = Object.freeze({DEFAULT_PAGE_SIZE, pageCount, slice, mount, mountHeight, get:viewport=>instances.get(viewport)});
})();
