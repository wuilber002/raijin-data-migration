/* Discovery has its own context/focus, retry budget and DOM fingerprint. */
(() => {
  let page = 1;
  const context = () => JSON.stringify([focusedDiscoveryJobId]);
  const columns = ['lastRun','source','method','state','checkpoint','activeTime','attempts','messages','action'];
  // A delayed catalog must not turn a valid queue snapshot into a failed read.
  const fallback = {
    lastRun:'Última execução', source:'Origem', method:'Método', state:'Estado atual',
    checkpoint:'Checkpoint', activeTime:'Tempo ativo', attempts:'Tentativas', messages:'Mensagens',
    action:'Ação', focus:'Pesquisa #{{id}}', showQueue:'Ver fila atual',
    missing:'O job #{{id}} não foi encontrado na fila de discovery.',
    empty:'Nenhum discovery remoto na fila.', stop:'Interromper',
    stopHelp:'Interrompe este job. Checkpoints confirmados são preservados.',
    incomplete:'Resposta da fila de discovery incompleta.'
  };
  const english = {
    lastRun:'Last run', source:'Source', method:'Method', state:'Current state',
    checkpoint:'Checkpoint', activeTime:'Active time', attempts:'Attempts', messages:'Messages',
    action:'Action', focus:'Discovery #{{id}}', showQueue:'View current queue',
    missing:'Discovery job #{{id}} was not found.', empty:'No remote discovery jobs in the queue.',
    stop:'Stop', stopHelp:'Stop this job. Committed checkpoints are preserved.',
    incomplete:'Incomplete discovery queue response.'
  };
  const copy = (key, values) => {
    const id='discoveryQueue.'+key, label=window.t?.(id, values);
    const defaults=window.raijinLocale?.()==='en-US'?english:fallback;
    return label && label!==id ? label : defaults[key].replace('{{id}}',values?.id??'');
  };
  const mode = value => {
    const key = 'discoveryQueue.mode.'+value, label = window.t?.(key);
    return escape(!label || label === key ? (value || '—') : label);
  };
  let displayed = null;
  const root = () => document.querySelector('#discovery-queue');
  let scrolled = null;
  const reader = RaijinPanelReads.create({
    path: () => '/api/discovery-queue?'+(focusedDiscoveryJobId ? `focus_job_id=${encodeURIComponent(focusedDiscoveryJobId)}&page=1` : 'page='+page),
    target: '#discovery-queue', contextKey: context,
    asyncPreparation: true, managedRead: true, globalRead: true, priority: 1,
    visible: () => Boolean(document.querySelector('#view-queue.active')),
    prepare: response => {
      const legacy = Array.isArray(response);
      const {items:rows, page:number, pages} = legacy ? {items:response,page:1,pages:1} : response;
      const valid = Number.isSafeInteger(number) && Number.isSafeInteger(pages) && number >= 1 && number <= pages
        && Array.isArray(rows) && rows.length <= (legacy ? 5 : 6) && rows.every(job => job && typeof job === 'object'
        && !Array.isArray(job) && Number.isSafeInteger(job.id) && job.id > 0
        && Number.isSafeInteger(job.source_id) && job.source_id > 0);
      if (!valid || new Set(rows.map(job=>job.id)).size !== rows.length) throw new TypeError(copy('incomplete'));
      return {rows, number, pages, focus: focusedDiscoveryJobId, context: context()};
    },
    render: data => {
      displayed = data;
      const {rows, focus} = data;
      const found = rows.some(job => Number(job.id) === focus);
      const header = focus ? `<p class="hint"><span data-discovery-copy="focus">${escape(copy('focus',{id:focus}))}</span> · <button type="button" class="secondary" data-clear-discovery-focus data-discovery-copy="showQueue">${escape(copy('showQueue'))}</button></p>` : '';
      const missing = focus && !found ? `<p class="warning" role="status" data-discovery-copy="missing">${escape(copy('missing',{id:focus}))}</p>` : '';
      root().innerHTML = header+missing+(rows.length ? `<div class="discovery-queue-table-wrap"><table class="discovery-queue-table"><thead><tr>${columns.map(key=>`<th scope="col" data-discovery-copy="${key}">${escape(copy(key))}</th>`).join('')}</tr></thead><tbody>${rows.map(job => `<tr id="discovery-job-${job.id}"><td>#${job.id}</td><td><span class="discovery-origin" tabindex="0" data-popup-text="${escape(job.source_name)} (#${job.source_id})">${escape(job.source_name)}</span></td><td><span class="discovery-method">${mode(job.mode)}</span></td><td><b>${escape(job.state)}</b></td><td class="discovery-checkpoint">${discoveryCheckpoint(job)}</td><td data-discovery-elapsed>${duration(job.elapsed_seconds)}</td><td>${job.attempts}</td><td>${discoveryMessages(job)}</td><td>${['READY', 'RUNNING'].includes(job.state) ? `<button type="button" class="warn discovery-cancel" data-cancel-discovery-job="${job.id}" data-discovery-copy="stop" data-tooltip-description="${escape(copy('stopHelp'))}">${escape(copy('stop'))}</button>` : '—'}</td></tr>`).join('')}</tbody></table></div>` : `<span data-discovery-copy="empty">${escape(copy('empty'))}</span>`);
      for (const row of document.querySelectorAll('#discovery-queue tr[id]'))
        [...row.querySelectorAll('details')].forEach((detail,index) => { detail.id = `${row.id}-detail-${index}`; });
    },
    after: data => {
      discoveryQueueRows = data.rows;
      const pager = window.RaijinListPagination?.mount(root(), {id:'discovery', onRequest:async number => {
        const previous = page;
        // Abort a stale refresh, but retain the current rows until the new page commits.
        reader.reset();
        page = number;
        if (!await reader.load() && page === number) {
          page = previous;
          if (!focusedDiscoveryJobId) throw Error(copy('incomplete'));
        }
      }});
      if (data.focus) pager?.reset();
      else {
        page = data.number;
        pager?.update({number:page, pages:data.pages});
      }
      if (!data.focus || scrolled === data.context || !data.rows.some(job => Number(job.id) === data.focus)) return;
      scrolled = data.context;
      requestAnimationFrame(() => {
        if (context() === data.context && document.querySelector('#view-queue.active'))
          document.getElementById(`discovery-job-${data.focus}`)?.scrollIntoView({behavior: 'smooth', block: 'center'});
      });
    },
  });
  document.addEventListener('raijin:language-changed', () => {
    if (!displayed || !root()) return;
    for (const node of root().querySelectorAll('[data-discovery-copy]')) {
      node.textContent = copy(node.dataset.discoveryCopy, {id:displayed.focus});
      if (node.matches('[data-cancel-discovery-job]')) node.dataset.tooltipDescription = copy('stopHelp');
    }
    for (const job of displayed.rows) {
      const row = document.getElementById(`discovery-job-${job.id}`);
      if (!row) continue;
      row.querySelector('.discovery-method').innerHTML = mode(job.mode);
      const checkpoint = row.querySelector('.discovery-checkpoint');
      const focusedIndex = [...checkpoint.children].indexOf(document.activeElement);
      checkpoint.innerHTML = discoveryCheckpoint(job);
      if (focusedIndex >= 0) checkpoint.children[focusedIndex]?.focus({preventScroll:true});
      row.querySelector('[data-discovery-elapsed]').textContent = duration(job.elapsed_seconds);
      const message = row.querySelector('[data-discovery-history-job]');
      if (message) {
        const data = discoveryMessageCopy(job);
        message.textContent = data.summary;
        message.dataset.tooltipTitle = data.title;
        message.dataset.tooltipDescription = data.description;
      }
    }
  });
  window.raijinRefreshDiscoveryQueuePanel = options => reader.load(options);
})();
