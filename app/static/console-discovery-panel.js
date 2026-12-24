/* Discovery has its own context/focus, retry budget and DOM fingerprint. */
(() => {
  const context = () => JSON.stringify([focusedDiscoveryJobId]);
  const columns = ['lastRun','source','method','state','checkpoint','activeTime','attempts','messages','action'];
  const copy = (key, values) => window.t('discoveryQueue.'+key, values);
  const mode = value => {
    const key = 'discoveryQueue.mode.'+value, label = window.t(key);
    return escape(label === key ? (value || '—') : label);
  };
  let displayed = null;
  const root = () => document.querySelector('#discovery-queue');
  let scrolled = null;
  const reader = RaijinPanelReads.create({
    path: () => '/api/discovery-queue'+(focusedDiscoveryJobId ? `?focus_job_id=${encodeURIComponent(focusedDiscoveryJobId)}` : ''),
    target: '#discovery-queue', contextKey: context,
    asyncPreparation: true, managedRead: true, globalRead: true, priority: 1,
    visible: () => Boolean(document.querySelector('#view-queue.active')),
    prepare: rows => {
      const valid = Array.isArray(rows) && rows.length <= 5 && rows.every(job => job && typeof job === 'object'
        && !Array.isArray(job) && Number.isSafeInteger(job.id) && job.id > 0
        && Number.isSafeInteger(job.source_id) && job.source_id > 0);
      if (!valid) throw new TypeError(copy('incomplete'));
      return {rows: rows.slice(0, 5), focus: focusedDiscoveryJobId, context: context()};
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
