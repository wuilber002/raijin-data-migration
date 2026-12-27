/* Assisted, explicitly authorized maintenance for a regional profile rollout. */
(() => {
  'use strict';
  const names = {'raikou-shin':'Raikō::Shin','raikou-sei':'Raikō::Sei','raikou-ko':'Raikō::Kō',
    'raikou-kai':'Raikō::Kai','raikou-kei':'Raikō::Kei','raiju':'Raiju'};
  const tr = (key, values) => window.t('regionalMaintenance.' + key, values);
  const descriptions = {'raikou-shin':'Coordena o planejamento, a reconciliação e a liberação dos trabalhos de migração.',
    'raikou-sei':'Submete restores e acompanha sua disponibilidade na AWS.',
    'raikou-ko':'Executa o discovery e a atualização do inventário das origens.',
    'raikou-kai':'Executa auditorias de integridade solicitadas pelo operador.',
    'raikou-kei':'Consolida estatísticas e projeções usadas pela console.',
    'raiju':'Transfere objetos da AWS para o OCI Object Storage.'};
  let running = false;
  const storageKey='raijin-regional-maintenance-wait';
  const remember=value=>{try{if(value)sessionStorage.setItem(storageKey,value);else sessionStorage.removeItem(storageKey)}catch(_error){}};
  const remembered=()=>{try{return sessionStorage.getItem(storageKey)}catch(_error){return null}};
  const read = signal => window.api('/api/maintenance', {signal, readTimeoutMs:10000});

  async function confirmChange(readMessage, readLabel) {
    let message = readMessage();
    const update = () => {
      const detail = document.getElementById('confirm-modal-message');
      if (detail?.textContent !== message) return;
      message = readMessage();
      detail.textContent = message;
      document.getElementById('confirm-modal-submit').textContent = readLabel();
    };
    document.addEventListener('raijin:language-changed', update);
    try {return await window.ask(message, {confirmLabel:readLabel(), danger:true})}
    finally {document.removeEventListener('raijin:language-changed', update)}
  }

  async function run(action, {canContinue=()=>true,resumeId=null}={}) {
    if (running) throw Error(tr('busy'));
    running = true;
    let overlay = null, controller = new AbortController(), cancelled = false, applying = false;
    const inertBefore = new Map();
    let messageKey = 'initial', blockers = [];
    const localize = () => {
      if (!overlay) return;
      const setText = (node, text) => {if (node.textContent !== text) node.textContent = text};
      for (const node of overlay.querySelectorAll('[data-regional-label]'))
        setText(node, tr(node.dataset.regionalLabel));
      setText(overlay.querySelector('[data-message]'), tr(messageKey));
      setText(overlay.querySelector('[data-blockers]'), blockers.map(reason =>
        window.raijinMaintenance.blockerText(reason)).join(' · '));
      for (const row of overlay.querySelectorAll('[data-worker]')) {
        const name = row.dataset.worker, info = row.querySelector('.regional-worker-info');
        const description = window.t(descriptions[name]);
        if (info.dataset.popupText !== description) {
          info.dataset.popupText = description;
          info.setAttribute('aria-label', names[name] + ': ' + description);
        }
        const state = row.lastElementChild;
        setText(state, window.t(state.classList.contains('held') ? 'Retido' : 'Aguardando'));
      }
    };
    const stop = () => {if (!applying) {cancelled = true;controller.abort()}};
    const check = () => {if (cancelled) throw new DOMException('Acompanhamento cancelado', 'AbortError')};
    const close = () => {
      window.removeEventListener('beforeunload', warn);
      document.removeEventListener('raijin:language-changed', localize);
      overlay?.querySelector('[aria-describedby~="raijin-context-tooltip"]')?.dispatchEvent(new MouseEvent('mouseout', {bubbles:true}));
      for (const [node, value] of inertBefore) if (node.isConnected) node.inert = value;
      overlay?.remove();
    };
    const warn = event => {event.preventDefault();event.returnValue=''};
    const show = () => {
      overlay = document.createElement('section');overlay.id='regional-maintenance-session';
      overlay.setAttribute('role','dialog');overlay.setAttribute('aria-modal','true');
      overlay.setAttribute('aria-labelledby','regional-maintenance-title');overlay.tabIndex=-1;
      overlay.innerHTML=`<div class="regional-maintenance-card"><div>
        <h2 id="regional-maintenance-title" data-regional-label="title"></h2>
        <p data-message role="status" aria-live="polite"></p><p data-regional-label="manual"></p>
        <p data-blockers></p><button type="button" class="secondary" data-cancel data-regional-label="cancel"></button>
        </div><aside><h3 data-regional-label="workers"></h3><ul data-workers></ul>
        <small data-regional-label="note"></small></aside></div>`;
      for (const [name,label] of Object.entries(names)) {
        const row=document.createElement('li');row.dataset.worker=name;
        row.innerHTML='<span><span class="regional-worker-info" tabindex="0" data-live-popup>ⓘ</span></span><span class="waiting"></span>';
        row.firstElementChild.append(' '+label);
        overlay.querySelector('[data-workers]').append(row);
      }
      document.addEventListener('raijin:language-changed', localize);
      localize();
      for (const node of document.body.children) if (node instanceof HTMLElement && node.id!=='raijin-context-tooltip') {inertBefore.set(node,node.inert);node.inert=true}
      document.body.append(overlay);overlay.querySelector('[data-cancel]').onclick=stop;
      window.addEventListener('beforeunload',warn);overlay.focus();
    };
    const draw = (snapshot, message) => {
      messageKey=message;
      blockers=snapshot?.blockers||[];
      for(const row of overlay.querySelectorAll('[data-worker]')) {
        const name=row.dataset.worker;
        const worker=(snapshot?.workers||[]).find(item=>item.component===name);
        const held=worker?.state==='HELD' && worker?.generation===snapshot?.generation && worker?.protocol===snapshot?.protocol;
        row.lastElementChild.className=held?'held':'waiting';
      }
      localize();
    };
    const delay = () => new Promise((resolve,reject) => {
      if(controller.signal.aborted)return reject(new DOMException('Acompanhamento cancelado','AbortError'));
      const timer=setTimeout(()=>{controller.signal.removeEventListener('abort',abort);resolve()},3000);
      const abort=()=>{clearTimeout(timer);reject(new DOMException('Acompanhamento cancelado','AbortError'))};
      controller.signal.addEventListener('abort',abort,{once:true});
    });
    try {
      if(resumeId)show();
      let snapshot;
      while(true){
        try {snapshot=await read(controller.signal);break}
        catch(error){check();if(!resumeId)throw error;draw(null,'reconnect');await delay()}
      }
      check();
      if(!canContinue())return false;
      if(resumeId&&!snapshot.active){window.say(tr('inactive'),true);return false}
      if(resumeId&&resumeId!=='pending'&&snapshot.execution_id!==resumeId)throw Error(tr('changed'));
      if (!snapshot.active) {
        if (!await confirmChange(()=>tr('confirm'),()=>window.t('Entrar em manutenção'))) return false;
        check();if(!canContinue())return false;show();remember('pending');
        // Do not abort this POST: a lost response is not proof that entering failed.
        snapshot = await window.api('/api/admin/maintenance/enter',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({reason:'Rollout de perfil regional AWS'})});
      } else if(!overlay) show();
      check();
      if (!snapshot.active || !snapshot.execution_id) throw Error(tr('unconfirmed'));
      const executionId=snapshot.execution_id;
      remember(executionId);
      while (true) {
        check();
        if (!snapshot.active || snapshot.execution_id!==executionId) throw Error(tr('ended'));
        if (!['DRAINING','QUIESCENT'].includes(snapshot.state)) throw Error(tr('other'));
        draw(snapshot, snapshot.quiescent && snapshot.state==='QUIESCENT'?'applying':'waiting');
        if (snapshot.quiescent && snapshot.state==='QUIESCENT') break;
        await delay();check();
        while(true){
          try {snapshot=await read(controller.signal);break}
          catch(error) {check();draw(null,'reconnect');await delay()}
        }
      }
      check();applying=true;overlay.querySelector('[data-cancel]').disabled=true;
      const applicationTimer=setTimeout(()=>{
        messageKey='slow';localize();
      },30000);
      try {await action();return true} finally {clearTimeout(applicationTimer)}
    } catch(error) {
      if(error?.name==='AbortError') {window.say(tr('cancelled'),false);return false}
      throw error;
    } finally {remember(null);close();running=false;void window.raijinMaintenance?.refresh?.()}
  }
  window.RaijinRegionalMaintenance={run,confirmChange};
  document.addEventListener('raijin:auth-ready',()=>{
    const resumeId=remembered();if(!resumeId||running)return;
    void run(async()=>window.say(tr('reloaded')),{resumeId})
      .catch(error=>window.say(tr('error',{detail:error.message}),true));
  });
})();
