/* Assisted, explicitly authorized maintenance for a regional profile rollout. */
(() => {
  'use strict';
  const names = {'raikou-shin':'Raikō::Shin','raikou-sei':'Raikō::Sei','raikou-ko':'Raikō::Kō',
    'raikou-kai':'Raikō::Kai','raikou-kei':'Raikō::Kei','raiju':'Raiju'};
  const descriptions = {'raikou-shin':'Planeja e coordena os trabalhos de migração.',
    'raikou-sei':'Submete restores e acompanha sua disponibilidade na AWS.',
    'raikou-ko':'Executa discovery e atualiza o inventário das origens.',
    'raikou-kai':'Executa auditorias de integridade.',
    'raikou-kei':'Consolida estatísticas e projeções da console.',
    'raiju':'Transfere objetos da AWS para o OCI Object Storage.'};
  let running = false;
  const storageKey='raijin-regional-maintenance-wait';
  const remember=value=>{try{if(value)sessionStorage.setItem(storageKey,value);else sessionStorage.removeItem(storageKey)}catch(_error){}};
  const remembered=()=>{try{return sessionStorage.getItem(storageKey)}catch(_error){return null}};
  const read = signal => window.api('/api/maintenance', {signal, readTimeoutMs:10000});

  async function run(action, {canContinue=()=>true,resumeId=null}={}) {
    if (running) throw Error('Já existe uma preparação de manutenção em andamento nesta tela.');
    running = true;
    let overlay = null, controller = new AbortController(), cancelled = false, applying = false;
    const inertBefore = new Map();
    const stop = () => {if (!applying) {cancelled = true;controller.abort()}};
    const check = () => {if (cancelled) throw new DOMException('Acompanhamento cancelado', 'AbortError')};
    const close = () => {
      window.removeEventListener('beforeunload', warn);
      for (const [node, value] of inertBefore) if (node.isConnected) node.inert = value;
      overlay?.remove();
    };
    const warn = event => {event.preventDefault();event.returnValue=''};
    const show = () => {
      overlay = document.createElement('section');overlay.id='regional-maintenance-session';
      overlay.setAttribute('role','dialog');overlay.setAttribute('aria-modal','true');
      overlay.setAttribute('aria-labelledby','regional-maintenance-title');overlay.tabIndex=-1;
      overlay.innerHTML='<div class="regional-maintenance-card"><div><h2 id="regional-maintenance-title">Preparando manutenção</h2><p data-message role="status" aria-live="polite">Aguardando confirmação dos executores.</p><p>A manutenção permanecerá ativa após a alteração. A liberação será manual, depois de validar rota e permissões.</p><p data-blockers></p><button type="button" class="secondary" data-cancel>Cancelar acompanhamento</button></div><aside><h3>Repouso dos executores</h3><ul data-workers></ul><small>Retido indica checkpoint seguro. Outras operações também podem impedir o avanço.</small></aside></div>';
      for (const node of document.body.children) if (node instanceof HTMLElement) {inertBefore.set(node,node.inert);node.inert=true}
      document.body.append(overlay);overlay.querySelector('[data-cancel]').onclick=stop;
      window.addEventListener('beforeunload',warn);overlay.focus();
    };
    const draw = (snapshot, message) => {
      overlay.querySelector('[data-message]').textContent=message;
      const list=overlay.querySelector('[data-workers]');list.replaceChildren();
      for(const [name,label] of Object.entries(names)) {
        const worker=(snapshot?.workers||[]).find(item=>item.component===name);
        const held=worker?.state==='HELD' && worker?.generation===snapshot?.generation && worker?.protocol===snapshot?.protocol;
        const li=document.createElement('li'), title=document.createElement('span'), state=document.createElement('span');
        const info=document.createElement('span');info.textContent='ⓘ';info.className='regional-worker-info';
        info.title=descriptions[name];info.tabIndex=0;info.setAttribute('aria-label',`${label}: ${descriptions[name]}`);
        title.append(info,document.createTextNode(` ${label}`));state.textContent=held?'Retido':'Aguardando';state.className=held?'held':'waiting';
        li.append(title,state);list.append(li);
      }
      overlay.querySelector('[data-blockers]').textContent=(snapshot?.blockers||[]).join(' · ');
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
        catch(error){check();if(!resumeId)throw error;draw(null,'Não foi possível atualizar o estado; tentando reconectar.');await delay()}
      }
      check();
      if(!canContinue())return false;
      if(resumeId&&!snapshot.active){window.say('A manutenção não está ativa. Revise a alteração regional antes de tentar novamente.',true);return false}
      if(resumeId&&resumeId!=='pending'&&snapshot.execution_id!==resumeId)throw Error('A manutenção mudou durante a recarga. Revise a alteração antes de continuar.');
      if (!snapshot.active) {
        if (!await window.ask('Entrar em manutenção global para aplicar o perfil regional? Novas operações serão bloqueadas, os executores alcançarão checkpoints seguros e a liberação será manual.',{confirmLabel:'Entrar em manutenção',danger:true})) return false;
        check();if(!canContinue())return false;show();remember('pending');
        // Do not abort this POST: a lost response is not proof that entering failed.
        snapshot = await window.api('/api/admin/maintenance/enter',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({reason:'Rollout de perfil regional AWS'})});
      } else if(!overlay) show();
      check();
      if (!snapshot.active || !snapshot.execution_id) throw Error('Não foi possível confirmar a execução de manutenção.');
      const executionId=snapshot.execution_id;
      remember(executionId);
      while (true) {
        check();
        if (!snapshot.active || snapshot.execution_id!==executionId) throw Error('A manutenção mudou ou foi encerrada. Revise a alteração e tente novamente.');
        if (!['DRAINING','QUIESCENT'].includes(snapshot.state)) throw Error('A manutenção está em outro processo; a alteração regional não foi aplicada.');
        draw(snapshot, snapshot.quiescent && snapshot.state==='QUIESCENT'?'Repouso confirmado. Aplicando o perfil regional…':'Aguardando checkpoints seguros e demais operações.');
        if (snapshot.quiescent && snapshot.state==='QUIESCENT') break;
        await delay();check();
        while(true){
          try {snapshot=await read(controller.signal);break}
          catch(error) {check();draw(null,'Não foi possível atualizar o estado; tentando reconectar.');await delay()}
        }
      }
      check();applying=true;overlay.querySelector('[data-cancel]').disabled=true;
      const applicationTimer=setTimeout(()=>{
        if(overlay)overlay.querySelector('[data-message]').textContent='A aplicação ainda está em andamento. Aguarde a confirmação; não repita a operação.';
      },30000);
      try {await action();return true} finally {clearTimeout(applicationTimer)}
    } catch(error) {
      if(error?.name==='AbortError') {window.say('Acompanhamento cancelado. A manutenção pode continuar ativa e deve ser liberada manualmente.',false);return false}
      throw error;
    } finally {remember(null);close();running=false;void window.raijinMaintenance?.refresh?.()}
  }
  window.RaijinRegionalMaintenance={run};
  document.addEventListener('raijin:auth-ready',()=>{
    const resumeId=remembered();if(!resumeId||running)return;
    void run(async()=>window.say('Manutenção em repouso. A página foi recarregada; verifique se a alteração foi aplicada e, se necessário, revise e confirme novamente.'),{resumeId})
      .catch(error=>window.say(`Acompanhamento de manutenção: ${error.message}`,true));
  });
})();
