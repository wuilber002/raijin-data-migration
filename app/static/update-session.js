/* Loaded BEFORE the dashboard/login: independent of API auth and panel polling. */
(() => {
  'use strict';
  // The emergency admin page/login never clears the original update record
  // and never unlocks the operational console. Server RBAC remains mandatory.
  const diagnosticQuery = new URLSearchParams(location.search);
  if (location.pathname === '/diagnostics' || (location.pathname === '/login'
      && [...diagnosticQuery.keys()].length === 1 && diagnosticQuery.getAll('diagnostics').length === 1
      && diagnosticQuery.get('diagnostics') === '1')) return;
  const key='raijin-update-session',legacyKey='raijin-update-request-id';
  const nativeFetch=window.fetch.bind(window),streams=new Set(),requests=new Set();
  let record=null,timer=null,probing=false,epoch=0,proofs=0,proofIdentity=null,overlay=null,last=null;
  let checkpointSnapshot=null,checkpointPending=false,checkpointLastAttempt=0,checkpointReconnecting=false;
  let backupSnapshot=null,backupPending=false,backupLastAttempt=0,backupUnavailable=false;
  const read=()=>{try{return JSON.parse(sessionStorage.getItem(key)||'null')}catch(_){return null}};
  const valid=value=>value&&/^[a-f0-9]{32}$/.test(value.request_id)&&(!value.revision||/^[a-f0-9]{40}$/.test(value.revision));
  const active=()=>Boolean(record&&record.phase!=='LOGIN_READY');
  const persist=()=>sessionStorage.setItem(key,JSON.stringify(record));
  const diagnosticPaths=new Set(['/api/admin/application-logs','/api/admin/application-logs/download',
    '/api/admin/diagnostic-bundle','/api/admin/diagnostic-bundle/par']);
  const allowed=path=>/^\/api\/admin\/updates(?:\/|$)/.test(path)||path==='/api/auth/logout'||diagnosticPaths.has(path);
  const pausedError=()=>new DOMException('Platform update in progress','AbortError');
  window.fetch=async function(input,options={}){
    const url=new URL(typeof input==='string'||input instanceof URL?input:input.url,location.href);
    const ordinary=url.origin===location.origin&&url.pathname.startsWith('/api/')&&!allowed(url.pathname)&&url.pathname!=='/api/update-readiness';
    if(active()&&ordinary)throw pausedError();
    if(!ordinary)return nativeFetch(input,options);
    const controller=new AbortController(),signal=options.signal||(input instanceof Request?input.signal:null);
    const abort=()=>controller.abort();
    if(signal?.aborted)abort();else signal?.addEventListener('abort',abort,{once:true});
    const tracked=['GET','HEAD'].includes(String(options.method||input.method||'GET').toUpperCase());
    if(tracked)requests.add(controller);
    try{return await nativeFetch(input,{...options,signal:controller.signal})}
    finally{requests.delete(controller);signal?.removeEventListener('abort',abort)}
  };
  // Close existing normal SSE streams and prevent their reconnect timers from
  // reopening them. The correlated update stream remains available.
  if(window.EventSource){
    const Original=window.EventSource;
    function Source(url,options){
      if(active()&&!allowed(new URL(url,location.href).pathname))return {readyState:2,close(){},addEventListener(){},removeEventListener(){}};
      const stream=new Original(url,options);
      if(!allowed(new URL(url,location.href).pathname)){
        streams.add(stream);const close=stream.close.bind(stream);
        stream.close=()=>{streams.delete(stream);return close()};
      }
      return stream;
    }
    Source.prototype=Original.prototype;
    for(const property of ['CONNECTING','OPEN','CLOSED'])Source[property]=Original[property];
    window.EventSource=Source;
  }
  const stepLabels=['Validar revisão e manutenção','Reter executores em checkpoint seguro','Criar backup do PostgreSQL','Instalar nova revisão','Validar API, banco e todos os executores'];
  function stepDuration(entry){
    if(!entry||typeof entry.started_at!=='string')return null;
    const start=Date.parse(entry.started_at),end=entry.finished_at==null?Date.now():Date.parse(entry.finished_at);
    if(!Number.isFinite(start)||!Number.isFinite(end)||end<start)return null;
    const seconds=Math.floor((end-start)/1000),hours=Math.floor(seconds/3600),minutes=Math.floor(seconds%3600/60),rest=seconds%60;
    return hours?`${hours}h ${minutes}m ${rest}s`:minutes?`${minutes}m ${rest}s`:`${rest}s`;
  }
  function draw(message,{reconnecting=false}={}){
    if(!active()||!document.body)return;
    checkpointReconnecting=reconnecting;
    if(!overlay){
      overlay=document.createElement('section');overlay.id='raijin-update-session';
      overlay.setAttribute('role','dialog');overlay.setAttribute('aria-modal','true');overlay.setAttribute('aria-labelledby','update-session-title');
      overlay.tabIndex=-1;
      overlay.innerHTML='<div><h2 id="update-session-title">Atualização da plataforma em andamento</h2><p data-update-message role="status" aria-live="polite"></p><progress max="100" value="0" aria-label="Progresso da atualização"></progress><p data-update-progress></p><p>A tela permanecerá bloqueada durante o reinício e a validação de todos os executores. Perdas de conexão são esperadas. Não é necessário atualizar a página.</p><p>Após a conclusão ou interrupção da atualização, você será encaminhado automaticamente ao login, somente quando a plataforma estiver validada para acesso.</p><p>A manutenção continuará ativa após o login, aguardando liberação manual. Pausas e drenagens serão preservadas.</p></div>';
      const style=document.createElement('style');style.textContent='#raijin-update-session{position:fixed;inset:0;z-index:2147483647;display:grid;place-items:center;background:#050b18eF;padding:1rem;color:#e7eefb;font:15px system-ui}#raijin-update-session>div{width:min(580px,100%);max-height:90vh;overflow:auto;padding:1.5rem;border:1px solid #52627e;border-radius:10px;background:#182237;line-height:1.45}#raijin-update-session progress{width:100%;accent-color:#38bdf8}#raijin-update-session button{padding:.6rem;margin:.3rem;border:1px solid #52627e;border-radius:5px;background:#34425c;color:white;cursor:pointer}';
      // The console's global button display rule overrides the browser's
      // default [hidden] styling. Keep cancellation truly hidden when unsafe.
      style.textContent+='#raijin-update-session [hidden]{display:none!important}';
      style.textContent+='#raijin-update-session .checkpoint-worker-name{position:relative}#raijin-update-session .checkpoint-info{padding:0;margin:0;border:0;background:transparent;color:#b7c6e0;font:inherit;cursor:help}#raijin-update-session .checkpoint-info:focus-visible{outline:2px solid #7dd3fc;outline-offset:2px}#raijin-update-session .checkpoint-description{position:absolute;z-index:2;left:0;top:100%;width:min(240px,65vw);padding:.5rem;border:1px solid #52627e;border-radius:5px;background:#101a2c;color:#e7eefb;box-shadow:0 4px 12px #0008;font-size:.8rem}';
      style.textContent+='#raijin-update-session>div{width:min(980px,100%)}#raijin-update-session .checkpoint-layout{display:grid;grid-template-columns:minmax(0,1fr) minmax(220px,280px);gap:1.3rem}#raijin-update-session .checkpoint-panel{border:1px solid #52627e;border-radius:8px;padding:.8rem;align-self:start}#raijin-update-session .checkpoint-panel h3{margin:0 0 .4rem}#raijin-update-session .checkpoint-panel ul{list-style:none;padding:0;margin:0}#raijin-update-session .checkpoint-panel li{display:flex;justify-content:space-between;align-items:center;gap:.5rem;padding:.35rem 0;border-bottom:1px solid #34425c}#raijin-update-session .checkpoint-worker-name{white-space:nowrap}#raijin-update-session .checkpoint-held,#raijin-update-session .checkpoint-waiting{text-align:right;white-space:nowrap}#raijin-update-session .checkpoint-panel small{color:#b7c6e0}#raijin-update-session .checkpoint-held{color:#86efac}#raijin-update-session .checkpoint-waiting{color:#fcd34d}@media(max-width:700px){#raijin-update-session .checkpoint-layout{grid-template-columns:1fr}}';
      document.head.append(style);document.body.append(overlay);
      const diagnostic=document.createElement('a');diagnostic.href='/diagnostics';
      diagnostic.target='_blank';diagnostic.rel='noopener noreferrer';diagnostic.style.color='#8ed5ff';
      diagnostic.textContent='Diagnóstico / enviar logs pela PAR';
      overlay.firstElementChild.append(diagnostic);
      const steps=document.createElement('ol');steps.dataset.updateSteps='';
      for(const label of stepLabels){
        const step=document.createElement('li');step.textContent=label;steps.append(step);
      }
      overlay.querySelector('progress').before(steps);
      const layout=document.createElement('div');layout.className='checkpoint-layout';
      const main=document.createElement('div');main.className='checkpoint-main';
      const panel=document.createElement('aside');panel.className='checkpoint-panel';
      panel.innerHTML='<h3 data-step-title>Repouso dos executores</h3><small data-checkpoint-note>Esperando confirmação dos executores.</small><ul data-checkpoint-list></ul><small data-checkpoint-help>Retido significa em checkpoint seguro, não necessariamente parado. Outras operações também podem impedir o avanço.</small><div data-step-details></div>';
      const container=overlay.firstElementChild;
      while(container.childNodes.length>1)main.append(container.childNodes[1]);
      layout.append(main,panel);container.append(layout);
      const cancel=document.createElement('button');cancel.type='button';cancel.dataset.updateCancel='';
      cancel.textContent='Cancelar atualização e manter manutenção';main.append(cancel);
      cancel.onclick=async()=>{
        if(!cancel.dataset.confirm){cancel.dataset.confirm='1';cancel.textContent='Confirmar cancelamento no próximo ponto seguro';return}
        cancel.disabled=true;
        try{
          const csrf=sessionStorage.getItem('raijin_csrf')||decodeURIComponent(document.cookie.match(/(?:^|; )raijin_csrf=([^;]+)/)?.[1]||'');
          const response=await nativeFetch('/api/admin/updates/cancel',{method:'POST',headers:{'content-type':'application/json','x-raijin-csrf-token':csrf},body:JSON.stringify({request_id:record.request_id})});
          if(!response.ok)throw new Error('not-confirmed');
          cancel.textContent='Cancelamento solicitado; aguardando o host';
        }catch(_){delete cancel.dataset.confirm;cancel.disabled=false;cancel.textContent='Não foi possível confirmar; verificar cancelamento novamente'}
      };
      overlay.focus();
    }
    for(const node of document.body.children)if(node!==overlay&&node instanceof HTMLElement)node.inert=true;
    overlay.querySelector('[data-update-message]').textContent=message||'Aguardando confirmação da atualização e prontidão da plataforma…';
    const verified=last?.ready&&proofs>=2;
    const progress=Math.max(0,Math.min(verified?100:99,Number(last?.progress)||0));
    const phase={VALIDATING:0,DRAINING:1,BACKING_UP:2,DEPLOYING:3,RESTARTING:4,VERIFYING:4,SUCCEEDED:4}[last?.state]??0;
    overlay.querySelectorAll('[data-update-steps] li').forEach((step,index)=>{
      const duration=stepDuration(last?.step_times?.[String(index)]);
      step.textContent=stepLabels[index]+(duration?` (${duration})`:'');
      step.style.color=index<phase||verified?'#86efac':index===phase?'#7dd3fc':'#b7c6e0';
      if(index===phase&&!verified)step.setAttribute('aria-current','step');else step.removeAttribute('aria-current');
    });
    overlay.querySelector('progress').value=progress;
    overlay.querySelector('[data-update-progress]').textContent=progress+'%';
    overlay.querySelector('[data-update-cancel]').hidden=reconnecting||!['VALIDATING','DRAINING','BACKING_UP'].includes(last?.state)||Boolean(last?.cancel_requested);
    renderSidePanel(reconnecting);
  }
  const workerLabels={'raikou-shin':'Raikō::Shin','raikou-sei':'Raikō::Sei','raikou-ko':'Raikō::Kō','raikou-kai':'Raikō::Kai','raikou-kei':'Raikō::Kei','raiju':'Raiju'};
  const workerDescriptions={
    'raikou-shin':'Coordena o planejamento, a reconciliação e a liberação dos trabalhos de migração.',
    'raikou-sei':'Submete restores e acompanha sua disponibilidade na AWS.',
    'raikou-ko':'Executa o discovery e a atualização do inventário das origens.',
    'raikou-kai':'Executa auditorias de integridade solicitadas pelo operador.',
    'raikou-kei':'Consolida estatísticas e projeções usadas pela console.',
    'raiju':'Transfere objetos da AWS para o OCI Object Storage.'
  };
  const backupStates={PREPARING:'Preparando dump e conferindo arquivo',UPLOADING:'Enviando ao OCI',VERIFYING:'Verificando objeto no OCI',VERIFIED:'Objeto verificado; finalizando',SUCCEEDED:'Backup concluído',FAILED:'Backup falhou'};
  function backupBytes(value){
    const units=['B','KiB','MiB','GiB','TiB','PiB'];let size=value,index=0;
    while(size>=1024&&index<units.length-1){size/=1024;index++;}
    return `${index?size.toFixed(1):size} ${units[index]}`;
  }
  const backupPhases=[['PREPARING','Dump e conferência do catálogo'],['UPLOADING','Preparação e envio ao bucket OCI'],['VERIFYING','Verificação do objeto OCI'],['VERIFIED','Finalização local']];
  function observeBackupState(state){
    if(!record||!backupPhases.some(([key])=>key===state))return;
    const observations=record.backup_observations&&typeof record.backup_observations==='object'?record.backup_observations:{};
    const now=Date.now();
    for(const [key] of backupPhases){const entry=observations[key];if(key!==state&&entry&&Number.isFinite(entry.start)&&!entry.end)entry.end=now;}
    if(!observations[state])observations[state]={start:now,end:null};
    record.backup_observations=observations;persist();
  }
  function renderSidePanel(reconnecting=false){
    if(!overlay)return;
    const panel=overlay.querySelector('.checkpoint-panel'),isDrain=last?.state==='DRAINING';
    const note=panel.querySelector('[data-checkpoint-note]'),list=panel.querySelector('[data-checkpoint-list]'),help=panel.querySelector('[data-checkpoint-help]'),detail=panel.querySelector('[data-step-details]');
    note.hidden=!isDrain;list.hidden=!isDrain;help.hidden=!isDrain;detail.hidden=isDrain;
    if(isDrain){panel.querySelector('[data-step-title]').textContent='Repouso dos executores';renderCheckpoints(reconnecting);return;}
    const headings={VALIDATING:'Validação da atualização',BACKING_UP:'Backup PostgreSQL',DEPLOYING:'Instalação da revisão',RESTARTING:'Reinício da plataforma',VERIFYING:'Validação da plataforma',SUCCEEDED:'Validação da plataforma',FAILED:'Atualização interrompida',REJECTED:'Atualização interrompida',ROLLED_BACK:'Atualização revertida'};
    panel.querySelector('[data-step-title]').textContent=headings[last?.state]||'Etapa atual';
    detail.replaceChildren();
    const line=document.createElement('p');
    if(reconnecting)line.textContent='Reconectando; detalhes atuais indisponíveis.';
    else if(last?.state==='BACKING_UP'){
      const backup=backupSnapshot?.backup;
      line.textContent=backup?(backupStates[backup.state]||'Estado do backup indisponível'):(backupUnavailable?'Detalhes do backup indisponíveis.':'Aguardando início ou dados do backup.');
      if(backup?.started_at){const elapsed=Math.max(0,Math.floor((Date.now()-Date.parse(backup.started_at))/1000));
        if(Number.isFinite(elapsed))line.textContent+=` · ${Math.floor(elapsed/60)}min ${elapsed%60}s`;}
      if(backup?.state==='PREPARING'&&Number.isSafeInteger(backupSnapshot?.current_copy_bytes)&&backupSnapshot.current_copy_bytes>=0)
        line.textContent+=` · ${backupBytes(backupSnapshot.current_copy_bytes)} processados na tabela atual (não é o tamanho do dump)`;
      if(Number.isSafeInteger(backup?.size_bytes)&&backup.size_bytes>=0)line.textContent+=` · ${backupBytes(backup.size_bytes)} verificados`;
      if(backup){
        const phaseIndex=backupPhases.findIndex(([key])=>key===backup.state),completed=['SUCCEEDED'].includes(backup.state);
        const list=document.createElement('ul');list.className='backup-phase-list';
        for(const [index,[key,label]] of backupPhases.entries()){
          const item=document.createElement('li'),observation=record?.backup_observations?.[key];
          const status=completed||phaseIndex>index?'Concluído':phaseIndex===index?'Em andamento':backup.state==='FAILED'?'Não confirmado':'Aguardando';
          item.textContent=`${label} — ${status}`;
          const dump=backupSnapshot?.dump_size;
          if(key==='PREPARING'&&Number.isSafeInteger(dump?.size_bytes)&&dump.size_bytes>=0)
            item.textContent+=` · arquivo ${backupBytes(dump.size_bytes)}${dump.complete?'':' até agora'}`;
          if(key==='UPLOADING'&&phaseIndex>=1&&dump?.complete&&Number.isSafeInteger(dump.size_bytes)&&dump.size_bytes>=0)
            item.textContent+=` · arquivo total ${backupBytes(dump.size_bytes)} (não é o volume enviado)`;
          if(observation&&Number.isFinite(observation.start)&&Number.isFinite(observation.end||Date.now())){
            const elapsed=Math.max(0,Math.floor(((observation.end||Date.now())-observation.start)/1000));
            item.textContent+=` · observado ${Math.floor(elapsed/60)}min ${elapsed%60}s`;
          }
          list.append(item);
        }
        detail.append(list);
      }
    }else line.textContent=({CHECKOUT:'Preparando a revisão aprovada.',BUILD_IMAGE:'Construindo a imagem da revisão.',DATABASE_MIGRATION:'Aplicando migrações aprovadas do banco.',FINAL_CHECK:'Conferindo repouso antes do reinício.',RESTART:'Reinício solicitado; conexão poderá ser interrompida.',VALIDATE:'Iniciando e validando a plataforma.',VALIDATE_COMPONENT:'Substituindo e validando o componente atualizado.'}[last?.detail_code])||({VALIDATING:'Verificando revisão e requisitos de manutenção.',DEPLOYING:'Preparando a revisão, imagem e migrações aprovadas.',RESTARTING:'Reinício solicitado; conexão poderá ser interrompida.',VERIFYING:'Aguardando validação da API, banco e executores.',SUCCEEDED:'Aguardando confirmação para acesso.',FAILED:'Verifique o diagnóstico antes de prosseguir.',REJECTED:'A atualização não foi aplicada.',ROLLED_BACK:'A revisão anterior foi restaurada.'}[last?.state])||'Aguardando dados da etapa.';
    detail.append(line);
  }
  function renderCheckpoints(reconnecting=false){
    if(!overlay)return;
    const list=overlay.querySelector('[data-checkpoint-list]'),note=overlay.querySelector('[data-checkpoint-note]');
    const expanded=new Set([...list.querySelectorAll('.checkpoint-info[aria-expanded="true"]')].map(node=>node.dataset.worker));
    const focused=list.contains(document.activeElement)?document.activeElement?.dataset.worker:null;
    list.replaceChildren();
    const known=checkpointSnapshot?.workers||[];
    for(const [name,label] of Object.entries(workerLabels)){
      const state=reconnecting?'UNKNOWN':known.find(item=>item.component===name)?.state||'UNKNOWN';
      const li=document.createElement('li'),title=document.createElement('span'),value=document.createElement('span');
      title.className='checkpoint-worker-name';
      const info=document.createElement('button');info.type='button';info.textContent='ⓘ';
      info.title=workerDescriptions[name];info.setAttribute('aria-label',`${label}: ${workerDescriptions[name]}`);
      info.className='checkpoint-info';info.dataset.worker=name;info.setAttribute('aria-expanded',String(expanded.has(name)));
      const description=document.createElement('span');description.className='checkpoint-description';
      description.textContent=workerDescriptions[name];description.hidden=!expanded.has(name);
      info.addEventListener('click',()=>{description.hidden=!description.hidden;info.setAttribute('aria-expanded',String(!description.hidden))});
      title.append(info,document.createTextNode(' '+label),description);
      value.textContent={HELD:'Retido',WORKING:'Ocupado',WAITING:'Aguardando',UNKNOWN:'Sem dados'}[state]||'Sem dados';
      value.className=state==='HELD'?'checkpoint-held':'checkpoint-waiting';
      li.append(title,value);list.append(li);
    }
    if(focused)list.querySelector(`.checkpoint-info[data-worker="${focused}"]`)?.focus({preventScroll:true});
    note.textContent=checkpointSnapshot&&!reconnecting
      ?`Consulta de ${new Date(checkpointSnapshot.observed_at).toLocaleTimeString()}. `
      :'Estado indisponível ou ainda não consultado. ';
  }
  async function pollCheckpoints(){
    if(!active()||!['DRAINING','BACKING_UP'].includes(last?.state)||checkpointPending||Date.now()-checkpointLastAttempt<10000)return;
    checkpointPending=true;checkpointLastAttempt=Date.now();const generation=epoch,phase=last.state,controller=new AbortController();
    const timeout=setTimeout(()=>controller.abort(),2500);
    try{
      const response=await nativeFetch('/api/admin/updates/checkpoints?'+new URLSearchParams({request_id:record.request_id}),{cache:'no-store',signal:controller.signal});
      if(!response.ok)throw new Error('unavailable');
      const snapshot=await response.json();
      if(generation!==epoch||snapshot.request_id!==record?.request_id||last?.state!==phase)return;
      if(!Array.isArray(snapshot.workers)||!Number.isFinite(Date.parse(snapshot.observed_at)))throw new Error('invalid-snapshot');
      checkpointSnapshot=snapshot;
    }catch(_){if(generation===epoch&&last?.state===phase)checkpointSnapshot=null}
    finally{clearTimeout(timeout);checkpointPending=false;if(generation===epoch){renderSidePanel(checkpointReconnecting);if(last?.state!==phase&&last?.state==='DRAINING'){checkpointLastAttempt=0;void pollCheckpoints()}}}
  }
  async function pollBackup(){
    if(!active()||last?.state!=='BACKING_UP'||backupPending||Date.now()-backupLastAttempt<10000)return;
    backupPending=true;backupLastAttempt=Date.now();const generation=epoch,controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),2500);
    try{const response=await nativeFetch('/api/admin/updates/backup-progress?'+new URLSearchParams({request_id:record.request_id}),{cache:'no-store',signal:controller.signal});
      if(!response.ok)throw new Error('unavailable');const snapshot=await response.json();
      if(generation!==epoch||last?.state!=='BACKING_UP')return;
      if(snapshot.request_id!==record?.request_id||!Number.isFinite(Date.parse(snapshot.observed_at))||
          (snapshot.backup!==null&&(!snapshot.backup||!Object.hasOwn(backupStates,snapshot.backup.state))))throw new Error('invalid-snapshot');
      backupSnapshot=snapshot;backupUnavailable=false;if(snapshot.backup)observeBackupState(snapshot.backup.state);
    }catch(_){if(generation===epoch&&last?.state==='BACKING_UP'){backupSnapshot=null;backupUnavailable=true}}
    finally{clearTimeout(timeout);backupPending=false;if(generation===epoch)renderSidePanel(checkpointReconnecting)}
  }
  const messages={VALIDATING:'Validando a revisão e a manutenção.',DRAINING:'Aguardando checkpoints seguros dos executores.',BACKING_UP:'Criando backup do PostgreSQL.',DEPLOYING:'Instalando a revisão aprovada.',RESTARTING:'Reiniciando a plataforma. Aguarde nesta tela.',VERIFYING:'Validando API, banco de dados e executores.'};
  async function login(){
    if(!last?.safe_to_login||proofs<2||!['SUCCEEDED','FAILED','REJECTED','ROLLED_BACK'].includes(last?.state))return;
    const generation=epoch,controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),5000);
    try{
      const csrf=sessionStorage.getItem('raijin_csrf')||decodeURIComponent(document.cookie.match(/(?:^|; )raijin_csrf=([^;]+)/)?.[1]||'');
      await nativeFetch('/api/auth/logout',{method:'POST',headers:{'x-raijin-csrf-token':csrf},signal:controller.signal});
    }catch(_){}finally{clearTimeout(timeout)}
    if(generation!==epoch)return;
    record.phase='LOGIN_READY';persist();sessionStorage.removeItem('raijin_csrf');
    location.replace('/login');
  }
  async function probe(){
    if(!active()||probing)return;
    probing=true;const generation=epoch,controller=new AbortController();
    const timeout=setTimeout(()=>controller.abort(),8000);
    try{
      const query=new URLSearchParams({request_id:record.request_id});if(record.revision)query.set('revision',record.revision);
      const response=await nativeFetch('/api/update-readiness?'+query,{cache:'no-store',signal:controller.signal});
      if(!response.ok)throw new Error('not-ready');
      const data=await response.json();
      if(generation!==epoch||!active())return;
      if(data.request_id!==record.request_id||record.revision&&data.expected_revision!==record.revision)throw new Error('identity-mismatch');
      if(!record.revision&&/^[a-f0-9]{40}$/.test(data.expected_revision||'')){record.revision=data.expected_revision;persist()}
      const previousPhase=last?.state;
      last=data;
      if(previousPhase!==data.state){checkpointSnapshot=null;checkpointLastAttempt=0;backupSnapshot=null;backupLastAttempt=0;backupUnavailable=false}
      if(data.state==='DRAINING')void pollCheckpoints();
      if(data.state==='BACKING_UP')void pollBackup();
      const terminal=['SUCCEEDED','FAILED','REJECTED','ROLLED_BACK'].includes(data.state);
      let validProof=terminal&&data.safe_to_login===true&&(data.state==='SUCCEEDED'
        ?data.ready===true&&data.revision===record.revision:data.ready===false);
      if(validProof){
        const auth=await nativeFetch('/api/auth/me',{cache:'no-store',signal:controller.signal});
        validProof=auth.ok||auth.status===401;
        if(generation!==epoch||!active())return;
      }
      const identity=JSON.stringify([data.request_id,data.expected_revision,data.revision,data.state,data.ready]);
      proofs=validProof?(proofIdentity===identity?proofs+1:1):0;
      proofIdentity=validProof?identity:null;
      if(proofs>=2){
        draw(data.ready?'Atualização concluída e plataforma validada. Encaminhando para o login…'
          :'A atualização foi interrompida ou não foi concluída. A plataforma foi validada para acesso e a manutenção permanece ativa. Encaminhando para o login…');
        await login();return;
      }
      draw(['FAILED','REJECTED','ROLLED_BACK'].includes(data.state)
        ?'A atualização não foi concluída. A manutenção permanece ativa. Aguarde a validação da plataforma para revisar.'
        :data.state==='SUCCEEDED'?'A instalação terminou. Aguardando confirmação da API, banco e todos os executores…'
        :messages[data.state]);
    }catch(_){if(generation===epoch){
      // Retain the last correlated display, never its readiness proof. A
      // temporary outage must not look like a new installation at 0%.
      proofs=0;proofIdentity=null;
      draw('Reconectando à plataforma… A atualização continua sendo acompanhada. A tela permanecerá bloqueada.',{reconnecting:true});
    }}
    finally{clearTimeout(timeout);probing=false;if(active())timer=setTimeout(probe,generation===epoch?3000:0)}
  }
  function begin(value){
    if(!valid(value))throw new Error('Invalid update session');
    ++epoch;clearTimeout(timer);proofs=0;proofIdentity=null;last=null;checkpointSnapshot=null;checkpointLastAttempt=0;backupSnapshot=null;backupLastAttempt=0;backupUnavailable=false;record={...value,phase:'WAITING'};persist();
    sessionStorage.setItem(legacyKey,record.request_id);
    for(const controller of requests)controller.abort();for(const stream of streams)stream.close();streams.clear();
    document.dispatchEvent(new CustomEvent('raijin:update-lock',{detail:{active:true}}));draw();void probe();
  }
  function rejectUnsent(){
    ++epoch;clearTimeout(timer);record=null;last=null;proofs=0;proofIdentity=null;
    sessionStorage.removeItem(key);sessionStorage.removeItem(legacyKey);
    overlay?.remove();overlay=null;
    for(const node of document.body.children)if(node instanceof HTMLElement)node.inert=false;
    document.dispatchEvent(new CustomEvent('raijin:update-lock',{detail:{active:false}}));
  }
  window.raijinUpdateSession=Object.freeze({begin,active,rejectUnsent});
  document.addEventListener('keydown',event=>{if(active()&&(event.key==='Escape'||event.key==='Tab'&&!overlay?.contains(event.target))){event.preventDefault();event.stopImmediatePropagation();overlay?.focus()}},true);
  record=read();
  if(!valid(record)){const id=sessionStorage.getItem(legacyKey);record=/^[a-f0-9]{32}$/.test(id||'')?{request_id:id,revision:null}:null}
  if(active()){
    const resume=()=>{draw('Recuperando o acompanhamento da atualização…');void probe()};
    if(document.body)resume();else document.addEventListener('DOMContentLoaded',resume,{once:true});
  }
})();
