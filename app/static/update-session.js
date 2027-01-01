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
  let lastReceivedAt=null,backupReceivedAt=null;
  let cancelInFlight=false,lastMessage='';
  const terminalStates=['SUCCEEDED','FAILED','REJECTED','ROLLED_BACK','CANCELLED'];
  const interruptedStates=['FAILED','REJECTED','ROLLED_BACK','CANCELLED'];
  function translate(id,fallback,values={}){
    const value=window.t?.(id,values);
    return value&&value!==id?value:fallback.replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
  }
  const copy=(key,...args)=>translate('updateCancel.'+key,...args);
  const flow=(key,...args)=>translate('updateFlow.'+key,...args);
  const ui=value=>window.uiText?.(value)??value;
  const locale=()=>window.raijinLocale?.()||'pt-BR';
  // This overlay owns its own layer and can also run on the login screen.
  // A focusable description stays accessible without a native browser popup.
  function describe(node, label) {
    node.dataset.updateDescription=ui(label);
    node.tabIndex=0;
    node.setAttribute('aria-description',ui(label));
  }
  const backupOutcome=state=>({
    NOT_STARTED:copy('notStarted','O backup desta atualização não foi iniciado.'),
    DISCARDED:copy('discarded','O dump local desta atualização foi descartado antes do envio.'),
    VERIFIED:copy('verified','O backup verificado foi preservado.'),
    NOT_CONFIRMED:copy('unconfirmed','Não foi possível confirmar o destino do backup. Consulte o histórico de backups.'),
  })[state]||'';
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
  function serverTime(snapshot,receivedAt){
    const asOf=Date.parse(snapshot?.observed_at||'');
    return Number.isFinite(asOf)&&Number.isFinite(receivedAt)?asOf+Math.max(0,performance.now()-receivedAt):Date.now();
  }
  function stepDuration(entry,asOf=serverTime(last,lastReceivedAt)){
    if(!entry||typeof entry.started_at!=='string')return null;
    const start=Date.parse(entry.started_at),end=entry.finished_at==null?asOf:Date.parse(entry.finished_at);
    if(!Number.isFinite(start)||!Number.isFinite(end)||end<start)return null;
    const seconds=Math.floor((end-start)/1000),hours=Math.floor(seconds/3600),minutes=Math.floor(seconds%3600/60),rest=seconds%60;
    return hours?`${hours}h ${minutes}m ${rest}s`:minutes?`${minutes}m ${rest}s`:`${rest}s`;
  }
  function draw(message,{reconnecting=false}={}){
    if(!active()||!document.body)return;
    if(message)lastMessage=message;
    if(reconnecting&&!checkpointReconnecting&&record?.checkpoint_observations){record.checkpoint_observations={};persist()}
    checkpointReconnecting=reconnecting;
    if(!overlay){
      overlay=document.createElement('section');overlay.id='raijin-update-session';
      overlay.setAttribute('role','dialog');overlay.setAttribute('aria-modal','true');overlay.setAttribute('aria-labelledby','update-session-title');
      overlay.tabIndex=-1;
      overlay.innerHTML='<div><h2 id="update-session-title">Atualização da plataforma em andamento</h2><p data-update-message role="status" aria-live="polite"></p><progress max="100" value="0" aria-label="Progresso da atualização"></progress><p data-update-progress></p><p data-update-restart-note></p><p data-update-return></p><p data-update-maintenance></p></div>';
      const style=document.createElement('style');style.textContent='#raijin-update-session{position:fixed;inset:0;z-index:2147483647;display:grid;place-items:center;background:#050b18eF;padding:1rem;color:#e7eefb;font:15px system-ui}#raijin-update-session>div{width:min(580px,100%);max-height:90vh;overflow:auto;padding:1.5rem;border:1px solid #52627e;border-radius:10px;background:#182237;line-height:1.45}#raijin-update-session progress{width:100%;accent-color:#38bdf8}#raijin-update-session button{padding:.6rem;margin:.3rem;border:1px solid #52627e;border-radius:5px;background:#34425c;color:white;cursor:pointer}';
      // The console's global button display rule overrides the browser's
      // default [hidden] styling. Keep cancellation truly hidden when unsafe.
      style.textContent+='#raijin-update-session [hidden]{display:none!important}';
      style.textContent+='#raijin-update-session [data-update-description]{position:relative}#raijin-update-session [data-update-description]:is(:hover,:focus-visible)::after{content:attr(data-update-description);position:absolute;z-index:4;inset-inline-end:0;top:100%;width:max-content;max-width:min(15rem,65vw);padding:.5rem;white-space:normal;background:#101a2c;border:1px solid #52627e;border-radius:5px;color:#e7eefb;box-shadow:0 4px 12px #0008}';
      style.textContent+='#raijin-update-session .checkpoint-worker-name{position:relative}#raijin-update-session .checkpoint-info{padding:0;margin:0;border:0;background:transparent;color:#b7c6e0;font:inherit;cursor:help}#raijin-update-session .checkpoint-info:focus-visible{outline:2px solid #7dd3fc;outline-offset:2px}#raijin-update-session .checkpoint-description{position:absolute;z-index:2;left:0;top:100%;width:min(240px,65vw);padding:.5rem;border:1px solid #52627e;border-radius:5px;background:#101a2c;color:#e7eefb;box-shadow:0 4px 12px #0008;font-size:.8rem}';
      style.textContent+='#raijin-update-session>div{box-sizing:border-box;width:min(1120px,100%);min-width:0}#raijin-update-session .checkpoint-layout{display:grid;grid-template-columns:minmax(0,1fr) 420px;gap:1.3rem}#raijin-update-session .checkpoint-panel{border:1px solid #52627e;border-radius:8px;padding:.8rem;align-self:start;overflow-wrap:anywhere}#raijin-update-session .checkpoint-panel h3{margin:0 0 .4rem}#raijin-update-session .checkpoint-panel ul{list-style:none;padding:0;margin:0}#raijin-update-session .checkpoint-panel li{display:flex;justify-content:space-between;align-items:center;gap:.5rem;padding:.35rem 0;border-bottom:1px solid #34425c}#raijin-update-session .checkpoint-worker-name{white-space:nowrap}#raijin-update-session .checkpoint-held,#raijin-update-session .checkpoint-waiting{text-align:right;white-space:nowrap}#raijin-update-session .checkpoint-panel small{color:#b7c6e0}#raijin-update-session .checkpoint-held{color:#86efac}#raijin-update-session .checkpoint-waiting{color:#fcd34d}@media(max-width:900px){#raijin-update-session .checkpoint-layout{grid-template-columns:minmax(0,1fr)}}';
      style.textContent+='#raijin-update-session .update-actions{display:flex;align-items:center;flex-wrap:wrap;gap:.8rem 1rem;margin-top:1rem}#raijin-update-session .update-actions button{margin:0}#raijin-update-session .update-actions a{display:inline-block;padding:.6rem;border:1px solid #52627e;border-radius:5px;background:#34425c;color:white;text-decoration:none}#raijin-update-session .update-actions a:focus-visible{outline:2px solid #7dd3fc;outline-offset:2px}#raijin-update-session .step-table{width:100%;border-collapse:collapse;font-size:.85rem;table-layout:fixed}#raijin-update-session .step-table th,#raijin-update-session .step-table td{text-align:left;vertical-align:top;padding:.4rem .2rem;border-bottom:1px solid #34425c;overflow-wrap:anywhere}#raijin-update-session .step-table th:nth-child(1){width:43%}#raijin-update-session .step-table th:nth-child(2){width:35%}#raijin-update-session .step-table th:nth-child(3){width:22%}#raijin-update-session .step-table td:last-child{white-space:nowrap}#raijin-update-session .step-status{display:block;color:#b7c6e0;font-size:.8rem}#raijin-update-session .checkpoint-columns,#raijin-update-session [data-checkpoint-list] li{display:grid;grid-template-columns:minmax(0,43fr) minmax(0,35fr) minmax(0,22fr);gap:.2rem;font-size:.85rem}#raijin-update-session .checkpoint-columns{font-weight:bold;margin-top:.5rem}#raijin-update-session .checkpoint-worker-name{white-space:normal}#raijin-update-session .checkpoint-held,#raijin-update-session .checkpoint-waiting{text-align:left;white-space:normal}';
      style.textContent+=`
        #raijin-update-session .checkpoint-panel {
          box-sizing:border-box;min-width:0;max-height:min(32rem,calc(90dvh - 7rem));
          overflow:auto;padding-top:0;
        }
        #raijin-update-session .checkpoint-panel h3 {
          position:sticky;top:0;z-index:3;background:#182237;padding:.8rem 0 .4rem;margin:0;
        }
        #raijin-update-session [data-tone="done"] {color:#86efac}
        #raijin-update-session [data-tone="running"] {color:#fde047}
        #raijin-update-session [data-tone="waiting"] {color:#fdba74}
        #raijin-update-session [data-tone="unknown"] {color:#b7c6e0}
        @media(max-width:900px) {
          #raijin-update-session .checkpoint-panel {max-height:none;overflow:visible}
        }
        @media(min-width:901px) and (max-height:700px) {
          #raijin-update-session>div {padding:1rem;max-height:calc(100dvh - 2rem)}
          #raijin-update-session h2 {margin:0 0 .5rem}
          #raijin-update-session .checkpoint-main p {margin:.6rem 0}
        }
      `;
      document.head.append(style);document.body.append(overlay);
      const diagnostic=document.createElement('a');diagnostic.href='/diagnostics';
      diagnostic.target='_blank';diagnostic.rel='noopener noreferrer';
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
      panel.tabIndex=0;panel.setAttribute('aria-label','Detalhes da etapa atual');
      panel.innerHTML='<h3 data-step-title>Repouso dos executores</h3><small data-checkpoint-note>Esperando confirmação dos executores.</small><div class="checkpoint-columns"><span>Item</span><span>Dados</span><span>Tempo</span></div><ul data-checkpoint-list></ul><small data-checkpoint-help>Retido significa em checkpoint seguro, não necessariamente parado. Outras operações também podem impedir o avanço.</small><div data-step-details></div>';
      const blockers=document.createElement('div');
      blockers.dataset.updateBlockers='';blockers.setAttribute('role','status');
      blockers.className='checkpoint-waiting';
      panel.querySelector('[data-checkpoint-help]').before(blockers);
      const container=overlay.firstElementChild;
      while(container.childNodes.length>1)main.append(container.childNodes[1]);
      layout.append(main,panel);container.append(layout);
      const cancel=document.createElement('button');cancel.type='button';cancel.dataset.updateCancel='';
      cancel.textContent=copy('action','Cancelar atualização e manter manutenção');
      const actions=document.createElement('div');actions.className='update-actions';
      diagnostic.before(actions);actions.append(diagnostic,cancel);
      cancel.onclick=async()=>{
        delete cancel.dataset.retry;
        if(!cancel.dataset.confirm){cancel.dataset.confirm='1';cancel.textContent=copy('confirm','Confirmar cancelamento no próximo ponto seguro');return}
        const generation=epoch,controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),8000);
        cancelInFlight=true;
        cancel.disabled=true;
        draw();
        try{
          const csrf=sessionStorage.getItem('raijin_csrf')||decodeURIComponent(document.cookie.match(/(?:^|; )raijin_csrf=([^;]+)/)?.[1]||'');
          const response=await nativeFetch('/api/admin/updates/cancel',{method:'POST',headers:{'content-type':'application/json','x-raijin-csrf-token':csrf},body:JSON.stringify({request_id:record.request_id}),signal:controller.signal});
          if(!response.ok)throw new Error('not-confirmed');
          if(generation!==epoch||!active())return;
          record.cancel_accepted=true;persist();
        }catch(_){if(generation===epoch&&active()){delete cancel.dataset.confirm;cancel.dataset.retry='1';cancel.disabled=false}}
        finally{clearTimeout(timeout);if(generation===epoch){cancelInFlight=false;draw()}}
      };
      overlay.focus();
    }
    for(const node of document.body.children)if(node!==overlay&&node instanceof HTMLElement)node.inert=true;
    overlay.querySelector('h2').textContent=ui('Atualização da plataforma em andamento');
    overlay.querySelector('progress').setAttribute('aria-label',ui('Progresso da atualização'));
    overlay.querySelector('.update-actions a').textContent=ui('Diagnóstico / enviar logs pela PAR');
    const cancellable=['VALIDATING','DRAINING','BACKING_UP'].includes(last?.state);
    const requested=Boolean(last?.cancel_requested||record.cancel_accepted);
    const cancellationStatus=last?.state==='CANCELLED'
      ?copy('confirmed','Atualização cancelada. A manutenção continua ativa.')+' '+backupOutcome(last.backup_outcome)
      :cancellable&&(requested||cancelInFlight)
        ?requested?copy('waiting','Cancelamento solicitado. O host ainda está encerrando a etapa com segurança. A instalação não será iniciada após a confirmação do cancelamento.')
          :copy('sending','Enviando solicitação de cancelamento…')
        :'';
    overlay.querySelector('[data-update-message]').textContent=cancellationStatus||ui(message||lastMessage||'Aguardando confirmação da atualização e prontidão da plataforma…');
    const verified=last?.ready&&proofs>=2;
    const progress=Math.max(0,Math.min(verified?100:99,Number(last?.progress)||0));
    const phase={VALIDATING:0,DRAINING:1,BACKING_UP:2,DEPLOYING:3,RESTARTING:4,VERIFYING:4,SUCCEEDED:4}[last?.state]??0;
    overlay.querySelectorAll('[data-update-steps] li').forEach((step,index)=>{
      const duration=stepDuration(last?.step_times?.[String(index)]);
      step.textContent=ui(stepLabels[index])+(duration?` (${duration})`:'');
      step.style.color=index<phase||verified?'#86efac':index===phase?'#7dd3fc':'#b7c6e0';
      if(index===phase&&!verified)step.setAttribute('aria-current','step');else step.removeAttribute('aria-current');
    });
    overlay.querySelector('progress').value=progress;
    overlay.querySelector('[data-update-progress]').textContent=progress+'%';
    const cancel=overlay.querySelector('[data-update-cancel]');
    cancel.hidden=reconnecting||!cancellable||requested;
    cancel.textContent=cancel.dataset.retry?copy('retry','Não foi possível confirmar; tente solicitar o cancelamento novamente'):cancel.dataset.confirm
      ?copy('confirm','Confirmar cancelamento no próximo ponto seguro'):copy('action','Cancelar atualização e manter manutenção');
    overlay.querySelector('[data-update-restart-note]').textContent=ui('A tela permanecerá bloqueada durante o reinício e a validação de todos os executores. Perdas de conexão são esperadas. Não é necessário atualizar a página.');
    overlay.querySelector('[data-update-return]').textContent=copy('return','Se a atualização for cancelada antes do reinício e sua sessão ainda for válida, você voltará à interface sem novo login.');
    overlay.querySelector('[data-update-maintenance]').textContent=copy('maintenance','A manutenção continuará ativa até a liberação manual. Pausas e drenagens serão preservadas.');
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
    const digits=index?1:0;
    const number=size.toLocaleString(locale(),{minimumFractionDigits:digits,maximumFractionDigits:digits,useGrouping:false});
    return `${number} ${units[index]}`;
  }
  function dumpData(dump){
    const size=backupBytes(dump.size_bytes);
    return dump.complete?size:flow('soFar','{{size}} até agora',{size});
  }
  function uploadData(row,dump){
    row.data=flow('total','{{size}} no total',{size:backupBytes(dump.size_bytes)});
    row.dataTitle='Tamanho total do arquivo; não é o volume já enviado.';
  }
  const backupPhases=[['PREPARING','Dump e catálogo'],['UPLOADING','Envio ao OCI'],['VERIFYING','Verificar OCI'],['VERIFIED','Finalização local']];
  const backupHostNames={'backup-space':'Verificar espaço','backup-dump':'Gerar dump',
    'backup-catalog':'Conferir catálogo','backup-upload-verify':'Enviar e verificar OCI','backup-finalize':'Finalizar backup'};
  function statusTone(status){
    if(['Concluído','Confirmado','Retido'].includes(status))return 'done';
    if(['Em andamento','Ocupado'].includes(status))return 'running';
    return status==='Aguardando'?'waiting':'unknown';
  }
  function phaseTable(rows){
    const table=document.createElement('table');table.className='step-table';
    const head=document.createElement('thead'),header=document.createElement('tr');
    for(const label of ['Item','Dados','Tempo']){const cell=document.createElement('th');cell.scope='col';cell.textContent=ui(label);header.append(cell)}
    head.append(header);table.append(head);const body=document.createElement('tbody');
    for(const row of rows){
      const tr=document.createElement('tr'),name=document.createElement('td'),data=document.createElement('td'),time=document.createElement('td');
      name.textContent=ui(row.label);const status=document.createElement('span');status.className='step-status';status.textContent=ui(row.status);name.append(status);
      status.dataset.tone=statusTone(row.status);
      data.textContent=row.data||'—';time.textContent=row.time||'—';if(row.time&&row.observed)describe(time,'Tempo observado nesta sessão, não a duração exata no servidor');
      if(row.dataTitle)describe(data,row.dataTitle);
      tr.append(name,data,time);body.append(tr);
    }
    table.append(body);return table;
  }
  function observeBackupState(state){
    if(!record||(!backupPhases.some(([key])=>key===state)&&!['SUCCEEDED','FAILED'].includes(state)))return;
    const observations=record.backup_observations&&typeof record.backup_observations==='object'?record.backup_observations:{};
    const now=Date.now();
    for(const [key] of backupPhases){const entry=observations[key];if(key!==state&&entry&&Number.isFinite(entry.start)&&!entry.end)entry.end=now;}
    if(backupPhases.some(([key])=>key===state)&&!observations[state])observations[state]={start:now,end:null};
    record.backup_observations=observations;persist();
  }
  function observeDeployment(data){
    if(!record)return;
    if(data.state==='DRAINING'||data.full_maintenance===true)record.full_update=true;
    if(data.state!=='DEPLOYING'||!data.detail_code){persist();return}
    const observed=Array.isArray(record.deploy_observations)?record.deploy_observations:[];
    const code=data.detail_code,prior=observed.at(-1),now=Date.now();
    if(!prior||prior.code!==code){if(prior&&!prior.end)prior.end=now;observed.push({code,start:now,end:null});}
    record.deploy_observations=observed;persist();
  }
  function observeCheckpoints(snapshot){
    const observations=record.checkpoint_observations&&typeof record.checkpoint_observations==='object'?record.checkpoint_observations:{};
    const now=Date.now();
    for(const name of Object.keys(workerLabels)){
      const state=snapshot.workers.find(item=>item.component===name)?.state||'UNKNOWN';
      if(!observations[name]||observations[name].state!==state)observations[name]={state,start:now};
    }
    record.checkpoint_observations=observations;persist();
  }
  function deploymentRows(){
    const host=last?.detail_times;
    if(host&&typeof host==='object'&&Object.keys(host).length){
      const plan=record?.full_update?[['CHECKOUT','Preparar revisão'],['BUILD_IMAGE','Construir imagem'],
        ['FINAL_CHECK_PRE','Conferir repouso'],['DATABASE_MIGRATION','Migrar banco'],['FINAL_CHECK_POST','Confirmar repouso']]
        :[['CHECKOUT','Preparar revisão'],['BUILD_IMAGE','Construir imagem']];
      return hostDetailRows(plan,host);
    }
    const observed=Array.isArray(record?.deploy_observations)?record.deploy_observations:[];
    const full=record?.full_update;
    const plan=full?[['CHECKOUT','Preparar revisão'],['BUILD_IMAGE','Construir imagem'],['FINAL_CHECK','Conferir repouso'],['DATABASE_MIGRATION','Migrar banco'],['FINAL_CHECK','Confirmar repouso']]
      :[['CHECKOUT','Preparar revisão'],['BUILD_IMAGE','Construir imagem']];
    if(!full){
      for(const item of observed){
        const label={FINAL_CHECK:'Conferir repouso',DATABASE_MIGRATION:'Migrar banco'}[item.code];
        if(label&&!plan.some(([code])=>code===item.code))plan.push([item.code,label]);
      }
    }
    let next=0;
    return plan.map(([code,label],index)=>{
      let found=-1;
      const migration=observed.findIndex(item=>item.code==='DATABASE_MIGRATION');
      for(let i=next;i<observed.length;i++){
        if(observed[i].code!==code)continue;
        if(full&&code==='FINAL_CHECK'&&migration>=0&&((index===2&&i>migration)||(index===4&&i<migration)))continue;
        if(full&&code==='FINAL_CHECK'&&index===4&&migration<0)continue;
        found=i;break;
      }
      const entry=found<0?null:observed[found];if(entry)next=found+1;
      const current=entry&&!entry.end&&last?.detail_code===code;
      const later=plan.slice(index+1).some(([future])=>observed.slice(next).some(item=>item.code===future));
      const interrupted=interruptedStates.includes(last?.state);
      const status=interrupted&&(!entry||!entry.end)?'Não confirmado':entry?(current?'Em andamento':'Observado'):later?'Não observado':'Aguardando';
      const seconds=entry&&(!interrupted||entry.end)?Math.max(0,Math.floor(((entry.end||Date.now())-entry.start)/1000)):null;
      return {label,status,time:seconds===null?'':`${Math.floor(seconds/60)}min ${seconds%60}s`,observed:true};
    });
  }
  function hostDetailRows(plan,details){
    return plan.map(([key,label],index)=>{
      const item=details?.[key],later=plan.slice(index+1).some(([following])=>Boolean(details?.[following]));
      const terminal=interruptedStates.includes(last?.state);
      const unknown=terminal&&(!item||item.outcome==='RUNNING');
      const status=unknown?'Não confirmado':item?({RUNNING:'Em andamento',SUCCEEDED:'Concluído',INTERRUPTED:'Interrompido'}[item.outcome]||'Sem dados')
        :later?'Não observado':'Aguardando';
      return {label,status,time:unknown?null:stepDuration(item)};
    });
  }
  const runtimeNames={'database-startup':'Preparar banco','api-startup':'Iniciar API','workers-startup':'Iniciar executores'};
  const readinessNames={'api-revision':'Revisão da API','database':'Conexão ao banco','schema':'Schema do banco',
    'maintenance':'Identidade da manutenção','executor-acknowledgements':'Checkpoints dos executores'};
  function componentLabel(id){return workerLabels[id]||(id==='console-detailed-export'?ui('Exportador'):null)}
  const confirmComponent=component=>flow('confirm','Confirmar {{component}}',{component});
  function runtimeRows(){
    const evidence=last?.runtime_progress,steps=Array.isArray(evidence?.steps)?evidence.steps:null;
    if(!steps){
      if(!record?.full_update)return [];
      return ['database-startup','api-startup','workers-startup',...Object.keys(workerLabels).map(name=>'heartbeat:'+name)]
        .map(id=>({label:runtimeNames[id]||confirmComponent(componentLabel(id.slice(10))),status:'Sem confirmação'}));
    }
    return steps.flatMap(step=>{
      if(!step||typeof step!=='object')return [];
      const component=typeof step.id==='string'&&step.id.startsWith('heartbeat:')?componentLabel(step.id.slice(10)):null;
      const label=runtimeNames[step.id]||(component?confirmComponent(component):null);
      if(!label)return [];
      const terminal=['SUCCEEDED','FAILED','ROLLED_BACK'].includes(last?.state);
      const status=terminal&&['RUNNING','PENDING'].includes(step.state)?'Não confirmado':({PENDING:'Aguardando',RUNNING:'Em andamento',SUCCEEDED:'Concluído',FAILED:'Falhou'}[step.state]||'Sem dados');
      return [{label,status,time:terminal&&step.state==='RUNNING'?null:stepDuration(step)}];
    });
  }
  function readinessRows(){
    const checks=Array.isArray(last?.readiness_checks)?last.readiness_checks.filter(item=>item&&typeof item==='object'):[];
    const ids=['api-revision','database','schema','maintenance','executor-acknowledgements',
      ...Object.keys(workerLabels).map(name=>'heartbeat:'+name)];
    if(checks.some(check=>check.id==='heartbeat:console-detailed-export')||(Array.isArray(last?.runtime_progress?.steps)&&last.runtime_progress.steps.some(step=>step?.id==='heartbeat:console-detailed-export')))
      ids.push('heartbeat:console-detailed-export');
    return ids.map(id=>{
      const check=checks.find(item=>item.id===id),component=id.startsWith('heartbeat:')?componentLabel(id.slice(10)):null;
      const label=readinessNames[id]||(component?flow('available','Disponibilidade {{component}}',{component}):null);
      const elapsed=Number.isSafeInteger(check?.elapsed_ms)&&check.elapsed_ms>=0?`${check.elapsed_ms.toLocaleString(locale())} ms`:'';
      return {label,status:check?.state==='CONFIRMED'?'Confirmado':check?.state==='WAITING'?'Aguardando':'Sem confirmação',time:elapsed};
    });
  }
  function renderSidePanel(reconnecting=false){
    if(!overlay)return;
    const interrupted=interruptedStates.includes(last?.state);
    let phase=interrupted?record?.last_active_phase:last?.state;
    if(interrupted&&!phase){
      for(const [index,name] of [[4,'VERIFYING'],[3,'DEPLOYING'],[2,'BACKING_UP'],[1,'DRAINING'],[0,'VALIDATING']])
        if(last?.step_times?.[String(index)]?.started_at){phase=name;break}
    }
    const panel=overlay.querySelector('.checkpoint-panel'),isDrain=phase==='DRAINING';
    panel.setAttribute('aria-label',ui('Detalhes da etapa atual'));
    if(panel.dataset.phase!==phase){panel.dataset.phase=phase;panel.scrollTop=0}
    const note=panel.querySelector('[data-checkpoint-note]'),list=panel.querySelector('[data-checkpoint-list]'),help=panel.querySelector('[data-checkpoint-help]'),detail=panel.querySelector('[data-step-details]');
    note.hidden=!isDrain;list.hidden=!isDrain;help.hidden=!isDrain;detail.hidden=isDrain;panel.querySelector('.checkpoint-columns').hidden=!isDrain;
    panel.querySelector('[data-update-blockers]').hidden=!isDrain;
    if(isDrain){
      panel.querySelector('[data-step-title]').textContent=ui(interrupted?'Atualização interrompida':'Repouso dos executores');
      help.textContent=ui('Retido significa em checkpoint seguro, não necessariamente parado. Outras operações também podem impedir o avanço.');
      panel.querySelectorAll('.checkpoint-columns span').forEach((node,index)=>{node.textContent=ui(['Item','Dados','Tempo'][index])});
      renderCheckpoints(reconnecting||interrupted);return;
    }
    const headings={VALIDATING:'Validação da atualização',BACKING_UP:'Backup PostgreSQL',DEPLOYING:'Instalação da revisão',RESTARTING:'Reinício da plataforma',VERIFYING:'Validação da plataforma',SUCCEEDED:'Validação da plataforma',FAILED:'Atualização interrompida',REJECTED:'Atualização interrompida',ROLLED_BACK:'Atualização revertida'};
    panel.querySelector('[data-step-title]').textContent=ui(headings[last?.state]||'Etapa atual');
    detail.replaceChildren();
    const line=document.createElement('p');
    if(reconnecting)line.textContent=ui('Reconectando; detalhes atuais indisponíveis.');
    else if(phase==='BACKING_UP'){
      const backup=backupSnapshot?.backup;
      line.textContent=backup?(backupStates[backup.state]||'Estado do backup indisponível'):(backupUnavailable?'Detalhes do backup indisponíveis.':'Aguardando início ou dados do backup.');
      line.textContent=ui(line.textContent);
      if(interrupted)line.textContent=copy('interruptedBackup','Interrompido; último estado observado: {{status}}',{status:line.textContent});
      if(backup?.started_at&&!interrupted){const elapsed=Math.max(0,Math.floor((serverTime(backupSnapshot,backupReceivedAt)-Date.parse(backup.started_at))/1000));
        if(Number.isFinite(elapsed))line.textContent+=` · ${Math.floor(elapsed/60)}min ${elapsed%60}s`;}
      if(backup?.state==='PREPARING'&&Number.isSafeInteger(backupSnapshot?.current_copy_bytes)&&backupSnapshot.current_copy_bytes>=0)
        line.textContent+=' · '+flow('processed','{{size}} processados na tabela atual (não é o tamanho do dump)',{size:backupBytes(backupSnapshot.current_copy_bytes)});
      if(Number.isSafeInteger(backup?.size_bytes)&&backup.size_bytes>=0)
        line.textContent+=' · '+flow('verified','{{size}} verificados',{size:backupBytes(backup.size_bytes)});
      if(Array.isArray(backupSnapshot?.stages)){
        const dump=backupSnapshot?.dump_size,terminal=interrupted||['FAILED','SUCCEEDED'].includes(backup?.state);
        const minimumStage=({UPLOADING:3,VERIFYING:3,VERIFIED:3})[backup?.state]||0;
        const rows=backupSnapshot.stages.flatMap(stage=>{
          if(!stage||typeof stage!=='object')return [];
          const label=backupHostNames[stage.id];if(!label)return [];
          const index=['backup-space','backup-dump','backup-catalog','backup-upload-verify','backup-finalize'].indexOf(stage.id);
          const unconfirmed=(terminal&&['RUNNING','PENDING'].includes(stage.state))||(index<minimumStage&&['RUNNING','PENDING'].includes(stage.state));
          const status=unconfirmed?'Não confirmado'
            :({PENDING:'Aguardando',RUNNING:'Em andamento',SUCCEEDED:'Concluído',FAILED:'Falhou'}[stage.state]||'Sem dados');
          const row={label,status,time:unconfirmed?null:stepDuration(stage,serverTime(backupSnapshot,backupReceivedAt))};
          if(stage.id==='backup-dump'&&Number.isSafeInteger(dump?.size_bytes)&&dump.size_bytes>=0)
            row.data=dumpData(dump);
          if(stage.id==='backup-upload-verify'&&dump?.complete&&Number.isSafeInteger(dump.size_bytes)&&dump.size_bytes>=0){
            uploadData(row,dump);
          }
          return [row];
        });
        detail.append(phaseTable(rows));
        const caveat=document.createElement('small');caveat.textContent=ui('Últimos registros do processo de backup; podem estar desatualizados.');detail.append(caveat);
      }else{
        const phaseIndex=backupPhases.findIndex(([key])=>key===backup?.state),completed=backup?.state==='SUCCEEDED';
        const rows=[];
        for(const [index,[key,label]] of backupPhases.entries()){
          const observation=record?.backup_observations?.[key];
          const status=completed||phaseIndex>index?'Concluído':interrupted?'Não confirmado':phaseIndex===index?'Em andamento':backup?.state==='FAILED'?'Não confirmado':backupUnavailable?'Sem dados':'Aguardando';
          const row={label,status,data:'',time:'',observed:true};
          const dump=backupSnapshot?.dump_size;
          if(key==='PREPARING'&&Number.isSafeInteger(dump?.size_bytes)&&dump.size_bytes>=0)
            row.data=dumpData(dump);
          if(key==='UPLOADING'&&phaseIndex>=1&&dump?.complete&&Number.isSafeInteger(dump.size_bytes)&&dump.size_bytes>=0)
            uploadData(row,dump);
          if(observation&&(!interrupted||observation.end)&&Number.isFinite(observation.start)&&Number.isFinite(observation.end||Date.now())){
            const elapsed=Math.max(0,Math.floor(((observation.end||Date.now())-observation.start)/1000));
            row.time=`${Math.floor(elapsed/60)}min ${elapsed%60}s`;
          }
          rows.push(row);
        }
        detail.append(phaseTable(rows));
        const caveat=document.createElement('small');caveat.textContent='Tempos observados pela tela; podem começar após o início real.';detail.append(caveat);
      }
    }else {
      line.textContent=({CHECKOUT:'Preparando a revisão aprovada.',BUILD_IMAGE:'Construindo a imagem da revisão.',DATABASE_MIGRATION:'Aplicando migrações aprovadas do banco.',FINAL_CHECK:'Conferindo repouso antes do reinício.',RESTART:'Reinício solicitado; conexão poderá ser interrompida.',VALIDATE:'Iniciando e validando a plataforma.',VALIDATE_COMPONENT:'Substituindo e validando o componente atualizado.'}[last?.detail_code])||({VALIDATING:'Verificando revisão e requisitos de manutenção.',DEPLOYING:'Preparando a revisão, imagem e migrações aprovadas.',RESTARTING:'Reinício solicitado; conexão poderá ser interrompida.',VERIFYING:'Aguardando validação da API, banco e executores.',SUCCEEDED:'Aguardando confirmação para acesso.',FAILED:'Verifique o diagnóstico antes de prosseguir.',REJECTED:'A atualização não foi aplicada.',ROLLED_BACK:'A revisão anterior foi restaurada.'}[last?.state])||'Aguardando dados da etapa.';
      const labels={VALIDATING:'Validar revisão e manutenção',DEPLOYING:'Instalar revisão',RESTARTING:'Reiniciar plataforma',VERIFYING:last?.detail_code==='VALIDATE_COMPONENT'?'Validar componente':'Validar plataforma'};
      if(phase==='VALIDATING'&&!reconnecting){
        detail.append(phaseTable(hostDetailRows([['VALIDATE_FETCH','Buscar revisão'],['VALIDATE_REFERENCE','Localizar revisão'],
          ['VALIDATE_ANCESTRY','Verificar histórico'],['VALIDATE_AUTHORIZATION','Validar autorização']],last?.detail_times||{})));
        if(!last?.detail_times||!Object.keys(last.detail_times).length){
          const caveat=document.createElement('small');caveat.textContent='Etapas previstas; o processo ainda não informou detalhes.';detail.append(caveat);
        }
      }else if(phase==='DEPLOYING'&&!reconnecting){
        detail.append(phaseTable(deploymentRows()));
        const caveat=document.createElement('small');caveat.textContent=last?.detail_times&&Object.keys(last.detail_times).length?'Tempos registrados pelo processo de atualização.':record?.full_update?'Tempos observados pela tela; etapas não observadas não são confirmadas.':'Outras etapas dependem da estratégia e serão exibidas quando identificadas.';detail.append(caveat);
      }else if(!reconnecting&&['VERIFYING','SUCCEEDED'].includes(phase)&&(runtimeRows().length||readinessRows().length)){
        const rows=[...runtimeRows(),...readinessRows()];detail.append(phaseTable(rows));
        const caveat=document.createElement('small');caveat.textContent='Últimos registros do host podem estar desatualizados; provas de acesso são verificadas separadamente.';detail.append(caveat);
      }else if(labels[last?.state]){
        const index={VALIDATING:0,DEPLOYING:3,RESTARTING:4,VERIFYING:4}[last.state];
        const time=stepDuration(last?.step_times?.[String(index)]);
        detail.append(phaseTable([{label:labels[last.state],status:reconnecting?'Sem confirmação':'Em andamento',data:'',time}]));
      }
    }
    line.textContent=ui(line.textContent);
    for(const note of detail.querySelectorAll('small'))note.textContent=ui(note.textContent);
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
      info.setAttribute('aria-label',`${label}: ${ui(workerDescriptions[name])}`);
      info.className='checkpoint-info';info.dataset.worker=name;info.setAttribute('aria-expanded',String(expanded.has(name)));
      const description=document.createElement('span');description.className='checkpoint-description';
      description.textContent=ui(workerDescriptions[name]);description.hidden=!expanded.has(name);
      info.addEventListener('click',()=>{description.hidden=!description.hidden;info.setAttribute('aria-expanded',String(!description.hidden))});
      title.append(info,document.createTextNode(' '+label),description);
      const status={HELD:'Retido',WORKING:'Ocupado',WAITING:'Aguardando',UNKNOWN:'Sem dados'}[state]||'Sem dados';
      value.textContent=ui(status);
      value.className=state==='HELD'?'checkpoint-held':'checkpoint-waiting';
      value.dataset.tone=statusTone(status);
      const elapsed=document.createElement('span'),observation=record?.checkpoint_observations?.[name];
      elapsed.textContent='—';describe(elapsed,'Tempo individual não informado pelo servidor');
      if(!reconnecting&&state!=='UNKNOWN'&&observation?.state===state&&Number.isFinite(observation.start)){
        const seconds=Math.max(0,Math.floor((Date.now()-observation.start)/1000));
        elapsed.textContent=`${Math.floor(seconds/60)}min ${seconds%60}s`;describe(elapsed,'Tempo desde que a tela observou este estado');
      }
      li.append(title,value,elapsed);list.append(li);
    }
    if(focused)list.querySelector(`.checkpoint-info[data-worker="${focused}"]`)?.focus({preventScroll:true});
    const block=overlay.querySelector('[data-update-blockers]');
    const entries=checkpointSnapshot?.blockers;
    block.replaceChildren();
    if(!reconnecting&&Array.isArray(entries)&&entries.length){
      const title=document.createElement('strong');
      title.textContent=flow('blockers','Impedimentos (até 5 por tipo)');
      block.append(title);
      const labels={task:flow('task','Tarefa'),lease:flow('lease','Reserva'),
        discovery:'Discovery',operation:flow('operation','Operação local em andamento')};
      for(const entry of entries){
        if(!entry||!Object.hasOwn(labels,entry.category))continue;
        const line=document.createElement('div');
        line.textContent=labels[entry.category]+(entry.id?' #'+entry.id:'')+
          (entry.wave?' · Wave #'+entry.wave:'')+
          (entry.expired?' · '+flow('expired','Reserva vencida'):'');
        block.append(line);
      }
    }
    note.textContent=checkpointSnapshot&&!reconnecting
      ?copy('checkpointTime','Consulta de {{time}}.',{time:new Date(checkpointSnapshot.observed_at).toLocaleTimeString(locale())})
      :ui('Estado indisponível ou ainda não consultado.');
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
      checkpointSnapshot=snapshot;observeCheckpoints(snapshot);
    }catch(_){if(generation===epoch&&last?.state===phase){checkpointSnapshot=null;record.checkpoint_observations={};persist()}}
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
      backupSnapshot=snapshot;backupReceivedAt=performance.now();backupUnavailable=false;if(snapshot.backup)observeBackupState(snapshot.backup.state);
    }catch(_){if(generation===epoch&&last?.state==='BACKING_UP'){backupSnapshot=null;backupUnavailable=true}}
    finally{clearTimeout(timeout);backupPending=false;if(generation===epoch)renderSidePanel(checkpointReconnecting)}
  }
  const messages={VALIDATING:'Validando a revisão e a manutenção.',DRAINING:'Aguardando checkpoints seguros dos executores.',BACKING_UP:'Criando backup do PostgreSQL.',DEPLOYING:'Instalando a revisão aprovada.',RESTARTING:'Reiniciando a plataforma. Aguarde nesta tela.',VERIFYING:'Validando API, banco de dados e executores.'};
  async function login(){
    if(!last?.safe_to_login||proofs<2||!terminalStates.includes(last?.state))return;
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
      last=data;lastReceivedAt=performance.now();
      if(['VALIDATING','DRAINING','BACKING_UP','DEPLOYING','RESTARTING','VERIFYING'].includes(data.state))record.last_active_phase=data.state;
      observeDeployment(data);
      if(previousPhase!==data.state){
        const preserveInterrupted=interruptedStates.includes(data.state);
        if(!preserveInterrupted||previousPhase!=='DRAINING')checkpointSnapshot=null;
        if(!preserveInterrupted||previousPhase!=='BACKING_UP')backupSnapshot=null;
        checkpointLastAttempt=0;backupLastAttempt=0;backupUnavailable=false;
      }
      if(data.state==='DRAINING')void pollCheckpoints();
      if(data.state==='BACKING_UP')void pollBackup();
      const terminal=terminalStates.includes(data.state);
      let authenticated=false;
      let validProof=terminal&&data.safe_to_login===true&&(data.state==='SUCCEEDED'
        ?data.ready===true&&data.revision===record.revision:data.ready===false);
      if(validProof){
        const auth=await nativeFetch('/api/auth/me',{cache:'no-store',signal:controller.signal});
        validProof=auth.ok||auth.status===401;
        authenticated=auth.ok;
        if(generation!==epoch||!active())return;
      }
      const identity=JSON.stringify([data.request_id,data.expected_revision,data.revision,data.state,data.ready]);
      proofs=validProof?(proofIdentity===identity?proofs+1:1):0;
      proofIdentity=validProof?identity:null;
      if(proofs>=2){
        if(data.state==='CANCELLED'){
          // No restart took place. Drop the old workflow, then reload the
          // console to reconnect readers closed when the update began.
          const destination=authenticated&&location.pathname!=='/login'
            ?location.pathname+location.search+location.hash:'/login';
          rejectUnsent();
          location.replace(destination);
          return;
        }
        draw(data.ready?'Atualização concluída e plataforma validada. Encaminhando para o login…'
          :'A atualização foi interrompida ou não foi concluída. A plataforma foi validada para acesso e a manutenção permanece ativa. Encaminhando para o login…');
        await login();return;
      }
      draw(interruptedStates.includes(data.state)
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
    ++epoch;clearTimeout(timer);proofs=0;proofIdentity=null;cancelInFlight=false;last=null;lastReceivedAt=null;checkpointSnapshot=null;checkpointLastAttempt=0;backupSnapshot=null;backupReceivedAt=null;backupLastAttempt=0;backupUnavailable=false;record={...value,phase:'WAITING'};persist();
    lastMessage='';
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
  document.addEventListener('raijin:language-changed',()=>{if(active())draw(lastMessage,{reconnecting:checkpointReconnecting})});
  document.addEventListener('DOMContentLoaded',()=>{
    void window.raijinI18nReady?.then(()=>{
      if(active())draw(lastMessage,{reconnecting:checkpointReconnecting});
    });
  },{once:true});
  document.addEventListener('keydown',event=>{if(active()&&(event.key==='Escape'||event.key==='Tab'&&!overlay?.contains(event.target))){event.preventDefault();event.stopImmediatePropagation();overlay?.focus()}},true);
  record=read();
  if(!valid(record)){const id=sessionStorage.getItem(legacyKey);record=/^[a-f0-9]{32}$/.test(id||'')?{request_id:id,revision:null}:null}
  if(active()){
    const resume=()=>{draw('Recuperando o acompanhamento da atualização…');void probe()};
    if(document.body)resume();else document.addEventListener('DOMContentLoaded',resume,{once:true});
  }
})();
