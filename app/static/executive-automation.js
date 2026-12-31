(() => {
  'use strict';
  const root='/api/admin/executive-automation', intents=new Map();
  let modal,form,secret,notice,summary,table,pages,previewText,cfg=null,epoch=0,pending=false,timer=null,cursor=-1,dirty=false,changed=false,readId=0,reader=null;
  let previewTimer=null,previewReader=null,previewId=0,draftValid=false;
  const el=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=String(text);if(cls)n.className=cls;return n};
  const shown=()=>modal&&!modal.classList.contains('hidden');
  const fields=()=>Object.fromEntries([...form.elements].filter(n=>n.name).map(n=>[n.name,n]));
  const copy=(key,values)=>window.t('executiveAutomation.'+key,values);
  const count=value=>Number.isSafeInteger(value)?value.toLocaleString(raijinLocale()):'—';
  const status=value=>['WAITING','READY','FAILED','PENDING','UPLOADING','SUCCEEDED','SUPERSEDED',
    'VERIFY_OVERWRITE','ENUMERATING','LIMIT_REACHED','DISPATCHED','COALESCED'].includes(value)?copy(value):value||'—';
  const stamp=(value,zone)=>{
    const date=new Date(value);
    if(!value||!Number.isFinite(date.getTime()))return '—';
    try{return date.toLocaleString(raijinLocale(),zone?{timeZone:zone}:{})}
    catch(_){return copy('utc',{date:date.toLocaleString(raijinLocale(),{timeZone:'UTC'})})}
  };
  const dates=(values,zone)=>values.map(v=>stamp(v,zone)).join(' · ')||'—';
  // Use text-only bindings so a locale change cannot reset a draft or replay a request.
  const bindings=new WeakMap();
  function bind(node,render){
    window.raijinExplicitLocale?.(node);
    const update=()=>{node.textContent=typeof render==='function'?render():copy(render)};
    bindings.set(node,update);
    node.dataset.reportText='';
    update();
    return node;
  }
  const label=(tag,render,cls)=>bind(el(tag,undefined,cls),render);
  function localize(){
    document.querySelectorAll('[data-report-text]').forEach(node=>bindings.get(node)?.());
  }
  document.addEventListener('raijin:language-changed',localize);
  window.raijinI18nReady?.then(localize);
  function problem(error,preview=false){
    if(error.invalidResponse)return copy('invalid');
    if(error.status===403)return window.t('executiveCsv.permission');
    const code=/^[A-Z][A-Z0-9_]{1,79}$/.test(error.code)?error.code:'';
    const key=code==='AUTOMATION_CONFIG_CHANGED'?'changed':code.startsWith('PAR_')?'parError':
      code.startsWith('CRON_')||code==='TIMEZONE_INVALID'||(preview&&!code&&!error.status&&!(error instanceof TypeError))?'cronError':'retryLater';
    return copy(key)+(code?' ('+code+')':'');
  }
  let noticeKey='';
  function notify(key,error){
    noticeKey=key;
    bind(notice,()=>key?copy(key,error?{details:problem(error)}:undefined):'');
  }
  function schedule(){clearTimeout(timer);if(shown())timer=setTimeout(()=>{if(pending||document.hidden)schedule();else load(false)},10_000)}
  function close(){epoch++;reader?.abort();previewReader?.abort();clearTimeout(timer);clearTimeout(previewTimer);secret.value='';if(window.closeModal)window.closeModal('#executive-automation-modal');else modal.classList.add('hidden')}
  async function confirm(key){
    const token=epoch,render=()=>({message:copy(key),confirmLabel:window.t('Confirmar')});
    const approved=window.confirmLocalizedAction?await window.confirmLocalizedAction(render,key==='forget'):
      window.ask?await window.ask(copy(key)):window.confirm(copy(key));
    return approved&&token===epoch&&shown();
  }
  function ensure(){
    if(modal)return;
    modal=el('section',undefined,'modal hidden');modal.id='executive-automation-modal';modal.setAttribute('role','dialog');modal.setAttribute('aria-modal','true');modal.setAttribute('aria-labelledby','executive-automation-title');
    const panel=el('div',undefined,'modal-panel wide');panel.style.maxHeight='calc(100vh - 2rem)';panel.style.overflow='auto';
    const title=label('h2','title');title.id='executive-automation-title';panel.append(title);
    panel.append(label('h3','heading'));
    panel.append(label('p','hint','hint'));
    summary=el('p');summary.id='executive-automation-state';panel.append(summary);
    form=el('form');form.id='executive-automation-settings';
    form.style.display='grid';form.style.gridTemplateColumns='repeat(auto-fit,minmax(180px,1fr))';form.style.gap='.7rem';
    for(const [name,type,value] of [['enabled','checkbox',''],['cron','text','0 * * * *'],['timezone','text','America/Sao_Paulo'],['prefix','text','raijin'],['include_archived','checkbox','']]){
      const wrap=el('label',undefined,'field'),input=el('input');input.name=name;input.type=type;
      if(type!=='checkbox'){input.required=true;input.value=value;input.maxLength=name==='prefix'?512:name==='cron'?160:80}
      wrap.append(label('span',name),input);form.append(wrap);
    }
    const save=label('button','save');save.type='submit';form.append(save);panel.append(form);
    previewText=el('p',undefined,'hint');previewText.id='executive-automation-preview';previewText.setAttribute('role','status');panel.append(previewText);
    form.addEventListener('input',event=>{dirty=true;if(['cron','timezone'].includes(event.target.name))queuePreview();controls()});
    form.addEventListener('submit',event=>{event.preventDefault();if(!cfg||changed||pending||!draftValid||!form.reportValidity())return;const f=fields();
      command('/settings',{revision:cfg.revision,enabled:f.enabled.checked,cron:f.cron.value,timezone:f.timezone.value,prefix:f.prefix.value,include_archived:f.include_archived.checked});
    });
    const parForm=el('form');parForm.id='executive-automation-par-form';parForm.className='row';
    const parLabel=el('label',undefined,'field');parLabel.append(label('span','par'));
    secret=el('input');secret.type='password';secret.autocomplete='off';secret.required=true;secret.maxLength=3500;secret.name='par_url';parLabel.append(secret);
    const savePar=label('button','savePar');savePar.type='submit';parForm.append(parLabel,savePar);panel.append(parForm);
    parForm.addEventListener('submit',async event=>{event.preventDefault();if(!cfg||pending||!parForm.reportValidity())return;
      if(cfg.par_configured&&!await confirm('replace'))return;
      const value=secret.value;secret.value='';await command('/par',{revision:cfg.revision,par_url:value,confirm_replace:cfg.par_configured});
    });
    const actions=el('div',undefined,'row');panel.append(actions);
    for(const [id,handler] of [
      ['refresh',async()=>{if(dirty&&!await confirm('discard'))return;cursor=-1;await load(true)}],
      ['run',()=>intent('/run')],
      ['test',async()=>{if(await confirm('probe'))await intent('/test',{confirm_write:true})}],
      ['remove',async()=>{if(await confirm('forget'))await command('/par/remove',{revision:cfg.revision,confirm:true})}]
    ]){const button=label('button',id,'secondary');button.type='button';button.dataset.action=id;button.addEventListener('click',handler);actions.append(button)}
    notice=el('p',undefined,'hint');notice.id='executive-automation-message';notice.setAttribute('role','status');panel.append(notice);
    table=el('div',undefined,'report-content');table.style.overflowX='auto';pages=el('div',undefined,'row');panel.append(table,pages);
    const footer=el('div',undefined,'row');footer.style.justifyContent='flex-end';const done=label('button',()=>window.t('csvExport.close'),'secondary modal-close');done.type='button';done.addEventListener('click',close);footer.append(done);panel.append(footer);modal.append(panel);document.body.append(modal);
    modal.addEventListener('click',e=>{if(e.target===modal)close()});
    new MutationObserver(()=>{if(!shown()){epoch++;reader?.abort();previewReader?.abort();clearTimeout(timer);clearTimeout(previewTimer);secret.value=''}}).observe(modal,{attributes:true,attributeFilter:['class']});
    document.addEventListener('keydown',event=>{if(event.key==='Escape'&&shown()&&!document.querySelector('#confirm-modal:not(.hidden)'))close()});
    controls();
  }
  function controls(){
    if(!modal)return;
    modal.querySelectorAll('button,input').forEach(n=>{if(n.classList.contains('modal-close'))return;n.disabled=pending||!cfg});
    if(cfg){
      fields().enabled.disabled=pending||(!cfg.par_configured&&!fields().enabled.checked);
      form.querySelector('button').disabled=pending||changed||!draftValid;
      for(const action of ['run','test','remove'])modal.querySelector('[data-action="'+action+'"]').disabled=pending||!cfg.par_configured||changed;
      for(const action of ['run','test'])modal.querySelector('[data-action="'+action+'"]').disabled=pending||!cfg.par_configured||changed||dirty;
    }
    // A failed first GET must leave a way to retry without enabling mutations.
    modal.querySelector('[data-action="refresh"]').disabled=pending;
  }
  async function call(path,options={}){
    if(!window.api)throw Error('Console API unavailable.');
    return window.api(root+path,options);
  }
  function queuePreview(){
    clearTimeout(previewTimer);previewReader?.abort();draftValid=false;
    bind(previewText,'checking');
    previewTimer=setTimeout(previewDraft,350);
  }
  async function readSchedule(expression,zone,signal,target,owner,discovery=false){
    const done=window.RaijinPanelReads.progress(target,signal);
    try{
      const path=root+'/preview?'+new URLSearchParams({cron:expression,timezone:zone,...(discovery?{discovery:true}:{})});
      const data=await window.RaijinPanelReads.fetchLong(path,{
        signal,visible:()=>!owner.classList.contains('hidden'),visibilityTarget:owner});
      if(data?.timezone!==zone||!Array.isArray(data.next_occurrences)||!data.next_occurrences.length
          ||data.next_occurrences.some(value=>typeof value!=='string'||!Number.isFinite(Date.parse(value))))
        throw Object.assign(new Error('Invalid schedule response'),{invalidResponse:true});
      return data.next_occurrences;
    }finally{done()}
  }
  async function previewDraft(){
    if(!shown()||!cfg)return;
    const token=epoch,read=++previewId,f=fields(),zone=f.timezone.value;
    const controller=new AbortController();previewReader=controller;
    try{
      const occurrences=await readSchedule(f.cron.value,zone,controller.signal,previewText,modal);
      if(token!==epoch||read!==previewId||controller.signal.aborted||!shown())return;
      draftValid=true;bind(previewText,()=>copy('draft',{dates:dates(occurrences,zone)}));
    }catch(error){if(token===epoch&&read===previewId&&!controller.signal.aborted&&shown()){draftValid=false;bind(previewText,()=>copy('draftError',{details:problem(error,true)}))}}
    finally{if(token===epoch&&read===previewId&&!controller.signal.aborted&&shown())controls()}
  }
  async function load(reset=false,preserveDraft=false){
    const token=epoch,read=++readId;clearTimeout(timer);reader?.abort();const controller=new AbortController();reader=controller;
    const done=window.RaijinPanelReads.progress(summary,controller.signal);
    try{
      const data=await window.RaijinPanelReads.fetchLong(root+(cursor<0?'':'?after='+cursor),
        {signal:controller.signal,visible:shown,visibilityTarget:modal});
      if(token!==epoch||read!==readId||controller.signal.aborted||!shown())return;
      const current=data?.config;
      if(!Array.isArray(data?.items)||!Array.isArray(current?.next_occurrences))
        throw Object.assign(new Error('Invalid schedule response'),{invalidResponse:true});
      if(reset||!cfg){
        const keep=preserveDraft&&dirty;cfg=current;changed=false;
        if(!keep){
          dirty=false;draftValid=true;previewReader?.abort();clearTimeout(previewTimer);
          const f=fields();
          for(const name of Object.keys(f)){
            if(f[name].type==='checkbox')f[name].checked=Boolean(cfg[name]);
            else f[name].value=cfg[name];
          }
          bind(previewText,()=>copy('savedDates',{dates:dates(current.next_occurrences,current.timezone)}));
        }
      }
      else changed=data.config.revision!==cfg.revision;
      bind(summary,()=>{
        const line=copy('summary',{status:copy(current.effective_enabled?'active':current.enabled?'blocked':'disabled'),
          par:copy(current.par_configured?'yes':'no'),zone:current.timezone,
          last:stamp(current.last_scheduled_at,current.timezone),dates:dates(current.next_occurrences,current.timezone)});
        return !data.cycle?line:line+' · '+copy(data.cycle.enumerated===1?'single':'batch',
          {state:status(data.cycle.state),total:count(data.cycle.enumerated)});
      });
      if(changed)notify('changed');
      else if(['loading','failed','changed'].includes(noticeKey))notify('');
      const rows=el('table'),head=el('thead'),hr=el('tr');
      for(const key of ['project','generation','upload','last','diagnostics'])hr.append(label('th',key));
      head.append(hr);rows.append(head);
      const body=el('tbody'),when=value=>stamp(value,current.timezone);
      for(const item of data.items){
        const tr=el('tr');
        tr.append(
          label('td',()=>(item.project_id===0?copy('access'):item.project_removed?copy('removed'):item.project_name)+' · '+(item.filename||copy('missing'))),
          label('td',()=>status(item.generation_state)),
          label('td',()=>copy('attempt',{state:status(item.state),attempt:count(item.attempts),
            duration:count(item.duration_seconds),date:when(item.updated_at)})),
          label('td',()=>{
            const dates=when(item.last_success_at)+' / '+when(item.last_data_as_of);
            return item.last_success_at&&item.last_config_revision!==current.revision?copy('older',{dates}):dates;
          }),
          label('td',()=>[item.error_code,item.http_status?'HTTP '+item.http_status:'',
            item.request_id?'Request ID: '+item.request_id:'',
            ['PENDING','WAITING'].includes(item.state)?copy('retry',{date:when(item.available_at)}):''].filter(Boolean).join(' · ')||'—')
        );
        body.append(tr);
      }
      if(!data.items.length){const tr=el('tr'),td=label('td','empty');td.colSpan=5;tr.append(td);body.append(tr)}rows.append(body);table.replaceChildren(rows);pages.replaceChildren();
      if(cursor>=0){const first=label('button','first','secondary');first.addEventListener('click',()=>{cursor=-1;load(false)});pages.append(first)}
      if(data.next_cursor!==null){const next=label('button','next','secondary');next.addEventListener('click',()=>{cursor=data.next_cursor;load(false)});pages.append(next)}
    }catch(error){if(token===epoch&&read===readId&&!controller.signal.aborted&&shown())notify('failed',error)}
    finally{done();if(token===epoch&&read===readId&&!controller.signal.aborted&&shown()){controls();schedule()}}
  }
  async function command(path,body){
    if(pending||!cfg||!shown())return false;
    const token=epoch;pending=true;controls();notify('sending');
    try{
      await call(path,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)});
      if(token===epoch&&shown()){notify('sent');await load(true,path!=='/settings')}
      return true;
    }catch(error){if(token===epoch&&shown())notify('uncertain',error);return false}
    finally{pending=false;if(shown())controls()}
  }
  async function intent(path,extra={}){
    if(!cfg||pending)return;
    if(!intents.has(path))intents.set(path,crypto.randomUUID().replaceAll('-',''));
    if(await command(path,{revision:cfg.revision,request_key:intents.get(path),...extra}))intents.delete(path);
  }
  async function open(){
    if(!['OPERATOR','ADMIN'].includes(window.raijinConsoleRole))return;
    ensure();epoch++;clearTimeout(timer);clearTimeout(previewTimer);previewReader?.abort();cursor=-1;cfg=null;dirty=false;changed=false;draftValid=false;controls();
    notify('loading');if(window.openModal)window.openModal('#executive-automation-modal');else modal.classList.remove('hidden');
    await load(true);
  }
  const menu=document.querySelector('#settings-menu-options');
  if(menu){const button=el('button',undefined);button.type='button';button.setAttribute('role','menuitem');button.dataset.requiredRole='OPERATOR';button.dataset.executiveAutomation='';
    button.dataset.hideWhenDenied='';const role=()=>{const allowed=['OPERATOR','ADMIN'].includes(window.raijinConsoleRole);button.classList.toggle('hidden',!allowed);button.disabled=!allowed};role();document.addEventListener('raijin:auth-ready',role);
    button.append(el('span','◷','settings-menu-icon'),label('strong','menu'),label('small','subtitle'));button.addEventListener('click',()=>{window.closeSettingsMenu?.();if(window.RaijinExecutiveReports)window.RaijinExecutiveReports.open();else open()});menu.append(button)}
  window.RaijinExecutiveAutomation={open,close,readSchedule};
})();
