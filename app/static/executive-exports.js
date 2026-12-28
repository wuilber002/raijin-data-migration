(() => {
  'use strict';
  const root='/api/executive-exports', ids=/^[0-9a-f]{32}$/;
  const active=new Set(['QUEUED','WAITING']);
  const copy=(key,values)=>window.t('executiveCsv.'+key,values);
  const labels={QUEUED:'executiveCsv.queued',WAITING:'executiveCsv.waiting',READY:'csvExport.READY',
    FAILED:'csvExport.FAILED',CANCELLED:'csvExport.CANCELLED',EXPIRED:'executiveCsv.expired'};
  const reasons=code=>{
    const known=/^EXECUTIVE_[A-Z_]+$/.test(code);
    const label=known?copy(code):'';
    return known&&label!=='executiveCsv.'+code?label:copy('fallback')+(known?' '+code:'');
  };
  const date=value=>{
    const stamp=new Date(value);
    return Number.isFinite(stamp.getTime())?stamp.toLocaleString(raijinLocale()):'—';
  };
  const number=value=>Number.isSafeInteger(value)?value.toLocaleString(raijinLocale()):'—';
  const failure=(error,key)=>()=>{
    const details=error.status===403?copy('permission'):error.code?reasons(error.code):copy(error.exportKey||'lost');
    return copy(key,{details});
  };
  // Only text leaves are bound: policy inputs may have unsaved edits.
  function bind(element,render){
    window.raijinExplicitLocale?.(element);
    element.localizeExecutiveText=()=>{element.textContent=typeof render==='function'?render():copy(render)};
    element.dataset.executiveText='';
    element.localizeExecutiveText();
    return element;
  }
  const text=(tag,render,cls)=>bind(node(tag,undefined,cls),render);
  function localize(){
    modal?.querySelectorAll('[data-executive-text]').forEach(element=>element.localizeExecutiveText());
  }
  document.addEventListener('raijin:language-changed',localize);
  window.raijinI18nReady?.then(localize);
  const intents=new Map();
  let modal,content,message,createButton,refreshButton,policyHint,policyForm,ageInput,autoInput,policyButton,
    project=0,epoch=0,timer=null,pending=false,returnFocus=null,reads=null;
  const node=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=String(text);if(cls)n.className=cls;return n};
  const shown=()=>modal&&!modal.classList.contains('hidden');
  const path=()=>`/api/migration-projects/${project}/executive-exports`;
  function stop(){clearTimeout(timer);timer=null}
  function close(){
    stop();epoch++;pending=false;reads?.abort();reads=null;
    if(modal){if(window.closeModal)window.closeModal('#executive-exports-modal');else modal.classList.add('hidden')}
    returnFocus?.focus?.();
  }
  function ensure(){
    if(modal)return;
    modal=node('div',undefined,'modal hidden');modal.id='executive-exports-modal';modal.setAttribute('role','dialog');modal.setAttribute('aria-modal','true');modal.setAttribute('aria-labelledby','executive-exports-title');
    const panel=node('div',undefined,'modal-panel wide'),header=node('div',undefined,'modal-header');
    const title=text('h2','title');title.id='executive-exports-title';header.append(title);
    const done=text('button',()=>window.t('csvExport.close'),'secondary modal-close');done.type='button';done.onclick=close;header.append(done);
    const hint=text('p',()=>window.t('migrationExecutive.csvHint'),'hint');
    policyHint=text('p','loading','hint');
    policyForm=node('form',undefined,'row hidden');policyForm.id='executive-export-policy';
    const ageLabel=node('label');ageLabel.append(text('span','age'),' ');ageInput=node('input');ageInput.type='number';ageInput.min='1';ageInput.max='43200';ageInput.step='1';ageInput.value='10';ageInput.required=true;ageInput.style.width='100px';ageLabel.append(ageInput);
    const autoLabel=node('label');autoLabel.append(' ',text('span','automatic'));autoInput=node('input');autoInput.type='checkbox';autoInput.checked=true;autoLabel.prepend(autoInput);
    policyButton=text('button','save','secondary');policyButton.type='submit';policyForm.append(ageLabel,autoLabel,policyButton);policyForm.onsubmit=savePolicy;
    const controls=node('div',undefined,'row');createButton=node('button');createButton.type='button';createButton.id='executive-export-create';createButton.onclick=()=>void create(intents.get(project)?.registered===true);
    refreshButton=text('button',()=>window.t('csvExport.refresh'),'secondary');refreshButton.type='button';refreshButton.onclick=()=>void refresh();controls.append(createButton,refreshButton);
    message=node('p');message.setAttribute('role','status');content=node('div',undefined,'report-content');content.style.overflowX='auto';
    panel.append(header,hint,policyHint,policyForm,controls,message,content);modal.append(panel);document.body.append(modal);
    modal.onclick=e=>{if(e.target===modal)close()};modal.onkeydown=e=>{if(e.key==='Escape'){e.stopPropagation();close()}};
  }
  function controls(){createButton.disabled=pending;refreshButton.disabled=pending;bind(createButton,()=>copy(intents.has(project)&&!intents.get(project).registered?'retry':'get'));content?.querySelectorAll('button').forEach(button=>{button.disabled=pending})}
  async function call(url,options={}){
    const controller=new AbortController(),deadline=setTimeout(()=>controller.abort(),15000);
    try{return await window.api(url,{...options,signal:controller.signal,cache:'no-store'})}
    catch(error){if(controller.signal.aborted)throw Object.assign(new Error('Request timeout'),{exportKey:'timeout'});throw error}
    finally{clearTimeout(deadline)}
  }
  async function read(url,target){
    const {signal}=reads;
    const panels=window.RaijinPanelReads;
    const done=panels?.progress?.(target,signal);
    try{
      return await (panels?.fetchLong
        ?panels.fetchLong(url,{signal,priority:2,visible:shown,visibilityTarget:modal})
        :window.api(url,{signal,readTimeoutMs:0,cache:'no-store'}));
    }finally{done?.()}
  }
  function render(data){
    if(!Array.isArray(data?.items)||data.items.length>20||data.items.some(item=>
      !ids.test(item?.id)||Number(item.project_id)!==project))
      throw Object.assign(new Error('Invalid executive CSV response'),{exportKey:'invalid'});
    const table=node('table'),head=node('tr');
    for(const key of ['csvExport.state','executiveCsv.data','executiveCsv.file','csvExport.actions'])
      head.append(text('th',()=>window.t(key)));
    const thead=node('thead');thead.append(head);const body=node('tbody');
    for(const item of data.items){
      const row=node('tr'),state=node('td'),reference=node('td');
      state.append(text('span',()=>Object.hasOwn(labels,item.state)?window.t(labels[item.state]):copy('unknown')));
      if(item.error_code)state.append(text('p',()=>reasons(item.error_code),'hint'));
      reference.append(text('span',()=>item.data_as_of
        ?copy('reference',{date:date(item.data_as_of),version:item.data_version??'—'}):copy('notReady')));
      if(item.generated_at)reference.append(text('p',()=>copy(item.reused?'reused':'generated',{date:date(item.generated_at)}),'hint'));
      if(item.reuse_until)reference.append(text('p',()=>copy('until',{date:date(item.reuse_until)}),'hint'));
      const file=text('td',()=>{
        if(item.size_bytes==null)return '—';
        const count=item.rows==null?'—':copy(item.rows===1?'source':'sources',{total:number(item.rows)});
        const size=window.t(item.size_bytes===1?'csvExport.byte':'csvExport.bytes',{amount:number(item.size_bytes)});
        return count+' · '+size+(item.csv_version?' · CSV v'+item.csv_version:'');
      }),actions=node('td');
      if(item.state==='READY'&&item.download_url){const link=text('a',()=>window.t('csvExport.download'));link.href=`${root}/${item.id}/download`;link.setAttribute('download','');actions.append(link)}
      if(active.has(item.state)){const button=text('button','cancel','secondary');button.type='button';button.onclick=()=>void cancel(item.id);actions.append(button)}
      row.dataset.job=item.id;
      row.append(state,reference,file,actions);body.append(row);
    }
    table.append(thead,body);content.replaceChildren(data.items.length?table:text('p','empty'));
    return data.items.some(item=>active.has(item.state));
  }
  async function refresh(){
    if(!shown()||document.hidden||pending)return;stop();const current=epoch;
    const focused=document.activeElement;
    const job=content.contains(focused)?focused.closest('[data-job]')?.dataset.job:null;
    pending=true;controls();
    try{
      const data=await read(path(),content);if(current!==epoch||!shown())return;
      const {scrollTop,scrollLeft}=content;
      const waiting=render(data);
      content.scrollTop=scrollTop;content.scrollLeft=scrollLeft;
      if(waiting&&!document.hidden)timer=setTimeout(()=>void refresh(),3000);
    }catch(error){if(current===epoch&&shown())bind(message,failure(error,'refreshFailed'))}
    finally{if(current===epoch){
      pending=false;controls();
      if(job&&shown()&&document.activeElement===document.body)
        content.querySelector(`[data-job="${job}"] ${focused.localName}`)?.focus({preventScroll:true});
    }}
  }
  async function create(fresh=false){
    if(!shown()||pending)return;stop();const current=epoch,selected=project;pending=true;
    let intent=intents.get(selected);
    if(fresh||!intent){intent={key:crypto.randomUUID().replaceAll('-',''),registered:false};intents.set(selected,intent)}
    controls();
    if(intent.registered){pending=false;controls();return refresh()}
    try{
      const result=await call(path(),{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({request_key:intent.key})});
      if(!result||!ids.test(result.id)||Number(result.project_id)!==selected)throw Object.assign(new Error('Invalid executive request'),{exportKey:'invalid'});
      intent.registered=true;
      if(current!==epoch||!shown())return;
      bind(message,result.state==='READY'?'cached':'created');
    }catch(error){if(current===epoch&&shown())bind(message,failure(error,'notConfirmed'))}
    finally{if(current===epoch){pending=false;controls();void refresh()}}
  }
  async function cancel(id){
    if(!shown()||pending||!ids.test(id))return;stop();const current=epoch;pending=true;controls();
    try{await call(`${root}/${id}/cancel`,{method:'POST'});if(current===epoch)bind(message,'cancelled')}
    catch(error){if(current===epoch)bind(message,failure(error,'cancelFailed'))}
    finally{if(current===epoch){pending=false;controls();void refresh()}}
  }
  function open(identity,start=true){
    if(!Number.isSafeInteger(identity)||identity<=0)return;
    ensure();stop();epoch++;reads?.abort();reads=new AbortController();
    project=identity;pending=false;returnFocus=document.activeElement;content.replaceChildren();bind(message,()=>'');
    bind(policyHint,'loading');
    if(window.openModal)window.openModal('#executive-exports-modal');else modal.classList.remove('hidden');controls();
    void loadPolicy();
    if(start)void create();else void refresh();
  }
  function mayEditPolicy(){return ['OPERATOR','ADMIN'].includes(window.raijinConsoleRole)}
  function policyVisibility(){policyForm?.classList.toggle('hidden',!mayEditPolicy())}
  function applyPolicy(value){
    if(!Number.isInteger(value?.minimum_age_minutes)||value.minimum_age_minutes<1||value.minimum_age_minutes>43200
      ||typeof value.automatic_summaries!=='boolean')throw Object.assign(new Error('Invalid export policy'),{exportKey:'invalid'});
    ageInput.value=String(value.minimum_age_minutes);autoInput.checked=value.automatic_summaries;
    policyButton.disabled=false;ageInput.disabled=false;autoInput.disabled=false;
    const minutes=value.minimum_age_minutes,automatic=value.automatic_summaries;
    bind(policyHint,()=>copy('policy',{
      duration:copy(minutes===1?'minute':'minutes',{total:number(minutes)}),
      mode:copy(automatic?'enabled':'paused')
    }));
  }
  async function loadPolicy(){
    const current=epoch;policyVisibility();
    policyButton.disabled=true;ageInput.disabled=true;autoInput.disabled=true;
    try{const value=await read('/api/executive-export-settings',policyHint);if(current===epoch&&shown())applyPolicy(value)}
    catch(_error){if(current===epoch&&shown())bind(policyHint,'policyUnavailable')}
  }
  async function savePolicy(event){
    event.preventDefault();if(!mayEditPolicy()||policyButton.disabled||!policyForm.reportValidity())return;
    const current=epoch;policyButton.disabled=true;ageInput.disabled=true;autoInput.disabled=true;
    try{
      const value=await call('/api/executive-export-settings',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({minimum_age_minutes:Number(ageInput.value),automatic_summaries:autoInput.checked})});
      if(current===epoch&&shown()){applyPolicy(value);bind(message,'saved')}
    }catch(error){if(current===epoch&&shown())bind(message,failure(error,'saveFailed'))}
    finally{if(current===epoch){policyButton.disabled=false;ageInput.disabled=false;autoInput.disabled=false}}
  }
  document.addEventListener('raijin:auth-ready',policyVisibility);
  document.addEventListener('keydown',event=>{
    if(event.key!=='Escape'||!shown())return;
    if(typeof modalStack!=='undefined'&&modalStack.at(-1)!=='#executive-exports-modal')return;
    event.stopImmediatePropagation();close();
  },true);
  document.addEventListener('visibilitychange',()=>{
    if(document.hidden){stop();return}
    if(shown())void refresh();
  });
  window.RaijinExecutiveExports={open,close,retry:()=>create(false)};
  document.addEventListener('raijin:project-changed',()=>{if(shown())close()});
  window.exportProjectExecutiveSummaryCsv=()=>{
    const selected=Number(document.querySelector('#project-executive-summary-export')?.dataset.projectId||0);
    if(selected)open(selected);
  };
  const requested=new URLSearchParams(window.location.search).get('executive_csv_project');
  if(requested&&/^[1-9][0-9]*$/.test(requested))open(Number(requested),false);
})();
