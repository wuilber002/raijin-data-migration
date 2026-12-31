/* Continuous P0 revisions. Nothing is saved until a fresh server preview is confirmed. */
(()=>{
  const id='#p0-revisions',modal=document.querySelector(id),get=name=>document.getElementById('p0-'+name);
  const form=get('edit'),box=get('revision-results'),confirm=get('revision-confirm'),consent=get('revision-consent'),
    save=get('revision-save'),status=get('revision-status'),zone=get('edit-zone'),auto=get('edit-auto');
  const t=(key,args)=>window.t('revision.'+key,args);
  const el=(tag,value='',cls='')=>Object.assign(document.createElement(tag),{textContent:value,className:cls});
  const stamp=(time,tz)=>new Date(time).toLocaleString(raijinLocale(),tz?{timeZone:tz}:{});
  const fields={},labels=new Map();
  let ctx,preview,history=[],more=false,notice='',reader,timer,valid=false,dates=[],legacy;
  const active=()=>ctx&&ctx.valid()&&!modal.classList.contains('hidden');
  function label(tag,fn){
    const n=el(tag);window.raijinExplicitLocale?.(n);labels.set(n,fn);n.textContent=fn();return n;
  }
  const copy=key=>window.t('reportConfig.'+key);
  function mount(){
    window.RaijinScheduleEditor.mount(get('edit-fields'),{fields,el,copy,
      text:(tag,key)=>label(tag,typeof key==='function'?key:()=>copy(key)),
      calendar:(field,n)=>new Date(Date.UTC(2023,field==='month'?n-1:0,field==='weekday'?n+1:1))
        .toLocaleDateString(raijinLocale(),{[field]:'long',timeZone:'UTC'}),
      hours:[['*/6',()=>window.t('pipelinePrefix.every6')],['*/12',()=>window.t('pipelinePrefix.every12')]],
      queuePreview:checkClock});
  }
  function policy(){
    if(!auto.checked)return null;
    if(fields.hour.value==='relative')return {...legacy,authorize_future_restores:true};
    return {cron:window.RaijinScheduleEditor.expression(fields),zone:zone.value,authorize_future_restores:true};
  }
  function setClock(cadence){
    legacy=cadence?.interval_hours?cadence:null;
    auto.checked=Boolean(cadence);
    zone.value=cadence?.zone||'America/Sao_Paulo';
    const raw=(cadence?.cron||'0 3 * * *').split(/\s+/);
    if(legacy)raw[1]='relative';
    Object.values(fields).forEach((field,i)=>{
      for(const opt of field.querySelectorAll('[data-old]')){labels.delete(opt);opt.remove()}
      if(!Array.from(field.options).some(o=>o.value===raw[i])){
        const opt=label('option',()=>raw[i]==='relative'?t('relative',{hours:legacy.interval_hours}):raw[i]);
        opt.value=raw[i];opt.dataset.old='1';field.append(opt);
      }
      field.value=raw[i];
    });
    checkClock();
  }
  function invalidate(){
    preview=null;confirm.hidden=true;save.disabled=true;consent.checked=false;
    box.replaceChildren();status.textContent=notice='';
  }
  function checkClock(){
    invalidate();clearTimeout(timer);reader?.abort();dates=[];
    const plan=policy();
    get('edit-calendar').hidden=!plan;
    for(const field of [fields.minute,fields.day,fields.month,fields.weekday,zone])
      field.disabled=Boolean(plan?.interval_hours);
    valid=!plan||Boolean(plan.interval_hours);
    showClock();
    if(valid)return;
    const ctrl=reader=new AbortController();
    timer=setTimeout(async()=>{
      try{
        const times=await window.RaijinExecutiveAutomation.readSchedule(plan.cron,plan.zone,ctrl.signal,get('edit-next'),modal,true);
        if(!active()||ctrl.signal.aborted)return;
        dates=times;valid=times.length===3;
      }catch(e){
        if(!active()||ctrl.signal.aborted)return;
        dates=null;
      }
      showClock();
    },300);
  }
  function showClock(){
    const plan=policy();
    get('edit-next').textContent=!plan?'':plan.interval_hours?t('keep'):
      !dates?t('invalid'):!valid?copy('checking'):window.t('reportConfig.upcoming',{zone:plan.zone})+' '+
      dates.map(v=>stamp(v,plan.zone)).join(' · ');
    form.querySelector('button').disabled=!valid;
  }
  const lines=name=>get('edit-'+name).value.split(/\r?\n/).map(v=>v.trim()).filter(Boolean);
  function draft(){
    const prefixes=lines('prefixes'),extensions=lines('extensions');
    return {scope:ctx.item.express_import.scope,revision:ctx.item.revision,
      prefixes:prefixes.length?prefixes:null,extensions:extensions.length?extensions:null,
      extension_priority:!!extensions.length&&get('edit-order').checked,
      case_sensitive:!!extensions.length&&get('edit-case').checked,schedule:policy()};
  }
  function display(key,v){
    if(Array.isArray(v))return v.map((s,i)=>key==='extensions'?(i+1)+'. '+s:s).join('\n');
    if(key==='schedule')return !v?t('off'):v.interval_hours?t('relative',{hours:v.interval_hours}):v.cron+' · '+v.zone;
    if(v===null)return t(key==='prefixes'?'whole':'all');
    return t(v?'on':'off');
  }
  function diff(row){
    const table=el('table'),head=table.createTHead().insertRow();
    for(const k of ['field','before','after'])head.append(el('th',t(k)));
    const body=table.createTBody();
    for(const [key,v] of Object.entries(row.after)){
      if(JSON.stringify(v)===JSON.stringify(row.before[key]))continue;
      const tr=body.insertRow();
      tr.append(el('th',t(key)),el('td',display(key,row.before[key])),el('td',display(key,v)));
    }
    return table;
  }
  function render(){
    if(!ctx)return;
    for(const n of modal.querySelectorAll('[data-rev]')){window.raijinExplicitLocale?.(n);n.textContent=t(n.dataset.rev)}
    for(const [n,fn] of labels)n.textContent=fn();
    get('revision-title').textContent=t(ctx.mode)+' · P0 #'+ctx.item.id;
    get('revision-context').textContent=t('context',{revision:ctx.item.revision,source:ctx.item.source_id});
    status.textContent=notice?t(notice):'';box.replaceChildren();
    if(ctx.mode==='history'){
      for(const row of history){
        const details=el('details');
        details.append(el('summary',['v'+row.revision,row.actor,stamp(row.submitted_at),t(row.state),
          row.applied_at&&stamp(row.applied_at)].filter(Boolean).join(' · ')),diff(row));box.append(details);
      }
      if(more){const b=el('button',t('more'),'secondary');b.onclick=()=>load(history.at(-1).revision);box.append(b)}
    }else{
      showClock();
      if(preview){
        box.append(el('p',t(preview.deferred?'deferred':'future')),diff(preview));
        if(preview.before.prefixes&&!preview.after.prefixes)box.append(el('strong',t('whole'),'danger'));
      }
    }
  }
  const call=(action,data)=>window.api('/api/express-import/'+ctx.item.source_id+'/'+ctx.item.pipeline_run_id+'/'+action,
    {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)});
  async function load(before){
    const current=ctx;
    if(current.busy)return;
    current.busy=true;notice='loading';render();
    try{
      const page=await call('history',{before});
      if(ctx!==current||!active())return;
      history.push(...page.items);more=page.more;notice=history.length?'':'none';
    }catch(e){if(ctx===current)notice='failed'}
    finally{current.busy=false;if(ctx===current)render()}
  }
  async function submit(commit){
    if(!active()||ctx.busy||!valid||commit&&(!consent.checked||!preview))return;
    const current=ctx,payload=draft();
    current.busy=true;form.querySelector('fieldset').disabled=save.disabled=true;
    notice='loading';render();
    try{
      const result=await call(commit?'edit':'preview-edit',commit?{...payload,confirm:true,token:preview.token}:payload);
      if(ctx!==current||!active())return;
      if(commit){
        closeModal(id);await current.refresh();return;
      }
      preview=result;notice='';confirm.hidden=false;
    }catch(e){
      if(ctx===current){invalidate();notice=e.status===409?'stale':e.status===422?'invalid':'failed'}
    }finally{
      current.busy=false;
      if(ctx===current){form.querySelector('fieldset').disabled=false;render()}
    }
  }
  form.oninput=invalidate;auto.onchange=zone.onchange=checkClock;
  form.onsubmit=e=>{e.preventDefault();submit(false)};
  consent.onchange=()=>save.disabled=!consent.checked;save.onclick=()=>submit(true);
  document.addEventListener('raijin:language-changed',render);
  modal.addEventListener('raijin:modal-closed',()=>{ctx=null;clearTimeout(timer);reader?.abort();history=[];invalidate()});
  window.openExpressRevision=(item,mode,validContext,refresh)=>{
    if(!fields.hour)mount();
    ctx={item,mode,valid:validContext,refresh};
    invalidate();history=[];more=false;
    form.hidden=mode==='history';form.querySelector('fieldset').disabled=false;
    const p=item.parameters;
    get('edit-extensions').value=(p.extensions||[]).join('\n');
    get('edit-prefixes').value=(p.prefixes||[]).join('\n');
    get('edit-case').checked=!!p.case_sensitive;get('edit-order').checked=!!p.extension_priority;
    openModal(id);
    const info=item.express_import.discovery;
    if(!form.hidden)setClock(info?.enabled?info.cadence:null);
    render();if(form.hidden)load();
  };
})();
