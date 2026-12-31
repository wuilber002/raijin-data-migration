/* Prefix drafts belong to one source; only the server can approve a batch. */
(() => {
  const el=id=>document.getElementById(id);
  const method=el('wave-creation-method'), enabled=el('pipeline-filter-enabled'), type=el('pipeline-filter-type');
  const input=el('pipeline-key'), file=el('pipeline-file'), result=el('pipeline-result'), list=el('pipeline-list');
  const revalidate=el('wave-creation-revalidate'), anchor=revalidate.previousElementSibling;
  const sync=()=>window.raijinWaveCreationState.sync();
  let entries=[], epoch=0, validating=false, pending=false, timer, search, validation;
  const cache=new Map();
  const emptyHint='Adicione pelo menos um prefixo ou desative o filtro para considerar toda a origem.';
  const message=(key,values)=>window.t('pipelinePrefix.'+key,values);
  const count=(key,n)=>message(key,{countLabel:Number(n).toLocaleString(window.raijinLocale())});
  let resultLabels=[];
  const priority=el('import-pipeline-priority');
  if(priority){
    bindLabel(el('import-priority-label'),()=>window.t('expressImport.priority'));
    bindLabel(priority.options[0],()=>window.t('expressImport.source'));
    priority.addEventListener('change',()=>{
      if(priority.value==='0'){
        el('dynamic-wave-size').value='1';
        el('dynamic-wave-unit').value='TB';
        el('dynamic-wave-size').dataset.unit='TB';
        el('dynamic-restore-days').value='3';
        el('dynamic-restore-tier').value='BULK';
        el('dynamic-transfer-release-policy').value='AS_OBJECTS_AVAILABLE';
      }
      renderSchedule();sync();
      if(method.value==='import-pipeline'&&importPipelineContent)previewImportPipelineFile();
    });
  }
  const pruneLabels=()=>{resultLabels=resultLabels.filter(({element})=>element.isConnected)};
  function bindLabel(element,read,attribute=null){
    if(!attribute)window.raijinExplicitLocale?.(element);
    const apply=()=>{const value=read();if(attribute)element.setAttribute(attribute,value);else element.textContent=value};
    apply();resultLabels.push({element,apply});return element;
  }
  document.addEventListener('raijin:language-changed',()=>{
    pruneLabels();
    resultLabels.forEach(({apply})=>apply());
  });
  const active=()=>method.value==='dynamic'&&enabled.checked&&['prefixes','extensions'].includes(type.value);
  const ext=()=>active()&&type.value==='extensions';
  const suffixes=el('pipeline-suffixes'),ordered=el('pipeline-ordered'),exact=el('pipeline-case');
  let patterns=[];
  const extensions=()=>ext()?{extensions:[...patterns],
    extension_priority:ordered.checked,case_sensitive:exact.checked}:undefined;
  for(const [selector,key] of [['option[value="extensions"]','extensions'],
    ['#pipeline-case + span','sensitive'],['#pipeline-ordered + span','ordered'],['#pipeline-extension-note','optional']]){
    bindLabel(el('pipeline-filter').querySelector(selector),()=>message(key));
  }
  for(const field of [suffixes,ordered,exact])field.oninput=()=>{
    sync();window.raijinWaveDraft?.capture('dynamic-wave-preview');
    clearTimeout(field.previewTimer);field.previewTimer=setTimeout(()=>previewDynamicWaves(),350);
  };
  const node=(tag,text)=>{const n=document.createElement(tag);n.textContent=text;return n};
  const button=(text,click)=>{
    const b=node('button',text);b.type='button';b.className='secondary';b.onclick=click;return b;
  };
  const uri=key=>'s3://'+sources.find(s=>String(s.id)===String(selectedSource)).s3_bucket+'/'+key.split('/').map(encodeURIComponent).join('/');
  const path=()=>'/api/sources/'+selectedSource+'/waves/';
  const auto=el('p0-auto-enable'), consent=el('p0-consent'), zone=el('p0-zone');
  for(const [field,key] of [[zone,'zone'],[suffixes,'extensions'],[el('suffix-add'),'addSuffix']])
    bindLabel(field,()=>message(key),'aria-label');
  function drawPatterns(){
    const box=el('suffix-list');
    box.replaceChildren();pruneLabels();
    patterns.forEach((pattern,i)=>{
      const row=node('div','');row.setAttribute('role','listitem');
      row.append(node('span',String(i+1)),node('strong',pattern));
      for(const [icon,step,key] of [['▲',-1,'up'],['▼',1,'down'],['×',0,'deleteSuffix']]){
        const control=button(icon,()=>{
          if(step)[patterns[i],patterns[i+step]]=[patterns[i+step],patterns[i]];
          else patterns.splice(i,1);
          drawPatterns();suffixes.oninput();
          box.children[i+step]?.querySelector('button:not(:disabled)')?.focus();
        });
        control.disabled=i+step<0||i+step>=patterns.length;
        bindLabel(control,()=>message(key)+' '+pattern,'aria-label');
        row.append(control);
      }
      box.append(row);
    });
  }
  function addPatterns(){
    const draft=suffixes.value.split(/[\s,;]+/).filter(Boolean);
    if(!draft.length||draft.length+patterns.length>64)return;
    patterns.push(...draft);suffixes.value='';drawPatterns();suffixes.oninput();suffixes.focus();
    el('suffix-list').lastElementChild.scrollIntoView({block:'nearest'});
  }
  el('suffix-add').onclick=addPatterns;
  suffixes.onkeydown=e=>{if(e.key==='Enter'){e.preventDefault();addPatterns()}};
  const recurring=()=>method.value==='dynamic'&&priority?.value==='0'&&window.raijinConsoleRole==='ADMIN'&&!el('incremental-enabled')?.checked;
  const fields={},next=el('p0-next'),copy=(key,values)=>window.t('reportConfig.'+key,values);
  let read,previewTimer,valid=false;
  const expression=()=>window.RaijinScheduleEditor.expression(fields);
  function resetCron(){
    for(const control of Object.values(fields))control.selectedIndex=0;
    fields.hour.value='3';zone.selectedIndex=0;
  }
  window.RaijinScheduleEditor.mount(el('p0-cron'),{
    fields,copy,el:(tag,value='',cls='')=>Object.assign(node(tag,value),{className:cls}),
    text:(tag,key)=>bindLabel(node(tag,''),typeof key==='function'?key:()=>copy(key)),
    calendar:(field,n)=>new Date(Date.UTC(2023,field==='month'?n-1:0,field==='weekday'?n+1:1))
      .toLocaleDateString(window.raijinLocale(),{[field]:'long',timeZone:'UTC'}),
    hours:[['*/6',()=>message('every6')],['*/12',()=>message('every12')]],
    queuePreview:queueSchedule
  });
  resetCron();
  bindLabel(el('p0-title'),()=>copy('schedule'));
  el('p0-auto').querySelectorAll('[data-auto]').forEach(n=>bindLabel(n,()=>message(n.dataset.auto)));
  function cancelPreview(){
    clearTimeout(previewTimer);read?.abort();valid=false;next.replaceChildren();pruneLabels();
  }
  function renderSchedule(){
    el('p0-auto').hidden=!recurring();
    if(!recurring())auto.checked=false;
    if(!auto.checked){consent.checked=false;cancelPreview()}
    el('p0-auto-policy').hidden=!auto.checked;
  }
  function queueSchedule(){
    consent.checked=false;cancelPreview();renderSchedule();sync();
    if(!auto.checked)return;
    next.append(bindLabel(node('small',''),()=>copy('checking')));
    const controller=read=new AbortController(),tz=zone.value,cron=expression();
    previewTimer=setTimeout(async()=>{
      try{
        const times=await window.RaijinExecutiveAutomation.readSchedule(cron,tz,controller.signal,next,el('p0-auto'),true);
        if(controller.signal.aborted)return;
        if(times.length!==3)throw Error();
        const list=node('ul','');
        for(const time of times)list.append(bindLabel(node('li',''),()=>new Date(time).toLocaleString(window.raijinLocale(),{timeZone:tz})));
        next.replaceChildren(bindLabel(node('strong',''),()=>copy('upcoming',{zone:tz})),list);
        valid=true;
      }catch(error){
        if(controller.signal.aborted)return;
        next.replaceChildren(bindLabel(node('span',''),()=>message(error.status===422?'cronInvalid':'cronUnavailable')));
      }
      pruneLabels();sync();
    },300);
  }
  auto.onchange=zone.onchange=queueSchedule;
  consent.onchange=sync;
  function schedule(){
    if(recurring()&&auto.checked)return {cron:expression(),zone:zone.value,authorize_future_restores:consent.checked};
  }
  function blocked(){
    const plan=schedule();
    if(plan&&!valid)return message('cronRequired');
    if(plan&&!plan.authorize_future_restores)return message('consent');
    if(method.value!=='dynamic'||!enabled.checked)return '';
    if(!active())return type.options[0].text;
    if(ext()){
      if(suffixes.value.trim())return message('pendingSuffix');
      const patterns=extensions().extensions;
      if(!patterns.length||patterns.length>64||patterns.some(v=>v.length>100||!/^\*\.[a-zA-Z0-9_+-]+(?:\.[a-zA-Z0-9_+-]+)*$/.test(v))
        ||new Set(patterns.map(v=>exact.checked?v:v.toLowerCase())).size!==patterns.length)return message('invalidExtensions');
    }
    if(validating||pending)return 'Conclua a validação da lista de prefixos.';
    if(input.value.trim())return 'Adicione o prefixo digitado ou limpe o campo.';
    return entries.length||ext()?'':emptyHint;
  }
  function cancelSearch(){
    clearTimeout(timer);search?.abort();el('pipeline-options').replaceChildren();
  }
  function clear(){
    epoch++;cancelSearch();validation?.abort();validating=pending=false;
    result.replaceChildren();result.className='';file.value='';
    pruneLabels();
  }
  function draw(){
    list.replaceChildren();
    pruneLabels();
    list.append(entries.length?bindLabel(node('small',''),()=>count('selected',entries.length)):node('small','Nenhum prefixo adicionado.'));
    if(!entries.length&&!ext())list.append(node('p',emptyHint));
    entries.forEach((item,i)=>{
      const row=node('div',''),remove=button('×',()=>{clear();entries.splice(i,1);draw();previewDynamicWaves()});
      bindLabel(remove,()=>message('remove',{prefix:item}),'aria-label');
      row.append(node('span',item),remove);list.append(row);
    });
    sync();
  }
  function render(){
    renderSchedule();
    const importing=method.value==='import-pipeline';
    if(importing){enabled.checked=true;type.value='objects'}
    else if(type.value==='objects'){enabled.checked=false;type.value=''}
    type.disabled=!enabled.checked;
    el('wave-method-import-pipeline').classList.toggle('hidden',!importing);
    el('pipeline-prefix-panel').classList.toggle('hidden',!active());
    el('pipeline-extensions').hidden=!ext();
    el('pipeline-extension-note').hidden=!ext();
    el('dynamic-wave-preview').classList.toggle('hidden',importing);
    if(importing)el('pipeline-revalidate').append(revalidate);else anchor.after(revalidate);
    if(!active())clear();
    window.raijinWaveDraft?.capture('dynamic-wave-preview');
  }
  function switchFilter(){
    if(!enabled.checked)type.value='';
    method.value=type.value==='objects'?'import-pipeline':'dynamic';
    method.dispatchEvent(new Event('change',{bubbles:true}));
    draw();
  }
  window.pipelineFilter={blocked,render,extensions,schedule,prefixes:()=>active()&&entries.length?[...entries]:undefined,
    inlineHint:hint=>validating||pending||hint===emptyHint||hint===type.options[0].text||
      (auto.checked&&recurring()&&hint===message('consent'))};
  enabled.onchange=type.onchange=switchFilter;
  document.addEventListener('raijin:wave-draft-reset',()=>{
    if(priority)priority.value='source';
    resetCron();auto.checked=consent.checked=false;renderSchedule();
    patterns=[];drawPatterns();suffixes.value='';ordered.checked=exact.checked=false;
    clear();cache.clear();entries=[];input.value='';list.replaceChildren();
    enabled.checked=false;type.disabled=true;type.value='';
    el('pipeline-filename').textContent='Selecione um arquivo TXT de URIs S3';
  });
  el('import-pipeline-file').addEventListener('change',e=>{
    el('pipeline-filename').textContent=e.target.files[0]?.name||'Selecione um arquivo TXT de URIs S3';
  });
  input.oninput=()=>{
    clear();sync();
    const q=input.value.trim(), key=selectedSource+':'+q, token=epoch;
    if(!q)return;
    timer=setTimeout(async()=>{
      search=new AbortController();
      try{
        let hit=cache.get(key);
        if(!hit||hit.until<Date.now()){
          const items=await api(path()+'prefix-suggestions?q='+encodeURIComponent(q),{signal:search.signal});
          if(epoch!==token||!active())return;
          hit={items,until:Date.now()+15000};
          if(cache.size>=32)cache.delete(cache.keys().next().value);
          cache.set(key,hit);
        }
        el('pipeline-options').replaceChildren(...hit.items.map(k=>new Option(k,q.startsWith('s3://')?uri(k):k)));
      }catch(e){if(epoch===token)result.replaceChildren(bindLabel(node('span',''),()=>message('suggestions')))}
    },300);
  };
  function rejectionReason(row){
    if(!row.code)return row.reason;
    const where=row.conflicting_line?message('line',{line:row.conflicting_line}):message('current');
    return message('reason.'+row.code,{defaultValue:row.reason,uri:row.conflicting_uri,where});
  }
  function download(rows){
    const cell=v=>'"'+String(v).replace(/^\s*[=+\-@\t\r]/,"'$&").replaceAll('"','""')+'"';
    const csv=[message('csvHeader'),...rows.map(r=>[r.line,r.uri,rejectionReason(r)].map(cell).join(';'))];
    const a=node('a','');a.download=message('filename');
    a.href=URL.createObjectURL(new Blob(['\ufeff',csv.join('\r\n')],{type:'text/csv'}));
    a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1000);
  }
  async function validate(upload){
    if(!active()||validating)return;
    clear();
    const token=epoch, source=selectedSource;
    const current=()=>active()&&token===epoch&&selectedSource===source;
    function fail(read){
      if(!current())return;
      result.className='error';
      result.replaceChildren(bindLabel(node('span',''),()=>read()+' '+window.t('Nenhum prefixo adicionado.')));
      pruneLabels();
    }
    validating=true;sync();
    result.replaceChildren(bindLabel(node('span',''),()=>message('validating')));
    validation=new AbortController();
    try{
      const raw=input.value.trim();
      if(!upload&&!raw)return fail(()=>message('empty'));
      if(upload?.size>8388608)return fail(()=>message('tooLarge'));
      let content;
      if(upload){
        const data=await upload.arrayBuffer();
        try{content=new TextDecoder('utf-8',{fatal:true}).decode(data)}
        catch{return fail(()=>message('reason.INVALID_UTF8'))}
      }else content=raw.startsWith('s3://')?raw:uri(raw);
      if(!current())return;
      const report=await api(path()+'prefix-validation',{method:'POST',signal:validation.signal,
        headers:{'content-type':'application/json'},body:JSON.stringify({content,existing:entries})});
      if(!current())return;
      const {total,accepted,rejected}=report;
      const summary=node('div','');
      summary.append(bindLabel(node('div',''),()=>count('reported',total)),
        bindLabel(node('div',''),()=>count('valid',total-rejected.length)),
        bindLabel(node('div',''),()=>count('rejected',rejected.length)));
      result.replaceChildren(summary);
      pruneLabels();
      if(rejected.length){
        result.className='error';
        result.append(node('div','Nenhum prefixo adicionado.'),
          bindLabel(button('',()=>download(rejected)),()=>message('export')));
        return;
      }
      if(!total||accepted.length!==total)return fail(()=>message('incomplete'));
      const accept=()=>{
        if(!current())return;
        clear();entries.push(...accepted);if(!upload)input.value='';
        result.append(bindLabel(node('span',''),()=>count('added',total)));draw();previewDynamicWaves();
      };
      if(!upload){accept();return}
      pending=true;
      const actions=node('div','');
      actions.className='pipeline-import-actions';
      actions.append(button('Cancelar',()=>{clear();sync()}),button('Adicionar',accept));
      result.append(actions);
    }catch(e){
      if(e.code==='PREFIX_COUNT_INVALID')fail(()=>message('limit'));
      else if(e.code?.startsWith('PREFIX_'))fail(()=>message('reason.'+e.code.slice(7),{defaultValue:e.message}));
      else fail(()=>window.uiText(e.message));
    }finally{if(current()){validating=false;sync()}}
  }
  el('pipeline-add').onclick=()=>validate(null);
  input.onkeydown=e=>{if(e.key==='Enter'){e.preventDefault();validate(null)}};
  file.onchange=()=>{if(file.files.length)validate(file.files[0])};
})();
