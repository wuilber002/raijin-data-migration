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
        el('dynamic-restore-tier').value='STANDARD';
        el('dynamic-transfer-release-policy').value='AS_OBJECTS_AVAILABLE';
      }
      sync();
      if(importPipelineContent)previewImportPipelineFile();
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
  const active=()=>method.value==='dynamic'&&enabled.checked&&type.value==='prefixes';
  const node=(tag,text)=>{const n=document.createElement(tag);n.textContent=text;return n};
  const button=(text,click)=>{
    const b=node('button',text);b.type='button';b.className='secondary';b.onclick=click;return b;
  };
  const uri=key=>'s3://'+sources.find(s=>String(s.id)===String(selectedSource)).s3_bucket+'/'+key.split('/').map(encodeURIComponent).join('/');
  const path=()=>'/api/sources/'+selectedSource+'/waves/';
  function blocked(){
    if(method.value!=='dynamic'||!enabled.checked)return '';
    if(type.value!=='prefixes')return type.options[0].text;
    if(validating||pending)return 'Conclua a validação da lista de prefixos.';
    if(input.value.trim())return 'Adicione o prefixo digitado ou limpe o campo.';
    return entries.length?'':emptyHint;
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
    if(!entries.length)list.append(node('p',emptyHint));
    entries.forEach((item,i)=>{
      const row=node('div',''),remove=button('×',()=>{clear();entries.splice(i,1);draw();previewDynamicWaves()});
      bindLabel(remove,()=>message('remove',{prefix:item}),'aria-label');
      row.append(node('span',item),remove);list.append(row);
    });
    sync();
  }
  function render(){
    const importing=method.value==='import-pipeline';
    if(!importing&&priority)priority.value='source';
    if(importing){enabled.checked=true;type.value='objects'}
    else if(type.value==='objects'){enabled.checked=false;type.value=''}
    type.disabled=!enabled.checked;
    el('wave-method-import-pipeline').classList.toggle('hidden',!importing);
    el('pipeline-prefix-panel').classList.toggle('hidden',!active());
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
  window.pipelineFilter={blocked,render,prefixes:()=>active()?[...entries]:undefined,
    inlineHint:message=>validating||pending||message===emptyHint||message===type.options[0].text};
  enabled.onchange=type.onchange=switchFilter;
  document.addEventListener('raijin:wave-draft-reset',()=>{
    if(priority)priority.value='source';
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
