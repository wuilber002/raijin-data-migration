/* Missing exclusions require CSV response completion plus explicit audit consent. */
(() => {
  'use strict';
  const modes=['import-pipeline','prioritized-import'], states=new Map();
  const tr=(key,values)=>window.t('migrationMissingImport.'+key,values);
  const uiMode=mode=>mode==='prioritized-import'?'priority-import':mode;
  const target=mode=>document.getElementById(mode==='import-pipeline'?'import-pipeline-wave-preview':'priority-import-wave-preview');
  const payloadFor=mode=>mode==='import-pipeline'?importPipelinePayload():prioritizedWaveImportPayload();
  const activeMode=()=>document.getElementById('wave-creation-method')?.value==='priority-import'?'prioritized-import':document.getElementById('wave-creation-method')?.value;
  const contentFor=mode=>mode==='import-pipeline'?importPipelineContent:prioritizedWaveImportContent;
  const current=s=>states.get(s.mode)===s&&String(selectedSource)===s.source&&contentFor(s.mode)===s.content&&storageClassValue()===s.storageClass;
  const path=s=>`/api/sources/${s.source}/waves/${s.mode}`;
  const originalApi=api;
  async function receiveCsv(s,report){
    // A fetch resolving only means headers arrived. Bound the entire body,
    // including streams that send a prefix and never finish. Cancel its reader
    // explicitly: an intermediate fetch wrapper may detach the caller's signal.
    const controller=new AbortController();s.controller=controller;
    let reader,timedOut=false;
    const failure=()=>new Error(timedOut?tr('timeout'):tr('cancelled'));
    let abort;
    const stopped=new Promise((_,reject)=>{
      abort=()=>{void reader?.cancel().catch(()=>{});reject(failure());};
      controller.signal.addEventListener('abort',abort,{once:true});
    });
    const timer=setTimeout(()=>{timedOut=true;controller.abort();},30000);
    try{
      return await Promise.race([stopped,(async()=>{
        const response=await fetch(report.download_url,{credentials:'same-origin',cache:'no-store',signal:controller.signal});
        if(controller.signal.aborted){void response.body?.cancel().catch(()=>{});throw failure();}
        if(!response.ok)throw new Error((await response.json().catch(()=>({}))).detail||tr('http',{status:response.status}));
        reader=response.body.getReader();
        const chunks=[];let size=0;
        try{
          while(true){
            const {value,done}=await reader.read();
            if(controller.signal.aborted)throw failure();
            if(done)break;
            size+=value.byteLength;
            if(size>32*1024**2)throw new Error(tr('large'));
            chunks.push(value);
          }
          if(!size||(report.csv_size_bytes!==undefined&&size!==report.csv_size_bytes))throw new Error(tr('incomplete'));
          return new Blob(chunks,{type:'text/csv;charset=utf-8'});
        }catch(error){void reader.cancel().catch(()=>{});throw error;}
        finally{reader.releaseLock();}
      })()]);
    }finally{
      clearTimeout(timer);controller.signal.removeEventListener('abort',abort);
      if(s.controller===controller)s.controller=null;
    }
  }
  async function release(s){
    s.controller?.abort();
    s.previewController?.abort();
    if(!s.report||s.saved)return;
    try{await api(`/api/sources/${s.source}/waves/missing-reports/${s.report.report_id}`,{method:'DELETE',keepalive:true});}catch(_error){/* Server expiry still prevents reuse after 30 min. */}
  }
  function discard(mode){
    const s=states.get(mode);states.delete(mode);
    if(s){s.host.remove();void release(s);}
  }
  function invalidate(s){
    const old={...s};
    s.operation=(s.operation||0)+1;s.report=null;s.controller=null;
    s.confirmed=false;s.downloaded=false;s.busy=false;s.message='';
    void release(old);
  }
  function reset(){for(const mode of modes)discard(mode);syncSourceDependentControls();}
  function stateFor(mode,payload){
    let s=states.get(mode);
    if(s&&(s.source!==String(selectedSource)||s.content!==payload.content||s.storageClass!==payload.storage_class)){
      discard(mode);s=null;
    }
    if(!s){
      const host=document.createElement('div');host.id=`missing-import-${uiMode(mode)}`;host.className='missing-import-consent';
      host.setAttribute('aria-live','polite');target(mode).after(host);
      s={mode,host,source:String(selectedSource),content:payload.content,storageClass:payload.storage_class,sequence:0};states.set(mode,s);
    }
    return s;
  }
  function sync(){
    const busy=document.getElementById('wave-configurations-cancel')?.disabled;
    for(const s of states.values()){
      const box=s.host.querySelector('input');if(box)box.disabled=Boolean(busy||s.busy||s.previewing||!s.downloaded);
      const button=s.host.querySelector('button');if(button)button.disabled=Boolean(busy||s.busy||s.previewing);
    }
  }
  function changed(s){
    if(!current(s))return;
    if(!s.preview?.missing){s.host.replaceChildren();syncSourceDependentControls();return;}
    const values={missing:fmt(s.preview.missing),found:fmt(s.preview.objects),size:bytes(s.preview.bytes)};
    s.host.innerHTML=`<p class="warning">${escape(tr('summary',values))}</p>
      <button type="button" class="secondary" data-missing-download>${s.busy?'<span class="wave-configuration-save-spinner" aria-hidden="true"></span> ':''}${escape(s.busy?tr('wait'):tr('download',values))}</button>
      <label class="missing-import-accept"><input type="checkbox" data-missing-accept ${s.confirmed?'checked':''}><span>${escape(tr('accept',values))}</span></label>
      <p role="status">${escape(s.message?tr(...s.message):(s.confirmed?tr('accepted'):s.downloaded?tr('confirmExclusion'):tr('mustDownload')))}</p>`;
    syncSourceDependentControls();sync();
  }
  function status(){
    const mode=activeMode(),s=states.get(mode);
    const blocked=(code,message)=>({blocked:true,code,message});
    if(!modes.includes(mode))return {blocked:false,code:'READY',message:''};
    if(!contentFor(mode))return blocked('FILE_REQUIRED',tr('FILE_REQUIRED'));
    if(!s||!current(s))return blocked('PREVIEW_REQUIRED',tr('PREVIEW_REQUIRED'));
    if(s.previewing)return blocked('PREVIEW_PENDING',tr('PREVIEW_PENDING'));
    if(!s.preview)return blocked('PREVIEW_FAILED',tr('PREVIEW_FAILED'));
    if(s.preview.unavailable)return blocked('OBJECTS_UNAVAILABLE',tr('OBJECTS_UNAVAILABLE'));
    if(s.preview.filtered_out)return blocked('STORAGE_CLASS_MISMATCH',tr('STORAGE_CLASS_MISMATCH'));
    if(!s.preview.objects)return blocked('NO_ELIGIBLE_OBJECTS',tr('NO_ELIGIBLE_OBJECTS'));
    if(s.preview.missing){
      if(s.busy)return blocked('EXCLUSION_PENDING',tr('EXCLUSION_PENDING'));
      if(!s.downloaded)return blocked('MISSING_CSV_REQUIRED',tr('MISSING_CSV_REQUIRED'));
      if(!s.confirmed)return blocked('EXCLUSION_CONSENT_REQUIRED',tr('EXCLUSION_CONSENT_REQUIRED'));
    }
    return {blocked:false,code:'READY',message:''};
  }
  api=async function(url,options={}){
    const isPreview=/^\/api\/sources\/\d+\/waves\/prioritized-import\/preview$/.test(url)&&options.method==='POST';
    const mode=activeMode();
    let s,sequence,controller,detach=()=>{},done=()=>{};
    if(isPreview&&modes.includes(mode)){
      s=stateFor(mode,JSON.parse(options.body));sequence=++s.sequence;s.previewController?.abort();
      controller=new AbortController();s.previewController=controller;s.previewing=true;
      if(options.signal){const abort=()=>controller.abort();
        if(options.signal.aborted)abort();else options.signal.addEventListener('abort',abort,{once:true});
        detach=()=>options.signal.removeEventListener('abort',abort);}
      done=window.RaijinPanelReads?.progress?.(target(mode),controller.signal)||(()=>{});
      syncSourceDependentControls();
    }
    try{
      const data=s&&window.RaijinPanelReads?.fetchImportPreview
        ?await window.RaijinPanelReads.fetchImportPreview(url,{signal:controller.signal,body:options.body,transport:originalApi,visible:()=>current(s)})
        :await originalApi(url,options);
      if(s&&current(s)&&sequence===s.sequence){
        if(s.preview&&(s.preview.missing_digest!==data.missing_digest||s.preview.accepted_digest!==data.accepted_digest))invalidate(s);
        s.preview=data;s.previewing=false;changed(s);
      }
      return data;
    }catch(error){
      if(s&&current(s)&&sequence===s.sequence){invalidate(s);s.preview=null;s.previewing=false;s.host.replaceChildren();syncSourceDependentControls();}
      throw error;
    }finally{
      detach();done();if(s&&s.previewController===controller)s.previewController=null;
    }
  };
  async function download(s){
    if(!current(s)||s.busy||s.previewing)return;
    const operation=s.operation=(s.operation||0)+1,isCurrent=()=>current(s)&&s.operation===operation;
    s.busy=true;s.confirmed=false;s.downloaded=false;s.message=['preparing'];changed(s);
    try{
      const report=await api(`${path(s)}/missing-report`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(payloadFor(s.mode))});
      if(!isCurrent()){void release({...s,report});return;}
      s.report=report;s.message=['receiving'];changed(s);
      const blob=await receiveCsv(s,report);
      if(!isCurrent())return;
      const objectUrl=URL.createObjectURL(blob),link=document.createElement('a');
      link.href=objectUrl;link.download=report.filename;document.body.append(link);link.click();link.remove();
      setTimeout(()=>URL.revokeObjectURL(objectUrl),60000);
      s.downloaded=true;s.message=['downloadStarted'];
    }catch(error){if(isCurrent())s.message=['downloadFailed',{detail:error.message}];}
    finally{if(isCurrent()){s.busy=false;changed(s);}}
  }
  async function accept(s,checked){
    if(!current(s)||s.busy||s.previewing||!s.downloaded||!s.report)return;
    const operation=s.operation=(s.operation||0)+1,isCurrent=()=>current(s)&&s.operation===operation;
    s.confirmed=false;s.busy=true;s.message=[checked?'consentPending':'withdrawing'];changed(s);
    try{
      const result=await api(`${path(s)}/missing-reports/${s.report.report_id}/confirm`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({...payloadFor(s.mode),accept_missing:checked,missing_report_id:s.report.report_id})});
      if(!isCurrent())return;
      s.confirmed=Boolean(result.confirmed);s.message=[s.confirmed?'accepted':'withdrawn'];
    }catch(error){if(isCurrent())s.message=['consentFailed',{detail:error.message}];}
    finally{if(isCurrent()){s.busy=false;changed(s);}}
  }
  document.addEventListener('click',event=>{
    const button=event.target.closest('[data-missing-download]');if(!button)return;
    const s=[...states.values()].find(item=>item.host.contains(button));if(s)void download(s);
  });
  document.addEventListener('change',event=>{
    if(!event.target.matches('[data-missing-accept]'))return;
    const s=[...states.values()].find(item=>item.host.contains(event.target));if(s)void accept(s,event.target.checked);
  });
  for(const event of ['raijin:wave-draft-reset','raijin:source-changed'])document.addEventListener(event,reset);
  for(const id of ['import-pipeline-file','priority-import-file'])document.getElementById(id)?.addEventListener('change',reset,true);
  document.getElementById('wave-creation-method')?.addEventListener('change',()=>{
    for(const mode of modes)if(mode!==activeMode())discard(mode);
    syncSourceDependentControls();
  });
  document.addEventListener('raijin:language-changed',()=>{
    for(const s of states.values()){
      const focused=document.activeElement;
      const selector=s.host.contains(focused) && (focused.matches('[data-missing-download]')?'[data-missing-download]':
        focused.matches('[data-missing-accept]')?'[data-missing-accept]':null);
      changed(s);
      if(selector)s.host.querySelector(selector)?.focus({preventScroll:true});
    }
  });
  window.raijinMissingImports=Object.freeze({
    sync,
    status,
    blocked(){return status().blocked;},
    authorize(pipeline,preview,payload){
      const mode=pipeline?'import-pipeline':'prioritized-import',s=states.get(mode);
      if(!preview.missing){delete payload.missing_report_id;payload.accept_missing=false;return true;}
      if(!s||!current(s)||s.previewing||!s.downloaded||!s.confirmed||!s.report||s.busy){
        say(tr('authorize'),true);return false;
      }
      payload.missing_report_id=s.report.report_id;payload.accept_missing=true;return true;
    },
    saved(mode){const s=states.get(mode);if(s)s.saved=true;},
  });
})();
