/* Configuration management is independent of the persisted-read-model feature. */
(() => {
  'use strict';
  const inc=(key,fallback,values={})=>window.t?.('incrementalConfig.'+key,values)
    ??fallback.replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
  const ui=value=>window.uiText?.(value)??(window.raijinLocale?.()==='en-US'?window.t?.(value):null)??value;
  // Backend errors can originate in English; resolve in either locale.
  const errorText=value=>window.t?.(value)??ui(value);
  const readFallback={
    loading:"Carregando configurações…",
    more:"Carregando mais configurações…",
    refresh:"Atualizando configurações…",
    slow:"O carregamento continua em andamento. As configurações serão exibidas quando disponíveis.",
    pending:"O carregamento ainda está pendente. As configurações serão exibidas quando disponíveis.",
    failed:"Não foi possível carregar as configurações: {{details}}",
    retained:"Atualização indisponível; dados anteriores preservados. {{details}}",
    totalError:"Não foi possível calcular: {{details}} Uma nova tentativa poderá ser feita ao atualizar a lista após cinco minutos.",
    wavesError:"Não foi possível carregar as waves: {{details}}",
    waveCreated:"Criada em: {{date}}",
    days:"{{count}} dia(s)",
  };
  const readCopy=(key,values)=>inc('read.'+key,readFallback[key],values);
  const readingLabels=new WeakMap();
  function readLabel(node,key,values){
    readingLabels.set(node,{key,values});node.textContent=readCopy(key,values);
  }
  const modalId = '#wave-configurations-modal';
  const parametersModalId = '#wave-configuration-parameters-modal';
  const modes = {manual:'Onda manual',automatic:'Todas automaticamente',prefix:'Por prefixo',
    incremental:'Pipeline contínuo incremental','incremental-batch':'Lote incremental',
    'priority-import':'Importação prioritária','import-pipeline':'Pipeline contínuo por import de arquivo',
    dynamic:'Pipeline contínuo',legacy:'Histórico legado (agrupamento original não registrado)'};
  const labels = {name:'Nome',wave_name:'Nome base da wave',max_bytes:'Tamanho máximo por wave',restore_days:'Retenção do restore (dias)',
    restore_tier:'Tier de restore',transfer_strategy:'Estratégia de transferência',
    transfer_release_policy:'Estratégia de transferência',prefix:'Prefixo',storage_class:'Classe S3',
    prefix_uri:'Prefixo S3 aprovado',pipeline_priority:'Prioridade',destination_bucket:'Bucket OCI',destination_prefix:'Prefixo OCI',
    discovery_generation:'Geração do discovery',import_objects:'Arquivos importados',
    import_sha256:'SHA-256 da lista importada',size_unit:'Unidade',max_objects:'Limite de objetos por wave',
    target_transfer_seconds:'Limite automático de duração (s)',planner_mode:'Modo registrado na wave',
    accept_missing:'Exclusão de ausentes autorizada',
    missing_report_id:'Relatório de exclusões',missing_report_sha256:'SHA-256 do CSV de ausentes',
    excluded_missing_objects:'Arquivos ausentes excluídos',exclusion_accepted_by:'Aceite pelo usuário (ID)',
    exclusion_accepted_at:'Aceite registrado em'};
  const states = {QUEUED:'Em fila',SCHEDULED:'Agendada',PLANNED:'Planejada',IN_PROGRESS:'Em processamento',
    WAITING_FOR_FILES:'Aguardando arquivos',LISTING:'Listando prefixo',PREVIEW:'Prévia inicial',
    LISTED:'Em reconciliação',EMPTY:'Prefixo vazio',ADMITTED:'Arquivos reservados',
    NO_NEW_FILES:'Sem novos arquivos',REVIEW:'Requer revisão',FAILED:'Falhou',CANCELLED:'Cancelado',
    COMPLETED:'Concluída',HISTORICAL:'Histórico',NEEDS_ATTENTION:'Requer intervenção',GENERATED:'Waves criadas'};
  let context = null, requestId = 0, nextBefore = null, rows = [], editing = null, saving = false;
  let creationCopy=null;
  let incrementalEnabled=false;
  let nextIncremental=false;
  const discoveryRequests=new Map();
  let listController = null, parameterController = null, listLoaded = false, listTrusted = false;
  const dataRequests = new Map();
  // A failed historical aggregate must not be retried on every list refresh.
  // This is local to the tab; the server still owns cross-process admission.
  const dataRetryAfter = new Map(), dataBusyAttempts = new Map(), dataBusyUntil = new Map(), dataRetryDelay = 300000, dataRetryLimit = 256;
  let totalsRunning=null, totalsResume=null, totalsRetryTimer=null;
  const el = id => document.getElementById(id);
  const descriptionLabel=()=>window.t?.('waveConfiguration.description')??'Description';
  function localizeDescriptions(){
    const label=descriptionLabel(),help=window.t?.('waveConfiguration.descriptionHelp')??label;
    for(const row of document.querySelectorAll('.wave-description-field')){
      row.querySelector('[data-description-label]').textContent=label;
      row.querySelector('input').setAttribute('aria-label',label);
      const icon=row.querySelector('.help');
      icon.dataset.popupText=help;
      icon.setAttribute('aria-label',help);
    }
  }
  // The continuous pipeline owns one input for all filter modes, including file imports.
  for(const [container,id] of Object.entries({
    'wave-form':'wave-description','automatic-wave-form':'automatic-wave-description',
    'prefix-wave-form':'prefix-wave-description','priority-import-wave-form':'priority-import-wave-description',
    'dynamic-wave-form':'dynamic-wave-description','wave-configuration-edit-form':'wave-configuration-description',
    'express-preparation':'express-description'
  })){
    const form=el(container),row=el('wave-description-template').content.firstElementChild.cloneNode(true);
    row.querySelector('input').id=id;
    const before=container==='express-preparation'?el('express-prep-result'):form.querySelector(':scope > .row');
    if(container==='dynamic-wave-form')el('pipeline-identity').prepend(row);
    else form.insertBefore(row,before);
  }
  localizeDescriptions();
  window.raijinI18nReady?.then(localizeDescriptions);
  const visible = () => !document.querySelector(modalId).classList.contains('hidden');
  const currentSource = () => sources.find(item => String(item.id) === String(selectedSource));
  const sameSource = () => context && String(selectedSource) === context;
  const canWrite = () => !currentSource()?.deactivated && (!window.raijinConsoleRole || ['ADMIN','OPERATOR'].includes(window.raijinConsoleRole));
  const date = value => value ? new Date(value).toLocaleString(raijinLocale()) : '—';
  const dispatchPanel=el('express-dispatch');
  let recoveryOnly=true;
  const dispatchText=(key,values={})=>window.t('expressDispatch.'+key,values);
  const restoreIndexReady=value=>['READY','NOT_REQUIRED'].includes(value.restore_index);
  let dispatch=null,dispatchBusy=false,dispatchError=false;
  function resetDispatch(value){
    dispatch=value;dispatchError=false;
    if(!value)dispatchPanel.open=false;
    renderDispatch();
  }
  function renderDispatch(){
    const allowed=dispatch&&window.raijinConsoleRole==='ADMIN'&&sameSource()&&String(dispatch.source_id)===context
      &&(!recoveryOnly||dispatch.state!=='DELIVERY_RECORDED');
    dispatchPanel.classList.toggle('hidden',!allowed);
    if(!allowed)return;
    for(const node of dispatchPanel.querySelectorAll('[data-dispatch-copy]'))
      node.textContent=dispatchText(node.dataset.dispatchCopy);
    window.RaijinPriorityBadge?.prepend(dispatchPanel.querySelector('summary'),window.RaijinPriorityBadge.crown());
    el('express-dispatch-scope').textContent=dispatchText('scope',{project:dispatch.project_id,source:context,
      job:dispatch.job_id,size:bytes(dispatch.size_bytes),build:dispatch.build});
    const state=el('express-dispatch-state');
    const blocked=['PREPARATION_PENDING','OTHER_BATCH','MULTIPART_PENDING','PREVIOUS_DISPATCH_HELD','CHECKPOINT_HELD','LIFECYCLE_HELD','CONTROL_UNAVAILABLE'].includes(dispatch.state);
    const partial=dispatch.state==='REVOKE_ONLY'||dispatch.state==='CONTROL_UNAVAILABLE';
    const delivered=dispatch.state==='DELIVERY_RECORDED';
    state.className=dispatchError||!listTrusted||blocked||partial?'warning':'hint';
    state.textContent=dispatchText(dispatchError?'unknown':!listTrusted?'refresh':dispatch.state,
      {date:date(dispatch.expires_at)});
    const off=['OFF','REVOKED'].includes(dispatch.state);
    const indexWarning=el('express-dispatch-index');
    const ready=restoreIndexReady(dispatch);
    indexWarning.classList.toggle('hidden',ready||dispatchError||!listTrusted||partial);
    indexWarning.textContent=ready?'':dispatchText(dispatch.restore_index==='MISSING'?'missingIndex':
      dispatch.restore_index==='INCOMPATIBLE'?'incompatibleIndex':'unknownIndex');
    const canAuthorize=off&&ready;
    const busy=dispatchBusy||!listTrusted||dispatchError||saving||Boolean(creationRequests);
    const migrate=dispatchPanel.querySelector('[data-dispatch-copy="handover"]');
    if(migrate){
      const available=canAuthorize&&dispatch.state==='REVOKED'&&Boolean(dispatch.handover_wave_id);
      migrate.classList.toggle('hidden',!available);
      migrate.disabled=busy||!available||!canWrite();
    }
    const authorize=dispatchPanel.querySelector('[data-dispatch-copy="authorize"]');
    const revoke=dispatchPanel.querySelector('[data-dispatch-copy="revoke"]');
    authorize.classList.toggle('hidden',!canAuthorize);
    authorize.disabled=busy||!canAuthorize||!canWrite();
    revoke.classList.toggle('hidden',off||blocked||delivered);
    revoke.disabled=busy||off||blocked||delivered;
  }
  dispatchPanel.addEventListener('click',async event=>{
    const button=event.target.closest('button');
    const action=button?.dataset.dispatchCopy,source=context,snapshot=dispatch,token=requestId;
    const valid=()=>visible()&&listTrusted&&sameSource()&&source===context&&token===requestId
      &&dispatch===snapshot&&window.raijinConsoleRole==='ADMIN'&&!saving&&!creationRequests;
    if(!action||button.disabled||!snapshot||dispatchBusy||dispatchError||!valid())return;
    const handover=action==='handover',authorize=action==='authorize'||handover;
    const {revision,job_id,build,boot,generation}=snapshot;
    const payload={revision,job_id,build,confirm:true};
    if(handover){
      if(snapshot.state!=='REVOKED'||!snapshot.handover_wave_id)return;
      payload.wave_id=snapshot.handover_wave_id;
    }
    if(authorize){
      if(!restoreIndexReady(snapshot)||!canWrite()||!['OFF','REVOKED'].includes(snapshot.state))return;
      Object.assign(payload,{boot,generation});
    }
    dispatchBusy=true;renderDispatch();
    try{
      const prompt=()=>({message:dispatchText(handover?'confirmHandover':authorize?'confirmAuthorize':'confirmRevoke',
        {source,job:job_id,wave:payload.wave_id}),
        confirmLabel:dispatchText(action)});
      const accepted=typeof confirmLocalizedAction==='function'
        ?await confirmLocalizedAction(prompt):await ask(prompt().message,{confirmLabel:prompt().confirmLabel});
      if(!accepted||!valid()||(authorize&&!canWrite()))return;
      await api('/api/express-dispatch/'+source+'/'+action,
        {method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(payload)});
      if(valid())await loadWaveConfigurations(false,{postMutation:true});
    }catch{
      if(valid()){dispatchError=true;listTrusted=false;sync();}
    }finally{dispatchBusy=false;renderDispatch();}
  });
  const prep=el('express-preparation'), proposal=el('express-proposal');
  const selection=el('express-selection'), inventoryKey=el('express-inventory-key');
  const exactGrant=()=>control?.state==='AUTHORIZED'&&control.selection==='EXACT_KEY';
  const prepText=(key,values={})=>window.t('expressPrep.'+key,values);
  let control=null, review=null, prepError=null, prepBusy=false;
  function resetPreparation(next){
    control=next;review=null;prepError=null;proposal.value='';
    inventoryKey.value='';
    el('express-description').value='';
    selection.value='INVENTORY';
    if(!control)prep.open=false;
    renderPreparation();
  }
  function renderPreparation(){
    const allowed=control&&window.raijinConsoleRole==='ADMIN'&&sameSource()
      &&(!recoveryOnly||['AUTHORIZED','BUILD_CHANGED','EXPIRED','MULTIPART_HELD','REVOKE_ONLY'].includes(control.state));
    prep.classList.toggle('hidden',!allowed);
    if(!allowed)return;
    for(const node of prep.querySelectorAll('[data-prep-copy]'))node.textContent=prepText(node.dataset.prepCopy);
    window.RaijinPriorityBadge?.prepend(prep.querySelector('summary'),window.RaijinPriorityBadge.crown());
    const state=control.enabled?control.state:'disabled';
    const status=el('express-prep-state');
    const guided=control.inventory_only===true;
    const prepared=guided&&dispatch?.state==='PREPARATION_PENDING';
    const message=prepared&&state==='AUTHORIZED'?'prepared':guided&&state==='AUTHORIZED'?'checkingFile':state;
    status.textContent=prepText(message,{date:date(control.expires_at)});
    status.classList.toggle('warning',['OTHER_SOURCE','DISPATCH_PENDING','MULTIPART_PENDING','PREVIOUS_DISPATCH_HELD','MULTIPART_HELD','CONTROL_UNAVAILABLE','REVOKE_ONLY'].includes(state));
    const busy=prepBusy||!listTrusted||saving||creationRequests;
    const button=key=>prep.querySelector('[data-prep-copy="'+key+'"]');
    const open=!recoveryOnly&&control.state==='OFF'&&!(guided&&dispatch&&!['DELIVERY_RECORDED'].includes(dispatch.state));
    if(guided&&!open&&control.state==='OFF')status.textContent=prepText('dispatchReady');
    selection.closest('label').classList.toggle('hidden',!open||guided);
    selection.disabled=!!busy;
    const inventory=selection.value==='INVENTORY';
    inventoryKey.closest('label').classList.toggle('hidden',!open||!inventory);
    inventoryKey.disabled=!!busy;
    el('express-description').closest('label').classList.toggle('hidden',!guided||!open||!!review?.resume_job);
    el('express-description').disabled=!!busy;
    proposal.closest('label').classList.toggle('hidden',!open||inventory);
    proposal.disabled=!!busy;
    button('review').classList.toggle('hidden',!open);
    button('review').disabled=!!busy||(inventory?!inventoryKey.value:!proposal.files.length);
    button('authorize').classList.toggle('hidden',!open||!control.enabled);
    if(guided&&!review?.resume_job)button('authorize').textContent=prepText('checkS3');
    if(prepared)button('revoke').textContent=prepText('finish');
    button('authorize').disabled=!!busy||!review?.local_checks_passed;
    button('revoke').classList.toggle('hidden',!['AUTHORIZED','BUILD_CHANGED','EXPIRED','MULTIPART_HELD','REVOKE_ONLY'].includes(state));
    button('revoke').disabled=!!busy;
    const result=el('express-prep-result');
    result.className=prepError||review&&!review.local_checks_passed?'warning':'hint';
    result.textContent=prepError?prepText(prepError):!review?'':review.resume_job
      ?prepText('resume',{job:review.resume_job}):review.local_checks_passed
      ?prepText('passed',{source:review.source_id,project:review.project_id,size:bytes(review.size_bytes)})
      :review.reason==='DESTINATION_CONFLICT'?prepText('destinationConflict')
      :inventory&&['NOT_IN_INVENTORY','OUTSIDE_FIRST_FILE_SCOPE','REVIEW_REVISION','RESERVED','DELIVERED'].includes(review.reason)
      ?prepText(review.reason):prepText('failed',{reason:review.reason});
  }
  selection.onchange=inventoryKey.oninput=proposal.onchange=()=>{review=null;prepError=null;renderPreparation();};
  inventoryKey.onpaste=event=>{
    if(/[\r\n]/.test(event.clipboardData?.getData('text/plain')||'')){
      event.preventDefault();inventoryKey.value='';review=null;prepError='invalidKey';renderPreparation();
    }
  };
  prep.addEventListener('click',async event=>{
    const action=event.target.closest('button')?.dataset.prepCopy;
    if(recoveryOnly&&action!=='revoke')return;
    const source=context, snapshot=control, token=requestId, file=proposal.files[0];
    const mode=selection.value, key=inventoryKey.value;
    const valid=()=>visible()&&listTrusted&&sameSource()&&source===context&&token===requestId
      &&mode===selection.value&&key===inventoryKey.value&&file===proposal.files[0]
      &&control===snapshot&&window.raijinConsoleRole==='ADMIN'&&!saving&&!creationRequests;
    if(!action||!snapshot||prepBusy||!valid()||event.target.closest('button').disabled)return;
    prepBusy=true;prepError=null;renderPreparation();
    try{
      const checking=action==='review',revoke=action==='revoke';
      const payload={};
      if(!revoke&&mode==='INVENTORY'){
        if(!key)return;
        payload.inventory_key=key;
      }else if(!revoke){
        if(!file||file.size>16384)throw new Error();
        payload.selection=mode;
        payload.proposal=new TextDecoder('utf-8',{fatal:true}).decode(await file.arrayBuffer());
      }
      if(!checking){
        if(!revoke){
          if(!review?.local_checks_passed||!snapshot.enabled)return;
          payload.fingerprint=review.candidate_fingerprint;
          if(review.resume_job)payload.resume_job=review.resume_job;
        }
        Object.assign(payload,{revision:snapshot.revision,build:snapshot.build,confirm:true});
        const finish=revoke&&snapshot.inventory_only&&dispatch?.state==='PREPARATION_PENDING';
        const start=!revoke&&snapshot.inventory_only&&!payload.resume_job;
        if(start&&el('express-description').value.trim())payload.description=el('express-description').value.trim();
        const prompt=()=>({message:prepText(finish?'confirmFinish':revoke?'confirmRevoke':payload.resume_job?'confirmResume':
          start?'confirmCheckS3':
          mode!=='PREFIX'?'confirmExact':'confirmAuthorize',
          {source,job:payload.resume_job}),
          confirmLabel:prepText(finish?'finish':start?'checkS3':action)});
        if(!valid())return;
        const accepted=typeof confirmLocalizedAction==='function'
          ?await confirmLocalizedAction(prompt):await ask(prompt().message,{confirmLabel:prompt().confirmLabel});
        if(!accepted)return;
      }
      if(!valid())return;
      const result=await api('/api/express-preparation/'+source+'/'+action,
        {method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(payload)});
      if(!valid())return;
      if(checking)review=result;
      else if(await loadWaveConfigurations(false,{postMutation:true})){
        if(revoke&&sameSource()&&source===context&&dispatch?.state==='OFF')dispatchPanel.open=true;
      }
    }catch(error){
      if(valid()){
        review=null;
        if(action!=='review')prepError='unknown';
        else if(mode!=='INVENTORY')prepError='invalid';
        else prepError=error?.status===422&&error.message==='EXPRESS_INVALID_PROPOSAL'?'invalidKey':'checkFailed';
        if(action!=='review'){listTrusted=false;sync();}
      }
    }finally{prepBusy=false;renderPreparation();}
  });
  let draftEpoch=0, creationRequests=0;
  const draftChannels=new Map(), draftControllers=new Set(), initialControls=new Map();
  const previewDefaults=new Map([...document.querySelectorAll('#wave-creation-card [id$="-preview"]')].map(node=>[node,node.textContent]));
  function rememberDefaults() {
    if(initialControls.size)return;
    // Capture actual initial values after operational defaults have loaded,
    // before the user can modify a draft. File contents are never retained.
    for(const field of document.querySelectorAll('#wave-creation-card input,#wave-creation-card select,#wave-creation-card textarea')) {
      initialControls.set(field,{value:field.type==='file'?'':field.value,checked:field.checked,max:field.getAttribute('max'),unit:field.dataset.unit});
    }
  }
  function resetDraft({dynamicAccepted=false}={}) {
    creationCopy=null;
    if(el('incremental-enabled'))el('incremental-enabled').checked=false;
    ++draftEpoch;draftChannels.clear();
    document.dispatchEvent(new Event('raijin:wave-draft-reset'));
    for(const controller of draftControllers)controller.abort();
    draftControllers.clear();
    for(const form of document.querySelectorAll('#wave-creation-card form,#wave-configuration-edit-form'))form.reset();
    for(const [field,initial] of initialControls) {
      field.value=initial.value;field.checked=initial.checked;
      if(initial.max===null)field.removeAttribute('max');else field.setAttribute('max',initial.max);
      if(initial.unit===undefined)delete field.dataset.unit;else field.dataset.unit=initial.unit;
    }
    if(window.raijinWaveDefaults)window.applyWaveDefaults(window.raijinWaveDefaults);
    el('wave-creation-method').value='manual';
    for(const section of document.querySelectorAll('#wave-creation-card .wave-method'))section.classList.toggle('hidden',section.id!=='wave-method-manual');
    if(typeof prioritizedWaveImportContent!=='undefined')prioritizedWaveImportContent='';
    if(typeof importPipelineContent!=='undefined')importPipelineContent='';
    if(!dynamicAccepted&&typeof cancelDynamicWatch==='function')cancelDynamicWatch();
    for(const [node,message] of previewDefaults)node.textContent=message;
    el('continuous-pipeline-launch-status').textContent='';el('continuous-pipeline-launch-status').classList.add('hidden');
    el('wave-creation-card').classList.add('hidden');
    el('wave-configuration-creation-status').classList.add('hidden');
    closeEditor();el('wave-configuration-save-message').textContent='';
    el('wave-configuration-edit-context').textContent='';
  }
  const estimates=new WeakMap();
  function estimateDisplay(target,path,message){
    const prior=estimates.get(target);
    const reusable=prior?.path===path&&prior.epoch===draftEpoch&&prior.received&&
      prior.project===window.raijinSelectedProjectId&&target.contains(prior.first);
    const state={path,epoch:draftEpoch,project:window.raijinSelectedProjectId,
      received:reusable?prior.received:null,first:reusable?prior.first:null,
      renderResult:reusable?prior.renderResult:null};
    estimates.set(target,state);
    if(!reusable)target.replaceChildren();
    target.querySelector('[data-estimate-status]')?.remove();
    const note=document.createElement('p');
    note.dataset.estimateStatus='';note.setAttribute('role','status');
    const show=text=>{
      state.message=text;
      const translated=ui(text),time=state.received?.toLocaleTimeString(window.raijinLocale?.()||'pt-BR');
      note.textContent=state.received?inc('estimate.retained',
        '{{message}} Estimativa anterior de {{time}}; revalide antes de criar.',
        {message:translated,time}):translated;
    };
    state.repaint=()=>{
      if(state.renderResult){state.renderResult();state.first=target.firstChild}
      if(state.message!==null){show(state.message);target.append(note)}
    };
    show(message);target.append(note);
    return {
      success(renderResult){state.received=new Date();state.first=target.firstChild;state.renderResult=renderResult;state.message=null},
      failure(text){note.className='error';show(text)}
    };
  }
  window.raijinWaveDraft=Object.freeze({estimateDisplay,capture(channel){
    const epoch=draftEpoch,sequence=(draftChannels.get(channel)||0)+1;
    draftChannels.set(channel,sequence);
    return {current:()=>epoch===draftEpoch&&sequence===draftChannels.get(channel)&&sameSource()&&visible()&&!el('wave-creation-card').classList.contains('hidden')};
  }});
  const originalCloseModal=closeModal;
  closeModal=function(id) {
    if(id===parametersModalId){parameterController?.abort();parameterController=null;el('wave-configuration-parameters-content').replaceChildren()}
    if(id===modalId){
      if(sameSource()&&(saving||creationRequests))return say('Há uma solicitação já enviada ao servidor. Aguarde a confirmação; cancelar a janela não desfaz uma operação enviada.',true);
      if(!document.querySelector(parametersModalId).classList.contains('hidden'))closeModal(parametersModalId);
      resetDraft();++requestId;listController?.abort();listController=null;document.getElementById('wave-configurations-read-status')?.remove();listLoaded=false;listTrusted=false;rows=[];nextBefore=null;context=null;
    }
    return originalCloseModal(id);
  };
  const originalAsk=ask;
  ask=async function(...args){
    const isDraft=visible()&&!el('wave-creation-card').classList.contains('hidden'),epoch=draftEpoch;
    const result=await originalAsk(...args);
    return isDraft&&epoch!==draftEpoch?false:result;
  };
  const launch = el('wave-configure-open');
  const toolbar = document.querySelector('.source-actions');
  const menu = toolbar && RaijinActionMenu.create(
    [...el('wave-configuration-entry').querySelectorAll('button')].map(control => ({name:control.textContent.trim(),control})),
    'Ações da origem'
  );
  if (menu) {
    menu.id = 'source-action-menu';
    menu.lastElementChild.id = 'source-summary-actions';
    menu.firstElementChild.removeAttribute('title');
    menu.firstElementChild.dataset.popupText = 'Ações da origem';
    toolbar.append(menu);
    document.addEventListener('raijin:source-changed', () => {menu.open = false;});
  }
  function syncSourceMenu() {
    if (!menu) return;
    menu.hidden = !currentSource();
    if (menu.hidden) {menu.open = false;return;}
    addSourceCostButton();
    window.addSourceTransferDrainButton?.();
  }

  // Keep the existing forms/listeners, but take the dialog out of the view's
  // scrolling/visibility container and into the shared modal layer.
  document.body.append(document.querySelector(modalId));
  // The form is hidden after save, but the accepted run remains visible.
  el('wave-creation-card').before(el('continuous-pipeline-launch-status'));
  document.body.append(document.querySelector(parametersModalId));
  const style = document.createElement('style');
  style.textContent = '#wave-configurations-modal .modal-panel{overflow:auto;max-height:calc(100vh - 2rem)}#wave-configurations-list{overflow-x:auto;margin:1rem 0}#wave-configurations-list td{vertical-align:top}#wave-configurations-modal #wave-creation-card{margin-top:1rem}';
  document.head.append(style);
  const parametersStyle=document.createElement('style');
  parametersStyle.textContent=`
    #wave-configuration-parameters-modal .modal-panel{display:flex;flex-direction:column;gap:.65rem;width:min(900px,100%);max-height:calc(100vh - 2rem);overflow:hidden;padding:1rem 1.1rem}
    #wave-configuration-parameters-modal h2,#wave-configuration-parameters-context,.wave-configuration-parameters-footer{flex:none}
    #wave-configuration-parameters-modal h2{margin:0;font-size:1.2rem;line-height:1.3}
    #wave-configuration-parameters-context{margin:0;font-size:.875rem;line-height:1.4;overflow-wrap:anywhere}
    #wave-configuration-parameters-content{overflow:auto;min-height:0;overflow-wrap:anywhere;margin:0;padding-right:.2rem;font-size:.875rem;line-height:1.35}
    #wave-configuration-parameters-content dl{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:0 1.25rem;margin:0}
    #wave-configuration-parameters-content .wave-configuration-parameter{display:grid;grid-template-columns:minmax(0,1.25fr) minmax(0,1fr);gap:.5rem;align-items:start;min-width:0;padding:.3rem 0;border-bottom:1px solid #334155}
    #wave-configuration-parameters-content dt{color:#b7c6e0}
    #wave-configuration-parameters-content dd{margin:0;min-width:0;font-weight:600;font-variant-numeric:tabular-nums}
    #wave-configuration-parameters-content p{margin:.65rem 0}
    #wave-configuration-parameters-content details{margin-top:.6rem}
    #wave-configuration-parameters-content details dl{margin-top:.4rem}
    .wave-configuration-parameters-footer{display:flex;justify-content:flex-end;padding-top:.1rem}
    @media(max-width:720px){#wave-configuration-parameters-content dl{grid-template-columns:minmax(0,1fr)}}
  `;
  document.head.append(parametersStyle);
  const feedbackStyle = document.createElement('style');
  feedbackStyle.textContent = `
    .wave-configuration-save-status{display:flex;align-items:center;gap:.7rem;margin:.8rem 0;padding:.8rem;border:1px solid #60a5fa;border-radius:7px;background:#102b52;color:#dbeafe;line-height:1.4}
    .wave-configuration-save-status.hidden{display:none}
    .wave-configuration-save-status[data-state=error]{border-color:#f87171;background:#451a1a;color:#fee2e2}
    .wave-configuration-save-spinner{display:inline-block;flex:none;width:1.1rem;height:1.1rem;border:2px solid #60a5fa55;border-top-color:#93c5fd;border-radius:50%;animation:wave-config-save-spin .8s linear infinite}
    .wave-configuration-save-status[data-state=error] .wave-configuration-save-spinner{display:none}
    .wave-configuration-save-status[data-state=success]{border-color:#4ade80;background:#14532d;color:#dcfce7}
    .wave-configuration-save-status[data-state=success] .wave-configuration-save-spinner{display:none}
    .wave-config-save-busy{display:inline-flex;align-items:center;justify-content:center}
    .wave-config-save-busy::before{content:"";display:inline-block;flex:none;width:.85rem;height:.85rem;margin-right:.45rem;border:2px solid #93c5fd55;border-top-color:#dbeafe;border-radius:50%;animation:wave-config-save-spin .8s linear infinite}
    @keyframes wave-config-save-spin{to{transform:rotate(360deg)}}
    @keyframes wave-config-save-pulse{0%,100%{opacity:1}50%{opacity:.45}}
    @media(prefers-reduced-motion:reduce){.wave-configuration-save-spinner,.wave-config-save-busy::before{animation:wave-config-save-pulse 1.6s ease-in-out infinite}}
  `;
  document.head.append(feedbackStyle);
  let saveCopy=null;
  function saveFeedback(message, state='busy') {
    const status=el('wave-configuration-save-status');
    status.dataset.state=state;
    status.setAttribute('role',state==='error'?'alert':'status');
    saveCopy=typeof message==='function'?message:()=>ui(message);
    el('wave-configuration-save-message').textContent=saveCopy();
    status.classList.remove('hidden');
  }
  window.raijinWaveCreationFeedback = function(message, state='busy') {
    creationCopy=typeof message==='function'?message:()=>ui(message);
    const status=el('wave-configuration-creation-status');
    status.dataset.state=state;
    status.setAttribute('role',state==='error'?'alert':'status');
    el('wave-configuration-creation-message').textContent=creationCopy();
    status.classList.remove('hidden');
  };
  function closeEditor() {
    saveCopy=null;
    editing=null;
    el('wave-configuration-editor').classList.add('hidden');
    el('wave-configuration-save-status').classList.add('hidden');
  }

  function removalFeedback(message, state='busy') {
    const status=el('wave-configuration-removal-status');
    status.dataset.state=state;
    status.setAttribute('role',state==='error'?'alert':'status');
    el('wave-configuration-removal-message').textContent=message;
    status.classList.remove('hidden');
  }

  const incrementalToggle=el('incremental-enabled');
  if(incrementalToggle){
    for(let i=1;i<=20;i++)el('incremental-priority').add(new Option('P'+i,String(i)));
    incrementalToggle.onchange=()=>{
      window.raijinWaveDraft?.capture('dynamic-wave-preview');
      sync();
      if(!incrementalToggle.checked)previewDynamicWaves();
    };
    el('wave-creation-method').addEventListener('change',()=>{
      incrementalToggle.checked=false;
      sync();
    });
  }
  function syncIncremental(){
    if(!incrementalToggle)return;
    const source=currentSource();
    const dynamic=el('wave-creation-method').value==='dynamic';
    const enabled=incrementalEnabled&&!control?.inventory_only&&dynamic&&canWrite()&&!!source;
    el('incremental-option').classList.toggle('hidden',!enabled);
    incrementalToggle.disabled=!enabled||!listTrusted||saving||!!creationRequests||el('pipeline-filter-enabled').checked;
    const active=incrementalToggle.checked&&dynamic;
    el('incremental-fields').classList.toggle('hidden',!active);
    el('pipeline-filter').classList.toggle('hidden',active);
    if(dynamic)el('dynamic-wave-preview').classList.toggle('hidden',active);
    for(const id of ['dynamic-restore-days','dynamic-restore-tier','dynamic-storage-class','dynamic-transfer-release-policy']){
      const field=el(id);
      if(!field)continue;
      if(active&&!field.hasAttribute('data-incremental-disabled')){
        field.dataset.incrementalDisabled=String(field.disabled);
        field.disabled=true;field.closest('label')?.classList.add('hidden');
      }else if(!active&&field.hasAttribute('data-incremental-disabled')){
        field.disabled=field.dataset.incrementalDisabled==='true';
        delete field.dataset.incrementalDisabled;field.closest('label')?.classList.remove('hidden');
      }
    }
    if(active&&source){
      el('incremental-prefix').closest('label').classList.toggle('hidden',exactGrant());
      el('incremental-prefix-note').classList.toggle('hidden',exactGrant());
      el('incremental-exact-note').classList.toggle('hidden',!exactGrant());
      if(exactGrant())el('incremental-exact-note').textContent=prepText('exactNote');
      el('incremental-prefix').placeholder='s3://'+source.s3_bucket+'/'+ inc('prefixExample',"prefixo")+'/';
      el('incremental-route').textContent=inc('route',"Destino: {{uri}}",{uri:'oci://'+source.destination_bucket+'/'+(source.destination_prefix||'')});
    }
  }
  window.raijinIncrementalSubmit=async function(){
    if(!incrementalToggle?.checked||!sameSource()||!visible()||creationState().blocked)return;
    const source=currentSource(),id=context;
    const payload={incremental:true,storage_class:'STANDARD',
      ...(exactGrant()?{preparation_revision:control.revision}:{prefix_uri:el('incremental-prefix').value}),
      pipeline_priority:Number(el('incremental-priority').value),max_bytes:dynamicWaveMaxBytes(),
      size_unit:el('dynamic-wave-unit').value,destination_bucket:source.destination_bucket,
      destination_prefix:source.destination_prefix};
    const description=el('dynamic-wave-description').value.trim();
    if(description)payload.description=description;
    creationRequests++;sync();
    try{
      const result=await api('/api/sources/'+id+'/waves/incremental',{method:'POST',
        headers:{'content-type':'application/json'},body:JSON.stringify(payload)});
      if(!result?.configuration_id){
        if(sameSource()&&id===context)say(()=>inc('unconfirmed',"Cadastro não confirmado."),true);
        return;
      }
      if(sameSource()&&id===context){
        resetDraft();
        await loadWaveConfigurations(false,{postMutation:true});
      }
    }catch(error){if(sameSource()&&id===context)say(()=>errorText(error.message),true);}
    finally{creationRequests--;sync();}
  };
  function creationState() {
    const blocked=(code,message)=>({blocked:true,code,message});
    if(!currentSource())return blocked('SOURCE_REQUIRED','Selecione uma source antes de cadastrar a configuração.');
    if(currentSource().deactivated)return blocked('SOURCE_DEACTIVATED','A source está desativada e disponível somente para consulta.');
    if(!canWrite())return blocked('ROLE_READ_ONLY','Seu perfil não permite cadastrar configurações.');
    if(saving||creationRequests||window.raijinImportSubmissionBusy||el('wave-create-submit').classList.contains('wave-create-busy'))return blocked('SUBMISSION_PENDING','Há uma solicitação em andamento. Aguarde a confirmação do servidor.');
    if(incrementalToggle?.checked){
      const source=currentSource(),uri=el('incremental-prefix').value,root='s3://'+source.s3_bucket+'/';
      if(!listTrusted||!incrementalEnabled||!source.destination_bucket||typeof source.destination_prefix!=='string'
        ||el('wave-creation-method').value!=='dynamic'||el('pipeline-filter-enabled').checked)
        return blocked('INCREMENTAL_UNAVAILABLE',inc('unavailable',"Atualize a configuração da origem antes de continuar."));
      if(!exactGrant()&&(!uri.startsWith(root)||uri.length<=root.length||!uri.endsWith('/')))
        return blocked('INCREMENTAL_PREFIX',inc('prefix',"Informe a URI de um prefixo desta origem terminado em /."));
      if(!dynamicWaveMaxBytes())return blocked('INVALID_PARAMETERS',inc('size',"Informe um tamanho válido até 10 TB."));
      return {blocked:false,code:'READY',message:''};
    }
    if(el('wave-creation-method').value==='dynamic'&&el('pipeline-filter-enabled')?.checked&&!window.pipelineFilter)
      return blocked('FILTER_UNAVAILABLE','Recarregue a página para validar o filtro.');
    const reason=window.pipelineFilter?.blocked();
    if(reason)return blocked('PREFIX_REQUIRED',reason);
    if(el('wave-creation-method').value==='dynamic'&&!el('incremental-enabled')?.checked&&el('import-pipeline-priority')?.value==='0'){
      if(window.raijinConsoleRole!=='ADMIN')return blocked('P0_PREVIEW_ONLY',window.t('expressImport.previewOnly'));
      if(el('dynamic-transfer-release-policy').value!=='AS_OBJECTS_AVAILABLE')
        return blocked('P0_PARAMETERS',window.t('expressImport.dynamicPolicy'));
    }
    const imported=['import-pipeline','priority-import'].includes(el('wave-creation-method').value),imports=window.raijinMissingImports;
    if(el('wave-creation-method').value==='import-pipeline'&&window.raijinImportDiscovery?.pending())return blocked('DISCOVERY_PENDING','Aguarde a conclusão do discovery pontual antes de salvar.');
    if(imported&&!imports)return blocked('IMPORT_VALIDATOR_UNAVAILABLE','A validação do import não foi carregada. Feche o modal e recarregue a página.');
    const state=imports?.status?.()||(imports?.blocked?.()?blocked('PREVIEW_REQUIRED','Revalide a lista antes de salvar.'):{blocked:false,code:'READY',message:''});
    if(imported&&!state.blocked){
      if(el('wave-creation-method').value==='import-pipeline'&&el('import-pipeline-priority')?.value==='0'){
        if(window.raijinConsoleRole!=='ADMIN')return blocked('P0_PREVIEW_ONLY',window.t('expressImport.previewOnly'));
        const params=importPipelinePayload();
        if(params.storage_class||params.transfer_release_policy!=='AS_OBJECTS_AVAILABLE')
          return blocked('P0_PARAMETERS',window.t('expressImport.parameters'));
      }
      const form=el(el('wave-creation-method').value==='import-pipeline'?'dynamic-wave-form':'priority-import-wave-form');
      const payload=el('wave-creation-method').value==='import-pipeline'?importPipelinePayload():prioritizedWaveImportPayload();
      if(!payload.max_bytes||payload.max_bytes>10*1024**4||[...form.elements].some(control=>control.willValidate&&!control.validity.valid))return blocked('INVALID_PARAMETERS','Revise os parâmetros: tamanho válido até 10 TB por wave e retenção entre 1 e 30 dias.');
    }
    return state;
  }
  let lastCreationState=null;
  function sync() {
    renderDispatch();
    renderPreparation();
    const source = currentSource();
    launch.disabled = !source || saving || Boolean(creationRequests);
    el('wave-configuration-new').disabled = !source || !canWrite() || saving || Boolean(creationRequests);
    for(const button of el('wave-configurations-list').querySelectorAll('[data-config-edit],[data-config-delete],[data-incremental]'))button.disabled=!listTrusted||saving||Boolean(creationRequests)||!canWrite();
    el('wave-configurations-refresh').disabled=Boolean(listController)||saving||Boolean(creationRequests);
    el('wave-configurations-more').disabled=!listTrusted||saving||Boolean(creationRequests);
    if (visible() && !sameSource()) {
      ++requestId; rows = []; editing = null; context = null;
      closeModal(modalId);
    }
    const method = el('wave-creation-method');
    method.disabled = !source || !canWrite() || saving || Boolean(creationRequests);
    for (const option of method.options) option.disabled = Boolean(source?.pipeline_wave_creation_locked) && !['dynamic','import-pipeline'].includes(option.value);
    if (method.selectedOptions[0]?.disabled) {method.value = 'dynamic';showWaveCreationMethod();}
    syncIncremental();
    const action = el('wave-create-submit');
    const state=creationState();lastCreationState=Object.freeze({...state});
    if (!action.classList.contains('wave-create-busy')) {
      action.disabled = state.blocked;
      action.textContent = 'Salvar nova configuração';
      action.setAttribute('aria-disabled', String(action.disabled));
    }
    action.dataset.disabledReason=state.code;
    if(visible()&&!el('wave-creation-card').classList.contains('hidden'))window.raijinDiagnosticContext?.capture({
      source_id:Number(selectedSource),reason:state.code,blocked:state.blocked,
      method:method.value,storage_class:storageClassValue()});
    const message=el('wave-creation-readiness'),revalidate=el('wave-creation-revalidate');
    if(message){
      const inline=method.value==='import-pipeline'&&state.code==='FILE_REQUIRED'
        ||state.code==='PREFIX_REQUIRED'&&window.pipelineFilter?.inlineHint(state.message);
      message.textContent=inline?'':state.message;
      message.dataset.reason=state.code;
      message.classList.toggle('hidden',!state.blocked||inline);
    }
    if(revalidate){const imported=['import-pipeline','priority-import'].includes(method.value);revalidate.classList.toggle('hidden',!imported);revalidate.disabled=!canWrite()||Boolean(saving||creationRequests||window.raijinImportSubmissionBusy)||['FILE_REQUIRED','PREVIEW_PENDING','DISCOVERY_PENDING','IMPORT_VALIDATOR_UNAVAILABLE'].includes(state.code);}
    el('continuous-wave-creation-lock').classList.toggle('hidden', !source?.pipeline_wave_creation_locked);
    window.raijinMissingImports?.sync();
  }
  window.raijinWaveCreationState=Object.freeze({sync,get:()=>lastCreationState});
  el('wave-creation-card').addEventListener('input',()=>sync());
  const originalSync = syncSourceDependentControls;
  syncSourceDependentControls = function(){originalSync();syncSourceMenu();sync();};
  const originalSummary = loadSummary;
  loadSummary = async function(){try{await originalSummary();}finally{sync();syncSourceMenu();}};

  function parametersMarkup(parameters,set,includeReport=true) {
    return `<dl data-parameter-set="${set}">${Object.entries(parameters).filter(([key]) => labels[key]||key==='description').map(([key,value]) => {
      if(key==='description')return `<div class="wave-configuration-parameter"><dt>${escape(descriptionLabel())}</dt><dd data-wave-description>${escape(value||'—')}</dd></div>`;
      let text = value ?? ui('Não registrado');
      if(typeof value==='boolean')text=ui(value?'Sim':'Não');
      if(key==='pipeline_priority'&&value!=null)text='P'+value;
      if(key==='max_bytes') text = `${bytes(value)} (${value} bytes)`;
      if(['transfer_strategy','transfer_release_policy'].includes(key)) text = ui(value==='AS_OBJECTS_AVAILABLE'?'Assim que disponível':'Após todos disponíveis');
      if(key==='prefix'&&parameters.prefixes)return '<div class="wave-configuration-parameter"><dt>Prefixos S3</dt><dd>'+parameters.prefixes.map(uri=>escape(uri)).join('<br>')+'</dd></div>';
      if((key==='prefix'||key==='storage_class')&&!value) text = ui('Todos');
      if(key==='wave_name'&&!value) text = ui('Padrão do método');
      return `<div class="wave-configuration-parameter"><dt>${escape(ui(labels[key]))}</dt><dd>${key==='storage_class'&&value&&window.raijinStorageTierIcon ? window.raijinStorageTierIcon(value) : escape(String(text))}</dd></div>`;
    }).join('')}</dl>${includeReport&&parameters.missing_report_id?`<p><a href="/api/sources/${encodeURIComponent(context)}/waves/missing-reports/${encodeURIComponent(parameters.missing_report_id)}.csv" download>Baixar CSV das exclusões autorizadas</a> (responsável ou administrador)</p>`:''}`;
  }
  function renderParameterHeading(item) {
    el('wave-configuration-parameters-title').textContent=inc('parameterTitle',"Parâmetros da configuração #{{id}}",{id:item.id});
    window.RaijinPriorityBadge?.prepend(el('wave-configuration-parameters-title'),window.RaijinPriorityBadge.configuration(item));
    el('wave-configuration-parameters-context').textContent=inc('parameterContext',"Source: {{source}} · {{mode}}",{source:currentSource()?.name||context,mode:ui(modes[item.mode]||item.mode)});
  }
  const waveHistoryRows=new WeakMap();
  function waveHistoryMarkup(wave){
    const strategy=ui(wave.transfer_strategy==='AS_OBJECTS_AVAILABLE'?'Assim que disponível':'Após todos disponíveis');
    return `${window.RaijinPriorityBadge?.wave(wave)||''}<b>#${wave.id} · ${escape(wave.name)}</b> · ${escape(readCopy('waveCreated',{date:date(wave.created_at)}))}<br>${bytes(wave.max_bytes)} · ${escape(readCopy('days',{count:fmt(wave.restore_days)}))} · ${escape(wave.restore_tier)} · ${escape(strategy)}`;
  }
  function preserveDescriptions(){
    el('wave-configuration-parameters-content').querySelectorAll('[data-wave-description]')
      .forEach(node=>window.raijinExplicitLocale?.(node));
  }
  function refreshParameterLanguage(){
    const content=el('wave-configuration-parameters-content');
    const history=content.querySelector('details[data-configuration-waves]');
    if(!history)return;
    const item=rows.find(row=>row.id===Number(history.dataset.configurationWaves));
    if(!item)return;
    renderParameterHeading(item);
    // Keep both disclosures, the pagination cursor and any in-flight history request intact.
    for(const set of ['parameters','initial_parameters']){
      const node=content.querySelector(`dl[data-parameter-set="${set}"]`);
      if(node)node.outerHTML=parametersMarkup(item[set],set,false);
    }
    preserveDescriptions();
    for(const node of history.querySelectorAll('p')){
      const wave=waveHistoryRows.get(node),copy=readingLabels.get(node);
      if(wave)node.innerHTML=waveHistoryMarkup(wave);
      else if(copy)readLabel(node,copy.key,copy.values);
    }
  }
  function openConfigurationParameters(id) {
    const item=rows.find(row=>row.id===id);
    if(!item||!sameSource())return;
    parameterController?.abort();parameterController=null;
    renderParameterHeading(item);
    el('wave-configuration-parameters-content').innerHTML=`${parametersMarkup(item.parameters,'parameters')}${item.legacy?'<p class="hint">Registro legado: parâmetros atuais preservados. O formulário e o agrupamento originais podem não ter sido registrados.</p>':`<details><summary>Parâmetros originais</summary>${parametersMarkup(item.initial_parameters,'initial_parameters')}</details>`}<details data-configuration-waves="${item.id}"><summary>Ver waves e seus parâmetros</summary><div id="configuration-waves-${item.id}" aria-live="polite"></div></details>`;
    preserveDescriptions();
    openModal(parametersModalId);
  }
  function incrementalActions(item) {
    if(!incrementalEnabled||!canWrite()||item.preparation_mode==='OUT_OF_SCOPE')return escape(inc('readOnly',"Somente consulta"));
    if(['LISTING','LISTED'].includes(item.status))return escape(inc('working',"Em andamento"));
    const button=(action,label)=>`<button type="button" class="secondary" data-incremental="${item.id}" data-action="${action}">${label}</button>`;
    if(item.status==='PREVIEW'&&control?.inventory_only)return button('INCLUDE_LISTED',escape(prepText('createWave')));
    if(item.status==='PREVIEW')return button('NEW_ONLY',escape(inc('newOnly',"Somente novos")))+' '+button('INCLUDE_LISTED',escape(inc('include',"Incluir histórico listado")));
    if(item.preparation_mode==='SINGLE_USE'&&item.incremental)return escape(t('incrementalConfig.singleUseDone'));
    return button('DISCOVER',escape(inc('discover',"Executar discovery incremental")));
  }
  async function incrementalAction(button){
    if(!listTrusted||saving||creationRequests||!canWrite()||!sameSource()||!incrementalEnabled)return;
    const item=rows.find(row=>row.id===Number(button.dataset.incremental)&&row.mode==='incremental');
    if(!item)return;
    const source=context,action=button.dataset.action,discovery=action==='DISCOVER';
    if(!discovery&&control?.inventory_only){
      const snapshot=control;
      const prompt=()=>({message:prepText('confirmWave',{source,job:item.incremental.job_id}),
        confirmLabel:prepText('createWave')});
      const accepted=typeof confirmLocalizedAction==='function'
        ?await confirmLocalizedAction(prompt):await ask(prompt().message,{confirmLabel:prompt().confirmLabel});
      if(!accepted||control!==snapshot||!listTrusted||!sameSource()||!visible()||!canWrite()||creationRequests)return;
    }
    const key=source+':'+item.id+':'+item.revision;
    if(discovery&&!discoveryRequests.has(key)){
      const id=Array.from(crypto.getRandomValues(new Uint8Array(16)),v=>v.toString(16).padStart(2,'0')).join('');
      discoveryRequests.set(key,id);
    }
    const payload={revision:item.revision,...(discovery?{request_id:discoveryRequests.get(key)}:
      {job_id:item.incremental.job_id,choice:action})};
    creationRequests++;sync();
    try{
      const result=await api(`/api/sources/${source}/wave-configurations/${item.id}/incremental-${discovery?'discovery':'scope'}`,
        {method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(payload)});
      if(!result?.job_id){
        if(sameSource()&&source===context)say(()=>inc('discoveryUnconfirmed',"Resposta do discovery não confirmada."),true);
        return;
      }
      discoveryRequests.delete(key);
      if(sameSource()&&source===context&&visible())await loadWaveConfigurations(false,{postMutation:true});
    }catch(error){
      if(sameSource()&&source===context)say(()=>errorText(error.message),true);
    }finally{creationRequests--;sync();}
  }
  const p0Text=(key,values)=>window.t('expressImport.'+key,values);
  function importActions(item){
    const info=item.express_import;
    if(!info?.scope||window.raijinConsoleRole!=='ADMIN')return '';
    const action=(name,label)=>`<button type="button" class="secondary" data-p0-id="${item.id}" data-p0-action="${name}">${escape(p0Text(label))}</button>`;
    return (info.risk?action('accept-risk','risk'):'')+action('revoke','revoke');
  }
  async function changeImport(button){
    const item=rows.find(row=>row.id===Number(button.dataset.p0Id)), info=item?.express_import;
    if(!info?.scope||!listTrusted||saving||creationRequests||!sameSource()||window.raijinConsoleRole!=='ADMIN')return;
    const source=context, risk=button.dataset.p0Action==='accept-risk', id=item.pipeline_run_id;
    const confirmed=await confirmLocalizedAction(()=>({
      message:risk?p0Text('riskConfirm',{id,key:info.risk.key,size:bytes(info.risk.size)}):p0Text('revokeConfirm',{id}),
      confirmLabel:p0Text(risk?'risk':'revoke')
    }),true);
    if(!confirmed||!visible()||!sameSource()||source!==context||!rows.includes(item)||!listTrusted||saving||creationRequests)return;
    const payload={scope:info.scope};
    if(risk)Object.assign(payload,{token:info.risk.token,accept_expiry:true});
    creationRequests++;sync();
    try{
      await api('/api/express-import/'+source+'/'+id+'/'+button.dataset.p0Action,
        {method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(payload)});
      if(sameSource()&&source===context)await loadWaveConfigurations();
    }catch(error){say(()=>p0Text('refresh'),true);}
    finally{creationRequests--;sync();}
  }
  function progressRow(item) {
    const info=item.express_import;
    if(!info)return '';
    const point=info.progress;
    const tr=(key,options)=>p0Text('monitor.'+key,options);
    const field=(key,value)=>`<div><strong>${escape(tr(key))}</strong><br>${escape(value)}</div>`;
    const amount=(count,size)=>[count==null?null:fmt(count),size==null?null:bytes(size)].filter(Boolean).join(' · ')||tr('unknown');
    let content=escape(tr('pending'));
    if(point){
      const messages=[];
      if(point.stale)messages.push(window.t('waveHealth.stale'));
      if(point.catching_up)messages.push(tr('rebuilding'));
      if(point.waiting_for_slot)messages.push(tr('slot'));
      if(point.dispatch_wait&&!point.stale&&point.dispatch_wait!==point.capacity_reason)
        messages.push(window.t('expressQueue.reason.'+point.dispatch_wait,{defaultValue:window.t('expressQueue.reason.unknown')}));
      const reason=point.capacity_reason;
      if(reason&&reason!=='WOULD_FIT'&&reason!==info.reason)
        messages.push(window.t('expressImport.hold.'+reason,{defaultValue:window.t('expressQueue.reason.'+reason,{defaultValue:tr('unsafe')})}));
      const fields=[field('selection',amount(point.total,point.total_bytes)),
        field('confirmed',amount(point.confirmed,point.confirmed_bytes)),
        field('remaining',point.remaining_waves==null?tr('unknown'):fmt(point.remaining_waves)),
        field('wave',point.active_wave?'#'+point.active_wave:tr('none'))];
      if(point.run_state!=='COMPLETED'){
        fields.push(field('capacity',point.capacity_bytes==null?tr('unknown'):bytes(point.capacity_bytes)));
        if(point.eta)fields.push(field('eta',date(point.eta)));
      }
      const issues=(point.issues||[]).map(issue=>{
        const evidence=[issue.provider,issue.operation,issue.code,issue.http_status?'HTTP '+issue.http_status:'',
          issue.at?date(issue.at):'',issue.request_id?'Request ID: '+issue.request_id:'',
          issue.message,issue.provider==='AWS'&&(!issue.message||issue.limited)?tr('protected'):''].filter(Boolean).join(' · ');
        return `<div role="alert"><strong class="danger">${escape(window.t(issue.severity==='warning'?'waveHealth.retry':'waveHealth.failed'))}</strong>
          <span>${escape(evidence)}</span> <button type="button" class="secondary" data-p0-copy>${escape(window.t('waveHealth.copy'))}</button></div>`;
      }).join('');
      content=`<div class="p0-metrics">${fields.join('')}</div>
        <small>${escape(tr('observed',{date:date(point.observed_at)}))}</small>
        ${messages.length?`<div role="status">${escape(messages.join(' · '))}</div>`:''}${issues}`;
    }
    return `<tr><td colspan="5"><div class="p0-progress">${content}</div></td></tr>`;
  }
  function configurationStatus(item) {
    const lines=[ui(states[item.status]||item.status)];
    const info=item.express_import;
    if(info){
      const reason=info.reason;
      lines.push('P0');
      if(info.revoked)lines.push(p0Text('revoked'));
      else if(reason==='AWAITING_OCI_RECEIPTS')lines.push(p0Text('receipts'));
      else if(reason){
        const label=window.t('expressImport.hold.'+reason,{
          defaultValue:window.t('expressQueue.reason.'+reason,{defaultValue:reason})
        });
        lines.push(p0Text('waiting',{reason:label}));
      }
    }
    if(item.source_blocked_by_run_id)
      lines.push(inc('history.blocked','Bloqueio/validação no pipeline #{{id}}',{id:item.source_blocked_by_run_id}));
    else if(item.queued_behind_run_id)
      lines.push(inc('history.waiting','Aguarda pipeline #{{id}}',{id:item.queued_behind_run_id}));
    else if(item.status==='QUEUED'&&item.scheduling_policy==='SOURCE_IMPORT_POOL')
      lines.push(ui('Aguarda vaga/agendador da source'));
    if(item.generation_completed_at)lines.push(ui('Última wave já criada'));
    return lines.map(line=>escape(line)).join('<br>');
  }
  function deferredEdit(item) {
    return item?.can_edit===null && item.edit_check_on_save===true
      && ['dynamic','import-pipeline'].includes(item.mode) && item.scheduling_policy!=='EXPRESS_IMPORT';
  }
  function editAction(item) {
    if(item.mode==='incremental')return incrementalActions(item);
    if(!canWrite())return 'Somente consulta';
    if(item.can_edit===true||deferredEdit(item)){
      const label=deferredEdit(item)?inc('edit.draft','Prepare changes'):ui('Editar');
      return `<button type="button" class="secondary" data-config-edit="${item.id}">${escape(label)}</button>`;
    }
    return item.can_edit===null?'<span role="status">Edição não verificada</span>':'Somente consulta';
  }
  function render() {
    el('wave-configurations-list').innerHTML = rows.length ? `<table><thead><tr><th scope="col">Configuração</th><th scope="col">Dados</th><th scope="col">Estado</th><th scope="col">Parâmetros</th><th scope="col">Ações</th></tr></thead><tbody>${rows.map(item => `<tr>
      <td>${window.RaijinPriorityBadge?.configuration(item)||''}<b>#${item.id} · ${escape(ui(modes[item.mode]||item.mode))}</b><br>${escape(inc('history.created','Cadastro: {{date}}',{date:date(item.created_at)}))}<br>${item.mode==='incremental'?'P'+escape(item.parameters.pipeline_priority):`${item.pipeline_run_id?`Pipeline #${item.pipeline_run_id} · `:''}${fmt(item.wave_count)} wave(s)`}</td>
      <td class="configuration-data" data-config-data="${item.id}">${dataMarkup(item)}</td>
      <td>${configurationStatus(item)}${importActions(item)}</td>
      <td><a href="#wave-configuration-parameters-modal" data-config-parameters="${item.id}" aria-haspopup="dialog">Visualizar parâmetros</a></td>
      <td>${editAction(item)} ${item.can_delete&&canWrite()?`<button type="button" class="secondary" data-config-delete="${item.id}">Remover da fila</button>`:''}</td>
    </tr>${progressRow(item)}`).join('')}</tbody></table>` : `<p>${escape(ui('Nenhuma configuração cadastrada para esta source.'))}</p>`;
    el('wave-configurations-more').classList.toggle('hidden', !nextBefore);
    for(const button of el('wave-configurations-list').querySelectorAll('[data-config-edit],[data-config-delete],[data-incremental]'))button.disabled=!listTrusted||saving||Boolean(creationRequests)||!canWrite();
  }
  function dataMarkup(item) {
    if(item.mode==='incremental'){
      const info=item.incremental;
      const prefix=item.parameters.selection==='EXACT_KEY'?escape(prepText('inventory')):
        `<code style="overflow-wrap:anywhere">${escape(item.parameters.prefix_uri)}</code>`;
      if(!info)return prefix+'<br>'+escape(inc('empty',"Sem listagem até agora."));
      const observed=`<br>${escape(inc('observed',"Listagem #{{id}}: {{files}} arquivos · {{size}}",{id:info.job_id,files:fmt(info.observed_objects),size:bytes(info.observed_bytes)}))}`;
      const history=item.status==='PREVIEW'?`<br>${escape(inc('historical',"STANDARD anteriores ao cadastro: {{files}} arquivos · {{size}}. Escolha o escopo inicial.",{files:fmt(info.historical_objects),size:bytes(info.historical_bytes)}))}`:'';
      const result=info.state&&info.state!==item.status?`<br>${escape(inc('result',"Resultado da listagem: {{state}}",{state:ui(states[info.state]||info.state)}))}`:'';
      const runs=info.open_runs?`<br>${escape(inc('runs',"Execuções pendentes: {{open}} · Com bloqueio: {{blocked}}",{open:fmt(info.open_runs),blocked:fmt(info.blocked_runs)}))}`:'';
      const warning=info.destination_conflict?'expressPrep.destinationConflict':
        info.listing_conflict?'incrementalConfig.listingConflict':info.preparation_held?'incrementalConfig.preparationHeld':null;
      const preview=item.preparation_mode==='SINGLE_USE'&&item.status==='PREVIEW';
      const notice=preview?`<br><small class="warning">${escape(t(control?.inventory_only?'expressPrep.preview':'incrementalConfig.singleUsePreview'))}</small>`
        :warning?`<br><small class="warning">${escape(t(warning))}</small>`:'';
      return prefix+observed+history+result+notice+`<br>${escape(inc('admitted',"Reservados: {{files}} · {{size}}",{files:fmt(info.admitted_objects),size:bytes(info.admitted_bytes)}))}<br>${escape(inc('excluded',"Fora do filtro: {{count}}",{count:fmt(info.excluded_count)}))}`+runs;
    }
    const data=item.data_totals;
    const error=item.dataError?.details!=null?readCopy('totalError',item.dataError):item.dataError&&ui(item.dataError);
    return `<div><b>${escape(ui('Arquivos:'))}</b> ${data?.objects == null ? escape(ui('Não disponível')) : escape(fmt(data.objects))}</div><div><b>${escape(ui('Tamanho:'))}</b> ${data?.size_bytes == null ? escape(ui('Não disponível')) : escape(bytes(data.size_bytes))}</div>${item.dataLoading ? `<small role="status"><span class="wave-configuration-save-spinner" aria-hidden="true"></span> ${escape(ui('Calculando seleção total…'))}</small>` : error ? `<small role="status">${escape(error)}</small>` : ''}`;
  }
  function retryTotalsAfter(source,token,delay) {
    clearTimeout(totalsRetryTimer);
    totalsRetryTimer=setTimeout(()=>{
      totalsRetryTimer=null;
      if(listTrusted&&!document.hidden&&token===requestId&&sameSource()&&context===source&&visible())scheduleTotals(source,token);
    },Math.max(0,delay));
  }
  async function completeData(source,token) {
    for(const item of rows) {
      if(item.mode==='incremental')continue;
      if(document.hidden||token!==requestId||!sameSource()||context!==source||!visible())return;
      if(item.data_totals?.scope!=='pending'&&item.data_totals?.objects!=null&&item.data_totals?.size_bytes!=null) {
        const cell=el('wave-configurations-list').querySelector(`[data-config-data="${item.id}"]`);
        if(cell)cell.innerHTML=dataMarkup(item);
        continue;
      }
      const key=`${source}:${item.id}`;
      const busyUntil=dataBusyUntil.get(key)||0;
      if(busyUntil>Date.now()) {
        item.dataError='Aguardando vaga de consulta; nova tentativa automática em instantes.';
        const cell=el('wave-configurations-list').querySelector(`[data-config-data="${item.id}"]`);
        if(cell)cell.innerHTML=dataMarkup(item);
        retryTotalsAfter(source,token,busyUntil-Date.now());
        return;
      }
      dataBusyUntil.delete(key);
      const retryAt=dataRetryAfter.get(key);
      if(retryAt&&retryAt>Date.now()) {
        item.dataError='Total indisponível. Uma nova tentativa poderá ser feita ao atualizar a lista após cinco minutos.';
        const cell=el('wave-configurations-list').querySelector(`[data-config-data="${item.id}"]`);
        if(cell)cell.innerHTML=dataMarkup(item);
        continue;
      }
      if(retryAt)dataRetryAfter.delete(key);
      item.dataLoading=true;
      const cell=()=>el('wave-configurations-list').querySelector(`[data-config-data="${item.id}"]`);
      if(cell())cell().innerHTML=dataMarkup(item);
      try {
        if(!dataRequests.has(key))dataRequests.set(key,api(`/api/sources/${source}/wave-configurations/${item.id}/data-totals?managed_read=true`,{method:'POST'}).finally(()=>dataRequests.delete(key)));
        const totals=await dataRequests.get(key);
        if(token!==requestId||!sameSource()||context!==source||!visible())return;
        dataRetryAfter.delete(key);dataBusyAttempts.delete(key);dataBusyUntil.delete(key);item.data_totals=totals;item.dataError=null;
        if(totals.scope==='pending')retryTotalsAfter(source,token,10000);
      } catch(error) {
        if(error?.status===429&&error?.code==='READ_ADMISSION_BUSY') {
          if(token!==requestId||!sameSource()||context!==source||!visible())return;
          item.dataError='Aguardando vaga de consulta; nova tentativa automática em instantes.';
          const attempts=dataBusyAttempts.get(key)||0;
          if(dataBusyAttempts.size>=dataRetryLimit&&!dataBusyAttempts.has(key)) {
            const oldest=dataBusyAttempts.keys().next().value;dataBusyAttempts.delete(oldest);dataBusyUntil.delete(oldest);
          }
          dataBusyAttempts.set(key,Math.min(attempts+1,4));
          const delay=Math.min(60000,5000*2**attempts)+Math.floor(Math.random()*1000);
          dataBusyUntil.set(key,Date.now()+delay);retryTotalsAfter(source,token,delay);
          return;
        }
        dataBusyAttempts.delete(key);
        dataBusyUntil.delete(key);
        dataRetryAfter.delete(key);
        if(dataRetryAfter.size>=dataRetryLimit)dataRetryAfter.delete(dataRetryAfter.keys().next().value);
        dataRetryAfter.set(key,Date.now()+dataRetryDelay);
        if(token!==requestId||!sameSource()||context!==source||!visible())return;
        item.dataError={details:error.message};
      } finally {
        item.dataLoading=item.data_totals?.scope==='pending'&&!item.dataError;
        if(token===requestId&&sameSource()&&context===source&&visible()&&cell())cell().innerHTML=dataMarkup(item);
      }
    }
  }
  function scheduleTotals(source,token) {
    if(totalsRunning){totalsResume={source,token};return;}
    const run=completeData(source,token);totalsRunning=run;
    void run.finally(()=>{
      if(totalsRunning!==run)return;
      totalsRunning=null;
      const resume=totalsResume;totalsResume=null;
      if(resume&&!document.hidden&&resume.token===requestId&&sameSource()&&context===resume.source&&visible())
        scheduleTotals(resume.source,resume.token);
    });
  }
  document.addEventListener('visibilitychange',()=>{
    if(!document.hidden&&listLoaded&&listTrusted&&sameSource()&&visible())scheduleTotals(context,requestId);
  });
  window.loadWaveConfigurations = async function(append=false,{postMutation=false}={}) {
    if(!sameSource())return;
    if(!document.querySelector(parametersModalId).classList.contains('hidden'))closeModal(parametersModalId);
    const source = context, token = ++requestId;
    listController?.abort();listTrusted=false;
    renderDispatch();
    renderPreparation();
    const controller=new AbortController();listController=controller;
    // A confirmed write must not keep the editor locked indefinitely while
    // a managed read waits for admission or the transport stops responding.
    const refreshDeadline=postMutation?setTimeout(()=>controller.abort(),15000):null;
    const list=el('wave-configurations-list');
    readingLabels.delete(list);
    if(!listLoaded)readLabel(list,'loading');
    document.getElementById('wave-configurations-read-status')?.remove();
    const note=document.createElement('p');note.id='wave-configurations-read-status';note.className='hint';note.setAttribute('role','status');
    readLabel(note,append?'more':listLoaded?'refresh':'loading');list.before(note);
    let retained=false;
    const slow=setTimeout(()=>readLabel(note,'slow'),120000);
    const pending=setTimeout(()=>readLabel(note,'pending'),300000);
    for(const button of list.querySelectorAll('[data-config-edit],[data-config-delete]'))button.disabled=true;
    el('wave-configurations-more').disabled=true;
    el('wave-configurations-refresh').disabled=true;
    try {
      const cursor=append&&nextBefore?`&before_id=${nextBefore}&before_incremental=${nextIncremental}`:'';
      const path=`/api/sources/${source}/wave-configurations?persisted_only=true&incremental_first=true&defer_editability=true${cursor}`;
      const options={signal:controller.signal,managedRead:true,visible,visibilityTarget:document.querySelector(modalId)};
      const read=()=>RaijinPanelReads.fetchLong(path,options);
      const data=!postMutation&&RaijinPanelReads.retryTransient
        ?await RaijinPanelReads.retryTransient(read,controller.signal,{visible,visibilityTarget:options.visibilityTarget}):await read();
      if(controller.signal.aborted||token!==requestId||!sameSource()||context!==source||!visible())return false;
      incrementalEnabled=data.incremental_enabled===true;
      recoveryOnly=data.express_recovery_only!==false;
      resetPreparation(data.express_control);
      nextIncremental=data.next_before_incremental===true;
      rows = append ? [...rows,...data.items] : data.items;
      nextBefore = data.next_before_id;listLoaded=true;listTrusted=true;
      resetDispatch(data.express_dispatch);
      readingLabels.delete(list);render();renderPreparation();syncIncremental();scheduleTotals(source,token);return true;
    } catch(error) {
      if(!controller.signal.aborted&&token===requestId&&sameSource()&&visible()) {
        if(!listLoaded)readLabel(list,'failed',{details:error.message});
        else {render();retained=true;readLabel(note,'retained',{details:error.message});return false;}
      }
      return false;
    } finally {
      clearTimeout(slow);clearTimeout(pending);clearTimeout(refreshDeadline);
      if(listController===controller){listController=null;el('wave-configurations-more').disabled=!listTrusted||saving||Boolean(creationRequests);el('wave-configurations-refresh').disabled=saving||Boolean(creationRequests);}
      if(!retained)note.remove();
    }
  };
  window.reviewLegacyDispatch = async function(grant,current,closeAlert) {
    if(window.raijinConsoleRole!=='ADMIN'||!current())return;
    const id=String(grant.source_id);
    const find=()=>sources.find(row=>String(row.id)===id);
    if(!find()||sourceListState!=='ready')await loadSources({waitForSource:false});
    if(!current())return;
    const project=String(find()?.migration_project_id||'');
    const selector=el('migration-project-select');
    const available=()=>[...selector.options].some(option=>option.value===project);
    if(!project)throw Error();
    if(!available())await window.raijinRefreshProjectCatalog();
    if(!current())return;
    if(!available()||String(find()?.migration_project_id)!==project||saving||creationRequests)throw Error();
    closeAlert();
    showView('migrations',{load:false,scroll:false});
    selectedSource=id;
    selector.value=project;
    if(String(window.raijinSelectedProjectId)!==project)
      selector.dispatchEvent(new Event('change',{bubbles:true}));
    else void applyProjectSourceContext();
    if(String(selectedSource)!==id||String(window.raijinSelectedProjectId)!==project||
        el('source-select').value!==id)return say(()=>window.t('waveHealth.unavailable'),true);
    void selectSource().catch(()=>say(()=>window.t('waveHealth.unavailable'),true));
    const loaded=await window.openWaveConfigurations();
    if(!loaded||!visible()||context!==id||!sameSource())return;
    if(dispatch?.job_id!==grant.job_id||dispatch.state==='AUTHORIZED'||dispatchPanel.classList.contains('hidden'))
      return say(()=>window.t('waveHealth.resolved'),false);
    dispatchPanel.open=true;
    dispatchPanel.querySelector('summary').focus();
  };
  window.openWaveConfigurations = function() {
    if(saving||creationRequests)return say('Há uma alteração de configuração em andamento. Aguarde a confirmação antes de abrir outra edição.',true);
    if(!selectedSource)return say('Selecione uma origem.',true);
    rememberDefaults();resetDraft();
    resetPreparation(null);
    resetDispatch(null);
    incrementalEnabled=false;
    context = String(selectedSource);editing=null;syncSourceDependentControls();
    el('wave-configuration-removal-status').classList.add('hidden');
    el('wave-configurations-source').textContent = `Source: ${currentSource()?.name||context}`;
    el('wave-creation-card').classList.add('hidden');
    el('wave-configuration-editor').classList.add('hidden');
    localizeFilterHelp();
    openModal(modalId);return loadWaveConfigurations();
  };
  window.cancelWaveConfigurationEdit = function(){if(!saving)closeEditor();};
  window.newWaveConfiguration = function() {
    if(!sameSource()||!canWrite()||saving||creationRequests)return;
    rememberDefaults();resetDraft();
    cancelWaveConfigurationEdit();el('wave-creation-card').classList.remove('hidden');syncSourceDependentControls();
    el('wave-creation-method').focus();
  };
  function renderEditContext(item) {
    el('wave-configuration-editor-title').textContent=inc('edit.title','Editar configuração #{{id}}',{id:item.id});
    el('wave-configuration-edit-context').textContent=inc('edit.context','{{mode}} · A seleção, o prefixo, a classe S3 e o arquivo importado não podem ser alterados. As mudanças valem apenas para as próximas waves.',{mode:ui(modes[item.mode]||item.mode)});
    if(deferredEdit(item))el('wave-configuration-edit-context').append(' ',inc('edit.onSave',
      'When you save, Raijin checks whether there are still waves to create. If not, no changes are saved.'));
  }
  function editConfiguration(id) {
    const item=rows.find(row=>row.id===id);
    if(!listTrusted||!item||(!item.can_edit&&!deferredEdit(item))||!sameSource()||!canWrite()||saving||creationRequests)return;
    editing=item;
    el('wave-configuration-save-status').classList.add('hidden');
    const p=item.parameters, factor={MB:1024**2,GB:1024**3,TB:1024**4}[p.size_unit]||1024**4;
    el('wave-creation-card').classList.add('hidden');
    renderEditContext(item);
    el('wave-configuration-base-name').value=p.wave_name??'';
    el('wave-configuration-description').value=p.description??'';
    el('wave-configuration-size').value=p.max_bytes/factor;
    el('wave-configuration-unit').value=p.size_unit;
    el('wave-configuration-days').value=p.restore_days;
    el('wave-configuration-tier').value=p.restore_tier;
    el('wave-configuration-strategy').value=p.transfer_strategy;
    el('wave-configuration-editor').classList.remove('hidden');el('wave-configuration-base-name').focus();
  }
  el('wave-configuration-edit-form').addEventListener('submit', async event => {
    event.preventDefault();if(!editing||!sameSource()||saving||!canWrite())return;
    const source=context,item=editing,unit=el('wave-configuration-unit').value;
    const maxBytes=Math.round(Number(el('wave-configuration-size').value)*{MB:1024**2,GB:1024**3,TB:1024**4}[unit]);
    if(!Number.isSafeInteger(maxBytes)||maxBytes<1||maxBytes>10*1024**4)return say('Informe um tamanho válido, até 10 TB por wave.',true);
    const form=event.target,button=form.querySelector('[type=submit]');
    const controls=[...form.querySelectorAll('input,select,button'),el('wave-configuration-new'),el('wave-configurations-refresh'),el('wave-configurations-more'),el('wave-configurations-cancel'),launch,
      ...el('wave-configurations-list').querySelectorAll('[data-config-edit],[data-config-delete]')];
    const disabled=new Map(controls.map(control=>[control,control.disabled]));
    // Read all values before disabling the form; submit uses exactly this payload.
    const payload={revision:item.revision,wave_name:el('wave-configuration-base-name').value.trim(),max_bytes:maxBytes,size_unit:unit,restore_days:Number(el('wave-configuration-days').value),
      restore_tier:el('wave-configuration-tier').value,transfer_strategy:el('wave-configuration-strategy').value};
    const description=el('wave-configuration-description').value.trim();
    if(description!==(item.parameters.description??''))payload.description=description;
    saving=true;for(const control of controls)control.disabled=true;
    form.setAttribute('aria-busy','true');button.classList.add('wave-config-save-busy');button.textContent='Salvando…';
    saveFeedback('Salvando configuração… Aguarde a confirmação do servidor. Waves existentes e jobs AWS serão preservados.');
    let confirmed=false;
    const slow=()=>{if(saving&&sameSource()&&context===source&&editing===item)saveFeedback(confirmed
      ?'Configuração salva no servidor. A lista ainda está sendo atualizada; aguarde.'
      :'Ainda aguardando a confirmação do servidor. O processamento pode levar alguns segundos. Não reenvie a alteração.');};
    let timer=setTimeout(slow,10000);
    try {
      await api(`/api/sources/${source}/wave-configurations/${item.id}`,{method:'PUT',headers:{'content-type':'application/json'},body:JSON.stringify(payload)});
      confirmed=true;clearTimeout(timer);
      if(sameSource()&&context===source){
        button.textContent='Atualizando lista…';
        saveFeedback('Configuração salva no servidor. Atualizando a lista de configurações…');
        timer=setTimeout(slow,10000);
        const refreshed=await loadWaveConfigurations(false,{postMutation:true});
        if(sameSource()&&context===source){closeEditor();say(refreshed
          ?'Configuração salva. Somente as próximas waves usarão os novos parâmetros.'
          :'Configuração salva no servidor, mas não foi possível atualizar a lista. Clique em Atualizar lista para conferir.',!refreshed);}
      }
    } catch(error) {
      if(sameSource()&&context===source){
        if(!confirmed&&error.invalidFields?.includes('wave_name')){
          const field=el('wave-configuration-base-name');
          saveFeedback(()=>inc('edit.invalidName','Informe um nome de até 64 caracteres com pelo menos uma letra ou um número, ou deixe o campo em branco.'),'error');
          field.disabled=false;
          field.focus();
          return;
        }
        const message=()=>confirmed?ui('A gravação foi confirmada, mas a atualização da tela falhou. Atualize a lista para conferir.')
          :inc('edit.failed','Não foi possível confirmar o salvamento: {{details}} Atualize a lista para conferir antes de tentar novamente.',{details:errorText(error.message)});
        saveFeedback(message,'error');say(message,true);
      }
    }
    finally {
      clearTimeout(timer);saving=false;form.removeAttribute('aria-busy');button.classList.remove('wave-config-save-busy');button.textContent='Salvar configuração';
      for(const [control,wasDisabled] of disabled)control.disabled=wasDisabled;
      sync();
    }
  });
  let removalCopy=null;
  function reportRemoval(render,state){
    removalCopy=render;
    removalFeedback(render(),state);
  }
  async function removeConfiguration(id) {
    const item=rows.find(row=>row.id===id),source=context;
    if(!listTrusted||!item?.can_delete||!sameSource()||saving||creationRequests||!canWrite())return;
    const prompt=()=>({message:inc('removal.confirm',"Remover a configuração #{{id}} da fila? Apenas uma configuração que nunca iniciou pode ser removida; suas reservas serão liberadas.",{id}),confirmLabel:inc('removal.action',"Remover da fila")});
    const approved=typeof confirmLocalizedAction==='function'
      ?await confirmLocalizedAction(prompt):await ask(prompt().message,{confirmLabel:prompt().confirmLabel});
    if(!approved)return;
    if(!sameSource()||context!==source||saving||creationRequests||!canWrite()||!visible())return;
    saving=true;sync();
    const current=()=>sameSource()&&context===source&&visible();
    let confirmed=false;
    try {
      for(let attempt=1;attempt<=3;attempt++) {
        if(!current())return;
        reportRemoval(()=>inc('removal.removing',"Removendo a configuração #{{id}}… Tentativa {{attempt}} de 3. A elegibilidade será revalidada pelo servidor.",{id,attempt}));
        try {
          const result=await api(`/api/sources/${source}/wave-configurations/${id}?revision=${item.revision}`,{method:'DELETE'});
          if(result?.removed!==true)throw new Error(inc('removal.unconfirmed',"O servidor não confirmou a remoção."));
          confirmed=true;break;
        } catch(error) {
          // Only a definite NOWAIT rejection is safe to repeat automatically.
          // Revision/eligibility conflicts and ambiguous network failures are NOT.
          if(error.status!==409||error.code!=='SOURCE_CONFIGURATION_BUSY'||attempt===3)throw error;
          if(!current())return;
          reportRemoval(()=>inc('removal.busy',"A source está ocupada. Nada foi removido por esta tentativa. Nova tentativa em {{seconds}} s ({{next}} de 3).",{seconds:attempt,next:attempt+1}));
          await new Promise(resolve=>setTimeout(resolve,attempt*1000));
        }
      }
      if(current()) {
        closeEditor();
        reportRemoval(()=>inc('removal.refreshing',"Configuração #{{id}} removida. Atualizando a lista…",{id}));
        const refreshed=await loadWaveConfigurations(false,{postMutation:true});
        if(current())reportRemoval(()=>refreshed?inc('removal.done',"Configuração #{{id}} removida da fila.",{id}):inc('removal.notRefreshed',"Configuração #{{id}} removida, mas não foi possível atualizar a lista. Clique em Atualizar lista.",{id}),refreshed?'success':'error');
      }
    } catch(error) {
      if(current()) {
        const rejected=!confirmed&&[400,401,403,404,409,422,423,429].includes(error.status);
        reportRemoval(()=>confirmed?inc('removal.notRefreshed',"Configuração #{{id}} removida, mas não foi possível atualizar a lista. Clique em Atualizar lista.",{id})
          :rejected?inc('removal.rejected',"Não foi possível remover a configuração #{{id}}. Nada foi removido por esta solicitação. {{details}}",{id,details:error.code==='SOURCE_CONFIGURATION_BUSY'?inc('removal.busyFinal',"A source continuou ocupada após 3 tentativas. Atualize a lista e tente novamente mais tarde."):errorText(error.message)})
          :inc('removal.ambiguous',"Não foi possível confirmar a remoção da configuração #{{id}}. Atualize a lista antes de tentar novamente. {{details}}",{id,details:errorText(error.message)}),'error');
      }
    } finally {saving=false;sync();}
  }
  function localizeFilterHelp(){
    if(!window.RaijinButtonTooltips)return;
    for(const [selector,key,title] of [
      ['#pipeline-add','add','Adicionar prefixo'],
      ['#pipeline-prefix-panel .folder','prefixes','Importar lista de prefixos'],
      ['#pipeline-filename + .folder','objects','Importar arquivo de objetos'],
    ]){
      const button=document.querySelector(selector);
      if(button)window.RaijinButtonTooltips.set(button,{title:ui(title),description:window.t('incrementalConfig.help.'+key)});
    }
  }
  document.addEventListener('raijin:language-changed',()=>{
    const creating=el('wave-create-submit');
    if(creating?.classList.contains('wave-create-busy')&&typeof setDynamicWaveCreationBusy==='function')
      setDynamicWaveCreationBusy(true,creating.waveCreationMessage);
    if(visible()&&sameSource()&&!el('wave-creation-card').classList.contains('hidden')){
      for(const id of ['dynamic-wave-preview','automatic-wave-preview','prefix-wave-preview']){
        const state=estimates.get(el(id));
        if(state?.epoch===draftEpoch&&state.project===window.raijinSelectedProjectId
            &&(!state.first||el(id).contains(state.first)))state.repaint?.();
      }
    }
    localizeDescriptions();
    if(el('import-pipeline-priority')?.value==='0')sync();
    renderDispatch();
    renderPreparation();
    if(visible()&&sameSource()&&!el('wave-configuration-removal-status').classList.contains('hidden')&&removalCopy)
      el('wave-configuration-removal-message').textContent=removalCopy();
    if(!visible()||!sameSource())return;
    if(creationCopy&&!el('wave-configuration-creation-status').classList.contains('hidden'))
      el('wave-configuration-creation-message').textContent=creationCopy();
    localizeFilterHelp();
    if(editing)renderEditContext(editing);
    if(editing&&saveCopy)el('wave-configuration-save-message').textContent=saveCopy();
    refreshParameterLanguage();
    const list=el('wave-configurations-list'),focused=document.activeElement;
    for(const node of [list,el('wave-configurations-read-status')]){
      const copy=readingLabels.get(node);if(copy)readLabel(node,copy.key,copy.values);
    }
    if(listTrusted&&!listController&&!saving&&!creationRequests){
      const index=[...list.querySelectorAll('button,a')].indexOf(focused);
      render();
      if(index>=0)list.querySelectorAll('button,a')[index]?.focus({preventScroll:true});
    }
    sync();
  });
  el('wave-configurations-list').addEventListener('click',event=>{
    const copy=event.target.closest('[data-p0-copy]');
    if(copy){
      const feedback=key=>{copy.textContent=window.t('waveHealth.'+key);};
      Promise.resolve().then(()=>navigator.clipboard.writeText(copy.previousElementSibling.textContent))
        .then(()=>feedback('copied'),()=>feedback('manual'));
      return;
    }
    const p0=event.target.closest('[data-p0-action]');
    if(p0)return void changeImport(p0);
    const incremental=event.target.closest('[data-incremental]');
    if(incremental)return void incrementalAction(incremental);
    const edit=event.target.closest('[data-config-edit]'),remove=event.target.closest('[data-config-delete]'),parameters=event.target.closest('[data-config-parameters]');
    if(edit)editConfiguration(Number(edit.dataset.configEdit));
    if(remove)void removeConfiguration(Number(remove.dataset.configDelete));
    if(parameters){event.preventDefault();openConfigurationParameters(Number(parameters.dataset.configParameters));}
  });
  el('wave-configuration-parameters-content').addEventListener('click',event=>{
    const waves=event.target.closest('[data-config-waves]');
    if(waves)void showConfigurationWaves(Number(waves.dataset.configWaves),Number(waves.dataset.afterId||0));
  });
  el('wave-configuration-parameters-content').addEventListener('toggle',event=>{
    const details=event.target;
    if(!details.matches('details[data-configuration-waves]')||!details.open)return;
    const id=Number(details.dataset.configurationWaves),target=el(`configuration-waves-${id}`);
    if(target&&!target.dataset.loaded)void showConfigurationWaves(id);
  },true);
  async function showConfigurationWaves(id,after=0) {
    if(!sameSource())return;
    const source=context,token=requestId,target=el(`configuration-waves-${id}`);
    if(!target||target.dataset.loading)return;
    parameterController?.abort();const controller=new AbortController();parameterController=controller;
    const current=()=>!controller.signal.aborted&&sameSource()&&context===source&&token===requestId&&target.isConnected;
    target.dataset.loading='true';target.setAttribute('aria-busy','true');
    const more=target.querySelector('[data-config-waves]');
    if(more)more.disabled=true;
    if(!after)target.textContent='Carregando waves…';
    const done=window.RaijinPanelReads?.progress?.(target,controller.signal)||(()=>{});
    try {
      const path=`/api/sources/${source}/wave-configurations/${id}/waves?after_id=${after}`;
      const data=window.RaijinPanelReads?.fetchLong
        ?await window.RaijinPanelReads.fetchLong(path,{signal:controller.signal,managedRead:true})
        :await api(path,{signal:controller.signal,readTimeoutMs:0});
      if(!current())return;
      target.querySelector('[data-config-waves]')?.remove();
      target.querySelector('[data-config-waves-error]')?.remove();
      if(!after)target.replaceChildren();
      for(const wave of data.items||[]){
        const node=document.createElement('p');
        waveHistoryRows.set(node,wave);
        node.innerHTML=waveHistoryMarkup(wave);
        target.append(node);
      }
      if(!after&&!data.items?.length)target.innerHTML='<p>Nenhuma wave criada.</p>';
      target.dataset.loaded='true';
      if(data.next_after_id)target.insertAdjacentHTML('beforeend',`<button type="button" class="secondary" data-config-waves="${id}" data-after-id="${data.next_after_id}">Mais waves</button>`);
    }catch(error){
      if(current()){
        const message=document.createElement('p');
        message.dataset.configWavesError='';message.setAttribute('role','alert');
        readLabel(message,'wavesError',{details:error.message});
        if(after){target.querySelector('[data-config-waves-error]')?.remove();target.append(message);if(more)more.disabled=false;}
        else {target.replaceChildren(message);target.insertAdjacentHTML('beforeend',`<button type="button" class="secondary" data-config-waves="${id}">Tentar novamente</button>`);}
      }
    }finally{done();if(parameterController===controller)parameterController=null;delete target.dataset.loading;target.removeAttribute('aria-busy');}
  }
  // Reuse the six established creation flows while recording their selected
  // display unit and strategy. Never intercept worker/maintenance requests.
  const originalApi=api;
  // Share only an in-flight GET for this exact draft. The final POST must
  // always validate again and never participate in automatic retries.
  let estimate=null;
  function cancelEstimate(){
    estimate?.controller.abort();
    estimate=null;
  }
  for(const event of ['raijin:wave-draft-reset','raijin:source-changed','raijin:project-changed'])
    document.addEventListener(event,cancelEstimate);
  el('wave-creation-method').addEventListener('change',cancelEstimate,true);
  function readEstimate(path){
    const method=el('wave-creation-method').value;
    if(estimate?.path===path&&estimate.method===method)return estimate.promise;
    cancelEstimate();
    const controller=new AbortController(),{signal}=controller;
    const request=estimate={path,method,controller};
    const done=RaijinPanelReads.progress(el(method+'-wave-preview'),signal);
    request.promise=RaijinPanelReads.fetchLong(path,{signal,managedRead:true})
      .finally(()=>{done();if(estimate===request)estimate=null});
    return request.promise;
  }
  api=async function(path,options={}) {
    if(!options.signal&&!options.method&&window.RaijinPanelReads?.fetchLong&&
       /^\/api\/sources\/\d+\/waves\/(?:preview|dynamic-preview)(?:\?|$)/.test(path)){
      return readEstimate(path);
    }
    const match=path.match(/^\/api\/sources\/(\d+)\/waves(?:\/(automatic|prioritized-import|import-pipeline|dynamic))?$/);
    const create=match&&options.method==='POST';
    if(create&&options.body) {
      const data=JSON.parse(options.body),method=match[2]||'manual';
      const unitId={manual:'wave-size-unit',automatic:el('wave-creation-method').value==='prefix'?'prefix-wave-unit':'automatic-wave-unit',
        'prioritized-import':'priority-import-wave-unit','import-pipeline':'dynamic-wave-unit',dynamic:'dynamic-wave-unit'}[method];
      data.size_unit=el(unitId)?.value||'TB';
      const description=el(unitId)?.form?.querySelector('.wave-description-field input')?.value.trim();
      if(description)data.description=description;
      if(method==='dynamic')data.transfer_strategy=el('dynamic-transfer-release-policy').value;
      if(method==='import-pipeline')data.transfer_release_policy=el('dynamic-transfer-release-policy').value;
      options={...options,body:JSON.stringify(data)};
    }
    const preview=/^\/api\/sources\/\d+\/waves\/(?:preview(?:\?|$)|dynamic-preview(?:\?|$)|prefix-preview$|prioritized-import\/preview(?:\?|$))/.test(path);
    const epoch=draftEpoch,controller=preview?new AbortController():null,callerSignal=options.signal;
    const abortFromCaller=()=>controller?.abort(callerSignal?.reason);
    if(controller){
      if(callerSignal?.aborted)abortFromCaller();else callerSignal?.addEventListener('abort',abortFromCaller,{once:true});
      draftControllers.add(controller);options={...options,signal:controller.signal};
    }
    let previewTimedOut=false;
    const previewTimer=controller&&!options.managedRead?setTimeout(()=>{previewTimedOut=true;controller.abort();},60000):null;
    if(create){creationRequests++;el('wave-configurations-cancel').disabled=true;sync();}
    let result;
    try {result=await originalApi(path,options);}
    catch(error){if(previewTimedOut)throw Object.assign(new Error('A validação demorou mais de 60 segundos. Revalide a lista; nenhum cadastro foi enviado.'),{code:'IMPORT_PREVIEW_TIMEOUT'});throw error;}
    finally {
      clearTimeout(previewTimer);
      if(controller)callerSignal?.removeEventListener('abort',abortFromCaller);
      if(controller)draftControllers.delete(controller);
      if(create){creationRequests--;el('wave-configurations-cancel').disabled=Boolean(saving||creationRequests);sync();}
    }
    if(preview&&epoch!==draftEpoch)throw new DOMException('Discarded wave draft','AbortError');
    if(create&&sameSource()&&match[1]===context) {
      if(match[2]==='import-pipeline')window.raijinImportDiscovery?.saved();
      if(['import-pipeline','prioritized-import'].includes(match[2]))window.raijinMissingImports?.saved(match[2]);
      resetDraft({dynamicAccepted:match[2]==='dynamic'});
      void loadWaveConfigurations();
      if(result.status==='QUEUED')say(()=>inc('pipelineQueued','Pipeline #{{id}} cadastrado na fila da source.',{id:result.pipeline_run_id}));
    }
    return result;
  };
  sync();
  syncSourceMenu();
})();
