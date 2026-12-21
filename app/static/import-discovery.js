/* Explicit exact-key discovery. No AWS call on file selection or preview. */
(() => {
  'use strict';
  const preview=document.getElementById('import-pipeline-wave-preview');
  if(!preview)return;
  const host=document.createElement('div');host.id='import-discovery-feedback';host.setAttribute('aria-live','polite');
  preview.after(host);
  let active=null, epoch=0, timer=null, missing=0, after=0, failures=0, readController=null, readSequence=0;
  const labels={PENDING:'Aguardando consulta',FOUND:'Encontrada',ALREADY_KNOWN:'Já descoberta',
    NOT_FOUND:'Não encontrada no S3',ACCESS_DENIED:'Acesso negado — existência não confirmada',
    TEMPORARY_FAILURE:'Falha temporária ou de consulta — retente após revisar',UNAVAILABLE:'Já reservada ou processada'};
  const states={QUEUED:'Na fila',RUNNING:'Consultando',COMPLETED:'Consulta concluída',FAILED:'Falha',
    CANCELLED:'Cancelada',EXPIRED:'Prazo expirado',CONSUMED:'Configuração salva'};
  function validPage(data,identity,position){
    return data&&data.draft_id===identity.id&&Object.hasOwn(states,data.state)&&['total','completed','found'].every(key=>Number.isSafeInteger(data[key])&&data[key]>=0)
      &&data.completed<=data.total&&data.found<=data.completed&&Array.isArray(data.items)&&data.items.length<=100
      &&data.items.every((item,index)=>item&&item.draft_id===identity.id
        &&item.sequence===position+index+1&&item.sequence<=data.total
        &&typeof item.object_key==='string'&&Object.hasOwn(labels,item.state)
        &&(item.code==null||typeof item.code==='string'))
      &&(data.next_after===null||data.items.length>0&&data.next_after===position+data.items.length&&data.next_after<data.total)
      &&typeof data.expires_at==='string'&&Number.isFinite(Date.parse(data.expires_at));
  }
  const current=(identity,token)=>active===identity&&epoch===token&&String(selectedSource)===identity.source;
  const path=identity=>`/api/sources/${identity.source}/waves/import-discovery/${identity.id}`;
  const identifier=()=>{
    if(crypto.randomUUID)return crypto.randomUUID();
    const data=crypto.getRandomValues(new Uint8Array(16));data[6]=(data[6]&15)|64;data[8]=(data[8]&63)|128;
    const hex=[...data].map(value=>value.toString(16).padStart(2,'0')).join('');
    return `${hex.slice(0,8)}-${hex.slice(8,12)}-${hex.slice(12,16)}-${hex.slice(16,20)}-${hex.slice(20)}`;
  };
  async function release(identity){
    if(!identity||identity.saved)return;
    try{await api(path(identity),{method:'DELETE',keepalive:true});}catch(_error){/* TTL is the durable backstop. */}
  }
  function reset(){
    clearTimeout(timer);timer=null;++epoch;missing=0;after=0;failures=0;
    ++readSequence;readController?.abort();readController=null;
    const previous=active;active=null;host.replaceChildren();void release(previous);
    window.raijinWaveCreationState?.sync();
  }
  function offer(){
    if(active||!missing)return;
    host.innerHTML=`<p>Você pode consultar somente as chaves ausentes, sem varrer o bucket. Nenhum restore ou transferência será iniciado.</p><button type="button" class="secondary" data-discover>Descobrir ${fmt(missing)} ${missing===1?'objeto':'objetos'} no S3</button>`;
  }
  function draw(data){
    const focus=['[data-first]','[data-more]','[data-reload]','[data-again]']
      .find(selector=>host.contains(document.activeElement)&&document.activeElement.matches(selector));
    const panel=host.closest('.modal-panel'),scroll=panel?.scrollTop;
    window.raijinWaveCreationState?.sync();
    const done=data.state==='COMPLETED';
    host.innerHTML=`<div class="wave-configuration-save-status" role="status">${!done&&['QUEUED','RUNNING'].includes(data.state)?'<span class="wave-configuration-save-spinner" aria-hidden="true"></span>':''}<span>Discovery pontual: ${escape(states[data.state]||data.state)} · ${fmt(data.completed)}/${fmt(data.total)} consultado(s), ${fmt(data.found)} encontrado(s).</span></div>
      <p class="hint">Última resposta recebida em ${escape(new Date().toLocaleString(raijinLocale()))}.</p>
      <p>Proteção temporária até ${escape(new Date(data.expires_at).toLocaleString(raijinLocale()))}. Salvar nova configuração continua sendo uma ação separada.</p>
      <ul>${data.items.map(item=>`<li><code>${escape(item.object_key)}</code> — ${escape(labels[item.state]||item.state)}${item.code?` (${escape(item.code)})`:''}</li>`).join('')}</ul>
      ${after?'<button type="button" class="secondary" data-first>Primeiros resultados</button>':''}
      ${data.next_after?`<button type="button" class="secondary" data-more="${data.next_after}">Mais resultados</button>`:''}
      ${done?'<button type="button" class="secondary" data-reload>Atualizar acompanhamento</button>':''}
      ${['FAILED','EXPIRED'].includes(data.state)?'<p class="warning">Revise a causa antes de tentar novamente. Após expirar, será necessário revalidar o import.</p><button type="button" class="secondary" data-again>Revalidar e tentar novamente</button>':''}`;
    if(focus)host.querySelector(focus)?.focus({preventScroll:true});
    if(panel)panel.scrollTop=scroll;
  }
  async function poll(identity,token){
    if(!current(identity,token))return;
    clearTimeout(timer);
    readController?.abort();const controller=new AbortController();readController=controller;
    const sequence=++readSequence, position=after;
    const valid=()=>current(identity,token)&&sequence===readSequence&&!controller.signal.aborted;
    const done=window.RaijinPanelReads?.progress?.(host,controller.signal)||(()=>{});
    try{
      const url=`${path(identity)}?after=${position}`;
      const data=window.RaijinPanelReads?.fetchLong
        ? await window.RaijinPanelReads.fetchLong(url,{signal:controller.signal,priority:1,visible:()=>current(identity,token)})
        : await api(url,{signal:controller.signal,readTimeoutMs:0});
      if(!valid())return;
      if(!validPage(data,identity,position))throw new Error('Resposta de acompanhamento inválida');
      failures=0;identity.state=data.state;draw(data);
      if(['QUEUED','RUNNING'].includes(data.state)){timer=setTimeout(()=>void poll(identity,token),1500);return;}
      if(data.state==='COMPLETED'&&!identity.revalidated){
        identity.revalidated=true;
        await previewImportPipelineFile();
        if(valid()&&missing)host.insertAdjacentHTML('beforeend','<p class="warning">Ainda há chaves ausentes. Confira os resultados antes de salvar.</p><button type="button" class="secondary" data-again>Revalidar e tentar novamente</button>');
      }
    }catch(error){
      if(!valid()||error.name==='AbortError')return;
      failures++;
      host.querySelector('[data-discovery-error]')?.remove();
      const message=document.createElement('p');message.dataset.discoveryError='';message.className='warning';
      message.textContent=`Não foi possível atualizar o acompanhamento: ${error.message}. A operação pode continuar no servidor.`;
      host.append(message);
      if(failures<4)timer=setTimeout(()=>void poll(identity,token),Math.min(15000,1500*2**failures));
      else message.insertAdjacentHTML('beforeend',' <button type="button" class="secondary" data-reload>Consultar novamente</button>');
    }finally{done();if(readController===controller)readController=null;}
  }
  async function start(){
    if(active||!missing||!importPipelineContent)return;
    const source=String(selectedSource),content=importPipelineContent,startEpoch=epoch;
    if(!await ask(`Consultar no S3 somente os ${fmt(missing)} objetos ausentes? Os encontrados serão acrescentados ao inventário e protegidos por até 30 minutos. Nenhum pipeline, restore ou transferência será iniciado.`))return;
    if(active||epoch!==startEpoch||String(selectedSource)!==source||content!==importPipelineContent)return;
    const identity={id:identifier(),source,content,state:'QUEUED'},token=++epoch;
    active=identity;after=0;
    window.raijinWaveCreationState?.sync();
    host.textContent='Enviando discovery pontual…';
    try{
      await api(path(identity),{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(originalPayload())});
      if(!current(identity,token)){void release(identity);return;}
      await poll(identity,token);
    }catch(error){
      if(!current(identity,token)){void release(identity);return;}
      host.textContent=`Não foi possível confirmar o envio: ${error.message}.`;
      host.insertAdjacentHTML('beforeend',' <button type="button" class="secondary" data-reload>Verificar operação</button>');
    }
  }
  async function retry(){
    const identity=active,token=epoch;
    if(!identity)return;
    if(identity.state==='EXPIRED'){reset();await previewImportPipelineFile();return;}
    if(!await ask('Tentar novamente somente as chaves com falha? Os objetos já encontrados continuarão protegidos até o prazo exibido.'))return;
    if(!current(identity,token))return;
    try{
      await api(`${path(identity)}/retry`,{method:'POST'});
      if(!current(identity,token)){void release(identity);return;}
      identity.state='QUEUED';identity.revalidated=false;after=0;
      await poll(identity,token);
    }catch(error){if(current(identity,token))say(`Discovery pontual: ${error.message}`,true);}
  }
  const originalPayload=importPipelinePayload;
  importPipelinePayload=function(){
    const data=originalPayload();
    if(active?.state==='COMPLETED'&&active.content===importPipelineContent&&active.source===String(selectedSource))data.discovery_draft_id=active.id;
    return data;
  };
  window.raijinImportDiscovery=Object.freeze({
    pending(){return Boolean(active&&['QUEUED','RUNNING'].includes(active.state));},
    previewed(data){missing=Number(data.missing||0);if(!active){host.replaceChildren();offer();}},
    saved(){if(active)active.saved=true;},
  });
  host.addEventListener('click',event=>{
    if(event.target.closest('[data-discover]'))void start();
    if(event.target.closest('[data-reload]')&&active)void poll(active,epoch);
    const more=event.target.closest('[data-more]');
    if(more&&active){after=Number(more.dataset.more);void poll(active,epoch);}
    if(event.target.closest('[data-first]')&&active){after=0;void poll(active,epoch);}
    if(event.target.closest('[data-again]'))void retry();
  });
  document.addEventListener('raijin:wave-draft-reset',reset);
  document.addEventListener('raijin:source-changed',reset);
  document.getElementById('import-pipeline-file').addEventListener('change',reset,true);
  document.getElementById('wave-creation-method').addEventListener('change',()=>{if(document.getElementById('wave-creation-method').value!=='import-pipeline')reset();});
})();
