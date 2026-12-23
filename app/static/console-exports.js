(() => {
  'use strict';
  const root='/api/console-exports', ids=/^[0-9a-f]{32}$/;
  const labels={PREPARING:'Preparando dados',BUILDING:'Gerando CSV',READY:'Pronto para baixar',FAILED:'Falha',CANCELLED:'Cancelado',EXPIRED:'Expirado/removido'};
  const kinds={'source-report':'relatório consolidado','source-inventory':'inventário da source',
    'project-inventory':'inventário do projeto','wave-manifest':'manifesto da wave',tasks:'tarefas',events:'eventos'};
  function entry(kind,identity){
    const scope=String(identity);
    if(!Object.hasOwn(kinds,kind)||!/^(0|[1-9][0-9]{0,18})$/.test(scope)||BigInt(scope)>9223372036854775807n
      ||(['tasks','events'].includes(kind)?scope!=='0':scope==='0'))return null;
    const path={'source-report':`/api/sources/${scope}/report.csv`,'source-inventory':`/api/sources/${scope}/inventory.csv`,
      'project-inventory':`/api/migration-projects/${scope}/inventory.csv`,'wave-manifest':`/api/waves/${scope}/manifest.csv`,
      tasks:'/api/tasks.csv',events:'/api/events.csv'}[kind];
    return {kind,scope,path};
  }
  let modal, table, message, hint, next, previous, refresh, generation=0, controller, timer, cursor=null, history=[], nextCursor=null;
  let pending=false, selected=null, returnFocus=null, last='', active=false, notice=null, entryButton, entryConsumed=false, openEpoch=0, readInFlight=null, capabilityRead=null;
  const intents=new Map();
  const call=(path,options={})=>window.api(path,options);
  async function read(path,signal,current){
    let note=null;
    const show=text=>{
      if(current!==generation||!shown()||signal.aborted)return;
      if(!note){note=node('p',undefined,'hint');note.dataset.exportReadProgress='';note.setAttribute('role','status');table.before(note)}
      note.textContent=text;
    };
    const slow=setTimeout(()=>show('A consulta está demorando mais que o habitual. Os dados serão exibidos quando disponíveis.'),120000);
    const pendingTimer=setTimeout(()=>show('A consulta continua pendente. Os dados serão exibidos quando disponíveis.'),300000);
    let abort;
    const interrupted=new Promise((_resolve,reject)=>{
      abort=()=>reject(new DOMException('Leitura cancelada','AbortError'));
      if(signal.aborted)abort();else signal.addEventListener('abort',abort,{once:true});
    });
    const fetchRead=()=>window.RaijinPanelReads?.fetchLong
      ?window.RaijinPanelReads.fetchLong(path,{signal,priority:2,managedRead:true,visible:shown,visibilityTarget:modal})
      :call(path,{signal,readTimeoutMs:0});
    try{return await Promise.race([window.RaijinPanelReads?.retryTransient
      ?window.RaijinPanelReads.retryTransient(fetchRead,signal,{visible:shown,visibilityTarget:modal}):fetchRead(),interrupted])}
    finally{clearTimeout(slow);clearTimeout(pendingTimer);note?.remove();signal.removeEventListener('abort',abort)}
  }
  async function mutate(path,options){
    const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),30000);
    try{return await call(path,{...options,signal:controller.signal})}
    catch(error){if(controller.signal.aborted)throw Error('A resposta demorou. O pedido pode ter sido registrado; confira o estado antes de repetir.');throw error}
    finally{clearTimeout(timeout)}
  }
  const node=(tag,text,className)=>{const value=document.createElement(tag);if(text!==undefined)value.textContent=String(text);if(className)value.className=className;return value};
  const shown=()=>modal&&!modal.classList.contains('hidden');
  function stop(){clearTimeout(timer);timer=null;controller?.abort();controller=null;readInFlight=null;capabilityRead=null}
  function close(){stop();generation++;openEpoch++;modal?.classList.add('hidden');returnFocus?.focus?.()}
  function say(text,bad=false,persist=false){message.textContent=String(text);message.className=bad?'error':'hint';if(persist)notice={text:String(text),bad}}
  function ensure(){
    if(modal)return;
    modal=node('div',undefined,'modal hidden');modal.id='console-exports-modal';modal.setAttribute('role','dialog');modal.setAttribute('aria-modal','true');modal.setAttribute('aria-labelledby','console-exports-title');
    const panel=node('div',undefined,'modal-panel wide'),header=node('div',undefined,'modal-header');
    const title=node('h2','Exportações CSV');title.id='console-exports-title';const done=node('button','Fechar','secondary modal-close');done.type='button';done.onclick=close;header.append(title,done);
    hint=node('p','Até 20 pedidos por página, somente deste usuário. Fechar não cancela a geração. Atualizar consulta o estado; não gera outro arquivo.','hint');
    const controls=node('div',undefined,'row');refresh=node('button','Atualizar estado','secondary');refresh.onclick=()=>{notice=null;void load()};
    const first=node('button','Primeira página','secondary');first.onclick=()=>{cursor=null;history=[];void load()};
    previous=node('button','Página anterior','secondary');previous.onclick=()=>{cursor=history.pop()??null;void load()};
    next=node('button','Próxima página','secondary');next.onclick=()=>{if(!nextCursor)return;if(history.length===20)history.shift();history.push(cursor);cursor=nextCursor;void load()};
    controls.append(refresh,first,previous,next);message=node('p');message.setAttribute('role','status');
    entryButton=node('button','Gerar relatório consolidado CSV');entryButton.type='button';entryButton.hidden=true;
    entryButton.id='console-exports-prepare';
    table=node('div',undefined,'report-content');table.style.overflowX='auto';
    panel.append(header,hint,entryButton,controls,message,table);modal.append(panel);document.body.append(modal);
    modal.onclick=event=>{if(event.target===modal)close()};modal.onkeydown=event=>{if(event.key==='Escape'){event.preventDefault();event.stopPropagation();close()}};
  }
  function controls(){refresh.disabled=pending;next.disabled=pending||!nextCursor;previous.disabled=pending||!history.length;entryButton.disabled=pending;table?.querySelectorAll('button').forEach(button=>{button.disabled=pending})}
  function render(data){
    if(!data||data.protocol!==1||!Array.isArray(data.items)||data.items.length>20)throw Error('Resposta de exportações incompatível.');
    nextCursor=typeof data.next==='string'?data.next:null;active=data.items.some(item=>['PREPARING','BUILDING'].includes(item.state));
    const signature=JSON.stringify(data);if(signature===last){controls();return}last=signature;
    const focused=document.activeElement?.dataset?.exportAction,focusJob=document.activeElement?.dataset?.job;
    const grid=node('table'),head=node('tr');for(const title of ['Exportação','Estado','Tamanho','Dados de referência','Ações'])head.append(node('th',title));
    const thead=node('thead');thead.append(head);const body=node('tbody');
    for(const item of data.items){
      if(!ids.test(item.job_id))throw Error('Identidade da exportação incompatível.');
      const nameText=Object.hasOwn(kinds,item.kind)?kinds[item.kind]:String(item.kind??'');
      const row=node('tr'),name=node('td',`${nameText[0]?.toLocaleUpperCase('pt-BR')||''}${nameText.slice(1)} · ${['tasks','events'].includes(item.kind)?'escopo global':'#'+item.scope_id}`);
      name.append(node('small',`\n${item.job_id}`));name.style.overflowWrap='anywhere';
      const state=node('td',labels[item.state]||item.state);if(item.error_code)state.append(node('p',item.error_code,'warning'));
      const reference=item.data_origin==='POSTGRESQL_SNAPSHOT'?'snapshot PostgreSQL':`versão ${item.data_version}`;
      const stamp=node('td',item.data_as_of?`${item.data_as_of} · ${reference}`:item.kind==='source-report'?'Aguardando captura de uma versão publicada':'Aguardando snapshot PostgreSQL');
      stamp.append(node('p',`Disponível até: ${item.expires_at}`,'hint'));const actions=node('td');
      if(item.state==='READY'&&item.download_url!==null){
        const link=node('a','Baixar CSV');link.href=`${root}/${item.job_id}/download`;link.setAttribute('download','');actions.append(link);
      }
      if(['PREPARING','BUILDING'].includes(item.state)){
        const button=node('button','Cancelar','secondary');button.disabled=pending;button.dataset.exportAction='cancel';button.dataset.job=item.job_id;
        button.onclick=()=>void change(item,'cancel');actions.append(button);
      }
      if(item.state!=='EXPIRED'){
        const button=node('button','Remover arquivo','secondary');button.disabled=pending;button.dataset.exportAction='remove';button.dataset.job=item.job_id;
        button.onclick=()=>void change(item,'remove');actions.append(button);
      }
      row.append(name,state,node('td',`${item.size_bytes} bytes`),stamp,actions);body.append(row);
    }
    grid.append(thead,body);table.replaceChildren(data.items.length?grid:node('p','Nenhuma exportação nesta página.','hint'));
    if(['cancel','remove'].includes(focused)&&ids.test(focusJob||''))table.querySelector(`[data-export-action="${focused}"][data-job="${focusJob}"]`)?.focus();
    controls();
  }
  function load(){
    if(!shown()||pending||document.hidden)return;
    const key=JSON.stringify([cursor,selected]);
    if(readInFlight?.key===key)return readInFlight.promise;
    stop();const current=++generation;controller=new AbortController();const signal=controller.signal;
    const task=(async()=>{
    try{
      const data=await read(`${root}?limit=20${cursor?`&after=${encodeURIComponent(cursor)}`:''}`,signal,current);
      if(current!==generation||!shown())return;render(data);if(notice)say(notice.text,notice.bad);else say('Estado consultado. A geração e a limpeza são executadas em segundo plano.');
      if(selected&&data.items.some(item=>item.job_id===selected)){
        const detail=await read(`${root}/${selected}`,signal,current);
        if(current!==generation||!shown())return;
        if(detail.wait_code&&!notice)say(`Aguardando: ${detail.wait_code}. Nenhum arquivo parcial está disponível.`);
      }
    }catch(error){if(!signal.aborted&&current===generation)say(error.message,true)}
    finally{if(current===generation&&shown()&&!document.hidden&&active)timer=setTimeout(()=>void load(),5000)}
    })();
    readInFlight={key,promise:task};
    task.finally(()=>{if(readInFlight?.promise===task)readInFlight=null});
    return task;
  }
  async function open(target=null){
    if(typeof target==='string')target=entry('source-report',target);
    const opening=++openEpoch;
    ensure();stop();generation++;returnFocus=document.activeElement?.closest?.('#settings-menu-options')?document.querySelector('#settings-menu-trigger'):document.activeElement;modal.classList.remove('hidden');modal.querySelector('.modal-close').focus();
    last='';notice=null;table.replaceChildren();entryButton.hidden=true;cursor=null;history=[];nextCursor=null;active=false;controls();say('Consultando configuração das exportações…');
    if(target){
      const scopeText=['tasks','events'].includes(target.kind)?'escopo global':`${target.kind==='project-inventory'?'projeto':target.kind==='wave-manifest'?'wave':'source'} #${target.scope}`;
      entryButton.hidden=false;entryButton.textContent=`Gerar ${kinds[target.kind]} CSV · ${scopeText}`;
      entryButton.onclick=()=>void prepare(target,true);
    }
    const current=generation;controller=new AbortController();const capabilityController=controller,signal=controller.signal;capabilityRead=capabilityController;
    try{
      const capability=await read(`${root}/capabilities`,signal,current);if(current!==generation||!shown())return null;
      if(capabilityRead===capabilityController)capabilityRead=null;
      hint.textContent=capability.ownership_mode==='SHARED_LOCAL'
        ?'Console sem autenticação: pedidos e arquivos são compartilhados pelos usuários locais. Até 20 pedidos por página. Fechar não cancela; Atualizar apenas consulta o estado.'
        :'Até 20 pedidos por página, somente deste usuário. Fechar não cancela a geração. Atualizar consulta o estado; não gera outro arquivo.';
      if(capability.kinds?.some(kind=>kind!=='source-report')&&/^[1-9][0-9]{0,18}$/.test(capability.native_max_output_bytes||''))
        hint.textContent+=` CSV detalhado: limite de ${capability.native_max_output_bytes} bytes por arquivo, definido pelas quotas. Exceder o limite causa falha, sem disponibilizar CSV parcial.`;
      if(!capability?.configured){say(target!==null||capability.async_required?'Geração assíncrona indisponível. Esta entrada não inicia um download legado. Corrija a configuração antes de gerar o CSV.':'Geração assíncrona ainda não configurada. Os links CSV existentes mantêm o modo atual.');return capability}
      if(capability.native_error)say(`O exportador de CSV detalhado está indisponível: ${capability.native_error}. Arquivos prontos continuam disponíveis abaixo.`,true,true);
      await load();
      if(opening!==openEpoch||!shown())return null;
      if(target&&shown()&&!capability.native_error)say(`Este CSV usa geração assíncrona. Clique em “Gerar ${kinds[target.kind]} CSV” para registrar o pedido; abrir esta página não gera arquivos.`,false,true);
      return capability;
    }catch(error){if(!signal.aborted&&current===generation)say(error.message,true);return null}
    finally{if(capabilityRead===capabilityController)capabilityRead=null}
  }
  async function change(item,action){
    if(pending)return;
    if(!window.confirm(action==='cancel'?'Cancelar somente a geração deste CSV? Nenhum arquivo de migração será alterado.':'Remover somente o arquivo CSV gerado? A limpeza será retomável; nenhum objeto, restore ou transferência será alterado.'))return;
    notice=null;pending=true;stop();generation++;controls();const current=generation;
    try{const result=await mutate(`${root}/${item.job_id}${action==='cancel'?'/cancel':''}`,{method:action==='cancel'?'POST':'DELETE',headers:{'content-type':'application/json'},...(action==='cancel'?{body:'{}'}:{})});
      if(current===generation&&shown())say(action==='cancel'
        ?result.cancelled?'Geração cancelada.':'O pedido já mudou de estado; nenhuma geração ativa foi cancelada.'
        :result.retiring?'Remoção solicitada; espaço será liberado após confirmar a limpeza.':'O arquivo já foi retirado.',false,true);
    }catch(error){if(current===generation&&shown())say(error.message,true,true)}
    finally{pending=false;controls();if(shown())void load()}
  }
  function key(){const bytes=crypto.getRandomValues(new Uint8Array(16));return Array.from(bytes,value=>value.toString(16).padStart(2,'0')).join('')}
  async function prepare(target,asyncOnly=false){
    if(pending)return;
    const {path,scope:scopeId,kind}=target;
    pending=true;const capability=await open(asyncOnly?target:null);
    if(!capability){pending=false;controls();return}
    if(!capability.configured){pending=false;controls();if(asyncOnly||capability.async_required||intents.has(path)){say('Geração assíncrona indisponível ou pedido pendente de confirmação. Nenhum download legado foi iniciado.',true,true);return}close();window.location.assign(path);return}
    if((!capability.accepting||!capability.kinds?.includes(kind))&&!intents.has(path)){pending=false;controls();say(`O produtor deste CSV ainda não está disponível. Nenhum cálculo pesado foi iniciado.${capability.native_error?' '+capability.native_error:''}`,false,true);void load();return}
    const current=generation;let requestKey=intents.get(path);
    if(!requestKey){
      if(intents.size>=20){pending=false;controls();say('Há 20 pedidos pendentes de confirmação. Confirme os pedidos anteriores antes de registrar outro CSV.',true,true);return}
      requestKey=key();intents.set(path,requestKey);
    }
    controls();say('Registrando pedido de CSV. Isso não inicia restore nem transferência.');
    try{
      // Preserve bigint source IDs: only the validated decimal token below is
      // inserted as JSON numeric syntax; Number() would silently round it.
      const body=`{"kind":${JSON.stringify(kind)},"scope_id":${scopeId},"request_key":${JSON.stringify(requestKey)}}`;
      const result=await mutate(root,{method:'POST',headers:{'content-type':'application/json'},body});
      intents.delete(path);selected=result.job_id;
      if(current===generation&&shown())say(result.state==='EXPIRED'
        ?'O pedido anterior foi confirmado, mas já expirou. Clique novamente no link de exportação se quiser criar outro pedido.'
        :result.state==='READY'?'Pedido anterior confirmado. O arquivo está pronto para baixar.':'Pedido registrado. Baixe quando o estado for “Pronto para baixar”.',false,true);
    }catch(error){if(current===generation&&shown())say(`${error.message} Clique novamente no link de exportação para consultar/repetir o mesmo pedido.`,true,true)}
    finally{pending=false;controls();if(shown())void load()}
  }
  function mayOpenSettings(){return ['OPERATOR','ADMIN'].includes(window.raijinConsoleRole)}
  function install(){
    const menu=document.querySelector('#settings-menu-options');if(menu&&!document.getElementById('console-exports-menu')){
      const button=node('button');button.id='console-exports-menu';button.type='button';button.setAttribute('role','menuitem');
      const icon=node('span','⇩','settings-menu-icon');icon.setAttribute('aria-hidden','true');
      button.append(icon,node('strong','Exportações CSV'),node('small','Pedidos, downloads e retenção dos arquivos gerados'));
      button.dataset.requiredRole='OPERATOR';button.dataset.hideWhenDenied='';
      button.onclick=()=>{if(!mayOpenSettings())return;window.closeSettingsMenu?.();void open()};menu.append(button);
    }
    document.getElementById('console-exports-menu')?.classList.toggle('hidden',!mayOpenSettings());
    // A direct/bookmarked CSV URL redirects here. Wait for authentication,
    // consult metadata only, and require a separate explicit generation click.
    if(!entryConsumed&&window.raijinConsoleRole){
      const query=new URLSearchParams(location.search),scopes=query.getAll('scope_id');
      const kinds=query.getAll('export'),scopeId=scopes[0];
      const target=kinds.length===1&&scopes.length===1?entry(kinds[0],scopeId):null;
      if(target){
        entryConsumed=true;void open(target);
      }
    }
  }
  document.addEventListener('click',event=>{
    if(event.defaultPrevented||event.button!==0||event.ctrlKey||event.metaKey||event.shiftKey||event.altKey)return;
    const link=event.target.closest?.('a[href]');if(!link)return;const url=new URL(link.href,location.href);
    if(url.origin!==location.origin||url.search||url.hash)return;
    const routes=[[/^\/api\/sources\/([1-9][0-9]*)\/report\.csv$/,'source-report'],
      [/^\/api\/sources\/([1-9][0-9]*)\/inventory\.csv$/,'source-inventory'],
      [/^\/api\/migration-projects\/([1-9][0-9]*)\/inventory\.csv$/,'project-inventory'],
      [/^\/api\/waves\/([1-9][0-9]*)\/manifest\.csv$/,'wave-manifest'],
      [/^\/api\/tasks\.csv$/,'tasks'],[/^\/api\/events\.csv$/,'events']];
    for(const [pattern,kind] of routes){const match=url.pathname.match(pattern),target=match&&entry(kind,match[1]||'0');
      if(target){event.preventDefault();void prepare(target);return}}
  });
  document.addEventListener('visibilitychange',()=>{if(document.hidden){clearTimeout(timer);timer=null}
    else if(shown()&&!capabilityRead)void load()});
  document.addEventListener('raijin:auth-ready',install);
  if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',install,{once:true});else install();
  window.RaijinConsoleExports=Object.freeze({open,close});
})();
