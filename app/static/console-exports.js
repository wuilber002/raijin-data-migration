(() => {
  'use strict';
  const root='/api/console-exports', ids=/^[0-9a-f]{32}$/;
  const kinds=new Set(['source-report','source-inventory','project-inventory','wave-manifest','tasks','events']);
  const states=new Set(['PREPARING','BUILDING','READY','FAILED','CANCELLED','EXPIRED']);
  const copy=(key,values)=>window.t('csvExport.'+key,values);
  const scope=target=>['events','tasks'].includes(target.kind)?copy('global'):
    copy(target.kind==='project-inventory'?'project':target.kind==='wave-manifest'?'wave':'source',{id:target.scope});
  const generate=target=>copy('generate',{kind:copy(target.kind)});
  const stamp=value=>{
    const date=new Date(value);
    return value&&Number.isFinite(date.getTime())?date.toLocaleString(raijinLocale()):'—';
  };
  function byteCount(value){
    if(!/^[0-9]{1,20}$/.test(String(value)))return '—';
    const count=BigInt(value);
    return count===1n?copy('byte'):copy('bytes',{amount:count.toLocaleString(raijinLocale())});
  }
  // Bind only the text node's owner. Changing language must not reset pagination,
  // replace focused controls, replay a request, or restart the polling timer.
  const bindings=new WeakMap();
  function bind(element,render){
    const update=()=>{element.textContent=typeof render==='function'?render():copy(render)};
    window.raijinExplicitLocale?.(element);
    bindings.set(element,update);
    element.dataset.exportCopy='';
    update();
    return element;
  }
  function localize(){
    for(const el of document.querySelectorAll('[data-export-copy]'))bindings.get(el)?.();
  }
  document.addEventListener('raijin:language-changed',localize);
  window.raijinI18nReady?.then(localize);
  const label=(tag,key,style)=>bind(node(tag,undefined,style),key);
  const failure=(error,key)=>{
    const status=error.status===403?'denied':key;
    const code=/^EXPORT_[A-Z0-9_]+$/.test(error.code)?error.code:null;
    return ()=>[copy(error.exportKey||status),code].filter(Boolean).join(' ');
  };
  function entry(kind,identity){
    const scope=String(identity);
    if(!kinds.has(kind)||!/^(0|[1-9][0-9]{0,18})$/.test(scope)||BigInt(scope)>9223372036854775807n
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
      bind(note,()=>window.t('consoleReadProgress.'+text));
    };
    const slow=setTimeout(()=>show('slow'),120000);
    const pendingTimer=setTimeout(()=>show('waiting'),300000);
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
    catch(error){if(controller.signal.aborted)throw Object.assign(new Error('Export timeout'),{exportKey:'timeout'});throw error}
    finally{clearTimeout(timeout)}
  }
  const node=(tag,text,className)=>{const value=document.createElement(tag);if(text!==undefined)value.textContent=String(text);if(className)value.className=className;return value};
  const shown=()=>modal&&!modal.classList.contains('hidden');
  function stop(){clearTimeout(timer);timer=null;controller?.abort();controller=null;readInFlight=null;capabilityRead=null}
  function close(){
    stop();generation++;openEpoch++;modal?.classList.add('hidden');
    window.syncModalScrollLock?.();
    returnFocus?.focus?.();
  }
  function say(text,bad=false,persist=false){bind(message,text);message.className=bad?'error':'hint';if(persist)notice={text,bad}}
  function ensure(){
    if(modal)return;
    modal=node('div',undefined,'modal hidden');modal.id='console-exports-modal';modal.setAttribute('role','dialog');modal.setAttribute('aria-modal','true');modal.setAttribute('aria-labelledby','console-exports-title');
    const panel=node('div',undefined,'modal-panel wide'),header=node('div',undefined,'modal-header');
    const title=label('h2','title');title.id='console-exports-title';const done=label('button','close','secondary modal-close');done.type='button';done.onclick=close;header.append(title,done);
    hint=label('p','private','hint');
    const controls=node('div',undefined,'row');refresh=label('button','refresh','secondary');refresh.onclick=()=>{notice=null;void load()};
    const first=label('button','first','secondary');first.onclick=()=>{cursor=null;history=[];void load()};
    previous=label('button','previous','secondary');previous.onclick=()=>{cursor=history.pop()??null;void load()};
    next=label('button','next','secondary');next.onclick=()=>{if(!nextCursor)return;if(history.length===20)history.shift();history.push(cursor);cursor=nextCursor;void load()};
    controls.append(refresh,first,previous,next);message=node('p');message.setAttribute('role','status');
    entryButton=node('button');entryButton.type='button';entryButton.hidden=true;
    entryButton.id='console-exports-prepare';
    table=node('div',undefined,'report-content');table.style.overflowX='auto';
    panel.append(header,hint,entryButton,controls,message,table);modal.append(panel);document.body.append(modal);
    modal.onclick=event=>{if(event.target===modal)close()};modal.onkeydown=event=>{if(event.key==='Escape'){event.preventDefault();event.stopPropagation();close()}};
  }
  function controls(){refresh.disabled=pending;next.disabled=pending||!nextCursor;previous.disabled=pending||!history.length;entryButton.disabled=pending;table?.querySelectorAll('button').forEach(button=>{button.disabled=pending})}
  function render(data){
    if(!data||data.protocol!==1||!Array.isArray(data.items)||data.items.length>20)throw Object.assign(new Error('Invalid export data'),{exportKey:'invalid'});
    nextCursor=typeof data.next==='string'?data.next:null;active=data.items.some(item=>['PREPARING','BUILDING'].includes(item.state));
    const signature=JSON.stringify(data);if(signature===last){controls();return}
    const focused=document.activeElement?.dataset?.exportAction,focusJob=document.activeElement?.dataset?.job;
    const grid=node('table'),head=node('tr');
    for(const title of ['export','state','size','reference','actions'])head.append(label('th',title));
    const thead=node('thead');thead.append(head);const body=node('tbody');
    for(const item of data.items){
      if(!ids.test(item.job_id))throw Object.assign(new Error('Invalid export ID'),{exportKey:'invalid'});
      const row=node('tr'),name=node('td');
      name.append(label('span',()=>{
        const text=kinds.has(item.kind)?copy(item.kind):String(item.kind??'');
        const title=kinds.has(item.kind)?text.charAt(0).toLocaleUpperCase(raijinLocale())+text.slice(1):text;
        return title+' · '+(['tasks','events'].includes(item.kind)?copy('global'):'#'+item.scope_id);
      }),node('small',item.job_id));
      name.style.overflowWrap='anywhere';
      const state=node('td');
      state.append(label('span',()=>states.has(item.state)?copy(item.state):item.state));
      if(item.error_code)state.append(label('p',()=>item.error_code,'warning'));
      const reference=node('td');
      reference.append(label('span',()=>{
        if(!item.data_as_of)return copy(item.kind==='source-report'?'pendingVersion':'pendingSnapshot');
        const origin=item.data_origin==='POSTGRESQL_SNAPSHOT'?copy('snapshot'):copy('version',{id:item.data_version??'—'});
        return stamp(item.data_as_of)+' · '+origin;
      }),label('p',()=>copy('until',{date:stamp(item.expires_at)}),'hint'));
      const actions=node('td');
      if(item.state==='READY'&&item.download_url!==null){
        const link=label('a','download');link.href=`${root}/${item.job_id}/download`;link.setAttribute('download','');actions.append(link);
      }
      if(['PREPARING','BUILDING'].includes(item.state)){
        const button=label('button','cancel','secondary');button.disabled=pending;button.dataset.exportAction='cancel';button.dataset.job=item.job_id;
        button.onclick=()=>void change(item,'cancel');actions.append(button);
      }
      if(item.state!=='EXPIRED'){
        const button=label('button','remove','secondary');button.disabled=pending;button.dataset.exportAction='remove';button.dataset.job=item.job_id;
        button.onclick=()=>void change(item,'remove');actions.append(button);
      }
      row.append(name,state,label('td',()=>byteCount(item.size_bytes)),reference,actions);body.append(row);
    }
    grid.append(thead,body);table.replaceChildren(data.items.length?grid:label('p','empty','hint'));
    last=signature;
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
      if(current!==generation||!shown())return;render(data);if(notice)say(notice.text,notice.bad);else say('checked');
      if(selected&&data.items.some(item=>item.job_id===selected)){
        const detail=await read(`${root}/${selected}`,signal,current);
        if(current!==generation||!shown())return;
        if(detail.wait_code&&!notice)say(()=>copy('waiting',{code:detail.wait_code}));
      }
    }catch(error){if(!signal.aborted&&current===generation)say(failure(error,'readError'),true)}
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
    window.syncModalScrollLock?.();
    last='';notice=null;table.replaceChildren();entryButton.hidden=true;cursor=null;history=[];nextCursor=null;active=false;controls();bind(hint,()=> '');say('checking');
    if(target){
      entryButton.hidden=false;bind(entryButton,()=>generate(target)+' · '+scope(target));
      entryButton.onclick=()=>void prepare(target,true);
    }
    const current=generation;controller=new AbortController();const capabilityController=controller,signal=controller.signal;capabilityRead=capabilityController;
    try{
      const capability=await read(`${root}/capabilities`,signal,current);if(current!==generation||!shown())return null;
      if(capabilityRead===capabilityController)capabilityRead=null;
      bind(hint,()=>{
        const info=copy(capability.ownership_mode==='SHARED_LOCAL'?'shared':'private');
        const max=capability.native_max_output_bytes;
        return capability.kinds?.some(kind=>kind!=='source-report')&&/^[1-9][0-9]{0,18}$/.test(max||'')
          ?info+' '+copy('limit',{size:byteCount(max)}):info;
      });
      if(!capability?.configured){say(target!==null||capability.async_required?'unavailable':'unconfigured');return capability}
      if(capability.native_error)say(()=>copy('nativeError',{code:capability.native_error}),true,true);
      await load();
      if(opening!==openEpoch||!shown())return null;
      if(target&&shown()&&!capability.native_error)say(()=>copy('entry',{action:generate(target)}),false,true);
      return capability;
    }catch(error){if(!signal.aborted&&current===generation)say(failure(error,'readError'),true);return null}
    finally{if(capabilityRead===capabilityController)capabilityRead=null}
  }
  async function change(item,action){
    if(pending)return;
    const opening=openEpoch;
    const prompt=()=>({message:copy(action==='cancel'?'confirmCancel':'confirmRemove'),
      confirmLabel:copy(action==='cancel'?'cancelAction':'remove')});
    const accepted=await window.confirmLocalizedAction(prompt,true);
    if(!accepted||opening!==openEpoch||!shown()||pending||
       !table.querySelector(`[data-export-action="${action}"][data-job="${item.job_id}"]`))return;
    notice=null;pending=true;stop();generation++;controls();const current=generation;
    try{const result=await mutate(`${root}/${item.job_id}${action==='cancel'?'/cancel':''}`,{method:action==='cancel'?'POST':'DELETE',headers:{'content-type':'application/json'},...(action==='cancel'?{body:'{}'}:{})});
      if(current===generation&&shown())say(action==='cancel'
        ?result.cancelled?'cancelled':'changed'
        :result.retiring?'retiring':'removed',false,true);
    }catch(error){if(current===generation&&shown())say(failure(error,'failed'),true,true)}
    finally{pending=false;controls();if(shown())void load()}
  }
  function key(){const bytes=crypto.getRandomValues(new Uint8Array(16));return Array.from(bytes,value=>value.toString(16).padStart(2,'0')).join('')}
  async function prepare(target,asyncOnly=false){
    if(pending)return;
    const {path,scope:scopeId,kind}=target;
    pending=true;const capability=await open(asyncOnly?target:null);
    if(!capability){pending=false;controls();return}
    if(!capability.configured){pending=false;controls();if(asyncOnly||capability.async_required||intents.has(path)){say('noLegacy',true,true);return}close();window.location.assign(path);return}
    if((!capability.accepting||!capability.kinds?.includes(kind))&&!intents.has(path)){pending=false;controls();say(()=>[copy('noProducer'),capability.native_error].filter(Boolean).join(' '),false,true);void load();return}
    const current=generation;let requestKey=intents.get(path);
    if(!requestKey){
      if(intents.size>=20){pending=false;controls();say('tooMany',true,true);return}
      requestKey=key();intents.set(path,requestKey);
    }
    controls();say('submitting');
    try{
      // Preserve bigint source IDs: only the validated decimal token below is
      // inserted as JSON numeric syntax; Number() would silently round it.
      const body=`{"kind":${JSON.stringify(kind)},"scope_id":${scopeId},"request_key":${JSON.stringify(requestKey)}}`;
      const result=await mutate(root,{method:'POST',headers:{'content-type':'application/json'},body});
      intents.delete(path);selected=result.job_id;
      if(current===generation&&shown())say(result.state==='EXPIRED'?'expired':result.state==='READY'?'ready':'submitted',false,true);
    }catch(error){
      const detail=failure(error,'failed');
      if(current===generation&&shown())say(()=>copy('retry',{detail:detail()}),true,true);
    }
    finally{pending=false;controls();if(shown())void load()}
  }
  function mayOpenSettings(){return ['OPERATOR','ADMIN'].includes(window.raijinConsoleRole)}
  function install(){
    const menu=document.querySelector('#settings-menu-options');if(menu&&!document.getElementById('console-exports-menu')){
      const button=node('button');button.id='console-exports-menu';button.type='button';button.setAttribute('role','menuitem');
      const icon=node('span','⇩','settings-menu-icon');icon.setAttribute('aria-hidden','true');
      button.append(icon,label('strong','title'),label('small','description'));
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
