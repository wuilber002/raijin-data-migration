(() => {
  'use strict';
  const root='/api/console-exports', ids=/^[0-9a-f]{32}$/;
  const labels={PREPARING:'Preparando dados',BUILDING:'Gerando CSV',READY:'Pronto para baixar',FAILED:'Falha',CANCELLED:'Cancelado',EXPIRED:'Expirado/removido'};
  let modal, table, message, hint, next, previous, refresh, generation=0, controller, timer, cursor=null, history=[], nextCursor=null;
  let pending=false, selected=null, returnFocus=null, last='', active=false, notice=null, entryButton, entryConsumed=false, openEpoch=0;
  const intents=new Map();
  const call=(path,options={})=>window.api(path,options);
  async function mutate(path,options){
    const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),30000);
    try{return await call(path,{...options,signal:controller.signal})}
    catch(error){if(controller.signal.aborted)throw Error('A resposta demorou. O pedido pode ter sido registrado; confira o estado antes de repetir.');throw error}
    finally{clearTimeout(timeout)}
  }
  const node=(tag,text,className)=>{const value=document.createElement(tag);if(text!==undefined)value.textContent=String(text);if(className)value.className=className;return value};
  const shown=()=>modal&&!modal.classList.contains('hidden');
  function stop(){clearTimeout(timer);timer=null;controller?.abort();controller=null}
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
    modal.onclick=event=>{if(event.target===modal)close()};modal.onkeydown=event=>{if(event.key==='Escape'){event.preventDefault();close()}};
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
      const row=node('tr'),name=node('td',`${item.kind==='source-report'?'Relatório consolidado':item.kind} · #${item.scope_id}`);
      name.append(node('small',`\n${item.job_id}`));name.style.overflowWrap='anywhere';
      const state=node('td',labels[item.state]||item.state);if(item.error_code)state.append(node('p',item.error_code,'warning'));
      const reference=item.data_origin==='POSTGRESQL_SNAPSHOT'?'snapshot PostgreSQL':`versão ${item.data_version}`;
      const stamp=node('td',item.data_as_of?`${item.data_as_of} · ${reference}`:'Aguardando captura de uma versão publicada');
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
  async function load(){
    if(!shown()||pending||document.hidden)return;
    stop();const current=++generation;controller=new AbortController();const signal=controller.signal;
    try{
      const data=await call(`${root}?limit=20${cursor?`&after=${encodeURIComponent(cursor)}`:''}`,{signal});
      if(current!==generation||!shown())return;render(data);if(notice)say(notice.text,notice.bad);else say('Estado consultado. A geração e a limpeza são executadas pelo consolidador.');
      if(selected&&data.items.some(item=>item.job_id===selected)){
        const detail=await call(`${root}/${selected}`,{signal});
        if(current!==generation||!shown())return;
        if(detail.wait_code&&!notice)say(`Aguardando: ${detail.wait_code}. Nenhum arquivo parcial está disponível.`);
      }
    }catch(error){if(!signal.aborted&&current===generation)say(error.message,true)}
    finally{if(current===generation&&shown()&&!document.hidden&&active)timer=setTimeout(()=>void load(),5000)}
  }
  async function open(entryScope=null){
    const opening=++openEpoch;
    ensure();stop();generation++;returnFocus=document.activeElement?.closest?.('#settings-menu-options')?document.querySelector('#settings-menu-trigger'):document.activeElement;modal.classList.remove('hidden');modal.querySelector('.modal-close').focus();
    last='';notice=null;table.replaceChildren();entryButton.hidden=true;cursor=null;history=[];nextCursor=null;active=false;controls();say('Consultando configuração das exportações…');
    if(entryScope!==null){entryButton.hidden=false;entryButton.textContent=`Gerar relatório consolidado CSV · source #${entryScope}`;entryButton.onclick=()=>void prepare(`/api/sources/${entryScope}/report.csv`,entryScope,true)}
    const current=generation;controller=new AbortController();const signal=controller.signal;
    try{
      const capability=await call(`${root}/capabilities`,{signal});if(current!==generation||!shown())return null;
      hint.textContent=capability.ownership_mode==='SHARED_LOCAL'
        ?'Console sem autenticação: pedidos e arquivos são compartilhados pelos usuários locais. Até 20 pedidos por página. Fechar não cancela; Atualizar apenas consulta o estado.'
        :'Até 20 pedidos por página, somente deste usuário. Fechar não cancela a geração. Atualizar consulta o estado; não gera outro arquivo.';
      if(!capability?.configured){say(entryScope!==null?'Geração assíncrona indisponível. Esta entrada não inicia um download legado. Corrija a configuração antes de gerar o CSV.':'Geração assíncrona ainda não configurada. Os links CSV existentes mantêm o modo atual.');return capability}
      await load();
      if(opening!==openEpoch||!shown())return null;
      if(entryScope!==null&&shown())say('Este CSV usa geração assíncrona. Clique em “Gerar relatório consolidado CSV” para registrar o pedido; abrir esta página não gera arquivos.',false,true);
      return capability;
    }catch(error){if(!signal.aborted&&current===generation)say(error.message,true);return null}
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
  async function prepare(path,scopeId,asyncOnly=false){
    if(pending)return;
    pending=true;const capability=await open(asyncOnly?scopeId:null);
    if(!capability){pending=false;controls();return}
    if(!capability.configured){pending=false;controls();if(asyncOnly||intents.has(path)){say('Geração assíncrona indisponível ou pedido pendente de confirmação. Nenhum download legado foi iniciado.',true,true);return}close();window.location.assign(path);return}
    if((!capability.accepting||!capability.kinds?.includes('source-report'))&&!intents.has(path)){pending=false;controls();say('O produtor deste CSV ainda não está disponível. Nenhum cálculo pesado foi iniciado.',false,true);void load();return}
    const current=generation;let requestKey=intents.get(path);
    if(!requestKey){requestKey=key();intents.set(path,requestKey);if(intents.size>20)intents.delete(intents.keys().next().value)}
    controls();say('Registrando pedido de CSV. Isso não inicia restore nem transferência.');
    try{
      // Preserve bigint source IDs: only the validated decimal token below is
      // inserted as JSON numeric syntax; Number() would silently round it.
      if(!/^[1-9][0-9]{0,18}$/.test(scopeId)||BigInt(scopeId)>9223372036854775807n)throw Error('Identidade da source incompatível.');
      const body=`{"kind":"source-report","scope_id":${scopeId},"request_key":${JSON.stringify(requestKey)}}`;
      const result=await mutate(root,{method:'POST',headers:{'content-type':'application/json'},body});
      intents.delete(path);selected=result.job_id;
      if(current===generation&&shown())say(result.state==='EXPIRED'
        ?'O pedido anterior foi confirmado, mas já expirou. Clique novamente no link de exportação se quiser criar outro pedido.'
        :result.state==='READY'?'Pedido anterior confirmado. O arquivo está pronto para baixar.':'Pedido registrado. Baixe quando o estado for “Pronto para baixar”.',false,true);
    }catch(error){if(current===generation&&shown())say(`${error.message} Clique novamente no link de exportação para consultar/repetir o mesmo pedido.`,true,true)}
    finally{pending=false;controls();if(shown())void load()}
  }
  function install(){
    const menu=document.querySelector('#settings-menu-options');if(menu&&!document.getElementById('console-exports-menu')){
      const button=node('button');button.id='console-exports-menu';button.type='button';button.setAttribute('role','menuitem');
      const icon=node('span','⇩','settings-menu-icon');icon.setAttribute('aria-hidden','true');
      button.append(icon,node('strong','Exportações CSV'),node('small','Pedidos, downloads e retenção dos arquivos gerados'));
      button.onclick=()=>{window.closeSettingsMenu?.();void open()};menu.append(button);
    }
    // A direct/bookmarked CSV URL redirects here. Wait for authentication,
    // consult metadata only, and require a separate explicit generation click.
    if(!entryConsumed&&window.raijinConsoleRole){
      const query=new URLSearchParams(location.search),scopes=query.getAll('scope_id');
      const kinds=query.getAll('export'),scopeId=scopes[0];
      if(kinds.length===1&&kinds[0]==='source-report'&&scopes.length===1&&/^[1-9][0-9]{0,18}$/.test(scopeId)&&BigInt(scopeId)<=9223372036854775807n){
        entryConsumed=true;void open(scopeId);
      }
    }
  }
  document.addEventListener('click',event=>{
    if(event.defaultPrevented||event.button!==0||event.ctrlKey||event.metaKey||event.shiftKey||event.altKey)return;
    const link=event.target.closest?.('a[href]');if(!link)return;const url=new URL(link.href,location.href);
    const match=url.origin===location.origin&&url.pathname.match(/^\/api\/sources\/([1-9][0-9]*)\/report\.csv$/);
    if(match&&!url.search&&!url.hash){event.preventDefault();void prepare(url.pathname,match[1])}
  });
  document.addEventListener('visibilitychange',()=>{if(document.hidden)stop();else if(shown())void load()});
  document.addEventListener('raijin:auth-ready',install);
  if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',install,{once:true});else install();
  window.RaijinConsoleExports=Object.freeze({open,close});
})();
