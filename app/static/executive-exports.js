(() => {
  'use strict';
  const root='/api/executive-exports', ids=/^[0-9a-f]{32}$/;
  const active=new Set(['QUEUED','WAITING']);
  const labels={QUEUED:'Pedido registrado',WAITING:'Aguardando resumo persistido',READY:'Pronto para baixar',FAILED:'Falha',CANCELLED:'Cancelado',EXPIRED:'Expirado'};
  const reasons={EXECUTIVE_MODEL_NOT_PROMOTED:'O resumo deste projeto ainda precisa de liberação administrativa.',
    EXECUTIVE_SNAPSHOT_NOT_AVAILABLE:'O resumo ainda não está disponível; a preparação não foi iniciada por este pedido.',
    EXECUTIVE_SNAPSHOT_NOT_CURRENT:'Aguardando uma versão atualizada do resumo.',
    EXECUTIVE_INVENTORY_NOT_CURRENT:'Aguardando a conclusão/publicação do discovery.',
    EXECUTIVE_INVENTORY_NOT_COMPLETE:'O inventário ainda está incompleto ou indisponível.',
    EXECUTIVE_EXPORT_STORAGE_FULL:'O limite de armazenamento foi atingido. Um arquivo anterior válido foi preservado.',
    EXECUTIVE_EXPORT_SIZE_LIMIT:'O CSV excede o limite de tamanho.',
    EXECUTIVE_EXPORT_SOURCE_LIMIT:'O projeto excede o limite de sources por relatório.',
    EXECUTIVE_SNAPSHOT_INVALID:'O contrato dos dados precisa de revisão administrativa.'};
  const intents=new Map();
  let modal,content,message,createButton,refreshButton,project=0,epoch=0,timer=null,pending=false,returnFocus=null;
  const node=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=String(text);if(cls)n.className=cls;return n};
  const shown=()=>modal&&!modal.classList.contains('hidden');
  const path=()=>`/api/migration-projects/${project}/executive-exports`;
  function stop(){clearTimeout(timer);timer=null}
  function close(){
    stop();epoch++;pending=false;
    if(modal){if(window.closeModal)window.closeModal('#executive-exports-modal');else modal.classList.add('hidden')}
    returnFocus?.focus?.();
  }
  function ensure(){
    if(modal)return;
    modal=node('div',undefined,'modal hidden');modal.id='executive-exports-modal';modal.setAttribute('role','dialog');modal.setAttribute('aria-modal','true');modal.setAttribute('aria-labelledby','executive-exports-title');
    const panel=node('div',undefined,'modal-panel wide'),header=node('div',undefined,'modal-header');
    const title=node('h2','CSV executivo');title.id='executive-exports-title';header.append(title);
    const done=node('button','Fechar','secondary modal-close');done.type='button';done.onclick=close;header.append(done);
    const hint=node('p','Uma linha por source. Geração manual independente de agenda e PAR, sem varrer o inventário. A referência dos dados está indicada em cada arquivo. Fechar não cancela o pedido.','hint');
    const controls=node('div',undefined,'row');createButton=node('button','Gerar novo CSV');createButton.type='button';createButton.id='executive-export-create';createButton.onclick=()=>void create(intents.get(project)?.registered===true);
    refreshButton=node('button','Atualizar estado','secondary');refreshButton.type='button';refreshButton.onclick=()=>void refresh();controls.append(createButton,refreshButton);
    message=node('p');message.setAttribute('role','status');content=node('div',undefined,'report-content');content.style.overflowX='auto';
    panel.append(header,hint,controls,message,content);modal.append(panel);document.body.append(modal);
    modal.onclick=e=>{if(e.target===modal)close()};modal.onkeydown=e=>{if(e.key==='Escape'){e.stopPropagation();close()}};
  }
  function controls(){createButton.disabled=pending;refreshButton.disabled=pending;createButton.textContent=intents.has(project)&&!intents.get(project).registered?'Tentar mesmo pedido':'Gerar novo CSV';content?.querySelectorAll('button').forEach(button=>{button.disabled=pending})}
  async function call(url,options={}){
    const controller=new AbortController(),deadline=setTimeout(()=>controller.abort(),15000);
    try{return await window.api(url,{...options,signal:controller.signal,cache:'no-store'})}
    catch(error){if(controller.signal.aborted)throw Error('A resposta demorou. O pedido pode ter sido registrado; use o mesmo pedido para tentar novamente.');throw error}
    finally{clearTimeout(deadline)}
  }
  function render(data){
    if(!data||!Array.isArray(data.items)||data.items.length>20)throw Error('Resposta do CSV executivo incompatível.');
    const table=node('table'),head=node('tr');for(const label of ['Estado','Referência dos dados','Arquivo','Ações'])head.append(node('th',label));
    const thead=node('thead');thead.append(head);const body=node('tbody');
    for(const item of data.items){
      if(!ids.test(item.id)||Number(item.project_id)!==project)throw Error('Identidade do CSV executivo incompatível.');
      const row=node('tr'),state=node('td',labels[item.state]||'Estado indisponível');
      if(item.error_code)state.append(node('p',reasons[item.error_code]||'Consulte o estado do resumo persistido.','hint'));
      const reference=node('td',item.data_as_of?`${item.data_as_of} · versão ${item.data_version}`:'Ainda sem uma versão completa disponível');
      const file=node('td',item.size_bytes==null?'—':`${item.rows} source(s) · ${item.size_bytes} bytes`),actions=node('td');
      if(item.state==='READY'&&item.download_url){const link=node('a','Baixar CSV');link.href=`${root}/${item.id}/download`;link.setAttribute('download','');actions.append(link)}
      if(active.has(item.state)){const button=node('button','Cancelar pedido','secondary');button.type='button';button.onclick=()=>void cancel(item.id);actions.append(button)}
      row.append(state,reference,file,actions);body.append(row);
    }
    table.append(thead,body);content.replaceChildren(data.items.length?table:node('p','Nenhum CSV solicitado para este projeto.'));
    return data.items.some(item=>active.has(item.state));
  }
  async function refresh(){
    if(!shown()||pending)return;stop();const current=epoch;pending=true;controls();
    try{
      const data=await call(path());if(current!==epoch||!shown())return;
      const waiting=render(data);if(waiting)timer=setTimeout(()=>void refresh(),3000);
    }catch(error){if(current===epoch&&shown())message.textContent=`Não foi possível atualizar: ${error.message}`}
    finally{if(current===epoch){pending=false;controls()}}
  }
  async function create(fresh=false){
    if(!shown()||pending)return;stop();const current=epoch,selected=project;pending=true;
    let intent=intents.get(selected);
    if(fresh||!intent){intent={key:crypto.randomUUID().replaceAll('-',''),registered:false};intents.set(selected,intent)}
    controls();
    if(intent.registered){pending=false;controls();return refresh()}
    try{
      const result=await call(path(),{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({request_key:intent.key})});
      if(!result||!ids.test(result.id)||Number(result.project_id)!==selected)throw Error('Pedido retornado incompatível.');
      intent.registered=true;
      if(current!==epoch||!shown())return;
      message.textContent='Pedido registrado. O download será disponibilizado somente após o arquivo completo ser salvo.';
    }catch(error){if(current===epoch&&shown())message.textContent=`Não foi possível confirmar o pedido: ${error.message}. Clique em tentar o mesmo pedido; nenhum pedido novo será criado.`}
    finally{if(current===epoch){pending=false;controls();void refresh()}}
  }
  async function cancel(id){
    if(!shown()||pending||!ids.test(id))return;stop();const current=epoch;pending=true;controls();
    try{await call(`${root}/${id}/cancel`,{method:'POST'});if(current===epoch)message.textContent='Estado do cancelamento atualizado. Um CSV já concluído permanece disponível.'}
    catch(error){if(current===epoch)message.textContent=`Cancelamento não confirmado: ${error.message}`}
    finally{if(current===epoch){pending=false;controls();void refresh()}}
  }
  function open(identity,start=true){
    if(!Number.isSafeInteger(identity)||identity<=0)return;
    ensure();stop();epoch++;project=identity;pending=false;returnFocus=document.activeElement;content.replaceChildren();message.textContent='';
    if(window.openModal)window.openModal('#executive-exports-modal');else modal.classList.remove('hidden');controls();
    if(start)void create();else void refresh();
  }
  window.RaijinExecutiveExports={open,close,retry:()=>create(false)};
  document.addEventListener('raijin:project-changed',()=>{if(shown())close()});
  window.exportProjectExecutiveSummaryCsv=()=>{
    const selected=Number(document.querySelector('#project-executive-summary-export')?.dataset.projectId||0);
    if(selected)open(selected);
  };
  const requested=new URLSearchParams(window.location.search).get('executive_csv_project');
  if(requested&&/^[1-9][0-9]*$/.test(requested))open(Number(requested),false);
})();
