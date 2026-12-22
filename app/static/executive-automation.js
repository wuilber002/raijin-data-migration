(() => {
  'use strict';
  const root='/api/admin/executive-automation', intents=new Map();
  let modal,form,secret,notice,summary,table,pages,previewText,cfg=null,epoch=0,pending=false,timer=null,cursor=-1,dirty=false,changed=false,readId=0,reader=null;
  let previewTimer=null,previewReader=null,previewId=0,draftValid=false;
  const el=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=String(text);if(cls)n.className=cls;return n};
  const shown=()=>modal&&!modal.classList.contains('hidden');
  const fields=()=>Object.fromEntries([...form.elements].filter(n=>n.name).map(n=>[n.name,n]));
  const stamp=(v,zone=cfg?.timezone||'America/Sao_Paulo')=>{if(!v)return '—';try{return new Date(v).toLocaleString(window.raijinLocale?.()||'pt-BR',{timeZone:zone})}catch(_){return new Date(v).toLocaleString('pt-BR',{timeZone:'UTC'})+' UTC (fuso indisponível no navegador)'}};
  function schedule(){clearTimeout(timer);if(shown())timer=setTimeout(()=>{if(pending||document.hidden)schedule();else load(false)},10_000)}
  function close(){epoch++;reader?.abort();previewReader?.abort();clearTimeout(timer);clearTimeout(previewTimer);secret.value='';if(window.closeModal)window.closeModal('#executive-automation-modal');else modal.classList.add('hidden')}
  const confirm=async text=>{const token=epoch,approved=window.ask?Boolean(await window.ask(text)):window.confirm(text);return approved&&token===epoch&&shown()};
  function ensure(){
    if(modal)return;
    modal=el('section',undefined,'modal hidden');modal.id='executive-automation-modal';modal.setAttribute('role','dialog');modal.setAttribute('aria-modal','true');modal.setAttribute('aria-labelledby','executive-automation-title');
    const panel=el('div',undefined,'modal-panel wide');panel.style.maxHeight='calc(100vh - 2rem)';panel.style.overflow='auto';
    const title=el('h2','Automation — CSV executivo');title.id='executive-automation-title';panel.append(title);
    panel.append(el('h3','Exportação do Resumo Executivo'));
    panel.append(el('p','Um arquivo fixo por projeto em <prefixo>/report/<projeto>-report.csv. O nome é reservado na primeira solicitação e permanece estável mesmo após renomear o projeto. A agenda respeita a validade mínima do CSV. O download manual continua independente da agenda e da PAR.','hint'));
    summary=el('p');summary.id='executive-automation-state';panel.append(summary);
    form=el('form');form.id='executive-automation-settings';
    form.style.display='grid';form.style.gridTemplateColumns='repeat(auto-fit,minmax(180px,1fr))';form.style.gap='.7rem';
    for(const [name,label,type,value] of [['enabled','Ativar agenda','checkbox',''],['cron','Cron (mínimo 15 minutos)','text','0 * * * *'],['timezone','Fuso IANA','text','America/Sao_Paulo'],['prefix','Prefixo OCI','text','raijin'],['include_archived','Incluir projetos arquivados','checkbox','']]){
      const wrap=el('label',undefined,'field'),input=el('input');input.name=name;input.type=type;
      if(type!=='checkbox'){input.required=true;input.value=value;input.maxLength=name==='prefix'?512:name==='cron'?160:80}
      wrap.append(el('span',label),input);form.append(wrap);
    }
    const save=el('button','Salvar agenda');save.type='submit';form.append(save);panel.append(form);
    previewText=el('p',undefined,'hint');previewText.id='executive-automation-preview';previewText.setAttribute('role','status');panel.append(previewText);
    form.addEventListener('input',event=>{dirty=true;if(['cron','timezone'].includes(event.target.name))queuePreview();controls()});
    form.addEventListener('submit',event=>{event.preventDefault();if(!cfg||changed||pending||!draftValid||!form.reportValidity())return;const f=fields();
      command('/settings',{revision:cfg.revision,enabled:f.enabled.checked,cron:f.cron.value,timezone:f.timezone.value,prefix:f.prefix.value,include_archived:f.include_archived.checked});
    });
    const parForm=el('form');parForm.id='executive-automation-par-form';parForm.className='row';
    const label=el('label',undefined,'field');label.append(el('span','PAR de prefixo/bucket com leitura e escrita (não é a PAR dos bundles)'));
    secret=el('input');secret.type='password';secret.autocomplete='off';secret.required=true;secret.maxLength=3500;secret.name='par_url';label.append(secret);
    const savePar=el('button','Salvar/substituir PAR');savePar.type='submit';parForm.append(label,savePar);panel.append(parForm);
    parForm.addEventListener('submit',async event=>{event.preventDefault();if(!cfg||pending||!parForm.reportValidity())return;
      if(cfg.par_configured&&!await confirm('Substituir a PAR local? Os envios pendentes serão reavaliados. A PAR anterior não será revogada na OCI.'))return;
      const value=secret.value;secret.value='';await command('/par',{revision:cfg.revision,par_url:value,confirm_replace:cfg.par_configured});
    });
    const actions=el('div',undefined,'row');panel.append(actions);
    for(const [id,text,handler] of [
      ['refresh','Atualizar estado',async()=>{if(dirty&&!await confirm('Descartar as edições não salvas e atualizar?'))return;cursor=-1;await load(true)}],
      ['run','Publicar CSVs agora',()=>intent('/run')],
      ['test','Testar leitura e sobrescrita da PAR',async()=>{if(await confirm('Este teste criará e sobrescreverá somente _raijin-access-test.csv em <prefixo>/report/. Nenhum relatório de projeto será apagado. Continuar?'))await intent('/test',{confirm_write:true})}],
      ['remove','Remover PAR configurada',async()=>{if(await confirm('Remover apenas a PAR armazenada no Raijin? A agenda ficará bloqueada sem PAR. O cron será preservado; nenhum objeto ou permissão será excluído na OCI.'))await command('/par/remove',{revision:cfg.revision,confirm:true})}]
    ]){const button=el('button',text,'secondary');button.type='button';button.dataset.action=id;button.addEventListener('click',handler);actions.append(button)}
    notice=el('p',undefined,'hint');notice.id='executive-automation-message';notice.setAttribute('role','status');panel.append(notice);
    table=el('div',undefined,'report-content');table.style.overflowX='auto';pages=el('div',undefined,'row');panel.append(table,pages);
    const footer=el('div',undefined,'row');footer.style.justifyContent='flex-end';const done=el('button','Fechar','secondary');done.type='button';done.addEventListener('click',close);footer.append(done);panel.append(footer);modal.append(panel);document.body.append(modal);
    modal.addEventListener('click',e=>{if(e.target===modal)close()});
    new MutationObserver(()=>{if(!shown()){epoch++;reader?.abort();previewReader?.abort();clearTimeout(timer);clearTimeout(previewTimer);secret.value=''}}).observe(modal,{attributes:true,attributeFilter:['class']});
    document.addEventListener('keydown',event=>{if(event.key==='Escape'&&shown())close()});
    controls();
  }
  function controls(){
    if(!modal)return;
    modal.querySelectorAll('button,input').forEach(n=>{if(n.textContent==='Fechar')return;n.disabled=pending||!cfg});
    if(cfg){
      fields().enabled.disabled=pending||(!cfg.par_configured&&!fields().enabled.checked);
      form.querySelector('button').disabled=pending||changed||!draftValid;
      for(const action of ['run','test','remove'])modal.querySelector('[data-action="'+action+'"]').disabled=pending||!cfg.par_configured||changed;
      for(const action of ['run','test'])modal.querySelector('[data-action="'+action+'"]').disabled=pending||!cfg.par_configured||changed||dirty;
    }
    // A failed first GET must leave a way to retry without enabling mutations.
    modal.querySelector('[data-action="refresh"]').disabled=pending;
  }
  async function call(path,options={}){
    if(!window.api)throw Error('API da console indisponível.');
    return window.api(root+path,options);
  }
  function queuePreview(){
    clearTimeout(previewTimer);previewReader?.abort();draftValid=false;
    previewText.textContent='Validando cron e fuso do formulário…';
    previewTimer=setTimeout(previewDraft,350);
  }
  async function readSchedule(expression,zone,signal,target,owner){
    const done=window.RaijinPanelReads.progress(target,signal);
    try{
      const path=root+'/preview?'+new URLSearchParams({cron:expression,timezone:zone});
      const data=await window.RaijinPanelReads.fetchLong(path,{
        signal,visible:()=>!owner.classList.contains('hidden'),visibilityTarget:owner});
      if(data?.timezone!==zone||!Array.isArray(data.next_occurrences)||!data.next_occurrences.length
          ||data.next_occurrences.some(value=>typeof value!=='string'||!Number.isFinite(Date.parse(value))))
        throw new Error('Resposta de agenda incompatível.');
      return data.next_occurrences;
    }finally{done()}
  }
  async function previewDraft(){
    if(!shown()||!cfg)return;
    const token=epoch,read=++previewId,f=fields(),zone=f.timezone.value;
    const controller=new AbortController();previewReader=controller;
    try{
      const dates=await readSchedule(f.cron.value,zone,controller.signal,previewText,modal);
      if(token!==epoch||read!==previewId||controller.signal.aborted||!shown())return;
      draftValid=true;previewText.textContent='Prévia do formulário (ainda não salvo): '+dates.map(v=>stamp(v,zone)).join(' · ');
    }catch(error){if(token===epoch&&read===previewId&&!controller.signal.aborted&&shown()){draftValid=false;previewText.textContent='Cron/fuso não confirmado: '+error.message}}
    finally{if(token===epoch&&read===previewId&&!controller.signal.aborted&&shown())controls()}
  }
  async function load(reset=false,preserveDraft=false){
    const token=epoch,read=++readId;clearTimeout(timer);reader?.abort();const controller=new AbortController();reader=controller;
    const done=window.RaijinPanelReads.progress(summary,controller.signal);
    try{
      const data=await window.RaijinPanelReads.fetchLong(root+(cursor<0?'':'?after='+cursor),
        {signal:controller.signal,visible:shown,visibilityTarget:modal});
      if(token!==epoch||read!==readId||controller.signal.aborted||!shown())return;
      if(reset||!cfg){const keep=preserveDraft&&dirty;cfg=data.config;changed=false;if(!keep){dirty=false;draftValid=true;previewReader?.abort();clearTimeout(previewTimer);const f=fields();for(const name of Object.keys(f)){if(f[name].type==='checkbox')f[name].checked=Boolean(cfg[name]);else f[name].value=cfg[name]}previewText.textContent='Horários da configuração salva: '+cfg.next_occurrences.map(v=>stamp(v,cfg.timezone)).join(' · ')}}
      else changed=data.config.revision!==cfg.revision;
      const current=data.config;
      summary.textContent=(current.effective_enabled?'Agenda ativa':current.enabled?'Agenda bloqueada: PAR não configurada':'Agenda desativada')+' · PAR: '+(current.par_configured?'configurada':'não configurada')+' · Fuso: '+current.timezone+' · Última execução da agenda: '+stamp(current.last_scheduled_at,current.timezone)+' · Próximas execuções: '+current.next_occurrences.map(v=>stamp(v,current.timezone)).join(' · ');
      if(data.cycle)summary.textContent+=' · Lote mais recente: '+data.cycle.state+' · '+data.cycle.enumerated+' projeto(s) processado(s)';
      if(changed)notice.textContent='A configuração mudou em outra sessão. Atualize antes de salvar ou enviar.';
      else if(notice.textContent==='Carregando configuração e estado…'||notice.textContent.startsWith('Não foi possível atualizar:'))notice.textContent='';
      const rows=el('table'),head=el('thead'),hr=el('tr');['Projeto / arquivo fixo','Geração','Envio','Último sucesso / referência','Diagnóstico'].forEach(text=>hr.append(el('th',text)));head.append(hr);rows.append(head);
      const body=el('tbody');for(const item of data.items){const tr=el('tr');[item.project_name+' · '+(item.filename||'nome indisponível'),item.generation_state,item.state+' · tentativa '+item.attempts+'/3'+' · tempo desde o pedido: '+(item.duration_seconds||0)+'s · atualizado: '+stamp(item.updated_at),stamp(item.last_success_at)+' / '+stamp(item.last_data_as_of)+(item.last_success_at&&item.last_config_revision!==current.revision?' (configuração anterior)':''),[item.error_code,item.http_status?'HTTP '+item.http_status:'',item.request_id?'Request ID: '+item.request_id:'',item.state==='PENDING'||item.state==='WAITING'?'Próxima tentativa: '+stamp(item.available_at):''].filter(Boolean).join(' · ')||'—'].forEach(value=>tr.append(el('td',value)));body.append(tr)}
      if(!data.items.length){const tr=el('tr'),td=el('td','Nenhuma publicação solicitada.');td.colSpan=5;tr.append(td);body.append(tr)}rows.append(body);table.replaceChildren(rows);pages.replaceChildren();
      if(cursor>=0){const first=el('button','Primeira página','secondary');first.addEventListener('click',()=>{cursor=-1;load(false)});pages.append(first)}
      if(data.next_cursor!==null){const next=el('button','Próxima página','secondary');next.addEventListener('click',()=>{cursor=data.next_cursor;load(false)});pages.append(next)}
    }catch(error){if(token===epoch&&read===readId&&!controller.signal.aborted&&shown())notice.textContent='Não foi possível atualizar: '+error.message}
    finally{done();if(token===epoch&&read===readId&&!controller.signal.aborted&&shown()){controls();schedule()}}
  }
  async function command(path,body){
    if(pending||!cfg||!shown())return false;
    const token=epoch;pending=true;controls();notice.textContent='Registrando solicitação…';
    try{
      await call(path,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)});
      if(token===epoch&&shown()){notice.textContent='Solicitação registrada. O controlador executará o trabalho em segundo plano.';await load(true,path!=='/settings')}
      return true;
    }catch(error){if(token===epoch&&shown())notice.textContent='Não confirmado: '+error.message+'. Se necessário, tente novamente com o mesmo botão.';return false}
    finally{pending=false;if(shown())controls()}
  }
  async function intent(path,extra={}){
    if(!cfg||pending)return;
    if(!intents.has(path))intents.set(path,crypto.randomUUID().replaceAll('-',''));
    if(await command(path,{revision:cfg.revision,request_key:intents.get(path),...extra}))intents.delete(path);
  }
  async function open(){
    if(!['OPERATOR','ADMIN'].includes(window.raijinConsoleRole))return;
    ensure();epoch++;clearTimeout(timer);clearTimeout(previewTimer);previewReader?.abort();cursor=-1;cfg=null;dirty=false;changed=false;draftValid=false;controls();
    notice.textContent='Carregando configuração e estado…';if(window.openModal)window.openModal('#executive-automation-modal');else modal.classList.remove('hidden');
    await load(true);
  }
  const menu=document.querySelector('#settings-menu-options');
  if(menu){const button=el('button',undefined);button.type='button';button.setAttribute('role','menuitem');button.dataset.requiredRole='OPERATOR';button.dataset.executiveAutomation='';
    button.dataset.hideWhenDenied='';const role=()=>{const allowed=['OPERATOR','ADMIN'].includes(window.raijinConsoleRole);button.classList.toggle('hidden',!allowed);button.disabled=!allowed};role();document.addEventListener('raijin:auth-ready',role);
    button.append(el('span','◷','settings-menu-icon'),el('strong','Automation'),el('small','CSV executivo · agenda e PAR'));button.addEventListener('click',()=>{window.closeSettingsMenu?.();if(window.RaijinExecutiveReports)window.RaijinExecutiveReports.open();else open()});menu.append(button)}
  window.RaijinExecutiveAutomation={open,close,readSchedule};
})();
