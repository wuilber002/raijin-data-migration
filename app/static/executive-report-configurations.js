(() => {
  'use strict';
  const root='/api/admin/executive-report-configurations';
  const el=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=String(text);if(cls)n.className=cls;return n};
  let modal,panel,list,notice,editor,form,editNotice,fields,projectCombo,projectList,preview,editorStatus;
  let items=[],catalog=[],selected=new Set(),editing=null,busy=false,timer,reader,projectReader,epoch=0,editEpoch=0,previewTimer,previewReader;
  const intents=new Map(),downloads=new Map();
  const shown=()=>modal&&!modal.classList.contains('hidden');
  const editorShown=()=>editor&&!editor.classList.contains('hidden');
  const call=(path='',options={})=>window.api(root+path,options);
  async function read(path,controller,token){
    let note=null;
    const warn=text=>{
      if(token!==epoch||controller.signal.aborted||!shown())return;
      if(!note){note=el('p',undefined,'hint');note.setAttribute('role','status');note.dataset.reportReadProgress='';list.before(note)}
      note.textContent=text;
    };
    const slow=setTimeout(()=>warn('A consulta está demorando mais que o habitual. Os dados serão exibidos quando disponíveis.'),120000);
    const waiting=setTimeout(()=>warn('A consulta continua pendente. Os dados serão exibidos quando disponíveis.'),300000);
    const cleanup=()=>{clearTimeout(slow);clearTimeout(waiting);note?.remove()};
    controller.signal.addEventListener('abort',cleanup,{once:true});
    const fetchRead=()=>window.RaijinPanelReads.fetchLong(root+path,{
      signal:controller.signal,managedRead:true,visible:shown,visibilityTarget:modal});
    try{return await (window.RaijinPanelReads.retryTransient
      ?window.RaijinPanelReads.retryTransient(fetchRead,controller.signal,{visible:shown,visibilityTarget:modal}):fetchRead())}
    finally{cleanup();controller.signal.removeEventListener('abort',cleanup)}
  }
  async function command(path,body,method='POST'){
    const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),30000);
    try{return await call(path,{method,headers:{'Content-Type':'application/json'},body:JSON.stringify(body),signal:controller.signal})}
    finally{clearTimeout(timeout)}
  }
  const stamp=(v,zone)=>{if(!v)return '—';try{return new Date(v).toLocaleString('pt-BR',zone?{timeZone:zone}:{})}catch(_){return new Date(v).toISOString()}};
  const led=enabled=>{const n=window.RaijinStatusLed.create({state:enabled?'success':'off',label:enabled?'Ativado':'Desativado'});n.classList.add('report-export-led');return n};
  const button=(text,fn)=>{const n=el('button',text);n.type='button';n.addEventListener('click',fn);return n};
  function show(node){if(window.openModal)window.openModal('#'+node.id);else node.classList.remove('hidden')}
  function hide(node){if(window.closeModal)window.closeModal('#'+node.id);else node.classList.add('hidden')}
  function errorText(error){return error.name==='AbortError'?'Tempo limite de comunicação. Confira o estado na lista antes de repetir.':(error.code?error.code+': ':'')+error.message}
  async function confirm(text){return window.ask?Boolean(await window.ask(text)):window.confirm(text)}
  function controls(){
    if(panel)for(const n of panel.querySelectorAll('button'))n.disabled=busy;
    if(form)for(const n of form.querySelectorAll('input,select,button'))n.disabled=busy;
    if(editor&&!busy)editor.querySelector('[data-revoke]').disabled=!editing?.par_configured;
    if(projectCombo&&!busy)projectCombo.disabled=!projectCombo.options.length;
  }
  function close(){if(busy)return;epoch++;reader?.abort();projectReader?.abort();clearTimeout(timer);if(editorShown())closeEditor();hide(modal)}
  function closeEditor(){if(busy)return;editEpoch++;previewReader?.abort();clearTimeout(previewTimer);fields.par_url.value='';hide(editor)}
  function ensure(){
    if(modal)return;
    const style=el('style');style.textContent='.report-export-led{margin-right:.5rem}.report-export-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:.8rem}.report-export-grid label{display:flex;flex-direction:column;gap:.3rem}.report-export-projects li{display:flex;justify-content:space-between;align-items:center;gap:1rem;padding:.3rem 0}.report-export-actions{position:relative}.report-export-actions[open]{min-width:145px}.report-export-actions button{display:block;margin:.25rem 0;width:100%}.report-export-scroll{overflow:auto;max-height:45vh}.report-export-scroll table{width:100%;min-width:850px}.report-export-scroll th,.report-export-scroll td{text-align:left;vertical-align:middle}.report-export-scroll th:first-child,.report-export-scroll td:first-child{min-width:130px;white-space:nowrap}.report-export-scroll th:nth-child(2){width:20%}.report-export-scroll th:nth-child(3){width:24%}.report-export-scroll th:nth-child(4){width:30%}.report-export-scroll td{overflow-wrap:anywhere}.report-export-schedule{font-weight:700}.report-export-last-run strong{display:block}.report-export-last-run .hint{margin-top:.25rem}';document.head.append(style);
    modal=el('section',undefined,'modal hidden');modal.id='executive-reports-modal';modal.setAttribute('role','dialog');modal.setAttribute('aria-modal','true');modal.setAttribute('aria-labelledby','executive-reports-title');
    style.textContent+='.report-export-scroll .hint{font-size:.82rem;line-height:1.35}.report-export-actions>summary{list-style:none;display:inline-block;cursor:pointer;font-size:1.3rem;padding:.25rem .4rem}.report-export-actions>summary::-webkit-details-marker{display:none}';
    panel=el('div',undefined,'modal-panel wide');panel.style.maxHeight='calc(100vh - 2rem)';panel.style.overflow='auto';
    const heading=el('div',undefined,'row'),title=el('h2','Automation');title.id='executive-reports-title';heading.append(title,button('Fechar',close));panel.append(heading,el('h3','Report Executivo - Export'));
    panel.append(el('p','Crie configurações independentes para reunir os projetos selecionados em um único CSV. Cada configuração tem agenda, nome de arquivo e PAR próprios. A agenda exige PAR; o export manual também disponibiliza o download local.','hint'));
    panel.append(el('p','Até 16 configurações, com até 500 projetos e 8 MiB por CSV.','hint'));
    const actions=el('div',undefined,'row');actions.append(button('Adicionar configuração',()=>openEditor(null)),button('Atualizar lista',()=>load()));panel.append(actions);
    notice=el('p');notice.setAttribute('role','status');notice.id='executive-reports-notice';panel.append(notice);
    const catalogStatus=el('p',undefined,'hint');catalogStatus.id='executive-projects-status';catalogStatus.setAttribute('role','status');
    const received=el('p',undefined,'hint');received.id='executive-reports-received';
    panel.append(catalogStatus,received);
    list=el('div',undefined,'report-export-scroll');panel.append(list);
    const legacy=el('p',undefined,'hint');legacy.id='executive-reports-legacy';panel.append(legacy,button('Revisar automação anterior',()=>{close();window.RaijinExecutiveAutomation?.open()}));
    modal.append(panel);document.body.append(modal);
    editor=el('section',undefined,'modal hidden');editor.id='executive-report-editor';editor.setAttribute('role','dialog');editor.setAttribute('aria-modal','true');editor.setAttribute('aria-labelledby','executive-report-editor-title');
    const box=el('div',undefined,'modal-panel wide');box.style.maxHeight='calc(100vh - 2rem)';box.style.overflow='auto';
    form=el('form');form.id='executive-report-form';fields={};
    const editorHeading=el('header',undefined,'report-editor-heading'),editorTitle=el('h2');editorTitle.id='executive-report-editor-title';
    const enabled=el('label',undefined,'report-editor-activation'),check=el('input');check.type='checkbox';check.name='enabled';fields.enabled=check;
    editorStatus=el('span',undefined,'report-editor-status');enabled.append(check,el('span','Ativar agendamento'),editorStatus);check.addEventListener('change',renderEditorStatus);
    editorHeading.append(editorTitle,enabled);form.append(editorHeading);
    const grid=el('div',undefined,'report-export-grid report-editor-general');
    for(const [name,label,max] of [['name','Nome da configuração',120],['export_filename','Nome do arquivo exportado (.csv)',184],['timezone','Fuso do agendamento',80],['prefix','Prefixo no bucket OCI',512]]){
      const wrap=el('label'),input=el('input');input.name=name;input.type='text';input.required=true;input.maxLength=max;wrap.append(el('span',label),input);grid.append(wrap);fields[name]=input;
    }
    form.append(grid);
    const body=el('div',undefined,'report-editor-body'),projects=el('section',undefined,'report-editor-project-section');projects.append(el('h3','Selecionar projetos para exportar'));
    const projectRow=el('div',undefined,'report-editor-project-picker');projectCombo=el('select');projectCombo.id='executive-report-project';projectCombo.setAttribute('aria-label','Projeto para adicionar');
    const addProject=button('Adicionar',()=>{if(projectCombo.value){selected.add(Number(projectCombo.value));renderProjects()}});addProject.setAttribute('aria-label','Adicionar projeto');
    projectList=el('ul',undefined,'report-export-projects');projectList.setAttribute('aria-label','Projetos selecionados');projectRow.append(projectCombo,addProject,projectList);projects.append(projectRow);
    const schedule=el('section',undefined,'report-editor-schedule');schedule.append(el('h3','Agendamento'));const cronGrid=el('div',undefined,'report-editor-cron');
    const sequence=(n,start=0)=>Array.from({length:n},(_,i)=>[String(i+start),String(i+start).padStart(2,'0')]);
    const months=['Janeiro','Fevereiro','Março','Abril','Maio','Junho','Julho','Agosto','Setembro','Outubro','Novembro','Dezembro'];
    const options=[['minute','Minutos',sequence(60)],['hour','Horas',[['*','Todas as horas'],...sequence(24)]],
      ['day','Dia do mês',[['*','Todos os dias'],...sequence(31,1)]],
      ['month','Mês',[['*','Todos os meses'],...months.map((name,i)=>[String(i+1),String(i+1).padStart(2,'0')+' - '+name])]],
      ['weekday','Dia da semana',[['*','Todos os dias'],...['Domingo','Segunda','Terça','Quarta','Quinta','Sexta','Sábado'].map((s,i)=>[String(i),s])]]];
    for(const [name,label,values] of options){const wrap=el('label',undefined,'report-editor-cron-field'),select=el('select');select.name=name;for(const [value,text] of values){const opt=el('option',text);opt.value=value;select.append(opt)}wrap.append(el('span',label),select);cronGrid.append(wrap);fields[name]=select;select.addEventListener('change',queuePreview)}
    schedule.append(cronGrid);preview=el('div',undefined,'report-editor-preview hint');preview.setAttribute('role','status');body.append(projects,schedule,preview);form.append(body);fields.timezone.addEventListener('input',queuePreview);
    form.append(el('p','Intervalo mínimo: 15 minutos. Dia do mês e dia da semana seguem a semântica OR quando ambos forem definidos. Horários perdidos geram no máximo uma execução de recuperação.','report-editor-cron-note hint'));
    const parSection=el('section',undefined,'report-editor-par');parSection.append(el('h3','PAR de exportação'));
    const secretLabel=el('label','PAR OCI com leitura e escrita — informe apenas para configurar ou substituir','report-editor-par-label'),secret=el('input');secret.id='executive-report-par';secretLabel.htmlFor=secret.id;secret.type='password';secret.name='par_url';secret.autocomplete='new-password';secret.maxLength=3500;fields.par_url=secret;
    const parRow=el('div',undefined,'report-editor-par-row'),revoke=button('Revogar/remover PAR do Raijin',revokePar);revoke.dataset.revoke='';parRow.append(secret,revoke);parSection.append(secretLabel,parRow);
    parSection.append(el('p','A PAR fica criptografada e nunca é exibida novamente. Removê-la aqui desativa a agenda, mas não revoga a credencial na OCI. Para revogação efetiva, use o console da OCI.','hint'),el('p','O destino é <prefixo>/report/<arquivo>. Envios substituem esse mesmo objeto; renomear ou excluir a configuração não apaga objetos antigos.','hint'));form.append(parSection);
    editNotice=el('p');editNotice.id='executive-report-editor-notice';editNotice.setAttribute('role','status');form.append(editNotice);
    const footer=el('div',undefined,'report-editor-footer'),save=el('button','Salvar configuração');save.type='submit';footer.append(save,button('Cancelar',closeEditor));form.append(footer);box.append(form);editor.append(box);document.body.append(editor);form.addEventListener('submit',saveEditor);
    document.addEventListener('keydown',event=>{if(event.key!=='Escape'||!shown()||document.querySelector('#confirm-modal:not(.hidden)'))return;event.preventDefault();event.stopImmediatePropagation();if(editorShown())closeEditor();else close()},true);
  }
  function renderEditorStatus(){editorStatus.replaceChildren(led(fields.enabled.checked));editor.querySelector('#executive-report-editor-title').textContent=editing?'Editar configuração':'Nova configuração'}
  function projectEntry(id,label){const row=el('li'),remove=button('×',()=>{selected.delete(id);renderProjects()});remove.className='report-editor-remove-project';remove.setAttribute('aria-label','Remover projeto '+label);row.append(remove,el('span',label));return row}
  function renderProjects(){
    const previous=projectCombo.value;projectCombo.replaceChildren();projectList.replaceChildren();
    for(const project of catalog){
      if(selected.has(project.id))projectList.append(projectEntry(project.id,project.name+(project.archived_at?' (arquivado)':'')));
      else {const opt=el('option',project.name+(project.archived_at?' (arquivado)':''));opt.value=project.id;projectCombo.append(opt)}
    }
    for(const id of selected)if(!catalog.some(p=>p.id===id))projectList.append(projectEntry(id,'Projeto indisponível #'+id));
    if([...projectCombo.options].some(o=>o.value===previous))projectCombo.value=previous;controls();
  }
  function cron(){return ['minute','hour','day','month','weekday'].map(n=>fields[n].value).join(' ')}
  function queuePreview(){clearTimeout(previewTimer);previewReader?.abort();preview.textContent='Validando agenda…';previewTimer=setTimeout(previewSchedule,300)}
  async function previewSchedule(){
    if(!editorShown())return;
    const token=editEpoch,expression=cron(),zone=fields.timezone.value;
    const controller=new AbortController(),{signal}=controller;
    previewReader=controller;
    const current=()=>!signal.aborted&&previewReader===controller&&token===editEpoch&&editorShown()
      &&expression===cron()&&zone===fields.timezone.value;
    try{
      const occurrences=await window.RaijinExecutiveAutomation.readSchedule(expression,zone,signal,preview,editor);
      if(!current())return;
      const dates=el('ul');
      for(const value of occurrences)dates.append(el('li',stamp(value,zone)));
      preview.replaceChildren(el('p','Próximas execuções ('+zone+'):'),dates);
    }catch(error){
      if(current())preview.textContent=(error.status===422?'Agenda inválida: ':'Prévia indisponível: ')+errorText(error);
    }finally{
      if(previewReader===controller)previewReader=null;
    }
  }
  function openEditor(row){
    if(busy)return;editEpoch++;editing=row;selected=new Set(row?.project_ids||[]);
    fields.name.value=row?.name||'';fields.export_filename.value=row?.filename||'resumo-executivo.csv';fields.timezone.value=row?.timezone||'America/Sao_Paulo';fields.prefix.value=row?.prefix||'raijin';fields.enabled.checked=Boolean(row?.enabled);fields.par_url.value='';
    (row?.cron||'0 * * * *').split(/\s+/).forEach((value,i)=>{const select=fields[['minute','hour','day','month','weekday'][i]];for(const opt of select.querySelectorAll('[data-current-only]'))opt.remove();if(![...select.options].some(o=>o.value===value)){const opt=el('option',value+' (agenda atual)');opt.value=value;opt.dataset.currentOnly='true';opt.disabled=true;select.append(opt)}select.value=value});
    editNotice.textContent=row?.par_configured?'PAR configurada. Deixe o campo em branco para mantê-la.':'PAR não configurada. A agenda permanece indisponível até configurá-la.';
    renderEditorStatus();renderProjects();show(editor);queuePreview();
  }
  async function saveEditor(event){
    event.preventDefault();if(busy||!form.reportValidity())return;
    if(!selected.size){editNotice.textContent='Adicione ao menos um projeto.';return}
    if(fields.enabled.checked&&!editing?.par_configured&&!fields.par_url.value){editNotice.textContent='Configure uma PAR para ativar a agenda, ou salve desativada para export manual.';return}
    const token=editEpoch;
    if(editing?.par_configured&&fields.par_url.value&&!await confirm('Substituir a PAR armazenada? Isso não revoga a PAR anterior na OCI.'))return;
    if(token!==editEpoch)return;
    const body={name:fields.name.value,export_filename:fields.export_filename.value,project_ids:[...selected],cron:cron(),timezone:fields.timezone.value,prefix:fields.prefix.value,enabled:fields.enabled.checked};
    if(editing)body.revision=editing.revision;if(fields.par_url.value){body.par_url=fields.par_url.value;body.confirm_replace=Boolean(editing?.par_configured)}
    busy=true;controls();editNotice.textContent='Salvando configuração…';
    try{const result=await command(editing?'/'+editing.id:'',body);fields.par_url.value='';busy=false;closeEditor();notice.textContent='Configuração salva. Arquivo: '+result.filename;await load()}
    catch(error){editNotice.textContent='Salvamento não confirmado: '+errorText(error)+' O formulário foi preservado.'}finally{busy=false;controls()}
  }
  async function revokePar(){
    if(busy||!editing?.par_configured)return;const token=editEpoch;
    if(!await confirm('Remover a PAR armazenada e desativar a agenda? As demais edições deste formulário não serão salvas. Para revogação efetiva, use a OCI.'))return;
    if(token!==editEpoch)return;busy=true;controls();
    try{editing=await command('/'+editing.id+'/par/remove',{revision:editing.revision,confirm:true});fields.enabled.checked=false;fields.par_url.value='';renderEditorStatus();editNotice.textContent='PAR removida do Raijin; agenda desativada. Você pode configurar uma nova PAR e salvar.';await load()}
    catch(error){editNotice.textContent=errorText(error)}finally{busy=false;controls()}
  }
  function render(){
    const openMenus=new Set([...list.querySelectorAll('details[open]')].map(menu=>menu.dataset.configuration));
    const {scrollTop,scrollLeft}=list;
    const active=list.contains(document.activeElement)?document.activeElement:null;
    const focusedId=active?.closest('tr')?.querySelector('details')?.dataset.configuration;
    let replacement;
    if(!items.length){list.replaceChildren(el('p','Nenhuma configuração criada.'));return}
    const table=el('table'),head=el('thead'),hr=el('tr');for(const text of ['Status','Nome da configuração','Agendamento','Última execução','Ações']){const th=el('th',text);th.scope='col';hr.append(th)}head.append(hr);table.append(head);const body=el('tbody');
    for(const row of items){const tr=el('tr'),state=el('td');state.append(led(row.enabled),document.createTextNode(row.enabled?'Ativado':'Desativado'));const name=el('td');name.append(el('strong',row.name),el('div',row.filename,'hint'));
      if(row.file_available){const link=el('a','Baixar CSV atual');link.href=root+'/'+row.id+'/download?sequence='+row.file_sequence;link.download=row.filename;name.append(link,el('div','Gerado: '+stamp(row.file_generated_at),'hint'),el('div','Referência mais antiga dos dados: '+stamp(row.file_data_as_of),'hint'))}
      const schedule=el('td');schedule.append(el('div',row.schedule_description||'Agendamento personalizado (consulte Editar)','report-export-schedule'),el('div',row.timezone,'hint'),el('div','Próxima: '+stamp(row.next_due_at,row.timezone),'hint'));
      const execution=el('td',undefined,'report-export-last-run');renderExecution(execution,row);
      const actions=el('td'),menu=el('details',undefined,'report-export-actions'),summary=el('summary','…');summary.setAttribute('aria-label','Ações de '+row.name);menu.dataset.configuration=row.id;menu.open=openMenus.has(row.id);menu.append(summary);
      for(const [key,label,action] of [['edit','Editar',()=>openEditor(row)],['delete','Deletar',()=>mutate(row,'delete')],['export','Export',()=>mutate(row,'export')],[row.enabled?'disable':'enable',row.enabled?'Desativar':'Ativar',()=>mutate(row,'enabled')]]){
        const control=button(label,()=>{menu.open=false;action()});
        control.dataset.reportAction=key;
        menu.append(control);
        if(focusedId===row.id&&active?.dataset.reportAction===key)replacement=control;
      }
      if(focusedId===row.id&&active){
        if(active.matches('summary'))replacement=summary;
        if(active.matches('a[download]'))replacement=name.querySelector('a[download]');
      }
      actions.append(menu);tr.append(state,name,schedule,execution,actions);body.append(tr);
    }
    table.append(body);list.replaceChildren(table);controls();
    replacement?.focus({preventScroll:true});
    list.scrollTop=scrollTop;list.scrollLeft=scrollLeft;
  }
  function renderExecution(cell,row){
    const j=row.job;
    if(!j){cell.append(el('span','Nenhuma execução realizada.','hint'));return}
    const delivered=j.http_status>=200&&j.http_status<300;
    const states={BUILDING:'Preparando o CSV…',READY:row.par_configured?'CSV pronto; aguardando envio à OCI.':'CSV pronto para download.',UPLOADING:'Enviando o CSV à OCI…',SUCCEEDED:delivered?'CSV enviado à OCI com sucesso.':'CSV gerado com sucesso.',FAILED:'Não foi possível concluir a exportação.',SUPERSEDED:'Execução substituída após alteração da configuração.'};
    cell.append(el('strong',states[j.state]||'Estado da execução indisponível.'));
    if(j.state==='BUILDING')cell.append(el('div',`${j.projects_done}/${j.projects_total} projeto(s) processado(s).`,'hint'));
    if(j.created_at)cell.append(el('div','Início: '+stamp(j.created_at,row.timezone),'hint'));
    if(j.updated_at)cell.append(el('div',(['SUCCEEDED','FAILED','SUPERSEDED'].includes(j.state)?'Finalizada: ':'Atualizada: ')+stamp(j.updated_at,row.timezone),'hint'));
    if(j.error_code){
      const messages={REPORT_SUMMARY_PENDING:'Aguardando a atualização dos resumos dos projetos.',REPORT_PREPARATION_TIMEOUT:'O prazo para preparar o CSV foi excedido.',REPORT_PUBLICATION_TIMEOUT:'O prazo para enviar o CSV foi excedido.',REPORT_SIZE_LIMIT:'O relatório excedeu o limite de tamanho ou de linhas.',REPORT_SOURCE_LIMIT:'Um projeto excedeu o limite de sources.',REPORT_CONFIG_CHANGED:'A configuração foi alterada.',PAR_RECONCILE_REQUIRED:'Verificando na OCI o resultado do envio anterior.',MAINTENANCE_ACTIVE:'Aguardando o término da manutenção.'};
      cell.append(el('div',messages[j.error_code]||(j.state==='BUILDING'&&j.error_code.startsWith('EXECUTIVE_')?'Aguardando um resumo válido dos projetos.':'Consulte o detalhe técnico da execução.'),'hint'),el('div','Código: '+j.error_code,'hint'));
    }
    if(j.http_status||j.request_id)cell.append(el('div',(j.http_status?'HTTP '+j.http_status:'')+(j.request_id?' · Request ID: '+j.request_id:''),'hint'));
    if(j.state==='READY'&&j.attempts)cell.append(el('div','Tentativas: '+j.attempts+'/3 · Próxima verificação: '+stamp(j.available_at,row.timezone),'hint'));
    if(j.revision!==undefined&&row.revision!==undefined&&j.revision!==row.revision)cell.append(el('div','A configuração foi alterada desde esta execução.','hint'));
  }
  async function mutate(row,action){
    if(busy)return;const token=epoch;
    if(action==='delete'&&!await confirm('Deletar a configuração “'+row.name+'”? O objeto já enviado à OCI não será apagado.'))return;
    if(token!==epoch||busy||!shown())return;
    const body={revision:row.revision};let path='/'+row.id+'/'+action,method='POST';
    if(action==='delete'){path='/'+row.id;method='DELETE';body.confirm=true}if(action==='enabled')body.enabled=!row.enabled;
    const intentId=row.id+':'+row.revision;
    if(action==='export'){if(!intents.has(intentId))intents.set(intentId,crypto.randomUUID().replaceAll('-',''));body.request_key=intents.get(intentId)}
    busy=true;controls();notice.textContent='Registrando solicitação…';
    try{const result=await command(path,body,method);
      if(action==='export'){intents.delete(intentId);downloads.set(row.id,result.sequence);notice.textContent='Export solicitado. Acompanhe o processamento abaixo; o download será iniciado quando o arquivo estiver pronto.'}
      else notice.textContent=action==='delete'?'Configuração deletada.':'Estado da configuração atualizado.';await load();
    }catch(error){notice.textContent='Não confirmado: '+errorText(error)}finally{busy=false;controls()}
  }
  async function download(row){
    const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),30000);
    try{const response=await fetch(root+'/'+row.id+'/download?sequence='+row.file_sequence,{credentials:'same-origin',cache:'no-store',signal:controller.signal});
      if(!response.ok)throw Error('HTTP '+response.status+'. Use o link Baixar CSV atual.');
      const blob=await response.blob(),url=URL.createObjectURL(blob),link=el('a');link.href=url;link.download=row.filename;document.body.append(link);link.click();link.remove();setTimeout(()=>URL.revokeObjectURL(url),30000);
    }finally{clearTimeout(timeout)}
  }
  async function load(){
    if(!shown())return;const token=epoch;reader?.abort();const controller=new AbortController();reader=controller;
    let success=false;
    try{const data=await read('',controller,token);if(token!==epoch||controller.signal.aborted||reader!==controller||!shown())return;
      if(!data||!Array.isArray(data.items)||data.items.length>16||data.items.some(row=>!row||typeof row!=='object'||Array.isArray(row)))throw Error('Resposta da lista de configurações incompatível.');
      const previous=items,changed=JSON.stringify(items)!==JSON.stringify(data.items);items=data.items;
      try{if(changed||!list.childElementCount)render()}catch(error){items=previous;throw error}
      if(notice.textContent.startsWith('Erro ao atualizar:')||notice.textContent==='Carregando configurações…')notice.textContent='';
      panel.querySelector('#executive-reports-received').textContent='Última resposta recebida em '+stamp(new Date())+'.';
      panel.querySelector('#executive-reports-legacy').textContent=data.legacy_enabled?'Atenção: a automação anterior continua ativada, com sua agenda própria. Revise-a para evitar envios adicionais.':'A automação anterior foi preservada e continua acessível abaixo.';
      for(const row of items)if(downloads.has(row.id)){
        if(row.file_available&&row.file_sequence===downloads.get(row.id)){downloads.delete(row.id);download(row).catch(error=>{if(shown())notice.textContent=errorText(error)})}
        else if(row.job&&['FAILED','SUPERSEDED'].includes(row.job.state)){downloads.delete(row.id);notice.textContent='Export não concluído: '+(row.job.error_code||row.job.state)}
      }
      success=true;
    }catch(error){if(error.name!=='AbortError'&&token===epoch&&!controller.signal.aborted&&reader===controller)notice.textContent='Erro ao atualizar: '+errorText(error)}
    finally{if(reader===controller){reader=null;clearTimeout(timer);
      if(success&&shown()&&token===epoch&&!document.hidden){
        const running=downloads.size>0||items.some(row=>['BUILDING','UPLOADING'].includes(row.job?.state)
          ||row.job?.state==='READY'&&row.par_configured);
        timer=setTimeout(()=>{if(!document.hidden&&!busy)void load();else if(busy&&!document.hidden)timer=setTimeout(load,10000)},running?5000:60000);
      }}}
  }
  async function open(){
    if(window.raijinConsoleRole!=='ADMIN')return;ensure();const token=++epoch;catalog=[];show(modal);notice.textContent='Carregando configurações…';
    const catalogStatus=panel.querySelector('#executive-projects-status');
    catalogStatus.textContent='Carregando projetos…';
    projectReader?.abort();const controller=new AbortController();projectReader=controller;
    const projects=(async()=>{try{const data=await read('/projects',controller,token);
      if(token!==epoch||controller.signal.aborted||!shown())return;catalog=data.items;if(editorShown())renderProjects();
      catalogStatus.textContent='';
    }catch(error){if(token===epoch&&!controller.signal.aborted&&shown())catalogStatus.textContent='Projetos indisponíveis: '+errorText(error)}})();
    await Promise.all([projects,load()]);
  }
  window.RaijinExecutiveReports={open,close};
  document.addEventListener('visibilitychange',()=>{if(document.hidden){clearTimeout(timer);timer=null}
    else if(shown()&&!busy&&!reader)void load()});
})();
