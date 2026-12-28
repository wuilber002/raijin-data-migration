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
      bind(note,()=>window.t('consoleReadProgress.'+text));
    };
    const slow=setTimeout(()=>warn('slow'),120000);
    const waiting=setTimeout(()=>warn('waiting'),300000);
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
  const copy=(key,values)=>window.t('reportConfig.'+key,values);
  const stamp=(v,zone)=>{
    if(!v||!Number.isFinite(new Date(v).getTime()))return '—';
    try{return new Date(v).toLocaleString(raijinLocale(),zone?{timeZone:zone}:{})}
    catch(_){return window.t('executiveAutomation.utc',{date:new Date(v).toLocaleString(raijinLocale(),{timeZone:'UTC'})})}
  };
  // Only update text and accessibility metadata, never recreate the active controls.
  const bindings=new WeakMap();
  function track(node,update){
    node.dataset.reportLocale='';
    bindings.set(node,update);
    update();
    return node;
  }
  const message=render=>typeof render==='function'?render():copy(render);
  function bind(node,render){
    window.raijinExplicitLocale?.(node);
    return track(node,()=>{node.textContent=message(render)});
  }
  const text=(tag,render,cls)=>bind(el(tag,undefined,cls),render);
  const literal=(tag,value,cls)=>{
    const node=el(tag,value,cls);
    window.raijinExplicitLocale?.(node);
    return node;
  };
  const accessible=(node,key)=>track(node,()=>node.setAttribute('aria-label',copy(key)));
  function localize(){
    for(const root of [modal,editor])root?.querySelectorAll('[data-report-locale]').forEach(n=>bindings.get(n)?.());
  }
  document.addEventListener('raijin:language-changed',localize);
  window.raijinI18nReady?.then(localize);
  const led=enabled=>{
    const n=window.RaijinStatusLed.create({state:enabled?'success':'off',decorative:true});
    n.classList.add('report-export-led');
    n.removeAttribute('aria-hidden');n.setAttribute('role','img');n.tabIndex=0;n.dataset.livePopup='';
    return track(n,()=>{
      n.dataset.popupText=copy(enabled?'enabled':'disabled');
      n.setAttribute('aria-label',n.dataset.popupText);
    });
  };
  const button=(key,fn)=>{const n=text('button',key);n.type='button';n.addEventListener('click',fn);return n};
  const two=value=>String(value).padStart(2,'0');
  const calendar=(field,n)=>{
    const date=new Date(Date.UTC(2023,field==='month'?n-1:0,field==='weekday'?n+1:1));
    return date.toLocaleDateString(raijinLocale(),{[field]:'long',timeZone:'UTC'});
  };
  function describeSchedule(row){
    if(raijinLocale()==='pt-BR'&&row.schedule_description)return row.schedule_description;
    const fields=row.schedule_fields;
    if(!fields)return copy('custom');
    const {minutes,hours,days,weekdays,months,interval}=fields;
    const list=new Intl.ListFormat(raijinLocale());
    const clock=h=>two(h)+':'+two(minutes[0]);
    const time=clock(hours[0]);
    let result;
    if(hours.length===1&&minutes.length===1)result=copy(days.length||weekdays.length?'timeAt':'timeDaily',{time});
    else if(interval&&interval%60===0){
      const n=interval/60;
      result=n===1?copy(minutes[0]?'hourlyAt':'hourly',{minute:two(minutes[0])}):
        copy(time==='00:00'?'everyHours':'startAt',{n,time});
    }else if(interval&&time==='00:00')result=copy('everyMinutes',{n:interval});
    else if(minutes.length===1)result=copy('times',{times:list.format(hours.map(clock))});
    else result=copy(hours.length===24?'eachHour':'minutesAt',{
      minutes:list.format(minutes.map(two)),hours:list.format(hours.map(two))});
    const dom=days.length?copy(days.length===1?'monthDay':'monthDays',{days:list.format(days.map(String))}):'';
    const dow=weekdays.join()==='1,2,3,4,5'?copy('weekdays'):weekdays.join()==='0,6'?copy('weekend'):
      weekdays.length?copy('weekDays',{days:list.format(weekdays.map(i=>calendar('weekday',i)))}):'';
    const condition=dom&&dow?copy('either',{days:dom,weekdays:dow}):dom||dow;
    const season=months.length?copy('months',{months:list.format(months.map(i=>calendar('month',i)))}):'';
    return [result,condition,season].filter(Boolean).join('; ');
  }
  function show(node){if(window.openModal)window.openModal('#'+node.id);else node.classList.remove('hidden')}
  function hide(node){if(window.closeModal)window.closeModal('#'+node.id);else node.classList.add('hidden')}
  function problem(code){
    if(!/^(REPORT_|PAR_|MAINTENANCE_)[A-Z_]+$/.test(code))return '';
    const translated=copy(code);
    return translated==='reportConfig.'+code?'':translated;
  }
  function errorText(error){
    if(error.name==='AbortError')return copy('timeout');
    if(error.status===403)return copy('denied');
    if(error.invalidList)return copy('invalidList');
    if(error.download)return 'HTTP '+error.status+' · '+copy('downloadError');
    if(error.message==='offline'||error instanceof TypeError)return copy('offline');
    const code=/^[A-Z_]{2,80}$/.test(error.code)?error.code:'';
    const detail=problem(code)||window.t('executiveAutomation.'+(
      code.startsWith('PAR_')?'parError':code.startsWith('CRON_')||code==='TIMEZONE_INVALID'?'cronError':'retryLater'));
    return code?code+': '+detail:detail;
  }
  async function confirm(key,values){
    const render=()=>({message:copy(key,values),confirmLabel:window.t('Confirmar')});
    if(window.confirmLocalizedAction)return window.confirmLocalizedAction(render,true);
    return window.ask?Boolean(await window.ask(render().message)):window.confirm(render().message);
  }
  let noticeKey;
  function notify(key,values){
    noticeKey=key;
    bind(notice,()=>key?copy(key,values?.()):'');
  }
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
    const style=el('style');style.textContent='.report-export-led{margin-right:.5rem}.report-export-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:.8rem}.report-export-grid label{display:flex;flex-direction:column;gap:.3rem}.report-export-projects li{display:flex;justify-content:space-between;align-items:center;gap:1rem;padding:.3rem 0}.report-export-scroll{overflow:auto;max-height:45vh}.report-export-scroll table{width:100%;min-width:850px}.report-export-scroll th,.report-export-scroll td{text-align:left;vertical-align:middle}.report-export-scroll th:first-child,.report-export-scroll td:first-child{min-width:130px;white-space:nowrap}.report-export-scroll th:nth-child(2){width:20%}.report-export-scroll th:nth-child(3){width:24%}.report-export-scroll th:nth-child(4){width:30%}.report-export-scroll td{overflow-wrap:anywhere}.report-export-schedule{font-weight:700}.report-export-last-run strong{display:block}.report-export-last-run .hint{margin-top:.25rem}';document.head.append(style);
    modal=el('section',undefined,'modal hidden');modal.id='executive-reports-modal';modal.setAttribute('role','dialog');modal.setAttribute('aria-modal','true');modal.setAttribute('aria-labelledby','executive-reports-title');
    style.textContent+='.report-export-scroll .hint{font-size:.82rem;line-height:1.35}';
    panel=el('div',undefined,'modal-panel wide');panel.style.maxHeight='calc(100vh - 2rem)';panel.style.overflow='auto';
    const heading=el('div',undefined,'row'),title=text('h2',()=>window.t('executiveAutomation.menu'));title.id='executive-reports-title';heading.append(title,button(()=>window.t('csvExport.close'),close));panel.append(heading,text('h3','heading'));
    panel.append(text('p','intro','hint'));
    panel.append(text('p','limits','hint'));
    const actions=el('div',undefined,'row');actions.append(button('add',()=>openEditor(null)),button('refresh',()=>load()));panel.append(actions);
    notice=el('p');notice.setAttribute('role','status');notice.id='executive-reports-notice';panel.append(notice);
    const catalogStatus=el('p',undefined,'hint');catalogStatus.id='executive-projects-status';catalogStatus.setAttribute('role','status');
    const received=el('p',undefined,'hint');received.id='executive-reports-received';
    panel.append(catalogStatus,received);
    list=el('div',undefined,'report-export-scroll');panel.append(list);
    const legacy=el('p',undefined,'hint');legacy.id='executive-reports-legacy';panel.append(legacy,button('legacy',()=>{close();window.RaijinExecutiveAutomation?.open()}));
    modal.append(panel);document.body.append(modal);
    editor=el('section',undefined,'modal hidden');editor.id='executive-report-editor';editor.setAttribute('role','dialog');editor.setAttribute('aria-modal','true');editor.setAttribute('aria-labelledby','executive-report-editor-title');
    const box=el('div',undefined,'modal-panel wide');box.style.maxHeight='calc(100vh - 2rem)';box.style.overflow='auto';
    form=el('form');form.id='executive-report-form';fields={};
    const editorHeading=el('header',undefined,'report-editor-heading'),editorTitle=el('h2');editorTitle.id='executive-report-editor-title';
    const enabled=el('label',undefined,'report-editor-activation'),check=el('input');check.type='checkbox';check.name='enabled';fields.enabled=check;
    editorStatus=el('span',undefined,'report-editor-status');enabled.append(check,text('span','activate'),editorStatus);check.addEventListener('change',renderEditorStatus);
    editorHeading.append(editorTitle,enabled);form.append(editorHeading);
    const grid=el('div',undefined,'report-export-grid report-editor-general');
    for(const [name,max] of [['name',120],['export_filename',184],['timezone',80],['prefix',512]]){
      const wrap=el('label'),input=el('input');input.name=name;input.type='text';input.required=true;input.maxLength=max;wrap.append(text('span',name),input);grid.append(wrap);fields[name]=input;
    }
    form.append(grid);
    const body=el('div',undefined,'report-editor-body'),projects=el('section',undefined,'report-editor-project-section');projects.append(text('h3','projects'));
    const projectRow=el('div',undefined,'report-editor-project-picker');projectCombo=el('select');projectCombo.id='executive-report-project';accessible(projectCombo,'choose');
    const addProject=button('addProject',()=>{if(projectCombo.value){selected.add(Number(projectCombo.value));renderProjects()}});
    projectList=el('ul',undefined,'report-export-projects');accessible(projectList,'selected');projectRow.append(projectCombo,addProject,projectList);projects.append(projectRow);
    const schedule=el('section',undefined,'report-editor-schedule');schedule.append(text('h3','schedule'));const cronGrid=el('div',undefined,'report-editor-cron');
    const sequence=(n,start=0)=>Array.from({length:n},(_,i)=>[String(i+start),String(i+start).padStart(2,'0')]);
    const options=[['minute',sequence(60)],['hour',[['*',()=>copy('allHours')],...sequence(24)]],
      ['day',[['*',()=>copy('allDays')],...sequence(31,1)]],
      ['month',[['*',()=>copy('allMonths')],...sequence(12,1).map(([n,padded])=>[n,()=>{
        const name=calendar('month',Number(n));
        return padded+' - '+name[0].toLocaleUpperCase(raijinLocale())+name.slice(1);
      }])]],
      ['weekday',[['*',()=>copy('allDays')],...sequence(7).map(([n])=>[n,()=>calendar('weekday',Number(n))])]]];
    for(const [name,values] of options){
      const wrap=el('label',undefined,'report-editor-cron-field'),select=el('select');select.name=name;
      for(const [value,render] of values){
        const opt=typeof render==='function'?text('option',render):el('option',render);
        opt.value=value;select.append(opt);
      }
      wrap.append(text('span',name),select);cronGrid.append(wrap);fields[name]=select;select.addEventListener('change',queuePreview);
    }
    schedule.append(cronGrid);preview=el('div',undefined,'report-editor-preview hint');preview.setAttribute('role','status');body.append(projects,schedule,preview);form.append(body);fields.timezone.addEventListener('input',queuePreview);
    form.append(text('p','cronNote','report-editor-cron-note hint'));
    const parSection=el('section',undefined,'report-editor-par');parSection.append(text('h3','parTitle'));
    const secretLabel=text('label','parLabel','report-editor-par-label'),secret=el('input');secret.id='executive-report-par';secretLabel.htmlFor=secret.id;secret.type='password';secret.name='par_url';secret.autocomplete='new-password';secret.maxLength=3500;fields.par_url=secret;
    const parRow=el('div',undefined,'report-editor-par-row'),revoke=button('revoke',revokePar);revoke.dataset.revoke='';parRow.append(secret,revoke);parSection.append(secretLabel,parRow);
    parSection.append(text('p','secure','hint'),text('p','target','hint'));form.append(parSection);
    editNotice=el('p');editNotice.id='executive-report-editor-notice';editNotice.setAttribute('role','status');form.append(editNotice);
    const footer=el('div',undefined,'report-editor-footer'),save=text('button','save');save.type='submit';footer.append(save,button('cancel',closeEditor));form.append(footer);box.append(form);editor.append(box);document.body.append(editor);form.addEventListener('submit',saveEditor);
    document.addEventListener('keydown',event=>{if(event.key!=='Escape'||!shown()||document.querySelector('#confirm-modal:not(.hidden)'))return;event.preventDefault();event.stopImmediatePropagation();if(editorShown())closeEditor();else close()},true);
  }
  function renderEditorStatus(){editorStatus.replaceChildren(led(fields.enabled.checked));bind(editor.querySelector('#executive-report-editor-title'),editing?'editTitle':'newTitle')}
  function projectEntry(id,display){
    const row=el('li'),remove=button(()=> '×',()=>{selected.delete(id);renderProjects()});
    remove.className='report-editor-remove-project';
    track(remove,()=>{
      const title=copy('removeProject',{name:display()});
      remove.setAttribute('aria-label',title);
      window.RaijinButtonTooltips?.set(remove,{title,description:copy('removeHint')});
    });
    row.append(remove,text('span',display));
    return row;
  }
  function renderProjects(){
    const previous=projectCombo.value;projectCombo.replaceChildren();projectList.replaceChildren();
    for(const project of catalog){
      const display=()=>project.archived_at?copy('archived',{name:project.name}):project.name;
      if(selected.has(project.id))projectList.append(projectEntry(project.id,display));
      else{
        const opt=project.archived_at?text('option',display):literal('option',project.name);
        opt.value=project.id;projectCombo.append(opt);
      }
    }
    for(const id of selected)if(!catalog.some(p=>p.id===id))projectList.append(projectEntry(id,()=>copy('missingProject',{id})));
    if([...projectCombo.options].some(o=>o.value===previous))projectCombo.value=previous;controls();
  }
  function cron(){return ['minute','hour','day','month','weekday'].map(n=>fields[n].value).join(' ')}
  function queuePreview(){clearTimeout(previewTimer);previewReader?.abort();bind(preview,'checking');previewTimer=setTimeout(previewSchedule,300)}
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
      for(const value of occurrences)dates.append(text('li',()=>stamp(value,zone)));
      bindings.delete(preview);preview.replaceChildren(text('p',()=>copy('upcoming',{zone})),dates);
    }catch(error){
      if(current())bind(preview,()=>copy(error.status===422?'invalid':'noPreview',{error:errorText(error)}));
    }finally{
      if(previewReader===controller)previewReader=null;
    }
  }
  function openEditor(row){
    if(busy)return;editEpoch++;editing=row;selected=new Set(row?.project_ids||[]);
    fields.name.value=row?.name||'';fields.export_filename.value=row?.filename||'resumo-executivo.csv';fields.timezone.value=row?.timezone||'America/Sao_Paulo';fields.prefix.value=row?.prefix||'raijin';fields.enabled.checked=Boolean(row?.enabled);fields.par_url.value='';
    (row?.cron||'0 * * * *').split(/\s+/).forEach((value,i)=>{const select=fields[['minute','hour','day','month','weekday'][i]];for(const opt of select.querySelectorAll('[data-current-only]'))opt.remove();if(![...select.options].some(o=>o.value===value)){const opt=text('option',()=>copy('current',{value}));opt.value=value;opt.dataset.currentOnly='true';opt.disabled=true;select.append(opt)}select.value=value});
    bind(editNotice,row?.par_configured?'parReady':'parMissing');
    renderEditorStatus();renderProjects();show(editor);queuePreview();
  }
  async function saveEditor(event){
    event.preventDefault();if(busy||!form.reportValidity())return;
    if(!selected.size){bind(editNotice,'needProject');return}
    if(fields.enabled.checked&&!editing?.par_configured&&!fields.par_url.value){bind(editNotice,'needPar');return}
    const token=editEpoch;
    if(editing?.par_configured&&fields.par_url.value&&!await confirm('replace'))return;
    if(token!==editEpoch)return;
    const body={name:fields.name.value,export_filename:fields.export_filename.value,project_ids:[...selected],cron:cron(),timezone:fields.timezone.value,prefix:fields.prefix.value,enabled:fields.enabled.checked};
    if(editing)body.revision=editing.revision;if(fields.par_url.value){body.par_url=fields.par_url.value;body.confirm_replace=Boolean(editing?.par_configured)}
    busy=true;controls();bind(editNotice,'saving');
    try{const result=await command(editing?'/'+editing.id:'',body);fields.par_url.value='';busy=false;closeEditor();notify('saved',()=>({file:result.filename}));await load()}
    catch(error){bind(editNotice,()=>copy('saveFailed',{error:errorText(error)}))}finally{busy=false;controls()}
  }
  async function revokePar(){
    if(busy||!editing?.par_configured)return;const token=editEpoch;
    if(!await confirm('remove'))return;
    if(token!==editEpoch)return;busy=true;controls();
    try{editing=await command('/'+editing.id+'/par/remove',{revision:editing.revision,confirm:true});fields.enabled.checked=false;fields.par_url.value='';renderEditorStatus();bind(editNotice,'removed');await load()}
    catch(error){bind(editNotice,()=>errorText(error))}finally{busy=false;controls()}
  }
  function render(){
    const openMenus=new Set([...list.querySelectorAll('details[open]')].map(menu=>menu.dataset.configuration));
    const {scrollTop,scrollLeft}=list;
    const active=list.contains(document.activeElement)?document.activeElement:null;
    const focusedId=active?.closest('tr')?.querySelector('details')?.dataset.configuration;
    let replacement;
    if(!items.length){list.replaceChildren(text('p','empty'));return}
    const table=el('table'),head=el('thead'),hr=el('tr');
    for(const key of ['status','name','schedule','last','actions']){
      const th=text('th',key);th.scope='col';hr.append(th);
    }
    head.append(hr);table.append(head);const body=el('tbody');
    for(const row of items){
      const tr=el('tr'),state=el('td');
      state.append(led(row.enabled),text('span',row.enabled?'enabled':'disabled'));
      const name=el('td');name.append(literal('strong',row.name),literal('div',row.filename,'hint'));
      if(row.file_available){
        const link=text('a','download');link.href=root+'/'+row.id+'/download?sequence='+row.file_sequence;link.download=row.filename;
        name.append(link,text('div',()=>copy('generated',{date:stamp(row.file_generated_at)}),'hint'),
          text('div',()=>copy('reference',{date:stamp(row.file_data_as_of)}),'hint'));
      }
      const schedule=el('td');
      schedule.append(text('div',()=>describeSchedule(row),'report-export-schedule'),literal('div',row.timezone,'hint'),
        text('div',()=>copy('next',{date:stamp(row.next_due_at,row.timezone)}),'hint'));
      const execution=el('td',undefined,'report-export-last-run');renderExecution(execution,row);
      const actions=el('td'), entries=[];
      for(const [key,action] of [['edit',()=>openEditor(row)],['delete',()=>mutate(row,'delete')],
          ['export',()=>mutate(row,'export')],[row.enabled?'disable':'enable',()=>mutate(row,'enabled')]]){
        const control=button(key,action);
        control.dataset.reportAction=key;
        entries.push({name:copy(key),control});
        if(focusedId===row.id&&active?.dataset.reportAction===key)replacement=control;
      }
      const actionsFor=()=>copy('actionsFor',{name:row.name});
      const menu=RaijinActionMenu.create(entries,actionsFor()),summary=menu.firstElementChild;
      summary.dataset.livePopup='';
      track(summary,()=>{
        summary.dataset.popupText=actionsFor();
        summary.setAttribute('aria-label',summary.dataset.popupText);
        menu.lastElementChild.setAttribute('aria-label',summary.dataset.popupText);
      });
      menu.classList.add('report-export-actions');
      menu.dataset.configuration=row.id;
      menu.open=openMenus.has(row.id);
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
    if(!j){cell.append(text('span','never','hint'));return}
    const delivered=j.http_status>=200&&j.http_status<300;
    const state=j.state==='READY'&&row.par_configured?'uploadPending':
      j.state==='SUCCEEDED'&&delivered?'delivered':
      ['BUILDING','READY','UPLOADING','SUCCEEDED','FAILED','SUPERSEDED'].includes(j.state)?j.state:'unknown';
    cell.append(text('strong',state));
    const detail=render=>cell.append(text('div',render,'hint'));
    const when=value=>stamp(value,row.timezone);
    const count=value=>Number.isSafeInteger(value)?value.toLocaleString(raijinLocale()):'—';
    if(j.state==='BUILDING')detail(()=>copy('processed',{done:count(j.projects_done),total:count(j.projects_total)}));
    if(j.created_at)detail(()=>copy('started',{date:when(j.created_at)}));
    if(j.updated_at)detail(()=>copy(['SUCCEEDED','FAILED','SUPERSEDED'].includes(j.state)?'finished':'updated',{date:when(j.updated_at)}));
    if(j.error_code){
      detail(()=>problem(j.error_code)||copy(j.state==='BUILDING'&&j.error_code.startsWith('EXECUTIVE_')?'waiting':'detail'));
      detail(()=>copy('code',{code:j.error_code}));
    }
    if(j.http_status||j.request_id)detail(()=>[j.http_status?'HTTP '+j.http_status:'',
      j.request_id?copy('requestId',{id:j.request_id}):''].filter(Boolean).join(' · '));
    if(j.state==='READY'&&j.attempts)detail(()=>copy('attempts',{total:count(j.attempts),date:when(j.available_at)}));
    if(j.revision!==undefined&&row.revision!==undefined&&j.revision!==row.revision)detail('outdated');
  }
  async function mutate(row,action){
    if(busy)return;const token=epoch;
    if(action==='delete'&&!await confirm('confirmDelete',{name:row.name}))return;
    if(token!==epoch||busy||!shown())return;
    const body={revision:row.revision};let path='/'+row.id+'/'+action,method='POST';
    if(action==='delete'){path='/'+row.id;method='DELETE';body.confirm=true}if(action==='enabled')body.enabled=!row.enabled;
    const intentId=row.id+':'+row.revision;
    if(action==='export'){if(!intents.has(intentId))intents.set(intentId,crypto.randomUUID().replaceAll('-',''));body.request_key=intents.get(intentId)}
    busy=true;controls();notify('sending');
    try{const result=await command(path,body,method);
      if(action==='export'){intents.delete(intentId);downloads.set(row.id,result.sequence);notify('requested')}
      else notify(action==='delete'?'deleted':'changed');await load();
    }catch(error){notify('unconfirmed',()=>({error:errorText(error)}))}finally{busy=false;controls()}
  }
  async function download(row){
    const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),30000);
    try{const response=await fetch(root+'/'+row.id+'/download?sequence='+row.file_sequence,{credentials:'same-origin',cache:'no-store',signal:controller.signal});
      if(!response.ok)throw Object.assign(Error('Download failed'),{download:true,status:response.status});
      const blob=await response.blob(),url=URL.createObjectURL(blob),link=el('a');link.href=url;link.download=row.filename;document.body.append(link);link.click();link.remove();setTimeout(()=>URL.revokeObjectURL(url),30000);
    }finally{clearTimeout(timeout)}
  }
  async function load(){
    if(!shown())return;const token=epoch;reader?.abort();const controller=new AbortController();reader=controller;
    let success=false;
    try{const data=await read('',controller,token);if(token!==epoch||controller.signal.aborted||reader!==controller||!shown())return;
      if(!data||!Array.isArray(data.items)||data.items.length>16||data.items.some(row=>!row||typeof row!=='object'||
          Array.isArray(row)||(row.job?.error_code!=null&&typeof row.job.error_code!=='string')))
        throw Object.assign(Error('Invalid list'),{invalidList:true});
      const previous=items,changed=JSON.stringify(items)!==JSON.stringify(data.items);items=data.items;
      try{if(changed||!list.childElementCount)render()}catch(error){items=previous;throw error}
      if(['failure','loading'].includes(noticeKey))notify('');
      const receivedAt=new Date();
      bind(panel.querySelector('#executive-reports-received'),()=>copy('received',{date:stamp(receivedAt)}));
      bind(panel.querySelector('#executive-reports-legacy'),data.legacy_enabled?'legacyEnabled':'legacyStored');
      for(const row of items)if(downloads.has(row.id)){
        if(row.file_available&&row.file_sequence===downloads.get(row.id)){downloads.delete(row.id);download(row).catch(error=>{if(token===epoch&&shown())notify('downloadError')})}
        else if(row.job&&['FAILED','SUPERSEDED'].includes(row.job.state)){downloads.delete(row.id);notify('unfinished',()=>({reason:row.job.error_code||copy(row.job.state)}))}
      }
      success=true;
    }catch(error){if(error.name!=='AbortError'&&token===epoch&&!controller.signal.aborted&&reader===controller)notify('failure',()=>({error:errorText(error)}))}
    finally{if(reader===controller){reader=null;clearTimeout(timer);
      if(success&&shown()&&token===epoch&&!document.hidden){
        const running=downloads.size>0||items.some(row=>['BUILDING','UPLOADING'].includes(row.job?.state)
          ||row.job?.state==='READY'&&row.par_configured);
        timer=setTimeout(()=>{if(!document.hidden&&!busy)void load();else if(busy&&!document.hidden)timer=setTimeout(load,10000)},running?5000:60000);
      }}}
  }
  async function open(){
    if(!['OPERATOR','ADMIN'].includes(window.raijinConsoleRole))return;ensure();const token=++epoch;catalog=[];show(modal);notify('loading');
    const catalogStatus=panel.querySelector('#executive-projects-status');
    bind(catalogStatus,'loadingProjects');
    projectReader?.abort();const controller=new AbortController();projectReader=controller;
    const projects=(async()=>{try{const data=await read('/projects',controller,token);
      if(token!==epoch||controller.signal.aborted||!shown())return;catalog=data.items;if(editorShown())renderProjects();
      bind(catalogStatus,()=>'');
    }catch(error){if(token===epoch&&!controller.signal.aborted&&shown())bind(catalogStatus,()=>copy('unavailable',{error:errorText(error)}))}})();
    await Promise.all([projects,load()]);
  }
  window.RaijinExecutiveReports={open,close};
  document.addEventListener('visibilitychange',()=>{if(document.hidden){clearTimeout(timer);timer=null}
    else if(shown()&&!busy&&!reader)void load()});
})();
