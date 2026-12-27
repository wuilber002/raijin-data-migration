(() => {
  'use strict';
  const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const ui = value => window.uiText?.(value) ?? value;
  const locale = () => window.raijinLocale?.() || 'pt-BR';
  const copy = (key, fallback, values = {}) => {
    const id = 'maintenanceUI.' + key, value = window.t?.(id, values);
    return value && value !== id ? value : fallback.replace(/{{(\w+)}}/g, (_, name) => values[name] ?? '');
  };
  const date = value => new Date(value).toLocaleString(locale());
  const time = value => new Date(value).toLocaleTimeString(locale());
  const number = value => Number(value).toLocaleString(locale());
  const api = (...args) => window.api(...args);
  let snapshot = null, pending = false, timer = null, previewRequest = null, previousPreview = null;
  let statusEpoch=0,statusDirty=false,previewMessage='',previewFailures=0,previewRetryAt=0;
  let bannerNotice=null, actionError=null, actionPending=false;
  const knownErrors = new Set([
    'An update is still in progress',
    'Outra manutenção já está ativa; encerre-a explicitamente antes de mudar a revisão alvo.',
    'Execução de manutenção não corresponde à solicitação.',
    'Aguarde o repouso dos executores e o término da atualização antes de encerrar a manutenção.',
    'O estado da manutenção mudou; atualize a prévia.',
    'Confirme explicitamente o encerramento da manutenção.',
    'Estado de manutenção inválido', 'Prévia de manutenção inválida',
  ]);
  const errorText = error => {
    if (error instanceof TypeError || error?.message==='offline')
      return copy('network','Não foi possível acessar o console. Verifique a conexão.');
    const message=error?.message;
    if (knownErrors.has(message)) return ui(message);
    if (error?.status) return copy('http','Falha na solicitação (HTTP {{status}}). Consulte o estado atual da manutenção.',{status:error.status});
    return copy('unknown','Resposta inesperada. Consulte o estado atual da manutenção.');
  };
  const help = (button,key) => {
    const description=copy(key,'');
    if (button && description) window.RaijinButtonTooltips?.set(button,{title:button.textContent,description});
  };
  const previewVisible = () => {
    const panel=document.getElementById('console-maintenance-section');
    return !document.hidden&&window.raijinConsoleRole==='ADMIN'&&Boolean(
      panel?.closest('#settings-topic-modal-content')&&!document.querySelector('#settings-topic-modal')?.classList.contains('hidden')
      ||document.querySelector('#view-settings.active'));
  };
  const previewContext = value => JSON.stringify([Boolean(value?.active),value?.execution_id||null,value?.generation??null,value?.state||null]);
  function stopPreview(){
    previewRequest?.controller.abort();
    previewRequest=null;
    previewMessage='';
  }
  function cancelPreview(){stopPreview();previousPreview=null;previewFailures=0;previewRetryAt=0}
  function previewBackoff(){previewFailures++;previewRetryAt=Date.now()+Math.min(300000,5000*2**Math.min(previewFailures-1,6))}
  function validPreview(details){
    const categories=details?.categories;
    if(!categories||typeof categories!=='object'||Array.isArray(categories)||!Object.keys(categories).length||Object.keys(categories).length>16)return false;
    return Object.values(categories).every(group=>group&&typeof group==='object'&&!Array.isArray(group)
      &&Array.isArray(group.items)&&group.items.length<=20&&group.items.every(item=>item&&typeof item==='object'&&!Array.isArray(item))
      &&Number.isInteger(group.count_lower_bound)&&group.count_lower_bound>=group.items.length&&group.count_lower_bound<=21
      &&typeof group.more==='boolean'&&group.more===(group.count_lower_bound>20));
  }
  const labels = {
    running_tasks:'Tarefas locais em execução (restore, transferência ou auditoria)',
    pending_tasks:'Tarefas pendentes/agendadas — serão preservadas',
    discovery:'Discovery em fila ou execução', running_discovery:ui("Discovery em execução local"),
    transfer_leases:'Transferências atribuídas/reservadas — aguardando liberação',
    external_restores:'Restores externos — não precisam terminar para atualizar',
    transfer_backlog:'Backlog de transferência — será preservado, não esvaziado',
  };
  const workerText = worker => copy("worker","{{component}}: {{state}} · geração {{generation}} · protocolo {{protocol}} · revisão {{revision}} · observado em {{observed}}",{...worker, observed:date(worker.last_seen_at)});
  function workEvidence(item) {
    return [
      `#${item.id}`, item.kind||item.mode, item.state||item.status,
      item.source_id&&`source #${item.source_id}`, item.wave_id&&`wave #${item.wave_id}`,
      (item.worker_id||item.lease_owner)&&copy("owner","Responsável: {{owner}}",{owner:item.worker_id||item.lease_owner}),
      item.available_at&&copy("scheduled","Previsto: {{date}}",{date:date(item.available_at)}),
      item.batch_job_id&&copy('batch','Job do AWS Batch: {{id}}',{id:item.batch_job_id}),
      item.checkpoint_pages_completed!=null&&copy("checkpoint","Checkpoint: {{pages}} página(s), {{objects}} objeto(s) observados",{pages:number(item.checkpoint_pages_completed),objects:number(item.checkpoint_objects_observed||0)}),
    ].filter(value=>value!==null&&value!==undefined&&value!==false&&value!==0&&value!=='').map(esc).join(' · ');
  }
  function previewMarkup(data) {
    const categories = data.categories || {};
    return `<section class="maintenance-preview"><h3>${esc(ui("Trabalho conhecido antes da atualização"))}</h3><p>${esc(ui("Listas limitadas a 20 registros por categoria; não são contagens integrais do inventário."))}</p>${Object.entries(categories).filter(([key])=>key!=='running_discovery').map(([key,group])=>`<details data-maintenance-detail="${esc(key)}"><summary>${esc(ui(labels[key]||key))}: ${group.more?ui('pelo menos')+' ':''}${number(group.count_lower_bound||0)}</summary><ul>${(group.items||[]).map(item=>`<li>${workEvidence(item)}</li>`).join('')||`<li>${esc(ui("Nenhum registro nesta categoria."))}</li>`}</ul></details>`).join('')}<p>${esc(ui("Restore aceito pela AWS não será cancelado nem reenviado. A manutenção não congela a validade das cópias temporárias."))}</p>${!data.capability_ready?`<p class="warning">${esc(ui("Nem todos os executores comprovaram suporte ao protocolo. Verifique os componentes; a primeira instalação exige o procedimento CLI supervisionado."))}</p>`:''}</section>`;
  }
  function renderBannerNotice() {
    const banner=ensureBanner();
    if (bannerNotice) {
      banner.dataset.popupText=bannerNotice();
      banner.tabIndex=0;
    } else {
      delete banner.dataset.popupText;
      banner.removeAttribute('tabindex');
    }
  }
  function ensureBanner() {
    let banner = document.getElementById('raijin-maintenance-banner');
    if (!banner) {
      banner = document.createElement('aside');
      banner.id = 'raijin-maintenance-banner'; banner.className = 'hidden';
      banner.setAttribute('role','status'); banner.setAttribute('aria-live','polite');
      // The viewport shell reserves this row; only the active main scrolls.
      // No floating layer may cover page controls, the footer or dialogs.
      const header = document.querySelector('body > header');
      if (header) header.after(banner);
      else document.body.prepend(banner);
    }
    return banner;
  }
  function ensurePanel() {
    const settings = document.querySelector('#view-settings');
    if (!settings || window.raijinConsoleRole !== 'ADMIN') return null;
    let panel = document.getElementById('console-maintenance-section');
    if (!panel) {
      panel = document.createElement('section'); panel.id='console-maintenance-section'; panel.className='card';
      settings.prepend(panel);
    }
    const menu=document.querySelector('#settings-menu-options');
    if(menu){
      let item=document.getElementById('maintenance-settings-menu');
      if(!item){
        item=document.createElement('button');item.id='maintenance-settings-menu';item.type='button';item.setAttribute('role','menuitem');
        item.innerHTML='<span class="settings-menu-icon" aria-hidden="true">⏸</span><strong></strong><small></small>';
        item.addEventListener('click',()=>{window.openSettingsSection?.('console-maintenance-section');void refresh()});
        menu.append(item);
      }
      for(const [selector,label] of [['strong','Manutenção'],['small','Drenagem, atualização e retomada manual']]){
        const node=item.querySelector(selector), text=ui(label);
        if(node.textContent!==text)node.textContent=text;
      }
    }
    return panel;
  }
  const executors = {
    'raikou-shin':'Raikō::Shin','raikou-sei':'Raikō::Sei','raikou-ko':'Raikō::Kō',
    'raikou-kai':'Raikō::Kai',raiju:'Raiju','raikou-kei':'Raikō::Kei'
  };
  const heldTimes = new Map();
  let observedRun = null, statusFailed = false;
  function headingText(){
    if(statusFailed)return ui("Estado indisponível — última leitura preservada. Verifique a conexão.");
    if(snapshot.state==='ERROR_PAUSED')return ui("Atenção — atualização interrompida; manutenção mantida.");
    if(snapshot.state==='UPDATING')return ui("Raijin em manutenção — atualização em andamento.");
    if(!snapshot.quiescent || snapshot.state==='DRAINING' || snapshot.blockers?.length)
      return ui("Raijin entrando em manutenção — novas operações bloqueadas; aguardando checkpoints.");
    return ui("Manutenção confirmada — processamento suspenso, aguardando liberação manual.");
  }
  function elapsed(seconds){
    if(!Number.isFinite(seconds))return '—';
    seconds=Math.max(0,Math.floor(seconds));
    return (seconds>=60?Math.floor(seconds/60)+'min ':'')+seconds%60+'s';
  }
  function renderChecklist(panel){
    const side=panel.querySelector('.maintenance-checklist');
    if(!side)return;
    const run=JSON.stringify([snapshot.execution_id,snapshot.generation]);
    if(run!==observedRun){heldTimes.clear();observedRun=run}
    const age=(Date.parse(snapshot.observed_at)-Date.parse(snapshot.execution?.created_at))/1000;
    const multipart=snapshot.categories?.transfer_leases?.items?.some(item=>item.multipart);
    let held=0;
    const rows=Object.entries(executors).map(([name,label])=>{
      const state=snapshot.checkpoints?.find(item=>item.component===name)?.state;
      let text=ui("Sem confirmação"),tone='unknown';
      if(state==='HELD'){
        held++;text=ui("Em repouso");tone='held';
        if(!heldTimes.has(name))heldTimes.set(name,age);
      }else{
        heldTimes.delete(name);
        if(state==='WORKING'){
          text=name==='raiju'&&multipart?ui("Aguardando checkpoint multipart"):ui("Concluindo trabalho");
          tone='working';
        }else if(state==='WAITING'){
          text=ui("Aguardando");tone='waiting';
        }
      }
      return `<tr><th scope="row">${label}</th><td data-state="${tone}">${text}</td><td>${elapsed(heldTimes.get(name)??age)}</td></tr>`;
    }).join('');
    const total=Object.keys(executors).length;
    const note=statusFailed?ui("Última leitura preservada."):held===total&&!snapshot.quiescent?
      ui("Executores em repouso. Ainda há bloqueios."):ui("Tempo desde a solicitação até a primeira confirmação observada.");
    side.innerHTML=`<h3>${esc(ui("Repouso dos executores"))}</h3>
      <strong role="status">${esc(copy("held","{{held}}/{{total}} em repouso",{held:number(held),total:number(total)}))}</strong>
      <progress aria-label="${esc(ui("Executores em repouso"))}" max="${total}" value="${held}"></progress>
      <table><thead><tr><th>${esc(ui("Processo"))}</th><th>${esc(ui("Estado"))}</th><th>${esc(ui("Tempo"))}</th></tr></thead><tbody>${rows}</tbody></table>
      <small class="hint">${note}</small>`;
  }
  function renderBanner() {
    if (!snapshot) return;
    const banner=ensureBanner(),active=Boolean(snapshot.active);
    renderBannerNotice();
    document.documentElement.classList.toggle('maintenance-active',active);
    banner.classList.toggle('hidden',!active);
    const heading=headingText();
    if (active) {
      const text = copy("banner","{{heading}} Estado: {{state}}.",{heading,state:snapshot.state});
      const bannerSignature=`${text}:${window.raijinConsoleRole}`;
      if(banner.dataset.message!==bannerSignature){
        banner.dataset.message=bannerSignature;
        banner.innerHTML=`<strong>${esc(text)}</strong>${window.raijinConsoleRole==='ADMIN'?`<button type="button" class="secondary" id="maintenance-open-settings">${esc(ui("Gerenciar manutenção"))}</button>`:''}`;
        help(banner.querySelector('button'),'helpManage');
        banner.querySelector('button')?.addEventListener('click',()=>{
          ensurePanel();window.openSettingsSection?.('console-maintenance-section');
          void refresh();
        });
      }
    }
  }
  function blockerText(reason) {
    if(reason.startsWith('Execução local: '))return copy("localBlocker","Execução local: {{component}}",{component:reason.slice('Execução local: '.length)});
    if(reason.startsWith('Aguardando confirmação de repouso: '))return copy("ackBlocker","Aguardando confirmação de repouso: {{component}}",{component:reason.slice('Aguardando confirmação de repouso: '.length)});
    return ui(reason);
  }
  function render() {
    if (!snapshot) return;
    renderBanner();
    const active=Boolean(snapshot.active);
    const heading=headingText();
    const panel=ensurePanel(); if(!panel)return;
    const ageText=snapshot.active&&snapshot.execution?.created_at
      ? copy("age","Tempo em manutenção: {{minutes}} min. Os prazos de restore continuam correndo.",{minutes:number(Math.max(0,Math.floor((Date.now()-new Date(snapshot.execution.created_at).getTime())/60000)))}) : '';
    const age=panel.querySelector('#maintenance-age');if(age)age.textContent=ageText;
    const previewNote=panel.querySelector('[data-maintenance-preview-status]');
    if(previewNote){previewNote.textContent=ui(previewMessage);previewNote.hidden=!previewMessage}
    const previewAge=panel.querySelector('[data-maintenance-preview-age]');
    if(previewAge&&snapshot.preview_observed_at)previewAge.textContent=copy("sample","Amostra de trabalho observada em {{time}}; pode ter mudado.",{time:time(snapshot.preview_observed_at)});
    for(const node of panel.querySelectorAll('[data-maintenance-worker]')){
      const worker=snapshot.workers?.find(item=>item.component===node.dataset.maintenanceWorker);
      if(worker)node.textContent=workerText(worker);
    }
    const workerSignature=(snapshot.workers||[]).map(({component,state,generation,protocol,revision})=>[component,state,generation,protocol,revision]);
    const signature=JSON.stringify([locale(),statusFailed,actionPending,snapshot.active,snapshot.state,snapshot.execution_id,
      snapshot.execution?.actor,snapshot.execution?.reason,snapshot.execution?.created_at,
      snapshot.quiescent,snapshot.capability_ready,snapshot.blockers,snapshot.previous_policy,snapshot.categories,workerSignature,snapshot.update_result]);
    if(panel.dataset.signature===signature){renderChecklist(panel);return}
    panel.dataset.signature=signature;
    const previous=snapshot.previous_policy||{}, execution=snapshot.execution||{};
    const openDetails = new Set([...panel.querySelectorAll('details[open][data-maintenance-detail]')]
      .map(item=>item.dataset.maintenanceDetail));
    const focusedId = panel.contains(document.activeElement) ? document.activeElement.id : '';
    const reason = execution.reason==='Platform update' ? copy('platformUpdate','Atualização da plataforma')
      : ['Manutenção solicitada pelo administrador','Manutenção administrativa via CLI',
        'Manutenção solicitada em Configurações','Rollout de perfil regional AWS'].includes(execution.reason)
        ? ui(execution.reason) : execution.reason || '—';
    panel.innerHTML=`<h2>${esc(ui("Manutenção"))}</h2><p>${active||statusFailed?esc(heading):ui("Nenhuma manutenção ativa. Pausas e drenagens operacionais continuam independentes.")}</p><p class="hint">${esc(ui('Estado'))}: ${esc(snapshot.state)}${snapshot.execution_id?` · ${esc(copy("execution","Execução: {{id}}",{id:snapshot.execution_id}))}`:''}</p>${execution.actor?`<p>${esc(copy("metadata","Responsável: {{actor}} · {{reason}} · {{time}}",{actor:execution.actor,reason,time:date(execution.created_at)}))}</p>`:''}${active?`<p>${esc(ui("A saída removerá somente a trava de manutenção. Não cancelará jobs AWS nem mudará as pausas anteriores."))}</p><p class="${previous.continuous_transfer_drain_requested?'warning':'hint'}">${previous.continuous_transfer_drain_requested?ui("A drenagem global já estava ativada e será mantida. Encerrar manutenção NÃO retoma as transferências globais."):ui("As políticas atuais de projeto, source e wave continuarão sendo respeitadas.")}</p>${snapshot.blockers?.length?`<h3>${esc(ui("Bloqueios atuais"))}</h3>`:""}<ul>${(snapshot.blockers||[]).map(reason=>`<li>${esc(blockerText(reason))}</li>`).join('')}</ul><button type="button" id="maintenance-resume" ${statusFailed||!snapshot.quiescent||snapshot.blockers?.length||snapshot.state==='DRAINING'||snapshot.state==='UPDATING'?'disabled':''}>${esc(ui("Encerrar manutenção"))}</button>`:`<button type="button" class="warn" id="maintenance-enter" ${statusFailed?'disabled':''}>${esc(ui("Entrar em manutenção"))}</button>`}<button type="button" class="secondary" id="maintenance-refresh">${esc(ui("Atualizar estado"))}</button><p id="maintenance-action-message" role="status"></p><p class="hint" data-maintenance-preview-status role="status" ${previewMessage?'':'hidden'}>${esc(ui(previewMessage))}</p>${snapshot.categories?`<p class="hint" data-maintenance-preview-age>${esc(copy("sample","Amostra de trabalho observada em {{time}}; pode ter mudado.",{time:time(snapshot.preview_observed_at)}))}</p>${previewMarkup(snapshot)}`:''}`;
    panel.querySelector('#maintenance-action-message').textContent=actionError?errorText(actionError):'';
    if (actionPending) panel.querySelector('#maintenance-enter,#maintenance-resume').disabled=true;
    help(panel.querySelector('#maintenance-enter'),'helpEnter');
    help(panel.querySelector('#maintenance-resume'),'helpResume');
    help(panel.querySelector('#maintenance-refresh'),'helpRefresh');
    panel.querySelector('#maintenance-refresh').onclick=()=>void refresh();
    const diagnostic=document.createElement('a');diagnostic.href='/diagnostics';
    diagnostic.target='_blank';diagnostic.rel='noopener noreferrer';
    diagnostic.textContent=ui("Diagnóstico / enviar logs pela PAR");
    panel.querySelector('#maintenance-refresh').after(diagnostic);
    const details=document.createElement('p');details.className='hint';
    details.textContent = copy("revision","Revisão instalada: {{current}} · alvo: {{target}}.",{current:snapshot.installed_revision||'—',target:snapshot.target_revision||ui('não definido')});
    if(snapshot.update_result){
      const result=snapshot.update_result;
      const message=window.raijinUpdateDiagnostic?.(result.message) ?? ui(result.message||'');
      details.textContent += ' '+copy("update","Atualização: {{state}} — {{message}}",{state:result.state,message});
    }
    panel.querySelector('h2').after(details);
    const elapsed=document.createElement('p');elapsed.id='maintenance-age';elapsed.className='hint';elapsed.textContent=ageText;details.after(elapsed);
    if(snapshot.workers?.length){
      const health=document.createElement('details');
      health.dataset.maintenanceDetail='workers';
      const summary=document.createElement('summary');summary.textContent=ui("Reconhecimento dos executores (não substitui os bloqueios de execução)");health.append(summary);
      const list=document.createElement('ul');
      snapshot.workers.forEach(worker=>{
        const item=document.createElement('li');
        item.dataset.maintenanceWorker=worker.component;item.textContent=workerText(worker);
        list.append(item);
      });health.append(list);panel.append(health);
    }
    if(active){
      const layout=document.createElement('div'),main=document.createElement('div'),side=document.createElement('aside');
      layout.className='maintenance-layout';side.className='maintenance-checklist';
      main.append(...panel.childNodes);
      layout.append(main,side);panel.append(layout);
      renderChecklist(panel);
    }
    panel.querySelectorAll('details[data-maintenance-detail]').forEach(item=>{
      if(openDetails.has(item.dataset.maintenanceDetail))item.open=true;
    });
    if(focusedId)document.getElementById(focusedId)?.focus({preventScroll:true});
    panel.querySelector('#maintenance-enter')?.addEventListener('click',async event=>{
      const button=event.currentTarget;
      if(!await window.ask(ui("Bloquear novas operações e aguardar checkpoints seguros? Nenhuma wave será cancelada. A liberação posterior será manual.")))return;
      button.disabled=true;
      await act('/api/admin/maintenance/enter',{reason:'Manutenção solicitada em Configurações'});
    });
    panel.querySelector('#maintenance-resume')?.addEventListener('click',async event=>{
      const button=event.currentTarget,executionId=snapshot.execution_id;
      if(!await window.ask(previous.continuous_transfer_drain_requested?copy("resumeDrain","Encerrar a manutenção? A drenagem global anterior permanecerá ativada. Nenhum novo restore pago será autorizado por esta confirmação."):copy("resume","Encerrar a manutenção? As políticas anteriores serão mantidas; trabalho elegível poderá retomar. Nenhum novo restore pago será autorizado por esta confirmação.")))return;
      button.disabled=true;
      await act('/api/admin/maintenance/resume',{execution_id:executionId,confirmed:true});
    });
  }
  async function act(path,payload) {
    if(actionPending)return;
    const context=previewContext(snapshot);
    actionPending=true;actionError=null;
    cancelPreview();statusEpoch++;
    render();
    try {
      await api(path,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(payload)});
    } catch(error) {
      if(previewContext(snapshot)===context)actionError=error;
    } finally {
      statusEpoch++;
      await refresh();
      actionPending=false;
      render();
    }
  }
  function refreshPreview(){
    if(!snapshot||!previewVisible()||previewRequest||Date.now()<previewRetryAt)return;
    const key=previewContext(snapshot),controller=new AbortController();
    const request={key,controller};previewRequest=request;
    previewMessage=previousPreview?.key===key?'Atualizando amostra de trabalho; a anterior permanece visível.':'Consultando amostra de trabalho…';render();
    const timeout=setTimeout(()=>{
      if(previewRequest===request&&previewVisible()){
        previewBackoff();
        previewMessage="A consulta da amostra demorou; os dados anteriores, se disponíveis, foram preservados.";render();
      }
      controller.abort();
    },30000);
    const options={signal:controller.signal,priority:2,visible:previewVisible};
    const read=window.RaijinPanelReads?.fetchLong
      ?window.RaijinPanelReads.fetchLong('/api/admin/maintenance/preview',options)
      :api('/api/admin/maintenance/preview',{signal:controller.signal});
    const cancelled=new Promise((_,reject)=>controller.signal.addEventListener('abort',()=>reject(new DOMException('Read cancelled','AbortError')),{once:true}));
    Promise.race([read,cancelled]).then(details=>{
      if(previewRequest!==request||controller.signal.aborted||!previewVisible()||previewContext(snapshot)!==key||previewContext(details)!==key)return;
      if(!validPreview(details))throw new Error('Prévia de manutenção inválida');
      previousPreview={key,categories:details.categories,observed_at:Date.now()};
      snapshot={...snapshot,categories:details.categories,preview_observed_at:previousPreview.observed_at};
      previewMessage='';previewFailures=0;previewRetryAt=0;
      render();
    }).catch(error=>{
      if(previewRequest===request&&!controller.signal.aborted){
        previewBackoff();
        previewMessage="Não foi possível atualizar a amostra de trabalho; os dados anteriores, se disponíveis, foram preservados.";
        if(snapshot?.active)bannerNotice=()=>copy("previewError","Não foi possível atualizar a prévia: {{message}}",{message:errorText(error)});
        render();
      }
    }).finally(()=>{clearTimeout(timeout);if(previewRequest===request)previewRequest=null});
  }
  async function refresh() {
    if(document.hidden||!window.api)return;
    if(pending){statusDirty=true;return}
    pending=true;const requestEpoch=statusEpoch;
    try {
      const latest=await api('/api/maintenance');
      if(requestEpoch!==statusEpoch){statusDirty=true;return}
      if(!latest||typeof latest.active!=='boolean'||typeof latest.state!=='string'||(!latest.active&&latest.state!=='NORMAL'))throw new Error('Estado de manutenção inválido');
      const key=previewContext(latest);
      if(snapshot&&previewContext(snapshot)!==key)actionError=null;
      statusFailed=false;
      bannerNotice=null;
      if(!latest.active)heldTimes.clear();
      if((snapshot&&previewContext(snapshot)!==key)||(previewRequest&&previewRequest.key!==key))cancelPreview();
      snapshot=previousPreview?.key===key?{...latest,categories:previousPreview.categories,preview_observed_at:previousPreview.observed_at}:latest;
      // Do not defer the confirmed hold banner behind the optional preview.
      renderBanner();
      render();
      refreshPreview();
    } catch(error) {
      if(requestEpoch!==statusEpoch){statusDirty=true;return}
      // Preserve the last visible hold. A lost connection is not a release.
      statusFailed=true;
      if(snapshot?.active)bannerNotice=()=>copy("statusError","Não foi possível atualizar a manutenção: {{message}}",{message:errorText(error)});
      render();
    } finally {
      pending=false; clearTimeout(timer);
      if(statusDirty&&!document.hidden){statusDirty=false;queueMicrotask(()=>void refresh())}
      else {statusDirty=false;timer=setTimeout(refresh,snapshot?.active?5000:15000)}
    }
  }
  window.raijinMaintenance={refresh,previewMarkup,stopPreview,blockerText};
  document.addEventListener('visibilitychange',()=>{if(document.hidden)stopPreview();else void refresh()});
  document.addEventListener('raijin:language-changed',()=>render());
  document.addEventListener('raijin:auth-ready',()=>{render();void refresh()});
  document.addEventListener('click',event=>{if(event.target.closest('[data-view="settings"]'))void refresh()});
  const style=document.createElement('style');
  style.textContent=`
    .maintenance-active body {
      display:flex;flex-direction:column;height:100vh;height:100dvh;overflow:hidden;
    }
    .maintenance-active body > main.view.active {
      flex:1 1 0%;min-height:0;overflow:auto;overscroll-behavior:contain;
    }
    .maintenance-active body.modal-open > main.view.active {overflow:hidden}
    #raijin-maintenance-banner {
      display:flex;flex:0 0 auto;gap:1rem;align-items:center;justify-content:space-between;
      width:min(1440px,100%);margin:0 auto 1rem;padding:.8rem 1rem;
      border:1px solid #fbbf24;border-radius:7px;background:#713f12;color:#fef3c7;
    }
    #raijin-maintenance-banner.hidden {display:none}
    #raijin-maintenance-banner strong {min-width:0;overflow-wrap:anywhere}
    .maintenance-preview details {margin:.5rem 0}
    .maintenance-preview li {overflow-wrap:anywhere}
    .maintenance-layout{display:grid;grid-template-columns:minmax(0,1fr) minmax(360px,420px);gap:1.2rem;overflow-wrap:anywhere}
    .maintenance-checklist{align-self:start;padding:.85rem;border:1px solid #52627e;border-radius:8px;min-width:0}
    .maintenance-checklist h3{margin:0 0 .65rem}
    .maintenance-checklist progress{display:block;width:100%;accent-color:#4ade80;margin:.35rem 0}
    .maintenance-checklist table{width:100%;table-layout:fixed;font-size:.86rem;margin-bottom:.7rem}
    .maintenance-checklist :is(td,th){padding:.5rem .2rem;text-align:left;white-space:normal}
    .maintenance-checklist th:last-child{width:22%}
    .maintenance-checklist [data-state=held]{color:#86efac}
    .maintenance-checklist [data-state=working]{color:#fde047}
    .maintenance-checklist [data-state=waiting]{color:#fdba74}
    .maintenance-checklist [data-state=unknown]{color:#fca5a5}
    #settings-topic-modal-content #console-maintenance-section h2{display:none}
    @media(max-width:900px){
      .maintenance-layout{grid-template-columns:minmax(0,1fr)}
      .maintenance-checklist{grid-row:1}
    }
    #console-maintenance-section button {margin:.3rem .5rem .3rem 0}
    @media(max-width:700px) {
      #raijin-maintenance-banner {flex-direction:column;align-items:flex-start;font-size:.8rem}
    }
  `;
  document.head.append(style);
  void refresh();
})();
