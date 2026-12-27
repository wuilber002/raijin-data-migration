/* Backup settings are metadata only: opening this dialog never creates a dump. */
(() => {
  const ui = value => window.uiText?.(value) ?? value;
  const locale = () => window.raijinLocale?.() || 'pt-BR';
  const date = value => new Date(value).toLocaleString(locale());
  const copy = (key, fallback, values = {}) => {
    const id = 'backupSettings.' + key, value = window.t?.(id, values);
    return value && value !== id ? value : fallback.replace(/{{(\w+)}}/g, (_, name) => values[name] ?? '');
  };
  const errorText = error => {
    const known = error?.code && copy('errors.' + error.code, '');
    if (known) return known;
    if (['Resposta de configuração incompatível.', 'Resposta de buckets incompatível.',
      'Região ou namespace não confirmados.'].includes(error?.message)) return ui(error.message);
    if (error?.status) return copy('errors.http', 'Falha na solicitação (HTTP {{status}}).', {status:error.status});
    if (error instanceof TypeError) return copy('errors.network', 'Não foi possível acessar o console. Verifique sua conexão.');
    return copy('errors.unknown', 'Resposta inesperada. Consulte o estado atual antes de tentar novamente.');
  };
  const failure = code => {
    if (!code) return '';
    const reason = copy('failure.' + code, '');
    return ' · ' + (reason ? reason + ' (' + code + ')' : code);
  };
  const menu = document.querySelector('#settings-menu-options');
  if (!menu) return;
  const button = document.createElement('button');
  button.type = 'button'; button.setAttribute('role', 'menuitem');
  button.dataset.requiredRole = 'ADMIN'; button.dataset.hideWhenDenied = '';
  button.innerHTML = '<span class="settings-menu-icon">▤</span><strong>Backup</strong><small>Destino e agendamento</small>';
  menu.append(button);
  const modal = document.createElement('div');
  const style = document.createElement('style');
  style.textContent = '#postgres-backup-modal .settings-topic-modal-panel{overflow-y:auto;overscroll-behavior:contain}#postgres-backup-modal [data-options]{min-width:0;margin:1rem 0;border:0;padding:0}#postgres-backup-modal .settings-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,220px),1fr));gap:.7rem}#postgres-backup-modal .backup-actions{position:sticky;bottom:-1.2rem;padding:.8rem 0;background:#182237;z-index:1}';
  document.head.append(style);
  modal.id = 'postgres-backup-modal'; modal.className = 'modal hidden';
  modal.setAttribute('role', 'dialog'); modal.setAttribute('aria-modal', 'true');
  modal.setAttribute('aria-labelledby', 'postgres-backup-title');
  modal.innerHTML = `<div class="modal-panel settings-topic-modal-panel">
    <div class="modal-header"><h2 id="postgres-backup-title">Backup PostgreSQL</h2><button type="button" class="secondary" data-close>Fechar</button></div>
    <p>Os backups são enviados ao OCI Object Storage com a identidade da instância. O namespace é descoberto automaticamente.</p>
    <p class="hint">A desativação do agendamento não dispensa o backup obrigatório antes de uma atualização. Backups antigos locais não são alterados.</p>
    <form data-form>
      <label class="field">Bucket OCI<select name="bucket" required><option value="">Selecione um bucket</option></select></label>
      <fieldset data-options disabled><div class="settings-grid">
      <label class="field">Região OCI descoberta<input name="region" readonly placeholder="Selecione um bucket"></label>
      <label class="field">Namespace descoberto<input name="namespace" readonly value="Ainda não consultado"></label>
      <label class="field">Prefixo — backup automático<input name="automatic_prefix" required maxlength="512" placeholder="raijin/automatic"></label>
      <label class="field">Prefixo — backup pré-atualização<input name="update_prefix" required maxlength="512" placeholder="raijin/update"></label>
      <label class="field">Prefixo — backup pré-restauração<input name="restore_prefix" required maxlength="512" placeholder="raijin/restore"></label>
      <label class="field">Agendamento automático (cron)<input name="cron" required value="15 2 * * *" maxlength="160"></label>
      <label class="field">Fuso do agendamento<input name="timezone" required value="America/Sao_Paulo" maxlength="80"></label>
      <label class="toggle-box"><input type="checkbox" name="automatic_enabled"> Ativar agendamento automático</label>
    </div></fieldset><p class="hint" data-info role="status"></p><p class="hint" data-scheduler role="status">Estado do serviço de agendamento: ainda não consultado.</p><p class="hint" data-job role="status"></p><p class="hint" data-job-warning role="status"></p><div class="row backup-actions"><button type="button" class="secondary" data-refresh-buckets>Atualizar buckets OCI</button><button type="button" class="secondary" data-access data-requires-bucket disabled>Consultar acesso ao bucket</button><button type="submit" data-requires-bucket disabled>Salvar configuração</button><button type="button" class="secondary" data-run data-requires-bucket disabled>Executar backup agora</button></div></form>
    <p class="hint">A consulta de acesso verifica leitura do bucket; ela não comprova permissão de gravação nem substitui uma restauração de teste.</p>
    <details><summary>Histórico recente de backups</summary><p class="hint">Até 20 execuções registradas. Objetos remotos podem ter sido removidos pela política do bucket; esta lista não verifica sua existência.</p><ul data-history></ul></details>
  </div>`;
  document.body.append(modal);
  // Mark only literal UI chrome; never translate an input's current value.
  const staticText = [];
  for (const root of [button, modal]) {
    for (const node of root.querySelectorAll('strong,small,h2,button,p,label,summary,option')) {
      for (const text of node.childNodes) {
        if (text.nodeType !== Node.TEXT_NODE || !text.textContent.trim()) continue;
        const label = text.textContent.trim(), original = text.textContent;
        staticText.push(() => {
          if (text.isConnected) text.textContent = original.replace(label, () => ui(label));
        });
      }
    }
  }
  const regionHint = modal.querySelector('input[name="region"]');
  const schedulerPlaceholder = modal.querySelector('[data-scheduler]').textContent;
  const renderStatic = () => {
    staticText.forEach(render => render());
    regionHint.placeholder = ui('Selecione um bucket');
  };
  const jobTime = document.createElement('p');
  jobTime.className = 'hint';
  jobTime.dataset.jobTime = '';
  modal.querySelector('[data-job]').after(jobTime);
  const form = modal.querySelector('[data-form]'), info = modal.querySelector('[data-info]');
  const visible=()=>!modal.classList.contains('hidden');
  const field = name => form.elements.namedItem(name);
  let revision = 0, savedBucket = '', busy = false, requestId = null, pollTimer = null, polling = null, schedulerPolling = null;
  let jobPollAt=0,schedulerPollAt=0;
  let configurationReady=false, catalogReady=false, catalogFailed=false, opening=0, openController=null;
  let renderNote = null, lastJob = null, lastJobAt = null, schedulerState = null;
  const note = message => {
    renderNote = typeof message === 'function' ? message : () => ui(message);
    info.textContent = renderNote();
  };
  const renderScheduler = () => {
    modal.querySelector('[data-scheduler]').textContent = schedulerState === null ? ui(schedulerPlaceholder)
      : copy('scheduler',"Serviço de agendamento no host: {{state}}.",{state:ui(schedulerState)});
  };
  const localize = () => {
    renderStatic();
    for (const [selector, key] of [['[data-refresh-buckets]', 'refresh'], ['[data-access]', 'access'],
      ['button[type=submit]', 'save'], ['[data-run]', 'run'], ['[data-close]', 'close']]) {
      const control = modal.querySelector(selector);
      const description = copy('help.' + key, '');
      if (description) window.RaijinButtonTooltips?.set(control, {title:control.textContent, description});
    }
    if(renderNote)info.textContent=renderNote();
    if(lastJob&&visible())showJob(lastJob,true);
    renderScheduler();
    if(!field('namespace').dataset.resolved)field('namespace').value=ui('Ainda não consultado');
    for(const option of field('bucket').options)if(option.renderLabel)option.textContent=option.renderLabel();
    renderJobWarning();
  };
  let jobWarning='';
  const renderJobWarning=()=>{modal.querySelector('[data-job-warning]').textContent=ui(jobWarning)};
  const setJobWarning=value=>{jobWarning=value;renderJobWarning()};
  const syncBucket = () => {
    const option = field('bucket').selectedOptions[0];
    const ready=configurationReady&&catalogReady;
    const available = Boolean(ready && option?.value && !option.disabled && option.dataset.region);
    field('bucket').disabled=!ready;
    field('region').value = option?.dataset.region || '';
    modal.querySelector('[data-options]').disabled = !available;
    modal.querySelectorAll('[data-requires-bucket]').forEach(button => { button.disabled = !available; });
    modal.querySelector('[data-access]').disabled = !ready || !option?.value || option.disabled;
    modal.querySelector('[data-run]').disabled = !available || !revision || option.value !== savedBucket;
  };
  field('bucket').addEventListener('change', () => {
    delete field('namespace').dataset.resolved;
    field('namespace').value = ui('Ainda não consultado');
    syncBucket();
    if (field('bucket').selectedOptions[0]?.dataset.resolvable && !field('region').value) void resolveSelectedBucket();
  });
  const renderBuckets = (catalog, selected = '') => {
    const select = field('bucket'), prompt=new Option(ui('Selecione um bucket'), '');
    prompt.renderLabel=()=>ui('Selecione um bucket');select.replaceChildren(prompt);
    const state = item => String(item.lifecycle_state || '').trim().toLowerCase();
    const unavailable = item => Boolean((item.projects || []).length > 0 || state(item) !== 'active' || (!item.region && !item.resolvable) || item.ambiguous);
    const items = (catalog.buckets || []).filter(item => item.name).slice();
    if (selected && !items.some(item => item.name === selected)) items.push({name:selected, lifecycle_state:null, missing:true});
    items.sort((left, right) =>
      Number(unavailable(left)) - Number(unavailable(right)) || left.name.localeCompare(right.name, locale()));
    for (const item of items) {
      const projects = item.projects || [];
      const option = new Option('', item.name);
      if (item.region) option.dataset.region = item.region;
      const renderLabel = () => item.name + ' — ' + (projects.length ? ui('usado em:') + ' ' + projects.join(', ')
        : item.missing ? ui('não disponível no inventário') : !state(item) ? ui('estado desconhecido')
        : state(item) !== 'active' ? ui('indisponível') + ' (' + item.lifecycle_state + ')'
        : item.ambiguous ? ui('nome ambíguo no inventário') : !option.dataset.region
          ? ui(item.resolvable ? 'região será consultada' : 'região não identificada') : option.dataset.region);
      option.textContent=renderLabel();
      option.renderLabel=renderLabel;
      if (item.resolvable) option.dataset.resolvable = 'true';
      option.disabled = unavailable(item); select.add(option);
    }
    select.value = selected;
    syncBucket();
  };
  const body = () => ({revision, bucket:field('bucket').value,
    automatic_prefix:field('automatic_prefix').value.trim(), update_prefix:field('update_prefix').value.trim(), restore_prefix:field('restore_prefix').value.trim(),
    cron:field('cron').value.trim(), timezone:field('timezone').value.trim(),
    automatic_enabled:field('automatic_enabled').checked});
  const apply = value => {
    revision = value.revision || 0;
    savedBucket = value.bucket || '';
    field('namespace').value = value.namespace || ui('Ainda não consultado');
    if(value.namespace)field('namespace').dataset.resolved='true';
    else delete field('namespace').dataset.resolved;
    for (const name of ['automatic_prefix','update_prefix','restore_prefix','cron','timezone']) if (value[name] != null) field(name).value = value[name];
    field('automatic_enabled').checked = Boolean(value.automatic_enabled);
    if (value.bucket && ![...field('bucket').options].some(option => option.value === value.bucket)) {
      const renderLabel=()=>value.bucket+' — '+ui('não disponível no inventário');
      const option = new Option(renderLabel(), value.bucket); option.renderLabel=renderLabel;
      option.disabled = true; field('bucket').append(option);
    }
    field('bucket').value = value.bucket || '';
    syncBucket();
    if (!field('region').value && value.region) field('region').value = value.region;
    note(value.configured ? ()=>copy('saved',"Configuração salva. Próxima execução: {{date}}.",{date:value.next_due_at?date(value.next_due_at):ui('não agendada')}) : 'Nenhuma configuração cadastrada.');
  };
  const showJob = (value, languageOnly=false) => {
    const history = modal.querySelector('[data-history]');
    const latest = value?.last_executions;
    const recent = value?.recent_executions;
    const validJob = job => typeof job?.state === 'string' && job.state.length > 0
      && typeof job.started_at === 'string' && Number.isFinite(Date.parse(job.started_at));
    if (!latest || typeof latest !== 'object' || Array.isArray(latest)
        || !Object.values(latest).every(validJob)
        || (recent !== undefined && (!Array.isArray(recent) || !recent.every(validJob)))
        || (recent === undefined && history.childElementCount)) {
      throw new Error('Resposta de execuções incompatível.');
    }
    const active=Boolean(value.manual_pending)||Object.values(value.last_executions||{}).some(job=>
      ['PREPARING','UPLOADING','VERIFYING','VERIFIED'].includes(job?.state));
    if(!languageOnly){jobPollAt=Date.now()+(active?10000:60000);lastJob=value;lastJobAt=Date.now()}
    const labels = {PREPARING:'Preparando',UPLOADING:'Enviando',VERIFYING:'Verificando conteúdo remoto',VERIFIED:'Conteúdo verificado; finalizando',SUCCEEDED:'Concluído e verificado',FAILED:'Falhou'};
    const names = {daily:'Automático/manual',update:'Pré-atualização',restore:'Pré-restauração'};
    const messages = Object.entries(names).map(([kind, name]) => {
      const job = value.last_executions?.[kind];
      return job ? `${copy('job',"{{name}}: {{state}} em {{date}}",{name:ui(name),state:ui(labels[job.state]||'Estado desconhecido'),date:date(job.started_at)})}${failure(job.error_code)}${job.provider_code ? ` · OCI: ${job.provider_code}` : ''}${job.provider_status ? ` · HTTP ${job.provider_status}` : ''}${job.provider_request_id ? ` · ${ui('Solicitação OCI')}: ${job.provider_request_id}` : ''}${job.object_name && job.state === 'SUCCEEDED' ? ` · ${ui('Objeto')}: ${job.object_name}` : ''}.` : copy('none',"{{name}}: nenhuma execução registrada.",{name:ui(name)});
    });
    if (value.manual_pending) messages.unshift(ui('Backup solicitado; aguardando o serviço do host.'));
    const fragment = document.createDocumentFragment();
    for (const job of recent || []) {
      const item = document.createElement('li');
      const name = Object.hasOwn(names, job.kind) ? ui(names[job.kind]) : copy('unknownKind', 'Tipo de backup desconhecido');
      item.textContent = `${name}: ${ui(labels[job.state] || 'Estado desconhecido')} · ${date(job.started_at)}${failure(job.error_code)}${job.object_name && job.state === 'SUCCEEDED' ? ` · ${job.object_name}` : ''}`;
      fragment.append(item);
    }
    if (recent?.length === 0) {
      const empty = document.createElement('li');
      empty.textContent = copy('noHistory', 'Nenhuma execução recente de backup.');
      fragment.append(empty);
    }
    history.replaceChildren(fragment);
    modal.querySelector('[data-job]').textContent = messages.join('  ');
    jobTime.textContent = copy('when',"Execuções consultadas em {{date}}.",{date:date(lastJobAt)});
    if(!languageOnly)setJobWarning('');
  };
  const poll = async (force=false) => {
    if (polling?.epoch===opening || document.hidden || modal.classList.contains('hidden') || (!force&&Date.now()<jobPollAt)) return;
    const epoch=opening,signal=openController?.signal;if(!signal)return;const flight={epoch};polling=flight;
    const done=window.RaijinPanelReads?.progress?.(modal.querySelector('[data-job]'),signal);
    try {
      const value=window.RaijinPanelReads?.fetchLong
        ?await window.RaijinPanelReads.fetchLong('/api/admin/postgres-backup/configuration',{signal,managedRead:true,visible,visibilityTarget:modal})
        :await api('/api/admin/postgres-backup/configuration',{signal,readTimeoutMs:0});
      if(epoch!==opening||signal.aborted||modal.classList.contains('hidden'))return;
      showJob(value);
    }
    catch (error) { if(epoch===opening&&!signal.aborted&&!modal.classList.contains('hidden')){
      const transient=error?.retryable!==false&&(error instanceof TypeError||error?.status===408||error?.status===429||error?.status>=500);
      jobPollAt=transient?Date.now()+30000:Infinity;
      setJobWarning('Não foi possível atualizar o estado do backup; dados anteriores preservados.');
    } }
    finally { done?.();if(polling===flight)polling=null; }
  };
  const pollScheduler = async (force=false) => {
    if (schedulerPolling?.epoch===opening || document.hidden || modal.classList.contains('hidden') || (!force&&Date.now()<schedulerPollAt)) return;
    const epoch=opening,signal=openController?.signal;if(!signal)return;const flight={epoch};schedulerPolling=flight;
    let state = 'desconhecido';
    try {
      const status = window.RaijinPanelReads?.fetchLong
        ?await window.RaijinPanelReads.fetchLong('/api/platform/status',{signal,coordinated:false,visible,visibilityTarget:modal})
        :await api('/api/platform/status',{signal,readTimeoutMs:0});
      const timer = status.available && !status.stale && status.services?.postgres_backup_timer;
      if (timer === 'active') state = 'ativo';
      else if (timer === 'inactive') state = 'inativo';
    } catch (_) { /* An unavailable snapshot is not evidence of an active timer. */ }
    finally { if(schedulerPolling===flight)schedulerPolling=null; }
    if(epoch===opening&&!signal.aborted&&!modal.classList.contains('hidden')){
      schedulerPollAt=Date.now()+60000;
      schedulerState=state;renderScheduler();
    }
  };
  button.addEventListener('click', async () => {
    menu.classList.add('hidden'); document.querySelector('#settings-menu-trigger')?.setAttribute('aria-expanded','false');
    openController?.abort();const controller=new AbortController();openController=controller;const epoch=++opening;
    const current=()=>opening===epoch&&!controller.signal.aborted&&!modal.classList.contains('hidden');
    configurationReady=false;catalogReady=false;catalogFailed=false;jobPollAt=0;schedulerPollAt=0;syncBucket();
    lastJob=null;lastJobAt=null;
    schedulerState=null;renderScheduler();
    jobTime.textContent='';
    modal.querySelector('[data-history]').replaceChildren();
    modal.querySelector('[data-job]').textContent='';
    setJobWarning('');
    modal.querySelector('[data-refresh-buckets]').disabled=true;
    openModal('#postgres-backup-modal'); note('Carregando configuração…');void pollScheduler();
    const read=path=>{
      const call=()=>window.RaijinPanelReads?.fetchLong
        ?window.RaijinPanelReads.fetchLong(path,{signal:controller.signal,managedRead:true,visible,visibilityTarget:modal})
        :api(path,{signal:controller.signal,readTimeoutMs:0});
      return window.RaijinPanelReads?.retryTransient?window.RaijinPanelReads.retryTransient(call,controller.signal,{visible,visibilityTarget:modal}):call();
    };
    const configDone=window.RaijinPanelReads?.progress?.(info,controller.signal)||(()=>{});
    const catalogDone=window.RaijinPanelReads?.progress?.(field('bucket'),controller.signal)||(()=>{});
    const configuration=(async()=>{try{
      const value=await read('/api/admin/postgres-backup/configuration');if(!current())return;
      if(!value||typeof value!=='object'||Array.isArray(value)||typeof value.configured!=='boolean')throw new Error('Resposta de configuração incompatível.');
      apply(value);configurationReady=true;syncBucket();
      try { showJob(value); }
      catch (_) {
        setJobWarning('Estado das execuções de backup indisponível.');
        jobPollAt=Date.now()+60000;
      }
      if(catalogFailed)note('Configuração carregada, mas a lista de buckets está indisponível. Atualize a lista após corrigir o acesso OCI.');
      if(catalogReady&&field('bucket').selectedOptions[0]?.dataset.resolvable&&!field('region').value)void resolveSelectedBucket();
      clearInterval(pollTimer);pollTimer=setInterval(()=>{void poll();void pollScheduler()},10000);
    }catch(error){if(current()){configurationReady=false;syncBucket();note(()=>copy('configError',"Não foi possível carregar a configuração: {{message}}",{message:errorText(error)}))}}finally{configDone()}})();
    const catalogue=(async()=>{try{
      const value=await read('/api/admin/postgres-backup/buckets');if(!current())return;
      if(!value||!Array.isArray(value.buckets))throw new Error('Resposta de buckets incompatível.');
      renderBuckets(value,configurationReady?savedBucket:'');catalogReady=true;syncBucket();
      if(configurationReady&&field('bucket').selectedOptions[0]?.dataset.resolvable&&!field('region').value)void resolveSelectedBucket();
    }catch(error){if(current()){catalogReady=false;catalogFailed=true;syncBucket();if(configurationReady)note('Configuração carregada, mas a lista de buckets está indisponível. Atualize a lista após corrigir o acesso OCI.')}}
    finally{catalogDone();if(current())modal.querySelector('[data-refresh-buckets]').disabled=false}})();
    await Promise.all([configuration,catalogue]);
  });
  const closeBackupSettings = () => { opening++;openController?.abort();openController=null;clearInterval(pollTimer);closeModal('#postgres-backup-modal'); };
  window.raijinCloseBackupSettings = closeBackupSettings;
  modal.querySelector('[data-close]').onclick = closeBackupSettings;
  document.addEventListener('visibilitychange',()=>{
    if(document.hidden||modal.classList.contains('hidden'))return;
    if(configurationReady)void poll(true);
    void pollScheduler(true);
  });
  modal.querySelector('[data-refresh-buckets]').onclick = async () => {
    if (busy) return; busy = true;const epoch=opening,signal=openController?.signal;const current=()=>epoch===opening&&!signal?.aborted&&!modal.classList.contains('hidden');note('Atualizando lista de buckets OCI…');
    try {
      await api('/api/oci/buckets/refresh', {method:'POST'});
      if(!current())return;
      const catalog=window.RaijinPanelReads?.fetchLong
        ?await window.RaijinPanelReads.fetchLong('/api/admin/postgres-backup/buckets',{signal,managedRead:true,visible,visibilityTarget:modal})
        :await api('/api/admin/postgres-backup/buckets',{signal,readTimeoutMs:0});
      if(!current())return;
      if(!catalog||!Array.isArray(catalog.buckets))throw new Error('Resposta de buckets incompatível.');
      catalogReady=false;renderBuckets(catalog, field('bucket').value);catalogReady=true;catalogFailed=false;syncBucket();
      note('Lista de buckets atualizada.');
    } catch (error) { if(current()){syncBucket();note(()=>copy('bucketRefreshError',"Não foi possível atualizar os buckets: {{message}}",{message:errorText(error)}))} }
    finally {
      busy = false;
      const option=field('bucket').selectedOptions[0];
      if (current()&&option?.dataset.resolvable && !option.dataset.region && !option.disabled) void resolveSelectedBucket();
    }
  };
  const resolveSelectedBucket = async () => {
    if (busy) return; busy = true; note('Consultando a identidade da instância…');
    const selected = field('bucket').value,epoch=opening;
    const current=()=>epoch===opening&&!modal.classList.contains('hidden');
    try {
      const result = await api('/api/admin/postgres-backup/test-access', {method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({bucket:selected})});
      if (!current()||field('bucket').value !== selected) return;
      if (typeof result.region !== 'string' || !/^[a-z0-9-]{2,64}$/.test(result.region) || !result.namespace) throw new Error('Região ou namespace não confirmados.');
      const option=field('bucket').selectedOptions[0];
      option.dataset.region=result.region;
      option.textContent=option.renderLabel();
      syncBucket();
      field('namespace').value = result.namespace; field('namespace').dataset.resolved='true'; note('Bucket acessível para leitura. Permissão de gravação ainda não foi comprovada.');
    } catch (error) { if(current())note(()=>copy('accessError',"Não foi possível consultar o bucket: {{message}}",{message:errorText(error)})); }
    finally {
      busy = false;
      const option=field('bucket').selectedOptions[0];
      if (current()&&field('bucket').value !== selected && option?.dataset.resolvable && !option.dataset.region) void resolveSelectedBucket();
      else if(!current()&&!modal.classList.contains('hidden')&&configurationReady&&catalogReady&&option?.dataset.resolvable&&!option.dataset.region)void resolveSelectedBucket();
    }
  };
  modal.querySelector('[data-access]').onclick = resolveSelectedBucket;
  form.addEventListener('submit', async event => {
    event.preventDefault(); if (busy) return; busy = true;const epoch=opening;note('Salvando configuração…');
    try {
      const value=await api('/api/admin/postgres-backup/configuration', {method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body())});
      if(epoch===opening&&!modal.classList.contains('hidden'))apply(value);
      else if(!modal.classList.contains('hidden')){configurationReady=false;syncBucket();note('Uma configuração anterior foi salva. Reabra o modal para carregar o estado atualizado.');}
    }
    catch (error) {
      if(!modal.classList.contains('hidden')){
        configurationReady=false;syncBucket();
        note(epoch===opening?()=>copy('saveError',"Não foi possível confirmar o salvamento: {{message}}. Reabra o modal para consultar o estado.",{message:errorText(error).replace(/\.$/, '')})
          :'O resultado do salvamento anterior é incerto. Reabra o modal para consultar o estado atualizado.');
      }
    }
    finally { busy = false; }
  });
  modal.querySelector('[data-run]').onclick = async () => {
    if (busy) return;
    if (!revision) { note('Salve a configuração antes de executar um backup.'); return; }
    if (!requestId) requestId = [...crypto.getRandomValues(new Uint8Array(16))].map(value => value.toString(16).padStart(2,'0')).join('');
    busy = true;const epoch=opening;
    try {
      await api('/api/admin/postgres-backup/run', {method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({request_id:requestId})});
      requestId = null;if(epoch===opening&&!modal.classList.contains('hidden')){note('Backup solicitado. O serviço do host iniciará o trabalho; acompanhe o estado abaixo.');await poll(true);}
    } catch (error) { if(epoch===opening&&!modal.classList.contains('hidden'))note(()=>copy('startError',"Não foi possível solicitar o backup: {{message}}",{message:errorText(error)})); }
    finally { busy = false; }
  };
  localize();
  window.raijinI18nReady?.then(localize);
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', localize, {once:true});
  document.addEventListener('raijin:language-changed', localize);
})();
