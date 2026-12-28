/* Independent, scoped panel reads. A publication never needs the health-loader
   chain. Reads do not start jobs; failures retain the last visible result. */
(() => {
  const readers = new Set();
  const catalogueRetries = new Map();
  const transient = error => error?.retryable!==false && error?.code!=='PROJECTION_PREPARATION_UNAVAILABLE' &&
    (error instanceof TypeError || error?.status===408 || error?.status===429 || error?.status>=500);
  const clearCatalogueRetry = key => {
    const state=catalogueRetries.get(key);
    if (state) { window.clearTimeout(state.timer);catalogueRetries.delete(key); }
  };
  const scheduleCatalogueRetry = (key,state) => {
    if (state.timer!==null || document.hidden || !state.visible()) return;
    state.timer=window.setTimeout(()=>{
      state.timer=null;
      if (catalogueRetries.get(key)!==state || document.hidden || !state.visible()) return;
      void state.run();
    },Math.max(0,state.due-Date.now()));
  };
  const retryCatalogue = (key,error,visible,run) => {
    if (!transient(error)) {
      clearCatalogueRetry(key);return;
    }
    let state=catalogueRetries.get(key);
    if (!state) {state={attempts:0,timer:null,due:0,visible,run};catalogueRetries.set(key,state);}
    // Multiple callers can observe the same rejected cached request.
    if (state.timer!==null) return;
    state.visible=visible;state.run=run;state.attempts++;
    state.due=Date.now()+Math.min(300000,5000*2**Math.min(state.attempts-1,6))+Math.floor(Math.random()*1000);
    scheduleCatalogueRetry(key,state);
  };
  const retryTransient = async (call,signal,{visible=()=>true,visibilityTarget=null}={}) => {
    if (!signal || typeof call!=='function' || typeof visible!=='function') throw new TypeError('Invalid retry request');
    let failures=0;
    const cancelled=()=>new DOMException('Read cancelled','AbortError');
    const wait = (delay,visibility=false) => new Promise((resolve,reject)=>{
      let timer=null,observer=null;
      const cleanup=()=>{window.clearTimeout(timer);signal.removeEventListener('abort',abort);
        if (visibility) document.removeEventListener('visibilitychange',changed);observer?.disconnect();};
      const abort=()=>{cleanup();reject(cancelled());};
      const changed=()=>{if(!document.hidden&&visible()){cleanup();resolve();}};
      if(signal.aborted){reject(cancelled());return;}
      signal.addEventListener('abort',abort,{once:true});
      if(visibility){document.addEventListener('visibilitychange',changed);
        if(visibilityTarget){observer=new MutationObserver(changed);observer.observe(visibilityTarget,{attributes:true,attributeFilter:['class']});}
        changed();}
      else timer=window.setTimeout(()=>{cleanup();resolve()},delay);
    });
    while(!signal.aborted){
      if(document.hidden||!visible())await wait(0,true);
      let abort;
      try{
        const interrupted=new Promise((_resolve,reject)=>{
          abort=()=>reject(cancelled());
          if(signal.aborted)abort();else signal.addEventListener('abort',abort,{once:true});
        });
        return await Promise.race([Promise.resolve().then(()=>{if(signal.aborted)throw cancelled();return call()}),interrupted]);
      }
      catch(error){
        if(signal.aborted)throw cancelled();
        if(!transient(error))throw error;
        const delay=Math.min(300000,5000*2**Math.min(failures++,6))+Math.floor(Math.random()*1000);
        await wait(delay);
      }
      finally{if(abort)signal.removeEventListener('abort',abort);}
    }
    throw cancelled();
  };
  const progressByTarget = new WeakMap();
  const progressCopy = {
    preparing: ["Preparing information…","Preparando informações…"],
    preparationSlow: ["Preparation is taking longer than usual. Data will appear when available.","A preparação está demorando mais que o habitual. Os dados serão exibidos quando estiverem disponíveis."],
    preparationWaiting: ["Preparation is still pending. Data will appear when available.","A preparação continua pendente. Os dados serão exibidos quando estiverem disponíveis."],
    receipt: ["Last response received: {{time}}.","Última resposta recebida em {{time}}."],
    timeout: ["The request timed out. Try again.","A consulta excedeu o prazo. Tente novamente."],
    retained: ["Update unavailable; previous data retained.","Atualização indisponível; dados anteriores preservados."],
    unavailable: ["Information unavailable.","Informações indisponíveis."],
    slow: ['Information is taking longer than usual and will appear when available.',
      'A consulta está demorando mais que o habitual. Os dados serão exibidos quando disponíveis.'],
    waiting: ['Information is still pending and will appear when available.',
      'A consulta continua pendente. Os dados serão exibidos quando disponíveis.'],
  };
  const progressText = (stage, values) => {
    const key = 'consoleReadProgress.'+stage, translated = window.t?.(key, values);
    if (translated && translated !== key) return translated;
    return progressCopy[stage][window.raijinLocale?.()==='en-US'?0:1]
      .replace('{{time}}', values?.time || '');
  };
  const localizeProgress = node => {
    const stage = node.dataset.panelReadProgress;
    if (Object.hasOwn(progressCopy,stage)) node.textContent = progressText(stage);
  };
  document.addEventListener('raijin:language-changed',()=>{
    document.querySelectorAll('[data-panel-read-progress]').forEach(localizeProgress);
    for (const reader of readers) reader.localizeNotices();
  });
  // Shared per target: simultaneous callers must not create repeated warnings.
  const progress = (target,signal) => {
    if (!target || signal?.aborted) return () => {};
    let state=progressByTarget.get(target);
    if (!state) {
      state={users:0,note:null,timers:[]};progressByTarget.set(target,state);
      const show=stage=>{
        if (!target.isConnected) return;
        if (!state.note) { state.note=document.createElement('p');state.note.className='hint';
          state.note.setAttribute('role','status');target.before(state.note); }
        state.note.dataset.panelReadProgress=stage;
        localizeProgress(state.note);
      };
      state.timers.push(window.setTimeout(()=>show('slow'),120000));
      state.timers.push(window.setTimeout(()=>show('waiting'),300000));
    }
    state.users++;
    let finished=false;
    const done=()=>{
      if (finished) return;finished=true;
      signal?.removeEventListener('abort',done);
      if (--state.users) return;
      state.timers.forEach(timer=>window.clearTimeout(timer));state.note?.remove();progressByTarget.delete(target);
    };
    signal?.addEventListener('abort',done,{once:true});
    return done;
  };
  // Per-tab admission for slow operational reads. This does not replace the
  // server-side durable governor: an aborted HTTP request may leave SQL running.
  const longReadLimit = 2, waiting = [];
  let longReads = 0;
  const dispatch = () => {
    while (longReads < longReadLimit && waiting.length) {
      // Older requests gain priority every 30 seconds, preventing a stream of
      // high-priority refreshes from indefinitely starving a visible panel.
      const score = item => Math.max(0, item.priority - Math.floor(Math.max(0, Date.now()-item.queuedAt)/30000));
      let best=0;
      for(let i=1;i<waiting.length;i++) if(score(waiting[i])<score(waiting[best])) best=i;
      const [item] = waiting.splice(best,1);
      item.signal.removeEventListener('abort', item.cancel);
      if (item.signal.aborted) { item.reject(new DOMException('Read cancelled', 'AbortError')); continue; }
      longReads += 1;
      let released = false;
      item.resolve(() => { if (released) return; released = true; longReads -= 1; dispatch(); });
    }
  };
  const admitLongRead = (signal,priority) => new Promise((resolve, reject) => {
    if (signal.aborted) { reject(new DOMException('Read cancelled', 'AbortError')); return; }
    const item = {signal, resolve, reject, priority, queuedAt:Date.now(), cancel: null};
    item.cancel = () => {
      const index = waiting.indexOf(item);
      if (index >= 0) waiting.splice(index, 1);
      reject(new DOMException('Read cancelled', 'AbortError'));
    };
    signal.addEventListener('abort', item.cancel, {once:true});
    waiting.push(item);
    dispatch();
  });
  // Opt-in, tab-local measurements only. Never retain a path, cursor, payload
  // or exception. An old in-flight request cannot contaminate a new capture.
  let capture=null;
  const sourceTimings={
    start(sourceId){
      if(!Number.isSafeInteger(sourceId)||sourceId<=0)throw new TypeError('Invalid source');
      capture={source:String(sourceId),samples:[],discarded:0,
        since:performance.now(),started:0,pending:{}};
    },
    stop(){
      const result=capture;
      capture=null;
      if(!result)return null;
      const {samples,discarded,since,started,pending}=result;
      return {samples,discarded,started,pending,durationMs:Math.round(performance.now()-since)};
    },
  };
  function measureSource(path){
    const run=capture;
    const match=/^\/api\/sources\/([1-9]\d*)\/(waves\/heads|waves|pipeline-history)(?:\?|$)/.exec(path);
    // Only the exact source timeline. Never attribute a global, project or
    // intersected run view to the source selected elsewhere in the console.
    const board=!match&&/^\/api\/flight-board\?source_id=([1-9]\d*)(?:&published_only=true)?$/.exec(path);
    if((match||board)?.[1]!==run.source)return null;
    const panel=board?'flight-board':match[2];
    run.started++;
    run.pending[panel]=(run.pending[panel]??0)+1;
    const start=performance.now();
    let since=start,phase='other',attempts=0,waits=0,outcome='error',mode=null,status=null;
    const elapsed={queue:0,request:0,backoff:0,other:0};
    function enter(next){
      const now=performance.now();
      elapsed[phase]+=now-since;
      since=now;phase=next;
      if(next==='request'){attempts++;mode=null;status=null}
      if(next==='backoff')waits++;
    }
    return {enter,observeReaderMode(value,code){
      if(code===200||code===304)status=code;
      if(['PERSISTED','LEGACY','OPERATIONAL','PROJECTED_ON_DEMAND'].includes(value))mode=value;
    },success(){outcome='ok'},failure(error){
      if(panel==='waves'&&error?.status===409&&error.code==='WAVE_AUTOMATIC_TOTALS_UNAVAILABLE')
        outcome='totals_skipped';
    },finish(aborted){
      if(capture!==run)return;
      if(--run.pending[panel]===0)delete run.pending[panel];
      enter('other');
      if(run.samples.length===200){run.samples.shift();run.discarded++}
      const sample={panel,outcome:aborted?'cancelled':outcome,attempts,waits,
        ...(!aborted&&outcome==='ok'&&mode?{mode}:{}),
        ...(!aborted&&outcome==='ok'&&status?{status,endMs:Math.round(since-run.since)}:{}),
        queueMs:Math.round(elapsed.queue),requestMs:Math.round(elapsed.request),
        backoffMs:Math.round(elapsed.backoff),totalMs:Math.round(since-start)};
      run.samples.push(sample);
      if(sample.outcome!=='ok')return;
      return rows=>{
        if(capture!==run||sample.displayMs!==undefined||document.hidden)return;
        sample.displayMs=Math.round(performance.now()-start);
        // Count normalized states, not raw server claims or wave identities.
        if(panel==='waves/heads'&&Array.isArray(rows)&&rows.length<=100){
          const counts={};
          for(const {statistics} of rows){
            const state=['CURRENT','STALE','PENDING','HISTORICAL','UNAVAILABLE'].includes(statistics)
              ?statistics:'UNKNOWN';
            counts[state]=(counts[state]??0)+1;
          }
          sample.waveStates=counts;
        }
      };
    }};
  }
  const fetchLongInternal = async (path, {signal, priority=1, managedRead=false, globalRead=false, coordinated=true, visible=null, visibilityTarget=null, onMeasuredRead}, read) => {
    if(!signal || !Number.isSafeInteger(priority) || priority<0 || priority>3 || typeof coordinated!=='boolean'
        || (visible!==null&&typeof visible!=='function'))
      throw new TypeError('Invalid managed read');
    // A panel predicate narrows tab visibility; omitting it must not enable background reads.
    visible ??= () => true;
    const requestPath=typeof path==='function'?path():path;
    const measurement=capture?measureSource(requestPath):null;
    let release=null,retryTimer=null,retries=0;
    // A single never-settled cancellation promise retains one reaction for
    // every race. Scope cancellation to the transport or delay in progress.
    const interruptible=async work=>{
      let abort;
      const interrupted=new Promise((_resolve,reject)=>{
        abort=()=>reject(new DOMException('Read cancelled','AbortError'));
        if(signal.aborted)abort();else signal.addEventListener('abort',abort,{once:true});
      });
      try{return await Promise.race([interrupted,work]);}
      finally{signal.removeEventListener('abort',abort);}
    };
    try{
      for(;;){
        if(document.hidden||!visible())
          await retryTransient(()=>Promise.resolve(),signal,{visible,visibilityTarget});
        if(coordinated){
          measurement?.enter('queue');
          release=await admitLongRead(signal,priority);
          measurement?.enter('other');
        }
        if(signal.aborted)throw new DOMException('Read cancelled','AbortError');
        if(document.hidden||!visible()){release?.();release=null;continue;}
        measurement?.enter('request');
        const response=await interruptible(read(requestPath,{signal,readTimeoutMs:0,
          ...(measurement?{observeReaderMode:measurement.observeReaderMode}:{}),
          ...(managedRead?{managedRead:true}:{}),...(globalRead?{globalRead:true}:{})}));
        measurement?.enter('other');
        release?.();release=null;
        if(signal.aborted)throw new DOMException('Read cancelled','AbortError');
        const pending=managedRead&&response?.raijin_async_read;
        if(!pending){measurement?.success();return response}
        if(pending.state!=='WAITING'||!Number.isSafeInteger(pending.retry_after_seconds)
            ||pending.retry_after_seconds<1||pending.retry_after_seconds>60)
          throw new Error('Resposta de preparação incompatível.');
        const minimum=pending.retry_after_seconds*1000;
        const base=Math.max(minimum,Math.min(50000,minimum*2**Math.min(retries++,4)));
        const delay=base+Math.random()*Math.min(base*.2,60000-base);
        measurement?.enter('backoff');
        await interruptible(new Promise(resolve=>{retryTimer=window.setTimeout(resolve,delay)}));
        measurement?.enter('other');
        window.clearTimeout(retryTimer);retryTimer=null;
      }
    }catch(error){
      measurement?.failure(error);
      throw error;
    }finally{
      window.clearTimeout(retryTimer);release?.();
      const displayed=measurement?.finish(signal.aborted);
      if(displayed)onMeasuredRead?.(displayed);
    }
  };
  const fetchLong = (path, options) => fetchLongInternal(path, options, (...args)=>api(...args));
  // Share tab admission, but never replay a probe through the async read loop.
  function fetchValidation(path,validate,options){
    if(!/^\/api\/(readiness|oci\/iam-preflight)(\?project_id=\d+)?$/.test(path))
      throw new TypeError('Invalid validation path');
    const admission={...options,globalRead:true,managedRead:false};
    if(!validate)return fetchLong(path,admission);
    const request_key=Array.from(crypto.getRandomValues(new Uint8Array(16)),
      value=>value.toString(16).padStart(2,'0')).join('');
    return fetchLongInternal(path,admission,(url,opts)=>api(url.replace(/(?=\?|$)/,'/validate'),
      {...opts,method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({request_key})}));
  }
  function validationNotice(data){
    const e=data.evidence||{},en=window.raijinLocale?.()==='en-US';
    const date=e.checked_at?new Date(e.checked_at):null;
    const when=date&&Number.isFinite(date.getTime())?date.toLocaleString(en?'en-US':'pt-BR'):'—';
    const note=document.createElement('p');
    note.dataset.validationEvidence='';
    note.className=e.current_validation?'hint':'warning';
    const label=e.current_validation?(en?'New validation':'Nova validação'):
      (en?'Historical result only; current access not verified':'Histórico: acesso atual não verificado');
    note.textContent=label+' · '+(en?'Last completed check: ':'Última coleta concluída: ')+when+' · '+(e.state||'NOT_COLLECTED');
    return note.outerHTML;
  }
  // Only this explicitly read-only POST may be repeated after a WAITING
  // response. Mutations must never pass through the automatic retry path.
  const fetchImportPreview = (path, {signal, body, transport, visible=null}) => {
    if (!/^\/api\/sources\/[1-9]\d*\/waves\/prioritized-import\/preview$/.test(path) ||
        typeof body !== 'string' || typeof transport !== 'function') throw new TypeError('Invalid import preview');
    return fetchLongInternal(path, {signal, priority:1, managedRead:true, visible},
      (url,options)=>transport(`${url}?managed_read=true`, {...options,method:'POST',
        headers:{'content-type':'application/json'},body}));
  };
  const catalogueFlights=new Map();
  const catalogueRead=(key,path,signal)=>{
    if(signal)return fetchLong(path,{signal,managedRead:true});
    const old=catalogueFlights.get(key);
    if(old)return old.promise;
    const entry={controller:new AbortController(),promise:null};
    entry.promise=fetchLong(path,{signal:entry.controller.signal,managedRead:true}).finally(()=>{
      if(catalogueFlights.get(key)===entry)catalogueFlights.delete(key);
    });
    catalogueFlights.set(key,entry);
    return entry.promise;
  };
  const cancelCatalogueReads=()=>{
    for(const entry of catalogueFlights.values())entry.controller.abort();
    catalogueFlights.clear();
  };
  const cancelCatalogueRead=key=>{
    const entry=catalogueFlights.get(key);
    if(entry){catalogueFlights.delete(key);entry.controller.abort();}
  };
  const context = () => JSON.stringify([String(window.raijinSelectedProjectId || ''), window.raijinLocale?.() || 'pt-BR']);
  const create = ({path, target, render, after, prepare = data => data, hintIntervalMs = 0,
    fingerprint = data => data, visible = () => true, contextKey = context, onError, onResume,
    errorMessage = error => error.message,
    timeoutMs = 0, asyncPreparation = false, priority = 1, managedRead = false, globalRead = false, coordinated = true, autoRetry = true}) => {
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 90000)
      throw new TypeError('Invalid panel request deadline');
    if (!Number.isSafeInteger(priority) || priority < 0 || priority > 3)
      throw new TypeError('Invalid panel read priority');
    if (typeof autoRetry !== 'boolean') throw new TypeError('Invalid panel retry policy');
    if (!Number.isSafeInteger(hintIntervalMs) || hintIntervalMs < 0 || hintIntervalMs > 30000)
      throw new TypeError('Invalid domain hint interval');
    let active = null, rendered = null, failures = 0, retryAt = 0, failedContext = null, errorNote = null, suspended = false, retryTimer = null, retryRefresh = null, epoch = 0;
    let redrawError = null;
    const clearError = () => { errorNote?.remove(); errorNote = null; redrawError = null; };
    const clearRetry = () => { window.clearTimeout(retryTimer); retryTimer = null; };
    let hintTimer=null, hintKey=null, nextHint=0;
    const clearHint=()=>{window.clearTimeout(hintTimer);hintTimer=null};
    const reset = () => { epoch++; clearHint(); hintKey=null; clearRetry(); retryRefresh = null; active?.controller.abort(); active = null; failures = 0; retryAt = 0; suspended = false; };
    const load = ({background = false, afterCurrent = null, domainHint = false} = {}) => {
      if (document.hidden || !visible()) return Promise.resolve(false);
      suspended = false;
      const key = contextKey();
      // Source-scoped readers can change context without a project-change
      // event. A failure belongs only to the context that produced it.
      if (failedContext && failedContext !== key) { reset(); clearError(); failedContext = null; }
      // Only ordinary domain hints may wait. A publication, manual refresh
      // or reconnect supersedes the pending hint. Never slide its deadline.
      if(hintIntervalMs && domainHint && background && !afterCurrent && hintKey===key &&
          !failedContext && Date.now()<nextHint){
        if(hintTimer===null)hintTimer=window.setTimeout(()=>{
          hintTimer=null;
          if(contextKey()===key&&!document.hidden&&visible()&&!window.raijinUpdateSession?.active())
            void load({background:true,domainHint:true});
        },nextHint-Date.now());
        return Promise.resolve(false);
      }
      if (active?.key === key) {
        if (typeof afterCurrent !== 'function' && !(domainHint&&hintIntervalMs)) return active.promise;
        const request = active;
        // A confirmed publication can join a follow-up already requested by
        // a domain hint. Keep its cache invalidation, not just the hint.
        if(typeof afterCurrent==='function')request.invalidate=afterCurrent;
        if (!request.followUp) request.followUp = request.promise.then(success => {
          if (request.epoch !== epoch || contextKey() !== key || document.hidden || !visible() ||
              window.raijinUpdateSession?.active()) return false;
          // A generic hint is not a publication. On failure only the
          // reader's own retry policy may repeat a read without new evidence.
          if (!success && !request.invalidate) return false;
          request.invalidate?.();
          // A publication during a failed read still needs a later attempt.
          // Preserve the existing failure backoff instead of bypassing it or
          // silently dropping the publication at the background-read guard.
          if (failedContext === key && Date.now() < retryAt) {
            retryRefresh = request.invalidate || null;
            scheduleRetry(key);
            return false;
          }
          return load({background:true});
        });
        return request.followUp;
      }
      if (active) reset();
      if (background && failedContext === key && Date.now() < retryAt) {
        // A scoped publication is new evidence, even when no read is active.
        // Retain it until the existing backoff expires; ordinary background
        // refreshes do not start or extend retry timers.
        if (typeof afterCurrent === 'function') {
          retryRefresh = afterCurrent;
          if (retryTimer === null) scheduleRetry(key);
        }
        return Promise.resolve(false);
      }
      clearRetry();
      const node = document.querySelector(target);
      if (!node) return Promise.resolve(false);
      // Another caller may have repopulated the cache while we waited.
      // Reapply this scoped invalidation only when a replacement read starts.
      if (retryRefresh) { const invalidate = retryRefresh; retryRefresh = null; invalidate(); }
      if (rendered && rendered.key !== key) {
        node.textContent = progressText('preparing');
        rendered = null;
      }
      const request = {key, epoch, controller: new AbortController(), promise: null};
      const receipt = () => {
        if (rendered?.key !== key || rendered.node !== node || !node.isConnected) return '';
        const english = window.raijinLocale?.() === 'en-US';
        const time = rendered.received.toLocaleString(english ? 'en-US' : 'pt-BR');
        return ' ' + progressText('receipt', {time});
      };
      if(hintIntervalMs){clearHint();hintKey=key;nextHint=Date.now()+hintIntervalMs}
      active = request;
      request.promise = (async () => {
        let timer = null, slowTimer = null, pendingTimer = null, progressNote = null, rejectAbort = null, reading = false;
        try {
          // Settle even if a transport/cache ignores AbortSignal. A response
          // that arrives after a close/navigation must not retain UI ownership.
          const interrupted = new Promise((_resolve, reject) => {
            rejectAbort = () => reject(request.timeoutError || new DOMException('Read cancelled', 'AbortError'));
            request.controller.signal.addEventListener('abort', rejectAbort, {once: true});
          });
          if (timeoutMs) timer = window.setTimeout(() => {
            request.timeoutError = new Error(progressText('timeout'));
            request.controller.abort();
          }, timeoutMs);
          if (asyncPreparation) {
            const note = message => {
              if (active !== request || contextKey() !== key || !visible()) return;
              if (!progressNote) { progressNote = document.createElement('p'); progressNote.className = 'hint'; progressNote.setAttribute('role', 'status'); node.before(progressNote); }
              request.redrawProgress = () => { progressNote.textContent = message() + receipt(); };
              request.redrawProgress();
            };
            slowTimer = window.setTimeout(() => note(() => progressText('preparationSlow')), 120000);
            pendingTimer = window.setTimeout(() => note(() => progressText('preparationWaiting')), 300000);
          }
          reading = true;
          let displayed;
          const response = await Promise.race([
            // A panel can change scope without a navigation event. Check at
            // dispatch, including after admission and every WAITING backoff.
            asyncPreparation ? fetchLongInternal(path,
              {signal:request.controller.signal,priority,managedRead,globalRead,coordinated,
                onMeasuredRead:mark=>{displayed=mark}},
              (url,options)=>{
                if(active!==request || contextKey()!==key || !visible()){
                  request.controller.abort();
                  throw new DOMException('Read cancelled','AbortError');
                }
                return api(url,options);
              })
              : api(typeof path === 'function' ? path() : path,{signal:request.controller.signal,globalRead}), interrupted,
          ]);
          reading = false;
          const received = new Date();
          window.clearTimeout(timer); timer = null;
          if (request.controller.signal.aborted || contextKey() !== key || active !== request || !visible()) return false;
          // A preparation adapter may ignore AbortSignal just like a transport.
          // Do not leave callers waiting forever after navigation or close.
          const data = await Promise.race([prepare(response, {signal: request.controller.signal}), interrupted]);
          if (request.controller.signal.aborted || contextKey() !== key || active !== request || !visible()) return false;
          const signature = JSON.stringify([key, fingerprint(data)]);
          clearError();
          // No-op responses preserve focus, open menus, detail nodes and scroll.
          if (rendered?.node !== node || rendered.signature !== signature) {
            const focused = node.contains(document.activeElement) ? document.activeElement : null;
            const identity = focused ? ['id','data-cancel-discovery-job','data-active-task','data-active-discovery',
              'data-revoke-active-session','data-disable-active-user','data-session-row','data-session',
              'data-task-id','data-wave-id','data-source-id','data-pipeline-validation-run-id',
              'data-pipeline-recovery-run-id','data-pipeline-flight-board','onclick','data-help','name','aria-label']
              .filter(name => focused.hasAttribute(name)).map(name => [name, focused.getAttribute(name)]) : [];
            const taskSummary = focused?.tagName === 'SUMMARY' ? focused.closest('details')?.dataset.taskId : null;
            const detailSummary = focused?.tagName === 'SUMMARY' ? focused.closest('details')?.id : null;
            const scrollers = [...node.querySelectorAll('.table-wrap,.queue-table-wrap,.discovery-queue-table-wrap,[data-preserve-scroll]')]
              .map(item => [item.scrollLeft, item.scrollTop]);
            const detailKey = item => item.dataset.taskId ? 'task:'+item.dataset.taskId : 'id:'+item.id;
            const details = new Map([...node.querySelectorAll('details[data-task-id],details[id]')]
              .map(item => [detailKey(item), item.open]));
            render(data);
            for (const item of node.querySelectorAll('details[data-task-id],details[id]'))
              if (details.has(detailKey(item))) item.open = details.get(detailKey(item));
            [...node.querySelectorAll('.table-wrap,.queue-table-wrap,.discovery-queue-table-wrap,[data-preserve-scroll]')].forEach((item,index) => {
              if (scrollers[index]) [item.scrollLeft,item.scrollTop] = scrollers[index];
            });
            if (focused && (identity.length || taskSummary || detailSummary)) {
              [...node.querySelectorAll(focused.tagName)].find(item => identity.every(([name,value]) => item.getAttribute(name) === value)
                && (!taskSummary || item.closest('details')?.dataset.taskId === taskSummary)
                && (!detailSummary || item.closest('details')?.id === detailSummary))?.focus({preventScroll:true});
            }
          }
          // Even a no-op response confirms the panel again. This is the
          // browser receipt time, not the projection's computation time.
          rendered = {node, signature, key, received};
          displayed?.();
          failures = 0; retryAt = 0; failedContext = null;
          await Promise.race([after?.(data), interrupted]);
          return true;
        } catch (error) {
          if ((request.controller.signal.aborted && !request.timeoutError) || contextKey() !== key || active !== request || !visible()) return false;
          failures += 1; failedContext = key;
          clearHint();
          retryAt = Date.now() + Math.min(300000, 5000 * 2 ** Math.min(failures - 1, 6));
          if (!errorNote?.isConnected) {
            errorNote = document.createElement('p'); errorNote.className = 'warning';
            errorNote.dataset.panelReadError = target; errorNote.setAttribute('role', 'status'); node.before(errorNote);
          }
          const retained = rendered?.key === key && rendered.node === node && node.isConnected;
          redrawError = () => {
            if (!errorNote?.isConnected || contextKey() !== key) return;
            const message = error === request.timeoutError ? progressText('timeout') : errorMessage(error);
            errorNote.textContent = progressText(retained ? 'retained' : 'unavailable') + ' ' + message;
            if (retained) errorNote.textContent += receipt();
          };
          redrawError();
          onError?.(error,{reading});
          if (autoRetry && asyncPreparation && reading && transient(error))
            scheduleRetry(key);
          return false;
        } finally {
          window.clearTimeout(timer);
          window.clearTimeout(slowTimer); window.clearTimeout(pendingTimer); progressNote?.remove();
          if (rejectAbort) request.controller.signal.removeEventListener('abort', rejectAbort);
          if (active === request) active = null;
        }
      })();
      return request.promise;
    };
    const scheduleRetry = key => {
      clearRetry();
      const delay = Math.max(0, retryAt - Date.now()) + Math.floor(Math.random() * 1000);
      retryTimer = window.setTimeout(() => {
        retryTimer = null;
        if (failedContext !== key || contextKey() !== key) return;
        if (document.hidden || !visible()) { suspended = true; return; }
        if (onResume) void onResume(); else void load({background:true});
      }, delay);
    };
    const scopeChanged = () => {
      if(hintTimer!==null&&hintKey!==contextKey())clearHint();
      if ((active && active.key !== contextKey()) || (failedContext && failedContext !== contextKey())) reset();
      if (failedContext && failedContext !== contextKey()) { clearError(); failedContext = null; }
      if (rendered && rendered.key !== contextKey()) {
        rendered.node.textContent = progressText('preparing');
        rendered = null;
      }
    };
    const suspend = () => {
      epoch++;
      suspended = suspended || Boolean(active) || retryTimer !== null || hintTimer!==null;
      clearHint();
      clearRetry(); active?.controller.abort(); active = null;
    };
    const resume = () => {
      if (!suspended) return;
      suspended = false;
      if (document.hidden || !visible()) return;
      if (failedContext === contextKey() && Date.now() < retryAt) { scheduleRetry(failedContext); return; }
      // Wrappers can restore their own navigation/busy state; their load()
      // still deduplicates against the coalesced SSE resync.
      if (onResume) void onResume(); else void load({background:true});
    };
    // Navigation does not hide the browser tab. Stop pending admissions and
    // 202 retries for panels that left the screen, retaining their last DOM.
    // The destination owns its initial load (including showView(load:false)).
    const viewChanged = () => {
      if ((active || retryTimer !== null || hintTimer !== null) && !visible()) suspend();
    };
    const localizeNotices = () => {
      if ((!active?.redrawProgress && !redrawError) || !visible()) return;
      if (active?.key === contextKey()) active?.redrawProgress?.();
      redrawError?.();
    };
    const reader = {load, reset, scopeChanged, suspend, resume, viewChanged, localizeNotices}; readers.add(reader); return reader;
  };
  document.addEventListener('raijin:view-changed', () => {
    for (const reader of readers) reader.viewChanged();
  });
  document.addEventListener('raijin:project-changed', () => {
    for (const reader of readers) reader.scopeChanged();
  });
  document.addEventListener('visibilitychange', () => {
    for (const reader of readers) document.hidden ? reader.suspend() : reader.resume();
    if (!document.hidden) for (const [key,state] of catalogueRetries) scheduleCatalogueRetry(key,state);
  });
  function projectWavePage(panel,project,source,load){
    const copy=(key,fallback,values={})=>{
      const full='projectWaveUI.'+key,translated=window.t?.(full,values);
      return translated&&translated!==full?translated:
        fallback.replace(/{{(\w+)}}/g,(_,name)=>String(values[name]??''));
    };
    const scope=JSON.stringify([project,source]);
    const state=panel.wavePage?.scope===scope?panel.wavePage:{scope,trail:[null],number:1};
    const target=state.target||state, cursor=target.trail.at(-1);
    const query='&limit=100'+(cursor?'&after_source='+cursor.after_source+'&after_id='+cursor.after_id:'');
    // Retain only display metrics, for one confirmed page. Never carry
    // forward lifecycle state, actions or a row absent from this response.
    const totals=new Map();
    const retained=new Map();
    const metrics=(rows)=>{
      const observed=Date.now();
      const samePage=state===target&&panel.wavePage===state;
      return rows.map(row=>{
        if(!Number.isSafeInteger(row.source_id)||row.source_id<=0)return row;
        const previous=samePage&&state.totals?.get(row.id);
        const saved={source:row.source_id},display={...row};
        for(const field of ['objects','bytes']){
          if(row[field]!=null)saved[field]={value:row[field],observed};
          else if(previous?.source===row.source_id&&previous[field]){
            saved[field]=previous[field];
            retained.set(row.id+':'+field,saved[field].observed);
            display[field]=saved[field].value;
          }
        }
        totals.set(row.id,saved);
        return display;
      });
    };
    const validate=data=>{
      const next=data?.next_page,last=data?.waves?.at?.(-1);
      if(!Array.isArray(data?.waves)||data.waves.length>100||
          new Set(data.waves.map(row=>row?.id)).size!==data.waves.length||
          data.waves.some(row=>!Number.isSafeInteger(row?.id)||row.id<=0||
            (row.source_id!=null&&(!Number.isSafeInteger(row.source_id)||row.source_id<=0||
              (source&&String(row.source_id)!==source)))||
            [row.objects,row.bytes].some(value=>value!=null&&(!Number.isSafeInteger(value)||value<0)))||
          (data.project_id!=null&&data.project_id!==project)||
          (next!=null&&(!Number.isSafeInteger(next.after_source)||next.after_source<=0||
            !Number.isSafeInteger(next.after_id)||next.after_id<=0||
            next.after_source!==last?.source_id||next.after_id!==last?.id||
            (cursor?.after_source===next.after_source&&cursor.after_id>=next.after_id))))
        throw Error('Página de ondas do projeto inválida.');
    };
    const position=()=>{
      const wrapper=panel.querySelector('.project-waves-table-wrap');
      return {focus:panel.contains(document.activeElement)?document.activeElement.id:'',
        scroll:wrapper&&panel.wavePage===target?[wrapper.scrollTop,wrapper.scrollLeft]:null};
    };
    const commit=(data,{focus,scroll})=>{
      panel.wavePage={scope,source,trail:target.trail,number:target.number,totals};
      const current=panel.wavePage,next=data.next_page;
      const wrapper=panel.querySelector('.project-waves-table-wrap');
      let warning=null;
      if(retained.size){
        warning=document.createElement('p');
        warning.className='warning';warning.setAttribute('role','status');
        wrapper.before(warning);
      }
      if(scroll&&wrapper)[wrapper.scrollTop,wrapper.scrollLeft]=scroll;
      let label=null;
      const controls=[];
      if(next||cursor){
        const nav=document.createElement('div');nav.className='row project-wave-pages';
        label=document.createElement('span');
        label.setAttribute('role','status');nav.append(label);
        const button=(id,disabled,trail,number)=>{
          const element=document.createElement('button');
          element.id='project-waves-'+id;element.className='secondary';element.type='button';
          element.disabled=disabled;controls.push({element,key:id});
          element.onclick=async()=>{
            if(panel.wavePage!==current||current.target)return;
            current.target={trail,number};
            try{await load()}finally{delete current.target}
          };
          nav.append(element);
        };
        button('first',!cursor,[null],1);
        button('previous',current.trail.length<2,current.trail.slice(0,-1),current.number-1);
        button('next',!next,[...current.trail.slice(-19),next],current.number+1);
        wrapper.after(nav);
      }
      current.localize=()=>{
        const set=(node,text)=>{window.raijinExplicitLocale?.(node);if(node.textContent!==text)node.textContent=text;};
        const locale=window.raijinLocale?.()||'pt-BR';
        if(warning)set(warning,copy('retained','Previous totals for marked waves; oldest reading: {{date}}.',
          {date:new Date(Math.min(...retained.values())).toLocaleString(locale)}));
        if(label)set(label,copy('page','Page {{number}}',{number:new Intl.NumberFormat(locale).format(current.number)}));
        const fallbacks={first:'First',previous:'Previous',next:'Next',
          firstHelp:'Go to the first wave page for this filter.',
          previousHelp:'Go to the previous wave page for this filter.',
          nextHelp:'Open the next wave page for this filter.'};
        for(const {element,key} of controls){
          const title=copy(key,fallbacks[key]);
          set(element,title);element.setAttribute('aria-label',title);
          window.RaijinButtonTooltips?.set(element,{title,description:copy(key+'Help',fallbacks[key+'Help'])});
        }
      };
      current.localize();
      if(focus)panel.querySelector('#'+CSS.escape(focus))?.focus({preventScroll:true});
    };
    const rollback=()=>{
      const filter=panel.querySelector('#project-waves-source-filter');
      if(filter&&panel.wavePage)filter.value=panel.wavePage.source;
    };
    const marker=(id,field)=>retained.has(id+':'+field)?copy('marker',' (previous)'):'';
    return {query,validate,metrics,marker,commit,position,rollback};
  }

  const validateWavePage=(rows,sourceId,after,limit)=>{
    const invalidMetric=value=>value!=null&&(!Number.isSafeInteger(value)||value<0);
    if(!Array.isArray(rows)||rows.length>limit||rows.some((row,i)=>
        !Number.isSafeInteger(row?.id)||row.id<=(i?rows[i-1].id:after)||
        (row.source_id!=null&&String(row.source_id)!==sourceId)||
        [row.objects,row.bytes,row.transferred_objects,row.transferred_bytes].some(invalidMetric))){
      throw Object.assign(Error(window.raijinLocale?.()==='en-US'?'Invalid wave totals page.':'Página de totais de waves inválida.'),{retryable:false});
    }
  };
  window.RaijinPanelReads = {create,fetchLong,fetchValidation,validationNotice,fetchImportPreview,progress,retryCatalogue,clearCatalogueRetry,retryTransient,catalogueRead,cancelCatalogueRead,cancelCatalogueReads,sourceTimings,validateWavePage,projectWavePage};
})();
