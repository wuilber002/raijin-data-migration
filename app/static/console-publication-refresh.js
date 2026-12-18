/* Projection publications name their consumer. Do not turn a new queue version
   into a health/dashboard/catalog refresh or lose its scope while coalescing. */
(() => {
  const projectFamilies = new Set(['project-summary', 'project-cost', 'executive', 'discovery-queue', 'deep-audits', 'active-operations', 'transfer-queue', 'operations']);
  const modes = new Map();
  const deferredFlights = new Map();
  const cancelDeferred = predicate => {
    for (const [key, state] of deferredFlights) if (predicate(state)) {
      state.cancelled = true;
      deferredFlights.delete(key);
      state.wake?.();
    }
  };
  document.addEventListener('raijin:project-changed', () => cancelDeferred(state => state.scoped || state.sourceScoped));
  document.addEventListener('raijin:source-changed', () => cancelDeferred(state => state.sourceScoped));
  const waitVisible = state => new Promise(resolve => {
    const wake = () => {
      if (document.hidden && !state.cancelled) return;
      document.removeEventListener('visibilitychange', wake);
      state.wake = null;
      resolve(!state.cancelled);
    };
    state.wake = wake;
    document.addEventListener('visibilitychange', wake);
    wake();
  });
  const modeKey = (family, scope) => JSON.stringify([family, String(scope || '')]);
  const recordMode = (family, scope, enabled) => {
    modes.set(modeKey(family, scope), enabled);
    while (modes.size > 1024) modes.delete(modes.keys().next().value);
  };
  const observe = (path, response) => {
    if (!response.ok) return; // failure/304 is not a rollback to the legacy reader
    const url = new URL(path, 'http://raijin.local'), route = url.pathname;
    let family = ({'/api/sources':'sources','/api/deep-audits':'deep-audits',
      '/api/transfer-queue':'transfer-queue','/api/active-operations':'active-operations',
      '/api/discovery-queue':'discovery-queue', '/api/operations':'operations', '/api/observability':'observability'})[route], scope = url.searchParams.get('project_id');
    const source = route.match(/^\/api\/sources\/(\d+)\/(summary|waves|pipeline-history)$/);
    if (source) { family = source[2] === 'summary' ? 'source-summary' : source[2]; scope = source[1]; }
    if (['sources', 'observability'].includes(family)) scope = null;
    if (family) recordMode(family, scope, Boolean(response.headers.get('X-Raijin-Read-State')));
  };
  const published = (family, {projectId, sourceId} = {}) => modes.get(modeKey(family,
    ['waves','source-summary','pipeline-history'].includes(family) ? sourceId : ['sources', 'observability', 'transfer-queue'].includes(family) ? null : projectId)) === true;
  const actions = (change, {view, projectId, sourceId}) => {
    if (change.kind !== 'CONSOLE_PROJECTION_PUBLISHED') return [];
    if (change.family === 'operational-alerts') return ['alerts'];
    const family = change.family, project = String(projectId || ''), source = String(sourceId || '');
    if (family === 'transfer-queue') return view === 'queue' && change.migration_project_id == null ? ['transfer'] : [];
    if (projectFamilies.has(family) && String(change.migration_project_id || '') !== project) return [];
    const projectMatches = !project || change.migration_project_id == null || String(change.migration_project_id) === project;
    if (!projectMatches) return [];
    if (family === 'operations') return ['dashboard', 'queue'].includes(view) ? ['operations'] : [];
    if (family === 'observability') return ['dashboard', 'queue'].includes(view) ? ['observability'] : [];
    if (view === 'queue') {
      return ({'transfer-queue': ['transfer'], 'deep-audits': ['audits'],
        'active-operations': ['active'], 'discovery-queue': ['discovery'], 'projects': ['queue-projects']})[family] || [];
    }
    if (view !== 'migrations') return [];
    if (family === 'sources') return ['sources'];
    if (family === 'projects') return ['projects'];
    if (family === 'project-summary' || family === 'project-cost') return ['project-summary'];
    if (family === 'waves') {
      const result = project && String(change.migration_project_id || '') === project ? ['project-waves'] : [];
      if (source && String(change.source_id || '') === source) result.push('waves');
      return result;
    }
    if (['source-summary', 'source-summary-light'].includes(family) && source && String(change.source_id || '') === source) return ['summary'];
    if (family === 'pipeline-history' && source && String(change.source_id || '') === source) return ['pipelines'];
    // Source report is a download; the executive modal keeps its explicitly
    // opened version. Neither has to reload the source selector behind it.
    return [];
  };
  const paths = {
    sources: '/api/sources', projects: '/api/migration-projects', 'queue-projects': '/api/migration-projects',
    transfer: '/api/transfer-queue', audits: '/api/deep-audits', active: '/api/active-operations',
    discovery: '/api/discovery-queue',
    alerts: '/api/operational-alerts',
    operations: '/api/operations',
    observability: '/api/observability',
  };
  const projectScopedPaths = new Set(['/api/operations', '/api/deep-audits',
    '/api/active-operations', '/api/discovery-queue']);
  const globalDeferredPaths = new Set(['/api/observability', '/api/transfer-queue']);
  const refresh = async (changes, context) => {
    // A financial dialog holds the explicitly opened version, like the
    // executive report. An inline offer must not become a background estimate.
    for (const change of changes) if (['wave-cost', 'source-cost'].includes(change.family)) window.RaijinCostModal?.publication(change);
    for (const change of changes) if (change.family === 'wave-report') window.RaijinWaveReportPublication?.publication(change);
    for (const change of changes) if (change.family === 'source-completion') window.RaijinSourceCompletionPublication?.publication(change);
    for (const change of changes) recordMode(change.family,
      ['waves','source-summary','source-summary-light','source-report','source-completion','pipeline-history'].includes(change.family) ? change.source_id
        : projectFamilies.has(change.family) ? change.migration_project_id : null, true);
    const requested = new Set(changes.flatMap(change => actions(change, context)));
    const actionPaths = new Map();
    const invalidate = path => {
      const pending = [];
      if (path) for (const [key, entry] of apiReadCache) {
        const url = new URL(key, 'http://raijin.local');
        if (url.pathname !== path) continue;
        if (projectScopedPaths.has(path)) {
          const projects = url.searchParams.getAll('project_id');
          if ((projects[projects.length - 1] || '') !== String(context.projectId || '')) continue;
        }
        if (entry.pending) {
          if (entry.promise && typeof entry.promise.then === 'function') pending.push([key, entry]);
          continue;
        }
        apiReadCache.delete(key);
      }
      return pending;
    };
    const pendingByAction = new Map();
    for (const action of requested) {
      let path = paths[action];
      if (action === 'summary') path = `/api/sources/${context.sourceId}/summary`;
      if (action === 'waves') path = `/api/sources/${context.sourceId}/waves`;
      if (action === 'pipelines') path = `/api/sources/${context.sourceId}/pipeline-history`;
      if (action === 'project-summary') path = `/api/migration-projects/${context.projectId}/summary`;
      if (action === 'project-waves') path = `/api/migration-projects/${context.projectId}/waves`;
      actionPaths.set(action,path);
      pendingByAction.set(action,invalidate(path));
    }
    const options = action => ({background:true,afterCurrent:()=>invalidate(actionPaths.get(action))});
    const loaders = {
      // The ticker owns independent per-source coalescing. Do not hold an SSE
      // publication slot while its unrelated VM status request is pending.
      alerts: () => { void Promise.resolve(refreshOperationalMessages()).catch(() => {}); },
      operations: () => window.raijinRefreshOperationsPanel?.(options('operations')),
      observability: () => window.raijinRefreshObservabilityPanel?.(options('observability')),
      transfer: () => loadTransferQueuePanel(options('transfer')), audits: () => loadDeepAuditPanel(options('audits')),
      active: () => window.refreshActiveOperations?.(options('active')), discovery: () => loadDiscoveryQueue(null, options('discovery')),
      sources: () => loadSources(), projects: () => window.raijinRefreshProjectCatalog?.(),
      'queue-projects': () => window.raijinRefreshQueueProjectCatalog?.(),
      'project-summary': () => window.raijinRefreshProjectSummary?.(), 'project-waves': () => window.raijinRefreshProjectWaves?.(),
      summary: () => loadSummary(), waves: () => loadWaves(),pipelines:()=>window.raijinRefreshPipelineHistory?.({background:true}),
    };
    const dispatch = action => {
      const path = actionPaths.get(action), pending = pendingByAction.get(action);
      // Only the explicitly listed panels use this deferred path. Waiting is
      // detached so a slow unrelated cache owner never occupies an SSE slot.
      const projectDetail = ['project-summary', 'project-waves'].includes(action);
      const scoped = projectScopedPaths.has(path) || projectDetail;
      const sourceScoped = ['summary', 'waves', 'pipelines'].includes(action);
      if (!scoped && !sourceScoped && !globalDeferredPaths.has(path)) return loaders[action]();
      const selected = (scoped || sourceScoped) ? String(window.raijinSelectedProjectId || '') : null;
      const source = sourceScoped && typeof selectedSource !== 'undefined' ? String(selectedSource || '') : null;
      if (projectDetail && selected !== String(context.projectId || '')) return false;
      if (sourceScoped && source !== String(context.sourceId || '')) return false;
      const key = JSON.stringify([action, scoped ? String(context.projectId || '') : null, selected, source]);
      let state = deferredFlights.get(key);
      if (state) {
        for (const [cacheKey, entry] of pending || []) state.pending.set(entry, cacheKey);
        return false; // The read has not completed yet.
      }
      if (!pending?.length) return loaders[action]();
      state = {pending:new Map(pending.map(([cacheKey, entry]) => [entry, cacheKey])),
        scoped, sourceScoped, cancelled:false, wake:null};
      deferredFlights.set(key, state);
      const flight = (async () => {
        for (;;) {
          while (state.pending.size) {
            const batch = [...state.pending];
            await Promise.allSettled(batch.map(([entry]) => entry.promise));
            for (const [entry, cacheKey] of batch) {
              if (apiReadCache.get(cacheKey) === entry) apiReadCache.delete(cacheKey);
              state.pending.delete(entry);
            }
            if (state.cancelled) return false;
          }
          if (!document.hidden) break;
          if (!await waitVisible(state)) return false;
        }
        if (((scoped || sourceScoped) && String(window.raijinSelectedProjectId || '') !== selected)
            || (sourceScoped && (typeof selectedSource === 'undefined' || String(selectedSource || '') !== source))) return false;
        invalidate(path);
        // The wait is over. A later publication during the replacement read
        // must create a new wait rather than being absorbed by this one.
        if (deferredFlights.get(key) === state) deferredFlights.delete(key);
        const result = await loaders[action]();
        if (result !== false && !document.hidden
            && (!(scoped || sourceScoped) || String(window.raijinSelectedProjectId || '') === selected)
            && (!sourceScoped || (typeof selectedSource !== 'undefined' && String(selectedSource || '') === source))) {
          document.dispatchEvent(new CustomEvent('raijin:publication-read-complete', {
            detail:{view:context.view, projectId:selected, sourceId:source,
              projectScoped:scoped || sourceScoped, sourceScoped}
          }));
        }
        return result;
      })().finally(() => { if (deferredFlights.get(key) === state) deferredFlights.delete(key); });
      void flight.catch(() => {});
      return false; // Completion is reported by the event above, not by enqueueing.
    };
    const results = await Promise.allSettled([...requested].map(action => Promise.resolve().then(() => dispatch(action))));
    return results.filter(result => result.status === 'fulfilled' && result.value !== false).length;
  };
  window.RaijinPublicationRefresh = {actions, refresh, observe, published};
  document.dispatchEvent(new Event('raijin:publication-router-ready'));
})();
