/* Projection publications name their consumer. Do not turn a new queue version
   into a health/dashboard/catalog refresh or lose its scope while coalescing. */
(() => {
  const projectFamilies = new Set(['project-summary', 'project-cost', 'executive', 'discovery-queue', 'deep-audits', 'active-operations', 'transfer-queue', 'operations']);
  const modes = new Map();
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
  const published = (family, {view, projectId, sourceId} = {}) => modes.get(modeKey(family,
    ['waves','source-summary','pipeline-history'].includes(family) ? sourceId : view === 'dashboard' || ['sources', 'observability', 'transfer-queue'].includes(family) ? null : projectId)) === true;
  const actions = (change, {view, projectId, sourceId}) => {
    if (change.kind !== 'CONSOLE_PROJECTION_PUBLISHED') return [];
    if (change.family === 'operational-alerts') return ['alerts'];
    const family = change.family, global = view === 'queue' || view === 'dashboard';
    const project = global ? '' : String(projectId || ''), source = global ? '' : String(sourceId || '');
    if (family === 'projects' && view === 'dashboard') return ['operations'];
    if (family === 'transfer-queue') return view === 'queue' && change.migration_project_id == null ? ['transfer'] : [];
    if (family === 'restore-monitor') return view === 'queue' && change.migration_project_id == null ? ['monitor'] : [];
    if (projectFamilies.has(family) && String(change.migration_project_id || '') !== project) return [];
    const projectMatches = !project || change.migration_project_id == null || String(change.migration_project_id) === project;
    if (!projectMatches) return [];
    if (family === 'operations') return ['dashboard', 'queue'].includes(view) ? ['operations'] : [];
    if (family === 'observability') return ['dashboard', 'queue'].includes(view) ? ['observability'] : [];
    if (view === 'queue') {
      return ({'transfer-queue': ['transfer'], 'deep-audits': ['audits'],
        'active-operations': ['active'], 'discovery-queue': ['discovery']})[family] || [];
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
    // The executive modal owns its timer; do not reload the source selector.
    return [];
  };
  const paths = {
    sources: '/api/sources', projects: '/api/migration-projects',
    transfer: '/api/transfer-queue', audits: '/api/deep-audits', active: '/api/active-operations',
    discovery: '/api/discovery-queue',
    alerts: '/api/operational-alerts',
    operations: '/api/operations',
    observability: '/api/observability',
  };
  const projectScopedPaths = new Set(['/api/operations', '/api/deep-audits',
    '/api/active-operations', '/api/discovery-queue']);
  // Synchronous notices only. Never add consumers that can start a read here.
  const notifyManual = change => {
    switch (change.family) {
      case 'wave-cost': case 'source-cost':
        window.RaijinCostModal?.publication(change); break;
      case 'wave-report':
        window.RaijinWaveReportPublication?.publication(change); break;
      case 'source-completion': case 'source-throughput':
        window.RaijinSourceCompletionPublication?.publication(change); break;
      default: return false;
    }
    return true;
  };
  const refresh = async (changes, context) => {
    for (const change of changes) if (change.family === 'executive') window.raijinExecutivePublication?.(change);
    for (const change of changes) notifyManual(change);
    for (const change of changes) recordMode(change.family,
      ['waves','source-summary','source-summary-light','source-report','source-completion','source-throughput','pipeline-history'].includes(change.family) ? change.source_id
        : projectFamilies.has(change.family) ? change.migration_project_id : null, true);
    const requested = new Set(changes.flatMap(change => actions(change, context)));
    if(context.resyncHistory)requested.delete('pipelines');
    // READY_SYNC/RESYNC already schedules the project page and, when the
    // waves topic is present, the selected source through readMigration.
    if (context.resyncWaves !== undefined) {
      requested.delete('project-waves');
      if (context.resyncWaves) requested.delete('waves');
    }
    // These independent publications may complete in either order. Never
    // discard a monitor hint because a lane read was merely requested:
    // that read can fail or remain pending. The monitor owns its coalescing.
    const actionPaths = new Map();
    const invalidate = path => {
      const pending = [];
      if (path) for (const [key, entry] of apiReadCache) {
        const url = new URL(key, 'http://raijin.local');
        if (url.pathname !== path) continue;
        if (projectScopedPaths.has(path)) {
          const projects = url.searchParams.getAll('project_id');
          if ((projects[projects.length - 1] || '') !== (['dashboard','queue'].includes(context.view) ? '' : String(context.projectId || ''))) continue;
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
      monitor: () => window.raijinRefreshRestoreMonitor?.({publication:true}) ?? false,
      observability: () => window.raijinRefreshObservabilityPanel?.(options('observability')),
      transfer: () => loadTransferQueuePanel(options('transfer')), audits: () => loadDeepAuditPanel(options('audits')),
      active: () => window.refreshActiveOperations?.(options('active')), discovery: () => loadDiscoveryQueue(null, options('discovery')),
      sources: () => loadSources(), projects: () => window.raijinRefreshProjectCatalog?.(),
      'project-summary': () => window.raijinRefreshProjectSummary?.(), 'project-waves': () => window.raijinRefreshProjectWaves?.(),
      summary: () => loadSummary(), waves: () => loadWaves(),
      pipelines: () => window.raijinRefreshPipelineHistory?.(options('pipelines')),
    };
    const dispatch = action => {
      const path = actionPaths.get(action), pending = pendingByAction.get(action);
      // These readers own an AbortSignal and therefore bypass apiReadCache.
      // An older, independently owned cached request must not stall them.
      if (['operations', 'observability', 'transfer', 'audits', 'active', 'discovery',
        'summary', 'waves', 'pipelines', 'project-summary', 'project-waves'].includes(action)) {
        if (['project-summary', 'project-waves'].includes(action)
            && String(window.raijinSelectedProjectId || '') !== String(context.projectId || '')) return false;
        if (['summary', 'waves', 'pipelines'].includes(action)
            && ((context.projectId && String(window.raijinSelectedProjectId || '') !== String(context.projectId))
              || typeof selectedSource === 'undefined' || String(selectedSource || '') !== String(context.sourceId || ''))) return false;
        for (const [cacheKey, entry] of pending || []) {
          const discard = () => { if (apiReadCache.get(cacheKey) === entry) apiReadCache.delete(cacheKey); };
          void entry.promise.then(discard, discard);
        }
        return loaders[action]();
      }
      return loaders[action]();
    };
    const results = await Promise.allSettled([...requested].map(action => Promise.resolve().then(() => dispatch(action))));
    return results.filter(result => result.status === 'fulfilled' && result.value !== false).length;
  };
  window.RaijinPublicationRefresh = {actions, refresh, observe, published, notifyManual};
  document.dispatchEvent(new Event('raijin:publication-router-ready'));
})();
