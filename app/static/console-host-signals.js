/* Host liveness is independent from persisted migration counters. Unknown
   service status must not become "zero workers" or a fake zero measurement. */
(() => {
  const measure = value => {
    if (value == null || value === '' || typeof value === 'boolean') return null;
    const number = Number(value);
    return Number.isFinite(number) && number >= 0 ? number : null;
  };
  const count = value => {
    const number = measure(value);
    return Number.isInteger(number) ? number : null;
  };
  const service = (platform, name) => {
    if (platform?.available === false) return null;
    const state = String(platform?.services?.[name] ?? '').trim().toLowerCase();
    if (['active', 'running'].includes(state)) return true;
    if (['inactive', 'failed', 'dead', 'stopped', 'exited', 'not-found'].includes(state)) return false;
    return null; // Missing, unknown or transitioning is not an observed stop.
  };
  const cohort = (platform, name, values = {}) => {
    const running = service(platform, name);
    if (running === false) return {active: 0, busy: 0, idle: 0};
    if (running == null) return {active: null, busy: null, idle: null};
    const active = count(values.active), occupied = count(values.busy);
    const busy = active == null || occupied == null ? null : Math.min(active, occupied);
    return {active, busy, idle: active == null || busy == null ? null : Math.max(0, active - busy)};
  };
  const backupTracker = () => {
    let lastSample = null, consecutiveMissingBackupSnapshots = 0;
    return platform => {
      if (!platform?.available || !platform.generated_at || platform.postgres_remote_backup_available === false || !Object.hasOwn(platform, 'last_postgres_backup')) return false;
      if (platform.generated_at !== lastSample) {
        lastSample = platform.generated_at;
        consecutiveMissingBackupSnapshots = platform.last_postgres_backup === null ? consecutiveMissingBackupSnapshots+1 : 0;
      }
      return platform.last_postgres_backup === null && consecutiveMissingBackupSnapshots >= 2;
    };
  };
  window.RaijinHostSignals = {measure, service, cohort, backupTracker, display: value => value == null ? '—' : fmt(value)};
})();
