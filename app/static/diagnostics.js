/* Independent admin evidence channel: no dashboard, update gate or workers. */
(() => {
  'use strict';
  const $ = selector => document.querySelector(selector);
  const status = $('#status');
  let busy = false;
  const csrf = () => decodeURIComponent(document.cookie.match(/(?:^|; )raijin_csrf=([^;]+)/)?.[1] || '') || sessionStorage.getItem('raijin_csrf') || '';
  async function api(path, options = {}, timeoutMs = 20000) {
    const controller = new AbortController(), timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const response = await fetch(path, {...options, cache:'no-store', signal:controller.signal,
        headers:{'content-type':'application/json', 'x-raijin-csrf-token':csrf(), ...options.headers}});
      if (response.status === 401) {
        location.assign('/login?diagnostics=1');
        throw new Error('Sua sessão expirou. Entre novamente para enviar o diagnóstico.');
      }
      const value = await response.json();
      if (!response.ok) throw new Error(typeof value.detail === 'string' ? value.detail : 'Não foi possível concluir a solicitação.');
      return value;
    } catch (error) {
      if (error.name === 'AbortError') throw new Error('A API não respondeu no prazo. Aguarde o serviço voltar e atualize o estado; a manutenção não precisa ser encerrada.');
      throw error;
    } finally { clearTimeout(timer); }
  }
  async function action(run) {
    if (busy) return;
    busy = true;
    document.querySelectorAll('button, #period').forEach(node => { node.disabled = true; });
    try { await run(); }
    catch (error) { status.textContent = error.message || 'Não foi possível concluir o diagnóstico.'; }
    finally {
      busy = false;
      document.querySelectorAll('button, #period').forEach(node => { node.disabled = false; });
    }
  }
  async function refresh() {
    const state = await api('/api/admin/diagnostic-bundle');
    $('#par-state').textContent = state.configured ? 'PAR configurada. Você pode gerar ou reenviar uma coleta.' : 'Cadastre uma PAR válida para enviar o bundle.';
    return state;
  }
  async function upload(interval) {
    status.textContent = 'Validando a PAR, preparando o ZIP e enviando os logs…';
    const result = await api('/api/admin/diagnostic-bundle', {method:'POST', body:JSON.stringify({
      ...interval,client_context:window.raijinDiagnosticContext?.snapshot()||[]})}, 180000);
    const partial = result.partial ? `\nBundle parcial: dados indisponíveis em ${(result.unavailable_datasets || []).join(', ')}. Os logs coletados foram incluídos.` : '';
    status.textContent = `Bundle enviado: ${result.object_name}\n${result.size_bytes} bytes · SHA-256 ${result.sha256}${partial}`;
  }
  function intervalFrom(state) {
    if (state.pending || state.status !== 'SUCCEEDED' || !state.available || !state.full_export || state.truncated
        || state.component !== 'all' || state.level !== 'all' || !state.from || !state.until) {
      throw new Error('Ainda não há coleta completa disponível. Aguarde a coleta em curso ou gere uma nova.');
    }
    return {start_at:state.from, end_at:state.until};
  }
  $('#generate').addEventListener('click', () => action(async () => {
    if (!(await refresh()).configured) throw new Error('Cadastre uma PAR válida antes de enviar.');
    const hours = Number($('#period').value), end = new Date(), start = new Date(end.getTime() - hours * 3600000);
    const interval = {start_at:start.toISOString(), end_at:end.toISOString()};
    status.textContent = 'Coletando logs de todos os componentes, inclusive dos serviços em manutenção…';
    await api('/api/admin/application-logs', {method:'POST', body:JSON.stringify({...interval, component:'all', level:'all', full_export:true})});
    const deadline = Date.now() + 10 * 60000;
    while (Date.now() < deadline) {
      await new Promise(resolve => setTimeout(resolve, 2000));
      const state = await api('/api/admin/application-logs?bundle=true&include_content=false');
      if (state.pending) continue;
      const collected = intervalFrom(state);
      if (new Date(collected.start_at).getTime() !== start.getTime() || new Date(collected.end_at).getTime() !== end.getTime()) {
        throw new Error('A coleta disponível pertence a outro período. Atualize o estado e tente novamente.');
      }
      await upload(interval);
      return;
    }
    throw new Error('A coleta ainda não terminou. Use “Enviar coleta já disponível” quando ela estiver concluída; não é necessário sair da manutenção.');
  }));
  $('#retry').addEventListener('click', () => action(async () => {
    const state = await api('/api/admin/application-logs?bundle=true&include_content=false');
    await upload(intervalFrom(state));
  }));
  $('#refresh').addEventListener('click', () => action(async () => {
    await refresh();
    const state = await api('/api/admin/application-logs?bundle=true&include_content=false');
    status.textContent = state.pending ? 'Coleta em andamento no host. Aguarde para enviar.' : 'Diagnóstico disponível, independentemente do estado da manutenção.';
  }));
  $('#par-form').addEventListener('submit', event => {
    event.preventDefault();
    void action(async () => {
      await api('/api/admin/diagnostic-bundle/par', {method:'PUT', body:JSON.stringify({par_url:$('#par-url').value, prefix:$('#par-prefix').value})});
      $('#par-url').value = '';
      await refresh();
      status.textContent = 'PAR salva. Gere um bundle ou envie a coleta já disponível.';
    });
  });
  void action(async () => {
    await refresh();
    status.textContent = 'Diagnóstico pronto para uso, inclusive durante manutenção ou atualização.';
  });
})();
