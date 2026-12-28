/* Independent admin evidence channel: no dashboard, update gate or workers. */
(() => {
  'use strict';
  const $ = selector => document.querySelector(selector);
  const status = $('#status');
  const language = $('#language');
  const parState = $('#par-state');
  // Diagnostics must work even if the console catalogs are unavailable during a restart.
  const translate = (key, values) => window.t && window.i18next?.exists(key)
    ? window.t(key, values) : values?.defaultValue || key;
  const labels = new Map();
  function show(node, value) {
    const render = typeof value === 'function' ? value : () => translate(value);
    labels.set(node, render);
    node.textContent = render();
  }
  function localize() {
    document.title = translate('RAIJIN — Diagnóstico');
    language.value = window.raijinLocale() === 'en-US' ? 'en' : 'pt';
    for (const [node, render] of labels) {
      window.raijinExplicitLocale(node);
      node.textContent = render();
    }
  }
  document.addEventListener('DOMContentLoaded', () => {
    window.raijinI18nReady?.then(() => {
      if (!window.i18next.hasResourceBundle(window.raijinLocale(), 'translation')) {
        document.documentElement.lang = 'pt-BR';
        return;
      }
      $('#language-control').hidden = false;
      localize();
      document.addEventListener('raijin:language-changed', localize);
      language.addEventListener('change', async () => {
        const previous = window.raijinLocale() === 'en-US' ? 'en' : 'pt';
        language.disabled = true;
        try {
          await window.setLanguage(language.value);
          if (!window.i18next.hasResourceBundle(window.raijinLocale(), 'translation')) {
            await window.setLanguage(previous);
            $('#language-control').hidden = true;
          }
        } finally { language.disabled = false; }
      });
    });
  });
  function errorMessage(error) {
    if (error.hostKey) return translate(error.hostKey, {defaultValue:error.message});
    if (error instanceof TypeError) return translate('diagnosticsPage.network', {
      defaultValue:'Não foi possível acessar a API. Aguarde o serviço voltar e atualize o estado.'});
    if (error instanceof SyntaxError) return translate('diagnosticsPage.response', {
      defaultValue:'Resposta inesperada da API. Atualize o estado e tente novamente.'});
    const detail = error.message || 'Não foi possível concluir o diagnóstico.';
    const code = detail.match(/^(Upload do bundle recusado pela PAR|A PAR não está válida para leitura e sobrescrita) \(HTTP (\d{3})\)$/);
    if (code) return translate(code[1].startsWith('Upload') ? 'diagnosticsPage.uploadRejected' : 'diagnosticsPage.parRejected',
      {code:code[2], defaultValue:detail});
    return translate(detail);
  }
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
    catch (error) { show(status, () => errorMessage(error)); }
    finally {
      busy = false;
      document.querySelectorAll('button, #period').forEach(node => { node.disabled = false; });
    }
  }
  async function refresh() {
    const state = await api('/api/admin/diagnostic-bundle');
    show(parState, state.configured ? 'PAR configurada. Você pode gerar ou reenviar uma coleta.' : 'Cadastre uma PAR válida para enviar o bundle.');
    return state;
  }
  async function upload(interval) {
    show(status, 'Validando a PAR, preparando o ZIP e enviando os logs…');
    const result = await api('/api/admin/diagnostic-bundle', {method:'POST', body:JSON.stringify({
      ...interval,client_context:window.raijinDiagnosticContext?.snapshot()||[]})}, 180000);
    show(status, () => {
      const size = Number(result.size_bytes).toLocaleString(window.raijinLocale?.() || 'pt-BR');
      const receipt = translate('diagnosticsPage.uploaded', {
        name:result.object_name, size, checksum:result.sha256,
        defaultValue:`Bundle enviado: ${result.object_name}\n${size} bytes · SHA-256 ${result.sha256}`
      });
      if (!result.partial) return receipt;
      const datasets = (result.unavailable_datasets || []).join(', ');
      return receipt + '\n' + translate('diagnosticsPage.partial', {datasets,
        defaultValue:`Bundle parcial: dados indisponíveis em ${datasets}. Os logs coletados foram incluídos.`});
    });
  }
  // A pending request can still carry the previous collection's result.
  // Use only the public status; never render arbitrary host output here.
  function checkHostResult(state) {
    if (state?.pending === true) return;
    const fail = (key, fallback) => {
      throw Object.assign(new Error(fallback), {hostKey:'diagnosticUi.' + key});
    };
    if (state?.pending !== false) return fail('logsInvalidResponse', 'Resposta de logs da aplicação incompatível.');
    switch (state.status) {
      case 'IDLE':
      case 'SUCCEEDED': return;
      case 'FAILED': return fail('logsFailed', 'O host não conseguiu coletar os logs da aplicação.');
      case 'REJECTED': return fail('logsRejected', 'Período de logs inválido.');
      case 'UNKNOWN': return fail('logsUnreadable', 'Não foi possível ler o resultado da coleta de logs no host.');
      default: return fail('logsInvalidResponse', 'Resposta de logs da aplicação incompatível.');
    }
  }
  function intervalFrom(state) {
    checkHostResult(state);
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
    show(status, 'Coletando logs de todos os componentes, inclusive dos serviços em manutenção…');
    await api('/api/admin/application-logs', {method:'POST', body:JSON.stringify({...interval, component:'all', level:'all', full_export:true})});
    const deadline = Date.now() + 10 * 60000;
    while (Date.now() < deadline) {
      await new Promise(resolve => setTimeout(resolve, 2000));
      const state = await api('/api/admin/application-logs?bundle=true&include_content=false');
      if (state?.pending === true) continue;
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
    checkHostResult(state);
    show(status, state.pending ? 'Coleta em andamento no host. Aguarde para enviar.' : 'Diagnóstico disponível, independentemente do estado da manutenção.');
  }));
  $('#par-form').addEventListener('submit', event => {
    event.preventDefault();
    void action(async () => {
      await api('/api/admin/diagnostic-bundle/par', {method:'PUT', body:JSON.stringify({par_url:$('#par-url').value, prefix:$('#par-prefix').value})});
      $('#par-url').value = '';
      await refresh();
      show(status, 'PAR salva. Gere um bundle ou envie a coleta já disponível.');
    });
  });
  void action(async () => {
    await refresh();
    show(status, 'Diagnóstico pronto para uso, inclusive durante manutenção ou atualização.');
  });
})();
