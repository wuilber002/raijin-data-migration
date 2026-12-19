(() => {
  'use strict';
  const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const api = (...args) => window.api(...args);
  let snapshot = null, pending = false, timer = null;
  const labels = {
    running_tasks:'Tarefas locais em execução (restore, transferência ou auditoria)',
    pending_tasks:'Tarefas pendentes/agendadas — serão preservadas',
    discovery:'Discovery em fila ou execução', running_discovery:'Discovery em execução local',
    transfer_leases:'Transferências atribuídas/reservadas — aguardando liberação',
    external_restores:'Restores externos — não precisam terminar para atualizar',
    transfer_backlog:'Backlog de transferência — será preservado, não esvaziado',
  };
  function workEvidence(item) {
    return [
      `#${item.id}`, item.kind||item.mode, item.state||item.status,
      item.source_id&&`source #${item.source_id}`, item.wave_id&&`wave #${item.wave_id}`,
      (item.worker_id||item.lease_owner)&&`responsável: ${item.worker_id||item.lease_owner}`,
      item.available_at&&`previsto: ${new Date(item.available_at).toLocaleString()}`,
      item.batch_job_id&&`Batch AWS: ${item.batch_job_id}`,
      item.checkpoint_pages_completed!=null&&`checkpoint: ${item.checkpoint_pages_completed} página(s), ${item.checkpoint_objects_observed||0} objeto(s) observados`,
    ].filter(value=>value!==null&&value!==undefined&&value!==false&&value!==0&&value!=='').map(esc).join(' · ');
  }
  function previewMarkup(data) {
    const categories = data.categories || {};
    return `<section class="maintenance-preview"><h3>Trabalho conhecido antes da atualização</h3><p>Listas limitadas a 20 registros por categoria; não são contagens integrais do inventário.</p>${Object.entries(categories).filter(([key])=>key!=='running_discovery').map(([key,group])=>`<details><summary>${esc(labels[key]||key)}: ${group.more?'pelo menos ':''}${esc(group.count_lower_bound||0)}</summary><ul>${(group.items||[]).map(item=>`<li>${workEvidence(item)}</li>`).join('')||'<li>Nenhum registro nesta categoria.</li>'}</ul></details>`).join('')}<p>Restore aceito pela AWS não será cancelado nem reenviado. A manutenção não congela a validade das cópias temporárias.</p>${!data.capability_ready?'<p class="warning">Nem todos os executores comprovaram suporte ao protocolo. Verifique os componentes; a primeira instalação exige o procedimento CLI supervisionado.</p>':''}</section>`;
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
    if(menu&&!document.getElementById('maintenance-settings-menu')){
      const item=document.createElement('button');item.id='maintenance-settings-menu';item.type='button';item.setAttribute('role','menuitem');
      item.innerHTML='<span class="settings-menu-icon">⏸</span><strong>Manutenção</strong><small>Drenagem, atualização e retomada manual</small>';
      item.addEventListener('click',()=>{window.openSettingsSection?.('console-maintenance-section');void refresh()});
      menu.append(item);
    }
    return panel;
  }
  function renderBanner() {
    if (!snapshot) return;
    const banner=ensureBanner(),active=Boolean(snapshot.active);
    document.documentElement.classList.toggle('maintenance-active',active);
    banner.classList.toggle('hidden',!active);
    const heading=snapshot.state==='DRAINING'
      ? 'Raijin entrando em manutenção — novas operações bloqueadas; aguardando checkpoints.'
      : 'Raijin em manutenção — processamento suspenso, aguardando liberação manual.';
    if (active) {
      const text = `${heading} Estado: ${snapshot.state}.`;
      const bannerSignature=`${text}:${window.raijinConsoleRole}`;
      if(banner.dataset.message!==bannerSignature){
        banner.dataset.message=bannerSignature;
        banner.innerHTML=`<strong>${esc(text)}</strong>${window.raijinConsoleRole==='ADMIN'?'<button type="button" class="secondary" id="maintenance-open-settings">Gerenciar manutenção</button>':''}`;
        banner.querySelector('button')?.addEventListener('click',()=>{
          ensurePanel();window.openSettingsSection?.('console-maintenance-section');
          void refresh();
        });
      }
    }
  }
  function render() {
    if (!snapshot) return;
    renderBanner();
    const active=Boolean(snapshot.active);
    const heading=snapshot.state==='DRAINING'
      ? 'Raijin entrando em manutenção — novas operações bloqueadas; aguardando checkpoints.'
      : 'Raijin em manutenção — processamento suspenso, aguardando liberação manual.';
    const panel=ensurePanel(); if(!panel)return;
    const ageText=snapshot.active&&snapshot.execution?.created_at
      ? `Tempo em manutenção: ${Math.max(0,Math.floor((Date.now()-new Date(snapshot.execution.created_at).getTime())/60000))} min. Os prazos de restore continuam correndo.` : '';
    const age=panel.querySelector('#maintenance-age');if(age)age.textContent=ageText;
    const signature=JSON.stringify([snapshot.active,snapshot.state,snapshot.execution_id,snapshot.blockers,snapshot.previous_policy,snapshot.categories,snapshot.update_result]);
    if(panel.dataset.signature===signature)return;
    panel.dataset.signature=signature;
    const previous=snapshot.previous_policy||{}, execution=snapshot.execution||{};
    panel.innerHTML=`<h2>Manutenção</h2><p>${active?esc(heading):'Nenhuma manutenção ativa. Pausas e drenagens operacionais continuam independentes.'}</p><p class="hint">Estado: ${esc(snapshot.state)}${snapshot.execution_id?` · execução: ${esc(snapshot.execution_id)}`:''}</p>${execution.actor?`<p>Responsável: ${esc(execution.actor)} · ${esc(execution.reason)} · ${esc(new Date(execution.created_at).toLocaleString())}</p>`:''}${active?`<p>A saída removerá somente a trava de manutenção. Não cancelará jobs AWS nem mudará as pausas anteriores.</p><p class="${previous.continuous_transfer_drain_requested?'warning':'hint'}">${previous.continuous_transfer_drain_requested?'A drenagem global já estava ativada e será mantida. Encerrar manutenção NÃO retoma as transferências globais.':'As políticas atuais de projeto, source e wave continuarão sendo respeitadas.'}</p><ul>${(snapshot.blockers||[]).map(reason=>`<li>${esc(reason)}</li>`).join('')}</ul><button type="button" id="maintenance-resume" ${!snapshot.quiescent||snapshot.state==='UPDATING'?'disabled':''}>Encerrar manutenção</button>`:'<button type="button" class="warn" id="maintenance-enter">Entrar em manutenção</button>'}<button type="button" class="secondary" id="maintenance-refresh">Atualizar estado</button><p id="maintenance-action-message" role="status"></p>${snapshot.categories?previewMarkup(snapshot):''}`;
    panel.querySelector('#maintenance-refresh').onclick=()=>void refresh();
    const diagnostic=document.createElement('a');diagnostic.href='/diagnostics';
    diagnostic.target='_blank';diagnostic.rel='noopener noreferrer';
    diagnostic.textContent='Diagnóstico / enviar logs pela PAR';
    panel.querySelector('#maintenance-refresh').after(diagnostic);
    const details=document.createElement('p');details.className='hint';
    details.textContent=`Revisão instalada: ${snapshot.installed_revision||'—'} · alvo: ${snapshot.target_revision||'não definido'}. ${snapshot.update_result?`Atualização: ${snapshot.update_result.state} — ${snapshot.update_result.message||''}`:''}`;
    panel.querySelector('h2').after(details);
    const elapsed=document.createElement('p');elapsed.id='maintenance-age';elapsed.className='hint';elapsed.textContent=ageText;details.after(elapsed);
    if(snapshot.workers?.length){
      const health=document.createElement('details');
      const summary=document.createElement('summary');summary.textContent='Reconhecimento dos executores (não substitui os bloqueios de execução)';health.append(summary);
      const list=document.createElement('ul');
      snapshot.workers.forEach(worker=>{
        const item=document.createElement('li');
        item.textContent=`${worker.component}: ${worker.state} · geração ${worker.generation} · protocolo ${worker.protocol} · revisão ${worker.revision} · observado em ${new Date(worker.last_seen_at).toLocaleString()}`;
        list.append(item);
      });health.append(list);panel.append(health);
    }
    panel.querySelector('#maintenance-enter')?.addEventListener('click',async event=>{
      const button=event.currentTarget;
      if(!await window.ask('Bloquear novas operações e aguardar checkpoints seguros? Nenhuma wave será cancelada. A liberação posterior será manual.'))return;
      button.disabled=true;
      await act('/api/admin/maintenance/enter',{reason:'Manutenção solicitada em Configurações'});
    });
    panel.querySelector('#maintenance-resume')?.addEventListener('click',async event=>{
      const button=event.currentTarget,executionId=snapshot.execution_id;
      if(!await window.ask(`Encerrar a manutenção? ${previous.continuous_transfer_drain_requested?'A drenagem global anterior permanecerá ativada.':'As políticas anteriores serão mantidas; trabalho elegível poderá retomar.'} Nenhum novo restore pago será autorizado por esta confirmação.`))return;
      button.disabled=true;
      await act('/api/admin/maintenance/resume',{execution_id:executionId,confirmed:true});
    });
  }
  async function act(path,payload) {
    try {
      await api(path,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(payload)});
      await refresh();
    } catch(error) {
      const panel=document.getElementById('console-maintenance-section');if(panel)panel.dataset.signature='';render();
      const message=document.getElementById('maintenance-action-message');if(message)message.textContent=error.message;
    }
  }
  async function refresh() {
    if(pending||document.hidden||!window.api)return;
    pending=true;
    try {
      snapshot=await api('/api/maintenance');
      // Do not defer the confirmed hold banner behind the optional preview.
      renderBanner();
      const panel=document.getElementById('console-maintenance-section');
      const panelVisible=panel?.closest('#settings-topic-modal-content')&&!document.querySelector('#settings-topic-modal')?.classList.contains('hidden');
      if(window.raijinConsoleRole==='ADMIN'&&(panelVisible||document.querySelector('#view-settings.active'))) {
        const details=await api('/api/admin/maintenance/preview');
        snapshot={...snapshot,...details};
      }
      render();
    } catch(error) {
      // Preserve the last visible hold. A lost connection is not a release.
      if(snapshot?.active)ensureBanner().title=`Não foi possível atualizar a manutenção: ${error.message}`;
    } finally {
      pending=false; clearTimeout(timer);timer=setTimeout(refresh,snapshot?.active?5000:15000);
    }
  }
  window.raijinMaintenance={refresh,previewMarkup};
  document.addEventListener('visibilitychange',()=>{if(!document.hidden)void refresh()});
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
    #console-maintenance-section button {margin:.3rem .5rem .3rem 0}
    @media(max-width:700px) {
      #raijin-maintenance-banner {flex-direction:column;align-items:flex-start;font-size:.8rem}
    }
  `;
  document.head.append(style);
  void refresh();
})();
