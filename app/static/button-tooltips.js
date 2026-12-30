/* One tooltip contract for button actions, including legacy dynamic buttons.
 * New callers: RaijinButtonTooltips.set(button, {title, description, tone}).
 * Text is always plain text, never executable markup. */
(() => {
  'use strict';
  if (window.RaijinButtonTooltips) return;
  const hint = new WeakMap();
  const tooltip = document.createElement('div');
  tooltip.id = 'raijin-button-tooltip';
  tooltip.className = 'raijin-button-tooltip';
  tooltip.setAttribute('role', 'tooltip');
  tooltip.hidden = true;
  document.body.append(tooltip);
  let owner = null, hovered = null, focused = null, dismissed = null, waitForPointer = false;
  const fieldHelpVisible = () => {
    const field = document.querySelector('#raijin-context-tooltip');
    return field && !field.classList.contains('hidden');
  };
  const tr = (pt,en) => window.raijinLocale?.() === 'en-US' ? en : pt;
  const clean = value => String(value || '').replace(/\s+/g,' ').trim().replace(/^[^\p{L}\p{N}]+/u,'');
  const label = button => {
    const copy = button.cloneNode(true);
    copy.querySelectorAll('.help,svg,[aria-hidden="true"]').forEach(node => node.remove());
    return clean(copy.textContent);
  };
  function defaults(button) {
    if (button.matches('.source-objects-action')) return [tr('Objetos','Objects'),tr('Consultar os objetos encontrados no inventário desta source.','Inspect the objects discovered in this source inventory.')];
    if (button.matches('.cost-action')) return [tr('Custo','Cost'),''];
    if (button.matches('.source-deep-audit-action')) return [tr('Deep Audit','Deep Audit'),tr('Enfileira auditoria profunda das waves concluídas. Relê dados no OCI e pode gerar custo.','Queues a deep audit of completed waves. Rereads OCI data and may incur charges.')];
    if (button.id === 'source-completion-action') return [tr('Resultado final','Final result'),''];
    if (button.id === 'wave-configure-open') return [tr('Configurar onda','Configure wave'),tr('Consultar configurações e waves geradas, editar pipelines elegíveis ou cadastrar uma nova configuração.','View configurations and generated waves, edit eligible pipelines or add a new configuration.')];
    return ['', ''];
  }
  function content(button) {
    const [name, explanation] = defaults(button);
    const help = button.querySelector('.help[data-help]');
    const native = hint.get(button) || '';
    const title = button.dataset.tooltipTitle || name || clean(button.getAttribute('aria-label')) || label(button) || clean(native);
    let description = button.dataset.tooltipDescription || button.dataset.drainHelp || button.dataset.costHelp || button.dataset.help || help?.dataset.help || explanation || native;
    // Old wave actions embed their label before an em dash in title.
    if (description.startsWith(`${title} — `)) description = description.slice(title.length + 3);
    const danger = button.dataset.tooltipTone === 'danger' || button.matches('.source-transfer-drain-action,.queue-global-transfer-drain,#project-transfer-drain,.danger');
    return {title: window.uiText?.(title) ?? title, description: window.uiText?.(description) ?? description, danger};
  }
  function normalize(button) {
    if (!(button instanceof HTMLButtonElement)) return false;
    // Source selection is a form control, not an action needing a popup.
    // Besides covering the options, shared help suppresses its ::after arrow.
    if (button.matches('.source-select-trigger,.source-select-option')) {
      hint.delete(button);
      button.classList.remove('raijin-button-help');
      for (const node of [button, ...button.querySelectorAll('[title]')]) {
        if (node.getAttribute('title') !== '') node.setAttribute('title', '');
      }
      return false;
    }
    const native = button.getAttribute('title');
    if (native) hint.set(button, native);
    const data = content(button);
    if (!data.title || !data.description) return false;
    button.classList.add('raijin-button-help');
    // Empty title also suppresses a native title inherited from a parent.
    if (button.getAttribute('title') !== '') button.setAttribute('title','');
    for (const child of button.querySelectorAll('[title]')) {
      if (child.getAttribute('title')) child.setAttribute('title','');
    }
    return true;
  }
  function unlink() {
    if (!owner) return;
    const ids = (owner.getAttribute('aria-describedby') || '').split(/\s+/).filter(id => id && id !== tooltip.id);
    if (ids.length) owner.setAttribute('aria-describedby',ids.join(' '));
    else owner.removeAttribute('aria-describedby');
    owner = null;
  }
  let pending=null,timer=null;
  function hide() {
    clearTimeout(timer);timer=null;pending=null;
    unlink();tooltip.hidden=true;
  }
  function place() {
    // A scroll during focus or reflow must not cancel a pending tooltip.
    if (!owner) return;
    if (!owner.isConnected || !owner.getClientRects().length) return hide();
    const rect = owner.getBoundingClientRect(), margin = 12;
    const panel = owner.closest('.raijin-actions-panel')?.getBoundingClientRect();
    tooltip.classList.toggle('for-action-menu', Boolean(panel));
    tooltip.style.maxHeight = '';
    const width = tooltip.offsetWidth, height = tooltip.offsetHeight;
    if (panel) {
      const gap = 8, right = panel.right + gap, left = panel.left - gap - width;
      if (right + width <= innerWidth - margin || left >= margin) {
        tooltip.style.left = (right + width <= innerWidth - margin ? right : left) + 'px';
        tooltip.style.top = Math.max(margin, Math.min(rect.top, innerHeight - margin - height)) + 'px';
        return;
      }
      // On narrow screens prefer the space outside the entire menu.
      const anchor = Math.max(panel.top - margin, innerHeight - margin - panel.bottom) >= height + gap
        ? panel : rect;
      const above = anchor.top - margin - gap, below = innerHeight - margin - anchor.bottom - gap;
      tooltip.style.maxHeight = Math.max(0, above, below) + 'px';
      tooltip.style.left = Math.max(margin, Math.min(rect.left, innerWidth - margin - width)) + 'px';
      tooltip.style.top = (below >= above ? anchor.bottom + gap : anchor.top - gap - tooltip.offsetHeight) + 'px';
      return;
    }
    tooltip.style.left = `${Math.max(margin,Math.min(innerWidth-width-margin,rect.left))}px`;
    const below = rect.bottom + 8;
    tooltip.style.top = `${below+height<=innerHeight-margin ? below : Math.max(margin,rect.top-height-8)}px`;
  }
  function show(button) {
    if (!button?.isConnected || button === dismissed || !normalize(button)) return hide();
    document.dispatchEvent(new Event('raijin:button-tooltip-open'));
    if (owner !== button) { unlink(); owner = button; }
    const data = content(button);
    const title = document.createElement('strong'); title.className = 'raijin-button-tooltip-title'; title.textContent = data.title;
    const body = document.createElement('div'); body.className = 'raijin-button-tooltip-body'; body.textContent = data.description;
    tooltip.replaceChildren(title,body);
    tooltip.classList.toggle('is-danger',data.danger);
    const ids = new Set((button.getAttribute('aria-describedby') || '').split(/\s+/).filter(Boolean));
    ids.add(tooltip.id); button.setAttribute('aria-describedby',[...ids].join(' '));
    tooltip.hidden = false; place();
  }
  const target = node => node?.closest?.('button');
  function select(){
    const button=hovered||focused;
    if(!button||button===dismissed)return hide();
    if(owner===button)return show(button);
    if(pending===button)return;
    hide();
    pending=button;
    timer=setTimeout(()=>{
      pending=null;timer=null;
      if(button===(hovered||focused)&&button.getClientRects().length)show(button);
    },5000);
  }
  function removedOwner(records) {
    return owner && (!owner.isConnected || records.some(record => [...record.removedNodes]
      .some(node => node === owner || node.contains(owner))));
  }
  document.addEventListener('mouseover',event => {
    if (waitForPointer) return;
    const button = target(event.target);
    if (button && !button.contains(event.relatedTarget)) { dismissed = null; hovered = button; select(); }
    else if (!button && fieldHelpVisible()) { hovered = null; hide(); }
  });
  document.addEventListener('pointermove',event => {
    if (!waitForPointer) return;
    waitForPointer = false;
    hovered = target(event.target);
    select();
  });
  document.addEventListener('mouseout',event => {
    const button = target(event.target);
    if (button && !button.contains(event.relatedTarget) && !tooltip.contains(event.relatedTarget)) { hovered = null; dismissed = null; select(); }
  });
  tooltip.addEventListener('mouseleave',event => {
    if (!hovered?.contains(event.relatedTarget)) { hovered = null; select(); }
  });
  document.addEventListener('focusin',event => {
    focused = target(event.target);
    // Keyboard focus on another action takes precedence over a parked pointer.
    if (focused && focused !== hovered) hovered = null;
    dismissed = null;
    select();
  });
  document.addEventListener('focusout',event => { if (target(event.target) === focused) { focused = null; select(); } });
  document.addEventListener('keydown',event => { if (event.key === 'Escape') { dismissed = owner||pending; hide(); } });
  document.addEventListener('click',event=>{
    if(target(event.target)){dismissed=target(event.target);hide();}
  },true);
  window.addEventListener('blur',() => { hovered = focused = null; hide(); });
  document.addEventListener('toggle',event=>{
    if (event.target.matches('details.raijin-actions:not([open])') && event.target.contains(owner||pending)) {
      hovered = focused = null;
      hide();
    }
  },true);
  window.addEventListener('resize',place);
  window.addEventListener('scroll',place,{capture:true,passive:true});
  function scan(root=document) {
    const buttons = new Set(root.querySelectorAll?.('button') || []);
    const button = root.closest?.('button'); if (button) buttons.add(button);
    for (const item of buttons) normalize(item);
    return buttons.size;
  }
  // Only inspect changed subtrees/buttons. Never rescan the whole inventory
  // on each mutation or write unchanged attributes in an observer loop.
  new MutationObserver(records => {
    if (removedOwner(records) || (pending&&!pending.isConnected)) {
      waitForPointer = Boolean(hovered);
      hovered = focused = null;
      hide();
      return;
    }
    let changed = false;
    for (const record of records) {
      if (tooltip.contains(record.target)) continue;
      if (record.type === 'childList') {
        const button = target(record.target); if (button) { normalize(button); changed = true; }
        for (const node of record.addedNodes) if (node.nodeType === 1 && scan(node)) changed = true;
      } else { const button = target(record.target); if (button) { normalize(button); changed = true; } }
    }
    if (owner && !owner.isConnected) { hovered = focused = null; hide(); }
    else if (changed && owner && !tooltip.hidden) show(owner);
  }).observe(document.body,{subtree:true,childList:true,attributes:true,
    attributeFilter:['title','aria-label','data-help','data-cost-help','data-drain-help','data-tooltip-title','data-tooltip-description','data-tooltip-tone']});
  document.addEventListener('raijin:language-changed',() => { scan(); if (owner) show(owner); });
  window.RaijinButtonTooltips = Object.freeze({
    set(button,{title,description,tone='default'}) {
      for (const [key,value] of Object.entries({tooltipTitle:title,tooltipDescription:description,tooltipTone:tone})) {
        if (button.dataset[key] !== String(value || '')) button.dataset[key] = String(value || '');
      }
      if (normalize(button) && button === document.activeElement && button !== dismissed && !waitForPointer &&
          (!hovered || hovered === button) && !fieldHelpVisible()) {
        focused = button;
        select();
      }
    },
    refresh:scan,
    manages:button => normalize(button)
  });
  scan();
})();
