// Shared action disclosure. Keep original controls in their row for delegated
// handlers, permission checks, translated labels and refresh/focus restoration.
(() => {
  'use strict';
  const selector = 'details.raijin-actions[open]';
  function priority(name) {
    const verb = name.trim().toLowerCase().split(/\s+/)[0];
    if (/^(ativar|reativar|adicionar|incluir|habilitar|criar|cadastrar|novo|nova|enable|activate|reactivate|add|create|new)$/.test(verb)) return -1;
    if (/^(excluir|desativar|inativar|desabilitar|apagar|deletar|remover|eliminar|revogar|delete|remove|disable|deactivate|revoke|erase)$/.test(verb)) return 1;
    return 0;
  }
  function place(menu) {
    const anchor = menu.firstElementChild.getBoundingClientRect();
    const panel = menu.lastElementChild;
    const below = innerHeight - anchor.bottom - 14, above = anchor.top - 14;
    panel.style.maxHeight = '';
    const up = panel.offsetHeight > below && above > below;
    panel.style.maxHeight = Math.max(0, up ? above : below) + 'px';
    panel.style.left = Math.max(8, Math.min(anchor.right, innerWidth-8) - panel.offsetWidth) + 'px';
    panel.style.top = (up ? anchor.top - panel.offsetHeight - 6 : anchor.bottom + 6) + 'px';
  }
  function update(menu, items, label = menu.firstElementChild.getAttribute('aria-label') || 'Ações') {
    const trigger = menu.firstElementChild, panel = menu.lastElementChild;
    if (trigger.getAttribute('aria-label') !== label) trigger.setAttribute('aria-label',label);
    if (trigger.dataset.popupText !== label) trigger.dataset.popupText = label;
    if (!trigger.hasAttribute('data-live-popup')) trigger.dataset.livePopup = '';
    if (panel.getAttribute('aria-label') !== label) panel.setAttribute('aria-label',label);
    const ordered = items.map((item,index) => ({
      item, group: priority(item.name),
      order: Number.isFinite(item.position) ? item.position : index+1
    })).sort((a,b) => a.group-b.group || a.order-b.order);
    const controls = ordered.map(({item,group}) => {
      const button = item.control || document.createElement('button');
      if (!item.control) {
        button.type = 'button';
        button.textContent = item.name;
        button.disabled = Boolean(item.disabled);
        button.addEventListener('click',item.action);
      }
      button.classList.toggle('raijin-destructive',group === 1);
      return button;
    });
    for (const child of [...panel.children]) if (!controls.includes(child)) child.remove();
    controls.forEach((button,index) => {
      if (panel.children[index] !== button) panel.insertBefore(button,panel.children[index] || null);
    });
    if (menu.open && menu.isConnected) place(menu);
    return menu;
  }
  function create(items, label = 'Ações') {
    const menu = document.createElement('details');
    menu.className = 'raijin-actions';
    const trigger = document.createElement('summary');
    trigger.setAttribute('aria-label',label);
    trigger.dataset.popupText = label;
    trigger.innerHTML = '<svg viewBox="0 0 24 24" width="20" height="20" fill="currentColor" aria-hidden="true"><circle cx="4" cy="12" r="2.2"/><circle cx="12" cy="12" r="2.2"/><circle cx="20" cy="12" r="2.2"/></svg>';
    const panel = document.createElement('div');
    panel.className = 'raijin-actions-panel';
    panel.setAttribute('role','group');
    panel.setAttribute('aria-label',label);
    menu.append(trigger,panel);
    update(menu,items,label);
    menu.addEventListener('toggle', () => {
      if (!menu.open || !menu.isConnected) return;
      document.querySelectorAll(selector).forEach(other => {if (other !== menu) other.open = false;});
      place(menu);
    });
    panel.addEventListener('click', event => {
      if (event.target.closest('button:not(:disabled)')) menu.open = false;
    }, true);
    menu.addEventListener('keydown', event => {
      if (!['ArrowDown','ArrowUp','Home','End'].includes(event.key)) return;
      event.preventDefault();
      menu.open = true;
      place(menu);
      const buttons = [...panel.querySelectorAll('button:enabled')].filter(b=>b.getClientRects().length);
      const i = buttons.indexOf(document.activeElement);
      const next = event.key === 'Home' ? 0 : event.key === 'End' ? -1 :
        event.key === 'ArrowDown' ? (i+1)%buttons.length : i<=0 ? -1 : i-1;
      buttons.at(next)?.focus();
    });
    return menu;
  }
  document.addEventListener('click', event => {
    document.querySelectorAll(selector).forEach(menu => {if (!menu.contains(event.target)) menu.open = false;});
  }, true);
  document.addEventListener('keydown', event => {
    if (event.key !== 'Escape') return;
    const menu = document.querySelector(selector);
    if (!menu) return;
    event.preventDefault();
    event.stopPropagation();
    menu.open = false;
    menu.firstElementChild.focus({preventScroll:true});
  }, true);
  document.addEventListener('focusin', event => {
    document.querySelectorAll(selector).forEach(menu => {if (!menu.contains(event.target)) menu.open = false;});
  });
  const reposition = () => document.querySelectorAll(selector).forEach(place);
  window.addEventListener('resize', reposition);
  document.addEventListener('scroll', event => {
    if (!event.target.closest?.('.raijin-actions-panel')) reposition();
  }, true);
  window.RaijinActionMenu = Object.freeze({create,update});
})();
