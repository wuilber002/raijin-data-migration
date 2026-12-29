(() => {
  const STORAGE_KEY = 'raijin-ui-language';
  const localeFor = value => value === 'en' ? 'en-US' : 'pt-BR';
  const loginPage = location.pathname === '/login';
  const embedded = document.getElementById('login-locales');
  const saved = localStorage.getItem(STORAGE_KEY);
  let language = saved === 'en' || (!saved && loginPage && !/^pt/i.test(navigator.language)) ? 'en' : 'pt';
  const options = {
    lng: localeFor(language), fallbackLng: 'pt-BR',
    // The catalog is regional (en-US/pt-BR).  Do not also request the
    // non-existent parent catalog (en), which adds failed requests during
    // every page initialization.
    load: 'currentOnly',
    backend: {loadPath: '/static/locales/{{lng}}.json'},
    interpolation: {escapeValue: false}, returnNull: false,
    keySeparator: false, nsSeparator: false
  };
  const ready = embedded
    ? window.i18next.init({...options, resources:JSON.parse(embedded.textContent), initAsync:false})
    : window.i18next.use(window.i18nextHttpBackend).init(options);
  window.raijinI18nReady = ready.then(result => { if (language === 'en') applyLanguage(); return result; });
  let translating = false;
  const textSources = new WeakMap();
  const attributeSources = new WeakMap();
  const localizedAttributes = ['placeholder','title','aria-label','aria-description','data-help','data-popup-text',
    'data-tooltip-title','data-tooltip-description','data-cost-help','data-drain-help','alt'];
  const attributeSelector = localizedAttributes.map(name => '[' + name + ']').join(',');
  const migrationHelpScope = '#view-migrations,#source-modal,#wave-configuration-parameters-modal,#wave-report-modal,#project-executive-summary-modal,#discovered-objects-modal,#project-aws-permissions-modal';
  const explicitSources = new WeakSet();
  const pendingElements = new Set();
  let localizationScheduled = false;

  const translate = value => {
    if (!value || !value.trim() || language !== 'en') return value;
    const prefix = value.match(/^\s*/)?.[0] || '';
    const suffix = value.match(/\s*$/)?.[0] || '';
    const core = value.slice(prefix.length, value.length - suffix.length);
    const catalog = window.i18next?.getResourceBundle(localeFor(language), 'translation') || {};
    const translated = Object.hasOwn(catalog, core)
      ? window.i18next.t(core, {defaultValue: core}) : core;
    return `${prefix}${translated}${suffix}`;
  };
  const localizeElement = (element) => {
    if(loginPage&&!element.closest('#raijin-update-session'))return;
    const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT, {
      acceptNode: node => ['SCRIPT', 'STYLE'].includes(node.parentElement?.tagName) ? NodeFilter.FILTER_REJECT : NodeFilter.FILTER_ACCEPT
    });
    const nodes = []; while (walker.nextNode()) nodes.push(walker.currentNode);
    nodes.forEach(node => {
      const previous = textSources.get(node);
      const source = previous?.rendered === node.nodeValue ? previous.source : node.nodeValue;
      const rendered = explicitSources.has(node.parentElement) || node.parentElement?.matches('code[data-i18n-literal]')
        ? source : translate(source);
      textSources.set(node,{source,rendered});
      if (node.nodeValue !== rendered) node.nodeValue = rendered;
    });
    const attributes = [...element.querySelectorAll(attributeSelector)];
    if (element.matches(attributeSelector)) attributes.unshift(element);
    attributes.forEach(node => {
      // Use Raijin's field popup for only these legacy non-button hints.
      // Buttons are handled by the dedicated popup component.
      if (node.getAttribute('title') && node.closest(migrationHelpScope) &&
          !node.closest('button') && !node.matches('option,svg,svg *')) {
        if (!node.matches('[data-help],[data-rich-help],[data-popup-text]')) {
          node.dataset.popupText = node.getAttribute('title');
          if (!node.matches('input,select,textarea,a[href],summary,[tabindex]')) node.tabIndex = 0;
        }
        node.removeAttribute('title');
      }
      localizedAttributes.forEach(attribute => {
        if (!node.hasAttribute(attribute)) return;
        if (!attributeSources.has(node)) attributeSources.set(node, {});
        const sources = attributeSources.get(node);
        const current = node.getAttribute(attribute), previous = sources[attribute];
        const source = previous?.rendered === current ? previous.source : current;
        const rendered = translate(source);
        sources[attribute] = {source,rendered};
        if (current !== rendered) node.setAttribute(attribute, rendered);
      });
    });
  };
  const syncLanguagePicker = () => {
    const trigger = document.querySelector('#language-trigger');
    if (!trigger) return;
    const english = language === 'en';
    trigger.innerHTML = `<span class="country-flag ${english ? 'us' : 'br'}" aria-hidden="true"></span>`;
    trigger.title = english ? 'English (US)' : 'Português (Brasil)';
    trigger.setAttribute('aria-label', english ? 'Interface language: English (US)' : 'Idioma da interface: Português (Brasil)');
    document.querySelectorAll('#language-menu-options [data-language]').forEach(option => option.setAttribute('aria-checked', String(option.dataset.language === language)));
  };
  window.closeRaijinMenus = except => {
    [
      ['#language-menu-options', '#language-trigger'],
      ['#settings-menu-options', '#settings-menu-trigger'],
      ['.console-user-menu-panel', '.console-user-menu-trigger'],
    ].forEach(([menuSelector, triggerSelector]) => {
      const menu = document.querySelector(menuSelector);
      if (!menu || menu === except) return;
      menu.classList.add('hidden');
      document.querySelector(triggerSelector)?.setAttribute('aria-expanded', 'false');
    });
  };
  const applyLanguage = () => {
    translating = true;
    document.documentElement.lang = localeFor(language);
    // Each modal is already a direct child of body. Translating it again via
    // the former second selector multiplied the work during a page refresh.
    document.querySelectorAll('body > :not(script)').forEach(localizeElement);
    syncLanguagePicker();
    translating = false;
  };
  const scheduleLocalization = elements => {
    elements.forEach(element => {
      if (element?.nodeType === Node.ELEMENT_NODE &&
          (language === 'en' || element.closest(migrationHelpScope) || element.querySelector(migrationHelpScope))) {
        pendingElements.add(element);
      }
    });
    if (localizationScheduled || !pendingElements.size) return;
    localizationScheduled = true;
    requestAnimationFrame(() => {
      localizationScheduled = false;
      // Keep a rendering frame available even when a table inserts many rows.
      // Nested entries are covered by their ancestor and never translated twice.
      const pending = [...pendingElements], batch = [];
      for (const element of pending) {
        if (batch.length >= 12) break;
        if (!batch.some(ancestor => ancestor.contains(element))) batch.push(element);
      }
      // Descendants are covered by their selected ancestor in this frame.
      pending.filter(element => batch.some(ancestor => ancestor.contains(element)))
        .forEach(element => pendingElements.delete(element));
      translating = true;
      batch.forEach(localizeElement);
      translating = false;
      if (pendingElements.size) scheduleLocalization([]);
    });
  };
  window.raijinLocale = () => localeFor(language);
  window.raijinExplicitLocale = element => explicitSources.add(element);
  window.t = (key, values) => window.i18next?.t(key, values) || key;
  // Keep the key, not the rendered string, so a visible error can switch languages.
  const authErrors = new Map([
    ['Invalid username or password', 'credentials'],
    ['Authentication temporarily unavailable', 'unavailable'],
    ['Authentication required', 'session'],
    ['MFA challenge is invalid or expired', 'challenge'],
    ['Invalid authentication code', 'code'],
    ['First name and last name are required', 'names'],
    ['Display name contains invalid characters', 'displayName'],
    ['Email address is invalid', 'email'],
    ['Authenticator label contains invalid characters', 'label'],
    ['Authenticator not found', 'notFound'],
    ['Failed to fetch', 'network'],
    ['A maximum of two authenticators is allowed', 'limit'],
    ['Start MFA enrollment before confirming it', 'enrollment'],
    ['Current password is invalid', 'current'],
    ['Password must not be empty or start/end with whitespace', 'whitespace'],
    ['Password is too common; choose a unique passphrase', 'common'],
  ]);
  window.raijinAuthError = (detail, fallback) => {
    const length = /^Password must contain at least (\d+) characters$/.exec(detail);
    const history = /^New password must differ from the current password and the last (\d+) password\(s\)$/.exec(detail);
    if (length || history) return [length ? 'authError.length' : 'authError.history', {amount:(length || history)[1]}];
    const key = authErrors.get(detail) || fallback;
    return key ? ['authError.' + key] : null;
  };
  window.uiText = text => language === 'en' ? translate(text) : text;
  const applySelection = async value => {
    language = value === 'en' ? 'en' : 'pt';
    localStorage.setItem(STORAGE_KEY, language);
    await window.raijinI18nReady;
    await window.i18next.changeLanguage(localeFor(language));
    applyLanguage();
    document.querySelector('#language-menu-options')?.classList.add('hidden');
    document.querySelector('#language-trigger')?.setAttribute('aria-expanded', 'false');
    document.dispatchEvent(new CustomEvent('raijin:language-changed'));
  };
  window.raijinLanguageReady = window.raijinI18nReady;
  window.setLanguage = value => (window.raijinLanguageReady = applySelection(value));
  window.toggleLanguageMenu = event => { event?.stopPropagation(); const menu = document.querySelector('#language-menu-options'), trigger = document.querySelector('#language-trigger'); if (!menu || !trigger) return; const open = menu.classList.contains('hidden'); if (open) window.closeRaijinMenus(menu); menu.classList.toggle('hidden', !open); trigger.setAttribute('aria-expanded', String(open)); };
  window.addEventListener('DOMContentLoaded', () => {
    applyLanguage();
    document.addEventListener('click', event => { if (!event.target.closest('.language-menu')) { document.querySelector('#language-menu-options')?.classList.add('hidden'); document.querySelector('#language-trigger')?.setAttribute('aria-expanded', 'false'); } });
    new MutationObserver(records => { if (!translating) {
      const roots = [];
      records.forEach(record => record.addedNodes.forEach(node => {
        if (node.nodeType === Node.ELEMENT_NODE) roots.push(node);
        if (node.nodeType === Node.TEXT_NODE && node.parentElement) roots.push(node.parentElement);
      }));
      scheduleLocalization(roots);
    }}).observe(document.body, {childList: true, subtree: true});
  });
})();
