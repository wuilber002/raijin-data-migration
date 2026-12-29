(() => {
  // Controlled Phase 2 rollout probe: this static-only marker validates that
  // a WEB_UI_ONLY revision replaces only the web/API container.
  document.documentElement.dataset.raijinWebRolloutProbe = "phase2-web-1";
  const escapeHtml = value => String(value ?? "").replace(/[&<>"']/g, char => ({"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#39;"}[char]));
  const apiCall = (...args) => window.api ? window.api(...args) : Promise.reject(new Error("Console API is not ready"));
  const uiText = (value, options) => window.t ? window.t(value, options) : value;
  const localTime = value => value ? new Date(value).toLocaleString(window.raijinLocale?.() || "pt-BR") : "—";
  const accountErrors = new Map([
    ["Username must be a supported lowercase username or email address", "account.invalidUser"],
    ["Username already exists", "account.duplicate"],
    ["Console user not found", "account.missing"],
    ["Console session not found", "account.sessionMissing"],
    ["First and last name are required", "authError.names"],
    ["First and last name must be provided together", "authError.names"],
    ["An administrator cannot disable their current account", "Você não pode desativar sua própria conta."],
    ["An administrator cannot delete their own account", "Você não pode excluir sua própria conta."],
    ["An administrator cannot revoke their current session", "Você não pode revogar a sessão atual."],
    ["The internal administrator account cannot be deleted", "A conta administrativa interna não pode ser excluída."],
    ["At least one enabled administrator must remain", "account.lastAdmin"],
    ["Use a new enrollment from your profile to change your own MFA", "account.ownMfa"],
  ]);
  const accountError = error => window.raijinAuthError?.(error.message)
    || [accountErrors.get(error.message) || "account.failed"];
  const roleLabel = role => ["ADMIN","OPERATOR","VIEWER"].includes(role)
    ? uiText("account." + role.toLowerCase()) : role;
  const localizeRole = select => {
    for (const option of select.options) {
      const code = option.value;
      option.value = code;
      option.textContent = roleLabel(code);
    }
  };
  const roleRank = {VIEWER: 1, OPERATOR: 2, ADMIN: 3};
  // The migration screen builds several controls after the page is loaded
  // (waves, projects and source actions).  The API remains the authority,
  // but a VIEWER must not be invited to issue a request that is guaranteed to
  // be denied.  Keep the read-only buttons (reports, manifests, timelines)
  // available and identify only commands that can change operational state.
  const migrationMutationIds = new Set([
    "source-discovery-action", "source-validate-destination", "source-edit-action",
    "source-lifecycle-action", "create-source-action", "source-submit",
    "wave-create-submit", "waves-queue-all", "migration-project-create", "migration-project-rename",
    "migration-project-archive", "migration-project-closure", "project-closure-issue",
  ]);
  const migrationMutationHandlers = /(?:openDiscoveryModal|startEditSource|removeOrDeactivateSource|openNewSourceModal|submitSelectedWaveMethod|queue(?:All)?PlannedWave|waveAction|verifyWave|deleteWave|start(?:Source)?DeepAudit|toggleDeepAuditQueue|reprocessModifiedDiscoveryObjects|openMigrationProjectCreateModal|openProjectClosureModal)/;
  const markMigrationMutationControls = root => {
    root?.querySelectorAll?.("button, input[type=submit]").forEach(control => {
      const handler = control.getAttribute("onclick") || "";
      if (migrationMutationIds.has(control.id) || migrationMutationHandlers.test(handler)) {
        control.dataset.requiredRole = "OPERATOR";
      }
    });
  };
  const applyAuthTranslations = root => {
    root.querySelectorAll?.("[data-console-i18n]").forEach(node => { node.textContent = uiText(node.dataset.consoleI18n); });
    root.querySelectorAll?.("[data-console-i18n-aria-label]").forEach(node => { node.setAttribute("aria-label", uiText(node.dataset.consoleI18nAriaLabel)); });
    root.querySelectorAll?.("[data-console-i18n-title]").forEach(node => { node.title = uiText(node.dataset.consoleI18nTitle); });
    root.querySelectorAll?.("[data-console-i18n-placeholder]").forEach(node => { node.placeholder = uiText(node.dataset.consoleI18nPlaceholder); });
  };
  const applyRoleControls = role => {
    const currentRank = roleRank[role] || 0;
    document.querySelectorAll("[data-required-role]").forEach(control => {
      const permitted = currentRank >= (roleRank[control.dataset.requiredRole] || Infinity);
      if (control.dataset.hideWhenDenied !== undefined) {
        control.classList.toggle("hidden", !permitted);
        return;
      }
      // Authorization may restrict a command, never clear a business-rule
      // lock (missing CSV/consent, in-flight save, inactive source, etc.).
      // This runs again on every migration DOM refresh.
      if ("disabled" in control && !permitted) control.disabled = true;
      control.setAttribute("aria-disabled", String(!permitted || Boolean(control.disabled)));
    });
  };
  const applyNavigationRoleVisibility = () => {
    ["dashboard", "migrations"].forEach(view => {
      const control = document.querySelector(`[data-view="${view}"]`);
      if (!control) return;
      control.dataset.requiredRole = "OPERATOR";
      control.dataset.hideWhenDenied = "";
    });
  };
  const installAdminSecurityAlerts = () => {
    const baseRenderTopAlerts = window.renderTopAlerts;
    if (typeof baseRenderTopAlerts !== "function") return;
    let securityAlerts = [];
    let securityNotice = null, lastSecurityReceived = null;
    let operationalAlerts = [];
    window.renderTopAlerts = alerts => {
      operationalAlerts = Array.isArray(alerts) ? alerts : [];
      const translated = securityAlerts.map(([key,tone,format]) => [key,tone,format()]);
      if (securityNotice) translated.push(securityNotice());
      baseRenderTopAlerts([...operationalAlerts, ...translated]);
    };
    const message = (data, key) => {
      const number = n => n.toLocaleString(window.raijinLocale?.() || 'pt-BR');
      const minutes = number(Math.max(1, Math.round(Number(data.window_seconds || 0) / 60)));
      if (key === "bootstrap") return uiText("O bootstrap da autenticação administrativa requer intervenção no host.");
      if (key === "lockout") return uiText("{{count}} origem(ns) está(ão) temporariamente bloqueada(s) por tentativas de login.", {count:number(data.active_lockouts)});
      if (key === "login") return uiText("{{count}} tentativa(s) de login negada(s) nos últimos {{minutes}} minutos.", {count:number(data.failed_logins), minutes});
      return uiText("{{count}} tentativa(s) de acesso à console negada(s) nos últimos {{minutes}} minutos.", {count:number(data.authorization_denied), minutes});
    };
    let securityRead = null;
    const refreshSecurityAlerts = () => {
      if (securityRead) return securityRead;
      const controller = new AbortController();
      const pendingNotice = message => {
        securityNotice = () => {
          const last = lastSecurityReceived ? " " + uiText("Última resposta recebida em {{time}}.", {time:localTime(lastSecurityReceived)}) : "";
          return ["auth-summary-pending", "warning", uiText(message) + last];
        };
        window.renderTopAlerts(operationalAlerts);
      };
      const timers = [window.setTimeout(() => pendingNotice("A atualização dos alertas de segurança está demorando mais que o habitual."), 120000),
        window.setTimeout(() => pendingNotice("A atualização dos alertas de segurança continua pendente."), 300000)];
      securityRead = (async () => {
      try {
        const data = await window.RaijinPanelReads.fetchLong("/api/admin/auth-security-summary", {
          signal: controller.signal, priority: 2, managedRead: true,
          visible: () => document.visibilityState !== "hidden",
        });
        // An incomplete response must not silently clear existing security alerts.
        const counts = ["active_lockouts", "failed_logins", "authorization_denied"];
        if (!data || typeof data.bootstrap_required !== "boolean" ||
            !counts.every(key => Number.isSafeInteger(data[key]) && data[key] >= 0) ||
            !Number.isSafeInteger(data.window_seconds) || data.window_seconds < 1 ||
            !Number.isSafeInteger(data.denied_alert_threshold) || data.denied_alert_threshold < 1) {
          throw new Error("Incomplete security summary");
        }
        const alerts = [];
        if (data.bootstrap_required) alerts.push(["auth-bootstrap", "bad", () => message(data, "bootstrap")]);
        if (data.active_lockouts) alerts.push(["auth-lockout", "bad", () => message(data, "lockout")]);
        if (data.failed_logins >= 5) alerts.push(["auth-login-failures", "warning", () => message(data, "login")]);
        if (Number(data.authorization_denied || 0) >= Number(data.denied_alert_threshold || 5)) {
          alerts.push(["auth-authorization-denied", "warning", () => message(data, "denied")]);
        }
        securityAlerts = alerts;
        lastSecurityReceived = new Date(); securityNotice = null;
        window.renderTopAlerts(operationalAlerts);
      } catch (_) {
        securityNotice = () => ["auth-summary-unavailable", "warning", lastSecurityReceived
          ? uiText("Alertas de segurança indisponíveis; última resposta recebida em {{time}} pode estar desatualizada.", {time:localTime(lastSecurityReceived)})
          : uiText("Alertas de segurança indisponíveis; nenhuma resposta foi recebida nesta sessão.")];
        window.renderTopAlerts(operationalAlerts);
      }
      })().finally(() => { timers.forEach(timer => window.clearTimeout(timer)); securityRead = null; });
      return securityRead;
    };
    refreshSecurityAlerts();
    setInterval(() => { if (document.visibilityState !== "hidden") refreshSecurityAlerts(); }, 60_000);
    document.addEventListener("raijin:language-changed", () => window.renderTopAlerts(operationalAlerts));
  };
  const sessionError = (node,button,error) => {
    if (!node.contains(button)) return;
    button.disabled = false;
    node.querySelector('[data-session-error]')?.remove();
    const note = document.createElement('p');
    note.className = 'error';
    note.setAttribute('role','alert');
    const args = accountError(error);
    note.dataset.sessionError = JSON.stringify(args);
    note.textContent = uiText(...args);
    node.prepend(note);
  };
  const localizeSessionControls = node => {
    applyAuthTranslations(node);
    node.querySelectorAll('[data-session-error]').forEach(note => {
      note.textContent = uiText(...JSON.parse(note.dataset.sessionError));
    });
    node.querySelectorAll('[data-session-name]').forEach(name => window.raijinExplicitLocale?.(name));
    node.querySelectorAll('[data-session-time]').forEach(cell => {
      cell.textContent = localTime(cell.dataset.sessionTime);
    });
    node.querySelectorAll('[data-session-role]').forEach(cell => {
      cell.textContent = roleLabel(cell.dataset.sessionRole);
    });
    node.querySelectorAll('[data-session-restriction]').forEach(button => {
      const description = uiText(button.dataset.sessionRestriction);
      button.setAttribute('aria-label', button.textContent + ': ' + description);
      window.RaijinButtonTooltips?.set(button, {title:button.textContent,description,tone:'danger'});
    });
  };
  const sessionDate = value => `<td data-session-time="${escapeHtml(value)}"></td>`;
  const sessionHeading = key => `<th data-console-i18n="${key}"></th>`;
  const restrictedSessionAction = (label,reason) =>
    `<button type="button" class="danger" disabled data-console-i18n="${label}" data-session-restriction="${reason}"></button>`;
  const installAdminActiveSessionSummary = () => {
    let sessions = [], sessionTotal = null, cursor = '', previous = [], publication = null;
    const modal = document.createElement("section");
    modal.id = "console-active-sessions-modal";
    modal.className = "modal hidden";
    modal.setAttribute("role", "dialog");
    modal.setAttribute("aria-modal", "true");
    modal.setAttribute("aria-labelledby", "console-active-sessions-title");
    modal.innerHTML = `
      <div class="modal-panel console-profile-panel console-active-sessions-panel">
        <div class="modal-header"><h2 id="console-active-sessions-title" data-console-i18n="Sessões autenticadas"></h2><button type="button" class="secondary" data-close-active-sessions data-console-i18n="Fechar"></button></div>
        <p class="hint" data-console-i18n="Somente administradores podem visualizar ou revogar sessões autenticadas ativas."></p>
        <div class="modal-actions"><button type="button" class="secondary" data-session-first data-console-i18n="Primeira página"></button><button type="button" class="secondary" data-session-refresh data-console-i18n="Atualizar lista"></button></div>
        <div id="console-active-sessions-content" class="report-content"></div>
      </div>`;
    document.body.append(modal);
    applyAuthTranslations(modal);
    const content = modal.querySelector("#console-active-sessions-content");
    const close = () => {
      sessionReader.reset(); cursor = ''; previous = [];
      if (window.closeModal) window.closeModal("#console-active-sessions-modal");
      else modal.classList.add("hidden");
    };
    modal.querySelector("[data-close-active-sessions]").addEventListener("click", close);
    const renderModal = () => {
      if(sessionTotal===null){
        content.innerHTML='<span data-console-i18n="Preparando informações…"></span>';
        applyAuthTranslations(content);
        return;
      }
      const headings = ["Usuário","Papel","Última atividade","Expira em","Ação"].map(sessionHeading).join("");
      content.innerHTML = sessions.length ? `<table><thead><tr>${headings}</tr></thead><tbody>${sessions.map(item => {
        const revoke = item.is_current
          ? restrictedSessionAction("Revogar","Você não pode revogar a sessão atual.")
          : `<button type="button" class="danger" data-revoke-active-session="${Number(item.id)}" data-console-i18n="Revogar"></button>`;
        const disable = item.is_current_user
          ? restrictedSessionAction("Desativar","Você não pode desativar sua própria conta.")
          : `<button type="button" class="danger" data-session-row="${Number(item.id)}" data-disable-active-user="${Number(item.user_id)}" data-disable-active-username="${escapeHtml(item.username)}" data-console-i18n="Desativar"></button>`;
        return `<tr><td><span data-session-name>${escapeHtml(item.username)}</span>${item.is_current?' <small>(<span data-console-i18n="sessão atual"></span>)</small>':""}</td><td data-session-role="${escapeHtml(item.role)}"></td>${sessionDate(item.last_seen_at)}${sessionDate(item.expires_at)}<td><div class="console-active-session-actions">${revoke}${disable}</div></td></tr>`;
      }).join("")}</tbody></table>` : '<p class="hint" data-console-i18n="Nenhuma sessão autenticada ativa."></p>';
      const note=document.createElement('p');note.className='hint';note.setAttribute('role','status');
      if(publication?.availability==='STALE') note.dataset.consoleI18n='Dados consolidados antigos; aguardando atualização.';
      content.append(note);
      const pagination=document.createElement('nav');pagination.className='console-session-pagination';
      pagination.dataset.consoleI18nAriaLabel='Paginação de sessões ativas';
      const back=document.createElement('button');back.type='button';back.className='secondary';back.textContent='‹';back.disabled=!previous.length;
      back.onclick=()=>{cursor=previous.pop()||'';sessionReader.reset();void refreshActiveSessions()};
      const position=document.createElement('span');position.textContent=` ${previous.length+1} `;
      const next=document.createElement('button');next.type='button';next.className='secondary';next.textContent='›';next.disabled=!nextSessionCursor;
      next.onclick=()=>{previous.push(cursor);cursor=nextSessionCursor;sessionReader.reset();void refreshActiveSessions()};
      back.dataset.consoleI18nAriaLabel='Página anterior';
      next.dataset.consoleI18nAriaLabel='Próxima página';
      pagination.append(back,position,next);content.append(pagination);
      localizeSessionControls(content);
      content.querySelectorAll("[data-revoke-active-session]").forEach(button => button.addEventListener("click", async () => {
        button.disabled = true;
        try {
          await apiCall(`/api/admin/sessions/${button.dataset.revokeActiveSession}/revoke`, {method:"POST"});
          sessionReader.reset();await refreshActiveSessions();
        } catch (error) { sessionError(content,button,error); }
      }));
      content.querySelectorAll("[data-disable-active-user]").forEach(button => button.addEventListener("click", async () => {
        const username = button.dataset.disableActiveUsername;
        if (!window.confirm(uiText("Desativar este usuário encerrará todas as suas sessões. Continuar?", {username}))) return;
        button.disabled = true;
        try {
          await apiCall(`/api/admin/users/${button.dataset.disableActiveUser}`, {method:"PATCH", headers:{"content-type":"application/json"}, body:JSON.stringify({enabled:false})});
          sessionReader.reset();await refreshActiveSessions();
        } catch (error) { sessionError(content,button,error); }
      }));
    };
    const decorateHealthCard = () => {
      const card = document.querySelector('#health [data-status-metric="consoles"]');
      const detail = card?.querySelector(".platform-health-secondary");
      if (!detail) return;
      const label = uiText("{{count}} sessão(ões) autenticada(s)", {count:sessionTotal?.toLocaleString(window.raijinLocale?.() || 'pt-BR') ?? '—'});
      detail.replaceChildren(document.createTextNode(`${label} · `));
      const link = document.createElement("button");
      link.type = "button";
      link.className = "console-active-sessions-link";
      link.textContent = uiText("Gerenciar");
      link.addEventListener("click", async () => {
        sessionReader.reset();cursor='';previous=[];
        if (window.openModal) window.openModal("#console-active-sessions-modal");
        else modal.classList.remove("hidden");
        await refreshActiveSessions();
      });
      detail.append(link);
      window.RaijinButtonTooltips?.set(link, {title:link.textContent,
        description:uiText("Sessões autenticadas são visíveis somente para administradores. A contagem de heartbeat da console continua anônima.")});
    };
    let nextSessionCursor=null;
    const sessionReader=window.RaijinPanelReads.create({
      path:()=>{const params=new URLSearchParams({limit:'20'});if(cursor)params.set('after',cursor);return '/api/admin/active-sessions?'+params},
      target:'#console-active-sessions-content',contextKey:()=>JSON.stringify([cursor]),
      errorMessage:error=>uiText(error.message),
      asyncPreparation:true,managedRead:true,priority:2,
      prepare:data=>{
        if(!data||!Array.isArray(data.items)||data.items.length>20||!Number.isSafeInteger(data.total)||data.total<0
          ||data.has_more&&!data.next_cursor)throw Error('Resposta de sessões incompatível.');
        return data;
      },
      fingerprint:data=>[data.items,data.total,data.next_cursor,data.read_model?.availability,data.read_model?.generation],
      render:data=>{sessions=data.items;sessionTotal=data.total;nextSessionCursor=data.next_cursor;
        publication=data.read_model;decorateHealthCard();renderModal()},
    });
    const refreshActiveSessions = (options) => sessionReader.load(options);
    modal.querySelector('[data-session-first]').onclick=()=>{sessionReader.reset();cursor='';previous=[];void refreshActiveSessions()};
    modal.querySelector('[data-session-refresh]').onclick=()=>void refreshActiveSessions();
    new MutationObserver(()=>{if(modal.classList.contains('hidden')){sessionReader.reset();cursor='';previous=[]}})
      .observe(modal,{attributes:true,attributeFilter:['class']});
    const health = document.getElementById("health");
    // loadHealth replaces direct health cards in one operation. Observing the
    // entire subtree would also observe detail.textContent above and recurse
    // synchronously on our own decoration, freezing the browser.
    if (health) new MutationObserver(decorateHealthCard).observe(health, {childList:true});
    decorateHealthCard();renderModal();refreshActiveSessions();
    setInterval(() => { if (document.visibilityState !== "hidden") refreshActiveSessions({background:true}); }, 60_000);
    document.addEventListener('raijin:update-lock',()=>sessionReader.reset());
    document.addEventListener("raijin:language-changed", () => {
      localizeSessionControls(modal);
      decorateHealthCard();
    });
  };

  async function install() {
    // Authentication controls are injected after the application shell. Wait
    // for its catalog so their first rendering already uses the selected
    // locale instead of depending on mutation-observer timing.
    try { await window.raijinI18nReady; } catch (_) { /* fallback to Portuguese source strings */ }
    let identity;
    try { identity = await apiCall("/api/auth/me"); } catch (_) { return; }
    // With web authentication disabled, the console is intentionally limited
    // to the host's loopback interface. Its administrative APIs remain
    // available for first-time configuration, so mount the administrative
    // settings panels without creating a fictitious user session/profile.
    const webAuthenticationEnabled = Boolean(identity.enabled);
    const consoleRole = webAuthenticationEnabled ? identity.user.role : "ADMIN";
    window.raijinConsoleRole = consoleRole;
    window.raijinUpdateDiagnostic = updateDiagnostic;
    document.dispatchEvent(new CustomEvent('raijin:auth-ready'));
    applyNavigationRoleVisibility();
    markMigrationMutationControls(document);
    applyRoleControls(consoleRole);
    const activeNavigation = document.querySelector(".nav [data-view].active");
    if (activeNavigation?.classList.contains("hidden")) {
      window.showView?.("queue", {scroll:false});
    }
    const migrations = document.getElementById("view-migrations");
    if (migrations) {
      // Wave/project refreshes replace their rows in a single DOM update.
      // Reapply the client-side affordance only to newly inserted controls;
      // no network call or layout-wide polling is involved.
      new MutationObserver(records => {
        for (const record of records) {
          for (const node of record.addedNodes) {
            if (node.nodeType !== Node.ELEMENT_NODE) continue;
            markMigrationMutationControls(node);
            if (node.matches?.("button, input[type=submit]")) markMigrationMutationControls(node.parentElement);
          }
        }
        applyRoleControls(consoleRole);
      }).observe(migrations, {childList:true, subtree:true});
    }
    if (webAuthenticationEnabled) {
    const actions = document.querySelector(".banner-actions");
    const userMenu = document.createElement("div");
    userMenu.className = "console-user-menu";
    const userMenuTrigger = document.createElement("button");
    userMenuTrigger.type = "button";
    userMenuTrigger.className = "secondary console-user-menu-trigger";
    userMenuTrigger.dataset.consoleI18nAriaLabel = "Menu do usuário";
    userMenuTrigger.setAttribute("aria-haspopup", "menu");
    userMenuTrigger.setAttribute("aria-expanded", "false");
    userMenuTrigger.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 12a4.25 4.25 0 1 0 0-8.5 4.25 4.25 0 0 0 0 8.5Zm0 2.1c-4.48 0-8.1 2.18-8.1 4.87V21h16.2v-2.03c0-2.69-3.62-4.87-8.1-4.87Z"/></svg>';
    const userMenuPanel = document.createElement("div");
    userMenuPanel.className = "console-user-menu-panel hidden";
    userMenuPanel.setAttribute("role", "menu");
    userMenuPanel.setAttribute("aria-label", uiText("Ações do usuário"));
    const userIdentity = document.createElement("div");
    userIdentity.className = "console-user-menu-identity";
    userIdentity.textContent = identity.user.username;
    window.raijinExplicitLocale?.(userIdentity);
    userIdentity.setAttribute("role", "presentation");
    const profile = document.createElement("button");
    profile.type = "button"; profile.className = "console-user-menu-action";
    profile.dataset.consoleI18n = "Meu perfil";
    profile.setAttribute("role", "menuitem");
    const logout = document.createElement("button");
    logout.type = "button"; logout.className = "console-user-menu-action";
    logout.dataset.consoleI18n = "Sair";
    logout.setAttribute("role", "menuitem");
    userMenuPanel.append(userIdentity, profile, logout);
    userMenu.append(userMenuTrigger, userMenuPanel);
    applyAuthTranslations(userMenu);
    actions?.append(userMenu);
    const closeUserMenu = () => {
      userMenuPanel.classList.add("hidden");
      userMenuTrigger.setAttribute("aria-expanded", "false");
    };
    userMenuTrigger.addEventListener("click", event => {
      event.stopPropagation();
      const willOpen = userMenuPanel.classList.contains("hidden");
      if (willOpen) window.closeRaijinMenus?.(userMenuPanel);
      userMenuPanel.classList.toggle("hidden", !willOpen);
      userMenuTrigger.setAttribute("aria-expanded", String(willOpen));
    });
    document.addEventListener("click", event => { if (!userMenu.contains(event.target)) closeUserMenu(); });
    document.addEventListener("keydown", event => { if (event.key === "Escape") closeUserMenu(); });
    logout.addEventListener("click", async () => {
      closeUserMenu();
      try { await apiCall("/api/auth/logout", {method:"POST"}); }
      finally { location.assign("/login"); }
    });
    const profileModal = document.createElement("section");
    profileModal.id = "console-profile-modal";
    profileModal.className = "modal hidden";
    profileModal.setAttribute("role", "dialog");
    profileModal.setAttribute("aria-modal", "true");
    profileModal.setAttribute("aria-labelledby", "console-profile-title");
    profileModal.innerHTML = `
      <div class="modal-panel console-profile-panel">
        <div class="modal-header"><h2 id="console-profile-title" data-console-i18n="Meu perfil"></h2><button type="button" class="secondary" data-close-profile data-console-i18n="Fechar"></button></div>
        <p class="hint" data-console-i18n="Atualize somente seus próprios dados. O usuário é gerenciado pelo administrador."></p>
        <form id="console-profile-form" class="grid">
          <label class="field"><span data-console-i18n="Nome"></span><input name="first_name" maxlength="64" autocomplete="given-name" required></label>
          <label class="field"><span data-console-i18n="Sobrenome"></span><input name="last_name" maxlength="64" autocomplete="family-name" required></label>
          <label class="field console-profile-login"><span data-console-i18n="E-mail ou usuário"></span><input name="username" disabled aria-disabled="true"></label>
          <div class="field action"><span class="field-label" data-console-i18n="Dados pessoais"></span><button data-console-i18n="Salvar perfil"></button></div>
        </form>
        <hr>
        <h3 data-console-i18n="Trocar senha"></h3>
        <form id="console-password-form" class="grid">
          <label class="field"><span data-console-i18n="Senha atual"></span><input name="current_password" type="password" autocomplete="current-password" required></label>
          <label class="field"><span data-console-i18n="Nova senha"></span><input name="new_password" type="password" minlength="14" autocomplete="new-password" required></label>
          <label class="field"><span data-console-i18n="Confirmar nova senha"></span><input name="confirmation" type="password" minlength="14" autocomplete="new-password" required></label>
          <div class="field action"><span class="field-label" data-console-i18n="Segurança"></span><button data-console-i18n="Trocar senha"></button></div>
        </form>
        <hr>
        <h3 data-console-i18n="Autenticação em duas etapas"></h3>
        <p class="hint" id="console-mfa-state"></p>
        <div id="console-mfa-authenticators" class="report-content"></div>
        <button type="button" id="console-mfa-start" data-console-i18n="Configurar autenticador"></button>
        <p id="console-profile-message" class="hint" role="status"></p>
      </div>`;
    document.body.append(profileModal);
    applyAuthTranslations(profileModal);
    const mfaModal = document.createElement("section");
    mfaModal.id = "console-mfa-enrollment-modal";
    mfaModal.className = "modal hidden";
    mfaModal.setAttribute("role", "dialog"); mfaModal.setAttribute("aria-modal", "true");
    mfaModal.innerHTML = `<div class="modal-panel console-mfa-enrollment-panel"><h2>RAIJIN</h2><div id="console-mfa-enrollment-body"><p class="hint" data-console-i18n="Escaneie o QR Code e confirme o código de seis dígitos do autenticador."></p><div class="console-mfa-fields"><label class="field"><span data-console-i18n="Chave de configuração"></span><input id="console-mfa-secret" readonly></label><figure class="console-mfa-qr"><img id="console-mfa-qr" alt="" width="224" height="224"></figure><label class="field"><span data-console-i18n="Código de autenticação"></span><input id="console-mfa-code" inputmode="numeric" autocomplete="one-time-code" maxlength="6"></label></div><p id="console-mfa-message" class="hint" role="status"></p></div><div id="console-mfa-complete" class="console-mfa-complete hidden" role="status"><h3 data-console-i18n="Autenticação em duas etapas ativada."></h3><p data-console-i18n="O autenticador foi configurado com sucesso para esta conta."></p><p class="warning" data-console-i18n="Guarde estes códigos de recuperação em local seguro. Eles não serão exibidos novamente."></p><code id="console-mfa-recovery-codes"></code></div><div class="console-mfa-actions"><button type="button" id="console-mfa-confirm" data-console-i18n="Ativar autenticação em duas etapas"></button><button type="button" class="secondary" data-close-mfa data-console-i18n="Cancelar"></button></div></div>`;
    document.body.append(mfaModal); applyAuthTranslations(mfaModal);
    let profileMessageSource = "", profileMessageParams;
    const profileMessage = (value, params) => {
      profileMessageSource = value || "";
      profileMessageParams = params;
      profileModal.querySelector("#console-profile-message").textContent = authMessage(profileMessageSource, params);
    };
    const authMessage = (value, params) => {
      if (!value) return "";
      const translated = window.raijinAuthError?.(value);
      return translated ? uiText(...translated) : uiText(value, params);
    };
    profileModal.addEventListener("invalid", event => {
      event.preventDefault();
      const field = event.target;
      if (field !== field.form?.querySelector(":invalid")) return;
      field.focus();
      if (field.validity.tooShort) profileMessage("authError.length", {amount:field.minLength});
      else profileMessage("login.required");
    }, true);
    const localizeAuthenticators = () => {
      const list = profileModal.querySelector("#console-mfa-authenticators");
      list.querySelectorAll("[data-last-use]").forEach(cell => { cell.textContent = localTime(cell.dataset.lastUse); });
      const start = profileModal.querySelector("#console-mfa-start");
      window.RaijinButtonTooltips?.set(start, {
        title:uiText("Configurar autenticador"),
        description:start.dataset.limitReached === "true" ? uiText("O limite de dois autenticadores já foi atingido.") : ""
      });
    };
    let profileRead;
    const cancelProfile = () => profileRead?.abort();
    profileModal.addEventListener("raijin:modal-closed", cancelProfile);
    const openProfile = async (refresh = false) => {
      cancelProfile();
      profileRead = new AbortController();
      const {signal} = profileRead;
      if (!refresh) {
        if (window.openModal) window.openModal("#console-profile-modal"); else profileModal.classList.remove("hidden");
      }
      const form = profileModal.querySelector("#console-profile-form");
      if (!refresh) {
        form.reset();
        profileModal.querySelector("#console-password-form").reset();
        const state = profileModal.querySelector("#console-mfa-state");
        delete state.dataset.consoleI18n;
        state.textContent = "";
        profileModal.querySelector("#console-mfa-authenticators").replaceChildren();
      }
      const controls = profileModal.querySelectorAll("input:not([name=username]),button:not([data-close-profile])");
      controls.forEach(control => { control.disabled = true; });
      profileMessage("Preparando informações...");
      const panels = window.RaijinPanelReads;
      const done = panels?.progress?.(form, signal);
      let data;
      try {
        data = panels?.fetchLong
          ? await panels.fetchLong("/api/auth/profile", {signal, priority:2})
          : await apiCall("/api/auth/profile", {signal, readTimeoutMs:0});
        if (!data?.username) throw Error("Resposta de perfil incompatível.");
      } catch (error) {
        if (!signal.aborted) profileMessage(error.message);
        return;
      } finally { done?.(); }
      if (signal.aborted) return;
      profileMessage("");
      controls.forEach(control => { control.disabled = false; });
      ["username", "first_name", "last_name"].forEach(field => { form.elements[field].value = data[field] || ""; });
      form.elements.username.value = data.email || data.username || "";
      const state = profileModal.querySelector("#console-mfa-state");
      state.dataset.consoleI18n = data.mfa_enabled ? "Autenticador configurado." : "Nenhum autenticador configurado.";
      state.textContent = uiText(state.dataset.consoleI18n);
      const authenticators = Array.isArray(data.mfa_authenticators) ? data.mfa_authenticators : [];
      const list = profileModal.querySelector("#console-mfa-authenticators");
      list.innerHTML = authenticators.length ? `<table><thead><tr><th data-console-i18n="Autenticador"></th><th data-console-i18n="Último uso"></th><th data-console-i18n="Ação"></th></tr></thead><tbody>${authenticators.map(item => `<tr><td>${escapeHtml(item.label)}</td><td data-last-use="${escapeHtml(item.last_used_at || "")}"></td><td><button type="button" class="danger" data-remove-mfa="${item.id}" data-console-i18n="Remover"></button></td></tr>`).join("")}</tbody></table>` : "";
      list.querySelectorAll("tbody td:first-child").forEach(cell => window.raijinExplicitLocale?.(cell));
      applyAuthTranslations(list);
      list.querySelectorAll("[data-remove-mfa]").forEach(button => button.addEventListener("click", async () => {
        if (!window.confirm(uiText("Remover este autenticador? As outras sessões serão encerradas."))) return;
        try {
          await apiCall(`/api/auth/mfa/authenticators/${button.dataset.removeMfa}`, {method:"DELETE"});
          renderAdminMfaAlert(false);
          if (!signal.aborted) await openProfile(true);
        } catch (error) { if (!signal.aborted) profileMessage(error.message); }
      }));
      const start = profileModal.querySelector("#console-mfa-start");
      start.disabled = authenticators.length >= 2;
      start.dataset.limitReached = String(start.disabled);
      localizeAuthenticators();
    };
    profile.addEventListener("click", () => {
      closeUserMenu();
      openProfile().catch(error => profileMessage(error.message));
    });
    let adminMfaAlert;
    const renderAdminMfaAlert = enabled => {
      if (!adminMfaAlert) return;
      adminMfaAlert.classList.toggle("hidden", Boolean(enabled));
      adminMfaAlert.querySelector("span").textContent = uiText("Esta conta administrativa precisa ativar a autenticação em duas etapas.");
      adminMfaAlert.querySelector("button").textContent = uiText("Configurar autenticador");
    };
    if (identity.user.role === "ADMIN" && identity.mfa_enrollment_recommended) {
      adminMfaAlert = document.createElement("section");
      adminMfaAlert.className = "alert warning console-admin-mfa-alert";
      adminMfaAlert.setAttribute("role", "alert");
      adminMfaAlert.style.cssText = "position:relative;z-index:1;width:100vw;margin:0 calc(50% - 50vw);padding:.8rem max(1.4rem,calc((100vw - 1440px)/2 + 2rem));border:0;border-bottom:1px solid #f87171;border-radius:0;background:#991b1b;color:#fff;display:flex;align-items:center;justify-content:space-between;gap:.75rem;font-weight:800;";
      adminMfaAlert.innerHTML = `<span></span><button type="button" class="secondary"></button>`;
      adminMfaAlert.querySelector("button").addEventListener("click", () => openProfile().catch(error => profileMessage(error.message)));
      document.querySelector(".topbar")?.after(adminMfaAlert);
      renderAdminMfaAlert(false);
    }
    profileModal.querySelector("[data-close-profile]").addEventListener("click", () => {
      cancelProfile();
      if (window.closeModal) window.closeModal("#console-profile-modal"); else profileModal.classList.add("hidden");
    });
    profileModal.querySelector("#console-profile-form").addEventListener("submit", async event => {
      event.preventDefault(); const form = event.currentTarget;
      try {
        await apiCall("/api/auth/profile", {method:"PATCH", headers:{"content-type":"application/json"}, body:JSON.stringify({first_name:form.first_name.value, last_name:form.last_name.value})});
        profileMessage("Perfil atualizado.");
      } catch (error) { profileMessage(error.message); }
    });
    profileModal.querySelector("#console-password-form").addEventListener("submit", async event => {
      event.preventDefault(); const form = event.currentTarget;
      if (form.new_password.value !== form.confirmation.value) { profileMessage("As novas senhas não coincidem."); return; }
      try {
        const result = await apiCall("/api/auth/password", {method:"POST", headers:{"content-type":"application/json"}, body:JSON.stringify({current_password:form.current_password.value, new_password:form.new_password.value})});
        if (result.csrf_token) sessionStorage.setItem("raijin_csrf", result.csrf_token);
        form.reset(); profileMessage("Senha alterada. As demais sessões foram encerradas.");
      } catch (error) { profileMessage(error.message); }
    });
    let mfaMessageSource = "";
    const mfaMessage = value => {
      mfaMessageSource = value || "";
      mfaModal.querySelector("#console-mfa-message").textContent = authMessage(mfaMessageSource);
    };
    const startMfaEnrollment = async () => {
      try {
        const data = await apiCall("/api/auth/mfa/enrollment", {method:"POST"});
        mfaModal.querySelector("#console-mfa-secret").value = data.secret;
        const qr = mfaModal.querySelector("#console-mfa-qr");
        qr.src = `${data.qr_code_url}?v=${Date.now()}`;
        qr.alt = uiText("QR Code para configurar o autenticador");
        mfaMessage("Informe o código exibido no autenticador para concluir a ativação.");
      } catch (error) { mfaMessage(error.message); }
    };
    profileModal.querySelector("#console-mfa-start").addEventListener("click", () => {
      mfaModal.querySelector("#console-mfa-secret").value = "";
      mfaModal.querySelector("#console-mfa-code").value = ""; mfaModal.querySelector("#console-mfa-qr").removeAttribute("src");
      mfaModal.querySelector("#console-mfa-enrollment-body").classList.remove("hidden");
      mfaModal.querySelector("#console-mfa-complete").classList.add("hidden");
      mfaModal.querySelector("#console-mfa-confirm").classList.remove("hidden");
      const closeMfa = mfaModal.querySelector("[data-close-mfa]");
      closeMfa.dataset.consoleI18n = "Cancelar"; closeMfa.textContent = uiText("Cancelar"); mfaMessage("");
      if (window.openModal) window.openModal("#console-mfa-enrollment-modal"); else mfaModal.classList.remove("hidden");
      startMfaEnrollment();
    });
    mfaModal.querySelector("[data-close-mfa]").addEventListener("click", () => { if (window.closeModal) window.closeModal("#console-mfa-enrollment-modal"); else mfaModal.classList.add("hidden"); openProfile().catch(() => {}); });
    mfaModal.querySelector("#console-mfa-confirm").addEventListener("click", async () => {
      try {
        const code = mfaModal.querySelector("#console-mfa-code").value;
        if (!/^\d{6}$/.test(code)) { mfaMessage("Informe um código de seis dígitos."); return; }
        const data = await apiCall("/api/auth/mfa/enrollment/confirm", {method:"POST", headers:{"content-type":"application/json"}, body:JSON.stringify({code})});
        const recovery = mfaModal.querySelector("#console-mfa-recovery-codes");
        window.raijinExplicitLocale?.(recovery);
        recovery.textContent = data.recovery_codes.join("  ");
        mfaModal.querySelector("#console-mfa-enrollment-body").classList.add("hidden");
        mfaModal.querySelector("#console-mfa-complete").classList.remove("hidden");
        mfaModal.querySelector("#console-mfa-confirm").classList.add("hidden");
        const closeMfa = mfaModal.querySelector("[data-close-mfa]");
        closeMfa.dataset.consoleI18n = "Fechar"; closeMfa.textContent = uiText("Fechar");
        renderAdminMfaAlert(true);
      } catch (error) { mfaMessage(error.message); }
    });
    document.addEventListener("raijin:language-changed", () => {
      applyAuthTranslations(userMenu);
      applyAuthTranslations(profileModal);
      applyAuthTranslations(mfaModal);
      userMenuPanel.setAttribute("aria-label", uiText("Ações do usuário"));
      profileMessage(profileMessageSource, profileMessageParams);
      localizeAuthenticators();
      mfaMessage(mfaMessageSource);
      mfaModal.querySelector("#console-mfa-qr").alt = uiText("QR Code para configurar o autenticador");
      if (adminMfaAlert && !adminMfaAlert.classList.contains("hidden")) renderAdminMfaAlert(false);
    });
    }
    if (!["OPERATOR", "ADMIN"].includes(consoleRole)) {
      document.querySelector('[data-view="settings"]')?.classList.add("hidden");
      if (document.getElementById("view-settings")?.classList.contains("active")) {
        window.showView?.(consoleRole === "VIEWER" ? "queue" : "dashboard");
      }
      // An initial settings route can start its asynchronous loaders before
      // this identity check completes. Later route/language refreshes must
      // not issue those administrative reads at all.
      ["loadOciBuckets", "loadAwsConnections", "loadAwsSecrets"].forEach(name => {
        if (typeof window[name] === "function") window[name] = async () => {};
      });
      return;
    }

    if (consoleRole === "ADMIN") {
      installAdminSecurityAlerts();
      installAdminActiveSessionSummary();
    }

    const settings = document.getElementById("view-settings");
    if (!settings) return;
    const card = document.createElement("section");
    card.className = "console-settings-staging"; card.id = "console-access-management";
    card.innerHTML = `
      <section class="card" id="console-general-section"><h2 data-console-i18n="Acesso ao console"></h2>
      <p class="hint" data-console-i18n="Usuários locais, sessões ativas no navegador e evidências de auditoria de autenticação."></p>
      <form id="console-auth-policy" class="row">
        <label class="field"><span data-console-i18n="Histórico de reutilização de senha"></span><input name="password_history_count" type="number" min="0" max="12" required></label>
        <span class="hint" data-console-i18n="Bloqueia a senha atual e esta quantidade de senhas anteriores (padrão: 3)."></span>
        <button data-console-i18n="Salvar política"></button>
        <span role="status" class="hint"></span>
      </form>
      <hr>
      <h3 data-console-i18n="Inventário de bordo da Queue"></h3>
      <form id="console-queue-timeline" class="row">
        <label class="field"><span data-console-i18n="Limite de waves ativas"></span><input name="queue_timeline_wave_limit" type="number" min="1" max="500" step="1" required></label>
        <button data-console-i18n="Salvar"></button>
        <span role="status" class="hint"></span>
      </form>
      <p class="hint" data-console-i18n="Exibe as waves ativas mais recentes de todas as sources. Padrão: 10. Não altera o histórico de Migrações."></p>
      <hr>
      <h3 data-console-i18n="Endpoint da console"></h3>
      <p class="hint" id="console-web-bind-help" data-console-i18n="HTTPS direto usa certificado autoassinado persistente. HTTP fora do loopback exige os IPs privados /32 dos terminadores TLS."></p>
      <p class="warning" id="console-web-bind-maintenance" data-console-i18n="Alterar o endpoint recria a rede Podman e todos os containers Raijin. A sessão atual será encerrada; workers ficarão temporariamente indisponíveis e retomarão o trabalho persistido após a validação do novo endpoint."></p>
      <form id="console-web-bind" class="row console-endpoint-form">
        <label class="field"><span data-console-i18n="IP de bind"></span><select name="host" required></select></label>
        <label class="field"><span data-console-i18n="Porta"></span><input name="port" type="number" min="1" max="65535" required></label>
        <label class="field"><span data-console-i18n="Transporte"></span><select name="transport"><option value="https">HTTPS</option><option value="http">HTTP</option></select></label>
        <label class="field"><span data-console-i18n="IPs confiáveis do terminador TLS (/32, separados por vírgula)"></span><input name="trusted_upstream_ips"></label>
        <button data-console-i18n="Aplicar endpoint"></button>
      </form>
      <p class="hint" id="console-web-bind-status"></p>
      </section>
      <section class="card" id="console-update-section"><h2 data-console-i18n="Atualizações da plataforma"></h2>
      <p class="hint">Consulta uma revisão aprovada no GitHub. A instalação entra em manutenção, aguarda checkpoints seguros, preserva o backlog e volta aguardando liberação manual.</p>
      <div class="console-update-layout">
        <div class="console-update-summary">
          <div id="console-update-status"></div>
          <div class="row console-update-actions">
            <button type="button" class="secondary console-update-check" id="console-update-check"></button>
            <button type="button" class="hidden" id="console-update-apply" data-console-i18n="Instalar atualização" disabled></button>
          </div>
        </div>
        <div id="console-update-impact-slot"></div>
      </div>
      </section>
      <section class="card" id="console-application-logs-section"><h2 data-console-i18n="Logs da aplicação"></h2><p class="hint" data-console-i18n="Coleta logs da aplicação e dos workers no host para visualização ou download. O conteúdo é limitado a 4 MiB por solicitação."></p><div class="row"><label class="field"><span data-console-i18n="Container"></span><select id="console-log-component"><option value="all" data-console-i18n="Todos os containers"></option><option value="app" data-console-i18n="Aplicação/API"></option><option value="controller" data-console-i18n="Controller"></option><option value="restore" data-console-i18n="Worker de restore"></option><option value="discovery" data-console-i18n="Worker de discovery"></option><option value="audit" data-console-i18n="Worker de auditoria"></option><option value="statistics" data-console-i18n="diagnosticUi.process.statistics"></option><option value="transfer" data-console-i18n="Worker de transferência"></option><option value="runtime" data-console-i18n="Runtime da VM"></option></select></label><label class="field"><span data-console-i18n="Período"></span><select id="console-log-period"><option value="1" data-console-i18n="1 hora"></option><option value="6" data-console-i18n="6 horas"></option><option value="12" data-console-i18n="12 horas"></option><option value="24" data-console-i18n="1 dia"></option><option value="custom" data-console-i18n="Customizado"></option></select></label><label class="field console-log-custom hidden"><span data-console-i18n="Início"></span><input id="console-log-start" type="datetime-local"></label><label class="field console-log-custom hidden"><span data-console-i18n="Fim"></span><input id="console-log-end" type="datetime-local"></label><button type="button" id="console-log-collect" data-console-i18n="Visualizar logs"></button><button type="button" class="secondary" id="console-log-download" disabled data-console-i18n="Download"></button></div><p id="console-log-status" class="hint"></p><pre id="console-log-content" class="console-log-content" data-console-i18n="Selecione um período e visualize os logs."></pre><hr><div class="diagnostic-bundle-footer"><div class="diagnostic-bundle-controls"><h3 data-console-i18n="diagnosticUi.title"></h3><div class="diagnostic-bundle-actions"><label class="field"><span class="sr-only" data-console-i18n="diagnosticUi.period"></span><select id="console-diagnostic-period"><option value="1" data-console-i18n="1 hora"></option><option value="6" data-console-i18n="6 horas"></option><option value="12" data-console-i18n="12 horas"></option><option value="24" data-console-i18n="24 horas"></option><option value="168" data-console-i18n="7 dias"></option></select></label><button type="button" id="console-diagnostic-bundle" data-console-i18n="diagnosticUi.generate"></button><details class="diagnostic-action-menu"><summary aria-label="" data-console-i18n-aria-label="diagnosticUi.actions"><span aria-hidden="true">•••</span></summary><div class="diagnostic-action-options"><button type="button" id="console-diagnostic-par-replace" disabled data-console-i18n="diagnosticUi.configure"></button></div></details></div></div><div id="console-diagnostic-bundle-status" class="hint" role="status" aria-live="polite"></div></div><form id="console-diagnostic-par-form" class="row hidden"><label class="field"><span data-console-i18n="diagnosticUi.parFolder"></span><input id="console-diagnostic-par" type="url" required autocomplete="off" placeholder="https://objectstorage.../p/.../o/"></label><label class="field"><span data-console-i18n="diagnosticUi.parPrefix"></span><input id="console-diagnostic-par-prefix" required autocomplete="off" placeholder="HIAE/raijin-diagnostics/"></label><button type="submit" data-console-i18n="diagnosticUi.savePar"></button></form></section>
      <section class="card" id="console-users-section"><h2 data-console-i18n="Gerenciamento de usuários"></h2>
      <p><button type="button" id="console-open-create-user" data-console-i18n="Adicionar usuário"></button></p>
      <div id="console-users" class="report-content" data-console-i18n="Carregando usuários…"></div>
      <hr class="console-section-divider">
      <h3 data-console-i18n="Sessões"></h3><div class="console-session-tabs"><div class="console-session-tab-controls" role="tablist" data-console-i18n-aria-label="Sessões"><button type="button" class="secondary active" data-session-tab="active" role="tab" aria-selected="true" data-console-i18n="Ativas"></button><button type="button" class="secondary" data-session-tab="history" role="tab" aria-selected="false" data-console-i18n="Histórico"></button></div><div id="console-session-pagination"></div></div><div id="console-active-sessions" class="console-session-list report-content" data-console-i18n="Carregando sessões…"></div><div id="console-session-history" class="console-session-list report-content hidden"></div>
      </section>
      <section class="card" id="console-audit-section"><h2 data-console-i18n="Auditoria recente de autenticação"></h2>
      <form id="console-audit-filter" class="row">
        <label class="field"><span data-console-i18n="Responsável"></span><input name="actor" maxlength="320"></label>
        <label class="field"><span data-console-i18n="Evento"></span><input name="event_type" maxlength="64" data-console-i18n-placeholder="authAudit.code"></label>
        <label class="field"><span data-console-i18n="Resultado"></span><select name="result"><option value="" data-console-i18n="Todos"></option><option value="SUCCEEDED" data-console-i18n="authAudit.result.SUCCEEDED"></option><option value="DENIED" data-console-i18n="authAudit.result.DENIED"></option><option value="FAILED" data-console-i18n="authAudit.result.FAILED"></option></select></label>
        <button class="secondary" data-console-i18n="Filtrar"></button>
        <span class="error" role="alert"></span>
      </form>
      <div id="console-auth-audit" class="report-content" data-console-i18n="Carregando auditoria…"></div></section>`;
    settings.append(card);
    applyAuthTranslations(card);
    const query = selector => card.querySelector(selector) || document.querySelector(selector);
    const queryAll = selector => {
      const scoped = card.querySelectorAll(selector);
      return scoped.length ? scoped : document.querySelectorAll(selector);
    };
    const logLevelField = document.createElement("label");
    logLevelField.className = "field";
    logLevelField.innerHTML = '<span data-console-i18n="Tipo"></span><select id="console-log-level"><option value="all" data-console-i18n="Todos os tipos"></option><option value="debug">DEBUG</option><option value="info">INFO</option><option value="warning">WARNING</option><option value="error">ERROR</option><option value="critical">CRITICAL</option></select>';
    query("#console-log-component")?.closest("label")?.after(logLevelField);
    applyAuthTranslations(logLevelField);
    // The shell owns this menu entry so it remains visible even when the
    // asynchronous settings installer is still waiting for the API.
    let logMenuItem = document.querySelector('#settings-menu-options [data-settings-section="console-application-logs-section"]');
    if (!logMenuItem) {
      logMenuItem = document.createElement("button");
      logMenuItem.type = "button"; logMenuItem.setAttribute("role", "menuitem");
      logMenuItem.dataset.settingsSection = "console-application-logs-section";
      logMenuItem.innerHTML = '<span class="settings-menu-icon">▤</span><strong data-console-i18n="Logs"></strong><small data-console-i18n="Visualizar e baixar logs"></small>';
      document.querySelector("#settings-menu-options button[onclick*=\"settings-oci\"]")?.after(logMenuItem);
    }
    applyAuthTranslations(logMenuItem);
    logMenuItem.addEventListener("click", () => window.openSettingsSection?.("console-application-logs-section"));
    const updateModal = document.createElement("section");
    updateModal.id = "console-update-workflow-modal";
    updateModal.className = "modal hidden";
    updateModal.setAttribute("role", "dialog");
    updateModal.setAttribute("aria-modal", "true");
    updateModal.setAttribute("aria-labelledby", "console-update-workflow-title");
    updateModal.innerHTML = `<div class="modal-panel console-update-workflow-panel"><h2 id="console-update-workflow-title" data-console-i18n="Atualização da plataforma em andamento"></h2><div id="console-update-workflow-content"></div></div>`;
    document.body.append(updateModal);
    applyAuthTranslations(updateModal);
    const webBindWorkflowModal = document.createElement("section");
    webBindWorkflowModal.id = "console-web-bind-workflow-modal";
    webBindWorkflowModal.className = "modal hidden";
    webBindWorkflowModal.setAttribute("role", "dialog");
    webBindWorkflowModal.setAttribute("aria-modal", "true");
    webBindWorkflowModal.setAttribute("aria-labelledby", "console-web-bind-workflow-title");
    webBindWorkflowModal.innerHTML = `<div class="modal-panel console-web-bind-workflow-panel"><h2 id="console-web-bind-workflow-title" data-console-i18n="Aplicar configuração de endpoint"></h2><div id="console-web-bind-workflow-content"></div></div>`;
    document.body.append(webBindWorkflowModal);
    applyAuthTranslations(webBindWorkflowModal);
    const updateCommitsModal = document.createElement("section");
    updateCommitsModal.id = "console-update-commits-modal";
    updateCommitsModal.className = "modal hidden";
    updateCommitsModal.setAttribute("role", "dialog");
    updateCommitsModal.setAttribute("aria-modal", "true");
    updateCommitsModal.setAttribute("aria-labelledby", "console-update-commits-title");
    updateCommitsModal.innerHTML = `<div class="modal-panel console-update-commits-panel"><div class="modal-header"><h2 id="console-update-commits-title" data-console-i18n="Commits desta atualização"></h2><button type="button" class="secondary" data-close-update-commits data-console-i18n="Fechar"></button></div><p class="hint" id="console-update-commits-range"></p><ol id="console-update-commits-list" class="console-update-commits-list"></ol><p class="hint hidden" id="console-update-commits-truncated"></p></div>`;
    document.body.append(updateCommitsModal);
    applyAuthTranslations(updateCommitsModal);
    const releaseNotesModal = document.createElement("section");
    releaseNotesModal.id = "console-release-notes-modal";
    releaseNotesModal.className = "modal hidden";
    releaseNotesModal.setAttribute("role", "dialog");
    releaseNotesModal.setAttribute("aria-modal", "true");
    releaseNotesModal.setAttribute("aria-labelledby", "console-release-notes-title");
    releaseNotesModal.innerHTML = `<div class="modal-panel console-update-commits-panel"><div class="modal-header"><h2 id="console-release-notes-title" data-console-i18n="updateFlow.notes">Notas da versão</h2><button type="button" class="secondary" data-close-release-notes>Fechar</button></div><div id="console-release-notes-content" role="status"></div></div>`;
    document.body.append(releaseNotesModal);
    function updateHelp(button,key,title){
      if (!button || !window.t) return;
      window.RaijinButtonTooltips?.set(button, {
        title:title || button.textContent.trim(), description:window.t('updateFlow.'+key)
      });
    }
    function localizeNotes(){
      const title=releaseNotesModal.querySelector('h2');
      title.textContent=window.t?.('updateFlow.notes') || 'Notas da versão';
      const close=releaseNotesModal.querySelector('[data-close-release-notes]');
      close.textContent=window.t?.('Fechar') || 'Fechar';
      updateHelp(close,'closeNotes');
      for (const node of releaseNotesModal.querySelectorAll('[data-note-label]')) {
        node.textContent=window.t?.(node.dataset.noteLabel) || node.dataset.noteLabel;
      }
      const summary=releaseNotesModal.querySelector('[data-shown]');
      if(summary){
        const number=value=>value==='—'?value:Number(value).toLocaleString(window.raijinLocale?.()||'pt-BR');
        const shown=number(summary.dataset.shown),total=number(summary.dataset.total);
        summary.textContent=total==='—'
          ? window.t?.('updateFlow.unknownCount',{shown}) || `Exibindo ${shown} commits. Total indisponível.`
          : window.t?.('updateFlow.incomplete',{shown,total}) || `Histórico incompleto: ${shown} de ${total} commits.`;
      }
    }
    const cancelNotes = () => releaseNotesModal.querySelector('#console-release-notes-content').notesRequest?.abort();
    releaseNotesModal.addEventListener('raijin:modal-closed', cancelNotes);
    releaseNotesModal.querySelector('[data-close-release-notes]').addEventListener('click', () => {
      cancelNotes();
      if (window.closeModal) window.closeModal('#console-release-notes-modal');
      else releaseNotesModal.classList.add('hidden');
    });
    const createUserModal = document.createElement("section");
    createUserModal.id = "console-create-user-modal";
    createUserModal.className = "modal hidden";
    createUserModal.setAttribute("role", "dialog");
    createUserModal.setAttribute("aria-modal", "true");
    createUserModal.setAttribute("aria-labelledby", "console-create-user-title");
    createUserModal.innerHTML = `<div class="modal-panel console-profile-panel"><div class="modal-header"><h2 id="console-create-user-title" data-console-i18n="Adicionar usuário"></h2><button type="button" class="secondary" data-close-create-user data-console-i18n="Fechar"></button></div><form id="console-create-user" class="console-create-user-form"><label class="field"><span data-console-i18n="Nome"></span><input name="first_name" autocomplete="given-name" maxlength="64" required></label><label class="field"><span data-console-i18n="Sobrenome"></span><input name="last_name" autocomplete="family-name" maxlength="64" required></label><label class="field"><span data-console-i18n="E-mail ou usuário"></span><input name="username" autocomplete="username" pattern="(?:[a-z][a-z0-9_.\\-]{2,63}|[a-z0-9][a-z0-9._+\\-]{0,63}@[a-z0-9\\-]+(?:\\.[a-z0-9\\-]+)+)" required></label><label class="field"><span data-console-i18n="Perfil de acesso"></span><select name="role"><option>VIEWER</option><option>OPERATOR</option><option>ADMIN</option></select></label><div class="field action"><span class="field-label" data-console-i18n="A senha temporária será gerada pela plataforma e exibida uma única vez."></span><button data-console-i18n="Adicionar usuário"></button></div></form><div id="console-create-user-result" class="hidden"></div></div>`;
    document.body.append(createUserModal);
    applyAuthTranslations(createUserModal);
    localizeRole(createUserModal.querySelector('[name="role"]'));
    const createStatus = document.createElement("p");
    createStatus.setAttribute("role","alert");
    createStatus.className = "error";
    createUserModal.querySelector("#console-create-user").after(createStatus);
    const notices = new Map();
    const accountNotice = (node, ...args) => {
      if (args.length) notices.set(node,args);
      else notices.delete(node);
      node.textContent = args.length ? uiText(...args) : "";
    };
    const resetCreateUserModal = () => {
      accountNotice(createStatus);
      createUserModal.querySelector("#console-create-user").reset();
      const result = createUserModal.querySelector("#console-create-user-result");
      result.replaceChildren(); result.classList.add("hidden");
      createUserModal.querySelector("#console-create-user").classList.remove("hidden");
    };
    const closeCreateUserModal = () => {
      resetCreateUserModal();
      if (window.closeModal) window.closeModal("#console-create-user-modal");
      else createUserModal.classList.add("hidden");
    };
    card.querySelector("#console-open-create-user").addEventListener("click", () => {
      resetCreateUserModal();
      if (window.openModal) window.openModal("#console-create-user-modal");
      else createUserModal.classList.remove("hidden");
    });
    createUserModal.querySelector("[data-close-create-user]").addEventListener("click", closeCreateUserModal);
    const resetPasswordModal = document.createElement("section");
    resetPasswordModal.id = "console-reset-user-password-modal";
    resetPasswordModal.className = "modal hidden";
    resetPasswordModal.setAttribute("role", "dialog");
    resetPasswordModal.setAttribute("aria-modal", "true");
    resetPasswordModal.setAttribute("aria-labelledby", "console-reset-user-password-title");
    resetPasswordModal.innerHTML = `<div class="modal-panel console-profile-panel console-password-reset-panel"><h2 id="console-reset-user-password-title" data-console-i18n="Trocar senha"></h2><p id="console-reset-user-password-user" class="hint"></p><form id="console-reset-user-password" class="grid settings-grid"><label class="field"><span data-console-i18n="Nova senha"></span><input name="password" type="password" autocomplete="new-password" minlength="14" maxlength="1024" required></label><label class="field"><span data-console-i18n="Confirme a nova senha"></span><input name="confirmation" type="password" autocomplete="new-password" minlength="14" maxlength="1024" required></label><div class="modal-actions console-password-reset-actions"><button type="button" class="secondary" data-cancel-reset-password data-console-i18n="Cancelar"></button><button type="submit" data-console-i18n="Confirmar"></button></div></form><p id="console-reset-user-password-status" class="status" role="status"></p></div>`;
    document.body.append(resetPasswordModal);
    applyAuthTranslations(resetPasswordModal);
    let resetPasswordUser = null;
    const closeResetPasswordModal = () => {
      resetPasswordUser = null;
      resetPasswordModal.querySelector("#console-reset-user-password").reset();
      accountNotice(resetPasswordModal.querySelector("#console-reset-user-password-status"));
      if (window.closeModal) window.closeModal("#console-reset-user-password-modal");
      else resetPasswordModal.classList.add("hidden");
    };
    resetPasswordModal.querySelector("[data-cancel-reset-password]").addEventListener("click", closeResetPasswordModal);
    const editUserModal = document.createElement("section");
    editUserModal.id = "console-edit-user-modal";
    editUserModal.className = "modal hidden";
    editUserModal.setAttribute("role", "dialog");
    editUserModal.setAttribute("aria-modal", "true");
    editUserModal.setAttribute("aria-labelledby", "console-edit-user-title");
    editUserModal.innerHTML = `<div class="modal-panel console-profile-panel console-edit-user-panel"><h2 id="console-edit-user-title" data-console-i18n="Editar usuário"></h2><form id="console-edit-user" class="grid settings-grid"><label class="field"><span data-console-i18n="Nome"></span><input name="first_name" autocomplete="given-name" maxlength="64" required></label><label class="field"><span data-console-i18n="Sobrenome"></span><input name="last_name" autocomplete="family-name" maxlength="64" required></label><label class="field console-edit-user-login"><span data-console-i18n="E-mail ou usuário"></span><input name="username" autocomplete="username" disabled aria-disabled="true"></label><div class="modal-actions console-edit-user-actions"><button type="button" class="secondary" data-cancel-edit-user data-console-i18n="Cancelar"></button><button type="submit" data-console-i18n="Salvar"></button></div></form><p id="console-edit-user-status" class="status" role="status"></p></div>`;
    document.body.append(editUserModal);
    applyAuthTranslations(editUserModal);
    let editedUser = null;
    const closeEditUserModal = () => {
      editedUser = null;
      editUserModal.querySelector("#console-edit-user").reset();
      accountNotice(editUserModal.querySelector("#console-edit-user-status"));
      if (window.closeModal) window.closeModal("#console-edit-user-modal");
      else editUserModal.classList.add("hidden");
    };
    editUserModal.querySelector("[data-cancel-edit-user]").addEventListener("click", closeEditUserModal);
    for (const [modal, status] of [[createUserModal,createStatus],
        [editUserModal,editUserModal.querySelector("#console-edit-user-status")],
        [resetPasswordModal,resetPasswordModal.querySelector("#console-reset-user-password-status")]]) {
      modal.addEventListener("invalid", event => {
        event.preventDefault();
        const field = event.target;
        if (field !== field.form?.querySelector(":invalid")) return;
        field.focus();
        if (field.validity.tooShort) accountNotice(status,"authError.length",{amount:field.minLength});
        else accountNotice(status, field.validity.patternMismatch ? "account.invalidUser" : "login.required");
      }, true);
    }

    let appliedAuditQuery = "";
    const auditQuery = () => appliedAuditQuery;
    const applyAuditFilters = () => {
      const form = query("#console-audit-filter");
      const error = form.querySelector("[role=alert]");
      const actor = form.elements.actor.value.trim().toLowerCase();
      if (actor && !/^[a-z][a-z0-9_.-]{2,63}$/.test(actor) &&
          !/^[a-z0-9][a-z0-9._+-]{0,63}@[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$/.test(actor)) {
        accountNotice(error, "authAudit.actor");
        form.elements.actor.focus();
        return false;
      }
      accountNotice(error);
      const params = new URLSearchParams();
      ["actor", "event_type", "result"].forEach(name => {
        const value = form.elements[name].value.trim(); if (value) params.set(name, value);
      });
      appliedAuditQuery = params.toString() ? `?${params}` : "";
      return true;
    };
    let latestUpdateState = null;
    let updateRefreshTimer = null;
    let updateCheckInProgress = false;
    let updateDialogEpoch = 0;
    let checkedRequestId = null;
    let updateWorkflowActive = false;
    let updateWorkflowLocked = false;
    let updateWorkflowSelective = false;
    let updateWorkflowPollTimer = null;
    let updateWorkflowStream = null;
    let updateStreamRetryTimer = null;
    let updateWorkflowRequestId = null;
    let updateRestartTimer = null;
    let updateReadyProbes = 0;
    let updateRestartObserved = false;
    let updateWorkflowResumed = false;
    let updateRestartDeadline = 0;
    let latestWebBindState = null;
    const formatCount = value => Number(value).toLocaleString(window.raijinLocale?.() || 'pt-BR');
    const localizeNetwork = () => {
      const webBind = latestWebBindState;
      const status = query("#console-web-bind-status");
      const select = query("#console-web-bind").elements.host;
      for (const option of select.options) {
        if (option.value === "127.0.0.1") option.textContent = uiText("settingsAdmin.loopback");
        if (option.value === "0.0.0.0") option.textContent = uiText("settingsAdmin.ipv4");
      }
      if (!webBind) return;
      const activeWork = webBind.impact || {};
      const activeWorkTotal = Number(activeWork.total || 0);
      const activeWorkMessage = activeWorkTotal
        ? uiText("Há {{count}} unidade(s) de trabalho ativa(s): {{transfers}} transferência(s), {{tasks}} tarefa(s) e {{discoveries}} discovery(s). Será necessário confirmar digitando a frase de manutenção.", {count:formatCount(activeWorkTotal), transfers:formatCount(activeWork.active_transfers || 0), tasks:formatCount(activeWork.running_tasks || 0), discoveries:formatCount(activeWork.running_discoveries || 0)})
        : uiText("Nenhuma transferência, tarefa ou discovery em execução foi identificada.");
      query("#console-web-bind-maintenance").textContent = `${uiText("Alterar o endpoint recria a rede Podman e todos os containers Raijin. A sessão atual será encerrada; workers ficarão temporariamente indisponíveis e retomarão o trabalho persistido após a validação do novo endpoint.")} ${activeWorkMessage}`;
      if (status.dataset.consoleI18n) return;
      const endpointResultMessage = {
        RUNNING: uiText("A rede e os containers Raijin estão sendo recriados para o novo endpoint."),
        SUCCEEDED: uiText("O endpoint foi aplicado, a rede e os containers foram recriados e o health check local foi aprovado. Reconecte-se usando o endpoint selecionado."),
        ROLLED_BACK: uiText("O novo endpoint não passou no health check local. O endpoint anterior foi restaurado após a recriação da rede e dos containers."),
        RECOVERY_FAILED: uiText("O novo endpoint não passou no health check local e o endpoint anterior não pôde ser restaurado automaticamente. Execute o procedimento de recuperação documentado."),
      }[webBind.result?.status] || (webBind.result?.message ? uiText("settingsAdmin.unknown") : "");
      status.textContent = webBind.locked ? uiText(webBind.lock_reason?.startsWith("Bootstrap") ? "settingsAdmin.bootstrap" : "settingsAdmin.locked") : (webBind.pending ? uiText("Solicitação de endpoint aguardando aplicação no host.") : endpointResultMessage);
    };
    let webBindRedirectTimer = null;
    let sessionTab = "active";
    let sessionHistoryPage = 1;
    const updateWorkflowContent = updateModal.querySelector("#console-update-workflow-content");
    const webBindWorkflowContent = webBindWorkflowModal.querySelector("#console-web-bind-workflow-content");
    const endpointErrors = new Map([
      ["Console endpoint is locked until bootstrap is completed","settingsAdmin.bootstrap"],
      ["Confirm network recreation before changing the console endpoint","settingsAdmin.confirmNetwork"],
      ["Active work requires the network recreation confirmation phrase","settingsAdmin.activeWork"],
      ["Trusted upstream addresses must be IPv4 /32","settingsAdmin.trusted"],
      ["Non-loopback HTTP requires at least one trusted TLS terminator IPv4 /32","settingsAdmin.http"],
      ["Trusted upstream addresses apply only to HTTP behind a TLS terminator","settingsAdmin.https"],
      ["Host console endpoint control channel is unavailable","settingsAdmin.unavailable"],
    ]);
    let localizeBindStep = null;
    const closeWebBindWorkflow = () => {
      localizeBindStep = null;
      clearInterval(webBindRedirectTimer); webBindRedirectTimer = null;
      if (window.closeModal) window.closeModal("#console-web-bind-workflow-modal");
      else webBindWorkflowModal.classList.add("hidden");
    };
    const endpointNavigationUrl = ({host, port, transport}) => {
      const target = new URL(window.location.href);
      target.protocol = `${transport}:`;
      // 0.0.0.0 is a listener, not a browser destination. For the wildcard
      // option keep the hostname through which the administrator reached Raijin.
      target.hostname = host === "0.0.0.0" || host === "::" ? window.location.hostname : host;
      target.port = String(port);
      return target.href;
    };
    const showWebBindConfirmation = configuration => {
      const impact = latestWebBindState?.impact || {};
      const total = Number(impact.total || 0);
      const phrase = latestWebBindState?.confirmation_phrase || "RECREATE_NETWORK";
      const endpoint = `${configuration.transport}://${configuration.host}:${configuration.port}`;
      const phraseField = total ? `<label class="field"><span data-console-i18n="Frase de confirmação"></span>
        <input id="console-web-bind-confirmation-phrase" autocomplete="off" spellcheck="false" required>
        <small class="hint" data-phrase-hint></small></label><p role="alert" class="error"></p>` : "";
      webBindWorkflowContent.innerHTML = `
        <p class="warning" data-console-i18n="Esta manutenção recriará a rede Podman e todos os containers Raijin. Sua sessão será encerrada e os workers ficarão temporariamente indisponíveis."></p>
        <p><span data-console-i18n="Novo endpoint"></span>: <code>${escapeHtml(endpoint)}</code></p>
        <p data-impact class="${total?'warning':'hint'}"></p>
        <p class="hint" data-console-i18n="A operação continua em background. Em até um minuto a página será aberta novamente no novo endpoint."></p>
        ${phraseField}
        <div class="modal-actions"><button type="button" class="secondary" id="console-web-bind-workflow-cancel" data-console-i18n="Cancelar"></button><button type="button" id="console-web-bind-workflow-confirm" data-console-i18n="Confirmar e aplicar"></button></div>`;
      localizeBindStep = () => {
        webBindWorkflowContent.querySelector('[data-impact]').textContent = total
          ? uiText("Há {{count}} unidade(s) de trabalho ativa(s).",{count:formatCount(total)})
          : uiText("Nenhum trabalho ativo foi identificado.");
        if(total)webBindWorkflowContent.querySelector('[data-phrase-hint]').textContent =
          uiText("Digite exatamente {{phrase}} para continuar.",{phrase});
      };
      localizeBindStep();
      applyAuthTranslations(webBindWorkflowContent);
      if (window.openModal) window.openModal("#console-web-bind-workflow-modal"); else webBindWorkflowModal.classList.remove("hidden");
      webBindWorkflowContent.querySelector("#console-web-bind-workflow-cancel").addEventListener("click", closeWebBindWorkflow);
      webBindWorkflowContent.querySelector("#console-web-bind-workflow-confirm").addEventListener("click", async event => {
        const phraseField = webBindWorkflowContent.querySelector("#console-web-bind-confirmation-phrase");
        const confirmationPhrase = phraseField?.value || "";
        if (total && confirmationPhrase !== phrase) {
          const note=webBindWorkflowContent.querySelector('[role=alert]');
          note.dataset.consoleI18n="A frase de confirmação não confere. Nenhuma alteração foi feita.";
          note.textContent=uiText(note.dataset.consoleI18n);
          phraseField.focus(); return;
        }
        localizeBindStep=null;
        event.currentTarget.disabled = true;
        webBindWorkflowContent.innerHTML = `<div class="console-web-bind-workflow-loading" role="status" aria-live="polite"><span class="console-web-bind-workflow-spinner" aria-hidden="true"></span><strong data-console-i18n="Aplicando configuração de endpoint em background…"></strong><small data-console-i18n="A rede e os containers serão recriados. A página será aberta novamente em até um minuto."></small><code class="console-web-bind-workflow-destination">${escapeHtml(endpointNavigationUrl(configuration))}</code><p id="console-web-bind-workflow-countdown"></p></div>`;
        applyAuthTranslations(webBindWorkflowContent);
        try {
          await apiCall("/api/admin/web-bind", {method:"PUT", headers:{"content-type":"application/json"}, body:JSON.stringify({...configuration, confirm_network_recreation:true, confirmation_phrase:confirmationPhrase})});
          const destination = endpointNavigationUrl(configuration);
          const deadline = Date.now() + 60_000;
          localizeBindStep = () => {
            const seconds = Math.max(0, Math.ceil((deadline - Date.now()) / 1000));
            const label = webBindWorkflowContent.querySelector("#console-web-bind-workflow-countdown");
            if (label) label.textContent = uiText("Redirecionando para o novo endpoint em {{seconds}} segundo(s)…", {seconds});
          };
          const countdown = () => {
            localizeBindStep?.();
            if (Date.now() >= deadline) { clearInterval(webBindRedirectTimer); window.location.assign(destination); }
          };
          countdown(); webBindRedirectTimer = window.setInterval(countdown, 1000);
        } catch (error) {
          webBindWorkflowContent.innerHTML = `<p class="error" role="alert"></p><div class="modal-actions"><button type="button" class="secondary" id="console-web-bind-workflow-close" data-console-i18n="Fechar"></button></div>`;
          const invalidAddress = /does not appear to be an IPv4 or IPv6 network|has host bits set/.test(error.message);
          webBindWorkflowContent.querySelector('[role=alert]').dataset.consoleI18n =
            endpointErrors.get(error.message) || (invalidAddress ? "settingsAdmin.trusted" : "settingsAdmin.failed");
          applyAuthTranslations(webBindWorkflowContent);
          webBindWorkflowContent.querySelector("#console-web-bind-workflow-close").addEventListener("click", closeWebBindWorkflow);
        }
      });
      webBindWorkflowContent.querySelector("#console-web-bind-confirmation-phrase")?.focus();
    };
    const renderUpdateCommits = () => {
      const impact = latestUpdateState?.impact || {};
      const commits = Array.isArray(impact.commits) ? impact.commits : [];
      const count = impact.commit_count;
      updateCommitsModal.querySelector("#console-update-commits-range").innerHTML = `<span><strong>${escapeHtml(uiText("Revisão instalada"))}:</strong> <code>${escapeHtml(latestUpdateState?.current_revision || "—")}</code></span><span><strong>${escapeHtml(uiText("Revisão disponível"))}:</strong> <code>${escapeHtml(latestUpdateState?.available_revision || "—")}</code></span>`;
      updateCommitsModal.querySelector("#console-update-commits-list").innerHTML = commits.length
        ? commits.map(commit => `<li><code>${escapeHtml(String(commit.revision || "").slice(0, 12))}</code><span>${escapeHtml(commit.subject || "—")}</span></li>`).join("")
        : `<li class="hint">${escapeHtml(uiText("Nenhum commit adicional foi informado para esta atualização."))}</li>`;
      updateCommitsModal.querySelectorAll('li span').forEach(node=>window.raijinExplicitLocale?.(node));
      const truncated = updateCommitsModal.querySelector("#console-update-commits-truncated");
      truncated.classList.toggle("hidden", !impact.commits_truncated);
      const shown = commits.length.toLocaleString(window.raijinLocale());
      truncated.textContent = !impact.commits_truncated ? "" : Number.isSafeInteger(count) && count > commits.length
        ? uiText("Exibindo os primeiros {{shown}} de {{total}} commits.", {shown,total:count.toLocaleString(window.raijinLocale())})
        : uiText('updateFlow.unknownCount',{shown});
    };
    const showUpdateCommits = () => {
      renderUpdateCommits();
      if (window.openModal) window.openModal("#console-update-commits-modal"); else updateCommitsModal.classList.remove("hidden");
    };
    const showReleaseNotes = async state => {
      localizeNotes();
      const content = releaseNotesModal.querySelector('#console-release-notes-content');
      cancelNotes();
      const request = new AbortController();
      const {signal} = request;
      content.notesRequest = request;
      const finish = window.RaijinPanelReads?.progress?.(content, signal);
      const message = label => {
        const node=document.createElement('span');
        node.dataset.noteLabel=label;
        node.textContent=window.t?.(label) || label;
        content.replaceChildren(node);
      };
      message('Carregando notas da atualização…');
      if (window.openModal) window.openModal('#console-release-notes-modal');
      else releaseNotesModal.classList.remove('hidden');
      try {
        if (!state || state.impact?.commits_truncated) {
          const installed = await apiCall('/api/admin/updates/release-notes', {signal, readTimeoutMs:0});
          if (signal.aborted) return;
          if (!state || installed.current_revision === state.current_revision && installed.impact) state = installed;
        }
        const impact = state?.impact || {};
        const commits = Array.isArray(impact.commits) ? impact.commits : [];
        if (!commits.length) {
          message('Histórico da última atualização indisponível para a revisão instalada.');
          return;
        }
        const visible = commits.filter(commit => commit.release_skip !== true);
        const incomplete = impact.commits_truncated || Number(impact.commit_count) > commits.length;
        if (!visible.length && !incomplete) {
          message('Esta atualização contém apenas alterações técnicas.');
          return;
        }
        let catalogue;
        if (visible.some(commit => !commit.release_note)) try {
          const response = await fetch('/static/release-notes.json', {cache:'no-store', signal});
          if (response.ok) catalogue = await response.json();
        } catch (_) { /* The installed commit subjects remain useful offline. */ }
        if (signal.aborted) return;
        let described = 0;
        const items = visible.map(commit => {
          const note = commit.release_note || catalogue?.[commit.revision];
          const valid = typeof note?.title === 'string' && typeof note?.description === 'string';
          if (valid) described++;
          const title = valid ? note.title : commit.subject;
          return `<li><code>${escapeHtml(String(commit.revision).slice(0,12))}</code> <strong${title?'':' data-note-label="Sem descrição cadastrada"'}>${escapeHtml(title||'')}</strong>${valid ? `<p>${escapeHtml(note.description)}</p>` : ''}</li>`;
        });
        content.innerHTML = `<ul>${items.join('')}</ul>`;
        // Authored release notes and commit subjects are not UI catalog keys.
        content.querySelectorAll('li strong, li p').forEach(node=>window.raijinExplicitLocale?.(node));
        if (described < items.length) {
          const hint=document.createElement('p');
          hint.className='hint';
          hint.dataset.noteLabel=described
            ? 'Lista parcial: nem todas as alterações possuem notas descritivas. Para as demais, exibimos o resumo do commit.'
            : 'Notas descritivas indisponíveis para esta atualização. Exibindo os commits registrados.';
          content.append(hint);
        }
        if (incomplete) {
          const summary = document.createElement('p');
          summary.className = 'hint';
          summary.dataset.shown = commits.length;
          summary.dataset.total = Number.isSafeInteger(impact.commit_count) && impact.commit_count>commits.length ? impact.commit_count : '—';
          content.append(summary);
        }
        localizeNotes();
      } catch (_) {
        if (signal.aborted) return;
        message('Não foi possível carregar as notas da atualização.');
      } finally {
        finish?.();
        if (content.notesRequest === request) delete content.notesRequest;
      }
    };
    updateCommitsModal.querySelector("[data-close-update-commits]").addEventListener("click", () => window.closeModal?.("#console-update-commits-modal"));
    const updateWorkflowSteps = state => {
      const phases = [
        ["VALIDATING", "Validar revisão e manutenção"], ["DRAINING", "Reter executores em checkpoint seguro"], ["BACKING_UP", "Criar backup do PostgreSQL"],
        ["DEPLOYING", "Instalar nova revisão"], ["VERIFYING", "Reiniciar e validar plataforma"],
      ];
      const order = {VALIDATING:0, DRAINING:1, BACKING_UP:2, DEPLOYING:3, RESTARTING:4, RECONNECTING:4, VERIFYING:4, SUCCEEDED:5, ROLLED_BACK:5, FAILED:5, REJECTED:0};
      const current = order[state.state] ?? 0;
      return `<ol class="console-update-workflow-steps">${phases.map(([phase, label], index) => `<li class="${index < current || state.state === "SUCCEEDED" ? "complete" : index === current ? "active" : ""}"><span class="console-update-workflow-step-mark">${index < current || state.state === "SUCCEEDED" ? "✓" : index === current ? "•" : ""}</span>${escapeHtml(uiText(label))}</li>`).join("")}</ol>`;
    };
    const updateWorkflowProgress = state => {
      const fallback = {VALIDATING:10, DRAINING:15, BACKING_UP:35, DEPLOYING:65, RESTARTING:80, RECONNECTING:90, VERIFYING:90, SUCCEEDED:100, ROLLED_BACK:100, FAILED:100, REJECTED:0};
      return Math.max(0, Math.min(100, Number.isFinite(Number(state.progress)) ? Number(state.progress) : (fallback[state.state] || 0)));
    };
    const updateImpactMarkup = impact => {
      const value = impact || {};
      const classification = {
        WEB_UI_ONLY: uiText("Somente interface web"), DOCUMENTATION_ONLY: uiText("Somente documentação"),
        CONTROLLER_ONLY: uiText("Somente controller"),
        RESTORE_WORKER_ONLY: uiText("Somente worker de restore"),
        DISCOVERY_WORKER_ONLY: uiText("Somente worker de discovery"),
        AUDIT_WORKER_ONLY: uiText("Somente worker de auditoria"),
        TRANSFER_WORKER_ONLY: uiText("Somente worker de transferência"),
        FULL_PLATFORM: uiText("Plataforma completa"), UNKNOWN: uiText("Não classificado"),
      }[value.classification] || uiText("Não classificado");
      const componentLabels = {
        WEB_UI: uiText("Interface web"), WORKERS: uiText("Workers de migração"),
        CONTROLLER: uiText("Controller de migração"),
        RESTORE_WORKER: uiText("Worker de restore"), DISCOVERY_WORKER: uiText("Worker de discovery"),
        AUDIT_WORKER: uiText("Worker de auditoria"), TRANSFER_WORKER: uiText("Worker de transferência"),
        DATABASE_OR_API: uiText("API e banco de dados"), HOST_RUNTIME: uiText("Runtime do host"), DOCUMENTATION: uiText("Documentação"),
      };
      const components = (value.components || []).map(component => componentLabels[component] || component).join(", ") || "—";
      const transferImpact = value.classification === "TRANSFER_WORKER_ONLY"
        ? uiText("O worker de transferência será substituído após concluir o limite de trabalho durável; transferências retomam do checkpoint.")
        : value.classification === "RESTORE_WORKER_ONLY"
          ? uiText("Novos restores aguardam brevemente; transferências já despachadas continuam.")
        : value.classification === "DISCOVERY_WORKER_ONLY"
          ? uiText("Novas descobertas aguardam brevemente; transferências em curso continuam.")
        : value.classification === "AUDIT_WORKER_ONLY"
          ? uiText("Auditorias aguardam brevemente; restores e transferências em curso continuam.")
        : value.classification === "CONTROLLER_ONLY"
        ? uiText("Transferências já despachadas continuam; novas decisões aguardam a retomada do controller.")
        : value.transfer_impact === "NONE"
        ? uiText("Nenhuma lógica de transferência foi alterada.")
        : value.transfer_impact === "CONTROLLED_PAUSE"
          ? uiText("A instalação controlada pausará brevemente os componentes e os workers serão reiniciados.")
          : uiText("Impacto de transferência ainda não classificado.");
      const phaseOne = value.installation_strategy === "TRANSFER_WORKER_ROLLING"
        ? uiText("Esta atualização trocará somente o worker de transferência após seu checkpoint durável; os demais componentes continuarão ativos.")
        : value.installation_strategy === "RESTORE_WORKER_ROLLING"
          ? uiText("Esta atualização trocará somente o worker de restore após o limite de trabalho durável; os demais componentes continuarão ativos.")
        : value.installation_strategy === "DISCOVERY_WORKER_ROLLING"
          ? uiText("Esta atualização trocará somente o worker de discovery após o limite de trabalho durável; os demais componentes continuarão ativos.")
        : value.installation_strategy === "AUDIT_WORKER_ROLLING"
          ? uiText("Esta atualização trocará somente o worker de auditoria após o limite de trabalho durável; os demais componentes continuarão ativos.")
        : value.installation_strategy === "CONTROLLER_ONLY_ROLLING"
        ? uiText("Esta atualização trocará somente o controller após o ciclo transacional atual; workers de restore e transferência continuarão ativos.")
        : value.installation_strategy === "WEB_ONLY_ROLLING"
        ? uiText("Esta atualização trocará somente a interface web; os workers e transferências em curso continuarão ativos.")
        : uiText("Esta atualização exige backup e reinício controlado da plataforma.");
      const requiredSchema = Number.isInteger(value.required_database_schema_revision) ? `v${value.required_database_schema_revision}` : "—";
      return `<section class="console-update-impact"><h3>${escapeHtml(uiText("Impacto da atualização"))}</h3><p><strong>${escapeHtml(uiText("Classificação"))}:</strong> ${escapeHtml(classification)}</p><p><strong>${escapeHtml(uiText("Componentes alterados"))}:</strong> ${escapeHtml(components)}</p><p><strong>${escapeHtml(uiText("Schema exigido"))}:</strong> <code>${escapeHtml(requiredSchema)}</code></p><p><strong>${escapeHtml(uiText("Impacto nas transferências"))}:</strong> ${escapeHtml(transferImpact)}</p><p class="hint">${escapeHtml(phaseOne)}</p></section>`;
    };
    const updateCancellationMessage = state => {
      const outcome = {NOT_STARTED:'notStarted',DISCARDED:'discarded',
        VERIFIED:'verified',NOT_CONFIRMED:'unconfirmed'}[state.backup_outcome];
      return window.t('updateCancel.confirmed') + (outcome ? ' '+window.t('updateCancel.'+outcome) : '');
    };
    // Host diagnostics may contain identifiers and raw details. Only translate
    // known messages and templates, never the dynamic text as an i18next key.
    function updateDiagnostic(message) {
      if (typeof message !== 'string') return "";
      if (!message || !window.i18next?.isInitialized) return message;
      const catalog = window.i18next.getResourceBundle(window.raijinLocale(), 'translation') || {};
      const known = text => Object.hasOwn(catalog,text) ? uiText(text) : text;
      for (const [prefix, key] of [
        ['A manutenção permanece ativa. Não foi possível comprovar repouso no prazo: ', 'timeout'],
        ['Atualização rejeitada: a fila não está drenada — ', 'queueBusy'],
        ['Atualização rejeitada: a fila deixou de estar em repouso — ', 'queueChanged'],
        ['Atualização rejeitada: surgiu trabalho ativo antes do reinício — ', 'activeWork'],
      ]) {
        if (!message.startsWith(prefix)) continue;
        const reason = message.slice(prefix.length).replace(/\.$/,'').split('; ').map(detail => {
          for(const [pattern,name] of [
            [/^fila de transferências: (\d+) unidade\(s\) de trabalho ativa\(s\)(.*)$/, 'transferQueue'],
            [/^fila de discovery: (\d+) job\(s\) ativo\(s\)(.*)$/, 'discoveryQueue'],
            [/^tarefas de restore\/controle: (\d+)$/, 'tasks'],
            [/^waves em restore\/transferência: (\d+)$/, 'waves'],
          ]){
            const match=detail.match(pattern);
            if(match)return uiText('updateFlow.'+name,{amount:Number(match[1]).toLocaleString(window.raijinLocale())})+(match[2]||'');
          }
          return window.raijinMaintenance?.blockerText?.(detail) ?? known(detail);
        }).join('; ');
        return uiText('updateFlow.'+key, {reason});
      }
      const worker = message.match(/^Could not (identify the running|checkout the approved|build the approved) (restore|transfer|discovery|audit) (?:container image|revision)\.$/);
      if (worker) {
        const key = {'identify the running':'workerImage','checkout the approved':'workerCheckout','build the approved':'workerBuild'}[worker[1]];
        const names = {transfer:'transferência',audit:'auditoria'};
        return uiText('updateFlow.'+key, {worker:window.raijinLocale()==='pt-BR' ? names[worker[2]] || worker[2] : worker[2]});
      }
      return known(message);
    }
    let workflowSnapshot=null, cancellationRequest=null;
    const showUpdateWorkflow = (state,languageOnly=false) => {
      if (!languageOnly) latestUpdateState = {...(latestUpdateState || {}), ...state};
      if(window.raijinUpdateSession?.active())return;
      workflowSnapshot=state;
      const focused=languageOnly && updateWorkflowContent.contains(document.activeElement) ? document.activeElement.id : '';
      const progress = updateWorkflowProgress(state);
      const finalSuccess = state.state === "SUCCEEDED";
      const cancelled = state.state === "CANCELLED";
      const finalFailure = ["FAILED", "ROLLED_BACK", "REJECTED"].includes(state.state);
      if (!languageOnly && (finalSuccess || finalFailure || cancelled)) updateWorkflowLocked = false;
      const reconnecting = state.state === "RECONNECTING";
      const diagnostic = updateDiagnostic(state.message);
      const message = reconnecting ? (diagnostic || uiText("Reconectando à plataforma…")) : ({
        VALIDATING: uiText("Validando a revisão aprovada e a fila drenada."),
        DRAINING: diagnostic || uiText("Novas admissões bloqueadas. Aguardando checkpoints seguros; backlog e restores externos serão preservados."),
        BACKING_UP: uiText("Criando backup do PostgreSQL antes da atualização."),
        DEPLOYING: uiText("Instalando a revisão aprovada."),
        RESTARTING: uiText("Aguardando a plataforma voltar. Sua sessão será encerrada durante o reinício."),
        VERIFYING: uiText("Reiniciando a plataforma e validando o health check local."),
        SUCCEEDED: uiText("Atualização concluída e validada pelo health check local."),
        CANCELLED: updateCancellationMessage(state),
      }[state.state] || diagnostic || uiText("Processando atualização…"));
      const action = finalSuccess
        ? updateWorkflowResumed
          ? `<p class="console-update-workflow-final">${escapeHtml(uiText("Atualização concluída. A plataforma está disponível novamente."))}</p><button type="button" class="secondary" id="console-update-workflow-close" data-console-i18n="Fechar"></button>`
          : updateWorkflowSelective
          ? `<p class="console-update-workflow-final" data-console-i18n="Atualização seletiva concluída. Sua sessão permaneceu ativa."></p><button type="button" class="secondary" id="console-update-workflow-close" data-console-i18n="Fechar"></button>`
          : `<p class="console-update-workflow-final" data-console-i18n="Atualização concluída. Sua sessão atual será encerrada para concluir a instalação."></p><button type="button" id="console-update-workflow-logout" data-console-i18n="Entrar novamente"></button>`
        : cancelled
          ? '<button type="button" class="secondary" id="console-update-workflow-close" data-console-i18n="Fechar"></button>'
          : finalFailure
          ? `<p class="error"><strong>${escapeHtml(uiText("Atualização não foi concluída."))}</strong> ${escapeHtml(diagnostic || uiText("A revisão anterior foi preservada. Verifique Settings antes de tentar novamente."))}</p><button type="button" class="secondary" id="console-update-workflow-close" data-console-i18n="Fechar"></button>`
          : "";
      updateWorkflowContent.innerHTML = `<p class="hint">${escapeHtml(message)}</p>${updateWorkflowSteps(state)}<div class="console-update-workflow-progress" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${progress}" aria-label="${escapeHtml(uiText("Progresso"))}"><span style="width:${progress}%"></span></div><p class="console-update-workflow-percent">${progress}%</p>${action}${finalSuccess||finalFailure?'<p class="warning">A manutenção permanece ativa. Entre em Configurações → Manutenção para revisar e encerrar a trava manualmente. Pausas e drenagens anteriores serão mantidas.</p>':''}`;
      if(['VALIDATING','DRAINING','BACKING_UP'].includes(state.state)&&updateWorkflowRequestId){
        const cancel=document.createElement('button'); cancel.type='button';cancel.className='secondary';
        cancel.id='console-update-request-cancellation';
        const requestId=updateWorkflowRequestId;
        const requested=state.cancel_requested||cancellationRequest===requestId;
        cancel.textContent=uiText(requested?'Cancelamento solicitado — aguardando o host':'Cancelar atualização e manter manutenção');
        cancel.disabled=Boolean(requested);
        updateHelp(cancel,'cancelHelp');
        cancel.addEventListener('click',async()=>{
          if(!await window.ask(uiText('Solicitar cancelamento no próximo ponto seguro? Backup em curso não será interrompido. A manutenção continuará ativa.')))return;
          if(requestId!==updateWorkflowRequestId||cancellationRequest===requestId||!cancel.isConnected)return;
          cancellationRequest=requestId;
          cancel.disabled=true;
          try{
            await apiCall('/api/admin/updates/cancel',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({request_id:requestId})});
          }catch(error){
            if(cancellationRequest===requestId)cancellationRequest=null;
            window.say?.(()=>updateDiagnostic(error.message),true);
          }
          if(requestId===updateWorkflowRequestId && updateWorkflowActive && updateWorkflowContent.querySelector('#console-update-request-cancellation'))
            showUpdateWorkflow(workflowSnapshot,true);
        });
        updateWorkflowContent.append(cancel);
      }
      if(!languageOnly && (finalSuccess||finalFailure))void window.raijinMaintenance?.refresh();
      applyAuthTranslations(updateModal);
      updateHelp(updateModal.querySelector('#console-update-workflow-close'),'resultHelp');
      updateHelp(updateModal.querySelector('#console-update-workflow-logout'),'logoutHelp');
      if(focused)document.getElementById(focused)?.focus({preventScroll:true});
      updateModal.querySelector("#console-update-workflow-close")?.addEventListener("click", () => {
        updateWorkflowActive = false; updateWorkflowLocked = false; clearTimeout(updateWorkflowPollTimer);
        updateWorkflowStream?.close(); updateWorkflowStream = null;
        clearTimeout(updateStreamRetryTimer); clearTimeout(updateRestartTimer); window.closeModal?.("#console-update-workflow-modal");
      });
      updateModal.querySelector("#console-update-workflow-logout")?.addEventListener("click", async () => {
        if (updateRestartObserved) {
          clearTimeout(updateRestartTimer);
          updateRestartTimer = window.setTimeout(monitorUpdateRestart, 0);
          return;
        }
        try { await apiCall("/api/auth/logout", {method:"POST"}); } finally { location.assign("/login"); }
      });
    };
    const monitorUpdateRestart = async () => {
      if (!updateWorkflowActive || updateWorkflowSelective || !updateWorkflowRequestId) return;
      // A different /healthz revision is NOT proof that workers finished
      // booting. Delegate to the persistent, unauthenticated correlated gate.
      if(window.raijinUpdateSession&&!window.raijinUpdateSession.active())
        window.raijinUpdateSession.begin({request_id:updateWorkflowRequestId,revision:latestUpdateState?.available_revision||null});
    };
    let updateRestartRevision = null;
    const acceptUpdateState = async state => {
      if (!updateWorkflowActive || state.request_id !== updateWorkflowRequestId) return;
      if(window.raijinUpdateSession?.active())return;
      latestUpdateState = state;
      showUpdateWorkflow(state);
      if (state.state === "RESTARTING" && !updateWorkflowSelective && !updateRestartTimer) {
        updateRestartObserved = true;
        updateRestartRevision = state.current_revision;
        updateRestartDeadline = Date.now() + 15 * 60_000;
        updateRestartTimer = window.setTimeout(monitorUpdateRestart, 3000);
      }
      if (["SUCCEEDED", "FAILED", "ROLLED_BACK", "REJECTED", "CANCELLED"].includes(state.state) && !state.pending) {
        updateWorkflowStream?.close(); updateWorkflowStream = null;
        clearTimeout(updateWorkflowPollTimer); clearTimeout(updateStreamRetryTimer);
        if (!updateWorkflowSelective && ["SUCCEEDED", "ROLLED_BACK"].includes(state.state) && !updateRestartObserved) {
          updateRestartObserved = true;
          updateRestartDeadline = Date.now() + 15 * 60_000;
        }
        if (!updateWorkflowSelective && updateRestartObserved) {
          clearTimeout(updateRestartTimer);
          updateRestartTimer = window.setTimeout(monitorUpdateRestart, 0);
          return;
        }
        sessionStorage.removeItem("raijin-update-request-id");
        await render();
      }
    };
    const pollUpdateWorkflow = async () => {
      if (!updateWorkflowActive) return;
      try {
        const state = await apiCall("/api/admin/updates");
        if (state.request_id !== updateWorkflowRequestId) {
          updateWorkflowPollTimer = window.setTimeout(pollUpdateWorkflow, 3000);
          return;
        }
        latestUpdateState = state;
        // The request file is visible before the root timer has written its
        // first progress state. Do not render the prior AVAILABLE result
        // (which correctly carries 100% for a completed *check*) as though
        // installation itself had completed.
        const awaitingAgent = updateWorkflowLocked && state.pending && state.state === "AVAILABLE";
        showUpdateWorkflow(awaitingAgent
          ? {...state, state:"VALIDATING", progress:10, message:uiText("Validando a revisão aprovada e a fila drenada.")}
          : state);
        if (["SUCCEEDED", "FAILED", "ROLLED_BACK", "REJECTED", "CANCELLED"].includes(state.state) && !state.pending) {
          await acceptUpdateState(state);
          return;
        }
      } catch (_) {
        showUpdateWorkflow({state:"RECONNECTING", progress:90});
      }
      if (!updateWorkflowStream || updateWorkflowStream.readyState !== EventSource.OPEN)
        updateWorkflowPollTimer = window.setTimeout(pollUpdateWorkflow, 3000);
      else updateWorkflowPollTimer = null;
    };
    const connectUpdateWorkflow = () => {
      clearTimeout(updateStreamRetryTimer); updateStreamRetryTimer = null;
      updateWorkflowStream?.close(); updateWorkflowStream = null;
      if (!window.EventSource) { pollUpdateWorkflow(); return; }
      updateWorkflowStream = new EventSource("/api/admin/updates/stream");
      updateWorkflowStream.onopen = () => {
        clearTimeout(updateWorkflowPollTimer); updateWorkflowPollTimer = null;
      };
      updateWorkflowStream.addEventListener("update", event => {
        try { acceptUpdateState(JSON.parse(event.data)).catch(() => {}); } catch (_) { /* A later snapshot will recover. */ }
      });
      updateWorkflowStream.onerror = () => {
        updateWorkflowStream?.close(); updateWorkflowStream = null;
        if (!updateWorkflowSelective && !updateRestartTimer) {
          updateRestartRevision = latestUpdateState?.current_revision;
          updateRestartDeadline = Date.now() + 15 * 60_000;
          updateRestartTimer = window.setTimeout(monitorUpdateRestart, 3000);
        }
        if (updateWorkflowActive && !updateWorkflowPollTimer) pollUpdateWorkflow();
        if (updateWorkflowActive) updateStreamRetryTimer = window.setTimeout(connectUpdateWorkflow, 10000);
      };
    };
    let localizeConfirmation=null;
    const openUpdateConfirmation = async () => {
      let maintenancePreview;
      try { maintenancePreview=await apiCall('/api/admin/maintenance/preview'); }
      catch(error) { window.say?.(()=>uiText('updateFlow.previewError',{reason:updateDiagnostic(error.message)}),true); return; }
      updateWorkflowActive = true; updateWorkflowLocked = false;
      const confirmLabel=maintenancePreview.active
        ?window.t('updateCancel.installDuringMaintenance'):uiText('Entrar em manutenção e atualizar');
      updateWorkflowContent.innerHTML = `<p>A atualização bloqueará novas operações, aguardará checkpoints seguros, criará um backup e reiniciará a plataforma. O backlog será preservado e a retomada será manual em Configurações → Manutenção. Sua sessão será encerrada.</p><p>Estratégia desta confirmação: manutenção global e reinício controlado, mesmo se os arquivos forem elegíveis para rollout seletivo.</p><p><strong><span data-console-i18n="Revisão disponível">${uiText("Revisão disponível")}</span>:</strong> <code>${escapeHtml(latestUpdateState?.available_revision || "—")}</code></p>${updateImpactMarkup(latestUpdateState?.impact, false)}${window.raijinMaintenance?.previewMarkup(maintenancePreview)||''}<div class="modal-actions"><button type="button" class="secondary" id="console-update-workflow-cancel" data-console-i18n="Cancelar"></button><button type="button" id="console-update-workflow-confirm" ${maintenancePreview.capability_ready?'':'disabled'}>${escapeHtml(confirmLabel)}</button></div>`;
      updateModal.querySelector("h2").dataset.consoleI18n = "Confirme a instalação da atualização";
      const impact=latestUpdateState?.impact;
      localizeConfirmation=()=>{
        const button=updateWorkflowContent.querySelector('#console-update-workflow-confirm');
        if(!button)return;
        applyAuthTranslations(updateModal);
        button.textContent=maintenancePreview.active?uiText('updateCancel.installDuringMaintenance'):uiText('Entrar em manutenção e atualizar');
        updateHelp(button,'confirmHelp');
        updateHelp(updateWorkflowContent.querySelector('#console-update-workflow-cancel'),'dismissHelp');
        const panel=updateWorkflowContent.querySelector('.console-update-impact');
        if(panel)panel.outerHTML=updateImpactMarkup(impact);
        const preview=updateWorkflowContent.querySelector('.maintenance-preview');
        if(preview && window.raijinMaintenance){
          const open=new Set([...preview.querySelectorAll('details[open]')].map(node=>node.dataset.maintenanceDetail));
          preview.outerHTML=window.raijinMaintenance.previewMarkup(maintenancePreview);
          for(const group of updateWorkflowContent.querySelectorAll('[data-maintenance-detail]'))
            group.open=open.has(group.dataset.maintenanceDetail);
        }
      };
      applyAuthTranslations(updateModal);
      updateHelp(updateWorkflowContent.querySelector('#console-update-workflow-confirm'),'confirmHelp');
      updateHelp(updateWorkflowContent.querySelector('#console-update-workflow-cancel'),'dismissHelp');
      if (window.openModal) window.openModal("#console-update-workflow-modal"); else updateModal.classList.remove("hidden");
      updateModal.querySelector("#console-update-workflow-cancel").addEventListener("click", () => {
        localizeConfirmation=null;
        updateWorkflowActive = false; window.closeModal?.("#console-update-workflow-modal");
      });
      updateModal.querySelector("#console-update-workflow-confirm").addEventListener("click", async event => {
        // Explicit global maintenance always takes the controlled restart path.
        localizeConfirmation=null;
        updateWorkflowSelective = false;
        const button = event.currentTarget; button.disabled = true;
        updateWorkflowLocked = true;
        updateModal.querySelector("h2").dataset.consoleI18n = "Atualização da plataforma em andamento";
        updateModal.querySelector("h2").textContent = uiText("Atualização da plataforma em andamento");
        showUpdateWorkflow({state:"VALIDATING", progress:10, message:uiText("Validando a revisão aprovada e a fila drenada.")});
        const requestId=Array.from(crypto.getRandomValues(new Uint8Array(16)),value=>value.toString(16).padStart(2,'0')).join('');
        const expectedRevision=latestUpdateState.available_revision;
        window.raijinUpdateSession?.begin({request_id:requestId,revision:expectedRevision});
        try {
          const accepted = await apiCall("/api/admin/updates/apply", {method:"POST", headers:{"content-type":"application/json"}, body:JSON.stringify({revision:expectedRevision,enter_maintenance:true,request_id:requestId})});
          void window.raijinMaintenance?.refresh();
          updateWorkflowRequestId = accepted.request_id;
          updateRestartObserved = false;
          updateReadyProbes = 0;
          updateWorkflowResumed = false;
          sessionStorage.setItem("raijin-update-request-id", updateWorkflowRequestId);
          if(!window.raijinUpdateSession?.active())connectUpdateWorkflow();
        } catch (error) {
          if(window.raijinUpdateSession?.active()){
            // Only a definitive client rejection proves the request was not
            // admitted. A lost reply/500 may follow a durable host request.
            if(error.status>=400&&error.status<500)window.raijinUpdateSession.rejectUnsent();
            else return;
          }
          updateWorkflowLocked = false;
          showUpdateWorkflow({state:"FAILED", progress:0, message:error.message});
        }
      });
    };
    document.addEventListener("keydown", event => {
      if (event.key === "Escape" && updateWorkflowLocked) {
        event.preventDefault(); event.stopImmediatePropagation();
      }
    }, true);
    const renderUpdateCheckButton = (busy, disabled) => {
      const button = query("#console-update-check");
      if (!button) return;
      button.classList.toggle("is-busy", busy);
      button.disabled = Boolean(disabled);
      button.setAttribute("aria-busy", String(Boolean(busy)));
      button.setAttribute("aria-label", uiText(busy ? "Verificando" : "Verificar atualizações"));
      button.innerHTML = `<span class="console-update-check-idle" data-console-i18n="Verificar atualizações"></span><span class="console-update-check-progress" role="status"><span data-console-i18n="Verificando"></span><span class="console-update-check-spinner" aria-hidden="true"></span></span>`;
      applyAuthTranslations(button);
      updateHelp(button,'checkHelp',button.getAttribute('aria-label'));
    };
    const waitForUpdateCheck = requestId => new Promise((resolve, reject) => {
      let stream = null, pollTimer = null, deadlineTimer = null, finished = false;
      const cleanup = () => {
        stream?.close(); clearTimeout(pollTimer); clearTimeout(deadlineTimer);
      };
      const complete = state => {
        if (finished || state.request_id !== requestId || state.pending) return;
        finished = true; cleanup(); resolve(state);
      };
      const poll = async () => {
        if (finished) return;
        try { complete(await apiCall("/api/admin/updates")); } catch (_) { /* Retry until deadline. */ }
        if (!finished) pollTimer = window.setTimeout(poll, 3000);
      };
      deadlineTimer = window.setTimeout(() => {
        if (finished) return;
        finished = true; cleanup(); reject(new Error(uiText("A verificação de atualização não respondeu em 60 segundos. Consulte o estado persistido antes de tentar novamente.")));
      }, 60000);
      if (!window.EventSource) { poll(); return; }
      stream = new EventSource("/api/admin/updates/stream");
      stream.addEventListener("update", event => {
        try { complete(JSON.parse(event.data)); } catch (_) { /* A later snapshot will recover. */ }
      });
      stream.onerror = () => { stream?.close(); stream = null; poll(); };
    });
    let activeSessionCursor='',activeSessionBack=[],activeSessionPage=null,sessionHistoryData=null;
    const sessionReasons = new Set(["expired_or_disabled","service_restart","mfa_authenticator_removed",
      "logout","password_changed","admin_update","mfa_reset","admin_revoked"]);
    const sessionAction = (row,history) => {
      if (row.revoked_at) {
        const reason = sessionReasons.has(row.revoke_reason)
          ? `<span data-console-i18n="session.${row.revoke_reason}"></span>` : escapeHtml(row.revoke_reason);
        return `<span data-console-i18n="Revogada"></span>${reason ? ' ('+reason+')' : ''}`;
      }
      // The history API only returns revoked or expired sessions, including idle expiry.
      if (history) return '<span data-console-i18n="session.expired"></span>';
      return row.is_current ? restrictedSessionAction("Revogar","Você não pode revogar a sessão atual.")
        : `<button type="button" data-session="${Number(row.id)}" data-console-i18n="Revogar"></button>`;
    };
    const sessionTable = (rows,history) => {
      const headings = ["Usuário","Última atividade","Expira em",history?"Estado":"Ação"].map(sessionHeading).join("");
      return `<table><thead><tr>${headings}</tr></thead><tbody>${rows.map(row =>
        `<tr><td data-session-name>${escapeHtml(row.username)}</td>${sessionDate(row.last_seen_at)}${sessionDate(row.expires_at)}<td>${sessionAction(row,history)}</td></tr>`
      ).join("")}</tbody></table>`;
    };
    const renderSessionPagination=()=>{
      const node=query('#console-session-pagination');node.classList.remove('hidden');
      const focused=node.contains(document.activeElement)?document.activeElement:null;
      const identity=['data-session-history-page','data-session-previous','data-session-next']
        .find(key=>focused?.hasAttribute(key));
      if(sessionTab==='history'){
        const historyPages = Math.min(10,Number(sessionHistoryData?.total_pages||1));
        node.innerHTML=historyPages>1?Array.from({length:historyPages},(_,index)=>`<button type="button" class="secondary${index+1===sessionHistoryPage?' active':''}" data-session-history-page="${index+1}" aria-current="${index+1===sessionHistoryPage?'page':'false'}">${index+1}</button>`).join(''):'';
        node.querySelectorAll('[data-session-history-page]').forEach(button=>button.onclick=()=>{
          sessionHistoryPage=Number(button.dataset.sessionHistoryPage);historySessionReader.reset();void historySessionReader.load();
        });
      }else{
        node.innerHTML=`<button type="button" class="secondary" data-session-previous aria-label="${escapeHtml(uiText('Página anterior'))}"${activeSessionBack.length?'':' disabled'}>‹</button><span> ${activeSessionBack.length+1} </span><button type="button" class="secondary" data-session-next aria-label="${escapeHtml(uiText('Próxima página'))}"${activeSessionPage?.next_cursor?'':' disabled'}>›</button>`;
        node.querySelector('[data-session-previous]').onclick=()=>{activeSessionCursor=activeSessionBack.pop()||'';activeSessionReader.reset();void activeSessionReader.load()};
        node.querySelector('[data-session-next]').onclick=()=>{activeSessionBack.push(activeSessionCursor);activeSessionCursor=activeSessionPage.next_cursor;activeSessionReader.reset();void activeSessionReader.load()};
      }
      if(identity)[...node.querySelectorAll('button:not(:disabled)')]
        .find(button=>button.getAttribute(identity)===focused.getAttribute(identity))?.focus({preventScroll:true});
    };
    const sessionResponse=data=>{
      if(!data||!Array.isArray(data.items)||data.items.length>5||!Number.isSafeInteger(data.total)||data.total<0
        ||data.has_more&&!data.next_cursor)throw Error('Resposta de sessões incompatível.');
      return data;
    };
    const renderSessionRows=(data,history)=>{
      const node=query(history?'#console-session-history':'#console-active-sessions');
      delete node.dataset.consoleI18n;
      node.innerHTML=data.items.length?sessionTable(data.items,history):`<p class="hint" data-console-i18n="${history?'Nenhuma sessão no histórico.':'Nenhuma sessão ativa.'}"></p>`;
      if(data.read_model?.availability==='STALE'){
        const note=document.createElement('p');note.className='warning';note.setAttribute('role','status');
        note.dataset.consoleI18n='Dados consolidados antigos; aguardando atualização.';node.prepend(note);
      }
      localizeSessionControls(node);
      node.querySelectorAll('[data-session]').forEach(button=>button.onclick=async()=>{
        button.disabled=true;
        try{await apiCall(`/api/admin/sessions/${button.dataset.session}/revoke`,{method:'POST'});
          activeSessionReader.reset();historySessionReader.reset();
          await (sessionTab==='history'?historySessionReader:activeSessionReader).load();
        }catch(error){sessionError(node,button,error)}
      });
      renderSessionPagination();
    };
    const activeSessionReader=window.RaijinPanelReads.create({
      path:()=>'/api/admin/sessions?active_only=true&limit=5'+(activeSessionCursor?'&after='+encodeURIComponent(activeSessionCursor):''),
      target:'#console-active-sessions',contextKey:()=>JSON.stringify([activeSessionCursor]),
      errorMessage:error=>uiText(error.message),
      asyncPreparation:true,managedRead:true,priority:2,
      prepare:sessionResponse,fingerprint:data=>[data.items,data.total,data.next_cursor,data.read_model?.availability,data.read_model?.generation],
      render:data=>{activeSessionPage=data;renderSessionRows(data,false)},
    });
    const historySessionReader=window.RaijinPanelReads.create({
      path:()=>`/api/admin/sessions/history?page=${sessionHistoryPage}&page_size=5`,
      target:'#console-session-history',contextKey:()=>JSON.stringify([sessionHistoryPage]),
      errorMessage:error=>uiText(error.message),
      asyncPreparation:true,managedRead:true,priority:2,
      prepare:sessionResponse,fingerprint:data=>[data.items,data.total,data.page,data.total_pages,data.read_model?.availability,data.read_model?.generation],
      render:data=>{sessionHistoryData=data;sessionHistoryPage=data.page;renderSessionRows(data,true)},
    });
    queryAll('[data-session-tab]').forEach(button=>button.onclick=()=>{
      sessionTab=button.dataset.sessionTab==='history'?'history':'active';
      queryAll('[data-session-tab]').forEach(item=>{const selected=item===button;item.classList.toggle('active',selected);item.setAttribute('aria-selected',String(selected))});
      query('#console-active-sessions').classList.toggle('hidden',sessionTab!=='active');
      query('#console-session-history').classList.toggle('hidden',sessionTab!=='history');renderSessionPagination();
      (sessionTab==='history'?activeSessionReader:historySessionReader).reset();
      void (sessionTab==='history'?historySessionReader:activeSessionReader).load();
    });
    document.addEventListener('raijin:update-lock',()=>{activeSessionReader.reset();historySessionReader.reset()});
    const settingsTopicModal=document.getElementById('settings-topic-modal');
    if(settingsTopicModal){
      const stopHiddenSessionReads=()=>{
        if(settingsTopicModal.classList.contains('hidden')||!settingsTopicModal.contains(query('#console-users-section'))){
          activeSessionReader.reset();historySessionReader.reset();
          usersReadEpoch++;clearPendingUsersNotice?.();clearPendingUsersNotice=null;
          render.usersPending?.controller.abort();
          render.usersPending=null;
        }
        if(settingsTopicModal.classList.contains('hidden')||!settingsTopicModal.contains(query('#console-audit-section')))
          auditReader.reset();
        if(settingsTopicModal.classList.contains('hidden')||!settingsTopicModal.contains(query('#console-general-section'))){
          authPolicyReader.reset();
          timelineReader.reset();
          networkReadEpoch++;clearPendingNetworkNotice?.();clearPendingNetworkNotice=null;
          render.networkPending?.controller.abort();render.networkPending=null;
          query('#console-web-bind').querySelectorAll('input, select, button').forEach(control=>{control.disabled=true});
        }
      };
      const visibilityObserver=new MutationObserver(stopHiddenSessionReads);
      visibilityObserver.observe(settingsTopicModal,{attributes:true,attributeFilter:['class']});
      const topicContent=document.getElementById('settings-topic-modal-content');
      if(topicContent)visibilityObserver.observe(topicContent,{childList:true});
    }
    const auditReader=window.RaijinPanelReads.create({
      path:()=>`/api/admin/auth-audit${auditQuery()}`,
      target:'#console-auth-audit',contextKey:()=>JSON.stringify([auditQuery()]),
      errorMessage:error=>uiText(error.message),
      asyncPreparation:true,managedRead:true,priority:2,
      prepare:rows=>{if(!Array.isArray(rows))throw Error('Resposta de auditoria incompatível.');return rows},
      render:audit=>{
        const panel = query('#console-auth-audit');
        delete panel.dataset.consoleI18n;
        const codeLabel = (kind,code) => {
          const key = 'authAudit.' + kind + '.' + code;
          if (!/^[A-Z0-9_]+$/.test(code) || uiText(key) === key)
            return `<span data-audit-raw>${escapeHtml(code)}</span>`;
          const label = `<span data-console-i18n="${key}">${escapeHtml(uiText(key))}</span>`;
          return kind === 'event' ? `${label} <small><code data-audit-raw>${code}</code></small>` : label;
        };
        const headings = ['Data e hora','Responsável','Evento','Resultado'];
        const rows = audit.map(row => {
          const actor = row.actor ? `<span data-audit-raw>${escapeHtml(row.actor)}</span>`
            : `<span data-console-i18n="sistema">${uiText('sistema')}</span>`;
          const target = row.event_type === "USER_CREATED" && row.target
            ? ` (<span data-audit-raw>${escapeHtml(row.target)}</span>)` : '';
          return `<tr><td data-audit-time="${escapeHtml(row.created_at)}">${localTime(row.created_at)}</td>
            <td>${actor}</td><td>${codeLabel('event',row.event_type)}${target}</td>
            <td>${codeLabel('result',row.result)}</td></tr>`;
        }).join('');
        panel.innerHTML = `<table><thead><tr>${headings.map(key =>
          `<th data-console-i18n="${key}">${uiText(key)}</th>`).join('')}</tr></thead>
          <tbody>${rows || `<tr><td colspan="4" data-console-i18n="authAudit.empty">${uiText('authAudit.empty')}</td></tr>`}</tbody></table>`;
        panel.querySelectorAll('[data-audit-raw]').forEach(node => window.raijinExplicitLocale?.(node));
      },
    });
    const authPolicyReader=window.RaijinPanelReads.create({
      path:'/api/admin/auth-settings',target:'#console-auth-policy',
      errorMessage:error=>uiText(error.message),
      contextKey:()=>'auth-policy',asyncPreparation:true,priority:2,
      prepare:data=>{
        if(!data||!Number.isInteger(data.password_history_count)||data.password_history_count<0||data.password_history_count>12)
          throw Error('Resposta de política de autenticação incompatível.');
        return data;
      },
      render:data=>{
        const field=query('#console-auth-policy').elements.password_history_count;
        field.defaultValue=data.password_history_count;
        if (!field.dataset.dirty) field.value=field.defaultValue;
      },
    });
    const timelineForm=query('#console-queue-timeline');
    const timelineReader=window.RaijinPanelReads.create({
      path:'/api/settings',target:'#console-queue-timeline',
      errorMessage:error=>uiText(error.message),
      contextKey:()=>'queue-timeline',asyncPreparation:true,priority:2,
      prepare:data=>{
        const limit=data?.queue_timeline_wave_limit??10;
        if(!Number.isInteger(limit)||limit<1||limit>500)throw Error('Limite de waves inválido.');
        return limit;
      },
      render:limit=>{
        const field=timelineForm.elements.queue_timeline_wave_limit;
        field.defaultValue=limit;
        if (!field.dataset.dirty) field.value=field.defaultValue;
      },
    });
    function adminReadNotice(selector,current){
      let node=null;
      const show=text=>{
        if(!current())return;
        const target=query(selector);if(!target)return;
        if(!node){node=document.createElement('p');node.className='hint';node.setAttribute('role','status');target.before(node)}
        node.dataset.consoleI18n=text;
        node.textContent=uiText(text);
      };
      const slow=window.setTimeout(()=>show('O carregamento está demorando; os dados serão exibidos quando disponíveis.'),120000);
      const pending=window.setTimeout(()=>show('O carregamento continua pendente; os dados serão exibidos quando disponíveis.'),300000);
      return ()=>{clearTimeout(slow);clearTimeout(pending);node?.remove()};
    }
    // Network changes recreate the endpoint and containers. Do not leave the
    // form actionable until both the current state and address catalog load.
    query('#console-web-bind').querySelectorAll('input, select, button').forEach(control=>{control.disabled=true});
    let updateReadEpoch=0,usersReadEpoch=0,networkReadEpoch=0;
    let clearPendingUpdateNotice=null,clearPendingUsersNotice=null,clearPendingNetworkNotice=null;
    const render = async () => {
      if (consoleRole !== "ADMIN") {
        queueMicrotask(() => {
          if (settingsTopicModal && !settingsTopicModal.classList.contains('hidden') &&
              settingsTopicModal.contains(query('#console-audit-section'))) void auditReader.load();
        });
        return;
      }
      const networkOnly=Boolean(render.networkOnly);render.networkOnly=false;
      // Session page changes use only their reader; no users/audit/network or
      // update-state fanout, and no second background polling loop.
      // Opening the topic moves its section and opens the modal synchronously
      // after requesting this refresh. Defer admission until that is complete.
      if(!networkOnly)queueMicrotask(()=>{
        if(!settingsTopicModal||settingsTopicModal.classList.contains('hidden'))return;
        if(settingsTopicModal.contains(query('#console-users-section'))){
          void (sessionTab==='history'?historySessionReader:activeSessionReader).load();
          startUsersRead();
        }
        if(settingsTopicModal.contains(query('#console-audit-section')))void auditReader.load();
        if(settingsTopicModal.contains(query('#console-general-section'))){
          void authPolicyReader.load();
          void timelineReader.load();
        }
      });
      // Update status has its own completion path so a slow user or network
      // settings read cannot delay the platform update controls.
      if(!networkOnly)startUpdateRead();
      function startUpdateRead(){
      if(render.updatePending){render.updatePending.queued=true;const apply=query('#console-update-apply');if(apply)apply.disabled=true;return}
      const flight={queued:false};render.updatePending=flight;
      const updateRead=++updateReadEpoch;
      if(!clearPendingUpdateNotice)clearPendingUpdateNotice=adminReadNotice('#console-update-status',()=>true);
      void apiCall('/api/admin/updates',{readTimeoutMs:0}).then(state=>{
        if(updateRead===updateReadEpoch){renderUpdateStatus(state);if(flight.queued){const apply=query('#console-update-apply');if(apply)apply.disabled=true}}
      }).catch(()=>{
        if(updateRead!==updateReadEpoch)return;
        const node=query('#console-update-status');
        render.updateError=()=>uiText('Não foi possível carregar o estado da atualização. Tente novamente.');
        if(node)node.textContent=render.updateError();
        const apply=query('#console-update-apply');
        apply.disabled=true;
        apply.classList.add('hidden');
        query('#console-update-check').classList.remove('hidden');
        renderUpdateCheckButton(updateCheckInProgress, updateCheckInProgress);
      }).finally(()=>{
        if(render.updatePending!==flight)return;
        render.updatePending=null;
        if(flight.queued){startUpdateRead();return}
        if(updateRead===updateReadEpoch){clearPendingUpdateNotice?.();clearPendingUpdateNotice=null}
      });
      }
      function startUsersRead(){
      if(render.usersPending){render.usersPending.queued=true;return}
      const flight={queued:false,controller:new AbortController()};render.usersPending=flight;
      const usersRead=++usersReadEpoch;
      if(!clearPendingUsersNotice)clearPendingUsersNotice=adminReadNotice('#console-users',()=>true);
      const readUsers=()=>window.RaijinPanelReads?.fetchLong
        ?window.RaijinPanelReads.fetchLong('/api/admin/users',{signal:flight.controller.signal,priority:2,managedRead:true})
        :apiCall('/api/admin/users',{readTimeoutMs:0,signal:flight.controller.signal});
      const usersRequest=window.RaijinPanelReads?.retryTransient
        ?window.RaijinPanelReads.retryTransient(readUsers,flight.controller.signal):readUsers();
      void usersRequest.then(users=>{
        if(usersRead!==usersReadEpoch)return;
        if(!Array.isArray(users))throw new Error('Resposta de usuários incompatível.');
        query('#console-users-read-error')?.remove();
        renderUsers(users);
      }).catch(()=>{
        if(usersRead!==usersReadEpoch)return;
        const target=query('#console-users');if(!target)return;
        let note=query('#console-users-read-error');
        if(!note){note=document.createElement('p');note.id='console-users-read-error';note.className='warning';note.setAttribute('role','status');target.before(note)}
        note.dataset.consoleI18n='Não foi possível atualizar os usuários; dados anteriores foram preservados, quando disponíveis.';
        note.textContent=uiText(note.dataset.consoleI18n);
      }).finally(()=>{
        if(render.usersPending!==flight)return;
        render.usersPending=null;
        if(flight.queued&&settingsTopicModal&&!settingsTopicModal.classList.contains('hidden')
            &&settingsTopicModal.contains(query('#console-users-section'))){startUsersRead();return}
        if(usersRead===usersReadEpoch){clearPendingUsersNotice?.();clearPendingUsersNotice=null}
      });
      }
      // The caller opens/moves the settings topic synchronously after this
      // render starts. Do not query network settings for unrelated topics.
      await Promise.resolve();
      if(!settingsTopicModal||settingsTopicModal.classList.contains('hidden')
          ||!settingsTopicModal.contains(query('#console-general-section')))return;
      if(render.networkPending){render.networkPending.queued=true;return}
      const flight={queued:false,controller:new AbortController()};render.networkPending=flight;
      const networkRead=++networkReadEpoch;
      // Previously loaded values remain visible, but cannot authorize an
      // endpoint change while the current state and address list are stale.
      query('#console-web-bind')?.querySelectorAll('input, select, button').forEach(control=>{control.disabled=true});
      if(!clearPendingNetworkNotice)clearPendingNetworkNotice=adminReadNotice('#console-web-bind-status',()=>true);
      let webBind,bindAddresses;
      try{
        const readNetwork=path=>{
          const read=()=>window.RaijinPanelReads?.fetchLong
            ?window.RaijinPanelReads.fetchLong(path,{signal:flight.controller.signal,priority:2,managedRead:path==='/api/admin/web-bind'})
            :apiCall(path,{readTimeoutMs:0,signal:flight.controller.signal});
          return window.RaijinPanelReads?.retryTransient
            ?window.RaijinPanelReads.retryTransient(read,flight.controller.signal):read();
        };
        [webBind,bindAddresses]=await Promise.all([
          readNetwork('/api/admin/web-bind'),
          readNetwork('/api/admin/web-bind/addresses'),
        ]);
      }catch(error){
        flight.controller.abort();
        if(networkRead===networkReadEpoch&&!flight.queued){
          query('#console-web-bind').querySelectorAll('input, select, button').forEach(control=>{control.disabled=true});
          const status=query('#console-web-bind-status');
          status.dataset.consoleI18n='Não foi possível consultar a configuração de rede. A alteração permanece desabilitada.';
          status.textContent=uiText(status.dataset.consoleI18n);
        }
        return;
      }finally{
        if(render.networkPending===flight){
          render.networkPending=null;
          if(flight.queued&&settingsTopicModal&&!settingsTopicModal.classList.contains('hidden')
              &&settingsTopicModal.contains(query('#console-general-section'))){render.networkOnly=true;void render().catch(()=>{})}
          else if(networkRead===networkReadEpoch){clearPendingNetworkNotice?.();clearPendingNetworkNotice=null}
        }
      }
      if(networkRead!==networkReadEpoch||flight.queued)return;
      const bindForm = query("#console-web-bind");
      latestWebBindState = webBind;
      const addresses = Array.isArray(bindAddresses.addresses) ? bindAddresses.addresses : [];
      if (!addresses.some(item => item.value === webBind.host)) addresses.push({value:webBind.host, label:webBind.host});
      bindForm.host.innerHTML = addresses.map(item => `<option value="${escapeHtml(item.value)}">${escapeHtml(item.label || item.value)}</option>`).join("");
      bindForm.host.value = webBind.host; bindForm.port.value = webBind.port; bindForm.transport.value = webBind.transport;
      bindForm.trusted_upstream_ips.value = (webBind.trusted_upstream_ips || []).join(",");
      bindForm.querySelectorAll("input, select, button").forEach(control => { control.disabled = Boolean(webBind.locked || webBind.pending); });
      delete query("#console-web-bind-status").dataset.consoleI18n;
      localizeNetwork();
      if(webBind.pending){clearTimeout(updateRefreshTimer);updateRefreshTimer=window.setTimeout(()=>render().catch(()=>{}),3000)}
      function renderUpdateStatus(updateState,languageOnly=false){
      if (!languageOnly) {
        render.updateError=null;
        render.localizeUpdate=()=>renderUpdateStatus(updateState,true);
      }
      const updatePending = Boolean(updateState.pending);
      const updateAvailable = updateState.state === "AVAILABLE" && /^[0-9a-f]{40}$/.test(updateState.available_revision || "");
      const updateMessage = {
        UNAVAILABLE: uiText("O controle de atualização do host não está disponível."),
        CURRENT: uiText("A revisão instalada está atual."),
        AVAILABLE: uiText("Uma revisão aprovada está disponível."),
        BACKING_UP: uiText("Criando backup do PostgreSQL antes da atualização."),
        DEPLOYING: uiText("Instalando a revisão aprovada."),
        RESTARTING: uiText("A plataforma será reiniciada agora; a sessão atual será encerrada."),
        VERIFYING: uiText("Reiniciando a plataforma e validando o health check local."),
        SUCCEEDED: uiText("Atualização concluída e validada pelo health check local."),
        ROLLED_BACK: uiText("A nova revisão falhou; a revisão anterior foi restaurada."),
        CANCELLED: updateCancellationMessage(updateState),
      }[updateState.state] || updateDiagnostic(updateState.message);
      if(!languageOnly)latestUpdateState = updateState;
      const resumedRequestId = !languageOnly && sessionStorage.getItem("raijin-update-request-id");
      if (resumedRequestId && updateState.request_id === resumedRequestId &&
          ["SUCCEEDED", "FAILED", "ROLLED_BACK", "REJECTED"].includes(updateState.state) && !updateState.pending) {
        sessionStorage.removeItem("raijin-update-request-id");
        updateWorkflowRequestId = resumedRequestId;
        updateWorkflowActive = true;
        updateWorkflowSelective = false;
        updateWorkflowResumed = true;
        showUpdateWorkflow(updateState);
        if (window.openModal) window.openModal("#console-update-workflow-modal");
        else updateModal.classList.remove("hidden");
      }
      const impactPreview = updateAvailable ? updateImpactMarkup(updateState.impact) : "";
      const failedUpdate = ["FAILED", "ROLLED_BACK", "REJECTED"].includes(updateState.state);
      const schemaRevision = Number.isInteger(updateState.database_schema_revision) ? `v${updateState.database_schema_revision}` : "—";
      const commitCount = Number.isInteger(Number(updateState.impact?.commit_count)) ? Number(updateState.impact.commit_count) : 0;
      const availableRevision = escapeHtml(updateState.available_revision || "—");
      const availableRevisionMarkup = updateAvailable && commitCount > 0
        ? `<span class="console-update-revision" id="console-update-commits-button" role="button" tabindex="0" data-popup-text="${escapeHtml(uiText("Ver commits desta atualização"))}" aria-label="${escapeHtml(uiText("Ver commits desta atualização"))}"><code>${availableRevision}</code><span>(${commitCount.toLocaleString(window.raijinLocale?.()||'pt-BR')})</span></span>`
        : `<code>${availableRevision}</code>`;
      const focused=languageOnly && document.activeElement?.id==='console-update-commits-button';
      query("#console-update-status").innerHTML = `<p class="console-update-revision-line"><strong>${uiText("Revisão instalada")}:</strong><code>${escapeHtml(updateState.current_revision || "—")}</code></p><p class="console-update-revision-line"><strong>${uiText("Revisão disponível")}:</strong>${availableRevisionMarkup}</p><p><strong>${uiText("Schema do banco")}:</strong> <code>${escapeHtml(schemaRevision)}</code></p><p class="${failedUpdate ? "console-update-status-error" : "hint"}"><strong>${uiText("Estado")}:</strong> ${escapeHtml(updateState.state || "UNKNOWN")} — ${escapeHtml(updateMessage)}</p>`;
      const commitTrigger = query("#console-update-commits-button");
      if(focused)commitTrigger?.focus({preventScroll:true});
      commitTrigger?.addEventListener("click", showUpdateCommits);
      commitTrigger?.addEventListener("keydown", event => {
        if (event.key !== "Enter" && event.key !== " ") return;
        event.preventDefault(); showUpdateCommits();
      });
      let failureBanner = document.querySelector("#console-update-failure-banner");
      if (failedUpdate) {
        if (!failureBanner) { failureBanner = document.createElement("div"); failureBanner.id = "console-update-failure-banner"; failureBanner.className = "console-update-failure-banner"; document.querySelector(".topbar")?.after(failureBanner); }
        failureBanner.textContent = `${uiText("Atualização da plataforma não foi concluída")}: ${updateMessage}`;
      } else failureBanner?.remove();
      query("#console-update-impact-slot").innerHTML = impactPreview;
      // A language change is not a new host observation or permission to install.
      if(languageOnly)return;
      // A request is processed by the host agent asynchronously. Keep the
      // progress indication visible through its pending state, not only while
      // the short API request that creates it is in flight.
      renderUpdateCheckButton(updateCheckInProgress, updatePending || updateCheckInProgress);
      // A persisted AVAILABLE result still describes the last check, not
      // permission to offer installation in a newly opened dialog.
      const canInstall = updateAvailable && !updatePending && Boolean(checkedRequestId)
        && checkedRequestId === updateState.request_id;
      query("#console-update-check").classList.toggle("hidden", canInstall);
      query("#console-update-apply").classList.toggle("hidden", !canInstall);
      query("#console-update-apply").disabled = !canInstall;
      clearTimeout(updateRefreshTimer);
      if ((settingsTopicModal&&!settingsTopicModal.classList.contains('hidden')
            &&settingsTopicModal.contains(query('#console-general-section'))&&latestWebBindState?.pending)
          || updatePending || ["BACKING_UP", "DEPLOYING", "VERIFYING", "ROLLING_BACK"].includes(updateState.state)) {
        updateRefreshTimer = window.setTimeout(() => render().catch(() => {}), 3000);
      }
      }
      function renderUsers(users){
      const table = query("#console-users");
      delete table.dataset.consoleI18n;
      table.innerHTML = `<table><thead><tr><th>${uiText("Ativa")}</th><th>${uiText("Usuário")}</th><th>${uiText("Último login")}</th><th>MFA</th><th>${uiText("Papel")}</th><th aria-label="${uiText("Salvar")}"></th><th>${uiText("Ação")}</th></tr></thead><tbody>${users.map(user => {
        const isCurrentUser = user.id === identity.user.id;
        const deleteReason = user.is_internal_admin ? uiText("A conta administrativa interna não pode ser excluída.")
          : isCurrentUser ? uiText("Você não pode excluir sua própria conta.") : "";
        const deleteControl = deleteReason
          ? `<button type="button" class="danger" disabled aria-label="${escapeHtml(`${uiText("Excluir")}: ${deleteReason}`)}">${uiText("Excluir")}</button>`
          : `<button type="button" class="danger" data-delete-user="${user.id}">${uiText("Excluir")}</button>`;
        const enabledLabel = isCurrentUser ? uiText("Você não pode desativar sua própria conta.")
          : user.enabled ? uiText("Conta ativa") : uiText("Conta desativada");
        const enabledControl = `<label class="console-user-enabled-switch${isCurrentUser?" is-disabled":""}"><input data-field="enabled" type="checkbox"${user.enabled?" checked":""}${isCurrentUser?" disabled":""} aria-label="${escapeHtml(enabledLabel)}"><span aria-hidden="true"></span></label>`;
        return `<tr data-user="${user.id}"><td>${enabledControl}</td>
        <td class="console-user-name"><span data-username>${escapeHtml(user.username)}</span>${user.must_change_password?`<span class="console-user-warning">${uiText("troca de senha obrigatória")}</span>`:""}</td>
        <td>${localTime(user.last_login_at)}</td>
        <td>${user.mfa_enabled ? `<button type="button" class="secondary" data-reset-mfa="${user.id}">${uiText("Redefinir MFA")}</button>` : uiText("Não configurado")}</td>
        <td><select data-field="role">${["VIEWER","OPERATOR","ADMIN"].map(role => `<option${role===user.role?" selected":""}>${role}</option>`).join("")}</select></td>
        <td><button type="button" class="secondary" data-save-user="${user.id}" disabled>${uiText("Salvar")}</button></td>
        <td><div class="console-user-actions"><button type="button" class="secondary" data-edit-user="${user.id}">${uiText("Editar")}</button><button type="button" class="secondary" data-reset-user-password="${user.id}" data-reset-user-username="${escapeHtml(user.username)}">${uiText("Trocar senha")}</button>${deleteControl}</div></td></tr>`; }).join("")}</tbody></table>`;
      queryAll("#console-users .console-user-actions").forEach(container => {
        const entries = Array.from(container.querySelectorAll("button"), control => ({
          name: control.textContent.trim(), control
        }));
        container.append(RaijinActionMenu.create(entries, uiText("Ações do usuário")));
      });
      const usersById = new Map(users.map(user => [String(user.id), user]));
      table.localizeRows = () => {
        const headers = ["Ativa","Usuário","Último login","MFA","Papel","","Ação"];
        table.querySelectorAll("th").forEach((cell,index) => {
          if (headers[index]) cell.textContent = uiText(headers[index]);
          else cell.setAttribute("aria-label",uiText("Salvar"));
        });
        table.querySelectorAll("tr[data-user]").forEach(row => {
          const user = usersById.get(row.dataset.user);
          window.raijinExplicitLocale?.(row.querySelector("[data-username]"));
          const role = row.querySelector("select");
          localizeRole(role);
          role.setAttribute("aria-label",uiText("account.role",{username:user.username}));
          row.cells[2].textContent = localTime(user.last_login_at);
          if (!user.mfa_enabled) row.cells[3].textContent = uiText("Não configurado");
          const enabled = row.querySelector("input");
          enabled.setAttribute("aria-label",uiText(enabled.disabled ? "Você não pode desativar sua própria conta."
            : enabled.checked ? "Conta ativa" : "Conta desativada"));
          for (const [selector,key] of [[".console-user-warning","troca de senha obrigatória"],
              ["[data-save-user]","Salvar"],["[data-reset-mfa]","Redefinir MFA"],
              ["[data-edit-user]","Editar"],["[data-reset-user-password]","Trocar senha"],
              [".console-user-actions button.danger","Excluir"]]) {
            const control = row.querySelector(selector);
            if (control) control.textContent = uiText(key);
          }
          const disabled = row.querySelector(".console-user-actions button.danger:disabled");
          if (disabled) disabled.setAttribute("aria-label", uiText("Excluir") + ": " +
            uiText(user.is_internal_admin ? "A conta administrativa interna não pode ser excluída." : "Você não pode excluir sua própria conta."));
          const label = uiText("Ações do usuário");
          row.querySelectorAll(".raijin-actions summary,.raijin-actions-panel").forEach(node => node.setAttribute("aria-label",label));
          const trigger = row.querySelector(".raijin-actions summary");
          if (trigger) trigger.dataset.popupText = label;
        });
      };
      table.localizeRows();
      queryAll("#console-users [data-save-user]").forEach(button => {
        const row = button.closest("tr");
        const role = row.querySelector('[data-field="role"]');
        const enabled = row.querySelector('[data-field="enabled"]');
        const user = usersById.get(button.dataset.saveUser);
        let saving = false;
        const changes = () => ({
          ...(role.value !== user.role ? {role:role.value} : {}),
          ...(!enabled.disabled && enabled.checked !== user.enabled ? {enabled:enabled.checked} : {}),
        });
        const syncSave = () => { button.disabled = saving || Object.keys(changes()).length === 0; };
        role.addEventListener("change", syncSave);
        enabled.addEventListener("change", syncSave);
        button.addEventListener("click", async () => {
          const payload = changes();
          if (saving || !Object.keys(payload).length) return;
          saving = true;
          syncSave();
          try {
            const saved = await apiCall(`/api/admin/users/${button.dataset.saveUser}`, {method:"PATCH", headers:{"content-type":"application/json"}, body:JSON.stringify(payload)});
            // Keep edits made during the request and drafts in other rows.
            if (role.value === (payload.role ?? user.role)) role.value = saved.role;
            if (enabled.checked === (payload.enabled ?? user.enabled)) enabled.checked = saved.enabled;
            Object.assign(user, saved);
            if (!enabled.disabled) enabled.setAttribute("aria-label", uiText(enabled.checked ? "Conta ativa" : "Conta desativada"));
            void (sessionTab==='history'?historySessionReader:activeSessionReader).load();
          } catch (error) {
            window.say?.(uiText(...accountError(error)), true);
          } finally {
            saving = false;
            syncSave();
          }
        });
      });
      queryAll("[data-reset-user-password]").forEach(button => button.addEventListener("click", () => {
        resetPasswordUser = {id: button.dataset.resetUserPassword, username: button.dataset.resetUserUsername};
        resetPasswordModal.querySelector("#console-reset-user-password-user").textContent = `${uiText("Usuário")}: ${resetPasswordUser.username}`;
        accountNotice(resetPasswordModal.querySelector("#console-reset-user-password-status"));
        if (window.openModal) window.openModal("#console-reset-user-password-modal");
        else resetPasswordModal.classList.remove("hidden");
        resetPasswordModal.querySelector('[name="password"]').focus();
      }));
      queryAll("[data-edit-user]").forEach(button => button.addEventListener("click", () => {
        editedUser = users.find(user => Number(user.id) === Number(button.dataset.editUser));
        if (!editedUser) return;
        const name = String(editedUser.display_name || "").trim().split(/\s+/).filter(Boolean);
        const form = editUserModal.querySelector("#console-edit-user");
        form.first_name.value = name.shift() || "";
        form.last_name.value = name.join(" ");
        form.username.value = editedUser.email || editedUser.username;
        accountNotice(editUserModal.querySelector("#console-edit-user-status"));
        if (window.openModal) window.openModal("#console-edit-user-modal");
        else editUserModal.classList.remove("hidden");
        form.first_name.focus();
      }));
      queryAll("[data-delete-user]").forEach(button => button.addEventListener("click", async () => {
        const username = usersById.get(button.dataset.deleteUser)?.username;
        if (!username) return;
        if (!window.confirm(uiText("Excluir {{username}} permanentemente? Todas as sessões, configurações de MFA e histórico de senhas deste usuário serão removidos. A auditoria será preservada.", {username}))) return;
        try {
          await apiCall(`/api/admin/users/${button.dataset.deleteUser}`, {method:"DELETE"});
          await render();
        } catch (error) { window.say?.(uiText(...accountError(error)), true); }
      }));
      queryAll("[data-reset-mfa]").forEach(button => button.addEventListener("click", async () => {
        if (!window.confirm(uiText("Redefinir MFA deste usuário encerrará suas sessões. Continuar?"))) return;
        try {
          await apiCall(`/api/admin/users/${button.dataset.resetMfa}/mfa/reset`, {method:"POST"}); await render();
        } catch (error) { window.say?.(uiText(...accountError(error)), true); }
      }));
      }
    };
    let logRead=null;
    window.raijinStopApplicationLogs=()=>{
      logRead?.controller.abort();
      clearTimeout(logRead?.timer);
      logRead=null;
    };
    const loadApplicationLogs = async (collect=null) => {
      window.raijinStopApplicationLogs();
      const request={controller:new AbortController(),timer:null};
      logRead=request;
      const {signal}=request.controller;
      const status=query("#console-log-status"),content=query("#console-log-content");
      const download=query("#console-log-download"),button=query("#console-log-collect");
      const panels=window.RaijinPanelReads;
      const done=panels?.progress?.(content,signal);
      const path="/api/admin/application-logs";
      const read=url=>panels?.fetchLong
        ?panels.fetchLong(url,{signal,priority:2})
        :apiCall(url,{signal,readTimeoutMs:0});
      const observe=async (metadataOnly,attempt)=>{
        if(signal.aborted)return;
        try{
          const state=await read(metadataOnly?path+'?include_content=false':path);
          if(signal.aborted)return;
          if(typeof state?.pending!=='boolean'){
            diagnosticMessage(status, "logsInvalidResponse");
            button.disabled=false;done?.();
            return;
          }
          if(state.pending){
            download.disabled=true;button.disabled=true;
            diagnosticMessage(status, "logsCollecting");
            request.timer=setTimeout(()=>void observe(true,attempt+1),attempt<30?1000:10000);
            return;
          }
          if(metadataOnly)return observe(false,attempt);
          const stateKey = {FAILED:"logsFailed", REJECTED:"logsRejected", UNKNOWN:"logsUnreadable"}[state.status];
          if (stateKey) diagnosticMessage(status, stateKey);
          else status.replaceChildren();
          // The initial placeholder belongs to the UI. The host output may
          // itself match a translation key and must remain byte-for-byte text.
          delete content.dataset.consoleI18n;
          window.raijinExplicitLocale?.(content);
          if (!state.content) diagnosticMessage(content, "logsEmpty");
          else if(content.firstChild?.diagnosticMessage || content.textContent!==state.content)
            content.textContent=state.content;
          download.disabled=!state.available;
        }catch(error){
          if(signal.aborted)return;
          diagnosticError(status, error);
        }
        button.disabled=false;done?.();
      };
      button.disabled=Boolean(collect);download.disabled=true;
      if(collect){
        // The host request outlives the modal and is never automatically retried.
        try{await apiCall(path,{method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify(collect)})}
        catch(error){
          if(!signal.aborted){diagnosticError(status, error);button.disabled=false;done?.()}
          return;
        }
      }
      return observe(Boolean(collect),0);
    };
    const logPeriodChanged = () => queryAll(".console-log-custom").forEach(node => node.classList.toggle("hidden", query("#console-log-period").value !== "custom"));
    query("#console-log-period").addEventListener("change", logPeriodChanged);
    query("#console-log-collect").addEventListener("click", async () => {
      const period = query("#console-log-period").value;
      const end = period === "custom" ? new Date(query("#console-log-end").value) : new Date();
      const start = period === "custom" ? new Date(query("#console-log-start").value) : new Date(end.getTime() - Number(period) * 3600_000);
      if (Number.isNaN(start.valueOf()) || Number.isNaN(end.valueOf())) { diagnosticMessage(query("#console-log-status"), "logsRange"); return; }
      await loadApplicationLogs({start_at:start.toISOString(), end_at:end.toISOString(), component:query("#console-log-component").value, level:query("#console-log-level").value});
    });
    query("#console-log-download").addEventListener("click", () => { window.location.assign("/api/admin/application-logs/download"); });
    window.raijinLoadApplicationLogs = () => {
      resetDiagnosticBundleResult();
      void refreshDiagnosticParState();
      return loadApplicationLogs();
    };
    const diagnosticStatus = query("#console-diagnostic-bundle-status"), diagnosticButton = query("#console-diagnostic-bundle"), diagnosticParForm = query("#console-diagnostic-par-form"), diagnosticParInput = query("#console-diagnostic-par"), diagnosticParPrefixInput = query("#console-diagnostic-par-prefix");
    const diagnosticMessages = new Map();
    const paintDiagnosticMessage = (node, text) => {
      const current = node.firstChild;
      if (current?.diagnosticMessage === text) current.textContent = text();
      else {
        const marker = document.createTextNode(text());
        marker.diagnosticMessage = text;
        node.replaceChildren(marker);
      }
    };
    const bindDiagnosticMessage = (node, key, values) => {
      const render = () => uiText(key, typeof values === "function" ? values() : values);
      diagnosticMessages.set(node, render);
      paintDiagnosticMessage(node, render);
    };
    const diagnosticMessage = (node, key, values) => bindDiagnosticMessage(node, "diagnosticUi." + key, values);
    const diagnosticError = (node, error) => {
      const detail = error.message || "";
      const rejection = detail.match(/^(Upload do bundle recusado pela PAR|A PAR não está válida para leitura e sobrescrita) \(HTTP (\d{3})\)$/);
      if (rejection) return bindDiagnosticMessage(node, rejection[1].startsWith("Upload")
        ? "diagnosticsPage.uploadRejected" : "diagnosticsPage.parRejected", {code:rejection[2]});
      // Never echo unknown response bodies (which may include a PAR URL).
      if (detail && window.i18next?.exists(detail)) return bindDiagnosticMessage(node, detail);
      if (error instanceof TypeError) return bindDiagnosticMessage(node, "diagnosticsPage.network");
      if (Number.isInteger(error.status)) return diagnosticMessage(node, "requestFailed", {code:error.status});
      bindDiagnosticMessage(node, "diagnosticsPage.response");
    };
    const localizeDiagnosticMessages = () => {
      for (const [node, render] of diagnosticMessages)
        if (node.firstChild?.diagnosticMessage === render) paintDiagnosticMessage(node, render);
    };
    let localizeUploadedBundle, diagnosticResultView = 0;
    let diagnosticParConfigured = null, diagnosticParRead = 0;
    const replaceParButton = query("#console-diagnostic-par-replace");
    const diagnosticActionMenu = replaceParButton.closest("details");
    const setDiagnosticParState = configured => {
      ++diagnosticParRead;
      diagnosticParConfigured = configured;
      replaceParButton.disabled = false;
      replaceParButton.dataset.consoleI18n = configured ? "diagnosticUi.replace" : "diagnosticUi.configure";
      applyAuthTranslations(replaceParButton.parentElement);
    };
    const showDiagnosticParState = () => diagnosticMessage(diagnosticStatus,
      diagnosticParConfigured === null ? "checkingPar" : diagnosticParConfigured ? "parReady" : "parAbsent");
    const refreshDiagnosticParState = async () => {
      const view = diagnosticResultView, read = ++diagnosticParRead;
      try {
        const state = await apiCall("/api/admin/diagnostic-bundle");
        if (view !== diagnosticResultView || read !== diagnosticParRead) return;
        if (typeof state?.configured !== "boolean") throw new Error(uiText("diagnosticUi.invalidResponse"));
        setDiagnosticParState(state.configured);
        if (!localizeUploadedBundle && !diagnosticButton.disabled) showDiagnosticParState();
      } catch (error) {
        if (view !== diagnosticResultView || read !== diagnosticParRead || localizeUploadedBundle || diagnosticButton.disabled) return;
        replaceParButton.disabled = true;
        diagnosticError(diagnosticStatus, error);
      }
    };
    const closeDiagnosticActions = () => { if (diagnosticActionMenu) diagnosticActionMenu.open = false; };
    diagnosticActionMenu?.addEventListener("toggle", () => {
      if (diagnosticActionMenu.open) replaceParButton.disabled = diagnosticParConfigured === null || diagnosticButton.disabled;
    });
    diagnosticActionMenu?.addEventListener("keydown", event => {
      if (event.key !== "Escape") return;
      event.stopPropagation();
      closeDiagnosticActions();
      diagnosticActionMenu.querySelector("summary").focus();
    });
    document.addEventListener("click", event => {
      if (!diagnosticActionMenu?.contains(event.target)) closeDiagnosticActions();
    });
    query("#settings-topic-modal")?.addEventListener("raijin:modal-closed", closeDiagnosticActions);
    const resetDiagnosticBundleResult = () => {
      ++diagnosticResultView;
      localizeUploadedBundle = undefined;
      closeDiagnosticActions();
      showDiagnosticParState();
    };
    const showUploadedBundle = (result, interval) => {
      const name = document.createElement("button");
      name.type = "button";
      name.className = "diagnostic-bundle-copy";
      window.raijinExplicitLocale?.(name);
      name.textContent = result.object_name;
      const heading = document.createElement("strong"), details = document.createElement("span");
      const periodLabel = document.createElement("strong"), sizeLabel = document.createElement("strong");
      const periodSummary = document.createElement("strong");
      const size = document.createElement("span");
      size.className = "diagnostic-bundle-size";
      const feedback = document.createElement("span");
      feedback.className = "diagnostic-copy-feedback";
      feedback.setAttribute("role", "status");
      let feedbackKey = "", copyAttempt = 0;
      const announce = () => { feedback.textContent = feedbackKey ? " · " + uiText(feedbackKey) : ""; };
      localizeUploadedBundle = () => {
        if (!name.isConnected) return;
        const dateTime = new Intl.DateTimeFormat(window.raijinLocale?.() || "pt-BR", {
          dateStyle: "short", timeStyle: "short",
        });
        const formatDate = value => {
          const date = new Date(value ?? NaN);
          return Number.isFinite(date.getTime()) ? dateTime.format(date) : "—";
        };
        const formatSize = value => value == null ? "—" : bytes(value);
        heading.textContent = uiText("diagnosticBundle.label") + " ";
        periodLabel.textContent = uiText("diagnosticBundle.periodLabel") + " ";
        sizeLabel.textContent = uiText("diagnosticBundle.sizeLabel") + " ";
        size.replaceChildren(sizeLabel, document.createTextNode(formatSize(result.size_bytes)));
        const hours = Math.round((new Date(interval.end_at) - new Date(interval.start_at)) / 3600_000);
        periodSummary.textContent = " (" + (hours === 1 ? uiText("1 hora") : hours === 168
          ? uiText("7 dias") : uiText("diagnosticBundle.hours", {count:hours})) + ")";
        details.replaceChildren(periodLabel, document.createTextNode(uiText("diagnosticBundle.range", {
          start: formatDate(interval.start_at), end: formatDate(interval.end_at),
        })), periodSummary, document.createTextNode(" · "), size);
        window.RaijinButtonTooltips?.set(name, {
          title: uiText("diagnosticBundle.name"), description: uiText("diagnosticBundle.copyHint"),
        });
        announce();
      };
      name.addEventListener("click", async () => {
        const attempt = ++copyAttempt;
        feedbackKey = "";
        announce();
        try {
          await navigator.clipboard.writeText(result.object_name);
          if (!name.isConnected || attempt !== copyAttempt) return;
          feedbackKey = "diagnosticBundle.copied";
        } catch {
          if (!name.isConnected || attempt !== copyAttempt) return;
          const selection = window.getSelection();
          if (selection) {
            const range = document.createRange();
            range.selectNodeContents(name);
            selection.removeAllRanges();
            selection.addRange(range);
          }
          feedbackKey = "diagnosticBundle.copyFailed";
        }
        announce();
      });
      diagnosticStatus.replaceChildren(heading, name, feedback, document.createElement("br"), details);
      localizeUploadedBundle();
    };
    const diagnosticParModal = document.createElement("section");
    diagnosticParModal.id = "console-diagnostic-par-modal";
    diagnosticParModal.className = "modal hidden";
    diagnosticParModal.setAttribute("role", "dialog");
    diagnosticParModal.setAttribute("aria-modal", "true");
    diagnosticParModal.setAttribute("aria-labelledby", "console-diagnostic-par-title");
    diagnosticParModal.innerHTML = `<div class="modal-panel console-profile-panel console-diagnostic-par-panel"><div class="modal-header"><h2 id="console-diagnostic-par-title" data-console-i18n="diagnosticUi.renewTitle"></h2><button type="button" class="secondary" data-close-diagnostic-par data-console-i18n="Fechar"></button></div><p id="console-diagnostic-par-reason" class="hint"></p></div>`;
    diagnosticParForm.classList.remove("hidden");
    diagnosticParModal.querySelector(".modal-panel").append(diagnosticParForm);
    document.body.append(diagnosticParModal);
    applyAuthTranslations(diagnosticParModal);
    const replaceParModal = document.createElement("section");
    replaceParModal.id = "console-diagnostic-par-replace-modal";
    replaceParModal.className = "modal hidden";
    replaceParModal.setAttribute("role", "dialog");
    replaceParModal.setAttribute("aria-modal", "true");
    replaceParModal.setAttribute("aria-labelledby", "console-diagnostic-par-replace-title");
    replaceParModal.innerHTML = `<div class="modal-panel console-profile-panel console-diagnostic-par-panel"><div class="modal-header"><h2 id="console-diagnostic-par-replace-title" data-console-i18n="diagnosticUi.replaceTitle"></h2></div><p data-console-i18n="diagnosticUi.replaceWarning"></p><p id="console-diagnostic-par-replace-error" class="error" role="alert"></p><div class="row console-diagnostic-par-replace-actions"><button type="button" class="secondary" data-cancel-par-replace data-console-i18n="Cancelar"></button><button type="button" data-confirm-par-replace data-console-i18n="diagnosticUi.discardPar"></button></div></div>`;
    document.body.append(replaceParModal);
    applyAuthTranslations(replaceParModal);
    let pendingDiagnosticUpload = null;
    let selectedTelemetry = [];
    const chooseTelemetry = (processes, signal) => {
      if (!processes?.some(p => p.active)) return Promise.resolve([]);
      return new Promise(resolve => {
        const dialog = document.createElement("dialog");
        dialog.id = "console-diagnostic-telemetry";
        dialog.setAttribute("aria-labelledby", "diagnostic-telemetry-title");
        dialog.setAttribute("aria-describedby", "diagnostic-telemetry-hint");
        dialog.innerHTML = `<form method="dialog">
          <h2 id="diagnostic-telemetry-title" data-console-i18n="diagnosticUi.telemetryTitle"></h2>
          <p class="hint" id="diagnostic-telemetry-hint" data-console-i18n="diagnosticUi.telemetryHint"></p>
          <div data-processes></div>
          <div class="row"><button value="continue" data-console-i18n="diagnosticUi.continue"></button></div>
        </form>`;
        const list = dialog.querySelector("[data-processes]");
        for (const process of processes) {
          const label = document.createElement("label"), box = document.createElement("input");
          box.type = "checkbox";
          box.value = process.id;
          box.checked = process.active === true;
          box.disabled = !box.checked;
          const name = document.createElement("span");
          const key = "diagnosticUi.process." + process.id;
          if (["app", "controller", "restore", "discovery", "audit", "statistics", "transfer", "runtime"].includes(process.id))
            name.dataset.consoleI18n = key;
          name.textContent = name.dataset.consoleI18n ? uiText(key) : process.name;
          label.append(box, name);
          list.append(label);
        }
        dialog.addEventListener("keydown", event => {
          if (event.key === "Escape") event.stopPropagation();
        });
        const cancel = () => dialog.close();
        signal.addEventListener("abort", cancel, {once:true});
        dialog.addEventListener("close", () => {
          signal.removeEventListener("abort", cancel);
          const selection = [...list.querySelectorAll("input:enabled:checked")].map(box => box.value);
          dialog.remove();
          resolve(dialog.returnValue === "continue" ? selection : null);
        }, {once:true});
        document.body.append(dialog);
        applyAuthTranslations(dialog);
        dialog.showModal();
      });
    };
    let forcedParReplacement = false;
    const closeReplaceParModal = () => {
      if (window.closeModal) window.closeModal("#console-diagnostic-par-replace-modal");
      else replaceParModal.classList.add("hidden");
    };
    replaceParModal.querySelector("[data-cancel-par-replace]").addEventListener("click", closeReplaceParModal);
    const closeDiagnosticParModal = () => {
      if (window.closeModal) window.closeModal("#console-diagnostic-par-modal");
      else diagnosticParModal.classList.add("hidden");
    };
    diagnosticParModal.querySelector("[data-close-diagnostic-par]").addEventListener("click", () => {
      forcedParReplacement = false;
      closeDiagnosticParModal();
    });
    const openDiagnosticParModal = reason => {
      const save = diagnosticParForm.querySelector("button[type=submit]");
      save.dataset.consoleI18n = forcedParReplacement && !pendingDiagnosticUpload
        ? "diagnosticUi.saveOnly" : "diagnosticUi.savePar";
      diagnosticParModal.querySelector("h2").dataset.consoleI18n = ["configureOnly", "configurePar", "newPar"].includes(reason)
        ? "diagnosticUi.configureTitle" : "diagnosticUi.renewTitle";
      applyAuthTranslations(diagnosticParModal);
      diagnosticMessage(diagnosticParModal.querySelector("#console-diagnostic-par-reason"), reason);
      if (window.openModal) window.openModal("#console-diagnostic-par-modal");
      else diagnosticParModal.classList.remove("hidden");
      diagnosticParInput.focus();
    };
    replaceParButton.addEventListener("click", () => {
      closeDiagnosticActions();
      if (diagnosticParConfigured === null || diagnosticButton.disabled) return;
      pendingDiagnosticUpload = null;
      if (!diagnosticParConfigured) {
        forcedParReplacement = true;
        openDiagnosticParModal("configureOnly");
        return;
      }
      replaceParModal.querySelector("#console-diagnostic-par-replace-error").textContent = "";
      if (window.openModal) window.openModal("#console-diagnostic-par-replace-modal");
      else replaceParModal.classList.remove("hidden");
    });
    replaceParModal.querySelector("[data-confirm-par-replace]").addEventListener("click", async event => {
      const confirmButton = event.currentTarget;
      confirmButton.disabled = true;
      try {
        await apiCall("/api/admin/diagnostic-bundle/par?confirm=true", {method:"DELETE"});
        setDiagnosticParState(false);
        forcedParReplacement = true;
        closeReplaceParModal();
        diagnosticParInput.value = "";
        diagnosticParPrefixInput.value = "";
        diagnosticMessage(diagnosticStatus, "parRemoved");
        openDiagnosticParModal("newPar");
      } catch (error) {
        diagnosticError(replaceParModal.querySelector("#console-diagnostic-par-replace-error"), error);
      } finally { confirmButton.disabled = false; }
    });
    const parMustBeRenewed = error => error.status === 428 ||
      ((error.status === 422 || error.status === 502) && /\bPAR\b/i.test(error.message));
    const uploadDiagnosticBundle = async ({interval, view}) => {
      if (view === diagnosticResultView) diagnosticMessage(diagnosticStatus, "uploading");
      try {
        const result = await apiCall("/api/admin/diagnostic-bundle", {method:"POST", headers:{"content-type":"application/json"}, body:JSON.stringify({
          ...interval,client_context:window.raijinDiagnosticContext?.snapshot()||[]})});
        if (view === diagnosticResultView) showUploadedBundle(result, interval);
        pendingDiagnosticUpload = null;
        closeDiagnosticParModal();
      } catch (error) {
        if (view === diagnosticResultView) diagnosticError(diagnosticStatus, error);
        if (parMustBeRenewed(error)) openDiagnosticParModal("renewPar");
        else if (error.status === 409) pendingDiagnosticUpload = null;
        throw error;
      }
    };
    const requestDiagnosticBundle = async () => {
      diagnosticButton.disabled = true;
      pendingDiagnosticUpload = null;
      const view = diagnosticResultView;
      try {
        const hours = Number(query("#console-diagnostic-period").value);
        const end = new Date(), start = new Date(end.getTime() - hours * 3600_000);
        const interval = {start_at:start.toISOString(), end_at:end.toISOString()};
        diagnosticMessage(diagnosticStatus, hours === 168 ? "collectingDays" : hours === 1 ? "collectingHour" : "collectingHours", () => ({
          count: new Intl.NumberFormat(window.raijinLocale?.()).format(hours === 168 ? 7 : hours),
        }));
        await apiCall("/api/admin/application-logs", {method:"POST", headers:{"content-type":"application/json"}, body:JSON.stringify({...interval, component:"all", level:"all", full_export:true})});
        for (;;) {
          await new Promise(resolve => window.setTimeout(resolve, 2000));
          const state = await apiCall("/api/admin/application-logs?bundle=true&include_content=false");
          if (state.pending) continue;
          if (state.status !== "SUCCEEDED" || !state.full_export || state.truncated || new Date(state.from).getTime() !== start.getTime() || new Date(state.until).getTime() !== end.getTime()) {
            if (view === diagnosticResultView)
              diagnosticMessage(diagnosticStatus, state.full_export ? "collectionFailed" : "collectorUnsupported");
            return;
          }
          break;
        }
        pendingDiagnosticUpload = {interval:{...interval, telemetry_processes:selectedTelemetry}, view};
        await uploadDiagnosticBundle(pendingDiagnosticUpload);
      } catch (error) {
        if (view === diagnosticResultView) diagnosticError(diagnosticStatus, error);
      } finally { diagnosticButton.disabled = false; }
    };
    diagnosticButton.addEventListener("click", async () => {
      if (diagnosticButton.disabled) return;
      diagnosticButton.disabled = true;
      pendingDiagnosticUpload = null;
      forcedParReplacement = false;
      const modal = document.querySelector("#settings-topic-modal");
      const controller = new AbortController();
      const {signal} = controller;
      const cancel = () => {
        controller.abort();
        diagnosticButton.disabled = false;
      };
      modal?.addEventListener("raijin:modal-closed", cancel, {once:true});
      const done = window.RaijinPanelReads?.progress?.(diagnosticStatus, signal);
      try {
        const state = await apiCall("/api/admin/diagnostic-bundle", {signal});
        if (signal.aborted) return;
        if (typeof state?.configured !== "boolean") { diagnosticMessage(diagnosticStatus, "invalidResponse"); return; }
        setDiagnosticParState(state.configured);
        done?.();
        const choice = await chooseTelemetry(state.telemetry_processes, signal);
        if (signal.aborted || choice === null) return;
        selectedTelemetry = choice;
        // Closing only cancels the precheck. A submitted collection owns
        // its button and must continue through upload without a second POST.
        modal?.removeEventListener("raijin:modal-closed", cancel);
        if (!state.configured) { openDiagnosticParModal("configurePar"); return; }
        await requestDiagnosticBundle();
      } catch (error) {
        if (!signal.aborted) diagnosticError(diagnosticStatus, error);
      } finally {
        modal?.removeEventListener("raijin:modal-closed", cancel);
        done?.();
        if (!signal.aborted) diagnosticButton.disabled = false;
      }
    });
    diagnosticParForm.addEventListener("submit", async event => {
      event.preventDefault();
      const submit = diagnosticParForm.querySelector("button[type=submit]"); submit.disabled = true;
      try {
        await apiCall("/api/admin/diagnostic-bundle/par", {method:"PUT", headers:{"content-type":"application/json"}, body:JSON.stringify({par_url:diagnosticParInput.value,prefix:diagnosticParPrefixInput.value})});
        setDiagnosticParState(true);
        diagnosticParInput.value = "";
        diagnosticParPrefixInput.value = "";
        closeDiagnosticParModal();
        if (pendingDiagnosticUpload) await uploadDiagnosticBundle(pendingDiagnosticUpload);
        else if (forcedParReplacement) showDiagnosticParState();
        else await requestDiagnosticBundle();
        forcedParReplacement = false;
      } catch (error) {
        diagnosticError(diagnosticStatus, error);
        if (!diagnosticParModal.classList.contains("hidden")) diagnosticError(diagnosticParModal.querySelector("#console-diagnostic-par-reason"), error);
        else if (parMustBeRenewed(error)) openDiagnosticParModal("renewPar");
        else if (error.status === 409) await requestDiagnosticBundle();
      }
      finally { submit.disabled = false; }
    });
    createUserModal.querySelector("#console-create-user").addEventListener("submit", async event => {
      event.preventDefault(); const form = event.currentTarget;
      const result = createUserModal.querySelector("#console-create-user-result");
      const submit = form.querySelector("button");
      submit.disabled = true;
      accountNotice(createStatus);
      let created;
      try {
        created = await apiCall("/api/admin/users", {method:"POST", headers:{"content-type":"application/json"}, body:JSON.stringify({first_name:form.first_name.value, last_name:form.last_name.value, username:form.username.value, role:form.role.value})});
      } catch (error) {
        accountNotice(createStatus, ...accountError(error));
        return;
      } finally { submit.disabled = false; }
      form.classList.add("hidden");
      result.innerHTML = `<p class="ok"><strong data-console-i18n="Usuário adicionado."></strong></p><p data-console-i18n="Senha temporária — entregue-a ao usuário de forma segura; ela será exibida somente agora."></p><code class="console-temporary-password" data-console-i18n-aria-label="account.credential"></code><p><button type="button" class="secondary" data-close-created-user data-console-i18n="Fechar"></button></p>`;
      const password = result.querySelector("code");
      window.raijinExplicitLocale?.(password);
      password.textContent = created.temporary_password || "—";
      applyAuthTranslations(result);
      result.classList.remove("hidden");
      result.querySelector("[data-close-created-user]").addEventListener("click", closeCreateUserModal);
      await render();
    });
    resetPasswordModal.querySelector("#console-reset-user-password").addEventListener("submit", async event => {
      event.preventDefault();
      const form = event.currentTarget;
      const status = resetPasswordModal.querySelector("#console-reset-user-password-status");
      if (!resetPasswordUser) return;
      if (form.password.value !== form.confirmation.value) {
        status.className = "status error";
        accountNotice(status,"As senhas não coincidem.");
        form.confirmation.focus();
        return;
      }
      const submit = form.querySelector('[type="submit"]');
      submit.disabled = true;
      try {
        await apiCall(`/api/admin/users/${resetPasswordUser.id}`, {method:"PATCH", headers:{"content-type":"application/json"}, body:JSON.stringify({password:form.password.value})});
        closeResetPasswordModal();
        await render();
      } catch (error) {
        status.className = "status error";
        accountNotice(status,...accountError(error));
      } finally { submit.disabled = false; }
    });
    editUserModal.querySelector("#console-edit-user").addEventListener("submit", async event => {
      event.preventDefault();
      const form = event.currentTarget;
      const status = editUserModal.querySelector("#console-edit-user-status");
      if (!editedUser) return;
      const submit = form.querySelector('[type="submit"]');
      submit.disabled = true;
      try {
        await apiCall(`/api/admin/users/${editedUser.id}`, {method:"PATCH", headers:{"content-type":"application/json"}, body:JSON.stringify({first_name:form.first_name.value, last_name:form.last_name.value})});
        closeEditUserModal();
        await render();
      } catch (error) {
        status.className = "status error";
        accountNotice(status,...accountError(error));
      } finally { submit.disabled = false; }
    });
    const bindNumericSetting = (form,reader,path,success) => {
      const field=form.querySelector('input');
      const button=form.querySelector('button');
      const notice=form.querySelector('[role=status]');
      field.addEventListener('input',()=>{
        field.dataset.dirty='true';
        accountNotice(notice);
      });
      field.addEventListener('invalid',event=>{
        event.preventDefault();
        accountNotice(notice,'settingsAdmin.range',{min:field.min,max:field.max});
        field.focus();
      });
      form.addEventListener('submit',async event=>{
        event.preventDefault();
        if (button.disabled) return;
        reader.reset();
        button.disabled=field.disabled=true;
        accountNotice(notice);
        const value=Number(field.value);
        try {
          const saved=await apiCall(path,{method:'PUT',headers:{'content-type':'application/json'},
            body:JSON.stringify({[field.name]:value})});
          if (saved?.[field.name] !== value) throw Error();
          field.defaultValue=String(value);
          delete field.dataset.dirty;
          accountNotice(notice,success);
        } catch (error) {
          accountNotice(notice,...(window.raijinAuthError?.(error.message) || ['settingsAdmin.failed']));
        } finally { button.disabled=field.disabled=false; }
      });
    };
    bindNumericSetting(timelineForm,timelineReader,'/api/admin/queue-timeline','Limite salvo.');
    bindNumericSetting(query('#console-auth-policy'),authPolicyReader,'/api/admin/auth-settings','settingsAdmin.saved');
    query("#console-web-bind").addEventListener("submit", async event => {
      event.preventDefault(); const form = event.currentTarget;
      const trusted_upstream_ips = form.trusted_upstream_ips.value.split(",").map(value => value.trim()).filter(Boolean);
      showWebBindConfirmation({host:form.host.value, port:Number(form.port.value), transport:form.transport.value, trusted_upstream_ips});
    });
    const installedNotes = query("#console-installed-notes-template")?.content.querySelector("#console-installed-notes");
    function updateHints(){
      if(installedNotes)updateHelp(installedNotes,'notesHelp',Array.from(installedNotes.querySelectorAll('span'),s=>s.textContent).join(' '));
      updateHelp(query('#console-update-apply'),'applyHelp');
      updateHelp(query('[data-close-update-commits]'),'closeNotes');
    }
    if (installedNotes) {
      applyAuthTranslations(installedNotes);
      installedNotes.addEventListener("click", () => void showReleaseNotes());
    }
    updateHints();
    query("#console-update-section").addEventListener("raijin:update-section-closed", () => {
      updateDialogEpoch++;
      checkedRequestId = null;
      const apply = query("#console-update-apply");
      apply.disabled = true;
      apply.classList.add("hidden");
      query("#console-update-check").classList.remove("hidden");
    });
    query("#console-update-check").addEventListener("click", async () => {
      if (updateCheckInProgress) return;
      const epoch = updateDialogEpoch;
      checkedRequestId = null;
      updateCheckInProgress = true;
      renderUpdateCheckButton(true, true);
      try {
        const accepted = await apiCall("/api/admin/updates/check", {method:"POST"});
        const result = await waitForUpdateCheck(accepted.request_id);
        if (epoch === updateDialogEpoch && result.state === "AVAILABLE") checkedRequestId = accepted.request_id;
        await render();
        updateCheckInProgress = false;
        renderUpdateCheckButton(false, Boolean(latestUpdateState?.pending));
      } catch (error) {
        updateCheckInProgress = false;
        renderUpdateCheckButton(false, Boolean(latestUpdateState?.pending));
        if (epoch === updateDialogEpoch) {
          render.updateError=()=>updateDiagnostic(error.message);
          query("#console-update-status").textContent=render.updateError();
        }
      }
    });
    query("#console-update-apply").addEventListener("click", async () => {
      if (!latestUpdateState?.available_revision) return;
      openUpdateConfirmation();
    });
    query("#console-audit-filter").addEventListener("submit", event => {
      event.preventDefault();
      if (applyAuditFilters()) void auditReader.load();
    });
    document.addEventListener("raijin:language-changed", () => {
      applyAuthTranslations(card);
      const auditSection = query("#console-audit-section");
      const generalSection = query("#console-general-section");
      if (settingsTopicModal?.contains(generalSection)) {
        applyAuthTranslations(generalSection);
        const title = query('#settings-topic-modal-title');
        if (title) title.textContent = generalSection.querySelector('h2').textContent;
      }
      localizeNetwork();
      applyAuthTranslations(webBindWorkflowModal);
      localizeBindStep?.();
      auditSection.querySelectorAll('[data-audit-time]').forEach(node => {
        node.textContent = localTime(node.dataset.auditTime);
      });
      if (settingsTopicModal?.contains(auditSection)) {
        applyAuthTranslations(auditSection);
        const title = query('#settings-topic-modal-title');
        if (title) title.textContent = auditSection.querySelector('h2').textContent;
      }
      for (const modal of [createUserModal,editUserModal,resetPasswordModal]) applyAuthTranslations(modal);
      localizeRole(createUserModal.querySelector('[name="role"]'));
      for (const [node,args] of notices) accountNotice(node,...args);
      if (resetPasswordUser) resetPasswordModal.querySelector("#console-reset-user-password-user").textContent =
        `${uiText("Usuário")}: ${resetPasswordUser.username}`;
      const usersSection = query("#console-users-section");
      if (usersSection) {
        applyAuthTranslations(usersSection);
        query("#console-users").localizeRows?.();
      }
      if (installedNotes) applyAuthTranslations(installedNotes);
      const updates=query('#console-update-section');
      if(updates)applyAuthTranslations(updates);
      if(settingsTopicModal?.contains(updates)){
        const title=query('#settings-topic-modal-title');
        if(title)title.textContent=updates.querySelector('h2').textContent;
      }
      render.localizeUpdate?.();
      if(render.updateError)query('#console-update-status').textContent=render.updateError();
      const check=query('#console-update-check');
      if(check)renderUpdateCheckButton(updateCheckInProgress,check.disabled);
      applyAuthTranslations(updateCommitsModal);
      updateHints();
      if(!updateCommitsModal.classList.contains('hidden'))renderUpdateCommits();
      localizeNotes();
      localizeConfirmation?.();
      const applicationLogs = query("#console-application-logs-section");
      if (applicationLogs) applyAuthTranslations(applicationLogs);
      if (settingsTopicModal?.contains(applicationLogs)) {
        const title = query('#settings-topic-modal-title');
        if (title) title.textContent = applicationLogs.querySelector('h2').textContent;
      }
      localizeUploadedBundle?.();
      applyAuthTranslations(diagnosticParModal);
      applyAuthTranslations(replaceParModal);
      const telemetryDialog = query("#console-diagnostic-telemetry");
      if (telemetryDialog) applyAuthTranslations(telemetryDialog);
      localizeDiagnosticMessages();
      if (workflowSnapshot && !updateModal.classList.contains("hidden") && updateModal.querySelector(".console-update-workflow-steps")) showUpdateWorkflow(workflowSnapshot,true);
      if(window.raijinUpdateSession?.active() || settingsTopicModal?.contains(auditSection)
        || settingsTopicModal?.contains(generalSection) || settingsTopicModal?.contains(applicationLogs))return;
      if (usersSection && settingsTopicModal?.contains(usersSection)) {
        localizeSessionControls(query("#console-active-sessions"));
        localizeSessionControls(query("#console-session-history"));
        if (activeSessionPage || sessionHistoryData) renderSessionPagination();
        return;
      }
    });
    document.addEventListener("raijin:open-auth-audit", event => {
      const form = query("#console-audit-filter");
      if (!form) return;
      const key = event.detail?.alertKey || "";
      form.elements.actor.value = "";
      form.elements.result.value = key === "auth-bootstrap" ? "SUCCEEDED"
        : key.startsWith("auth-summary-") ? "" : "DENIED";
      form.elements.event_type.value = key === "auth-lockout" ? "LOGIN_RATE_LIMITED"
        : key === "auth-bootstrap" ? "BOOTSTRAP_ADMIN_CREATED" : "";
      applyAuditFilters();
      window.openSettingsSection?.("console-audit-section");
    });
    // Settings now live in independent modals. Expose a refresh hook so a
    // topic opened after authentication always receives current values,
    // instead of depending on the retired Settings view lifecycle.
    window.raijinRefreshAdminSettings = render;
    await render();
  }
  queueMicrotask(install);
})();
