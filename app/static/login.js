(() => {
  if(window.raijinUpdateSession?.active())return;
  const destination=(()=>{
    const query=new URLSearchParams(location.search),kinds=query.getAll('export'),scopes=query.getAll('scope_id');
    if ([...query.keys()].length === 1 && query.getAll('diagnostics').length === 1 && query.get('diagnostics') === '1') return '/diagnostics';
    const known=['source-report','source-inventory','project-inventory','wave-manifest','tasks','events'];
    if([...query.keys()].length!==2||kinds.length!==1||scopes.length!==1||!known.includes(kinds[0]))return '/';
    const kind=kinds[0],scope=scopes[0];
    if(!/^(0|[1-9][0-9]{0,18})$/.test(scope)||BigInt(scope)>9223372036854775807n
      ||(['tasks','events'].includes(kind)?scope!=='0':scope==='0'))return '/';
    return `/?export=${kind}&scope_id=${scope}`;
  })();
  const form = document.getElementById("login");
  const picker = document.getElementById("login-language");
  const tr = key => window.t('login.' + key);
  const message = () => document.getElementById("message");
  let notice = [];
  const showMessage = (...args) => {
    notice = args;
    message().textContent = args.length ? window.t(...args) : "";
  };
  const showError = (error, fallback) => {
    if (error.message === "login-service-unavailable") return showMessage("authError.unavailable");
    if (error.message === "password-mismatch") return showMessage("authError.mismatch");
    showMessage(...window.raijinAuthError(error.message, fallback));
  };
  let csrf = "";
  let changingPassword = false;
  let mfaChallenge = "";
  let mfaEnrollment = false;
  const passwordControl = name => `<label><span data-login="${name === "password" ? "newPassword" : "confirm"}"></span><span class="password-control"><input name="${name}" type="password" autocomplete="new-password" minlength="14" required><button type="button" class="password-visibility-toggle" aria-pressed="false"><span class="password-eye" aria-hidden="true"></span></button></span></label>`;
  const installPasswordVisibilityControls = () => {
    form.querySelectorAll(".password-visibility-toggle").forEach(button => {
      const input = button.closest(".password-control").querySelector("input");
      const update = () => {
        const visible = input.type === "text";
        const title = tr(visible ? "hide" : "show");
        button.setAttribute("aria-pressed", String(visible));
        button.setAttribute("aria-label", title);
        window.RaijinButtonTooltips.set(button, {title, description:tr(visible ? "hideHelp" : "showHelp")});
      };
      button.onclick = () => { input.type = input.type === "password" ? "text" : "password"; update(); input.focus(); };
      update();
    });
  };
  const translateForm = () => {
    document.title = tr("title");
    picker.value = window.raijinLocale() === "en-US" ? "en" : "pt";
    picker.setAttribute("aria-label", tr("language"));
    document.querySelectorAll(".card [data-login]").forEach(node => { node.textContent = tr(node.dataset.login); });
    const qr = form.querySelector(".mfa-qr");
    if (qr) qr.alt = tr("qr");
    installPasswordVisibilityControls();
    showMessage(...notice);
  };
  document.addEventListener("raijin:language-changed", translateForm);
  picker.addEventListener("change", () => window.setLanguage(picker.value));
  form.addEventListener("invalid", event => {
    event.preventDefault();
    const field = form.querySelector(":invalid");
    if (field !== event.target) return;
    field.focus();
    if (field.validity.valueMissing) showMessage("login.required");
    else if (field.validity.tooShort) showMessage("authError.length", {amount:field.minLength});
    else showMessage("authError.code");
  }, true);
  const responseError = async response => {
    let detail = "";
    try { detail = (await response.json()).detail; } catch (_) { /* use the localized fallback */ }
    throw new Error(typeof detail === "string" ? detail : "");
  };
  const rememberCsrf = value => { csrf = value || ""; sessionStorage.setItem("raijin_csrf", csrf); };
  const step = (intro, fields, actions) => {
    document.getElementById("login-instructions").dataset.login = intro;
    form.innerHTML = fields + '<p id="message" role="alert"></p>' + actions;
    notice = [];
    translateForm();
  };
  const codeField = '<label><span data-login="code"></span><input name="code" inputmode="numeric" autocomplete="one-time-code" pattern="[0-9]{6}" maxlength="6" required autofocus></label>';
  const showChangePassword = () => {
    changingPassword = true;
    step("change", passwordControl("password") + passwordControl("confirmation"),
      '<button type="submit" data-login="changeAction"></button>');
  };
  const showMfa = () => step("verify", codeField, '<button type="submit" data-login="verifyAction"></button>');
  const showMfaRecommendation = () => {
    changingPassword = false; mfaChallenge = ""; mfaEnrollment = false;
    step("recommend", '<p data-login="recommendHelp"></p>',
      '<button type="button" id="mfa-enroll-now" data-login="setup"></button><button type="button" id="mfa-skip" class="secondary" data-login="skip"></button>');
    form.querySelector("#mfa-skip").addEventListener("click", () => location.assign(destination));
    form.querySelector("#mfa-enroll-now").addEventListener("click", startMfaEnrollment);
  };
  const startMfaEnrollment = async () => {
    const button = form.querySelector("#mfa-enroll-now");
    button.disabled = true;
    showMessage();
    try {
      const response = await fetch("/api/auth/mfa/enrollment", {method:"POST", headers:{"x-raijin-csrf-token":csrf}});
      if (!response.ok) await responseError(response);
      const data = await response.json(); mfaEnrollment = true;
      step("scan", '<label><span data-login="setupKey"></span><input name="mfa_secret" readonly></label><img class="mfa-qr">' + codeField,
        '<button type="submit" data-login="activate"></button><button type="button" id="mfa-enroll-skip" class="secondary" data-login="skip"></button>');
      form.elements.mfa_secret.value = data.secret;
      form.querySelector(".mfa-qr").src = data.qr_code_url + "?v=" + Date.now();
      form.querySelector("#mfa-enroll-skip").addEventListener("click", () => location.assign(destination));
    } catch (error) {
      showError(error, "setup");
    } finally { button.disabled = false; }
  };
  const showRecoveryCodes = codes => {
    mfaEnrollment = false;
    step("recovery", '<code class="recovery-codes"></code>', '<button type="button" id="mfa-complete" data-login="continue"></button>');
    form.querySelector(".recovery-codes").textContent = codes.join("  ");
    form.querySelector("#mfa-complete").addEventListener("click", () => location.assign(destination));
  };
  const waitForLoginApi = async () => {
    const deadline = Date.now() + 30000;
    while (Date.now() < deadline) {
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 3000);
      try {
        const response = await fetch("/api/auth/me", {cache:"no-store", signal:controller.signal});
        if (response.status === 401 || response.ok) return true;
      } catch (_) { /* The web API is still restarting. */ }
      finally { clearTimeout(timeout); }
      await new Promise(resolve => setTimeout(resolve, 2000));
    }
    return false;
  };
  const finishLogin = payload => {
    if (payload.mfa_required) { mfaChallenge = payload.challenge_token; showMfa(); return; }
    rememberCsrf(payload.csrf_token);
    if (payload.must_change_password || payload.user?.must_change_password) showChangePassword();
    else if (payload.mfa_enrollment_recommended) showMfaRecommendation();
    else location.assign(destination);
  };
  form.addEventListener("submit", async event => {
    event.preventDefault(); event.stopImmediatePropagation();
    const button = form.querySelector('button[type="submit"]'); button.disabled = true; showMessage();
    try {
      if (changingPassword) {
        if (form.password.value !== form.confirmation.value) throw new Error("password-mismatch");
        const response = await fetch("/api/auth/password", {method: "POST", headers: {"content-type": "application/json", "x-raijin-csrf-token": csrf}, body: JSON.stringify({new_password: form.password.value})});
        if (!response.ok) await responseError(response);
        const payload = await response.json(); rememberCsrf(payload.csrf_token);
        if (payload.mfa_enrollment_recommended) showMfaRecommendation(); else location.assign(destination);
        return;
      }
      if (mfaChallenge) {
        const response = await fetch("/api/auth/mfa/verify", {method:"POST", headers:{"content-type":"application/json"}, body:JSON.stringify({challenge_token:mfaChallenge, code:form.code.value})});
        if (!response.ok) await responseError(response);
        const payload = await response.json(); rememberCsrf(payload.csrf_token); location.assign(destination); return;
      }
      if (mfaEnrollment) {
        const response = await fetch("/api/auth/mfa/enrollment/confirm", {method:"POST", headers:{"content-type":"application/json", "x-raijin-csrf-token":csrf}, body:JSON.stringify({code:form.code.value})});
        if (!response.ok) await responseError(response);
        showRecoveryCodes((await response.json()).recovery_codes); return;
      }
      const credentials = JSON.stringify({username: form.username.value, password: form.password.value});
      const sendLogin = () => fetch("/api/auth/login", {
        method: "POST", headers: {"content-type": "application/json"}, body: credentials,
      });
      let response;
      try {
        response = await sendLogin();
      } catch (_) {
        showMessage("login.restart");
        const ready = await waitForLoginApi();
        if (!ready) throw new Error("login-service-unavailable");
        // A lost response may still have created a valid session. Avoid a
        // second credential submission when the first one actually succeeded.
        let currentSession;
        try { currentSession = await fetch("/api/auth/me", {cache:"no-store"}); }
        catch (_) { throw new Error("login-service-unavailable"); }
        if (currentSession.ok) { finishLogin(await currentSession.json()); return; }
        if (currentSession.status !== 401) throw new Error("login-service-unavailable");
        showMessage("login.available");
        try { response = await sendLogin(); }
        catch (_) { throw new Error("login-service-unavailable"); }
      }
      if (!response.ok) await responseError(response);
      finishLogin(await response.json());
    } catch (error) {
      showError(error, changingPassword ? "password" : mfaChallenge || mfaEnrollment ? "verify" : "signIn");
    }
    finally { button.disabled = false; }
  }, true);
  translateForm();
  (async () => {
    try {
      const response = await fetch("/api/auth/me", {cache: "no-store"});
      if (!response.ok) return;
      const payload = await response.json(); if (!payload.enabled) return;
      rememberCsrf(payload.csrf_token); if (payload.user?.must_change_password) showChangePassword(); else if (payload.mfa_enrollment_recommended) showMfaRecommendation(); else location.assign(destination);
    } catch (_) { /* The login page remains usable while the API starts. */ }
  })();
})();
