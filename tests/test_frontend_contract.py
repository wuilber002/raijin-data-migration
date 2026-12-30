import json
from pathlib import Path
import re


ROOT = Path(__file__).resolve().parents[1]


def check_copy(key, portuguese=""):
    translations = [
        json.loads((ROOT / f"app/static/locales/{locale}.json").read_text(encoding="utf-8"))[key]
        for locale in ("en-US", "pt-BR")
    ]
    assert all(text.strip() for text in translations)
    assert portuguese in translations[1]
    placeholders = [sorted(re.findall(r"{{[^}]+}}", text)) for text in translations]
    assert placeholders[0] == placeholders[1]


def test_tiering_probe_confirmation_describes_connection_wide_scope():
    page = (ROOT / 'app/static/index.html').read_text(encoding='utf-8')
    assert "message:tierCopy('confirm',{cost:tierCost(view.probe.request_cost)" in page
    dialog = json.loads((ROOT / 'app/static/locales/pt-BR.json').read_text())['tierProbe.confirm']
    check_copy('tierProbe.confirm', '{{cost}}')
    assert 'todas as regiões desta conexão' in dialog
    assert 'não apenas a região exibida neste quadro' in dialog
    assert 'rota regional válida' in dialog
    assert 'pode gerar cobranças' in dialog


def test_permission_retry_targets_an_individual_probe_and_certification_requires_confirmation():
    page = (ROOT / 'app/static/index.html').read_text(encoding='utf-8')
    handler = page.split("const button=event.target.closest?.('[data-permission-retry]')", 1)[1]
    handler = handler.split("function loadCurrentAwsPermissionReport", 1)[0]
    assert '/aws-permission-probes' in handler
    assert '/aws-permission-batches' not in handler
    start=page.index("    document.addEventListener('click',async event=>{const button=event.target.closest?.('[data-connection-restore-test]')")
    certification=page[start:page.index('    awsPermissionsButton.onclick=',start)]
    check_copy('restoreCertificationUI.confirmBody', 'Pode haver custo AWS')
    assert certification.index('await confirmLocalizedAction(') < certification.index('await api(')
    assert 'new_attempt:newAttempt' in certification


def test_permission_unknown_summary_does_not_claim_a_single_cause():
    page = (ROOT / 'app/static/index.html').read_text(encoding='utf-8')
    summary = next(line for line in page.splitlines() if 'const openAwsPermissionReportWithValidationTimes=' in line)
    assert 'sem confirmação' in summary
    assert 'sem objeto seguro para teste' not in summary


def test_permission_report_scope_change_warning_includes_connection_changes():
    page = (ROOT / 'app/static/index.html').read_text(encoding='utf-8')
    assert 'configuração local de conexões, sources, prefixos, regiões ou roles mudou' in page
    assert 'Esta evidência não confirma o acesso atual' in page


def test_wave_configuration_cancel_discards_local_draft_and_fences_late_previews():
    page = (ROOT / 'app/static/index.html').read_text()
    script = (ROOT / 'app/static/wave-configurations.js').read_text()
    assert 'id="wave-configurations-cancel"' in page
    assert 'closeModal(\'#wave-configurations-modal\')">Cancelar</button>' in page
    assert 'function resetDraft({dynamicAccepted=false}={})' in script
    assert "resetDraft({dynamicAccepted:match[2]==='dynamic'})" in script
    assert "if(!dynamicAccepted&&typeof cancelDynamicWatch==='function')cancelDynamicWatch()" in script
    assert "prioritizedWaveImportContent=''" in script and "importPipelineContent=''" in script
    assert 'controller.abort()' in script
    assert 'window.raijinWaveDraft=Object.freeze' in script
    assert "window.raijinWaveDraft?.capture('import-pipeline-file')" in page
    assert 'const content=await file.text();if((draft&&!draft.current())' in page
    assert 'const originalCloseModal=closeModal' in script


def test_wave_configuration_edit_announces_pending_save_and_separate_reload_phase():
    page = (ROOT / 'app/static/index.html').read_text()
    script = (ROOT / 'app/static/wave-configurations.js').read_text()
    assert 'id="wave-configuration-save-status"' in page
    assert 'aria-live="polite" aria-atomic="true"' in page
    assert "button.textContent='Salvando…'" in script
    assert "form.setAttribute('aria-busy','true')" in script
    assert 'setTimeout(slow,10000)' in script
    assert "button.textContent='Atualizando lista…'" in script
    assert 'Não foi possível confirmar o salvamento' in script
    assert 'clearTimeout(timer);saving=false' in script


def test_buttons_use_shared_tooltip_component_instead_of_browser_and_css_duplicates():
    page = (ROOT / 'app/static/index.html').read_text()
    component = (ROOT / 'app/static/button-tooltips.js').read_text()
    styles = (ROOT / 'app/static/button-tooltips.css').read_text()
    assert 'src="/static/button-tooltips.js"' in page
    assert 'href="/static/button-tooltips.css"' in page
    assert "window.RaijinButtonTooltips?.manages(help.closest('button'))" in page
    assert "tooltip.className='waves-action-tooltip hidden'" not in page
    assert "window.RaijinButtonTooltips = Object.freeze" in component
    assert "title.textContent = data.title" in component
    assert "body.textContent = data.description" in component
    assert "button.setAttribute('title','')" in component
    assert '.raijin-button-tooltip.is-danger' in styles
    assert 'button.raijin-button-help::after' in styles


def test_persistent_notification_center_filters_durable_events_and_links_evidence():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/notification-center.js").read_text(encoding="utf-8")
    assert 'id="notification-center"' in page
    assert 'src="/static/notification-center.js"' in page
    for marker in ("notification-center-severity", "notification-center-period",
                   "notification-center-list", "notification-center-more"):
        assert marker in page
    assert "new URLSearchParams({limit: String(pageSize), severity: selectedSeverity, since_hours: selectedPeriod})" in script
    assert "params.set('project_id', projectId)" not in script
    assert 'globalRead: true' in script
    assert "params.set('before_at', previousCursor.created_at)" in script
    assert "request !== requestNumber" in script
    assert "report(Number(button.dataset.waveId))" in script
    assert "return selectSource()" in script


def test_inventory_read_is_cancelled_when_context_or_modal_changes():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "function cancelInventoryRead(){inventoryRequestController?.abort()" in page
    assert "document.addEventListener('raijin:source-changed',cancelInventoryRead)" in page
    assert "document.addEventListener('raijin:project-changed',cancelInventoryRead)" in page
    assert "function closeDiscoveredObjectsModal(){inventoryRequestController?.abort()" in page
    assert "RaijinPanelReads.fetchLong(path,{signal:controller.signal,priority:2,managedRead:true})" in page
    assert "include_total:'false'" in page
    assert "if(error.name==='AbortError')return" in page
    assert "sourceId!==String(selectedSource||'')" in page
    assert "projectId!==String(window.raijinSelectedProjectId||'')" in page


def test_abortable_reads_do_not_share_a_cached_promise():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "const cacheableRead=isRead&&!options.signal" in page
    assert "if(cacheableRead){const cached=apiReadCache.get(requestPath)" in page
    assert "if(cacheableRead)apiReadCache.set(requestPath,cacheEntry)" in page
    assert "const conditionalRead=isRead&&" in page


def test_source_selector_distinguishes_timeout_from_empty_inventory_and_retries():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "sourceListState==='error'?'Não foi possível carregar as sources" in page
    assert "sourceListState==='loading'?'Carregando sources…'" in page
    assert "function scheduleSourceListRetry()" in page
    assert "if(sourceListRetryTimer)return" in page
    assert "if(document.hidden){scheduleSourceListRetry();return}" in page
    assert "sourceListState='ready'" in page
    assert "if(sourceListState!=='ready'&&!sources.length){renderSourceCombobox();return}" in page
    assert "await loadRuntime();await loadSources({waitForSource:false,loadSelected:migrationsVisible});" in page
    assert "const settingsWork=Promise.all([loadSettings(),loadOciBuckets(),loadAwsConnections()])" in page
    assert "refreshAll().catch(error=>say(`Carregamento inicial:" in page


def test_inventory_reuses_conditional_get_and_skips_unchanged_render():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "const apiConditionalCache=new Map()" in page
    assert "headers.set('If-None-Match',conditional.etag)" in page
    assert "if(r.status===304)" in page
    assert "while(apiConditionalCache.size>8)" in page
    assert "if(d===inventoryRenderedData&&path===inventoryRenderedPath)return" in page
    assert "inventoryRenderedData=null;inventoryRenderedPath=''" in page


def test_inventory_filters_use_bounded_keyset_query_and_explain_archive_observation():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    for field in ("inventory-prefix", "inventory-storage-class", "inventory-state",
                  "inventory-archive-status", "inventory-min-size", "inventory-max-size"):
        assert f'id="{field}"' in page
    assert "new URLSearchParams({limit:String(pageSize),include_total:'false',search,prefix:" in page
    assert "if(inventoryCursor){query.set('after_key'" in page
    assert "x.storage_class==='INTELLIGENT_TIERING'?(window.uiText?.('Não observado')||'Não observado'):'—'" in page


def test_wave_list_discards_responses_from_an_obsolete_source_or_view():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "function cancelWaveListRead(){waveListRequestController?.abort()" in page
    assert "document.addEventListener('raijin:source-changed',cancelWaveListRead)" in page
    assert "document.addEventListener('raijin:project-changed',cancelWaveListRead)" in page
    load = page.split('async function loadWaves(){', 1)[1].split('const path=', 1)[0]
    assert load.index('cancelWaveListRead();') < load.index("if(!$('#view-migrations').classList.contains('active'))return false;") < load.index('const controller=new AbortController()')
    assert page.index('src="/static/console-pipeline-history.js"') < page.index('<script>refreshAll().catch(')
    compact = re.sub(r"\s+", "", page)
    assert "rows=awaitwindow.RaijinPanelReads.fetchLong(totalsPath,{signal:controller.signal,managedRead:true,visible:current,onMeasuredRead:mark=>{totalsDisplayed=mark}})" in compact
    assert "!$('#view-migrations').classList.contains('active')" in page


def test_wave_list_reuses_etag_and_skips_duplicate_decoration():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert r"\/api\/sources\/\d+\/(?:inventory\?|waves(?:\?|$))" in page
    assert "renderKey===waveRenderedKey&&panel.dataset.fullReadKey===renderKey&&waveRenderedRows" in page
    assert "rows.length===waveRenderedRows.length&&rows.every((row,i)=>row===waveRenderedRows[i])){totalsDisplayed?.();return false}" in page
    assert "waveRenderedRows=rows;waveRenderedKey=renderKey" in page
    assert "if(!changed||!selectedSource)return changed" in page
    assert page.count("if(!changed)return changed") >= 2


def test_wave_report_renders_persisted_operational_timeline():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "function renderWaveTimeline(reportData)" in page
    assert "waveTimelineCopy('hint')" in page
    check_copy("waveTimelineUI.hint", "Somente marcos persistidos recebem data")
    assert "registerWaveReportCopy(root,()=>painters.forEach(paint=>paint()))" in page
    assert "renderWaveTimeline(data);renderWaveReportOverall(data)" in page


def test_observability_links_repeated_failures_to_stable_task_evidence():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    component = (ROOT / 'app/static/console-observability-details.js').read_text(encoding='utf-8')
    assert "data.tasks?.repeated_failures" in page
    assert "showObservabilityDetails('repeated_failures')" in page
    assert '/api/task-details/${taskId}' in component
    assert 'task(row.task_id,selection)' in component
    assert 'showObservabilityDetailsWithTaskLinks' not in page
    assert 'src="/static/console-observability-details.js"' in page


def test_archive_probe_shows_candidate_total_and_bounded_eta_only_when_available():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "copy('initialCandidates',{count:fmt(j.target_objects)})" in page
    check_copy('discoveryQueue.initialCandidates', '0 de {{count}} candidato(s) iniciais')
    assert "j.estimated_seconds_remaining!=null" in page
    assert "copy('eta',{duration:duration(Number(j.estimated_seconds_remaining))}),copy('etaHelp')" in page
    check_copy('discoveryQueue.eta', 'Até ~{{duration}} para varredura completa')
    check_copy('discoveryQueue.etaHelp', 'a pesquisa pode terminar antes')


def test_source_summary_marks_old_or_incomplete_inventory_without_blocking_work():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "summary.discovery?.inventory_health" in page
    for state in ('INCOMPLETE','OLD','FAILED_REDISCOVERY','UPDATING','IN_PROGRESS','UNKNOWN'):
        check_copy('migrationSource.'+state)
        check_copy('migrationSource.'+state+'Hint')
    check_copy('migrationSource.OLD', 'Inventário antigo · {{days}}d')
    assert "if(String(selectedSource||'')!==sourceId||String(window.raijinSelectedProjectId||'')!==projectId)return" in page


def test_archive_probe_displays_price_only_when_regional_rate_is_available():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "requestCost.full_scan_estimate_usd" in page
    check_copy('tierProbe.unknownCost', 'tarifa S3 GET/HEAD ausente')
    check_copy('tierProbe.cost', 'sem retries; pode terminar antes')
    assert "tierCost(probe.request_cost)" in page
    assert "tierCost(view.probe.request_cost)" in page


def test_raijin_uses_the_shared_operational_card_contract():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    shell = (ROOT / "app/static/operational-shell.js").read_text(encoding="utf-8")
    styles = (ROOT / "app/static/operational-shell.css").read_text(encoding="utf-8")
    assert "window.OperationalShell?.enhanceCards()" in page
    assert "createCard" in shell and "enhanceCards" in shell
    assert "selector='.metric,.service,.worker-status'" in shell
    assert "observer.observe(scope,{subtree:true,childList:true})" in shell
    assert "attributes:true" not in shell
    assert "--ops-card-neutral" in styles
    assert ".operational-card-title" in styles
    assert ".operational-card-info" in styles
    assert "inferKind" in shell
    assert 'data-card-kind="number"' in styles
    assert 'data-card-kind="status"' in styles


def test_dashboard_bootstrap_script_has_no_known_parser_breaks():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "startClock(target,{locale:window.raijinLocale?.()||'pt-BR'})" in page
    assert "startClock(target,{locale:window.raijinLocale?.()||'pt-BR'}" not in page.replace(
        "startClock(target,{locale:window.raijinLocale?.()||'pt-BR'})", ""
    )
    assert "<script>\n  (()=>{\n<script>" not in page
    assert "standardizeWaveDeepAuditButtons" not in page
    assert "renameDeepAuditButtons();" in page


def test_flight_board_clips_each_phase_to_the_visible_timeline_window():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "visibleStart=Math.max(start,phaseStart)" in page
    assert "visibleEnd=Math.min(end,phaseEnd)" in page
    assert "if(visibleEnd<=visibleStart)return ''" in page
    assert "((visibleEnd-visibleStart)/range)*100" in page


def test_project_closure_package_exposes_preview_gates_revisions_and_downloads():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="migration-project-closure"' in page
    assert 'id="project-closure-modal"' in page
    assert "openProjectClosureModal()" in page
    assert "/closure-preview" in page and "/closure-preview.pdf" in page
    assert "/closure-reports" in page
    assert "accepted_exception_codes" not in page
    assert "project-closure-warning" not in page
    assert "Custo estimado" not in page[page.index("function closeProjectClosureModal"):page.index("// The project is the navigation context")]
    assert "A auditoria profunda é opcional e não altera os gates" in page
    assert "project-closure-content{flex:1 1 auto;min-height:0;overflow-y:auto" in page
    assert "Motivo da nova revisão" in page
    assert "Resultado final" in page and "documento oficial consolidado do projeto" in page


def test_language_selector_is_available_in_the_top_banner():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="language-selector"' not in page
    assert page.index('id="language-trigger"') < page.index('id="view-dashboard"')
    assert 'id="set-multipart-part-size"' in page
    assert 'id="aws-connection"' in page
    assert 'id="aws-connection-secret"' in page


def test_dynamic_restore_slot_ceiling_is_visible_and_persisted_from_settings():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="set-dynamic-restore-max-slots"' in page
    assert "dynamic_restore_max_slots:Math.round(Number($('#set-dynamic-restore-max-slots').value))" in page
    assert "Raikou starts with two restore slots" in page


def test_translation_catalog_covers_multipart_dynamic_feedback_and_restore_queue():
    catalog = (ROOT / "app/static/locales/en-US.json").read_text(encoding="utf-8")
    for phrase in ("Multipart upload", "OCI destination validated", "Missing example:", "Interface language", "Batch job:", "Next attempt:"):
        assert phrase in catalog
    assert "node.nodeType === Node.TEXT_NODE" in (ROOT / "app/static/i18n.js").read_text(encoding="utf-8")


def test_about_page_text_and_presence_count_are_internationalized():
    import json

    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    i18n = (ROOT / "app/static/i18n.js").read_text(encoding="utf-8")
    catalog = json.loads((ROOT / "app/static/locales/en-US.json").read_text(encoding="utf-8"))
    for phrase in (
        "Presença anônima na console", "Console ativa", "Consoles ativas", "Princípios da plataforma",
    ):
        assert phrase in page
        assert phrase in catalog
    assert "window.uiText?.(count===1?'Console ativa':'Consoles ativas')" in page
    attributes = i18n.split('const localizedAttributes = [', 1)[1].split('];', 1)[0]
    for name in ('placeholder', 'title', 'aria-label', 'data-help', 'data-popup-text', 'alt'):
        assert repr(name) in attributes
    assert "localizedAttributes.map(name => '[' + name + ']')" in i18n


def test_language_picker_lives_in_the_banner_and_shows_the_selected_flag_only():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    catalog = (ROOT / "app/static/i18n.js").read_text(encoding="utf-8")
    assert 'id="language-trigger"' in page
    assert 'id="language-menu-options"' in page
    assert 'country-flag br' in page
    assert 'country-flag us' in page
    assert 'id="language-selector"' not in page
    assert "const syncLanguagePicker" in catalog
    assert "window.toggleLanguageMenu" in catalog
    assert ".language-menu-options.hidden{display:none}" in page


def test_i18next_uses_versioned_local_catalogs_with_a_portuguese_fallback():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    catalog = (ROOT / "app/static/i18n.js").read_text(encoding="utf-8")
    assert 'src="/static/vendor/i18next-26.0.0.min.js"' in page
    assert 'src="/static/vendor/i18next-http-backend-3.0.2.min.js"' in page
    assert "window.i18next.use(window.i18nextHttpBackend).init" in catalog
    assert "loadPath: '/static/locales/{{lng}}.json'" in catalog
    assert "fallbackLng: 'pt-BR'" in catalog
    assert "keySeparator: false, nsSeparator: false" in catalog
    assert "window.t = (key, values)" in catalog
    assert (ROOT / "app/static/locales/pt-BR.json").exists()
    assert (ROOT / "app/static/locales/en-US.json").exists()


def test_opening_one_banner_menu_closes_the_other_banner_menus():
    i18n = (ROOT / "app/static/i18n.js").read_text(encoding="utf-8")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    console = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "window.closeRaijinMenus" in i18n
    assert "#language-menu-options" in i18n
    assert "#settings-menu-options" in i18n
    assert ".console-user-menu-panel" in i18n
    assert "window.closeRaijinMenus?.(menu)" in page
    assert "window.closeRaijinMenus?.(userMenuPanel)" in console


def test_i18next_catalogs_have_portuguese_fallbacks_for_every_english_message():
    import json

    en_catalog = json.loads((ROOT / "app/static/locales/en-US.json").read_text(encoding="utf-8"))
    pt_catalog = json.loads((ROOT / "app/static/locales/pt-BR.json").read_text(encoding="utf-8"))
    english_message_keys = {key for key, value in en_catalog.items() if isinstance(value, str)}
    assert english_message_keys <= set(pt_catalog)
    assert all(isinstance(pt_catalog[key], str) and pt_catalog[key] for key in english_message_keys)


def test_console_auth_menu_and_profile_use_the_shared_translation_catalog():
    import json

    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    english = json.loads((ROOT / "app/static/locales/en-US.json").read_text(encoding="utf-8"))
    for phrase in (
        "Menu do usuário", "Ações do usuário", "Meu perfil", "Sair",
        "Atualize somente seus próprios dados. O usuário é gerenciado pelo administrador.",
        "Histórico de reutilização de senha", "Auditoria recente de autenticação",
    ):
        assert phrase in script
        assert phrase in english
    assert "raijin:language-changed" in script
    assert "window.raijinLocale?.() || \"pt-BR\"" in script
    assert "await window.raijinI18nReady" in script
    assert "applyAuthTranslations(profileModal)" in script
    assert 'data-console-i18n="Meu perfil"' in script
    assert 'name="first_name"' in script
    assert 'name="last_name"' in script
    assert 'name="username" disabled aria-disabled="true"' in script


def test_console_dynamic_texts_have_catalog_entries():
    import json

    import re

    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    catalog = json.loads((ROOT / "app/static/locales/en-US.json").read_text(encoding="utf-8"))
    phrases = set()
    for pattern in (r'uiText\("([^"]+)"\s*[,)]', r'data-console-i18n="([^"]+)"'):
        phrases.update(re.findall(pattern, script))
    # Resolve only the known finite templates. Unknown expressions
    # remain in phrases and must still fail the catalog check.
    reasons = re.search(r'const sessionReasons = new Set\((\[.*?\])\)', script, re.S)
    variants = {
        '${key}': ['Usuário', 'Papel', 'Última atividade', 'Expira em', 'Ação', 'Estado',
                   'Data e hora', 'Responsável', 'Evento', 'Resultado'],
        '${label}': ['Revogar', 'Desativar'],
        "${history?'Nenhuma sessão no histórico.':'Nenhuma sessão ativa.'}": [
            'Nenhuma sessão no histórico.', 'Nenhuma sessão ativa.'],
        'session.${row.revoke_reason}': ['session.' + reason for reason in json.loads(reasons[1])],
    }
    pt = json.loads((ROOT / "app/static/locales/pt-BR.json").read_text(encoding="utf-8"))
    for template, keys in variants.items():
        phrases.remove(template)
        phrases.update(keys)
        assert not set(keys).difference(pt)
    phrases.update('diagnosticUi.' + key for key in re.findall(r'diagnosticMessage\([^,]+, "([^"]+)"', script))
    assert not {phrase for phrase in phrases if phrase not in catalog}


def test_console_security_and_log_messages_use_catalog_entries():
    import json

    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    catalog = json.loads((ROOT / "app/static/locales/en-US.json").read_text(encoding="utf-8"))
    for phrase in (
        "O bootstrap da autenticação administrativa requer intervenção no host.",
        "{{count}} origem(ns) está(ão) temporariamente bloqueada(s) por tentativas de login.",
        "{{count}} tentativa(s) de login negada(s) nos últimos {{minutes}} minutos.",
        "{{count}} tentativa(s) de acesso à console negada(s) nos últimos {{minutes}} minutos.",
        "{{count}} sessão(ões) autenticada(s)",
        "Sessões autenticadas são visíveis somente para administradores. A contagem de heartbeat da console continua anônima.",
    ):
        assert phrase in script
        assert phrase in catalog
    for key in ('logsCollecting', 'logsEmpty', 'logsRange'):
        assert f'"{key}"' in script
        check_copy('diagnosticUi.' + key)


def test_settings_menu_texts_have_catalog_entries():
    import json

    catalog = json.loads((ROOT / "app/static/locales/en-US.json").read_text(encoding="utf-8"))
    for phrase in (
        "Usuários", "Gerenciamento e sessões", "Auditoria", "Auditoria recente de autenticação",
        "Operacional", "Configuração operacional", "Geral", "Acesso e endpoint da console",
        "AWS", "Conexões e prontidão", "OCI", "Inventário de buckets OCI",
        "Atualização", "Atualizações da plataforma", "Logs", "Visualizar e baixar logs",
    ):
        assert phrase in catalog


def test_console_audit_labels_the_target_user_for_user_created_events():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert 'row.event_type === "USER_CREATED" && row.target' in script
    assert 'data-audit-raw>${escapeHtml(row.target)}' in script


def test_console_audit_covers_backend_event_codes_in_both_locales():
    import json
    import re

    source = (ROOT / "app/main.py").read_text(encoding="utf-8")
    events = set(re.findall(r"""auth_audit\(session, ["']([A-Z_0-9]+)["']""", source))
    for module in ('express_authorization', 'express_dispatch_control'):
        code = (ROOT / f"app/{module}.py").read_text(encoding="utf-8")
        for line in code.splitlines():
            if line.strip().startswith("event = "):
                events.update(re.findall(r"""["'](EXPRESS_[A-Z_]+)["']""", line))
    assert {'LOGIN_SUCCEEDED', 'EXPRESS_PREPARATION_RESUMED', 'EXPRESS_DISPATCH_REVOKED'} <= events
    for lang in ('pt-BR','en-US'):
        catalog = json.loads((ROOT / f"app/static/locales/{lang}.json").read_text(encoding="utf-8"))
        assert not {event for event in events if not catalog.get('authAudit.event.' + event)}


def test_update_check_keeps_a_stable_busy_indicator_until_the_host_finishes():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "updateCheckInProgress" in script
    assert 'data-console-i18n="Verificando"' in script
    assert "await waitForUpdateCheck(accepted.request_id)" in script
    assert "console-update-check-progress" in page
    assert "console-update-check-spinner" in page


def test_console_update_uses_a_blocking_raijin_workflow_modal_not_browser_confirm():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id = "console-update-workflow-modal"' in script
    assert "openUpdateConfirmation" in script
    assert "pollUpdateWorkflow" in script
    assert 'apiCall("/api/auth/logout", {method:"POST"})' in script
    assert "console-update-workflow-progress" in page
    assert "console-update-workflow-steps" in page
    assert "DRAINING:1" in script
    assert "RECONNECTING:4" in script
    assert 'state:"RECONNECTING", progress:90' in script


def test_installed_notes_precede_close_only_in_update_header():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    header = page.split('id="settings-topic-modal-title">', 1)[1].split('id="settings-topic-modal-content"', 1)[0]
    assert 'id="console-installed-notes"' not in header
    assert '<template id="console-installed-notes-template">' in page
    assert 'id="console-installed-notes"' not in script
    assert "if(sectionId==='console-update-section')modal.querySelector('.settings-header-actions').prepend(" in page
    assert 'installedNotes.addEventListener("click", () => void showReleaseNotes())' in script
    assert 'console-release-notes-open' not in script


def test_console_displays_host_authored_update_impact_before_installation():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    update_agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    assert "updateImpactMarkup" in script
    assert "latestUpdateState?.impact" in script
    assert "updateState.impact" in script
    assert "const impactPreview = updateAvailable ? updateImpactMarkup(updateState.impact) : \"\"" in script
    assert 'id="console-update-impact-slot"' in script
    assert 'class="console-update-summary"' in script
    assert 'class="row console-update-actions"' in script
    assert "console-update-impact-files" not in script
    assert "console-update-layout" in (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "WEB_UI_ONLY" in update_agent
    assert '"installation_strategy": "WEB_ONLY_ROLLING"' in update_agent
    assert 'else "CONTROLLER_ONLY_ROLLING" if controller_only_candidate' in update_agent
    assert "apply_web_only_update" in update_agent
    assert "apply_controller_only_update" in update_agent
    assert "apply_isolated_worker_update" in update_agent
    assert "RAIJIN_RUNTIME_COMPONENT=web" in update_agent
    assert "RAIJIN_RUNTIME_COMPONENT=controller" in update_agent
    assert "RAIJIN_RUNTIME_COMPONENT=\"$component\"" in update_agent
    assert "all_paths = subprocess.check_output" in update_agent
    assert "runtime_paths = [path for path in all_paths if not validation(path)]" in update_agent
    assert "all(web_ui(path) for path in runtime_paths)" in update_agent
    assert "all(web_ui(path) or validation(path) for path in all_paths)" in update_agent
    assert "Esta atualização trocará somente a interface web" in script
    assert "Esta atualização trocará somente o controller" in script
    assert "Esta atualização trocará somente o worker de transferência" in script


def test_controller_rollout_has_isolated_entrypoint_and_heartbeat_contract():
    controller = (ROOT / "app/controller_worker.py").read_text(encoding="utf-8")
    runtime = (ROOT / "scripts/start-runtime.sh").read_text(encoding="utf-8")
    assert 'ROLE = "raikou-shin"' in controller
    assert "write_heartbeat(state=\"READY\")" in controller
    assert 'RAIJIN_COMPONENT_HEARTBEAT_FILE=/run/platform-status/${worker_role}.json' in runtime
    assert "controller) worker_roles=(raikou-shin)" in runtime


def test_worker_components_have_isolated_entrypoint_and_heartbeats():
    worker = (ROOT / "app/component_worker.py").read_text(encoding="utf-8")
    runtime = (ROOT / "scripts/start-runtime.sh").read_text(encoding="utf-8")
    assert 'SUPPORTED_ROLES = frozenset({"raikou-sei", "raikou-ko", "raikou-kai", "raiju"})' in worker
    assert "write_heartbeat(state=\"READY\")" in worker
    assert '"capabilities": (["INTELLIGENT_TIERING_ARCHIVE_PROBE"] if ROLE == "raikou-ko" else [])' in worker
    assert "app.component_worker" in runtime
    assert 'RAIJIN_COMPONENT_HEARTBEAT_FILE=/run/platform-status/${worker_role}.json' in runtime
    for module in ("restore_worker", "discovery_worker", "audit_worker", "transfer_worker"):
        entrypoint = (ROOT / f"app/{module}.py").read_text(encoding="utf-8")
        assert "from app.component_worker import main" in entrypoint
        assert f"app.{module}" in runtime


def test_selective_worker_rollout_requires_a_ready_heartbeat_not_only_a_file():
    launcher = (ROOT / "scripts/start-runtime.sh").read_text(encoding="utf-8")
    assert "worker_heartbeat_ready()" in launcher
    assert 'from app.update_readiness import heartbeat_ready' in launcher
    proof=(ROOT / 'app/update_readiness.py').read_text()
    assert "value.get('state') == 'READY'" in proof
    assert "value.get('revision') == revision" in proof
    assert 'worker_heartbeat_ready "$runtime_root/${worker_role}.json" "$worker_role"' in launcher
    assert '[[ "$worker_role" == raikou-shin ]] && ready_attempts=300' in launcher


def test_restore_execution_isolated_from_generic_worker_loop():
    execution = (ROOT / "app/restore_execution.py").read_text(encoding="utf-8")
    entrypoint = (ROOT / "app/restore_worker.py").read_text(encoding="utf-8")
    update_agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    assert "def run_once(role: str = ROLE)" in execution
    assert "claim_task(session, settings.task_lease_seconds, allowed_task_kinds)" in execution
    assert "main(run_once)" in entrypoint
    assert 'app/restore_execution.py' in update_agent


def test_discovery_execution_isolated_from_generic_worker_loop():
    execution = (ROOT / "app/discovery_execution.py").read_text(encoding="utf-8")
    entrypoint = (ROOT / "app/discovery_worker.py").read_text(encoding="utf-8")
    update_agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    assert "def run_once(role: str = ROLE)" in execution
    assert "claim_discovery_job(session, settings.task_lease_seconds)" in execution
    assert "main(run_once)" in entrypoint
    assert 'app/discovery_execution.py' in update_agent


def test_audit_execution_isolated_from_generic_worker_loop():
    execution = (ROOT / "app/audit_execution.py").read_text(encoding="utf-8")
    entrypoint = (ROOT / "app/audit_worker.py").read_text(encoding="utf-8")
    update_agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    assert "with task_lease_heartbeat(task.id, settings.task_lease_seconds)" in execution
    assert "verify_wave(session, task)" in execution
    assert "main(run_once)" in entrypoint
    assert 'app/audit_execution.py' in update_agent


def test_transfer_execution_isolated_from_generic_worker_loop():
    execution = (ROOT / "app/transfer_execution.py").read_text(encoding="utf-8")
    entrypoint = (ROOT / "app/transfer_worker.py").read_text(encoding="utf-8")
    update_agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    assert "reconcile_completed_continuous_item_leases" in execution
    assert "transfer_continuous(session, task, settings)" in execution
    assert "main(run_once)" in entrypoint
    assert 'app/transfer_execution.py' in update_agent


def test_discovery_rollout_probe_is_isolated_to_its_worker_entrypoint():
    execution = (ROOT / "app/discovery_execution.py").read_text(encoding="utf-8")
    update_agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    assert 'ROLLOUT_PROBE = "phase2-discovery-1"' in execution
    assert 'app/discovery_execution.py' in update_agent


def test_audit_rollout_probe_is_isolated_to_its_worker_entrypoint():
    execution = (ROOT / "app/audit_execution.py").read_text(encoding="utf-8")
    update_agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    assert 'ROLLOUT_PROBE = "phase2-audit-rollback-recovered-1"' in execution
    assert 'app/audit_execution.py' in update_agent


def test_selective_rollback_probe_is_removed_after_recovery():
    execution = (ROOT / "app/audit_execution.py").read_text(encoding="utf-8")
    assert 'ROLLOUT_PROBE = "phase2-audit-rollback-recovered-1"' in execution
    assert "SELECTIVE_ROLLBACK_PROBE" not in execution


def test_transfer_rollout_probe_is_isolated_to_its_worker_entrypoint():
    execution = (ROOT / "app/transfer_execution.py").read_text(encoding="utf-8")
    update_agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    assert 'ROLLOUT_PROBE = "phase2-transfer-1"' in execution
    assert 'app/transfer_execution.py' in update_agent


def test_update_agent_requires_expand_only_database_manifest():
    agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "required_database_revision" in agent
    assert 'mode == "EXPAND_ONLY"' in agent
    assert "apply_database_migration" in agent
    assert 'if ! build_release_image "$available"; then' in agent
    assert 'if ! apply_database_migration "$available"; then' in agent
    assert "PYTHONPATH=/app python3 scripts/migrate-production.py" in agent
    assert '"database_schema_revision"' in agent
    assert 'Schema do banco' in script
    assert 'required_database_schema_revision' in agent
    assert 'Schema exigido' in script
    assert 'required == contract' in agent
    assert '"$current" -ge "$required"' in agent


def test_update_rejection_identifies_active_discovery_and_transfer_queues():
    agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    assert "runtime_drain_status()" in agent
    assert "fila de transferências:" in agent
    assert "fila de discovery:" in agent
    assert "transfer_queue_items" in agent
    assert "discovery_jobs" in agent
    assert "Atualização rejeitada: a fila não está drenada" in agent


def test_update_accepts_preserved_queue_only_when_global_drain_is_idle():
    agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    gate = agent.split("runtime_is_quiescent_for_update() {", 1)[1].split("\n}", 1)[0]
    assert "continuous_transfer_drain_requested" in gate
    assert "state = 'LEASED'" in gate
    assert "tasks where state in ('READY','RUNNING')" in gate
    assert "discovery_jobs where state in ('READY','RUNNING')" in gate
    assert "'RESTORE_DRAINING','TRANSFERRING'" in gate
    assert "'TRANSFER_DRAINING'" not in gate
    assert '[[ "$quiescent" == t ]]' in gate
    assert agent.count("! runtime_is_quiescent_for_update && ! runtime_is_drained") == 3


def test_selective_update_keeps_console_session_active_in_final_modal():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "updateWorkflowSelective" in script
    assert "Atualização seletiva concluída. Sua sessão permaneceu ativa." in script
    assert '"CONTROLLER_ONLY_ROLLING"' in script


def test_update_check_waits_for_host_agent_result_before_clearing_spinner():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "state.request_id !== requestId || state.pending" in script
    assert "await waitForUpdateCheck(accepted.request_id)" in script
    assert "updateCheckInProgress = false" in script
    assert "window.setTimeout(resolve, 500)" not in script


def test_update_state_keeps_request_processing_file_visible_to_console():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert 'processing_file = request_file.with_name(f"{request_file.name}.processing")' in main
    assert "request_file.exists() or processing_file.exists()" in main


def test_update_check_exposes_commit_subjects_and_available_revision_opens_them():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    agent = (ROOT / "scripts/process-update-request.sh").read_text(encoding="utf-8")
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert '"log", "--format=%H%x1f%s"' in agent
    assert '"commits": commits' in agent
    assert '"commit_count": commit_count' in agent
    assert '"commits": [' in main
    assert '"commit_count": commit_count' in main
    assert "console-update-commits-modal" in script
    assert "showUpdateCommits" in script
    assert "console-update-commits-button" in script
    assert 'role="button" tabindex="0"' in script
    assert 'event.key !== "Enter" && event.key !== " "' in script
    assert '"#console-update-commits-range").innerHTML' in script
    assert 'class="console-update-revision-line"' in script


def test_update_workflow_does_not_render_completed_check_as_completed_installation():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert 'const awaitingAgent = updateWorkflowLocked && state.pending && state.state === "AVAILABLE"' in script
    assert 'state:"VALIDATING", progress:10' in script


def test_selective_update_refreshes_settings_with_terminal_host_state():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "await acceptUpdateState(state);\n          return;" in script
    assert "await render();" in script


def test_update_workflow_uses_sse_with_request_identity_and_poll_fallback():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert 'new EventSource("/api/admin/updates/stream")' in script
    assert "state.request_id !== updateWorkflowRequestId" in script
    assert "updateWorkflowStream.onerror" in script
    assert "pollUpdateWorkflow()" in script
    assert 'window.raijinUpdateSession.begin' in script
    assert 'sessionStorage.setItem("raijin-update-request-id", updateWorkflowRequestId)' in script
    assert "await waitForUpdateCheck(accepted.request_id)" in script
    assert "state.request_id !== requestId" in script
    assert "await new Promise(resolve => window.setTimeout(resolve, 500))" not in script


def test_update_waits_for_auth_api_before_opening_login_after_restart():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    monitor = (ROOT / "app/static/update-session.js").read_text(encoding="utf-8")
    assert "nativeFetch('/api/update-readiness?'" in monitor
    assert "nativeFetch('/api/auth/me'" in monitor
    assert "validProof=auth.ok||auth.status===401" in monitor
    assert 'if(proofs>=2)' in monitor
    assert "const terminalStates=['SUCCEEDED','FAILED','REJECTED','ROLLED_BACK','CANCELLED']" in monitor
    assert "const terminal=terminalStates.includes(data.state)" in monitor
    assert "?data.ready===true&&data.revision===record.revision:data.ready===false" in monitor
    assert 'proofIdentity===identity?proofs+1:1' in monitor
    assert 'location.replace(\'/login\')' in monitor
    assert 'health.revision !== updateRestartRevision' not in script
    terminal = script[script.index('if (["SUCCEEDED", "FAILED", "ROLLED_BACK", "REJECTED", "CANCELLED"].includes(state.state)'):]
    assert 'updateRestartTimer = window.setTimeout(monitorUpdateRestart, 0)' in terminal
    assert 'if (!updateWorkflowSelective && updateRestartObserved) { location.assign("/login")' not in script


def test_login_page_waits_for_api_after_a_restart_network_failure():
    script = (ROOT / "app/static/login.js").read_text(encoding="utf-8")
    assert 'throw new Error("login-service-unavailable")' in script
    assert 'const ready = await waitForLoginApi()' in script
    assert 'response.status === 401 || response.ok' in script
    assert 'currentSession = await fetch("/api/auth/me", {cache:"no-store"})' in script
    assert 'if (currentSession.ok) { finishLogin(await currentSession.json()); return; }' in script
    assert 'response = await sendLogin()' in script
    assert 'Clique em Entrar novamente.' not in script


def test_active_update_step_uses_spinner_instead_of_pulsing_dot():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert ".console-update-workflow-steps li.active .console-update-workflow-step-mark::after" in page
    assert "animation:console-update-check-spin .75s linear infinite" in page


def test_update_revisions_use_aligned_monospace_hashes():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert ".console-update-revision-line{display:grid;grid-template-columns:8.6rem minmax(0,1fr)" in page
    assert "justify-self:start;width:fit-content;padding:.05rem .25rem" in page
    assert ".console-update-revision{display:inline-flex" in page
    assert "padding:0!important" in page
    assert "#console-update-status .console-update-revision{display:inline-flex;align-self:baseline" in page
    assert "font-family:ui-monospace" in page
    assert "font-family:ui-monospace" in page
    assert "font-variant-ligatures:none" in page
    assert ".settings-update-topic-modal .settings-topic-modal-panel{width:min(1220px,calc(100vw - 2rem))}" in page
    assert ".settings-users-topic-modal .settings-topic-modal-panel{width:min(1030px,calc(100vw - 2rem))}" in page
    assert ".settings-update-topic-modal .console-update-layout{grid-template-columns:minmax(340px,1.08fr) minmax(340px,.92fr)}" in page
    assert ".settings-topic-modal-panel{display:flex;flex-direction:column" in page
    assert ".settings-topic-modal-content{display:grid;flex:1 1 auto;min-height:0;gap:1rem;overflow-x:hidden;overflow-y:auto" in page
    assert "modal.classList.toggle('settings-update-topic-modal',sectionId==='console-update-section')" in page
    assert "modal.classList.toggle('settings-users-topic-modal',sectionId==='console-users-section')" in page


def test_dashboard_versions_the_injected_console_auth_asset_to_avoid_stale_ui():
    main = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert 'console-auth-ui.js?v={RAIJIN_BUILD_REVISION}' in main


def test_console_hides_admin_settings_navigation_for_non_admin_roles():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert 'class="settings-menu hidden" data-required-role="OPERATOR" data-hide-when-denied' in page
    assert 'id="activity-auto-refresh" data-required-role="ADMIN"' in page
    assert "applyRoleControls(consoleRole)" in script
    assert 'if (!["OPERATOR", "ADMIN"].includes(consoleRole))' in script


def test_loopback_console_without_web_auth_still_mounts_local_admin_settings():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "const webAuthenticationEnabled = Boolean(identity.enabled);" in script
    assert 'const consoleRole = webAuthenticationEnabled ? identity.user.role : "ADMIN";' in script
    assert "if (webAuthenticationEnabled) {" in script
    assert "if (!identity.enabled) return;" not in script


def test_admin_settings_menu_opens_each_existing_settings_section_in_a_modal():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    for section in (
        "console-users-section", "console-audit-section", "settings-operational",
        "console-general-section", "settings-aws", "settings-oci", "console-update-section",
    ):
        assert f"openSettingsSection('{section}')" in page
    assert "function toggleSettingsMenu" in page
    assert "function openSettingsSection(sectionId,event)" in page
    assert "window.setTimeout(()=>openSettingsSection(sectionId),50)" not in page
    assert 'id="settings-topic-modal"' in page
    assert "content.replaceChildren(...nodes)" in page
    assert "function closeSettingsTopicModal" in page
    assert "#view-settings{display:none!important}" in page
    assert 'id="console-users-section"' in script
    assert 'id="console-audit-section"' in script
    assert 'id="console-general-section"' in script
    assert 'id="console-update-section"' in script
    assert 'const query = selector => card.querySelector(selector) || document.querySelector(selector);' in script
    assert "window.raijinRefreshAdminSettings = render;" in script
    assert "window.raijinRefreshAdminSettings?.().catch(()=>{})" in page


def test_admin_modal_refresh_does_not_shadow_its_control_query_helper():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    audit_query = script.split("const applyAuditFilters = () => {", 1)[1].split("let latestUpdateState", 1)[0]
    assert 'const form = query("#console-audit-filter");' in audit_query
    assert "const params = new URLSearchParams();" in audit_query
    assert "const query = new URLSearchParams();" not in audit_query


def test_console_navigation_visibility_matches_viewer_operator_and_admin_roles():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "applyNavigationRoleVisibility" in script
    assert '["dashboard", "migrations"]' in script
    assert 'control.dataset.requiredRole = "OPERATOR"' in script
    assert 'window.showView?.("queue", {scroll:false})' in script
    assert 'consoleRole === "VIEWER" ? "queue" : "dashboard"' in script
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "minimumRole={dashboard:'OPERATOR',migrations:'OPERATOR',settings:'ADMIN'}" in page
    assert "view=role==='VIEWER'?'queue':'dashboard'" in page


def test_console_limits_sessions_to_five_rows_and_keeps_revoke_compact():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert ".console-session-list,#console-auth-audit{max-height:30.25rem;overflow:auto}" in page
    assert ".console-session-list button{box-sizing:border-box;min-height:1.7rem!important;height:1.7rem!important" in page
    assert ".console-session-tabs" in page
    assert "#console-session-pagination{margin-left:auto}" in page
    assert "console-session-tab-controls" in script
    assert 'id="console-session-pagination"' in script
    assert "renderSessionPagination" in script
    assert "Exibindo as 10 páginas mais recentes" not in script
    assert "'/api/admin/sessions?active_only=true&limit=5'" in script
    assert '`/api/admin/sessions/history?page=${sessionHistoryPage}&page_size=5`' in script
    assert 'historySessionReader.load()' in script
    assert "sessions.slice(0, 5)" not in script
    assert "historyPages = Math.min(10" in script


def test_console_creates_users_in_a_dedicated_modal_with_identity_fields():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="console-open-create-user"' in script
    assert 'createUserModal.id = "console-create-user-modal"' in script
    for field in ("first_name", "last_name", "username", "role"):
        assert f'name="{field}"' in script
    assert "temporary_password" in script
    assert 'class="console-create-user-form"' in script
    assert ".console-create-user-form{display:grid;grid-template-columns:repeat(2,minmax(0,1fr))" in page


def test_console_user_actions_use_a_password_confirmation_modal():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id = "console-reset-user-password-modal"' in script
    assert 'data-reset-user-password="${user.id}"' in script
    assert 'name="confirmation"' in script
    assert 'form.password.value !== form.confirmation.value' in script
    assert 'body:JSON.stringify({password:form.password.value})' in script
    assert '<th>${uiText("Ativa")}</th><th>${uiText("Usuário")}</th><th>${uiText("Último login")}</th><th>MFA</th><th>${uiText("Papel")}</th><th aria-label="${uiText("Salvar")}"></th><th>${uiText("Ação")}</th>' in script
    assert 'localTime(user.last_login_at)' in script
    assert 'class="console-user-warning"' in script
    assert '.console-user-warning{display:block;color:#ff8585' in page
    assert '.settings-users-topic-modal #console-users-section>h2{display:none}' in page
    assert 'console-user-actions' in script
    assert 'data-close-reset-password' not in script
    assert 'console-password-reset-panel' in script
    assert '.console-password-reset-panel{width:min(312px,calc(100vw - 2rem))}' in page
    assert '.console-password-reset-panel form{grid-template-columns:1fr}' in page


def test_console_user_edit_modal_keeps_login_read_only():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert 'id = "console-edit-user-modal"' in script
    assert 'data-edit-user="${user.id}"' in script
    assert 'name="username" autocomplete="username" disabled aria-disabled="true"' in script
    assert 'body:JSON.stringify({first_name:form.first_name.value, last_name:form.last_name.value})' in script
    assert 'data-close-edit-user' not in script
    assert 'is-disabled' in script


def test_console_uses_an_on_off_switch_for_user_activation():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert 'class="console-user-enabled-switch' in script
    assert ".console-user-enabled-switch input:checked+span" in page


def test_console_application_logs_support_periods_and_download():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    bootstrap = (ROOT / "scripts/bootstrap.sh").read_text(encoding="utf-8")
    runtime = (ROOT / "scripts/start-runtime.sh").read_text(encoding="utf-8")
    assert "console-application-logs-section" in script
    assert "#console-application-logs-section > .row," in page
    assert "#console-diagnostic-par-form{align-items:flex-end}" in page
    assert "#console-application-logs-section > .row button," in page
    assert "#settings-topic-modal:has(#console-application-logs-section) .settings-topic-modal-panel" in page
    assert "#settings-topic-modal #console-log-content{" in page
    assert "flex:1 1 auto;min-height:0;max-height:none" in page
    assert "grid-template-columns:repeat(3,minmax(0,1fr)) auto auto" in page
    assert "display:flex;flex:1;flex-direction:column;width:100%;min-width:0;min-height:0" in page
    assert ".diagnostic-bundle-footer{display:flex" in page
    assert ".diagnostic-bundle-actions>.field{flex:0 0 6.25rem" in page
    assert 'data-settings-section="console-application-logs-section"' in page
    for label in ("1 hora", "6 horas", "12 horas", "1 dia", "Customizado"):
        assert label in script
    for component in ("console-log-component", "Todos os containers", "Worker de restore", "Worker de transferência", "Runtime da VM", "console-log-level", "Todos os tipos", "CRITICAL"):
        assert component in script
    assert 'component:query("#console-log-component").value, level:query("#console-log-level").value' in script
    assert "/api/admin/application-logs/download" in script
    assert "raijinLoadApplicationLogs" in page
    assert 'application_log_control_root=/var/lib/raijin-data-migration/application-log-control' in bootstrap
    assert '"$application_log_control_root"' in bootstrap
    assert 'install -d -m 0750 "$application_log_control_root"' in runtime
    assert "console-diagnostic-bundle" in script
    assert 'id="console-diagnostic-period"' in script
    periods = script.split('id="console-diagnostic-period"', 1)[1].split('</select>', 1)[0]
    for hours, label in ((1, '1 hora'), (6, '6 horas'), (12, '12 horas'), (24, '24 horas'), (168, '7 dias')):
        assert f'value="{hours}" data-console-i18n="{label}"' in periods
    assert 'component:"all", level:"all", full_export:true' in script
    assert "/api/admin/application-logs?bundle=true&include_content=false" in script
    assert 'RaijinActionMenu.create(parItems(), uiText("diagnosticUi.actions"))' in script
    assert 'class="hint" role="status" aria-live="polite"' in script
    check_copy('diagnosticUi.bundleHelp', 'sem limite de tamanho imposto pelo Raijin')
    assert "/api/admin/diagnostic-bundle" in script
    for key in ('parFolder', 'parPrefix'):
        assert f'data-console-i18n="diagnosticUi.{key}"' in script
        check_copy('diagnosticUi.' + key)
    assert 'diagnosticParModal.id = "console-diagnostic-par-modal"' in script
    assert 'diagnosticParModal.querySelector(".modal-panel").append(diagnosticParForm)' in script
    assert 'if (!state.configured) { openDiagnosticParModal(' in script
    assert 'if (pendingDiagnosticUpload) await uploadDiagnosticBundle(pendingDiagnosticUpload)' in script
    assert 'else await requestDiagnosticBundle()' in script
    assert '#console-diagnostic-par-modal #console-diagnostic-par-form{display:grid' in page
    assert 'id="console-diagnostic-par-replace"' in script
    assert 'replaceParModal.id = "console-diagnostic-par-replace-modal"' in script
    assert 'data-confirm-par-replace' in script
    assert 'apiCall("/api/admin/diagnostic-bundle/par?confirm=true", {method:"DELETE"})' in script
    assert 'else if (forcedParReplacement) showDiagnosticParState()' in script


def test_console_disables_dynamic_migration_mutations_for_viewers():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "migrationMutationIds" in script
    assert '"source-discovery-action"' in script
    assert '"wave-create-submit"' in script
    assert '"migration-project-create"' in script
    assert "migrationMutationHandlers" in script
    assert "queue(?:All)?PlannedWave" in script
    assert "new MutationObserver(records" in script
    assert "markMigrationMutationControls(node)" in script


def test_console_admin_security_alerts_are_aggregate_and_do_not_affect_other_roles():
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "installAdminSecurityAlerts" in script
    assert '"/api/admin/auth-security-summary"' in script
    assert '"auth-lockout"' in script
    assert '"auth-authorization-denied"' in script
    assert "consoleRole !== \"ADMIN\"" in script


def test_auth_alerts_open_filtered_audit_and_admins_can_see_authenticated_sessions():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/console-auth-ui.js").read_text(encoding="utf-8")
    assert "raijin:open-auth-audit" in page
    assert "authAlert?'settings'" in page
    assert "installAdminActiveSessionSummary" in script
    assert "'/api/admin/active-sessions?'" in script and "new URLSearchParams({limit:'20'})" in script
    assert "console-active-sessions-modal" in script
    assert "data-revoke-active-session" in script
    assert "data-disable-active-user" in script
    assert "/api/admin/users/${button.dataset.disableActiveUser}" in script
    assert "is_current_user" in script
    assert "/api/admin/sessions/${button.dataset.revokeActiveSession}/revoke" in script
    assert "Você não pode revogar a sessão atual." in script
    assert "data-current-session" not in script
    assert "console-active-sessions-link" in script
    catalog = (ROOT / "app/static/locales/en-US.json").read_text(encoding="utf-8")
    assert "Authenticated sessions are visible only to administrators" in catalog
    assert "LOGIN_RATE_LIMITED" in script
    assert "observe(health, {childList:true});" in script
    assert "observe(health, {childList:true, subtree:true})" not in script


def test_login_password_visibility_control_is_non_submitting_and_supports_change_password():
    page = (ROOT / "app/static/login.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/login.js").read_text(encoding="utf-8")
    assert 'class="password-visibility-toggle"' in page
    assert 'type="button" class="password-visibility-toggle"' in page
    assert 'aria-pressed="false"' in page
    assert "installPasswordVisibilityControls" in script
    assert 'input.type === "password" ? "text" : "password"' in script
    assert "passwordControl(\"confirmation\"" in script
    assert "button[type=\"submit\"]" in script


def test_login_controller_is_build_versioned_to_prevent_stale_password_control_behavior():
    source = (ROOT / "app/main.py").read_text(encoding="utf-8")
    assert 'login.js?v={RAIJIN_BUILD_REVISION}' in source
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "console-active-sessions-panel{width:min(1150px" in page
    assert "console-active-session-actions{display:flex;gap:.4rem;flex-wrap:nowrap" in page


def test_i18n_has_no_embedded_legacy_translation_map_and_uses_selected_locale_for_dates():
    catalog = (ROOT / "app/static/i18n.js").read_text(encoding="utf-8")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "ptToEn" not in catalog
    assert "phraseToEn" not in catalog
    assert "getResourceBundle(localeFor(language), 'translation')" in catalog
    assert "toLocaleString('pt-BR')" not in page


def test_aws_connection_interface_never_places_secret_content_in_javascript():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "/api/aws-secrets/refresh" in page
    assert "/api/aws-connections" in page
    assert "bootstrap_secret_access_key" not in page.split("<script>", 1)[1]


def test_aws_connection_registration_keeps_endpoints_in_regional_profiles():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    for identifier in ("aws-sts-endpoint-url", "aws-s3-endpoint-url", "aws-s3control-endpoint-url", "aws-s3-addressing-style", "aws-tls-ca-bundle-path"):
        assert f'id="{identifier}"' not in page
    submit = page[page.index("$('#aws-connection-form').addEventListener('submit'"):page.index("$('#discovery-form')")]
    assert "JSON.stringify({secret_ocid:secret})" in submit
    assert "id=\"aws-profile-s3\"" in page
    assert "separado" not in submit and "LOCAL" not in submit


def test_aws_connection_template_is_formatted_and_copyable():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="aws-secret-json-template"' in page
    assert 'id="aws-secret-template-modal"' in page
    assert "openAwsSecretTemplateModal()" in page
    assert "copyAwsSecretTemplate()" in page
    assert "navigator.clipboard.writeText" in page
    assert ".json-key" in page and ".json-string" in page
    assert '"schema_version"</span>: <span class="json-number">2</span>' in page
    assert '"access_key_id"' in page and '"secret_access_key"' in page
    assert '"connection_name"' not in page
    assert '"private_endpoint"' not in page
    assert '"s3control_endpoint_url"' not in page
    assert "Nenhuma conexão AWS cadastrada" in page


def test_aws_connection_profiles_are_editable_from_settings():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="aws-connection-profile-modal"' in page
    assert "openAwsConnectionProfiles" in page
    assert "/roles" in page and "/regions" in page
    assert "Roles e perfis regionais" in page
    assert "RaijinPanelReads.fetchLong(`/api/aws-connections/${id}/roles`" in page
    assert 'form="aws-connection-roles-form"' in page
    assert '<label class="aws-profile-active"><input id="aws-profile-active" type="checkbox"' in page
    assert '<span>Região ativa</span></label>' in page
    assert '.aws-profile-active{display:flex;flex-wrap:nowrap;align-items:center;' in page
    assert '.aws-profile-active span{display:block;flex:0 0 auto;white-space:nowrap}' in page
    assert 'class="aws-profile-control-bucket"' in page
    assert 'class="aws-connection-profile-footer"' in page
    assert 'class="aws-profile-inline-field aws-profile-region-field"' in page


def test_intelligent_tiering_probe_shows_job_or_error_inside_permissions_modal():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'link.dataset.discoveryJobId=job.job_id' in page
    check_copy('tierProbe.error', '{{error}}')
    check_copy('tierProbe.created', 'Job #{{id}} criado na fila de discovery.')
    assert 'id="discovery-queue-lookup"' in page
    assert 'focusedDiscoveryJobId=jobId;closeModal' in page
    discovery = (ROOT / "app/static/console-discovery-panel.js").read_text()
    assert "contextKey: context" in discovery and "focusedDiscoveryJobId" in discovery
    assert "copy('missing',{id:focus})" in discovery
    check_copy('discoveryQueue.missing', '{{id}}')
    check_copy('tierProbe.failed', 'Pesquisa #{{id}} falhou:')
    check_copy('tierProbe.retry', 'Tentar pesquisa novamente')


def test_only_active_connection_secrets_are_disabled_and_archived_ones_can_be_reused():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "activeBySecret" in page
    catalog = (ROOT / "app/static/locales/pt-BR.json").read_text(encoding="utf-8")
    assert "Secret já cadastrado na conexão ativa" in catalog
    assert "reutilizar; conexão anterior" in catalog
    assert "id=\"aws-connection-register\"" in page


def test_migration_activity_cards_separate_primary_values_units_and_context():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    panels = (ROOT / "app/static/console-health-panels.js").read_text(encoding="utf-8")
    assert 'class="metric activity-metric" data-card-kind="activity"' in panels
    assert "activity-primary-value${placeholder ? ' activity-placeholder' : ''}" in panels
    assert "unit && !placeholder" in panels
    assert 'class="activity-primary-unit"' in panels
    assert 'class="activity-secondary"' in panels
    assert "'cpu', 'memory', 'transfer-planning', 'transfer-live', 'transfer-files', 'restores'" in panels
    assert "'transfer-completed'" not in panels
    assert "#activity .activity-title-label{white-space:nowrap;" in page


def test_platform_status_cards_use_compact_metric_and_worker_layouts():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    panels = (ROOT / "app/static/console-health-panels.js").read_text(encoding="utf-8")
    assert 'data-card-kind="platform-health"' in page
    assert 'class="platform-health-number"' in page
    assert 'class="platform-health-unit"' in page
    assert "renderPlatformHealthMetrics(operations, resources" in page
    assert "size(operations.bytes)" in page
    assert "binaryUnit={KB:'KiB',MB:'MiB',GB:'GiB',TB:'TiB',PB:'PiB'}" in page
    assert 'data-status-metric=' in page
    assert 'class="worker-primary-value"' in panels
    assert 'workerState(globalOperations, data)' in panels
    assert 'id="workers-status"' not in page
    assert ".service-grid .service{min-height:76px" in page
    assert "#health.platform-health-grid{grid-template-columns:repeat(4" in page


def test_retired_restore_forecasts_are_not_exposed_as_operational_settings():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "Previsão BULK" not in page
    assert "Previsão STANDARD" not in page
    assert "set-bulk-restore-first-hours" not in page
    assert "set-standard-restore-first-hours" not in page
    assert "janela conservadora de 48 horas" in page
    assert "referência de planejamento para 12 horas" in page


def test_operational_configuration_numeric_controls_are_integer_only():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    form = page[page.index('<form id="settings-form"'):page.index("</form>", page.index('<form id="settings-form"'))]
    numeric_ids = (
        "set-throughput", "set-multipart-part-size", "set-wave-tb", "set-restore-days",
        "set-lease", "set-dynamic-safety-hours", "set-dynamic-restore-horizon",
        "set-dynamic-restore-max-slots", "set-continuous-min-buffer-hours",
        "set-continuous-target-buffer-hours", "set-continuous-max-buffer-hours",
        "set-continuous-batch-objects", "set-continuous-batch-gib",
        "set-continuous-critical-objects", "set-continuous-critical-mib",
        "set-continuous-critical-priority", "set-continuous-min-marginal-gain-mbps",
        "set-continuous-critical-initial-workers",
    )
    for field_id in numeric_ids:
        marker = f'id="{field_id}"'
        position = form.index(marker)
        tag = form[form.rfind("<input", 0, position):form.index(">", position) + 1]
        assert 'type="number"' in tag
        assert 'step="1"' in tag
        assert 'inputmode="numeric"' in tag
        assert "required" in tag
    assert 'step="0.' not in form
    assert "const hours=(seconds,fallback)=>Math.round" in page
    assert "default_wave_size_bytes:Math.round(Number($('#set-wave-tb').value))*1024**4" in page


def test_observability_cards_use_compact_values_and_fill_the_desktop_row():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert '#observability.observability-grid{grid-template-columns:repeat(8' in page
    assert 'data-card-kind="observability"' in page
    assert 'class="observability-number"' in page
    assert 'class="observability-unit"' in page
    assert 'class="observability-secondary"' in page
    # Disk capacity is shown once in global health; low space remains an operational alert.
    assert "['disk',text('Free space','Espaço livre'),size(operations.disk?.free)" in page
    assert "card('disk_space'," not in page
    assert "t('ticker.disk'" in page
    check_copy('ticker.disk', '10 GB')
    assert "renderObservabilityWithClickableHints" in page
    assert "Clique para ver os detalhes deste indicador." in page
    assert "renderActivityWithCapacity" in page
    assert "Limite configurado: ${fmt(limit)} Mbps" in page
    assert "${fmt(cpu*cpuCount/100)} de ${fmt(cpuCount)} vCPU" in page


def test_connection_api_limits_are_configurable_in_the_interface():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="aws-connection-limits-modal"' in page
    assert "editAwsConnectionLimits" in page
    assert "Limites de API" in page
    assert "updateAwsConnectionRegistrationState" in page


def test_source_summary_identifies_its_aws_connection_with_an_orange_tag():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "aws-connection-tag" in page
    assert "aws_connection_label" in page
    check_copy('migrationSource.account', '{{name}}')
    assert "#fb923c" in page


def test_restore_by_wave_uses_combined_progress_and_status_history_tooltip():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    queue_renderer = page[page.index('// Day-to-day operations are two independent flows.'):]
    assert '<th scope="col">Totais</th><th scope="col">Restore</th><th scope="col">Transfer</th><th scope="col">Failure</th><th scope="col">Progresso</th>' in queue_renderer
    assert '<th>Arquivos</th><th>Restore</th>' not in queue_renderer
    assert 'const fixedBytes=' in queue_renderer
    assert 'const fixedBytes=waveMetricBytes' in queue_renderer
    assert 'minimumFractionDigits:2,maximumFractionDigits:2' in page
    assert "const displayPercent=" in queue_renderer
    assert "value>=99.95?'100%'" in queue_renderer
    assert "stageCell(wave,'restored')" in queue_renderer
    assert "stageCell(wave,'transferred')" in queue_renderer
    assert 'displayPercent(wave.transferred_files,wave.total_files)' in queue_renderer
    assert 'displayPercent(wave.transferred_bytes,wave.total_bytes)' in queue_renderer
    assert "if(!knownMetric(completed)||!knownMetric(total))return '—'" in queue_renderer
    assert "metricIcon('files')" in queue_renderer
    assert 'const metricIcon=waveMetricIcon' in queue_renderer
    assert 'fill="none" stroke="currentColor"' in page
    assert 'stateTagLabel=label' in queue_renderer
    assert "<br>${escape(words.join(' '))}" in queue_renderer
    assert 'state-history-trigger' in queue_renderer
    assert 'state-history-trigger[data-rich-help]' in page

def test_transfer_queue_uses_compact_style_for_batch_job_id():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert ".queue-restore code" in page
    assert "padding:.18rem .35rem" in page


def test_wave_release_policy_and_report_operational_summary_are_visible():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="source-transfer-strategy"' not in page
    assert 'id="wave-transfer-release-policy"' in page
    assert 'id="automatic-transfer-release-policy"' in page
    assert 'id="prefix-transfer-release-policy"' in page
    assert 'id="dynamic-transfer-release-policy"' in page
    assert 'id="import-pipeline-transfer-release-policy"' not in page
    assert "transfer_release_policy:$('#dynamic-transfer-release-policy').value" in page
    assert "/transfer-strategy" not in page
    assert "function renderWaveReportSummary(reportData)" in page
    assert "section.className='wave-report-operational-summary'" in page
    check_copy("waveOperationalSummary.title", "Tempo e execução")
    check_copy("waveOperationalSummary.restoreDuration", "Tempo total de restore")
    check_copy("waveOperationalSummary.effort", "Trabalho acumulado dos Raijus")


def test_dynamic_pipeline_exposes_selectable_release_and_source_priority():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert '<option value="dynamic">Pipeline contínuo</option>' in page
    assert 'id="dynamic-transfer-release-policy"' in page
    assert '<select id="dynamic-transfer-release-policy"><option value="AS_OBJECTS_AVAILABLE">' in page
    assert 'id="source-business-priority"' in page
    assert '<option value="999">Sem preferência</option>' in page
    assert '<option value="1">#1</option>' in page
    assert '<option value="10" selected>#10</option>' in page
    assert '<option value="20">#20</option>' in page


def test_new_source_defaults_to_identity_copy_and_queues_discovery_when_requested():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="source-identity-copy" type="checkbox" checked' in page
    assert 'id="source-auto-discovery" type="checkbox" checked' in page
    assert "textContent='Executar discovery remoto'" in page
    assert "$('#source-auto-discovery').checked=true" in page
    assert "autoDiscovery=creating&&$('#source-auto-discovery').checked" in page
    assert "`/api/sources/${persistedSourceId}/discovery`" in page


def test_new_source_uses_the_project_snapshot_taken_when_the_modal_opens():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "function selectedSourceCreationProject()" in page
    assert "sourceCreationProjectId=project.id" in page
    assert "creationProjectId=Number(sourceCreationProjectId||0)" in page
    assert "payload.migration_project_id=creationProjectId" in page
    assert "Number(response.migration_project_id)!==creationProjectId" in page


def test_aws_connection_regional_and_safe_configuration_controls_are_available():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "viewAwsConnectionConfiguration" in page
    assert "syncAwsConnection" not in page
    assert "syncSourceAwsRegion" not in page
    assert "Sincronizar região AWS" not in page
    assert "data-config-redacted" in page
    assert "Campos ocultos" in (ROOT / "app/static/locales/pt-BR.json").read_text(encoding="utf-8")
    assert "label(content,'h3','attempts')" in page
    check_copy("waveReportMetadata.attempts", "Tentativas de restore")


def test_aws_connection_configuration_opens_in_a_dismissible_modal():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="aws-connection-configuration-modal"' in page
    assert "closeAwsConnectionConfigurationModal()" in page
    assert "openModal('#aws-connection-configuration-modal')" in page
    handler = page[page.index("async function viewAwsConnectionConfiguration"):page.index("async function precheckAwsConnection")]
    assert "modal-actions" not in handler
    assert "ACTIONABLE_FAILED" in page
    assert ".aws-connection-configuration-grid .metric>b{position:absolute;top:50%;left:50%" in page
    assert "font-size:clamp(1.05rem,1.45vw,1.35rem)!important" in page


def test_wave_report_is_a_scrollable_modal():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="wave-report-modal"' in page
    assert 'id="wave-report-content" class="report-content"' in page
    assert "openModal('#wave-report-modal')" in page
    assert ".report-content{max-height:72vh;overflow:auto" in page


def test_wave_actions_use_a_fixed_order_and_manifest_is_a_button():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    start = page.index("function normalizeWaveActions()")
    handler = page[start:page.index("const loadWavesWithNormalizedActions", start)]
    assert "manifest.replaceWith(button)" in handler
    assert "button.onclick=()=>window.location.assign(href)" in handler
    assert "const actionItems=[...visible,...menuItems]" in handler
    assert "setIcon(report,'wave-report-action','report')" in handler
    assert "setIcon(pause,'wave-pause-action','pause')" in handler
    assert "setIcon(resume,'wave-resume-action','resume')" in handler
    assert "setIcon(reprocess,'wave-reprocess-action','reprocess')" in handler
    assert "setIcon(remove,'wave-remove-action','remove')" in handler
    assert "item.setAttribute('aria-label',name)" in handler
    assert "item.removeAttribute('title')" in handler
    assert "window.RaijinButtonTooltips?.set(item,{title:name,description" in handler
    assert "[reprocess,'reprocess']" in handler
    assert "[audit,'audit']" in handler
    assert "element.classList.contains('wave-reprocess-action')" in handler
    assert "[manifest,'manifest']" in handler
    assert "#waves .wave-actions .wave-action" in page
    assert "button.firstChild.textContent='Auditoria profunda '" in page


def test_wave_table_prioritizes_compact_operational_columns_without_copy_duration():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    start = page.index("async function loadWaves()")
    renderer = page[start:page.index("async function verifyWave", start)]
    assert '<th>Restore</th><th class="wave-actions-heading" aria-label="Ações"></th>' in renderer
    assert "Duração da cópia" not in renderer
    assert "transfer_duration_seconds" not in renderer
    assert "#waves th,#waves td{white-space:nowrap}" in page


def test_duration_displays_use_the_shared_calendar_clock_format():
    migration = (ROOT / "app/static/index.html").read_text()
    formatter = (ROOT / "app/static/duration-format.js").read_text()
    assert 'src="/static/duration-format.js' in migration
    assert "window.RaijinDuration.format" in migration
    assert "global.RaijinDuration = Object.freeze({ format: formatDuration })" in formatter
    assert "if (remaining === 0) return '0s'" in formatter
    assert "remaining % HOUR === 0" in formatter
    assert "return `${remaining / HOUR}h`" in formatter
    assert "if (hours) return `${pad(hours)}:${pad(minutes)}:${pad(remainingSeconds)}`" in formatter
    assert "if (minutes) return `${pad(minutes)}:${pad(remainingSeconds)}`" in formatter
    assert "function flightBoardDuration(seconds){return duration(seconds)}" in migration
    assert "function completionDuration(seconds){return seconds===null||seconds===undefined?'—':duration(Math.abs(Number(seconds)))}" in migration


def test_wave_actions_stay_inside_their_scroll_container_and_cost_is_compact():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "#waves{max-width:100%;overflow-x:auto;overflow-y:clip" in page
    assert "#waves table{table-layout:auto;min-width:1200px}" in page
    assert "waves-action-tooltip" in page
    assert "document.body.appendChild(tooltip)" in page
    assert "#waves .cost-action[data-cost-help]:hover::after" in page
    assert "setIcon(cost,'wave-cost-action','cost')" in page
    assert "button.removeAttribute('title')" in page
    assert "button:disabled{opacity:1!important" in page


def test_wave_status_help_uses_the_rich_aligned_tooltip_variant():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "status-tooltip-grid" in page
    assert "status-tooltip-tag status-${tone}" in page
    assert "data-rich-help" in page
    assert "tooltip.innerHTML=contentFor(target)" in page
    assert "Waves: Status" in page
    assert "raijin-tooltip-title" in page
    assert "scope===item?item:`${scope}: ${item}`" in page


def test_superseded_wave_has_distinct_tag_and_is_explained_in_status_help():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "SUPERSEDED:['SUPERSEDED','superseded']" in page
    assert ".wave-status.status-superseded,.status-tooltip-tag.status-superseded" in page
    assert "['superseded','SUPERSEDED','Historical wave replaced" in page
    assert "['superseded','SUPERSEDED','Wave histórica substituída" in page
    assert "['waiting','RESTORE AGENDADO'" in page


def test_wave_table_shows_aws_and_oci_totals_and_byte_progress():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "<th>Objetos</th><th>Cloud</th><th>Tamanho</th>" in page
    assert 'wave-cloud-tag wave-cloud-aws">AWS' in page
    assert 'wave-cloud-tag wave-cloud-oci">OCI' in page
    assert "waveMetric(x.transferred_objects,fmt)" in page
    assert "waveMetric(x.transferred_bytes,bytes)" in page
    assert "value==null?'<span class=\"hint\" title=\"Informações em preparação\">—</span>':format(value)" in page
    assert "100*copied/total" in page
    assert '<th><span class="with-help">Concluído' in page
    assert 'class="wave-progress-cell">${waveMetric(x.transferred_bytes==null?null:x.bytes,()=>`${wavePercent(x)}%`)}' in page


def test_wave_secondary_actions_are_grouped_in_an_icon_menu():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert '<th class="wave-actions-heading" aria-label="Ações"></th>' in page
    assert "const visible=[pause,resume,reprocess].filter(Boolean)" in page
    assert "menuItems=[cost,report,copyRetry,manifest,audit,remove,queue].filter(Boolean)" in page
    assert "details.classList.add('wave-more')" in page
    assert "const entries=menuItems.map(control=>({name:names.get(control),control}))" in page
    assert "RaijinActionMenu.create(entries,waveMenuCopy('more'))" in page
    assert "RaijinActionMenu.update(previousMenu,entries,waveMenuCopy('more'))" in page
    assert "window.RaijinButtonTooltips?.set(item,{title:name,description" in page
    check_copy("waveActionMenu.more", "Mais ações da wave")
    check_copy("waveActionMenu.help.copyRetry", "Selecionar e desbloquear somente cópias com falha, sem novo restore.")


def test_restore_queue_state_help_lists_all_operational_states_with_colored_tags():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "const restoreStateTooltip=()" in page
    assert "RESTORE SCHEDULED" in page
    assert "RESTORE + TRANSFER" in page
    assert "RESTORE REAPPROVAL REQUIRED" in page
    assert "restore-state-tooltip-grid" in page
    assert 'data-rich-help="${escape(simplifiedRestoreStateTooltip())}"' in page
    assert "window.raijinRestoreStatePresentation=state=>" in page
    assert "queue-state status-${tone}" in page
    assert "const restoreStateCell=wave=>" in page
    assert "duration(elapsed)" in page
    assert ".queue-state-elapsed" in page
    assert "const expiryCountdown=expiry=>" in page
    assert "queue-restore-countdown" in page
    assert "target._restoreCountdownTimer=setInterval" in page
    assert '<strong>#${id}</strong></button>' in page
    assert "monitorCopy('linkProject',{name:wave.project_name||unknown})" in page
    assert "monitorCopy('linkSource',{name:wave.source_name||unknown})" in page
    assert "monitorCopy('linkWave',{id,name})" in page
    assert "const restoreClockText=(mode,at)=>" in page
    assert "scheduled?wave.planned_restore_at" in page
    assert 'data-restore-clock="${mode}"' in page
    assert "item.textContent=restoreClockText(item.dataset.restoreClock,item.dataset.clockAt)" in page
    assert "const restoreMoment=value=>" in page
    assert "const restoreRow=wave=>" in page
    assert "const totalCell=wave=>" in page
    assert "const waveProgressCell=wave=>" in page
    assert '<th scope="col">Totais</th>' in page
    assert '<th scope="col">Failure</th>' in page
    assert ".restore-operation th,.restore-operation td{min-width:0;padding-inline:.42rem;text-align:center" in page
    assert ".restore-operation th:first-child,.restore-operation td:first-child{width:auto;min-width:0;text-align:left" in page
    assert ".restore-operation .queue-cell-line{text-align:center}" in page


def test_discovered_objects_and_source_cost_actions_live_in_the_discovery_summary():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    source_actions = page[page.index('<div class="row source-actions">'):page.index('<div id="source-summary"')]
    assert 'id="discovered-objects-modal"' in page
    assert 'id="inventory-page-size"' in page
    assert "openDiscoveredObjectsModal()" in page
    assert 'id="source-lifecycle-action"' in page
    assert "refreshAll()" not in source_actions
    assert ".source-actions{gap:.5rem;flex-wrap:nowrap;overflow:visible" in page
    assert ".source-actions .source-combobox{flex:1 1 18rem" in page


def test_wave_report_distinguishes_aws_batch_evidence_from_raijin_polling():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "AWS submission:" in page
    assert "Batch execution:" in page
    assert "Completion evidence:" in page
    assert "Raijin polling:" in page


def test_wave_report_distinguishes_transfer_preparation_from_an_aws_restore():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "restore_requirement" in page
    assert "waveReportText('prepare')" in page
    assert "requirement.required?'required':'notRequired'" in page
    check_copy('migrationWaveReport.prepare', 'Preparação da transferência (sem restore AWS)')
    check_copy('migrationWaveReport.notRequired', 'não cria Batch Job, manifest nem solicitação de restore na AWS')


def test_object_detail_opens_in_a_scrollable_modal():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="object-detail-modal"' in page
    assert 'id="object-detail-content" class="report-content"' in page
    assert "closeObjectDetailModal()" in page
    handler = page[page.index("async function showObject"):page.index("async function loadWaves")]
    assert "openModal('#object-detail-modal')" in handler


def test_inline_code_uses_compact_chip_styling_instead_of_large_code_blocks():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "code,pre{" not in page
    assert "code{display:inline-block;max-width:100%;padding:.12rem .36rem" in page
    assert "pre code{display:block;max-width:none;padding:0" in page


def test_source_region_is_read_only_and_uses_the_shared_status_led():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="region" required readonly' in page
    assert "function applyAwsConnectionRegion(source)" in page
    assert "applyAwsConnectionRegion(s);" in page
    assert "s.aws_bucket_region||(editModal?'Desconhecida':'Não determinada')" in page
    assert "window.RaijinStatusLed.create" in page


def test_source_summary_shows_discovery_duration_and_checkpoint_progress():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "discovery.duration_seconds" in page
    assert "discovery.pages_completed" in page
    assert "discovery.pages_completed&&discovery.can_resume?copy('inventoryCheckpoint')" in page


def test_discovery_is_selected_in_a_minimal_modal_with_remote_and_inventory_file_paths():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="discovery-modal"' in page
    assert 'onclick="openDiscoveryModal()" disabled>Discovery</button>' in page
    assert 'id="discovery-mode-remote"' in page
    assert 'id="discovery-mode-file"' in page
    assert 'id="inventory-file" type="file"' in page
    assert 'id="discovery-submit" type="submit">OK</button>' in page
    assert "new FormData()" in page
    assert "/inventory/upload" in page
    assert 'data-discovery-copy="recommend"' in page
    assert "input[type=checkbox],input[type=radio]{width:auto}" in page
    assert 'class="discovery-options"' in page
    assert "docs.aws.amazon.com/AmazonS3/latest/userguide/storage-inventory.html" in page


def test_all_application_messages_use_raijin_notification_windows():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="notification-stack"' in page
    assert "function dismissNotification" in page
    assert "warning=severity==='warning'" in page
    assert "className=`notification ${bad?'error':warning?'warning':'ok'}`" in page
    assert "stack.append(item)" in page


def test_all_confirmation_questions_use_the_raijin_modal_instead_of_browser_confirm():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="confirm-modal"' in page
    assert "function ask(message" in page
    assert "function finishConfirmation" in page
    assert "window.confirm" not in page
    assert "confirm(" not in page
    # Live-localized confirmations delegate to the same Raijin modal.
    assert page.count("await ask(") + page.count("await confirmLocalizedAction(") >= 14
    localized = page.split("async function confirmLocalizedAction(", 1)[1].split(
        "function openAwsSecretTemplateModal(", 1)[0]
    assert "return await ask(message,{confirmLabel,danger})" in localized


def test_discovery_origin_is_visible_and_retired_lab_mode_is_not_exposed():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="set-retired-mode"' not in page
    assert 'id="retired-mode-banner"' not in page
    assert "syncRetiredModeBanner" not in page
    assert "discoveryModeLabel(discovery.mode)" in page
    assert "discovery.mode?tag('discovery-origin-tag source-tag-discovery')" in page
    # Runtime selection is an administrative localhost API operation.  It
    # must never be available to a console operator as a settings control.
    assert 'id="configuração de execução-action"' not in page
    assert "requestRetiredMode(" not in page


def test_banner_uses_only_the_system_clock():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="banner-clock"' in page
    assert "runtime/clock" not in page
    assert "relógio-efetivo-row" not in page


def test_source_prefixes_use_a_controlled_add_remove_list():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="prefix-input"' in page
    assert 'id="prefix-list"' in page
    assert "function addSourcePrefix" in page
    assert "function removeSourcePrefix" in page
    assert "sourcePrefixScopesOverlap" in page
    assert "max-height:7.4rem" in page


def test_source_form_opens_in_a_modal_with_a_fixed_prefix_workspace():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="create-source-action"' in page
    assert 'onclick="openNewSourceModal()">Criar nova origem</button>' in page
    assert 'id="source-modal" class="modal hidden"' in page
    assert 'id="source-form" class="source-form-layout"' in page
    assert "function openNewSourceModal()" in page
    assert "openModal('#source-modal')" in page
    assert "function closeSourceModal()" in page
    assert "#source-modal .prefix-list{align-content:start;height:10rem;max-height:10rem;overflow-y:auto" in page
    assert "id=\"source-mutation-modal\"" in page
    assert "function runSourceMutation" in page
    assert "setSourceMutationControls(true)" in page
    assert "window.scrollTo(scroll.x,scroll.y)" in page


def test_source_editor_can_move_only_discovery_only_sources_between_projects():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="source-migration-project-field"' in page
    assert 'id="source-migration-project"' in page
    assert "populateSourceMigrationProjectSelector" in page
    assert "/project-move-eligibility" in page
    assert "/move-project" in page
    assert "a source pode trocar de projeto" in (ROOT / "app/main.py").read_text(encoding="utf-8")


def test_source_mutation_waits_for_confirmation_without_switching_projects():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    start = page.index("$('#source-form').addEventListener('submit'")
    end = page.index("$('#source-form').addEventListener('reset'", start)
    submit_handler = page[start:end]
    assert "runSourceMutation(" in submit_handler
    assert "selectedSource=moved?'':persistedSourceId" in submit_handler
    assert "sayProjectMoveComplete" in submit_handler
    assert "const form=event.currentTarget" in submit_handler
    assert "form.reset()" in submit_handler
    assert "event.currentTarget.reset()" not in submit_handler
    assert "window.raijinSelectedProjectId=String(d.migration_project_id)" not in submit_handler
    assert "document.dispatchEvent(new CustomEvent('raijin:project-changed'" not in submit_handler
    assert "Abrir projeto destino" in page


def test_blocked_source_registration_reports_reason_and_does_not_start_discovery():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    start = page.index("$('#source-form').addEventListener('submit'")
    end = page.index("$('#source-form').addEventListener('reset'", start)
    handler = page[start:end]
    assert handler.index("response.aws_region_configuration!=='READY'") < handler.index("if(autoDiscovery){try")
    assert 'Origem salva e bloqueada.' in handler
    assert 'MISSING_REGION_PROFILE' in handler and 'REGION_VALIDATION_FAILED' in handler
    assert 'use Revalidar antes de iniciar o discovery' in handler


def test_permission_report_identifies_each_regional_group_independently():
    page = (ROOT / 'app/static/index.html').read_text(encoding='utf-8')
    start = page.index('function openAwsPermissionReport(report)')
    end = page.index("document.addEventListener('raijin:operation-change'", start)
    region_report = page[start:end]
    assert 'data-permission-connection-index="${connectionIndex}"' in region_report
    assert "região: ${escape(connection.region||'não identificada')}" in region_report
    assert "item.textContent.includes(`Conexão AWS:" not in region_report
    assert "h3[data-permission-connection-index]" in region_report


def test_source_creation_loads_cached_aws_connections_and_oci_buckets_outside_settings():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "await loadSources();" in page
    assert "const settingsWork=Promise.all([loadSettings(),loadOciBuckets(),loadAwsConnections()])" in page
    assert "async function openNewSourceModal()" in page
    assert "loadOciBuckets({signal:entry.controller.signal,silent:true,throwOnError:true})" in page
    assert "loadAwsConnections({signal:entry.controller.signal,silent:true,throwOnError:true})" in page
    assert 'ociBuckets.map(b=>`<option value="${escape(b.name)}"></option>`)' in page
    assert 'label="${escape(`${b.name} (${compartment})`)}"' not in page


def test_source_selector_prioritizes_compact_route_and_status_tags_before_name():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "${sourceSelectorTags(selected)}<span class=\"source-select-option-name\">" in page
    assert "${sourceSelectorTags(x)}<span class=\"source-select-option-name\">" in page
    assert ".source-select-option-tags{display:inline-flex;flex:0 0 auto" in page
    assert "font-size:.61rem" in page
    assert "source.inventory_size_bytes==null" in page
    assert "source-select-option-size" in page
    assert "privateRoute?`${transfer}${status}`:`${status}${transfer}`" in page
    assert "function sourceInventorySize(value)" in page
    assert "minimumIntegerDigits:2,minimumFractionDigits:1,maximumFractionDigits:1" in page
    assert "[${sourceInventorySize(source.inventory_size_bytes)}]" in page


def test_project_is_required_before_the_ui_can_create_a_source():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="migration-project-create"' in page
    assert 'id="migration-project-create-modal" class="modal hidden"' in page
    assert 'id="migration-project-create-form"' in page
    assert 'id="migration-project-rename"' in page
    assert 'id="migration-project-rename-modal" class="modal hidden"' in page
    assert "function openMigrationProjectRenameModal()" in page
    assert "method:'PUT'" in page
    assert "t('migrationProjectAction.renameError',{details:" in page
    check_copy('migrationProjectAction.renameError', 'Renomear projeto:')
    assert 'id="migration-project-refresh" aria-label="Atualizar projetos"' in page
    assert "RaijinButtonTooltips?.set(button('refresh')" in page
    assert "function syncSourceCreationProjectState()" in page
    assert "action.disabled=!projectId" in page
    assert "payload.migration_project_id=creationProjectId" in page
    assert "payload.destination_prefix=payload.destination_identity_copy?'/':b('#source-destination-prefix')" in page
    assert 'id="source-destination-prefix"' in page


def test_source_selector_shows_all_sources_when_no_project_is_active():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "function projectScopedSources()" in page
    assert "sources.filter(source=>String(source.migration_project_id||'')===projectId):sources" in page
    assert "async function applyProjectSourceContext({loadSelected=false}={})" in page
    assert "trigger.disabled=false" in page
    # The selector remains available without a project, but no longer emits a
    # hover popup; it has an explicit accessible name instead.
    assert "trigger.title='';trigger.setAttribute('aria-label'" in page
    assert "document.addEventListener('raijin:project-changed',()=>applyProjectSourceContext()" in page


def test_project_panel_omits_removed_operational_buttons_and_dead_ui_code():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="migration-project-timeline"' not in page
    assert 'id="migration-project-pause"' not in page
    assert 'id="migration-project-resume"' not in page
    assert "button('timeline')" not in page
    assert "button('pause')" not in page
    assert "button('resume')" not in page
    assert "Grupos de waves" not in page
    assert "migration-project-groups" not in page


def test_queue_global_drain_sits_between_title_and_timeline():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert ".queue-project-filter{display:flex;align-items:end;justify-content:flex-end" in page
    assert "#view-queue section.card>.row:first-child{display:grid;grid-template-columns:minmax(0,1fr) auto auto" in page
    assert ".queue-global-transfer-drain{position:static;grid-column:2" in page
    assert "row.insertBefore(drainButton,timelineButton)" in page
    assert 'id="queue-project-select"' not in page


def test_deep_audit_queue_has_pause_resume_controls():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="deep-audit-controls"' in page
    assert "function toggleDeepAuditQueue(pause)" in page
    assert "/api/deep-audits/${pause?'pause':'resume'}" in page
    assert "deep-audit-queue-toggle" in page


def test_queue_reads_and_activity_are_scoped_by_the_selected_project():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    for path in (
        "/api/operations", "/api/deep-audits",
        "/api/discovery-queue", "/api/active-operations", "/api/tasks", "/api/events", "/api/readiness",
    ):
        assert f"'{path}'" in page.split("const projectScopedReadPaths=", 1)[1].split(";", 1)[0]
    assert "function projectScopedPath(path,options={})" in page
    assert "project_id=${encodeURIComponent(projectId)}" in page
    assert "const requestPath=projectScopedPath(path,options)" in page
    assert "const method=String(options.method||'GET').toUpperCase()" in page
    assert "apiReadCache.get(requestPath)" in page
    assert "apiReadCache.set(requestPath" in page
    assert "const loadHealthBeforeProjectFilter=loadHealth" not in page
    assert "'/api/transfer-queue'" not in page.split("const projectScopedReadPaths=", 1)[1].split(";", 1)[0]


def test_project_and_source_controls_share_one_card_without_redundant_source_list():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "const panel=document.createElement('div')" in page
    assert "panel.id='migration-project-panel';panel.className='migration-project-area'" in page
    assert "parent.prepend(panel)" in page
    assert "parent.before(panel)" not in page
    assert "project-source-card" not in page
    assert "migration-project-sources" not in page
    assert "data.sources_detail" not in page


def test_consolidated_project_csv_lives_in_the_source_objects_modal():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    modal = page[page.index('id="discovered-objects-modal"'):page.index('id="object-detail-modal"')]
    project_panel = page[page.index("panel.innerHTML=`<div class=\"row\"><h2>Projetos de migração"):page.index("const parent=document.querySelector", page.index("panel.innerHTML=`<div class=\"row\"><h2>Projetos de migração"))]
    assert 'id="migration-project-csv"' in modal
    assert "CSV consolidado" in modal
    assert 'id="migration-project-csv"' not in project_panel
    assert "name==='csv'?document.querySelector('#migration-project-csv')" in page


def test_project_delivery_card_compares_transferred_and_discovered_totals():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'class="migration-project-dual"' in page
    assert '<b>${inv.transferred_objects==null?String.fromCharCode(8212):fmt(inv.transferred_objects)}</b><small>de ${inv.objects==null?String.fromCharCode(8212):fmt(inv.objects)} arquivos</small>' in page
    assert '<b>${size.done}</b><small>de ${size.total} ${size.unit}</small>' in page
    assert "function projectSizePair(done,total)" in page
    assert "migration-project-progress-item" not in page
    assert "última execução de discovery, somados de todas as sources" in page
    assert "já transferidos e confirmados no destino OCI" in page


def test_project_summary_counts_sources_and_waves_formats_cost_and_tags_state():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert '<small class="with-help">Sources ' in page
    assert '<b class="migration-project-primary-value">${data.source_count==null?String.fromCharCode(8212):fmt(data.source_count)}</b>' in page
    assert '<small class="with-help">Waves ' in page
    assert '<b class="migration-project-primary-value">${waves.total==null?String.fromCharCode(8212):fmt(waves.total)}</b>' in page
    assert "money(cost.one_time,cost.currency||'USD')" in page
    assert "todas as waves de todas as sources do projeto" in page
    assert 'class="migration-project-status-value">${escape(status)}</strong>' in page
    assert "function projectStatusTag(status)" not in page
    assert "function projectStatusTooltip()" in page
    assert "stateHelp.dataset.richHelp=projectStatusTooltip()" in page
    assert "status-tooltip-grid" in page
    assert "project-status-tooltip-grid" in page
    assert "function ensureProjectStateHelp(target=document)" in page
    assert "const projectStateTooltipLayer=document.createElement('div')" in page
    assert "function showProjectStateTooltip(target)" in page
    assert "event.stopImmediatePropagation();ensureProjectStateHelp(target);showProjectStateTooltip(target)" in page
    assert "void show().then(()=>{if(controller.signal.aborted||currentProjectId!==selected())return;ensureProjectStateHelp(summary);enhanceProjectDelivery()" in page
    assert "projectSummaryText('legendTitle')" in page
    check_copy('projectSummaryUI.legendTitle', 'Status possíveis do projeto')
    check_copy('projectSummaryUI.COMPLETED_WITH_ATTENTION', 'Processamento concluído com pendências')


def test_project_state_card_reflects_status_without_error_red():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "function projectStatusTone(status)" in page
    assert "RUNNING:'transferring'" in page
    assert "READY:'audited'" in page
    assert "COMPLETED_WITH_ATTENTION:'waiting'" in page
    assert 'project-state-${projectStatusTone(data.status)}' in page
    project_styles = page[page.index('.migration-project-state-card.project-state-neutral'):page.index('@media(max-width:1150px)')]
    assert "project-state-error" not in project_styles
    assert "#7f1d1d" not in project_styles


def test_source_selector_distinguishes_completed_empty_inventories_and_uses_done_label():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "COMPLETED:['DONE','completed']" in page
    assert "COMPLETED_EMPTY:['DONE','completed-empty']" in page
    assert "PARTIAL:['PARTIAL','partial']" in page
    assert ".source-status-completed-empty" in page
    assert ".source-status-partial" in page


def test_source_summary_replaces_internal_object_states_with_destination_comparison():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "function destinationReconciliationMarkup" in page
    assert "sourceReconciliation." in page
    assert "found_objects" in page and "missing_bytes" in page
    assert "destination-difference" in page


def test_console_uses_sse_invalidation_with_targeted_refresh_and_polling_fallback():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "new EventSource('/api/stream/operations')" in page
    assert "connection.addEventListener('change',event=>{\n        if(stream!==connection)return;" in page
    assert "apiReadCache.clear()" in page
    assert "setTimeout(flush,350)" in page
    assert "if(view==='queue')" in page and "loadDiscoveryQueue()" in page
    assert "sourceEditorOpen()" in page
    # SSE supplements rather than replaces the resilient polling path.
    assert "function pollOperationalMessages()" in page
    assert "setInterval(pollOperationalMessages,30000)" in page
    assert "const sseSupported=Boolean(window.EventSource)" in page
    assert "if(!sseSupported||document.hidden||window.raijinUpdateSession?.active()||stream)return" in page
    assert "if(Date.now()-disconnectedAt>=60000&&fallbackTicks%3!==0)return" in page
    assert "schedule({kind:'RESYNC',topics:['operations','sources','waves','queue','tasks','events','discovery']})" in page


def test_wave_refresh_decorates_before_paint_and_keeps_history_off_critical_path():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert page.index("window.raijinDecorateWaveTable?.();") < page.index("waveRenderedRows=rows;waveRenderedKey=renderKey")
    assert "window.raijinDecorateWaveTable=()=>{" in page
    assert "normalizeWaveActions();\n  };" in page
    assert "if(!paging&&selectedSource)void loadPipelineHistory();" in page


def test_project_picker_uses_lightweight_list_without_reloading_on_source_selection():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "RaijinPanelReads.fetchLong('/api/migration-projects?selector=true',{signal:controller.signal,priority:0,managedRead:true})" in page
    assert "RaijinPanelReads.fetchLong('/api/migration-projects?selector=true',{signal:controller.signal,managedRead:true})" in page
    assert "document.addEventListener('raijin:source-changed',()=>load().catch(()=>{}))" not in page


def test_realtime_migration_refresh_and_timeout_notices_are_coalesced():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "const migrationReads=new Map(),migrationLastStarted=new Map(),migrationReadSpacingMs=5000" in page
    assert "if(family==='pipeline-history')" in page
    assert "if(active.started)return read(historyGap);" in page
    assert "active.historyGap ||= historyGap;" in page
    assert "}else active.dirty=true;" in page
    assert "if(!entry.dirty||document.hidden" in page
    assert "readMigration('tasks',()=>loadTasks())" in page
    assert "readMigration('waves',()=>loadWaves())" in page
    component = (ROOT / "app/static/console-pipeline-history.js").read_text(encoding="utf-8")
    assert 'RaijinPanelReads.create({' in component
    assert 'contextKey: context' in component
    assert 'loadPipelineHistoryWithoutRecovery' not in page
    assert "if(timeout&&now-(transientNoticeTimes.get(noticeKey)||0)<120000)return" in page
    assert "A tela manterá os últimos dados disponíveis" in page


def test_restore_queue_uses_stage_statistics_instead_of_batch_job_counters():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    renderer = page.split('// Day-to-day operations are two independent flows.', 1)[1].split('// Make efetivo-time semantics explicit', 1)[0]
    assert "${stageCell(wave,'restored')}" in renderer
    assert "${stageCell(wave,'transferred')}" in renderer
    assert "${failureCell(wave)}" in renderer
    assert '<th scope="col">Batch</th>' not in renderer
    assert "w.status==='READY_FOR_RESTORE'" in renderer


def test_console_shows_realtime_state_and_filters_project_scoped_changes():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "syncIndicator.id='console-sync-indicator'" in page
    assert "setSyncState('connected')" in page
    assert "setSyncState('reconnecting')" in page
    assert "Promise.all(work).then(markSynced)" in page
    assert "project&&window.raijinSelectedProjectId&&project!==String(window.raijinSelectedProjectId)" in page
    assert "if(view==='queue'){const work=[];if(queue&&!published('transfer-queue'))" in page
    assert "if(view==='dashboard'){if(projectRelevant)" in page
    assert "catalogChanged&&(forceSourceCatalog||!published('sources'))" in page
    assert "refreshSources?readMigration('sources',()=>loadSources())" in page


def test_console_phase_two_releases_hidden_realtime_work_and_bounds_api_reads():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "const API_READ_CACHE_MS=5_000,API_READ_TIMEOUT_MS=30_000" in page
    assert "timeoutError.code='API_READ_TIMEOUT'" in page
    assert "if(apiReadCache.get(requestPath)===cacheEntry)apiReadCache.delete(requestPath)" in page
    assert "const previous=stream;stream=null;previous.close();setSyncState('paused')" in page
    assert "schedule({kind:'READY_SYNC',topics:['operations','sources','waves','queue','tasks','events','discovery']})" in page
    assert "connection.addEventListener('ready',()=>{\n        if(stream!==connection)return;" in page
    assert "bySource&&source&&source!==String(selectedSource||'')" in page
    assert "if(change.kind==='RESYNC'||change.kind==='READY_SYNC')pending.fullRefresh=true" in page
    assert "if(view==='migrations'&&visibleRelevant&&sourceEditorOpen()){pending.deferred=true;return}" in page
    assert "if(!visibleRelevant)return;\n      invalidateCompletedApiReads()" in page
    assert "cached.pending||cached.expiresAt>Date.now()" in page
    assert "cacheEntry.pending=false;cacheEntry.expiresAt=Date.now()+API_READ_CACHE_MS" in page
    assert "relevant||catalogChanged" in page
    assert "work.push(readMigration('source-summary',()=>loadSummary()))" in page
    assert "void sourceRefresh.then(()=>{" in page
    assert "if(!sourceEditorOpen()&&pending.deferred)" in page
    summary=page[page.index('async function loadSummary(){'):page.index('function destinationReconciliationMarkup(')]
    assert summary.index('await readOperationalSourceSummary(sourceId)') < summary.index(
        "if(String(selectedSource||'')!==sourceId||String(window.raijinSelectedProjectId||'')!==projectId)return"
    ) < summary.index('retainSourceInventoryValues(raw,sourceId,projectId)')


def test_project_summary_cards_fill_the_available_width_without_manual_gaps():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    styles = page[page.index('.migration-project-summary{'):page.index('.migration-project-centered-card .migration-project-state')]
    assert "width:100%" in styles
    assert "grid-template-columns:minmax(155px,1.45fr)" in styles
    assert "minmax(225px,2fr)" in styles
    assert "align-items:stretch" in styles
    assert ".migration-project-summary>.metric" in styles
    assert "width:100%!important" in styles
    assert "max-width:none!important" in styles
    assert "margin:0!important" in styles
    assert "grid-column:auto!important" in styles


def test_project_summary_uses_large_values_and_internal_metric_divisions():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "min-height:135px" in page
    assert ".migration-project-primary-value" in page
    assert ".migration-project-centered-card .migration-project-state,.migration-project-centered-card .migration-project-primary-value{position:absolute;top:50%;left:50%" in page
    assert page.count('metric migration-project-centered-card') == 4
    assert ".migration-project-dual>span+span{border-left:" in page
    assert "migration-project-inventory-footer\">${escape(t('migrationDisplay.discovery',{time:data.discovery_elapsed_seconds==null?'—':duration(data.discovery_elapsed_seconds)" in page
    assert ".migration-project-inventory-footer{text-align:center}" in page
    assert "migration-project-cost-value" in page
    assert ".migration-project-dual b{max-width:100%;margin:0;color:#fff;font-size:clamp(1rem,1.5vw,2.09rem)" in page
    assert "minmax(225px,2fr) minmax(205px,1.85fr)" in page
    assert "font-size:clamp(1rem,1.5vw,2.09rem);line-height:1.05;white-space:nowrap" in page
    assert ".migration-project-cost-value{color:#fff;font-size:clamp(1.55rem,2vw,2.25rem)!important" in page


def test_project_summary_hides_duplicate_discovery_total_and_shows_delivery_percentages():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert ".migration-project-summary~p.hint{display:none}" in page
    assert "function enhanceProjectDelivery()" in page
    assert "migration-project-delivery-percent" in page
    assert "done*100/total" in page
    assert "part.querySelector('b')?.after(label)" in page
    assert "minimumFractionDigits:2,maximumFractionDigits:2" in page


def test_selected_source_shows_its_observed_s3_bucket_region_next_to_discovery_origin():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "bucket-region-tag" in page
    check_copy('migrationSource.bucket', 'Bucket: {{region}}')
    check_copy('migrationSource.regionHint', 'Região real retornada pelo S3 HeadBucket')
    assert "bucket.dataset.popupText=copy(observed?'regionHint':'unknownHint')" in page
    assert page.index("const origin=discovery.mode?tag(") < page.index("const bucket=tag('bucket-region-tag")


def test_source_selector_uses_name_only_and_context_tags_are_in_the_heading():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="source-context-tags"' in page
    assert 'class="source-inventory-heading"' in page
    assert 'visible.map(x=>`<option value="${x.id}">${escape(x.name)}</option>`)' in page
    assert "<b>Prefixos S3</b>" in page


def test_selected_source_reuses_tier_chart_instead_of_tags():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert "source-storage-tier" not in page
    assert "const tiers=summary.storage_class_sizes" in page
    assert "RaijinS3TierChart.metricSelector()" in page
    summary=page[page.index('async function loadSummary(){'):page.index('function destinationReconciliationMarkup(')]
    assert "sourceTransferModeTag(" not in summary and "renderSourceTierChart(summary)" in summary


def test_deactivating_a_source_keeps_it_selected_and_visible_for_history():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    handler = page[page.index("async function removeOrDeactivateSource"):page.index("let sourceMessageRotationTimer")]
    assert "'/deactivate'" in handler
    assert "sourceSelect.value=selectedSource" in handler
    assert "await selectSource()" in handler
    assert "sourceDisplayName" in page
    assert "source-deactivated-marker" in page
    assert "⏸️" in page


def test_wave_cost_estimate_and_connection_pricing_are_available_in_modals():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="cost-pricing-modal"' in page
    assert 'id="wave-cost-modal"' in page
    assert "editCostPricing" in page
    assert "showWaveCost" in page
    assert "Estimativa de custo" in page


def test_continuous_lane_queue_exposes_priority_and_idle_diagnosis():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "priority_bands" in page
    assert "oldest_wait_seconds" in page
    assert "idle_diagnosis" in page
    assert "next_decision" in page
    assert "Próxima decisão Raikou:" in page
    assert "handoff_reservations" in page
    assert "handoff(s) crítico(s) reservado(s)" in page
    assert "Prioridades:" in page


def test_reprocess_uses_compact_preview_instead_of_loading_the_wave_report():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    handler = page[page.index("async function waveAction"):page.index("function scopedPanelLoader", page.index("async function waveAction"))]
    assert "/api/waves/${id}/reprocess-preview" in handler
    assert "/api/waves/${id}/report" not in handler
    assert "closeWaveReportModal()" in handler


def test_import_restore_validation_requires_operator_release_after_per_object_evidence():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    history = (ROOT / "app/static/console-pipeline-history.js").read_text(encoding="utf-8")
    assert "preview.single_wave_validation_required" in page
    assert "payload.validate_single_wave=true" in page
    assert "confirmWaveReprocess('validate','validateOnly',affected,true)" in page
    check_copy('waveReprocess.validateOnly', 'Validar apenas esta wave')
    assert "run.restore_validation_wave_id" in history
    assert "run.restore_validation_can_release" in history
    assert "bindKey(button,'release')" in history
    check_copy('migrationPipelineHistory.release', 'Liberar próximas waves')
    assert "/restore-validation/release" in page


def test_queue_restore_panel_hides_completed_waves_but_migrations_keeps_history():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "w.status!=='COMPLETED'&&(restoreStates.has(w.status)||w.restore?.requested_at||w.status==='READY_FOR_RESTORE')" in page
    assert "async function loadWaves" in page


def test_restore_queue_uses_availability_as_progress_without_redundant_labels():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    restore_renderer = page.split("// Day-to-day operations are two independent flows.", 1)[1].split("// Make efetivo-time semantics explicit", 1)[0]

    assert "restoreBadge" not in restore_renderer
    assert "wave.task_kind" not in restore_renderer
    assert "PARTIAL RESTORE" not in restore_renderer
    assert "const simplifiedRestoreStateTooltip" in page
    assert 'data-rich-help="${escape(simplifiedRestoreStateTooltip())}"' in page


def test_restore_and_continuous_lane_panels_share_the_top_row_and_details_span_below():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert ".queue-operations-grid{" in page
    assert "display:grid;grid-template-columns:repeat(2,minmax(0,1fr))" in page
    assert "align-items:stretch;min-width:0;max-width:100%" in page
    assert "grid-template-columns:minmax(0,1fr);align-items:start" in page
    assert ".queue-lane-details{grid-column:1/-1" in page
    assert ".queue-lane-details .lane-dispatches .queue-table-wrap{max-height:none" in page
    assert "const dispatchesOpen=$('#transfer-queue .lane-dispatches')?.open??false" in page
    assert '<h4 class="lane-raijus">' in page
    assert "${dispatchesOpen?' open':''}" in page
    assert '<div class="raiju-sources">' in page
    assert "laneCopy('waiting')" in page
    assert "laneCopy('target')" in page
    assert "reference_mbps_basis" in page
    assert '--raikou-accent:#d97706' in page
    assert '--raiju-accent:#22d3ee' in page
    assert '<span class="queue-panel-tag">Raiju</span>' in page
    assert """<h3>${laneCopy('details')} ${laneHelp('details')}</h3>""" in page
    assert "laneCopy('detailsIntro')" not in page
    assert '.lane-backlog-copying{background:#d946ef}' in page
    assert '.lane-dispatches{border-top:0}' in page
    assert '.restore-operation .queue-table-wrap{width:100%;overflow-x:auto' in page
    assert '.queue-cell-line{display:block;white-space:nowrap}' in page
    assert '.lane-decision-lines{display:grid;gap:.12rem;margin:.3rem 0 0 1.65rem' in page
    assert '<span class="lane-decision-title"><strong>${title}</strong></span>' in page
    assert "decision(laneCopy('decisionReady'),laneCopy('itemPriority',{size:bytes(next.size_bytes||0),score:fmt(next.priority_score)" in page


def test_raiju_lane_cards_and_tables_expose_contextual_help():
    import json

    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'data-popup-text="${laneCopy(\'help.\'+key)}"' in page
    steps = ("eligible", "retry", "waiting", "copying")
    columns = ("time", "batch", "target", "priority", "state", "reason")
    for locale in ("en-US", "pt-BR"):
        catalog = json.loads((ROOT / f"app/static/locales/{locale}.json").read_text(encoding="utf-8"))
        for key in (*steps, *columns, "leased", "details", "eta"):
            assert catalog[f"transferLane.{key}"]
            assert catalog[f"transferLane.help.{key}"]
        for key in ("raijuInfo", "idleInfo", "copiedBytes", "fileSize", "speed", "decisionReady", "itemPriority"):
            assert catalog[f"transferLane.{key}"]
    for key in steps:
        assert f"<strong>${{laneCopy('{key}')}} ${{laneHelp('{key}')}}" in page
    assert 'class="lane-backlog-legend"' not in page
    assert "<b>${bytes(leasedBytes)}</b><small>${laneCopy('leasedCount',{count:fmt(leased)})}" in page
    assert """<span class="lane-flow-title">${laneCopy('leased')}</span>${laneHelp('leased')}""" in page
    assert '.lane-flow-step.leased{border-color:#d946ef}' in page
    assert '.lane-flow-step.waiting,.lane-flow-step.copying{border-color:var(--raiju-accent,#22d3ee)}' in page
    assert page.rfind('.lane-flow-step.waiting,.lane-flow-step.copying') > page.find('.lane-flow-step.waiting{border-color:#64748b}')
    assert '.lane-flow-step.leased strong{display:grid;grid-template-columns:minmax(0,1fr) 17px' in page
    assert "<strong>Taxa de referência ${laneHelp(" not in page
    assert "${laneCopy('eta')} ${laneHelp('eta')}" in page
    assert '<output class="lane-live-rate">${fmt(rate)} Mbps</output>' in page
    assert """<p class="hint"><span>${laneCopy('nominal',{size:bytes(lane.bytes||0)""" in page
    assert '<span>${rateBasisLabel}: <output class="lane-live-rate">' in page
    assert '${readyBytes>0?`<span class="lane-backlog-ready"' in page
    assert '${leasedBytes>0?`<span class="lane-backlog-copying"' in page
    assert '${retryBytes>0?`<span class="lane-backlog-retry"' in page
    assert '.lane-backlog-rail span{min-width:2px}' not in page
    for key in columns:
        assert f"""<span class="lane-table-heading">${{laneCopy('{key}')}} ${{laneHelp('{key}')}}""" in page
    assert "laneCopy('detailsIntro')" not in page
    assert "laneCopy('raijuInfo'," in page and "laneCopy('idleInfo'," in page
    assert ".lane-table-heading{display:inline-flex" in page


def test_cost_estimation_is_configured_with_aws_settings():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="set-cost-estimation"' in page
    cost_section = page.split('id="settings-cost-estimation"', 1)[1].split('</section>', 1)[0]
    assert 'data-settings-anchor="settings-aws"' in cost_section
    assert "onclick=\"saveSettings('cost')\"" in cost_section
    assert "costEstimationEnabled" in page
    assert "estimativa de custo está desabilitada" in page
    assert "wave-cost-action" in page


def test_aws_settings_put_public_pricing_after_cost_estimation():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "sectionId==='settings-aws'" in page
    assert "left.id==='global-pricing-settings'?1" in page
    assert "source-cost-action" in page
    assert page.count("button.textContent='💰 Custo'") == 1  # Wave keeps its text label.
    assert 'onclick="showSourceCost()">Custo</button>' in page
    assert "button.textContent='💲'" not in page


def test_running_tasks_are_not_rendered_as_alerts_but_stale_leases_are():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    health = (ROOT / "app/static/console-health-panels.js").read_text()
    observation = (ROOT / "app/static/console-observability-panel.js").read_text()
    assert "tarefa(s) em execução" not in page
    assert "stale > 0" in health and "ticker.expiredOne" in health and "ticker.expiredMany" in health
    check_copy('ticker.expiredOne', 'lease expirado')
    assert "path: '/api/observability'" in observation


def test_deep_audit_panel_keeps_terminal_results_visible():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "Nenhuma auditoria profunda registrada." in page
    assert "SUCCEEDED:'Concluída'" in page
    assert "a.elapsed_seconds" in page
    assert "a.completed_at" in page
    assert ".audit-progress.completed" in page
    assert "deepAuditExpandedTasks" in page
    assert "audit-progress-collapsible" in page
    assert "audit-progress-active" in page
    assert "a.task_state===" in page and "RUNNING" in page
    assert "a.project_name||a.source_name" in page
    assert "| #${a.wave_id}:" in page


def test_cost_estimation_supports_public_aws_prices_and_per_connection_overrides():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="global-pricing-settings"' in page
    assert 'id="set-cost-pricing-auto-refresh"' in page
    assert 'id="set-cost-pricing-refresh-days"' in page
    assert "refreshGlobalAwsPricing" in page
    assert "aws_public:'publicPricing'" in page
    assert 'id="cost-include-aws-transfer-out"' in page


def test_public_aws_pricing_controls_are_visible_when_cost_estimation_is_enabled():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "classList.toggle('hidden',!costEstimationEnabled)" in page
    assert "if(costEstimationEnabled)await loadGlobalAwsPricing()" in page
    assert 'class="global-pricing-toolbar"' in page
    assert 'class="toggle-box global-pricing-auto-toggle"' in page
    assert 'class="global-pricing-auto-label"' in page
    assert "#global-pricing-settings .global-pricing-auto-toggle{display:inline-flex!important" in page
    assert "grid-template-columns:auto minmax(230px,1fr) auto auto" in page


def test_cost_pricing_can_show_collected_public_rates_and_modals_lock_background_scroll():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="public-pricing-modal"' in page
    assert "showCollectedPublicPricing" in page
    assert "Ver valores coletados" in page
    assert 'id="global-pricing-settings"' in page
    assert 'id="cost-include-oci-costs"' in page
    assert "body.modal-open{overflow:hidden}" in page
    assert "syncModalScrollLock" in page
    assert 'class="public-pricing-outbound-label"' in page
    assert ".public-pricing-outbound{display:grid;grid-template-columns:auto minmax(0,auto) auto" in page
    assert ".public-pricing-outbound input{width:auto!important;margin:0;align-self:center}" in page


def test_collected_public_pricing_opens_before_the_two_independent_reads():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    start = page.index("async function showCollectedPublicPricing")
    handler = page[start:page.index("\nasync function saveCostPricing", start)]
    opening = handler.index("openModal('#public-pricing-modal')")
    assert opening < handler.index('readPublicPrices(signal)')
    assert opening < handler.index("readRuntimeSettings(signal)")
    assert "renderCollectedPublicPricing(select.value)" in handler
    assert 'id="public-pricing-region"' in page
    assert "unitRateMoney" in page


def test_cost_symbols_show_hover_summary_and_keep_clickable_detail():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "loadWaveCostTooltip" in page
    assert "loadSourceCostTooltip" in page
    assert "costTooltip(data)" in page
    assert ".cost-action[data-cost-help]:hover::after" in page
    assert "t('migrationCost.tooltipSummary'" in page


def test_wave_creation_uses_one_shared_action_for_every_method():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="wave-create-submit"' in page
    assert 'onclick="submitSelectedWaveMethod()" disabled>Salvar nova configuração</button>' in page
    assert 'onclick="openWaveConfigurations()" disabled>Configurar onda</button>' in page
    assert 'id="wave-creation-empty"' in page
    assert "function syncSourceDependentControls" in page
    assert "queueAll.disabled=true" in page
    assert "function submitSelectedWaveMethod()" in page
    assert "manual:'#wave-form'" in page
    assert "automatic:'#automatic-wave-form'" in page
    assert "prefix:'#prefix-wave-form'" in page
    assert "'priority-import':'#priority-import-wave-form'" in page
    assert "'import-pipeline':'#import-pipeline-wave-form'" in page
    assert "dynamic:'#dynamic-wave-form'" in page
    assert 'value="priority-import">Importar lista de um arquivo' in page
    assert 'value="objects">Importar arquivo' in page
    assert 'value="prefixes">Especificar prefixo' in page
    assert 'id="priority-import-file"' in page
    assert 'id="import-pipeline-file"' in page
    assert "prioritized-import/preview" in page
    assert "prioritized-import`,{method:'POST'" in page
    assert "waves/import-pipeline" in page
    assert "storageClasses=(d.storage_classes||[]).map" in page
    assert "d.storage_classes" in page
    assert "<h3>Onda manual</h3>" not in page
    assert "<h3>Ondas por prefixo S3</h3>" not in page
    assert "<h3>Criação dinâmica</h3>" not in page


def test_global_operational_ticker_uses_lightweight_alert_endpoint():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    start = page.index("async function refreshOperationalMessages")
    handler = page[start:page.index("\nlet activeSettingsTopic", start)]
    assert "start('alerts','/api/operational-alerts',{managedRead:true" in handler
    assert 'RaijinPanelReads.fetchLong(path,{signal:entry.controller.signal,...options})' in handler
    assert "api('/api/operations')" not in handler
    assert "api('/api/observability')" not in handler


def test_wave_configuration_keeps_validation_and_allows_multiple_continuous_runs():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    script = (ROOT / "app/static/wave-configurations.js").read_text(encoding="utf-8")
    assert "source?.pipeline_wave_creation_locked" in script
    assert "['dynamic','import-pipeline'].includes(option.value)" in script
    assert "if(!form.reportValidity())return say(" in page
    assert "if(source.pipeline_wave_creation_locked&&!['dynamic','import-pipeline'].includes(method))" in page
    assert 'Execute um re-discovery que encontre novos objetos antes de criar outras ondas.' not in page


def test_dynamic_wave_creation_acknowledges_request_without_blocking_wave_list():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "function setDynamicWaveCreationBusy(busy,message=" in page
    assert "Criando waves…" in page
    assert "if(!action.classList.contains('wave-create-busy'))action.dataset.idleText=action.textContent" in page
    start = page.rindex("async function submitDynamicWaves")
    handler = page[start:page.index("const submitAutomaticWaveFormWithoutStorageClass=", start)]
    assert "setDynamicWaveCreationBusy(true)" in handler
    assert "setDynamicWaveCreationBusy(false);submitting=false" in handler
    assert "void watchInitialDynamicPipelineWave" in handler
    assert "renderPendingDynamicPipeline" not in page
    assert "dynamic-wave-size" in page
    assert "max_bytes:maxBytes" in handler
    assert "/waves/dynamic-preview" not in handler
    assert "copy('inventoryCount',{count:fmt(count)})" in handler
    check_copy("incrementalConfig.creation.inventoryCount", "O inventário da origem registra")
    watcher = page[page.index("async function watchInitialDynamicPipelineWave"):start]
    assert "/pipeline-history" not in watcher
    assert "RaijinPanelReads.fetchLong" in watcher
    assert "/pipeline-runs/${runId}/launch" in watcher
    assert "loadPipelineHistory()" in handler
    assert ".wave-create-busy::before" in page


def test_import_pipeline_recovery_action_is_visible_in_history():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    component = (ROOT / "app/static/console-pipeline-history.js").read_text(encoding="utf-8")
    assert "run.planner_version !== 'v5-import-list'" in component
    assert "bindKey(button,'recover')" in component
    check_copy('migrationPipelineHistory.recover', 'Reassimilar pipeline')
    assert 'button.dataset.pipelineRecoveryRunId = String(run.id)' in component
    assert "#pipeline-history th:last-child,#pipeline-history td:last-child{display:none}" not in page
    assert "#pipeline-history{overflow-x:auto}" in page


def test_buttons_use_content_width_and_standard_horizontal_spacing():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "width:max-content!important" in page
    assert "padding-left:1em!important" in page
    assert "padding-right:1em!important" in page
    assert "button.hidden{display:none!important}" in page
    assert 'id="waves-queue-all" class="secondary hidden" onclick="queueAllPlannedWaves()" disabled' in page
    assert "queueAll.classList.toggle('hidden',!operational)" in page
    assert 'id="source-validate-destination"' in page
    assert 'id="source-edit-action"' in page


def test_operational_history_emphasizes_selected_source_in_title():
    page = Path("app/static/index.html").read_text()

    assert 'id="operational-history-source"' in page
    assert "function syncOperationalHistorySource()" in page
    assert "'All sources':'Todos os sources'" in page
    assert "`— ${source?.name||allSources}`" in page
    assert "syncOperationalHistorySource();openModal('#operational-history-modal')" in page


def test_migration_tools_are_contextual_footer_modals_with_critical_ticker():
    page = Path("app/static/index.html").read_text()
    assert 'id="operational-statusbar" class="operational-statusbar"' in page
    assert 'id="statusbar-migrations-actions" class="statusbar-actions hidden" data-footer-view="migrations"' in page
    assert 'id="durable-queue-modal" class="modal hidden"' in page
    assert 'id="operational-history-modal" class="modal hidden"' in page
    assert '<section class="card"><h2>Fila durável</h2>' not in page
    assert '<section class="card"><h2>Histórico operacional</h2>' not in page
    assert "function syncStatusbarContext(view)" in page
    assert "function updateOperationalMessages(operations,platform,observability,extra=[])" in page
    assert "setInterval(pollOperationalMessages,30000)" in page
    assert "operationalMessages.length" in page


def test_wave_report_explains_restore_failures_and_supports_evidence_recovery():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "function renderWaveReportOverall" in page
    assert "waveReportText('overall',{state:reportData.status})" in page
    assert "POLL_RESTORE:waveReportText('poll')" in page
    check_copy('migrationWaveReport.overall', 'Status geral:')
    check_copy('migrationWaveReport.poll', 'Polling de disponibilidade')
    assert "wave-report-overall" in page
    assert "function renderRestoreDiagnosis" in page
    assert "restoreDiagnosisCopy('title')" in page
    check_copy('restoreDiagnosisUI.title', 'Processamento do restore')
    assert "restoreDiagnosisMessage" in page
    assert "reportData.polling?.state==='RUNNING')detail=()=>waveReportText('polling')" in page
    assert "PREPARE_STANDARD:waveReportText('prepare')" in page
    check_copy('migrationWaveReport.polling', 'Polling de disponibilidade')
    assert "['code','http','objects','reason','examples']" in page
    assert "label(action,'b','action')" in page
    check_copy('restoreDiagnosisUI.code', 'Código AWS')
    check_copy('restoreDiagnosisUI.action', 'Ação recomendada:')
    assert "retry-restore-evidence" in page
    assert "confirmWaveControl('evidenceConfirm','evidenceAction')" in page
    check_copy('migrationWaveControl.evidenceConfirm', 'Esta ação não cria nem submete um novo restore')


def test_source_modal_keeps_original_full_width_form_layout():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "#source-modal .modal-panel{width:min(1400px,100%)}" in page
    assert 'id="source-form" class="source-form-layout"' in page


def test_final_report_throughput_chart_resolves_its_id_as_a_css_selector():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert "const target=$(`#${targetId}`);if(!target)return;" in page
    assert "Carregar gráfico de throughput e Raijus" in page
    assert "Velocidade do link" in page
    assert "Raijus ativos" in page
    assert "throughput-footer" in page
    assert ">Throughput</strong>" in page
    assert "<b>Util:</b> ${limit?`${fmt(averageRate*100/limit)}%`:tr('unlimited')}" in page
    assert "A utilização é a média de throughput em relação ao limite configurado." not in page
    assert 'id="source-throughput-chart-action"' in page
    assert "status.textContent=sourceChartText('loading')" in page
    assert "if(preserve||button)target.append(status);else target.replaceChildren(status)" in page
    assert "target.querySelector('.source-throughput-publication-note button, #source-throughput-chart-action')" in page
    assert """if(current()){
        context.loadingSeries=false;context.seriesNotice=context.seriesResync=null;
        if(button?.isConnected)button.disabled=false;
      }""" in page
    assert "action?.replaceWith(target)" not in page
    assert 'id="source-throughput-chart" class="source-throughput-chart" aria-live="polite"><button' in page
    assert "throughput-observed" in page
    assert "throughput-range" not in page
    assert ".throughput-chart text{fill:#dbeafe}" in page
    assert "const rateMaximum=Math.max(limit*1.1" in page
    assert "point.average_active_raijus" in page
    assert "point.provenance==='MEASURED'" in page


def test_final_report_correlates_link_occupancy_with_active_raijus():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert "Desempenho, throughput e Raijus ativos" in page
    assert "loadSourceRaijuCorrelationChart" not in page
    assert "source-raiju-correlation-chart" not in page
    assert "point.average_active_raijus" in page
    assert "raiju-workers-observed" in page
    assert "Tracejado: histórico reconstruído" in page
    assert "Sólido: medido" in page
    assert "<b>Raijus:</b> ${tr('min')}." in page


def test_discovery_queue_uses_shared_pager_for_six_executions():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    discovery = (ROOT / "app/static/console-discovery-panel.js").read_text()
    assert "rows.length <= (legacy ? 5 : 6)" in discovery
    assert "RaijinListPagination?.mount" in discovery
    assert "pager?.update({number:page, pages:data.pages})" in discovery
    assert "data-discovery-queue-link" in page
    assert "Pesquisa Intelligent-Tiering (HeadObject)" in page


def test_discovery_queue_offers_confirmed_cancellation_for_active_jobs():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "data-cancel-discovery-job" in page
    assert "['READY','RUNNING'].includes(j.state)" in page
    assert "t('migrationDiscovery.cancelConfirm',{id" in page
    assert "confirmLabel:t('migrationDiscovery.cancelAction')" in page
    assert "api(`/api/discovery-jobs/${id}/cancel`,{method:'POST'})" in page


def test_discovery_queue_uses_a_compact_checkpoint_placeholder_for_historic_jobs():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'data-popup-text="${escape(copy(\'noCheckpoint\'))}"' in page
    assert "Sem checkpoint individual<br>em execução histórica" not in page
    assert "#discovery-queue th:nth-child(5),#discovery-queue td:nth-child(5){width:1%;white-space:nowrap}" in page


def test_final_report_keeps_its_header_visible_and_explains_evidence_metrics():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert 'class="modal-header source-completion-header"' in page
    assert 'class="source-completion-content hint"' in page
    assert ".source-completion-panel{display:flex;flex-direction:column" in page
    assert ".source-completion-content{min-height:0;overflow-y:auto" in page
    assert "function completionHelp(text)" in page
    assert "Acima do modelo de link ${completionHelp(" in page
    assert "Itens com retry ${completionHelp(" in page
    assert "Lane contínua ${completionHelp(" in page
    assert "Entrega OCI ${completionHelp(" in page
    assert "source-completion-footnote" in page


def test_operational_top_alerts_are_dismissible_without_removing_the_footer_condition():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert "const dismissedTopAlerts=new Set()" in page
    assert "function dismissTopAlert(key)" in page
    assert "function renderTopAlerts(alerts)" in page
    assert 'class="alert-dismiss"' in page
    assert "if(!activeKeys.has(key))dismissedTopAlerts.delete(key)" in page
    health = (ROOT / "app/static/console-health-panels.js").read_text()
    assert "window.updateOperationalMessages?.(data, platform, observation)" in health
    assert "renderTopAlerts(alerts)" in page


def test_missing_backup_alert_requires_two_consecutive_status_snapshots():
    decoder = (ROOT / "app/static/console-host-signals.js").read_text()
    health = (ROOT / "app/static/console-health-panels.js").read_text()
    assert "platform.generated_at !== lastSample" in decoder
    assert "consecutiveMissingBackupSnapshots >= 2" in decoder
    assert "const missingBackupConfirmed = RaijinHostSignals.backupTracker()" in health


def test_public_project_links_use_current_repository_name():
    repository_url = "github.com/wuilber002/raijin-data-migration"
    assert repository_url in (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert repository_url in (ROOT / "README.md").read_text(encoding="utf-8")
    assert repository_url in (ROOT / "terraform/orm/schema.yaml").read_text(encoding="utf-8")
    assert repository_url in (ROOT / "terraform/orm/variables.tf").read_text(encoding="utf-8")


def test_flight_board_modal_has_only_one_vertical_scroll_container():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert "#flight-board-modal .modal-panel{display:flex;flex-direction:column" in page
    assert "max-height:calc(100vh - 2rem);overflow:hidden" in page
    assert "#flight-board-content{min-height:0;max-height:none;overflow-y:auto;overflow-x:hidden}" in page
    assert "Lane contínua de transferência" in page
    assert "flight-board-transfer-lane" in page
    assert "filter(phase=>phase.kind!=='TRANSFER')" in page


def test_activity_auto_refresh_is_a_compact_horizontal_control():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert 'class="toggle-box activity-auto-refresh-toggle"' in page
    assert 'class="activity-auto-refresh-label"' in page
    assert ".activity-auto-refresh-toggle{display:inline-flex!important;flex-direction:row!important" in page
    assert ".activity-actions .field{display:flex;flex-direction:row;align-items:center" in page
    assert ".activity-actions #activity-refresh-seconds{width:auto;" in page


def test_aws_connection_actions_are_compact_and_region_never_wraps():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert "action('🌐','Roles e perfis regionais'" in page
    assert "action('💰','Tarifas'" in page
    assert "action('🔄','Sincronizar Secret'" not in page
    assert "action('📋','Pré-check'" in page
    assert "action('📄','Templates de permissões das roles'" in page
    assert "c.sources?'🗄️':'🗑️'" in page
    assert "limits.textContent='🎚️'" in page
    assert ".aws-connection-actions{display:flex;align-items:center;gap:.28rem" in page
    assert ".aws-connection-action{display:inline-flex!important" in page
    assert '#aws-connections th:nth-child(3),#aws-connections td:nth-child(3){min-width:92px;white-space:nowrap}' in page


def test_flight_board_supports_manual_refresh_and_bounded_loading():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    component = (ROOT / "app/static/console-flight-board.js").read_text(encoding="utf-8")
    reads = (ROOT / "app/static/console-panel-reads.js").read_text(encoding="utf-8")
    english = (ROOT / "app/static/locales/en-US.json").read_text(encoding="utf-8")

    assert 'id="flight-board-refresh"' in page
    assert 'onclick="refreshFlightBoard()"' in page
    assert 'src="/static/console-flight-board.js"' in page
    assert "asyncPreparation: true, managedRead: true" in component
    assert "timeoutMs: 45000" not in component
    assert "window.uiText?.(text)||text" in page
    for message in ("Montando a timeline…", "Consolidando as janelas persistidas de restore e da lane contínua.", "Atualizando…", "Não foi possível atualizar a timeline.", "Tentar novamente", "Timeline global"):
        assert message in english
    assert "reader.reset(); reader.scopeChanged()" in component
    assert "Promise.race" in reads and "request.controller.abort()" in reads
    assert "RESTORE_SAVING:['restore-saving','Tempo economizado no restore']" in page
    assert ".flight-board-phase.restore-saving" in page
    assert ".flight-board-phase.restore-saving{background-color:#16a34a!important;background-image:none!important;opacity:1}" in page
    assert "phase.planned&&!observedSaving?' planned':''" in page
    assert "continues-to-saving" in page
    assert "continues-from-restore" in page
    assert ".flight-board-restore-row .flight-board-phase.restore-saving{top:5px;height:18px}" in page
    assert ".flight-board-restore-row .flight-board-phase{top:5px;height:18px}" in page
    assert "Entrega preservada da tentativa anterior:" in page
    assert "Não representa o andamento deste restore." in page
    assert "function flightBoardWaveProgressLabel" in page
    assert "progress.phase==='Entrega preservada'" in page
    assert "${flightBoardWaveProgressLabel(w,start,end)}" in page
    assert "const wave=phase.wave_tooltip;" in page
    assert "Tier de restore:" in page
    assert "Tempo economizado confirmado:" in page
    assert "Faixa destacada:" in page
    assert "Aguardando despacho para um Raiju." in page
    assert "function flightBoardBars(" in page
    assert "joins-previous" in page and "joins-next" in page
    assert "function flightBoardRestoreSchedule(w)" in page
    assert "Aguardando vaga de restore." in page
    assert "Aguardando drenagem segura da fila contínua." in page
    assert "A data acima indica elegibilidade, não uma submissão programada." in page
    assert "A disponibilidade será calculada após a submissão." in page
    assert "Tempo decorrido / janela máxima:" in page
    assert "Janela máxima prevista:" in page
    assert "Início do restore:" in page


def test_flight_board_repeats_the_time_axis_below_the_restore_rows():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert '${chart}${flightBoardAxis(start,end)}</div><div class="flight-board-table-wrap"><table class="flight-board-table"' in page


def test_refresh_restores_the_current_view_and_selected_source_without_duplicate_loads():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert "showView(initialView,{persist:false,scroll:false,load:false})" in page
    assert "const requested=new URLSearchParams(location.search).get('source')||''" in page
    assert "url.searchParams.set('source',selectedSource)" in page
    assert "await loadSources();" in page
    assert "const settingsWork=Promise.all([loadSettings(),loadOciBuckets(),loadAwsConnections()])" in page
    assert "const activityWork=migrationsVisible?Promise.all([loadTasks(),loadEvents()])" in page


def test_selected_project_is_persisted_in_and_restored_from_the_url():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert "const requestedProjectId=new URLSearchParams(location.search).get('project')||''" in page
    assert "window.raijinSelectedProjectId=/^[1-9]\\d*$/.test(requestedProjectId)?requestedProjectId:''" in page
    assert "url.searchParams.set('project',value)" in page
    assert "url.searchParams.delete('project')" in page
    assert "document.addEventListener('raijin:project-changed',event=>persistProjectSelection(event.detail?.projectId))" in page
    assert "available.some(p=>String(p.id)===projectId)" in page
    assert 'id="queue-project-select"' not in page


def test_reprocess_requires_a_second_explicit_confirmation_when_restore_cost_may_recur():
    import json

    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    copy = json.loads((ROOT / "app/static/locales/pt-BR.json").read_text(encoding="utf-8"))

    assert "confirmWaveReprocess('expired','approve',affected,true)" in page
    assert copy['waveReprocess.approve'] == "Aprovar restore seletivo"
    assert "Somente esse subconjunto" in copy['waveReprocess.expired']
    assert "checkpoints multipart serão preservados" in copy['waveReprocess.expired']
    assert "payload.approve_new_restore=true" in page
    assert "pode gerar cobrança AWS" in copy['waveReprocess.expired']


def test_continuous_transfer_drain_has_global_and_source_controls_with_completion_notice():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert "copy(global.state==='RUNNING'?'globalStop':'resume')" in page
    check_copy('transferDrain.globalStop', 'Parar novas transferências e drenar')
    assert "Parar e drenar transfers" in page
    assert "id='global-transfer-drain-button'" in page
    assert "queue-global-transfer-drain" in page
    assert "const target=$('#global-transfer-drain-button');" in page
    assert "/api/transfer-queue/${stopped?'resume':'drain'}" in page
    assert "/api/sources/${sourceId}/transfer/${stopped?'resume':'drain'}" in page
    assert "copy(pending?'completedWarning':'completedClean'" in page
    check_copy('transferDrain.completedClean', 'Drenagem de transferências concluída')
    check_copy('transferDrain.completedWarning', '{{count}}')
    assert "button.dataset.drainHelp=" in page
    assert 'class="secondary source-transfer-drain-action"' in page
    assert ".transfer-stop-icon{color:#ef4444" in page
    assert "transfer-drain-resume-attention" in page
    assert "copy('resumeGlobal')" in page
    check_copy('transferDrain.resumeGlobal', 'Retomar transferências globais')
    assert "${stopped?'secondary transfer-drain-resume-attention':'secondary'} queue-global-transfer-drain" in page


def test_project_waves_are_aggregated_without_replacing_source_waves():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    check_copy('migrationDisplay.heading', 'Ondas do projeto')
    assert "t('migrationDisplay.filter')" in page
    check_copy('migrationDisplay.filter', 'Filtrar por source')
    assert "/api/migration-projects/${projectId}/waves" in page
    assert "/api/migration-projects/${projectId}/transfer/${stopped?'resume':'drain'}" in page
    check_copy('projectWaveUI.confirmDrain', 'Cópias já em execução serão concluídas')
    assert ".project-waves-filter>span{display:none}" in page
    assert ".project-waves-header{align-items:center;flex-wrap:nowrap}" in page


def test_wave_creation_form_exists_only_inside_configuration_modal():
    from html.parser import HTMLParser

    class CreationLocation(HTMLParser):
        def __init__(self):
            super().__init__()
            self.stack = []
            self.locations = []

        def handle_starttag(self, tag, attrs):
            attrs = dict(attrs)
            if attrs.get('id') == 'wave-creation-card':
                self.locations.append([node_id for _, node_id in self.stack])
            if tag not in {'area', 'base', 'br', 'col', 'embed', 'hr', 'img',
                           'input', 'link', 'meta', 'param', 'source', 'track', 'wbr'}:
                self.stack.append((tag, attrs.get('id')))

        def handle_endtag(self, tag):
            for index in range(len(self.stack) - 1, -1, -1):
                if self.stack[index][0] == tag:
                    del self.stack[index:]
                    break

    page = (ROOT / 'app/static/index.html').read_text(encoding='utf-8')
    tree = CreationLocation()
    tree.feed(page)
    assert len(tree.locations) == 1
    assert 'wave-configurations-modal' in tree.locations[0]
    assert '<h2>Criar ondas</h2>' not in page


def test_source_inventory_actions_match_the_compact_operational_layout():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    script = (ROOT / "app/static/wave-configurations.js").read_text()
    assert "RaijinActionMenu.create(" in script
    assert "toolbar.append(menu)" in script
    assert '<div id="wave-configuration-entry" hidden>' in page
    assert '<section id="wave-configuration-entry"' not in page
    assert "id='source-waves-timeline'" in page
    assert 'onclick="openDiscoveredObjectsModal()"' in page
    assert 'onclick="showSourceCompletion()"' in page
    assert "action.classList.remove('rediscovery');action.classList.add('secondary')" in page


def test_discovery_message_history_opens_outside_the_scrollable_table():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert 'id="discovery-history-modal"' in page
    discovery = (ROOT / "app/static/console-discovery-panel.js").read_text()
    assert 'class="discovery-queue-table-wrap"' in discovery
    assert 'data-discovery-history-job="${job.id}"' in page
    assert "openModal('#discovery-history-modal')" in page
    assert ".discovery-queue-table-wrap{max-width:100%;overflow-x:auto}" in page


def test_project_executive_summary_has_project_button_modal_and_compact_delivery_status_table():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")

    assert 'id="migration-project-executive-summary"' in page
    assert "openProjectExecutiveSummaryModal()" in page
    assert 'id="project-executive-summary-export"' in page
    assert "function exportProjectExecutiveSummaryCsv()" in page
    assert "/executive-summary.csv" in page
    assert "Exportar CSV" in page
    assert "/executive-summary" in page
    assert r"\/api\/migration-projects\/\d+\/executive-summary(?:\?|$)" in page
    assert 'rowspan="2">Status</th>' in page
    assert 'colspan="7">${escape(window.t?.(\'migrationExecutive.aws\')' in page
    assert 'colspan="2">${escape(window.t?.(\'migrationExecutive.oci\')' in page
    assert "Total de arquivos" in page and "Total de dados" in page
    assert "Total OCI" in page and "Total copiado (%)" in page
    assert "${size(data.total_oci_size_bytes)}" in page
    assert "'migrationExecutive.confirmedCount',{count:number(data.total_oci_files)}" in page
    assert "${percent(data.total_copied_percentage)}" in page
    assert ".project-executive-summary-metrics{" in page
    assert "project-executive-summary-table-wrap{max-width:100%;flex:1 1 auto;min-height:0;overflow:auto" in page
    assert "project-executive-summary-table th:first-child,.project-executive-summary-table td:first-child{position:sticky" in page
    assert '`/api/migration-projects/${projectId}/executive-summary`' in page
    assert "const number=value=>value==null?'—':fmt(value)" in page
    assert '<td class="executive-cell-left"><b>${escape(source.source_name)}</b>' in page
    assert "deliveryStatus(source)" in page
    assert 'data-source-summary-reason' in page and 'data-executive-partial' in page
    assert "executive-delivery-status" in page
    assert 'class="executive-cell-right">${number(source.aws?.bucket_files)}</td>' in page
    assert 'data-read-model-state="${escape(model.availability)}"' in page
    assert "Dados desatualizados — última versão preservada." in page
    # An incomplete point may open a manual job's explicit waiting state; it
    # must never enable a synchronous inventory fallback or fake zero CSV.
    assert "exportButton.dataset.projectId=String(projectId);exportButton.disabled=false" in page
    assert '<script src="/static/executive-exports.js"></script>' in page
    assert 'names.map(name=>window.raijinStorageTierIcon(name,totals?.[name],size))' in page
    assert 'class="executive-cell-center executive-tier-cell">${tier(source.aws?.bucket_tier,source.aws?.tier_totals)}</td>' in page
    assert "O CSV executivo v3 contém 16 colunas por origem" in page
    assert "Bucket total size (GB)" not in page
    assert 'class="metric executive-summary-metric"' in page
    assert 'th rowspan="2">${escape(window.t?.(\'migrationExecutive.source\')' in page
    assert ".modal-panel.wide.project-executive-summary-panel{width:min(1800px" in page
    assert "thead tr:first-child th{position:sticky;top:0" in page
    assert "thead tr:nth-child(2) th{position:sticky;top:var(--executive-header-row)" in page
    assert "thead tr:nth-child(2) th:first-child{left:auto" in page
    assert 'executive-summary-metric"><span class="with-help">Projeto' in page
    assert ".executive-summary-metric>b{position:static;grid-row:2;display:flex;align-items:center;justify-content:center" in page


def test_inventory_oci_filter_identifies_snapshot_evidence_not_live_presence():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert 'id="inventory-oci-status"' in page
    assert "oci_status:$('#inventory-oci-status').value" in page
    assert "inventoryText('about')" in page
    check_copy('migrationInventory.about', 'OCI representa a última validação completa do inventário')
    assert "Não validado" in page


def test_project_panels_discard_obsolete_reads_after_project_or_filter_change():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    assert "projectSummaryReadController?.abort()" in page
    assert "projectWavesReadController?.abort()" in page
    assert "projectListReadController?.abort()" in page
    start=page.index("async function loadProjectWaves(){")
    waves=page[start:page.index("    let projectSummaryReadController=",start)]
    assert "const current=()=>projectId===selected()&&projectWaves.dataset.projectId===String(projectId)" in waves
    assert waves.index("if(controller.signal.aborted||!current())return false;") < waves.index("page.validate(data);")
    assert "if(!current()||projectWaves.wavePage?.scope!==JSON.stringify([projectId,prior]))return;" in waves
    assert "projectWaves.dataset.renderSignature===signature&&projectWaves.querySelector('.project-waves-table-wrap')" in page
    assert "if(controller.signal.aborted||projectId!==selected())return;data=retainProjectSummaryValues(data,projectId);window.raijinSelectedProjectName=" in page
    assert waves.index("if(!current())return;",waves.index("transferButton.onclick=")) < waves.index("const result=await api(")


def test_operational_lists_discard_obsolete_project_source_and_filter_reads():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    reader = (ROOT / "app/static/console-panel-reads.js").read_text()
    health = (ROOT / "app/static/console-health-panels.js").read_text()
    discovery = (ROOT / "app/static/console-discovery-panel.js").read_text()
    assert "active?.controller.abort()" in reader
    assert "contextKey:taskPanelContext" in page
    assert "contextKey:eventPanelContext" in page
    assert "const taskPanelContext=()=>JSON.stringify([String(window.raijinSelectedProjectId||''),$('#task-state').value])" in page
    assert "if(displayedTaskContext===taskPanelContext())localizeTaskRows()" in page
    assert "contextKey: context" in discovery and "focusedDiscoveryJobId" in discovery
    assert "const eventPanelContext=()=>JSON.stringify([String(window.raijinSelectedProjectId||''),String(selectedSource||'')])" in page
    assert "if(lastOperationalHistory!==eventPanelContext())return" in page
    assert "node.textContent=t('migrationHistory.'+node.dataset.eventLabel)" in page
    assert "eventPanelReader.scopeChanged()" in page
    assert "path: '/api/tasks?limit=8'" in health
    assert "path: '/api/events?limit=8'" in health
    assert "{signal: request.controller.signal}" in reader


def test_wave_list_shows_persisted_heads_before_expensive_progress_aggregation():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    compact = re.sub(r"\s+", "", page)
    assert "fetchLong(`${path}/heads?limit=${pageSize}&page=${target.number}`,{signal:controller.signal,visible:current,onMeasuredRead:mark=>{headsDisplayed=mark}})" in compact
    assert "headsDisplayed?.(panel.sourceWavePage?.rows)" in page
    assert "Ondas identificadas. Carregando totais e progresso" in page
    assert "const planned=(waveRenderedRows||[]).filter(w=>w.status==='PLANNED')" in page


def test_lightweight_wave_rows_keep_all_actions_without_loading_totals():
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    compact = page[page.index("function renderWaveHeads("):page.index("async function loadWaves()")]
    assert '${waveActionButtons(wave)}' in compact
    assert 'class="wave-status-cell"' in compact
    assert 'data-wave-status="${escape(wave.status)}"' in compact
    assert 'class="help status-help"' in compact
    assert 'window.raijinDecorateWaveTable?.();' in compact
    assert "const statusCell=row.querySelector('.wave-status-cell')||cells[2]" in page
    assert "row?.dataset.waveStatus||row?.querySelector('.wave-status-cell')?.textContent" in page
    assert '${waveActionButtons(rows[index])}' in page  # actions never use retained totals
    assert "button.disabled=!costEstimationEnabled" in page
    assert "Estimativa de custos desativada nas configurações." in page
    assert "if(largeInventory){waveRenderedRows=heads;waveRenderedKey=renderKey}" in page
    assert "const total=heads[0]?.total_waves??heads.length" in page
    assert "if(total>100)largeInventory=true" in page
