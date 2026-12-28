"""Wave control feedback uses current catalogs and never repeats a mutation."""

import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(
    os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests"
)
ACTIONS = ("delete", "queue", "queue_all", "evidence", "pause", "resume", "reprocess")
CONFIRMED = {"delete", "queue_all", "evidence", "reprocess"}


@pytest.fixture
def controls(shell):
    p = shell
    html = Path("app/static/index.html").read_text()
    p.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.selectedSource='17';window.selectedWave=71;window.raijinSelectedProjectId='2';
      window.calls=[];window.notices=[];window.reads=[];window.waveCloseCount=0;
      window.say=(message,level)=>notices.push({message,level});
      window.api=(path,options={})=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.ask=(message,options)=>new Promise(resolve=>{
        $('#confirm-modal-message').textContent=message;
        $('#confirm-modal-submit').textContent=options.confirmLabel;
        $('#confirm-modal').classList.remove('hidden');
        window.answer=resolve;
      });
      window.waveReportOpen=()=>true;
      window.closeWaveReportModal=()=>{waveCloseCount+=1};
      for(const name of ['loadSummary','loadInventory','loadWaves','loadTasks','loadHealth','loadEvents'])
        window[name]=async()=>{reads.push(name);if(window.refreshFailure&&name==='loadWaves')throw new Error('offline')};
      document.body.insertAdjacentHTML('beforeend','<input id="wave-control-draft" value="Salvar &lt;draft&gt;">');
      window.preview={wave_id:71,affected_objects:1234,affected_bytes:40000000000,
        requires_approval:false,single_wave_validation_required:false,single_wave_validation_available:true};
      window.runWaveControl=kind=>kind==='delete'?deleteWave(71):kind==='queue'?queuePlannedWave(71):
        kind==='queue_all'?queueAllPlannedWaves():kind==='evidence'?retryRestoreEvidence(71):waveAction(71,kind);
    }""")
    for prefix in ("const fmt =", "const bytes ="):
        p.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    start = html.index("async function confirmLocalizedAction(")
    p.add_script_tag(content=html[start:html.index("\n}", start) + 2])
    start = html.index("const waveControlCopy=")
    p.add_script_tag(content=html[start:html.index("function reportContext(", start)])
    start = html.index("async function retryRestoreEvidence(")
    p.add_script_tag(content=html[start:html.index("function renderRestoreRequirement(", start)])
    p.add_script_tag(content=Path("app/static/console-panel-reads.js").read_text())
    start = html.index("let reprocessFlight=")
    p.add_script_tag(content=html[start:html.index("function scopedPanelLoader(", start)])
    start = html.index("async function queuePlannedWave(")
    p.add_script_tag(content=html[start:html.index("const loadWavesBase=", start)])
    return p


def begin(p, action):
    p.evaluate("action=>{window.pending=runWaveControl(action)}", action)
    if action == "reprocess":
        p.wait_for_function("calls.length===1")
        p.evaluate("calls[0].resolve(preview)")
    if action in CONFIRMED:
        p.wait_for_function("typeof answer==='function'")


def approve(p, action):
    if action in CONFIRMED:
        p.evaluate("answer(true)")
    p.wait_for_function("calls.some(call=>['POST','DELETE'].includes(call.options.method))")


def resolve_action(p, action, count=1234):
    result = {
        "delete": {"wave_id": 71, "objects_returned": count},
        "queue": {"wave_id": 71, "status": "READY_FOR_RESTORE"},
        "queue_all": {"queued": count},
        "evidence": {"affected_objects": count},
        "pause": {"wave_id": 71, "status": "PAUSED"},
        "resume": {"wave_id": 71, "status": "TRANSFER_DRAINING"},
        "reprocess": {"affected_objects": count, "validation_wave_id": 81},
    }[action]
    p.evaluate("result=>calls.at(-1).resolve(result)", result)
    p.evaluate("pending")


def expected_success(p, action):
    return p.evaluate("""action=>{
      const count=fmt(1234);
      const key={delete:'deleted',queue:'queueOne',queue_all:'queueMany',evidence:'evidenceQueued'}[action];
      if(key)return waveControlCopy(key,{id:71,count,status:'READY_FOR_RESTORE'});
      if(action==='reprocess')return waveActionCopy('requeued',{id:71,objects:count})+' '+waveActionCopy('retained');
      return waveActionCopy('updated',{id:71,status:action==='pause'?'PAUSED':'TRANSFER_DRAINING'});
    }""", action)


@pytest.mark.parametrize("action", ACTIONS)
@pytest.mark.parametrize("outcome", ["confirmed", "refresh_failed", "uncertain"])
@pytest.mark.parametrize("initial,target", [("pt", "en"), ("en", "pt")])
def test_controls_keep_live_feedback_and_one_original_request(controls, action, outcome, initial, target):
    p = controls
    p.evaluate("setLanguage", initial)
    begin(p, action)
    if action in CONFIRMED:
        p.locator("#confirm-modal-submit").focus()
        before = p.evaluate("calls.length")
        p.evaluate("setLanguage", target)
        assert p.locator("#confirm-modal-submit:focus").count() == 1
        key = {"delete": "deleteConfirm", "queue_all": "queueConfirm", "evidence": "evidenceConfirm"}.get(action)
        expected = p.evaluate("key=>waveControlCopy(key,{id:71})", key) if key else p.evaluate(
            "waveActionCopy('confirm',{id:71})"
        )
        assert p.locator("#confirm-modal-message").inner_text() == expected
        assert p.evaluate("calls.length") == before
    approve(p, action)
    p.evaluate("setLanguage", target)
    assert p.locator("#wave-control-draft").input_value() == "Salvar <draft>"
    if outcome == "uncertain":
        p.evaluate("calls.at(-1).reject(new Error('OCI <Request-64>'));pending")
    else:
        p.evaluate("failed=>window.refreshFailure=failed", outcome == "refresh_failed")
        resolve_action(p, action)
    expected_reads = ([] if outcome == "uncertain" else
                      ["loadSummary", "loadInventory", "loadWaves", "loadTasks", "loadHealth", "loadEvents"]
                      if action == "delete" else ["loadWaves", "loadTasks", "loadHealth", "loadEvents"])
    for language in (target, initial):
        p.evaluate("setLanguage", language)
        assert p.evaluate("notices.every(notice=>typeof notice.message==='function')") is True
        if outcome == "uncertain":
            expected = [p.evaluate("waveControlCopy('unconfirmed',{details:'OCI <Request-64>'})")]
            assert p.evaluate("notices[0].level") is True
        else:
            expected = [expected_success(p, action)]
            if outcome == "refresh_failed":
                expected.append(p.evaluate("waveControlCopy('refreshFailed')"))
                assert p.evaluate("notices[1].level") == "warning"
        assert p.evaluate("notices.map(notice=>notice.message())") == expected
        assert p.evaluate("reads") == expected_reads
    calls = p.evaluate("calls.map(({path,options})=>({path,method:options.method||'GET'}))")
    assert len(calls) == (2 if action == "reprocess" else 1)
    assert sum(call["method"] in ("POST", "DELETE") for call in calls) == 1
    expected_path = ("/api/sources/17/waves/queue-all" if action == "queue_all" else
                     "/api/waves/71" if action == "delete" else
                     "/api/waves/71/retry-restore-evidence" if action == "evidence" else
                     "/api/waves/71/" + action)
    assert calls[-1]["path"] == expected_path


@pytest.mark.parametrize("detail,key", [
    ("Wave not found", "notFound"), ("Source not found", "sourceNotFound"),
    ("Only a planned wave can be added to the queue", "plannedOnly"),
    ("Only a paused wave can be resumed", "pausedOnly"),
    ("Reassimilated wave history cannot be deleted", "historicalDelete"),
    ("Reassimilated wave history cannot be paused", "historicalPause"),
    ("A wave with started restore, polling, transfer, or verification cannot be deleted", "startedDelete"),
    ("This pipeline is validating one wave; release later restores from the board", "pipelineValidation"),
    ("A pipeline is validating one wave; release later restores from the board", "pipelineValidation"),
    ("Use the import-pipeline recovery action. Direct resume bypasses the bounded restore scheduler.", "importRecovery"),
    ("No current AWS Batch restore job is available for evidence recovery", "noBatch"),
    ("This wave already has a queued or running task", "alreadyQueued"),
    ("No object is waiting for restore-expiry evidence recovery", "noEvidence"),
    ("Authentication required", "signInRequired"), ("Insufficient console role", "denied"),
    ("Failed to fetch", "networkUnconfirmed"),
    ("Use isolated one-wave validation before resuming this import pipeline", "isolatedValidation"),
    ("A temporary restored copy is no longer available. A new restore may incur AWS charges; review the wave report and explicitly approve the new restore before reprocessing.", "restoreApproval"),
    ("Resume the wave before reprocessing it", "resumeFirst"),
    ("Confirme a tentativa recusada em uma nova prévia de restore.", "rejectedPreview"),
    ("The wave requests restore reapproval but no affected object evidence is available; refresh restore evidence before approving a paid restore.", "refreshEvidence"),
    ("O conjunto do restore mudou. Atualize a prévia.", "changedPreview"),
    ("No unfinished object requires restore reprocessing", "noUnfinished"),
    ("Não foi possível confirmar o resultado da gravação. Atualize o estado da wave antes de repetir.", "writeUnconfirmed"),
    ("Não foi possível concluir o reprocessamento; nenhuma alteração foi confirmada. Consulte o diagnóstico antes de repetir.", "reprocessUnconfirmed"),
    ("Não foi possível concluir o reprocessamento; nenhuma alteração foi confirmada. Consulte o diagnóstico.", "reprocessUnconfirmed"),
])
def test_known_guard_feedback_is_translated_after_response(controls, detail, key):
    p = controls
    begin(p, "queue")
    p.evaluate("detail=>calls[0].reject(new Error(detail))", detail)
    p.evaluate("pending")
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        assert p.evaluate("notices[0].message()") == p.evaluate("key=>waveControlCopy(key)", key)
    assert p.evaluate("calls.length===1&&reads.length===0") is True


@pytest.mark.parametrize("code,key", [
    ("EXPRESS_RESTORE_FORBIDDEN", "expressRestoreForbidden"),
    ("EXPRESS_BATCH_OWNED", "expressBatchOwned"),
    ("EXPRESS_WAVE_HELD", "expressWaveHeld"),
])
def test_express_guard_retains_code_for_live_feedback(controls, code, key):
    p = controls
    begin(p, "queue")
    p.evaluate("code=>calls[0].reject(Object.assign(new Error('old translated message'),{code}))", code)
    p.evaluate("pending")
    for language in ("pt", "en"):
        p.evaluate("setLanguage", language)
        assert p.evaluate("notices[0].message()") == p.evaluate("key=>waveActionCopy(key)", key)
    assert p.evaluate("calls.length") == 1


@pytest.mark.parametrize("action", ["queue", "queue_all", "evidence", "pause", "resume", "reprocess"])
def test_incomplete_reply_does_not_invent_zero_or_claim_success(controls, action):
    p = controls
    begin(p, action)
    approve(p, action)
    p.evaluate("calls.at(-1).resolve({});pending")
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        assert p.evaluate("notices[0].message()") == p.evaluate("waveControlCopy('invalidReply')")
    assert p.evaluate("notices.length===1&&reads.length===0&&waveCloseCount===0") is True


@pytest.mark.parametrize("action", sorted(CONFIRMED))
def test_source_change_while_confirming_never_sends_old_action(controls, action):
    p = controls
    begin(p, action)
    p.evaluate("""()=>{
      selectedSource='18';selectedWave=99;
      document.dispatchEvent(new Event('raijin:source-changed'));answer(true);
    }""")
    p.evaluate("pending")
    assert p.evaluate("calls.every(call=>call.options.method!=='POST'&&call.options.method!=='DELETE')") is True
    assert p.evaluate("reads.length===0&&waveCloseCount===0") is True


def test_queue_all_missing_source_guard_stays_live(controls):
    p = controls
    p.evaluate("selectedSource='';queueAllPlannedWaves()")
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        assert p.evaluate("notices[0].message()") == p.evaluate("waveControlCopy('sourceRequired')")
    assert p.evaluate("calls.length") == 0


def test_evidence_reply_does_not_close_another_open_wave(controls):
    p = controls
    begin(p, "evidence")
    approve(p, "evidence")
    p.evaluate("selectedSource='18';selectedWave=99")
    resolve_action(p, "evidence")
    assert p.evaluate("waveCloseCount===0&&selectedWave===99") is True


@pytest.mark.parametrize("detail,key", [
    ("Deactivated sources are read-only", "archived"),
    ("Source belongs to an archived migration project and is read-only", "archived"),
    ("A região descoberta do bucket e um perfil regional ativo da conexão devem estar alinhados para usar esta source.", "region"),
])
def test_shared_source_guard_reuses_current_catalog(controls, detail, key):
    p = controls
    begin(p, "queue_all")
    approve(p, "queue_all")
    p.evaluate("detail=>calls[0].reject(new Error(detail))", detail)
    p.evaluate("pending")
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        assert p.evaluate("notices[0].message()") == p.evaluate("key=>t('migrationDiscovery.'+key)", key)
    assert p.evaluate("calls.length===1&&reads.length===0") is True


@pytest.mark.parametrize("action", ["queue_all", "evidence", "reprocess"])
def test_confirmed_zero_is_not_an_unavailable_count(controls, action):
    p = controls
    begin(p, action)
    approve(p, action)
    resolve_action(p, action, count=0)
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        text = p.evaluate("notices[0].message()")
        assert "0" in text
        assert text != p.evaluate("waveControlCopy('invalidReply')")


@pytest.mark.parametrize("blocker,key,values", [
    ("Only import-driven continuous pipelines support isolated validation", "onlyImport", {}),
    ("Only a failed restore submission can start isolated validation", "failedSubmission", {}),
    ("Validation wave already has AWS Batch acceptance evidence; retrying may duplicate a paid restore", "acceptedValidation", {}),
    ("Pipeline is already validating wave #9007199254740993", "pipelineWave", {"id": "9007199254740993"}),
    ("Wave #9007199254740993 is already RESTORE_REQUESTED", "siblingState", {"id": "9007199254740993", "state": "RESTORE_REQUESTED"}),
    ("Wave #9007199254740993 already has AWS Batch acceptance evidence", "siblingAccepted", {"id": "9007199254740993"}),
    ("Wave #9007199254740993 already has a pending AWS submission", "siblingPending", {"id": "9007199254740993"}),
    ('AWS <opaque-64> "Salvar"', None, {}),
])
@pytest.mark.parametrize("phase", ["preview", "submission"])
def test_isolated_validation_blockers_stay_live_and_keep_exact_ids(controls, blocker, key, values, phase):
    p = controls
    if phase == "preview":
        p.evaluate("""blocker=>{
          Object.assign(preview,{single_wave_validation_required:true,single_wave_validation_available:false,
            single_wave_validation_blockers:[blocker]});
          window.pending=waveAction(71,'reprocess');
        }""", blocker)
        p.wait_for_function("calls.length===1")
        p.evaluate("calls[0].resolve(preview);pending")
    else:
        begin(p, "reprocess")
        approve(p, "reprocess")
        p.evaluate("blocker=>calls.at(-1).reject(new Error(JSON.stringify({blockers:[blocker]})))", blocker)
        p.evaluate("pending")
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        detail = (p.evaluate("({key,values})=>t('waveReprocess.blocker.'+key,values)", {"key": key, "values": values})
                  if key else blocker)
        assert p.evaluate("notices[0].message()") == p.evaluate(
            "details=>waveActionCopy('validationUnavailable',{details})", detail
        )
    assert p.evaluate("calls.length") == (1 if phase == "preview" else 2)
    assert p.evaluate("reads.length") == 0


@pytest.mark.parametrize("blockers", ["invalid", [None], [{}]])
def test_malformed_blocker_list_does_not_offer_mutation(controls, blockers):
    p = controls
    p.evaluate("""blockers=>{
      preview.single_wave_validation_blockers=blockers;window.pending=waveAction(71,'reprocess');
    }""", blockers)
    p.wait_for_function("calls.length===1")
    p.evaluate("calls[0].resolve(preview);pending")
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        assert p.evaluate("notices[0].message()") == p.evaluate("waveActionCopy('invalidPreview')")
    assert p.evaluate("calls.length===1&&reads.length===0") is True


@pytest.mark.parametrize("outcome", ["refresh_failed", "uncertain"])
def test_real_notification_stack_relocalizes_and_keeps_provider_text_literal(controls, outcome):
    p = controls
    html = Path("app/static/index.html").read_text()
    start = html.index("function dismissNotification(")
    p.add_script_tag(content=html[start:html.index("function sayProjectMoveComplete(", start)])
    begin(p, "queue_all")
    approve(p, "queue_all")
    if outcome == "uncertain":
        p.evaluate("calls[0].reject(new Error('OCI <Request-64> \"Salvar\"'));pending")
    else:
        p.evaluate("refreshFailure=true")
        resolve_action(p, "queue_all")
    for language, count in (("en", "1,234"), ("pt", "1.234")):
        p.evaluate("setLanguage", language)
        messages = p.locator("#notification-stack .notification-message").all_text_contents()
        if outcome == "uncertain":
            assert messages == [p.evaluate("waveControlCopy('unconfirmed',{details:'OCI <Request-64> \"Salvar\"'})")]
            assert p.locator("#notification-stack .notification.error").count() == 1
        else:
            assert count in messages[0]
            assert messages[1] == p.evaluate("waveControlCopy('refreshFailed')")
            assert p.locator("#notification-stack .notification.warning").count() == 1
        assert p.locator("#notification-stack script").count() == 0
    assert p.evaluate("calls.length") == 1
