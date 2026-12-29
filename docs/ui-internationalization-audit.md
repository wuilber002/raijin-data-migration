# Raijin UI localization audit

Track small releases here. A catalog match is not a runtime check. Use the
production markup and the browser fixtures for both directions, including
open hints, partially entered values and API-backed updates. Do not translate
customer data, IDs, storage classes, protocol codes or log contents.

## Active tracking — 29 December 2026

Internal task: UI-I18N-FULL-AUDIT. Continue in small independently tested
branches; publish validated changes to main, not to the production VM.
Deliveries 55 and 56 integrated. Use the [full inventory and resume log](ui-internationalization-inventory.md)
as the checklist for the next English-language sweep (165 review items in 13 groups).
Start with C07/C08, then B01. Keep current progress and the next checkpoint in that log.
Static discovery does not imply full UI or VDI acceptance.
The matrix below is historical evidence, not a claim that every path is
covered. Recheck generated states and error paths before closing each area.

1. Wave configuration editing and removal: backend conflict details now
   resolve the catalogs in both directions, not through the Portuguese-only
   source-text shortcut. Nine exact messages covered by both catalogs.
   Live Chromium tests cover stale revisions, exhausted work and missing
   configurations; preserve the draft and never replay PUT/DELETE on language
   change. Unrecognized server details and customer text remain literal.
2. Continuous pipeline launch: queued and accepted receipts, first wave
   created, needs-attention, unavailable confirmation, failed lookup and
   long-running controller ownership now use interpolated catalog messages.
   The visible receipt and creation toast retain a live translation function.
   Language changes do not restart the launch watcher; navigation clears its
   retained receipt. Request IDs, pipeline IDs and raw diagnostic details
   are not translated. Chromium exercises nine message variants in both
   directions plus the existing view visibility and context cancellation cases
   (13 tests). Catalog parity and interpolation checks pass separately.
3. Dynamic wave estimate: totals, operational reserve, historical P75
   guidance, model fallback, forecast dates and exclusive-wave warning now
   render from cached response data in the selected locale. A retained
   estimate stores its timestamp as an instant, not a preformatted string.
   Loading/failure notices and retained-estimate timestamps update on locale
   changes without a new read. Only the same draft/project/source can repaint.
   Chromium checks historical/model branches, failure retention, draft text,
   source isolation and no extra reads; the existing draft suite and catalog
   checks also pass. This does not cover all automatic/prefix preview markup.
4. Automatic and prefix estimates: response totals, oversized-object warnings
   and safety limits now use complete interpolated catalog messages. The
   prefix is a separately escaped code value, never translated as UI text.
   The cached response renderer follows the same draft retention logic as
   dynamic previews. Four Chromium cases cover both selectors, with and
   without warnings, locale switches during a pending refresh and after its
   failure, formatted counts and a literal HTML-like prefix. No extra reads.
5. Automatic/prefix creation: validation notices, estimated creation
   confirmation, confirmation button, changed-draft refusal and success
   receipts now use catalog interpolation. The shared localized confirmation
   renderer updates an open question without accepting it. Chromium tests
   keep the literal prefix and cover both selectors, one POST only, and
   no submission for invalid sizes, missing prefixes, empty selections or
   safety-limit violations. Backend details outside known catalog messages
   still remain literal and require separate review.
6. Manual wave creation: source/size notices, success receipts and known
   conflicts now use interpolated catalog messages. Unknown backend details
   and the submitted wave name stay literal. The failure notice distinguishes
   an unconfirmed creation from a confirmed creation whose refresh failed.
   Chromium checks duplicate names, no available files, missing source,
   unknown diagnostics, invalid size, successful creation and failed refresh,
   with live locale switches and no additional POST.
7. Continuous pipeline submission: the initial confirmation, inventory and
   prefix counts, start button, progress button and sending message now use
   catalog interpolation. Changing language re-renders the pending controls
   without reentering submission. Known empty-selection failures are
   translated; unknown diagnostic text stays literal. Nine targeted Chromium
   cases cover validation, rejected submission, accepted launch, inventory,
   prefixes and unknown count. Two integrated console tests verify description
   and configuration history retention; four catalog checks pass. Earlier
   launch-receipt tests remain separate.
8. Source creation and save feedback: live localized receipts for successful
   save, region holds, queued discovery and auto-discovery failure. Local
   validation errors retain a message key so changing language after rejection
   does not freeze the old translation. Five exact creation API errors map to
   catalogs; unknown diagnostic details and source/prefix values stay literal.
   Fifteen Chromium scenarios cover creation, editing, missing/mismatched
   project, region states, discovery outcomes and backend validation. These
   checks do not certify the project eligibility selector or deactivation.
9. Source project selector: localized checking/slow/pending/catalog/failure
   states and all eight current backend eligibility reasons. Current-project
   labels update without refetching, while project names remain explicitly
   literal. The selected target survives a locale switch. Names are retained
   separately from the current-project label when submitting a project move.
   The read-only explanation uses the Raijin focusable popup, not native title.
   One presentation is retained; another source/project or hidden editor cannot
   repaint it. Browser tests cover reasons, malformed responses, network errors,
   selection, archived projects, and both languages. Deactivation is separate.
10. Source deletion/deactivation: confirmations retain the literal source name,
    and result/guard notices now re-render in either locale. Known lifecycle
    refusals are translated, unknown diagnostics remain literal. A confirmed
    operation with refresh failure is not presented as an unconfirmed operation.
    Fifteen browser scenarios cover both methods, success, refusal, uncertain
    result, failed refresh, guards and pre-confirmation context cancellation.
    Language switches do not submit or repeat requests. Backend lifecycle
    policy and data deletion behavior are unchanged.
11. Source prefix editor: empty scope, required/duplicate/overlap validation
    and remove labels now use catalogs. Prefix code and popup contents remain
    literal, including words that are UI translation keys and HTML-like text.
    Removal buttons use the standard button popup; focusable prefix code uses
    the contextual popup. Locale changes update labels in place, preserving
    focus and saved disabled-state markers during mutation. Tests exercise
    keyboard entry, validation, literal values, popup access and save locks.
12. File-list submission (continuous import and priority waves): validation,
    consent gates, preflight, open confirmation, pending save, confirmed
    results and rejected/uncertain outcomes now use live catalog messages.
    Inline creation feedback accepts a rendering function and clears it on
    draft reset. Unknown server details remain literal; no automatic mutation
    retry was introduced. Browser tests switch during confirmation and a
    pending save, preserve selected files/parameters, and confirm one creation
    POST. P0 messages use their existing catalogs with deferred rendering.
    The storage-class filtered example markup remains a separate check.
13. Import preview examples: the filtered-class count and corrective advice
    use catalogs in both methods. S3 keys and OCI destinations rendered in
    code elements are explicitly literal; the legacy translator honors the
    code-only marker without disabling translation of nearby UI copy.
    Expanded version/destination details and focused summaries survive locale
    changes, revalidation and a retained-result failure. Four Chromium cases
    cover both methods and both catalog-like and HTML-like private keys, plus
    the existing consent, draft and P0 regression suites. No new request is
    generated by a locale switch. File-read messages remain a separate review.
14. Local import-file reads: no selection, oversized file, reading, empty file
    and unreadable file states now use catalogs for both import methods.
    File-status rendering is tied to the selected file, source and draft;
    changing language does not reread the file or validate against the API.
    Starting a server preview supersedes the local read notice. Browser cases
    verify the size guard, literal filename, unknown read details, late
    completion after replacement/cancel, and only the replacement content
    reaching preflight. Empty files show a completed validation notice, not
    a stale reading indicator. Existing discovery/consent policies are unchanged.
15. Discovery cancellation feedback: confirmed stop requests and uncertain
    responses retain localized notices after switching languages. A failed
    list refresh is a warning separate from the confirmed action, not a
    cancellation failure. Six browser cases cover both locale directions,
    pending requests, confirmed/uncertain responses and refresh failures;
    language changes never repeat the cancellation or its refresh reads.
16. Deep-audit queue actions: pause/resume labels and count notices now use
    catalogs, including uncertain responses and separate refresh warnings.
    Language changes preserve the same control and keyboard focus without
    unlocking a pending or stale action. Browser cases cover both actions,
    both locale directions, incomplete replies and duplicate-click prevention.
    Audit progress cards remain a separate review.
17. Deep-audit progress cards: states, metrics, calculating/empty notices,
    known operator-pause reason, dates and numbers use the selected locale.
    Project/wave identities and unknown technical errors remain literal and
    escaped. Locale rendering reuses the bounded global snapshot, including
    a response received after a locale change, without discarding the read.
    Browser cases cover all six states in both directions, open details,
    summary focus, retained failures, empty data and missing vs zero values.
18. Operational locale-only refresh: Status/Queue no longer call the general
    network refresh merely to change language. Operations, host, observability,
    lane and daily-feed reads retain global identity while presentation uses
    the current locale. Observability and daily feeds redraw retained data;
    failures are not cleared by translation. Browser coverage includes both
    views/directions, pending reads, retained errors, feed dates and keyboard
    popup ownership. The complete shell test clears its API cache before each
    language switch and checks that no operational request was issued.
    An obsolete operations-reader test expected project-scoped cancellation
    for the global endpoint; its failure was reproduced with the previous
    main asset. It now asserts shared in-flight global evidence, consistent
    with the existing health-panel contract; scoped-reader tests are unchanged.
    The expanded reader run also exposes two pre-existing failures:
    test_publication_during_failed_read_retries_after_backoff and
    test_publication_during_backoff_is_not_lost_and_resets_cancel_it.
    Both expect a retry timer but observe none with autoRetry disabled.
    Their source blocks, console-panel-reads.js and
    console-publication-refresh.js match the preceding main revision exactly;
    isolated reruns reproduce both failures. They are not counted as passing,
    and this delivery does not change retry policy to satisfy them.
    The complementary reader run reports a third unchanged case,
    test_publication_follow_up_is_cancelled_when_reader_is_reset, timing out
    before its refresh callback is entered. Its source block and both reader
    modules also match base 240b08c0. The two complementary runs cover all
    197 reader cases: 194 pass and these three remain separate baseline
    findings. The 112 affected-panel cases and 107 locale-audit cases pass.
19. Shared operational-card help and accessible labels: complete messages
    now use catalogs rather than a fixed Portuguese prefix. Registered help
    is resolved against already-loaded resources in either initial language;
    identities, values and unknown technical descriptions remain literal.
    Cards and controls survive language changes, including open help, prior
    aria-describedby references and late catalog initialization (or failure,
    retaining readable fallback text). Button help
    uses RaijinButtonTooltips when loaded; existing legacy card and field
    popups retain their design and now update accessible descriptions live.
    Browser coverage includes factory/enhanced cards, both locale directions,
    mouse/keyboard access, narrow viewports and the complete Status shell.
    Two unrelated static wave-list assertions in test_frontend_contract.py
    also fail (obsolete response-discard and ETag substring expectations);
    that test file and index.html are byte-identical to base d5a588c8.
    They are baseline findings, not counted as passes for this delivery.
    Validation: 77 scoped/catalog/button tests and 130 locale/history
    regressions pass; the shared-card static contract also passes separately.
20. Wave control feedback: delete, queue one/all, pause/resume, reprocess and
    restore-evidence recovery retain localized notices after a language change.
    Confirmed mutations are separate from refresh failures; malformed replies
    are not reported as zero affected objects or confirmed completion.
    Known backend/P0 refusals and isolated-validation blockers use catalogs,
    including exact textual IDs beyond JavaScript integer precision. Unknown
    technical evidence stays literal. Stale confirmations cannot mutate the
    previous source; evidence recovery cannot close another wave report.
    Existing restore approvals, authorization and API payloads are preserved;
    no automatic action retry or AWS restore was added.
    Validation: 126 control/catalog/async-preview cases plus two additional
    real-notification cases pass. The 123 locale and memory-safety regressions
    also pass; JavaScript syntax and catalog interpolation checks are clean.
21. Wave-action menus and icon help now resolve explicit catalog keys.
    The same disclosure and buttons are updated in place; sorting, click
    handlers, disabled state, keyboard focus and wave identities are retained.
    Known disabled reasons are localized; unknown details remain literal.
    The Queue-all header formats only its cached scope/page state and keeps
    loading/unknown totals distinct from an empty list without unlocking it.
    Cached, pending and failed cost hints keep their dedicated presentation;
    language changes do not abort or repeat the cost read, while closing the
    menu still cancels it. Crowned-wave row replacement uses structured IDs
    before display text. Browser coverage includes both initial languages,
    keyboard/mouse help, catalog readiness and narrow/wide viewports.
    Validation: 77 focused menu/cost/retry/template/catalog tests, 217
    locale/control regressions and the two related static contracts pass.
22. Configuration editing now keeps failure notifications live in both
    languages, matching the inline error. The real notification renderer
    previously retained the language in which an interpolated error was
    created. Save feedback now passes its existing renderer without changing
    request handling, authorization, payloads or retry policy.
    Browser coverage checks both directions during saving, prolonged waits,
    invalid-name validation, rejection, success, pending/slow list refresh
    and refresh failure after a confirmed save. Drafts, focused invalid
    fields and disabled controls are retained, with exactly one write and
    no locale-triggered reads. Technical details remain literal.
    Validation: 95 locale/draft/history/catalog cases and 10 existing save
    feedback cases pass; first-party JavaScript syntax is clean.
23. Incremental creation, discovery and scope-selection failures now keep
    their notification copy live. Incomplete receipts retain their original
    localized meaning rather than becoming a message fixed in the response
    language. Known backend refusals resolve through the catalogs; unknown
    technical details remain literal. Pending drafts and the discovery
    request identity survive failure and locale changes.
    The configuration wrapper also localizes queued-pipeline receipts with
    exact IDs across manual, automatic, continuous and imported creation.
    P0 import action refresh warnings use the same live-copy contract.
    No success receipt is inferred, no write is retried on a language
    change, and the existing source guards and manual retry policy remain.
    Validation: 32 focused locale cases, 14 incremental/catalog regressions,
    six complete-console cases and five static contracts pass. JavaScript
    syntax and catalog key/interpolation parity are clean.
24. Shared S3 tier charts and wave progress tables now localize retained
    data in place. Metric options, accessible labels, titles, unavailable
    states, unknown-tier labels, counts, byte units and percentages resolve
    through both catalogs. Locale changes preserve the selected metric,
    chart slices, table cells and focused icons without dispatching a
    metric-change event or reading report/inventory data.
    Live rich-help popups now observe their opted-in content attribute,
    keeping an already-open keyboard tooltip aligned with its icon. The
    restore-monitor dialog retains its existing tier table during locale
    changes; real report responses still replace it with current data.
    Tests distinguish the complete wave report from the scoped tier panel;
    other report sections remain under review.
    Validation: 98 tier/report/help/menu/catalog cases, two complete-console
    source/restore cases and three static contracts pass. JavaScript syntax
    and catalog interpolation checks are clean.
25. Signed wave-report failure pages now use explicit catalog messages for
    the frozen sample, paging, loading, errors, download descriptions and
    standard keyboard-accessible button help. Locale changes update those
    nodes in place, retaining focused JSON previews/links, disclosures,
    selected cached pages, pending reads and signed download references.
    File sizes use exact integer formatting without conversion through a
    JavaScript Number. Provider JSON remains literal and is never rewritten.
    Known current-server reference/coverage/signing errors are localized
    without changing their status handling; unknown details remain literal.
    Manual next-page reads, cancellation, the bounded cache and explicit
    report reopening retain their original behavior. Legacy inline failure
    evidence is a separate renderer and remains under review.
    Validation: 90 failure/report/catalog cases plus one complete-console
    report integration pass. A static contract cross-checks current backend
    refusal messages against the UI mapping. JavaScript syntax is clean.
26. Legacy inline wave-failure evidence now localizes its title, count,
    field labels and missing-message/details notices from explicit keys.
    Provider messages, bucket/operation values, request IDs, queue IDs and
    hashes remain literal even when they match an ordinary UI translation.
    Language changes reuse the same section and definition-list nodes,
    preserve the history disclosure/focus and never read the report again.
    Long identifiers wrap within narrow dialogs without modifying the data.
    Modern signed pages still replace this compatibility block when their
    contract is available; no report or download payload is rewritten.
    Validation: 36 legacy/report/catalog cases, two complete-console
    legacy/signed cases and one static contract pass. JavaScript syntax
    and catalog interpolation checks are clean.
27. Base wave-report metadata now localizes identity, object-state counts,
    integrity totals, restore dates/durations, Batch attempts, task labels
    and counters, and JSON-download text without replacing those nodes.
    Provider states/messages, manifest keys and exact identifiers remain
    literal; the exported JSON and its download reference never change
    during a locale switch. Embedded and legacy object samples retain their
    identities while sizes, headings, loading and interruption/error states
    follow the current language.
    The metadata is prepared off-DOM before replacing a valid cached view.
    Failed/incompatible refreshes retain the previous report and its locale
    bindings. New source/wave contexts and closure clear those bindings.
    The old Portuguese-only task decorator does not overwrite this renderer;
    historical errors stay in their disclosure and the current-failure
    banner remains separate. Late/unavailable catalogs retain readable
    fallback text without rereading the report. Operational summary tables
    and the other independent report sections still need separate review.
    Validation: 54 metadata/report/catalog cases, two complete-console
    legacy/signed cases and six report contracts pass. JavaScript syntax
    and catalog key/interpolation checks are clean.
28. The operational report now has one timing-and-execution renderer,
    matching the existing production view instead of maintaining a second,
    unused summary with different columns. It formats persisted effective/
    calendar durations, worker effort, totals and observed dates without
    recalculating their meaning. Zero durations, absent effort and pending
    restore timing keep their previous display rules.
    Locale changes retain the table, expanded lane intervals and keyboard
    focus. Field help, accessible descriptions and already-open standard
    popups update in place; help owners opt into changes to data-help just
    as text/rich-help owners already do. Cached/failed/incompatible updates
    and late catalogs preserve the view without extra reads. Full-report
    JSON and persisted segment data stay unchanged.
    Validation: 58 timing/report/catalog cases, 83 help/menu/tier/flight-board
    regressions, 28 base-metadata cases, six static report contracts and two
    complete-console cases pass (177 total). JavaScript syntax and catalog
    key/interpolation checks are clean.
29. Restore-processing presentation now uses explicit bilingual labels and
    recognizes the current server's accepted/already-restoring/failure
    summaries and recommendations. Diagnostic counts and reason counts
    reformat live, with the Batch attempt denominator retained separately
    from the full wave inventory. Missing receipts remain warnings even
    when availability has been checked; no acceptance/severity rule changed.
    Provider codes/messages and file keys remain literal. Only Raijin's
    own missing-detail/pending-receipt placeholders are localized. A shared
    row decorator applies the same rules to paginated reasons without
    changing pagination, queries or JSON. Recovery buttons retain focus,
    permission visibility and their existing explicit action, without
    replay during language switches. Cached data and catalog-readiness
    cases keep the same report. Pagination controls, page notices and export
    qualifiers still have a separate review pending.
    Validation: 69 UI/report/reason/catalog cases, 14 backend-template
    contracts, seven frontend contracts and two complete-console cases pass
    (92 total). One optional PostgreSQL integration case was skipped because
    an isolated local test URL is not configured. JavaScript syntax is clean.
30. Restore reason-page navigation now localizes controls, standard button
    hints, page/count notices, waiting, invalid-page and known read errors
    in place. Unknown provider errors remain literal. Changing locale does
    not replace rows or buttons, move focus, enable a blocked cursor, retry
    a request or change diagnostic totals. The report JSON link retains its
    first-page qualifier and live popup after metadata relocalization;
    its payload and the explicit current-page download remain unchanged.
    Bounded cursor history, cached first-page navigation, managed reads,
    duplicate-reopen protection and cancellation are unchanged.
    New real-catalog Chromium cases cover both directions while waiting,
    after successful/invalid/conflicting/failed reads, and nine recognized
    server errors. Validation: 106 unique browser/catalog cases pass, including
    11 existing bounded-pagination cases and two complete-console cases.
    JavaScript syntax and whitespace checks pass. Scope is synthetic browser
    validation, not VDI acceptance.
31. Wave-report milestone timeline now uses bilingual headers, stage labels,
    all seven authored states, exact current-server evidence templates and
    timestamps. Unknown stage labels, states and provider messages remain
    literal instead of passing through generic source-text translation.
    Decimal counts are formatted with BigInt, retaining values beyond the
    JavaScript safe-integer boundary. Locale changes repaint text in place;
    rows, selected provider text, focus and JSON payload are retained.
    A retained timeline still localizes after a failed report refresh and
    has readable fallback text before or without catalog readiness. This
    changes presentation only, not milestone data, state classes or reads.
    Validation: 99 unique cases pass (69 locale/catalog cases, 21 report
    browser cases, two complete-console cases and seven frontend contracts).
    JavaScript syntax and whitespace checks pass. These are local synthetic
    checks; operational VDI acceptance is still separate.
32. Wave-report overall status and restore-requirement notices now localize
    through the retained report registry rather than replacing their DOM
    nodes or relying on a request-scoped language listener. Status severity
    and decision precedence are unchanged. The latest failed task's literal
    error is a separate text node; selected evidence survives language
    changes. Matching failure/creation timestamps stay inside a retained
    time element, including STANDARD preparation failures. PREPARE_STANDARD
    uses the existing no-restore preparation label. Task-list presentation
    is owned only by the base metadata renderer, avoiding a second legacy
    writer. Known labels have readable fallbacks if catalogs are delayed
    or unavailable. No restore, permission or retry policy is changed.
    Four old frontend contracts also now check consolidated Timing and
    execution, restore-attempt, wave-menu and creation-notice catalog labels
    rather than removed literal markup; these already failed on the parent
    revision. The current polling assertion follows the retained callback.
    Validation: 158 combined locale/catalog/pagination cases, 21 report
    browser cases, two complete-console cases and 215 frontend contracts
    pass (396 unique cases). Three unrelated wave-list source-text
    contracts remain outside this scoped run: obsolete-source response
    handling, ETag decoration reuse, and persisted-head admission syntax.
    No test is disabled in code. These are not a claim of full CI success.
    JavaScript syntax and whitespace checks pass; no deployment is included.
33. Independent S3 object observations now use retained nodes and report
    localization instead of rebuilding the list. File keys, HTTP status
    and unknown observation/recovery states remain literal. All current
    availability and individual-recovery states have bilingual labels and
    readable fallback text. Approval buttons use standard localized hints
    and the shared live confirmation; pending approval stays disabled across
    language changes, while cancellation, request failure, successful
    approval and an invalidated report keep their existing guarded flow.
    A signal abort makes retained controls read-only and explains that the
    report must be reopened. The exact POST path and confirmed:true payload,
    role/can_recover gate and explicit per-file authorization are unchanged;
    changing language never approves or submits a restore.
    Validation: 293 unique cases pass: 22 observation/approval locale cases,
    21 report browser cases, 28 metadata cases, five catalog cases, two
    complete-console cases and 215 frontend contracts. The three previously
    recorded wave-list source-text contracts remain outside this scoped run;
    no tests are disabled in code. Open keyboard help is checked at 390 px.
    JavaScript syntax and whitespace checks pass. No AWS/OCI call, VM update
    or production write is performed by this verification.
34. Resume-monitoring recovery now has retained bilingual controls, a live
    confirmation, standard button help and localized queued/already-queued/
    uncertain-result notices. Busy state survives a locale change and the
    queued flag still prevents repeat dispatch. Stale retained reports stay
    read-only and explain that they must be reopened. The existing role,
    failed-polling, wave-state, completed-job, safe attempt-ID and missing
    receipt guards are unchanged. The exact resume-poll POST remains an
    explicit operator action; no restore request or language-driven retry
    is introduced. Readable fallback labels cover late/unavailable catalogs.
    Validation: 329 unique local cases pass (36 recovery-action locale
    cases, 22 observation cases, 28 metadata cases, five catalog checks,
    21 report browser cases, two complete-console cases and 215 frontend
    contracts). The three previously recorded wave-list source-text
    contracts remain outside this scoped run; no tests are disabled in code.
    JavaScript syntax, release metadata and whitespace checks pass.
    No VM/cloud/production write is included in this verification.
35. Revisited the three previously excluded wave-list source-text contracts.
    All failures were obsolete assertions around measured-read callbacks:
    the guarded heads/totals reads now include onMeasuredRead, and unchanged
    rows still acknowledge measurement before returning without decoration.
    Assertions now tolerate line wrapping but explicitly require the current
    callbacks, cancellation/visibility guards, conditional-cache behavior and
    measured unchanged-row return. No application behavior changed and no
    test was disabled. The full frontend-contract file passes without the
    earlier exclusions. Current browser regressions exercise stale source/
    page ownership, large-inventory safety and retained menu/focus behavior.
    Validation: 262 cases pass (218 frontend contracts, 16 memory-safety
    browser cases and 28 action-menu locale cases), without deselecting any
    case from these files. This is not a full-repository CI claim.
36. Queued-restore historical report facts, polling counters and attempt
    history now repaint bilingual text in place. Provider status/submission,
    job IDs, polling methods and failure messages stay literal. Open details,
    keyboard focus, provider-text selection and the existing tier-progress
    subtree survive a locale switch without another read. Current completion,
    missing-evidence, STANDARD and expiry rules are unchanged. Report rendering
    is committed after the complete view (including tier progress) is built;
    failed or malformed refreshes keep the previous valid data and painter.
    Authored modal copy has readable fallbacks, with a readiness repaint.
    One complete-console expiry test now awaits setLanguage before opening
    the modal rather than racing catalog loading. Long provider IDs and
    errors wrap without truncation at 390 px. Validation: 268 cases pass
    (20 queued-report locale cases, five complete-console restore/navigation
    cases, 20 tier locale cases, five catalog checks and all 218 frontend
    contracts). JavaScript syntax and whitespace checks pass. Live metric/
    identity repainting and tier empty-state catalog fallbacks remain
    explicitly separate; this is not a claim of complete modal acceptance.
37. Tier charts, metric selectors and progress-table headers now recognize
    an untranslated key as missing catalog copy and use readable fallback
    text. Queued/report tier empty and missing-total states follow the same
    rule; unknown tiers and zero values retain their existing meaning.
    Catalog readiness updates the current chart/selector in place without
    resetting the selected metric, focus, data or triggering reads. No
    aggregation, percentage, color or transfer-state calculation changed.
    Validation: 279 cases pass (13 catalog-readiness browser cases,
    20 tier locale cases, 20 queued-report locale cases, 218 frontend
    contracts, five catalog checks and three complete-console cases).
    JavaScript syntax, release metadata and whitespace checks pass.
38. Queued-restore live identity, metrics, pending-expiry fields, availability
    badge and polling counters now repaint retained text nodes rather than
    rebuilding the block on locale changes. Literal project/source/wave
    names, AWS statuses, job IDs, methods and errors remain unchanged.
    Numbers, bytes, dates and authored labels use the selected locale.
    Zero vs missing values, current-failure/waiting guards, untimed vs unknown
    expiration and live-over-report polling preference keep their existing
    rules. Failed or incorrectly scoped reads retain the valid owned view.
    Long identities/provider strings wrap at 390 px. Source navigation still
    uses the existing ADMIN/OPERATOR gate; inline display now also honors the
    intended hidden state for VIEWER despite the shared button CSS.
    Validation: 285 cases pass (37 live locale/guard cases, 20 queued-report
    locale cases, 218 frontend contracts, five catalog checks and five
    complete-console restore/navigation cases). Syntax, release metadata and
    whitespace checks pass. No VM/cloud/production operation is performed.
39. Queued-restore source navigation now localizes its own source/project/
    changed-owner errors and busy/ready/waiting button help in place.
    Unknown service errors stay literal. A loading-source span is owned by
    the selected source/project and follows locale changes after the modal
    closes, but never overwrites a newer summary or another selection.
    Lookup, selection, role and generation fences are unchanged; late
    selection errors also require the same project. The shared notice
    renderer now treats function callbacks as explicit locale owners,
    protecting provider literals while plain-string legacy copy still
    follows its existing translation path. No reads or navigation are
    replayed by a language change. Validation: 418 unique cases pass
    (24 navigation locale cases, 37 live cases, 20 report cases, all 218
    frontend contracts, five catalog checks, all 107 console-locale audit
    cases and seven complete-console restore/navigation cases). Syntax,
    release metadata and whitespace checks pass. These are local synthetic
    checks, not a production deployment or full-interface VDI acceptance.
40. Monitor counter labels/help now use the catalogs and locale-formatted
    counts/slot maxima. The counter and publication-info popup owners retain
    their DOM identity and keyboard focus across locale redraws. File-delta
    history formats each number without changing stored values or the ten-
    minute lifetime; its live popup wraps and repositions within the viewport.
    The shared freshness presenter now has readable catalog fallbacks and
    handles a rejected readiness promise without an unhandled page error.
    Version IDs remain literal, unknown scopes stay readable and original
    availability/severity rules are unchanged. Existing extracted read-model
    fixtures now load their real locale and pagination dependencies.
    Validation: 340 cases pass (58 existing monitor cases, 12 popup-locale
    cases, 27 freshness-locale cases, 14 read-model browser cases, all 218
    frontend contracts, five catalog checks and six complete-console cases).
    JavaScript syntax, release metadata and whitespace checks pass.
    Dismissal confirmation and generated failure notices remain separate.
41. Restore-monitor list-only removal now uses the shared live-localized
    confirmation. Pending confirmation and removal are distinct, duplicate
    confirmations are ignored and the existing operator role is rechecked
    before submitting. Cancel returns keyboard focus when the Queue still
    owns the action. Standard button help describes permissions and pending
    states; the endpoint, request body and HTTP acknowledgement behavior are
    unchanged. Two exact persisted-reader errors use catalog messages;
    unknown server details remain literal. Independent lane waiting/failure
    copy also uses the catalogs. Real-catalog browser coverage checks both
    directions, cancellation, pending/successful/failed removal, permission
    changes, rejected confirmation, retained rows, standard help and
    independent lane notices without language-triggered requests.
    Validation: 362 cases pass (58 existing monitor cases, 22 feedback-locale
    cases, 12 popup-locale cases, 27 freshness-locale cases, 14 read-model
    browser cases, all 218 frontend contracts, five catalog checks and six
    complete-console cases). JavaScript syntax and whitespace checks pass.
42. Global/source transfer admission controls and project resume from a source
    now resolve catalog labels and standard button help in place. Live
    confirmations, completion notices, request errors and refresh warnings
    follow both locale directions without another read or mutation.
    Existing HTTP endpoints/payloads, drain semantics and completion
    deduplication are unchanged. A source/project changed during confirmation
    cannot submit the old target; a genuinely global action stays global.
    A confirmed action with failed refresh is distinguished from an
    unconfirmed request. Backend-reported global/project holds remain
    warnings instead of a false resume success, and absent task counts are
    distinct from zero. The two authored scope-not-found errors translate;
    unknown diagnostics remain literal. A locale refresh cannot reveal the
    global control before the first lane snapshot. This scoped review does
    not yet cover project-wave-header actions.
    Validation: 301 unique cases pass (60 live drain-locale cases plus
    frontend contracts, operational catalogs, standard tooltip/source-action
    regressions and five complete-console lane/monitor cases). JavaScript
    syntax and whitespace checks pass. The shared confirmation contract now
    counts live-localized delegates as well as direct modal calls and checks
    that the delegate still calls the same modal.
43. Project-wave-header drain/resume confirmations and receipts now follow the
    selected locale. The existing endpoint, method and project ownership
    checks are retained, including after a delayed response. Confirmed
    control with failed refresh, backend admission holds and unknown task
    counts are distinct. Four exact authored read/scope failures translate;
    unknown diagnostic text stays literal. Loading, long-read progress,
    retained-total notices, page labels and standard pager/button help use
    the catalogs. Locale-only repaint no longer rebuilds the table or
    commits page metrics: it preserves row/control/help identity, keyboard
    focus, pending cursor/filter, scroll and original observation times.
    Read errors stay visible until a successful read, even after changing
    language. Source/wave names and IDs stay literal. The heading-help popup
    updates live rather than retaining its initial language. Existing
    one-line reader fixtures now extract the complete formatted function;
    the slow-read fixture loads its real locale dependency. Data scope,
    100-row bound, retained-metric rules and coalescing remain unchanged.
    Validation: 329 cases pass (74 project-wave locale cases, 14 read-model
    browser cases, all 218 frontend contracts, five catalog checks, 12
    tooltip/sticky-table regressions and six complete-console cases).
    JavaScript syntax and whitespace checks pass. Source-contract checks
    now verify the scoped ownership guards and catalog-backed copy rather
    than requiring the previous one-line implementation.
44. Project-summary state descriptions, cost states, totals, retained-value
    notices and scope-limit copy now resolve the catalogs from one displayed
    snapshot. Locale repaint retains card/help identity, focus, observation
    times and numeric evidence; it does not reread or rerun the retainer.
    The snapshot keeps only displayed inputs. Existing status colors and
    archive/closure gates remain unchanged. The same two display percentages
    format their numeric inputs directly rather than reparsing localized
    strings; mixed observations and unknown/zero values remain distinct.
    Attention names and raw evidence stay literal. The state legend uses
    catalog descriptions with canonical state codes, viewport limits, an
    accessible owner description and Escape dismissal. Scrolling the popup
    or changing language preserves its reading position. The existing
    extracted summary fixtures now load their real translation dependency.
    These checks do not certify the remaining permission-report actions.
    Validation: 283 cases pass (52 summary-locale browser cases, five
    async-summary regressions, all 218 frontend contracts, five catalog
    checks and three complete-console cases). JavaScript syntax and
    whitespace checks pass. The state-description contract now checks the
    catalogs while retaining its palette and lifecycle assertions.
45. Individual AWS permission rows now share one live-localized presenter for
    explicit probe execution, batch-result reflection and the read-only
    overlay. Queue/running/unavailable/failure/completed text, observed dates,
    help and authored reason codes follow the locale without recreating the
    row or repeating its request/stream. Provider messages, resource paths,
    HTTP/AWS codes and request IDs stay literal. Unknown reasons remain
    visible; invalidated context cannot display a passed LED. The existing
    PutObject consent uses its original catalog keys and cost warning. Scope,
    endpoint and payload remain unchanged. A changed project, removed row or
    closed report cannot submit an old confirmation; an older overlay result
    cannot reenable the row while its new request awaits a response.
    Overlay read failures and the 1,000-result qualifier also relocalize.
    No AWS calls or resources are created by the tests. Existing extracted
    probe fixtures now load the shared presenter/confirmation/catalog
    dependencies, and the row-result expectation includes its explicit
    individual-test qualifier rather than an unqualified historical status.
    Validation: 292 cases pass (39 probe-locale browser cases, 27 existing
    permission/watch/region browser cases, all 218 frontend contracts, five
    catalog checks and three complete-console cases). JavaScript syntax and
    whitespace checks pass. These are isolated UI tests, not AWS permission
    certification or operational acceptance.
46. Project-role and source/connection-group permission tests now share
    live-localized confirmation, queue/progress, unavailable/retry labels,
    keyboard help and completion/error notices. The existing cost-consent
    catalog keys, POST scopes/payloads, unique-item progress counting and
    read-only watcher remain in use. Counts format from cached numeric
    inputs; a missing receipt total is not assumed to be zero or complete.
    Locale work keeps the button, focus, disabled state and current watch;
    it never submits or reconnects. A changed project/closed report/removed
    button cannot start an old confirmation or receive its late feedback.
    Batch Operations still requires the separate regional certification:
    this delivery does not grant that approval or execute a restore.
    Historical controls remain disabled. Report mounting applies the
    presenter after the existing readonly/history wrappers, without reads.
    Progress captions wrap within the existing role-button dimensions; browser
    geometry checks cover grouped numbers in both languages as well as
    viewport-bound keyboard help. No scope or provider policy is changed.
    Validation: 363 unique cases pass (65 batch-locale cases, 39 individual-
    probe locale cases, 27 permission/watch/region regressions, all 218
    frontend contracts, five catalog checks and nine complete-console cases).
    JavaScript syntax, caption geometry and whitespace checks pass. All
    provider execution in these cases is mocked; no AWS acceptance is implied.
47. Operational restore-certification controls now localize candidate/new-
    attempt/existing/disabled/pending labels and standard help from their
    owning regional connection. Skipped candidates cannot shift another
    connection's button scope. Live consent preserves the production-wave
    cost warning, smallest-object reuse and the non-isolated capability
    explanation. The same approved POST payload (BULK, three days) is sent
    once; project/source/new-attempt/modal changes invalidate old consent.
    Creation/reuse receipts, incomplete identity, report-refresh and migration-
    refresh failures are distinct. An uncertain receipt cannot claim a wave
    or unlock another paid submission. Known backend refusals translate,
    unknown evidence and source names remain literal, and wave IDs are never
    locale-grouped. Certification-stream messages repaint cached state without
    reopening the stream; terminal/closed/project-change cleanup is retained
    or made explicit for the owned subscription. Report identity, table and
    export rendering remain separate below. Validation: 303 scoped local tests
    passed (298 certification/catalog/contracts and existing report probes,
    plus five complete-console browser cases); JavaScript syntax checks passed.
    Provider routes were mocked; this is not real AWS operational acceptance.
48. Certification-wave navigation now localizes the opening, success,
    unavailable-context and failed-loading feedback, accessible link labels
    and keyboard/mouse popup. Wave names remain literal and IDs ungrouped.
    It reuses the loaded source catalog and the existing source selection
    path, without any extra read or paid operation on language changes.
    A report from another project, missing source/option or invalid wave
    identity cannot change the current selection. Duplicate clicks do not
    repeat source loading. Leaving the context invalidates the old pending
    feedback even if the operator returns before the request completes.
    This scope opens the source's wave list, not a new wave-report modal.
    Validation: 314 scoped local tests and four complete-console browser
    cases passed; JavaScript syntax checks passed. Provider routes were
    mocked. This does not certify a real production restore.
49. AWS permission-report tables now repaint headers, connection/source
    identity labels, standard preview capability templates, validation dates
    and empty-evidence copy from the existing snapshot. Literal names, bucket
    names, regions, ARNs, prefixes, codes and provider evidence are not
    translated. Source headings are found across intervening action bars.
    Row/action ownership and focus survive language changes; a replacement
    probe evidence/time node cannot be overwritten by an old report binding.
    Missing validation and an invalid timestamp are distinct from a valid
    epoch-zero timestamp. The CSV retains its twelve-column semicolon/BOM/
    quoting contract and canonical codes, but uses the selected locale for
    headers, supported authored capability labels and dates. JSON evidence
    stays unchanged. Download labels and standard keyboard popups localize
    in place. Shared button help now appears when its description arrives
    after keyboard focus, without moving focus or reviving Escape-dismissed
    help. No query or permission operation is added on locale changes.
    Validation: 398 local tests passed: 279 table/catalog/contract/shared-
    popup checks, 104 permission probe/batch regressions and 15 complete-
    console permission/certification cases. JavaScript syntax checks passed.
    Provider routes were mocked; this is not production AWS acceptance.
50. The AWS permission-report summary, standard explanatory notes and seven
    chained certification steps now use explicit locale bindings. Persisted
    counts format in the selected locale, including exact large decimal
    strings and known zero values. Certification help, per-step cost/write
    warnings and informational LEDs use keyboard/mouse popups without native
    titles; their existing status colors and decisions do not change.
    Candidate/existing-object metadata localizes labels, missing facts,
    sizes, restore tier/retention and Batch details while keeping customer
    names, object/report keys, job IDs and provider statuses literal.
    Intelligent-Tiering's non-applicable retention remains explicit.
    Locale changes retain the chain, help focus, tier icon and live status
    node: newer certification events cannot be overwritten by the initial
    report. Known explanatory notes translate; unknown provider text stays
    literal. No discovery, restore, copy or extra reader is introduced.
    Validation: 415 local tests passed (396 overview/table/certification/
    navigation/catalog/contracts and 19 complete-console permission cases).
    JavaScript syntax checks passed. Provider replies/events were simulated;
    this does not prove a real AWS restore or production operational acceptance.
51. AWS permission-table help now explicitly localizes all nine authored
    permission descriptions, combined-permission explanations and the
    unknown-permission fallback. Technical permission strings stay literal.
    Live/simulated/read/write/cost icons, recorded-result help and disabled
    placeholder action text repaint in place. Result colors, metadata,
    confirmation requirements, datasets and disabled state do not change.
    Recorded-result help cannot overwrite a newer individual-result LED.
    Eight remaining legacy capability captions now localize in rows and
    CSV, using exact mappings rather than translating arbitrary customer
    text. AST/catalog guards cover current backend-authored static capability
    captions, the backend probe catalog and legacy permission-help coverage.
    Keyboard/mouse help works without executing the explained AWS action;
    unknown provider evidence, codes and identifiers remain literal.
    Shared tooltip metadata updates no longer steal a hovered popup merely
    because another action retains keyboard focus. Disabled-action help
    retains its pointer owner through the locale change.
    Field help and action help hand off a single visible popup; genuine
    keyboard focus can return ownership to an action without stale field
    help reopening on the next locale refresh.
    Validation: 399 local tests passed (376 help/table/overview/shared-popup/
    catalog/contracts and 23 complete-console permission cases). JavaScript
    syntax checks passed. Provider operations were simulated; no production
    AWS request, restore or operational acceptance was performed.
52. Permission-report history now explicitly localizes its controls, saved-
    run dates, pagination/retry/loading phases, selection help, historical
    notice and scope-change/unknown-scope warnings. Existing catalog aliases
    are retained; only new phase/date/help copy adds keys. Option IDs remain
    literal and option/control identity, focus and the pending selection
    survive locale changes. Exact authored errors translate while unknown
    provider details remain literal in live notices. Failed or mismatched
    reads retain the prior report and restore its selection.
    Readonly history actions remain disabled, JSON evidence stays raw, and
    page/snapshot reads keep their independent guards, limit/cursor, priority
    and cancellation. Language changes never open a snapshot or retry a
    page. A scoped hidden-state rule prevents flex styling from exposing the
    history-more action when no cursor exists.
    Validation: 301 local tests passed (274 history/reader/catalog/frontend
    checks and 27 complete-console permission cases). JavaScript syntax checks
    passed. Provider replies were mocked; this is not real AWS or VDI acceptance.
53. Individual permission-check CSV export now uses explicit live localization
    for its action, loading/help/error/limit messages, fourteen headers and the
    saved-result date. Raw AWS evidence, codes, paths and exact IDs remain
    literal. The existing bounded current-results read, filename, delimiter,
    column order, UTF-8 BOM, quoting and spreadsheet-formula protection remain
    unchanged. An invalid page is not exported as an apparently empty result.
    One pending export owns its control; language changes neither reenable it
    nor read again. Closing/replacing the report or changing projects cancels
    its result, including a leave-and-return race. Historical/no-history report
    eligibility stays unchanged. Report-header actions wrap at narrow widths.
    Scoped Chromium tests cover both locales, literal/formula data, dates,
    download lifecycle, stale contexts and keyboard help at 390 px. Complete-
    console tests use real browser downloads to verify the BOM, schema, live
    warning and exactly one bounded GET. Provider replies are simulated; no
    cloud permission check or production write is performed.
    Validation: 397 local tests passed (370 scoped export/history/help/reader/
    catalog/frontend checks and 27 complete-console permission cases).
    JavaScript syntax checks passed. VDI visual acceptance remains separate.
54. Permission-report opening now explicitly localizes its ready/loading label,
    accessible button help and failure notice. Its existing managed report/
    preview reads retain their priority, fallback and cancellation. Locale
    changes and summary mutations do not restart a read or reenable a pending
    action. Project/visibility changes invalidate the opening owner so a late
    completion cannot replace a new context or clear its pending control.
    Automatic certification-refresh errors are live-localized only while the
    originating report remains eligible. The exact authored configuration-
    changed preview notice now translates with the retained report; unknown
    notes and provider error details remain literal. Existing certification,
    historical selection and AWS-operation gates are unchanged.
    Scoped Chromium tests exercise both locales, loading/success/error,
    managed 404 fallback, summary changes, duplicate clicks, project/visibility
    leave-and-return races, automatic-refresh errors and keyboard help at
    390 px. Complete-console tests exercise the actual mounted entry control
    with held GET replies; opening the report never performs an AWS check.
    Validation: 325 local tests passed (294 opening/overview/reader/catalog/
    frontend checks and 31 complete-console permission cases). JavaScript
    syntax checks passed. No production deployment or VDI acceptance.
55. Permission-report evidence: 16 exact application messages are localized
    for tables, individual results and both CSV paths. Unknown messages and
    provider exceptions stay literal. The individual CSV waits for a pending
    locale switch before formatting. Chromium covers live switching, the
    export race, raw data preservation and request counts. This is local
    validation, not production acceptance.
    Complete-console
    download tests use keyboard activation: the synthetic unhealthy-worker
    alert ribbon can intercept the report header's pointer path; assess this
    in the top-alert layout review, not as proof of pointer acceptance here.
    Remaining configuration validation, source actions and Status/Queue generated
    states, then maintenance/update substeps, still need closure against the
    scope matrix. Retained summary cards do not close the separate first-read/
    progress-message audit. Keep existing checked areas in regression.

### Delivery 56 — 29 December 2026 (independent of delivery 55)

Intelligent-Tiering controls and feedback listed above have now been checked.
The permission report uses current-locale labels, regional scope, request cost,
confirmation, queued/reused jobs, links and failure feedback. Chromium checks
two regions on one connection, one simulated submission, language changes,
missing pricing, historical read-only controls and retained job information
after refresh failure. No AWS call was made. Next: top-alert layout and
pointer access to report controls. Track the follow-up under B01 in the inventory.

Operational acceptance on the VDI remains separate from synthetic browser
verification. No reader promotion, production writes or backend behavior
change is included in this localization release.

| Surface | Progress | Evidence / remaining scope |
| --- | --- | --- |
| AWS permission-report opening and automatic-refresh feedback | Checked | test_permission_report_open_locale_browser.py uses the real managed reader, locale runtime, notification presenter and button help for both locales, one owned read, 404 preview fallback, summary mutations, project/visibility cancellation and leave-return races. Keyboard help fits at 390 px; pending state and disabled controls survive locale changes. Automatic-refresh notices cannot escape a closed report. Overview tests distinguish the exact configuration-changed note from literal provider notes, and complete-console cases check real entry controls with success/failure responses. No live permission test or production acceptance is performed. |
| Individual AWS permission-check CSV export | Checked | test_permission_individual_csv_locale_browser.py checks both locales, fourteen localized headers, valid/missing/invalid/epoch dates, unchanged literal provider data and large IDs, spreadsheet-formula escaping, CRLF/quoting/BOM, legitimate empty vs invalid pages, live pending/help/errors/limit messages, duplicate-click refusal and disabled-control retention. It covers close/project/leave-return/replaced-control cancellation and 390 px keyboard help/header wrapping. Complete-console cases download actual UTF-8 CSV files, switch locales during the pending GET and verify the live truncation notice without another request. Only persisted results are read; no cloud operation or VDI acceptance is claimed. |
| AWS permission-report saved-history controls and notices | Checked | test_permission_history_locale_browser.py covers both languages, exact large IDs, ISO/missing/invalid/epoch dates, retained option identity/focus/selection, pagination and selected-run concurrency, retry and current-report reads, scoped/malformed failures, closed/project-changed cancellation, late catalogs, readonly warnings and keyboard popups at 390 px without locale-triggered requests. Four complete-console cases verify pending selection, saved evidence, historical action disabling, scope warnings and actual end-of-history hiding. Existing asynchronous reader and snapshot guards remain in regression. Initial report opening, individual-result export and authored provider-adjacent evidence remain separate. |
| AWS permission-table descriptions, metadata/result help and legacy captions | Checked | test_permission_report_help_locale_browser.py exercises nine permission descriptions, combined/unknown permissions, both locale directions, live mouse/keyboard help, 390 px bounds, five metadata icon types, six unchanged result states/colors, disabled controls, newer individual-result ownership and exact legacy row/CSV mappings. The static AST/catalog test guards authored backend labels and the active probe permission catalog. Four new complete-console cases distinguish live from simulated checks and prove no permission operation or reread on locale changes. History, authored evidence messages and individual CSV remain separately scoped. |
| AWS permission-report summary and certification-chain facts/help | Checked | test_permission_report_overview_locale_browser.py checks EN/PT, large/missing/zero counts, ready/pending copy, exact known notes vs literal unknown evidence, seven steps, existing/candidate/absent/certified metadata, Intelligent-Tiering retention, missing facts, unchanged identifiers, node/focus retention and live popups at 390 px. Four new complete-console cases inject a certification event through the real listener and verify retained/newly translated status without resubscription or rereads. Table-specific help, history, individual CSV and HeadObject-search flows remain separate. |
| AWS permission-report table identity, validation and CSV formatting | Checked | test_permission_report_table_locale_browser.py covers EN/PT, stable rows/actions and literal selection, current preview capability templates, missing/invalid/epoch dates, raw evidence and codes, exact twelve-column quoted CSV, missing catalogs, alternate schema safety, newer probe ownership and keyboard download help at 390 px. Complete-console tests verify live table copy and keyboard CSV/JSON downloads without rereading the report; JSON remains raw. Summary, historical labels, operational chain/help and metadata remain separately scoped. |
| AWS certification-wave source navigation | Checked | test_certification_navigation_locale_browser.py exercises both languages, exact large IDs, literal wave names, accessible live popups at 390 px, one source handoff, missing/foreign context, failed reads and leave/return invalidation without cloud writes or replay. Complete-console certification cases also follow the resulting wave link through the real source selector. Report tables, dates, exports and other identities remain separate. |
| Restore-processing diagnosis and reason-row formatting | Checked | test_restore_diagnosis_locale_browser.py checks server-produced templates, all pending-availability advice variants, warning/error/accepted classes, Batch vs wave totals, literal provider data and keys, large decimal counts, recovery focus/no replay, cached reads, late/unavailable catalogs and paginated-row integration. test_restore_reason_pagination_locale_browser.py covers live page-navigation controls, first-page export qualifiers, loading/error states and known server messages without extra reads or changed cursors. test_console_report_reason_pages_browser.py retains bounded navigation, cancellation and exact download contracts. |
| Wave-report timing and execution | Checked | test_wave_operational_summary_locale_browser.py covers effective/calendar bases, both locales, zero/missing values, dates/bytes/counts, expanded segments, stable focus/table/help nodes, 390/1440 px, open popups, cached/failed/incompatible refreshes and late catalogs. Complete-console timing checks distinguish worker effort from duration and retain one report read. Other report blocks remain separate. |
| Queued-restore source navigation and notices | Checked | test_restore_source_navigation_locale_browser.py covers both languages, own/unknown errors, pending lookups, single dispatch, source/project ownership changes, modal close, handoff loading copy, newer-summary ownership and keyboard popup at 390 px. Two new complete-console cases verify a pending lookup and live error copy; existing real navigation/expiry cases remain in regression. Shared notice function/literal and legacy-string behavior is tested without changing destination routing. |
| Queued-restore live identity and metrics | Checked | test_queued_restore_live_locale_browser.py covers both languages and 390/1440 px, retained nodes/focus/text selection, literal identities and provider data, zero/missing values, pending-expiry and waiting/failure rules, polling fallback, empty global queue, role visibility/click guard, failed/wrong-scope reads, long values and catalog readiness. No locale-triggered read or navigation occurs. Navigation outcomes are reviewed separately. |
| Tier chart and progress catalog readiness | Checked | test_tier_catalog_readiness_browser.py covers report/queued valid, empty and missing tiers, resolved/rejected catalog loading, absent translation function, retained root/metric/focus and no extra reads. Existing tier and queued-report locale tests cover both normal locales and narrow layouts. This does not change tier statistics or imply VDI acceptance. |
| Queued-restore report facts and attempt history | Checked | test_queued_restore_report_locale_browser.py checks both directions at 390/1440 px, retained history nodes/focus/provider selection/tier subtree, literal technical data, dates/counts, completion and empty-state rules, readable report-copy fallbacks and failed/malformed refresh retention without rereads. Five complete-console restore-detail/navigation cases retain source/wave ownership and expiry behavior. Live identity/metric repainting remains separate. |
| Resume restore monitoring recovery action | Checked | test_restore_monitoring_resume_locale_browser.py covers both locale directions, live confirmation and keyboard help at 390 px, pending/cancelled/queued/already-queued/failed POST, context invalidation, cached failed refresh, delayed/unavailable catalogs, both allowed roles/job statuses and all three eligible wave states. Negative eligibility cases retain the existing guards. Tests use local synthetic replies, never AWS jobs. |
| Independent S3 observations and single-file recovery approval | Checked | test_restore_observation_locale_browser.py covers both languages, ADMIN/OPERATOR/VIEWER visibility, all known state/recovery labels, literal file keys and unknown states, timestamps, retained nodes/focus/selection, live confirmation, cancellation, pending/successful/rejected POST, invalidated context, failed refresh and delayed/unavailable catalogs. The request contract and authorization gate are unchanged; no AWS operation is performed by these synthetic tests. |
| Wave-report overall status and restore requirements | Checked | test_wave_report_status_locale_browser.py covers both directions for 21 status/evidence combinations, latest failed-task selection, matched/mismatched and creation timestamps, STANDARD preparation, restore counts/bytes, raw provider errors and selection, retained nodes/focus/export, failed refresh and delayed/unavailable catalogs. Severity and operational rules are unchanged; VDI acceptance is separate. |
| Base wave-report metadata and object samples | Checked | test_wave_report_metadata_locale_browser.py covers both directions, retained nodes/focus/export, dates and zero durations, Batch/task counts, cached/pending/failed/incompatible refreshes, embedded and legacy samples, empty/interrupted states, context replacement, late/unavailable catalogs and long literal keys. Complete-console legacy/signed cases verify the task-decorator integration. Operational summary tables remain separate. |
| Wave-report legacy inline failure evidence | Checked | test_wave_legacy_failure_locale_browser.py checks both locales, narrow/wide dialogs, literal provider messages, escaped content, exact IDs/hashes, count formatting, missing details, retained nodes/focus and report replacement. Complete-console legacy/signed cases verify compatibility and one report read. |
| Wave-report signed failure pages | Checked | test_wave_failure_locale_browser.py covers both locales, narrow/wide views, in-flight reads, changed/incompatible references, known server errors, cancellation, cached navigation, individual evidence, exact large file sizes, standard button help and literal JSON/download identities. test_console_failure_pages_browser.py retains bounded-cache and stale-response regression coverage. Legacy inline evidence remains separate. |
| S3 tier chart and wave/restore tier progress | Checked | test_wave_tier_locale_browser.py checks all three metrics, both locales, narrow/wide reports, empty/missing totals, literal tier names, live keyboard help, stable chart/table/select nodes and no new reads. Complete-console restore/source checks exercise integration; other report sections remain separately scoped. |
| Incremental configuration outcomes and queued receipts | Checked | test_incremental_configuration_locale_browser.py checks creation/discovery/scope outcomes, both locale directions, known and unknown failures, incomplete receipts, P0 refresh warnings, literal pipeline IDs and stable manual-retry identities. Broader creation flows retain their separate evidence below. |
| Wave configuration edit feedback | Checked | test_wave_edit_locale_browser.py covers EN/PT switches in eight save/refresh outcomes with the real notification renderer, retained drafts/focus/locks and unchanged request counts. Creation methods and other lifecycle controls remain separately scoped. |
| Monitor counters, delta and publication popups | Checked | test_restore_monitor_popup_locale_browser.py checks real locale changes, retained counter/info owners and focus, large formatted counts, unchanged icon palette, long delta history and bounded live popups at 390 px, catalog readiness and no new reads. Existing test_restore_monitor_browser.py keeps delta age/history, paging, data ownership, geometry and colors in regression. |
| Shared freshness metadata copy | Checked | test_console_freshness_locale_browser.py covers available/stale/preparing/failed/unknown timestamps, both locale directions, readable fallbacks on delayed/rejected catalogs, absent translator, unknown scopes, exact large version IDs, retained popup focus and no reads. test_console_read_models_browser.py covers projection metadata and retained data with current fixture dependencies. No freshness/availability policy changed. |
| Wave monitoring controls | Checked | Shared compact pager, 390/1440 px, EN/PT, direct jumps, pending and failed reads. See test_restore_monitor_browser.py. |
| Monitor removal confirmation and read/lane notices | Checked | test_restore_monitor_feedback_locale_browser.py checks both languages with the real shared confirmation helper and catalogs, cancel focus, one POST on acceptance, retained rows on failure, role recheck, unknown literal server details, standard keyboard help at 390 px and independent lane notices. Existing monitor and complete-console cases retain global scope, durable-list refresh and lane independence. No wave/history deletion or restore/transfer request is added. |
| Global/source transfer drain and source-entry project resume | Checked | test_transfer_drain_locale_browser.py checks both locales, live confirmations and notices, source/project ownership, current-state labels, count formatting, unknown vs zero, provider literals, known scope errors, confirmed-write/failed-refresh distinction and reported admission holds. Keyboard popups retain focus at 390 px. Locale-only work does not reload the queue, reannounce completion or expose a control before its first lane snapshot. Existing source-action, tooltip and complete-console monitor cases remain in regression. Project-wave-header controls remain separate. |
| Project-wave list, pager and project-header admission controls | Checked | test_project_wave_locale_browser.py checks both locales, 390/1440 px, retained table/row/control identity and focus, literal names/IDs, live keyboard popups, formatted metrics, pending page cursors, retained values and original observation times, known/unknown errors, first/slow reads, late/rejected catalogs, live confirmations, one mutation per approval, project-context changes, admission holds and confirmed-write/failed-refresh distinction. Existing read-model, sticky-table, tooltip and complete-console cases retain paging/filter/cancellation and independent lane behavior. No production or cloud operation is exercised. |
| Project-summary displayed values and state legend | Checked | test_project_summary_locale_browser.py checks both languages, 390/1440 px, state codes/descriptions and unchanged archive gates, six cost states, retained data/times after a failed refresh, pending reads, literal attention evidence, numeric formatting, live card help, focused popup owner, viewport bounds, accessible description, Escape and popup scroll retention. Existing async-summary cases preserve cancellation/retry/zero/mixed-value behavior; complete-console cases verify language-only formatting without another summary read. First-read/progress feedback retains a separate audit scope rather than being certified by this row. |
| Individual AWS permission probe feedback and overlay rows | Checked | test_permission_probe_locale_browser.py uses the real catalogs, shared consent, watcher and status LEDs for both locales, all row phases, explicit PutObject approval, known/unknown reasons, literal evidence/paths/large IDs, dates, invalid context, pending-submission ownership, viewport-bound keyboard help and overlay read notices. Existing permission/watch/catalog checks retain individual request and consent contracts; complete-console cases verify one POST, live pending/completed rows and no locale-triggered read. Project/group batch controls, historical report rendering, exports and restore certification are separate review areas. |
| AWS permission project/group batch controls | Checked | test_permission_batch_locale_browser.py checks both locales, three scopes, live consent, disabled/pending/ready/error/unavailable states, duplicate result events, formatted progress, missing totals, preserved readonly controls, changed context and the separate Batch Operations gate. Keyboard help is checked at 390/1440 px. Complete-console cases exercise each mounted control with one POST and a terminal read; individual-probe/watch regressions remain separate. No AWS checks, writes or restores are executed. |
| Operational restore-certification consent, controls and stream feedback | Checked | test_restore_certification_locale_browser.py checks both languages, both paid request modes, exact existing payloads, one POST per consent, canceled/changed context, created/reused/malformed receipts, confirmed action vs failed refresh, literal provider details and large IDs, current backend refusals, connection association, viewport-bound controls/help and terminal/reconnecting/unavailable stream text without replay. A static backend/catalog check guards new authored refusals. Complete-console cases exercise creation/new-attempt controls with provider routes mocked; no production wave, restore or AWS permission test is executed. Full report content and wave-link navigation remain separately scoped. |
| Header, Status and Queue | In review | Static labels, field hints and loading states in test_console_locale_audit_browser.py. Review generated panels separately. |
| Queue transfer and file histories | Checked | test_console_locale_audit_browser.py checks both charts in EN/PT with real catalogs, live switches during load and after a failed refresh, keyboard selection, numbers, singular counts, partial intervals, warnings and no extra API calls. test_transfer_history_browser.py covers delayed responses, empty and invalid data, navigation and focus. |
| Operational settings, AWS, OCI and cost | In review | Static operational labels, 19 hints and dialog headings covered. Check dynamic validation and confirmation separately. |
| Migrations | In review | Static project and source controls, pipeline history, inventory filters, report headings and task controls. Check dynamic creation, reports, exports, audit and recovery. |
| Source save results | Checked | test_console_locale_audit_browser.py exercises the actual submit handler and mutation overlay with both catalogs, language switches during saving and after rejection or success, draft/literal-name retention and one write per requested operation. Project eligibility and deactivation remain separate. |
| Source project eligibility selector | Checked | test_console_locale_audit_browser.py covers loading, timers, catalog states, all eight reasons, unknown literal details, current-project labels, literal project names, selected target retention, failures and no extra reads. test_async_source_project_browser.py checks stale responses and cancellation. Project moves still require backend validation when saved. |
| Source deletion and deactivation | Checked | test_console_locale_audit_browser.py exercises live confirmations, success/guard/error notices, exact backend refusal details, refresh failure and source/project changes. Literal names and pending state are retained; locale changes never repeat DELETE/POST. No production operation is exercised. |
| Source prefix editor | Checked | test_console_locale_audit_browser.py verifies literal paths, translated empty/validation states, standard keyboard popups, removal target identity, focus, input retention and lock restoration after locale switching. Changes are local to the draft until the source is saved. |
| Sign-in | Checked | test_console_export_login_browser.py loads the served document with no console session. Covers live language switching, password visibility and keyboard hint, required fields, password change and reuse, challenge, enrollment, recovery codes, protected returns and update overlay. The two catalogs are filtered once per process; no extra API calls or access to protected asset routes. |
| User menu, profile and MFA | Checked | test_console_locale_audit_browser.py covers live language switching on the served shell with the account controller, field errors, last-use dates, the authenticator limit popup, setup and recovery. The existing two-item list is reformatted in place; no profile refetch or repeat enrollment. test_console_sessions_browser.py covers closing while reads are pending. |
| User administration | Checked | test_console_locale_audit_browser.py and test_action_menu_browser.py cover role codes, unsaved changes, action menus, protected users, create/edit/reset and deletion prompts. Language switches preserve credentials and names without replaying requests. |
| Session administration | Checked | Status summary and settings tabs, history, expiry, eight revocation reasons, dates, roles and restricted actions. test_console_locale_audit_browser.py switches languages during a delayed revocation and after failure; test_console_sessions_browser.py covers paging, pending reads and keyboard focus. |
| Authentication audit | Checked | test_console_locale_audit_browser.py covers applied vs draft filters, email actors, language changes during a pending read, escaped target names, codes, dates, invalid filters and empty results. test_frontend_contract.py checks both catalogs against the event codes emitted by the API, including P0. |
| Security alerts | Checked | test_console_locale_audit_browser.py checks localized counts, retained alerts after failure, keyboard focus, popup labels, dismissal and navigation to audit filters. test_console_sessions_browser.py covers coalescing, delayed reads, recovery and partial responses. |
| General settings | Checked | test_console_locale_audit_browser.py covers password history, Queue timeline, IP options, unsaved fields, the endpoint confirmation phrase, rejected and accepted simulated requests and redirect countdown. It switches languages during a slow policy read, after five minutes and after a rejected refresh while retaining the original response time, input and focus. test_console_sessions_browser.py covers late reads and network failures. |
| Shared read notices | Checked | test_console_panel_reads_browser.py covers timeouts, receipt dates and cancellation. A locale switch redraws the notice for the same visible context without replaying a read. Domain-specific messages and locale-scoped panels still need their own checks. |
| Application logs and diagnostic bundle | Checked | test_console_locale_audit_browser.py switches EN/PT without replacing raw logs, losing the PAR prefix or repeating requests. Covers empty results, collection conflicts, HTTP rejection and the save-only action. test_console_panel_reads_browser.py and test_diagnostic_telemetry_browser.py cover polling, telemetry selection, upload and clipboard messages. |
| Standalone diagnostics | Checked | test_diagnostics_browser.py covers live changes during collection, PAR replacement, retry, host failure, rejected intervals, unreadable and incompatible results. Pending takes precedence over an older failure even without catalogs. Host messages are not displayed verbatim and switching languages does not start an upload. |
| Persisted notifications | Checked | test_console_locale_audit_browser.py checks the Status heading, period, older page button, active tooltip, retained errors, severity, original event text, names and focus through both languages without fetching again. test_console_notification_center_browser.py covers paging, filtering, cancellation, SSE and error recovery. Stored event messages and codes stay verbatim. |
| Transient notifications | In review | test_console_locale_audit_browser.py covers dismiss and destination actions, keyboard focus, project moves, timeout deduplication and open hints. Function renderers now own their locale and can safely retain provider literals; plain-string legacy translation is unchanged. test_restore_source_navigation_locale_browser.py verifies both contracts. test_operational_locale_catalogs.py checks fixed shell notices. Remaining: interpolated messages in individual callers. |
| About and anonymous presence | Checked | test_console_locale_audit_browser.py verifies every descriptive paragraph, metric label, link, version and image alt in EN/PT; missing, singular, plural, zero and grouped values reuse the existing heartbeat. test_console_health_panels_browser.py checks both languages for the two-minute window in the Status popup. |
| Operational status bar and top alerts | Checked | test_console_locale_audit_browser.py covers live switches with an active alert, focus, navigation, count formatting, low disk, retained data and loading states. test_console_health_panels_browser.py verifies stale leases, failed tasks and no additional host samples or reads. test_async_operational_ticker_browser.py exercises independent VM and alert requests. |
| PostgreSQL backup settings | Checked | test_console_locale_audit_browser.py and test_backup_settings_browser.py cover scheduling, OCI bucket resolution, live hints, draft prefixes, last and recent jobs, empty history and errors. Language switches retain provider evidence without replaying requests. Reopening clears stale scheduler observations. |
| Status backup inventory | Checked | test_console_health_panels_browser.py verifies that locale changes retain the selected page without a request, distinguish missing measurements from zero and unknown headers from invalid formats, and preserve names. test_backup_inventory.py guards the recovery disclaimer in both catalogs. |
| Maintenance | In review | test_maintenance_browser.py switches languages with entry and release in flight, including conflict messages, disabled controls, localized hints and checkpoint status. Banner layout stays stable on Queue navigation from 320 to 1920 px. test_maintenance_banner_independent_browser.py checks preview failures and stale reads. Still review embedded update results and regional maintenance. |
| Platform update check, commits and installed notes | Checked | test_console_locale_audit_browser.py switches languages during check and notes requests, after failure and with a partial history. Focus, host checks, permission to install, subject and authored text are preserved. test_update_release_notes_browser.py covers slow and cancelled reads, applied commits, technical changes and narrow screens; test_console_sessions_browser.py checks authorization on reopen. |
| Update workflow | Checked | test_console_locale_audit_browser.py exercises the global confirmation with an expanded preview, fallback progress, pending cancellation, failed checkpoint evidence in both maintenance and update results, operator-entered reasons and keyboard focus. test_update_session_browser.py checks the early restart overlay, live step details, timers, backup, worker descriptions, reconnect and cancellation. test_update_confirmation_layout_browser.py checks 320–1280 px. No host update is performed. |
| Regional AWS maintenance | Checked | test_regional_maintenance_browser.py and test_s3_endpoint_rollout_browser.py cover worker focus, hints, stop notices, profile preview and save, stale data and localized rejections without replaying requests. |
| AWS regional profile editor | Checked | test_aws_region_catalog_browser.py exercises the real settings modal, public/private inputs, role read failures with unsaved values, region actions, timestamps and route test results on language switch. |
| AWS region catalog | Checked | test_aws_region_catalog_browser.py and test_aws_region_catalog_js.py cover count, timestamps, failed refresh, saved rows, concurrent updates and switching language during a request without reloading or dispatching another update. |
| Source and wave cost estimates | Checked | test_console_cost_modal_browser.py, test_console_cost_tooltips_browser.py and test_console_locale_audit_browser.py exercise pagination consistency, hints, unavailable vs zero costs, retained readings and switching languages without fetching estimates again. |
| AWS public pricing | Checked | test_async_public_pricing.py and test_console_locale_audit_browser.py cover retained prices, last-read dates, a pending or uncertain outbound setting, missing vs zero rates, units, selected region, focus and refresh confirmation with no extra writes. |
| AWS connection rates and API limits | Checked | test_async_aws_limits.py and test_console_locale_audit_browser.py cover localized fields and hints, unmodified connection names, changed checkboxes, draft rates, empty vs zero values and rejected submissions without replay. |
| AWS connection list and actions | Checked | test_console_locale_audit_browser.py and test_aws_auth_blocker_browser.py cover keyboard hints, account labels, localized counts, pre-check errors and archive/delete confirmation without repeating requests. |
| AWS local configuration | Checked | Switch languages with expanded historical metadata and a failed refresh. Preserve focus, secret status and literal identifiers without querying AWS or Vault. |
| AWS connection permission templates | Checked | test_async_aws_templates.py covers the DUMMY confirmation, regional and placeholder warnings, and failed refresh with a retained policy. A locale change preserves JSON and download eligibility. |
| AWS Secret inventory and registration | Checked | test_console_locale_audit_browser.py covers selected and unavailable options, literal identifiers, schema v2, retained read errors and a registration conflict without replay. test_async_source_project_browser.py also covers superseded reads. Settings no longer reloads its catalogs when the language changes. |
| Discovery and rediscovery submission | Checked | test_console_locale_audit_browser.py and test_import_pipeline_full_console_browser.py cover remote API, S3 manifest and CSV upload. Switch languages with the form open, after a CSV row error and while submitting. Keep file and reason, report confirmed submission separately from refresh failure. |
| Rediscovery changes and revision review | Checked | test_console_locale_audit_browser.py and test_async_discovery_changes_browser.py cover loading, empty, failure and ready states, OCI validation, change types, dates, sizes, literal keys, focus, confirmation and context changes. The banner retains the review button; switching locales reuses both scoped reads. |
| OCI destination reconciliation | Checked | test_async_source_project_browser.py and test_console_locale_audit_browser.py check the source-bound confirmation, in-flight and completed notifications, safe provider codes, missing vs zero counts and divergence vs failed or stale checks. Language changes do not repeat a validation. |
| Wave-report milestone timeline | Checked | test_wave_report_timeline_locale_browser.py checks both directions at 390/1440 px, stage/state/header labels, exact decimal counts, dates, literal unknown provider evidence, retained nodes/focus/text selection, failed refresh and late/unavailable catalogs. test_console_wave_report_browser.py verifies report composition with one read. No VDI acceptance is implied. |
| Wave timeline entry controls | Checked | test_flight_board_totals_browser.py covers separate Queue/source availability probes, keyboard help, loading, unavailable, empty and ready states. Language switching updates both buttons without another probe. |
| Open wave timeline | Checked | test_console_flight_board_browser.py and test_flight_board_totals_browser.py switch languages during slow and published reads, with an overlay, on stale or failed refresh and after access denial. Keep the authorized snapshot, reading position and keyboard focus without a new request. |
| Wave timeline progress and lane origins | Checked | test_flight_board_totals_browser.py covers all four supplied progress phases, retained work, the projected and overdue backlog, and localized segment counts with literal wave names. The server remains the authority for percentages. |
| Pipeline history table, recovery and restore release | Checked | test_console_pipeline_history_browser.py verifies page 2, controls, focus, stale data and invalid responses. test_source_deep_audit_context_browser.py checks both confirmations, all recovery blockers against the backend, original IDs, source changes, refresh failure after success and one submission only. The history reader reuses its current page. |
| Discovered inventory and object details | Checked | test_async_inventory_browser.py and test_async_object_detail_browser.py cover invalid filters, retained pages, retry cursors, focus and scroll, object identity, integrity and verification dates. test_import_pipeline_full_console_browser.py switches languages across both dialogs, verifies that the S3 key stays literal, restores focus to it and checks that neither read is repeated. |
| Source inventory summary | Checked | test_import_pipeline_full_console_browser.py switches languages with a selected tier metric, keyboard focus, localized counts, an old inventory and HeadBucket evidence. No additional source summary read. test_console_panel_reads_browser.py checks both slow-read messages and the original request count. Provider error details and bucket paths stay literal. |
| Durable queue and recovery | Checked | test_console_locale_audit_browser.py switches languages during the request, on stale data and during both recovery flows. The global scope is explicit. Counts, date, keyboard tooltip, filter, evidence and one POST per confirmation are checked. test_async_operational_modals_browser.py covers filter changes and cancellation. test_operational_locale_catalogs.py checks all backend wait reasons. |
| Wave control confirmations and result feedback | Checked | test_wave_control_locale_browser.py exercises seven actions in both locale directions, pending confirmations, late replies, counts, missing vs zero values, known/unknown errors, paid-restore warnings, isolated-validation blockers and stale source/report contexts without duplicate writes. test_async_panel_preparation_browser.py retains the existing selective-restore/P0 guard checks. Menu presentation is a separate review. |
| Wave action menus and icon help | Checked | test_wave_action_menu_locale_browser.py covers all action labels, disabled/history reasons, literal names, stable menu/button identity and focus, keyboard navigation, header states, open summary help, cached/pending/failed cost hints, cancellation and 390/1440 px layouts. test_action_menu_browser.py checks in-place shared-menu updates; existing memory/cost/retry/template tests remain in regression. |
| CSV exports (settings, source, project, wave, tasks, events) | Checked | test_console_locale_audit_browser.py covers switches during settings lookup, generation, uncertain results, cancel and removal confirmations. Exact large IDs, grouped byte counts, version labels, reference dates, download focus and one mutation per action. test_console_exports_browser.py covers paging, polling, scoped links, retries and mobile layout. Executive CSV uses a separate dialog. |
| Executive CSV and reuse policy | Checked | test_console_locale_audit_browser.py switches languages during lookup, with unsaved form values and during save. Dates, byte and source counts, exact versions, reuse, pause reasons, focus and one POST are covered. test_executive_exports_browser.py covers reuse of the same request after an uncertain response. |
| Executive CSV automation menu and previous schedule | Checked | test_console_locale_audit_browser.py switches during loading, preview and PAR confirmation. It checks focus, edited cron, secret handling, literal project names, batch counts and a single write. test_executive_automation_http.py distinguishes deleted projects and test rows. test_executive_automation_browser.py covers retries, late reads and unsaved settings. The multi-project editor is separate. |
| Multi-project executive reports | Checked | test_console_locale_audit_browser.py switches with an open action menu, LED tooltip, delete and PAR confirmations, preview, project selection and unsaved edits. Check literal IDs, error paths and no repeated writes. test_executive_cron_description.py and test_executive_report_http.py verify the parsed schedule used for localized descriptions. The unrelated revision 123 migration test also fails on base dbec617a. |
| Migrations – create and rename projects | Checked | Both forms, draft and focus retention, duplicate names, pending submission and success notices in both languages. Project names remain literal; switching languages never repeats a write. |
| Migrations – project catalog and archive | Checked | test_console_locale_audit_browser.py and test_async_project_catalog_browser.py: pending catalog, literal project and source names, refresh hint and failed refresh, invalid archive preview, live confirmation, active-work refusal and selection changes. No repeat submission or reads on language switch. |
| Discovery cancellation outcomes | Checked | test_console_discovery_panel_browser.py covers both locale directions, pending requests, confirmed vs uncertain stop outcomes, separate refresh warnings and no repeated actions or reads when switching languages. |
| Deep-audit queue pause/resume controls | Checked | test_deep_audit_queue_locale_browser.py covers both actions and locale directions, retained keyboard focus, stale/pending disabled controls, counts, incomplete replies and refresh warnings without replay. Progress coverage is listed separately below. |
| Deep-audit progress cards | Checked | test_deep_audit_progress_locale_browser.py uses the real locale runtime for all six states, both language directions, dates and counts, literal identities, known/unknown errors, retained data, focus and expansion, empty data and a pending response. The reader remains global rather than language-scoped. |
| Status/Queue locale-only refresh | Checked | test_operational_locale_refresh_browser.py verifies retained values/errors, in-flight reads, focus, both locales and daily feeds. The complete-shell case in test_console_health_panels_browser.py checks both views with the API cache cleared and without manually refreshing after translation. Periodic/manual refresh and publication-driven reads remain separate mechanisms. |
| Shared operational card and field-help popups | Checked | test_operational_card_locale_browser.py uses the real locale runtime for both initial languages, factory/enhanced controls, known/unknown help, literal identities, retained focus and descriptions, viewport limits and late readiness. test_console_health_panels_browser.py checks About/Sobre labels in the complete shell. Reusable field-help coverage is synthetic, not a claim of VDI acceptance. |
| Dynamic panels and cross-cutting controls | Pending | Status, queue, generated dialogs, menus, tables, chart labels, dates, counts and error paths beyond the scoped rows above. |
