(() => {
  'use strict';
  const defaults={
    permissionInfo:'About {{permission}}',
    helpAssume:'Lets Raijin assume the migration role and obtain temporary credentials with the granted privileges for discovery, restore and transfer.',
    helpBucketRegion:'Queries the real bucket region. Raijin confirms topology before using a source or control bucket; S3 Batch Operations must use the correct region.',
    helpList:'Lists bucket keys and prefixes. Remote discovery uses it to build inventory; the control bucket uses it to locate S3 Batch Operations manifests and reports.',
    helpRead:'Reads object content. Validation safely reads up to one byte; transfer then uses this permission to read source objects, manifests and Batch reports.',
    helpVersion:'Reads the exact object version for versioned migrations, preserving the version discovered for transfer.',
    helpWrite:'Writes the S3 Batch Operations manifest and certification/migration reports to the control bucket.',
    helpRestore:'Requests AWS restoration of an archived object so it becomes available for copying to OCI.',
    helpPassRole:'Allows Raijin to delegate the Batch Operations role to S3 Batch. Without this delegation, AWS cannot run the restore job.',
    helpCreateJob:'Creates the S3 Batch Operations job that processes the manifest and requests restoration of the selected objects.',
    helpOther:'AWS permission used by Raijin at this migration step.',
    probeReal:'Live check',probeRealHelp:'When run, queries AWS or assumes a role; this is not an IAM simulation.',
    probeSimulation:'IAM simulation',probeSimulationHelp:'Does not execute the operation and does not confirm bucket or endpoint policies or actual access.',
    probeCost:'May incur charges',probeCostHelp:'Live AWS requests may incur charges according to the service and contract.',
    probeRead:'Does not change resources',probeReadHelp:'This check reads or authenticates without changing resources. Authentication may issue temporary credentials.',
    probeWrite:'Creates or changes resources',probeWriteHelp:'A live check that may create or change AWS resources and requires explicit confirmation.',
    resultLabel:'Recorded result: {{status}}',
    resultHelp:'Recorded report result: {{status}}. Individual checks are stored separately and shown in this row.',
    testLabel:'Test',disabledCheckHelp:'This row has no repeat action in this report. Review its evidence and the available project or source checks.',
    connectionConfig:'AWS connection configuration',regionalConfig:'AWS regional configuration',
    executeRestore:'Run Batch restore and process manifest/report',writeTest:'Write a test object to the control bucket',
    identity:'AWS identity',connectionSession:'AWS connection session',
    submitBatch:'Submit Batch job and delegate role (operational certification)',sourceTests:'Source bucket checks',
    summaryReady:'Validation completed without failures.',
    summaryPending:'Some checks failed or still need operational evidence.',
    summaryCounts:'{{passed}} passed · {{failed}} failed',
    summaryUnknown:' · {{unknown}} unconfirmed',
    sharedHeading:'Shared connection checks',sourceHeading:'Source-specific checks',
    noSources:'This project has no active sources.',
    noHistory:'No validation has been recorded for this project. Active sources have not been tested; choose a test above to start live AWS validation.',
    previewNote:'Local preview: no permission is confirmed until its live test is run.',
    scopeChangedNote:'The configuration changed or could not be verified since the previous report. Showing the current configuration without assuming permissions; the previous report remains in history.',
    scopeNote:'The role and control bucket are evaluated per profile and regional route. Each source checks its bucket, prefixes and a real read of up to one byte. Operational certification creates an operator-approved production wave; when the Batch report accepts the restore per object, the Batch role is certified and the wave continues through OCI copying.',
    originalNote:'The summary and CSV refer to the original report. Individual checks appear in their rows and are stored separately; review each result before drawing conclusions about current access.',
    chainTitle:'Operational Batch certification — chained steps',
    chainHelp:'These permissions belong to one real S3 Batch Operations operation. Raijin does not simulate them separately: an approved one-object production wave lets each step use the previous step’s safe output. PASSED or FAILED is shown only when AWS supplies execution evidence.',
    writeManifestStep:'write manifest',passRoleStep:'delegate role to Batch',createJobStep:'create job',
    readManifestStep:'Batch reads manifest',requestRestoreStep:'request restore',
    writeReportStep:'Batch writes report',readReportStep:'Raijin reads report',
    inProgress:'IN PROGRESS',realStep:'Real operation',
    realStepHelp:'A live certification step; executed only after explicit approval.',
    costStep:'May incur charges',costStepHelp:'Batch certification and restore may incur AWS charges.',
    writeStep:'Creates or changes resources',
    writeStepHelp:'This step may create or change AWS resources as part of an approved production certification.',
    waveLabel:'Wave',sourceLabel:'Source',
    notStarted:'Not started yet: use “Test Batch Operations role” to create a production certification wave.',
    noSource:'no eligible source',unidentifiedSource:'not identified',
    noArchived:'No eligible archived object was found.',waitingObject:'waiting for an eligible restore object.',
    object:'Object',candidate:'Candidate object',unidentifiedObject:'not identified yet',
    sizeUnavailable:'size unavailable',tierUnavailable:'storage tier not identified',
    tierHelp:'S3 {{tier}}\nSize: {{size}}',
    restore:'Restore',retention:'retention',retentionValue:'{{days}} d',
    retentionNotApplicable:'does not apply to this storage class',unavailable:'unavailable',
    batchJob:'Batch job',notSubmitted:'not submitted yet',waiting:'waiting',batchReport:'Batch report',
    downloadCsv:'Download report CSV',downloadJson:'Download JSON',
    csvHelp:'Downloads the displayed report using the selected interface language. It does not run permission checks.',
    jsonHelp:'Downloads the original report evidence without translating provider data.',
    scope:'Scope',origin:'Origin',role:'Role',capability:'Capability',permission:'Permission',
    resource:'Resource',method:'Method',result:'Result',validatedAt:'Last validation',
    awsCode:'AWS code',http:'HTTP',evidence:'AWS evidence',action:'Action',
    connectionScope:'AWS CONNECTION',sourceScope:'SOURCE',
    connection:'AWS connection: {{name}}',regionAndBucket:'region: {{region}} · control bucket: {{bucket}}',
    unknownRegion:'not identified',notValidated:'Not yet validated',invalidDate:'Validation time unavailable',
    authorized:'Authorized',unconfirmed:'No confirmation',
    assume:'Assume migration role',location:'Bucket region and topology',
    controlRegion:'Control bucket region',listBatch:'List Batch manifests and reports',
    writeManifest:'Write production manifest',createJob:'Create production Batch job',
    passRole:'Delegate role to Batch',versioned:'Read versioned objects',
    discovery:'Remote discovery (prefix {{prefix}})',read:'Read for transfer (prefix {{prefix}})',
    certify:'Operational certification of {{permission}}',simulate:'IAM simulation of {{permission}}'
  };
  const copy=(key,values={})=>{
    const full='permissionReportTable.'+key,translated=window.t?.(full,values);
    return translated&&translated!==full?translated:
      (Object.hasOwn(defaults,key)?defaults[key]:String(key))
        .replace(/{{(\w+)}}/g,(_,name)=>String(values[name]??''));
  };
  const locale=()=>window.raijinLocale?.()||'en-US';
  const capabilities=new Map([
    ['Assumir role de migração','assume'],['Região e topologia do bucket','location'],
    ['Região do bucket de controle','controlRegion'],['Listar manifestos e relatórios do Batch','listBatch'],
    ['Gravar manifesto produtivo','writeManifest'],['Criar job Batch produtivo','createJob'],
    ['Delegar role ao Batch','passRole'],['Leitura de objetos versionados','versioned'],
    ['Configuração da conexão AWS','connectionConfig'],['Configuração regional AWS','regionalConfig'],
    ['Executar restore Batch e processar manifesto/relatório','executeRestore'],
    ['Gravar objeto de teste no bucket de controle','writeTest'],['Identidade AWS','identity'],
    ['Sessão da conexão AWS','connectionSession'],
    ['Submeter job Batch e delegar role (certificação operacional)','submitBatch'],
    ['Testes do bucket da source','sourceTests']
  ]);
  function capability(value){
    const raw=String(value??'');
    if(capabilities.has(raw))return copy(capabilities.get(raw));
    for(const [pattern,key,parameter] of [
      [/^Discovery remoto \(prefixo ([\s\S]*)\)$/,'discovery','prefix'],
      [/^Leitura para transferência \(prefixo ([\s\S]*)\)$/,'read','prefix'],
      [/^Certificação operacional de ([\s\S]+)$/,'certify','permission'],
      [/^Simulação IAM de ([\s\S]+)$/,'simulate','permission']
    ]){
      const match=raw.match(pattern);if(match)return copy(key,{[parameter]:match[1]});
    }
    return raw;
  }
  const date=value=>{
    if(value==null||value==='')return null;
    const parsed=new Date(value);return Number.isFinite(parsed.getTime())?parsed:null;
  };
  const stamp=value=>date(value)?.toLocaleString(locale())||'';
  let bindings=[];
  function bind(element,render){
    if(!element)return;
    window.raijinExplicitLocale?.(element);
    const update=()=>{
      if(element.isConnected){const value=String(render());if(element.textContent!==value)element.textContent=value;}
    };
    bindings.push(update);update();
  }
  function directLabel(parent,render){
    if(!parent)return;
    const previous=parent.permissionReportTableLabel;
    const label=previous?.parentElement===parent?previous:document.createElement('span');
    parent.permissionReportTableLabel=label;
    for(const child of [...parent.childNodes])if(child.nodeType===Node.TEXT_NODE)child.remove();
    parent.prepend(label);bind(label,render);
  }
  const authoredEvidence=new Map([
    ['A source não possui conexão AWS.','noConnection'],
    ['Uma ou mais sources não possuem conexão AWS.','missingConnections'],
    ['Região da source e perfil regional ativo não estão alinhados.','wrongRegion'],
    ['A sessão compartilhada da conexão AWS não pôde ser criada; consulte a seção da conexão.','sessionFailed'],
    ['Não há objeto versionado disponível para leitura segura neste inventário.','noVersion'],
    ['Requer certificação Batch produtiva e confirmação explícita.','needsBatch'],
    ['Objeto de teste criado e mantido no bucket de controle; nenhum job Batch foi criado.','testWritten'],
    ['Objeto já existente ou conflito; não é possível comprovar a gravação desta tentativa.','writeConflict'],
    ['O resultado anterior era apenas uma simulação; é necessária certificação Batch real.','simulationOnly'],
    ['Ainda não testado.','notTested'],
    ['A evidência Batch anterior não comprova o perfil regional atual.','oldProfile'],
    ['Não foi encontrada amostra segura nas primeiras 25 chaves listadas neste prefixo; a ausência de amostra não indica falha de permissão.','noSafeKey'],
    ['Os objetos descobertos neste escopo exigem restore antes da leitura; não há amostra segura para testar GetObject agora. Isso não indica falha de permissão.','archivedOnly'],
    ['Nenhum objeto foi encontrado no discovery deste escopo. A permissão é necessária para a source, mas o Raijin não inventa uma chave para testar GetObject; execute novo discovery quando houver um objeto para obter uma evidência real.','noObjects'],
    ['Simulação de política IAM; não confirma acesso real nem políticas do endpoint ou do recurso.','iamSimulation'],
    ['Simulação de política IAM; não confirma acesso real nem políticas do endpoint ou do recurso. Existem condições de contexto não fornecidas.','iamContext'],
  ]);
  function evidenceMessage(evidence){
    const raw=evidence?.message;
    if(evidence?.exception || !authoredEvidence.has(raw))return raw;
    const key='permissionReportTable.evidence.'+authoredEvidence.get(raw);
    const value=window.t?.(key);
    return value && value!==key ? value : raw;
  }
  const evidenceText=(evidence,includeDecision=false)=>[
    evidence?.aws_code&&'AWS: '+evidence.aws_code,
    evidence?.http_status&&'HTTP '+evidence.http_status,
    includeDecision&&evidence?.decision&&'IAM: '+evidence.decision,evidenceMessage(evidence)
  ].filter(Boolean).join(' · ');
  const number=value=>{
    const valid=typeof value==='string'&&/^\d+$/.test(value)?BigInt(value):value;
    return typeof valid==='bigint'||typeof valid==='number'&&Number.isFinite(valid)?
      valid.toLocaleString(locale()):copy('unavailable');
  };
  function attribute(element,name,value){
    if(element.getAttribute(name)!==String(value))element.setAttribute(name,String(value));
  }
  function help(element,label,render){
    if(!element)return;
    const update=()=>{
      if(!element.isConnected)return;
      attribute(element,'aria-label',typeof label==='function'?label():copy(label));
      const description=render();attribute(element,'data-popup-text',description);
      if(element.hasAttribute('aria-description'))attribute(element,'aria-description',description);
      attribute(element,'data-live-popup','');element.removeAttribute('title');
    };
    bindings.push(update);update();
  }
  function textNode(node,render){
    if(!node)return;
    window.raijinExplicitLocale?.(node.parentElement);
    const update=()=>{if(node.isConnected){const value=String(render());if(node.nodeValue!==value)node.nodeValue=value;}};
    bindings.push(update);update();
  }
  function field(parent,tag,render){
    const element=document.createElement(tag);parent.append(element);bind(element,render);
    if(tag==='code')element.setAttribute('data-i18n-literal','');
    return element;
  }
  function mountCertificationDetail(detail,wave){
    if(!detail)return;
    const icon=detail.querySelector('.s3-tier-icon');detail.replaceChildren();
    field(detail,'span',()=>copy(wave.existing_wave_id?'object':'candidate')+': ');
    field(detail,'code',()=>wave.object_key||copy('unidentifiedObject'));
    const size=()=>wave.size_bytes!=null?(typeof bytes==='function'?bytes(wave.size_bytes):number(wave.size_bytes)+' B'):copy('sizeUnavailable');
    field(detail,'span',()=>' · '+size()+' · ');
    if(icon){
      detail.append(icon);icon.removeAttribute('data-rich-help');
      help(icon,()=>String(icon.getAttribute('aria-label')||'S3 '+wave.storage_class),
        ()=>copy('tierHelp',{tier:wave.storage_class,size:size()}));
    }else field(detail,'span',()=>wave.storage_class||copy('tierUnavailable'));
    if(!wave.existing_wave_id)return;
    detail.append(document.createElement('br'));
    field(detail,'span',()=>copy('restore')+': '+(wave.restore_tier||copy('unavailable'))+' · '+copy('retention')+' '+
      (wave.retention_applies===false?copy('retentionNotApplicable'):wave.restore_days!=null?
        copy('retentionValue',{days:number(wave.restore_days)}):copy('unavailable')));
    detail.append(document.createElement('br'));
    field(detail,'span',()=>copy('batchJob')+': ');
    field(detail,'code',()=>wave.batch_job_id||copy('notSubmitted'));
    field(detail,'span',()=>' · '+(wave.batch_job_status||copy('waiting')));
    if(wave.batch_report_key){
      detail.append(document.createElement('br'));field(detail,'span',()=>copy('batchReport')+': ');
      field(detail,'code',()=>String(wave.batch_report_key));
    }
  }
  function mountChain(chain,connection){
    if(!chain?.classList.contains('permission-operational-chain'))return;
    const wave=connection.restore_test,heading=chain.querySelector('h4');
    directLabel(heading,()=>copy('chainTitle')+' ');
    help(heading?.querySelector('.help'),'chainTitle',()=>copy('chainHelp'));
    const steps=['writeManifestStep','passRoleStep','createJobStep','readManifestStep','requestRestoreStep','writeReportStep','readReportStep'];
    const certified=connection.checks?.some(check=>check.method==='BATCH_COMPLETION_REPORT');
    const state=()=>certified?'PASSED':wave?.existing_wave_id?copy('inProgress'):'UNKNOWN';
    [...(chain.querySelector('ol')?.children||[])].forEach((item,index)=>{
      if(!steps[index])return;
      const old=[...item.childNodes].find(node=>node.nodeType===Node.TEXT_NODE&&node.nodeValue.trim().startsWith('—'));
      if(old)textNode(old,()=>' — '+copy(steps[index]));
      item.querySelector('code')?.setAttribute('data-i18n-literal','');
      const led=item.querySelector('.permission-led');
      if(led){led.tabIndex=0;help(led,state,state);}
      else bind(item.querySelector('.permission-step-state'),state);
      const hints=new Map([['Operação real',['realStep','realStepHelp']],
        ['Pode gerar custo',['costStep','costStepHelp']],['Altera ou cria recursos',['writeStep','writeStepHelp']]]);
      for(const icon of item.querySelectorAll('.help')){
        const keys=icon.permissionChainHelpKeys||hints.get(icon.getAttribute('aria-label'));
        if(keys){icon.permissionChainHelpKeys=keys;help(icon,keys[0],()=>copy(keys[1]));}
      }
    });
    const status=chain.querySelector('p'),source=status?.querySelector('b');
    // Legacy renderers without the permanent wave/source block remain untouched.
    if(source){
      const nodes=[...status.childNodes].filter(node=>node.nodeType===Node.TEXT_NODE&&node.nodeValue.trim());
      textNode(nodes[0],()=>copy('waveLabel')+': '+(wave?.existing_wave_id?'':copy('notStarted')));
      textNode(nodes[1],()=>copy('sourceLabel')+': ');
      bind(source,()=>wave?.source_name||copy(wave?.existing_wave_id?'unidentifiedSource':'noSource'));
      const link=status.querySelector('[data-permission-certification-wave]');
      if(link)bind(link,()=>wave.wave_name||'#'+String(wave.existing_wave_id));
      const live=status.querySelector('.permission-wave-status');if(live)window.raijinExplicitLocale?.(live);
      if(!wave?.existing_wave_id&&!wave?.eligible)textNode(nodes[2],()=>' — '+
        (wave?.reason==='Nenhum objeto arquivado elegível foi encontrado.'?copy('noArchived'):wave?.reason||copy('waitingObject')));
    }
    if(wave)mountCertificationDetail(chain.querySelector('[data-permission-certification-detail]'),wave);
  }
  function mountOverview(root,report){
    const summary=[...root.children].find(node=>node.tagName==='P'&&node.querySelector(':scope > b'));
    if(summary){
      const title=summary.querySelector('b'),counts=document.createElement('span');
      summary.dataset.permissionReportSummary='';summary.replaceChildren(title,document.createTextNode(' '),counts);
      bind(title,()=>copy(report.ready?'summaryReady':'summaryPending'));
      bind(counts,()=>copy('summaryCounts',{passed:number(report.counts?.PASSED||0),failed:number(report.counts?.FAILED||0)})+
        (Number(report.counts?.UNKNOWN||0)!==0?copy('summaryUnknown',{unknown:number(report.counts.UNKNOWN)}):'')+'.');
    }
    for(const heading of root.querySelectorAll(':scope > h3:not([data-permission-connection-index]):not([data-permission-source-index])')){
      if(heading.querySelector('small'))continue;
      const key=heading.permissionOverviewKey||new Map([['Verificações compartilhadas por conexão','sharedHeading'],['Verificações específicas por source','sourceHeading']]).get(heading.textContent.trim());
      if(key){heading.permissionOverviewKey=key;bind(heading,()=>copy(key));}
    }
    const notes=new Map([
      ['O projeto não possui sources ativas.','noSources'],
      ['Ainda não há validação registrada para este projeto. As sources ativas não foram testadas ainda; escolha um dos testes acima para iniciar a validação real na AWS.','noHistory'],
      ['Prévia local: nenhuma permissão é confirmada até que o teste real seja executado.','previewNote'],
      ['A configuração mudou ou não pôde ser comprovada desde o relatório anterior. Exibindo a configuração atual sem presumir permissões; o relatório anterior permanece no histórico.','scopeChangedNote'],
      ['O resumo e o CSV referem-se ao relatório original. Os testes individuais aparecem nas linhas e são guardados separadamente; confira cada resultado antes de concluir sobre o acesso atual.','originalNote'],
      ['A role e o bucket de controle são avaliados por perfil e rota regional. Cada source testa seu bucket, prefixos e uma leitura real de até 1 byte. A certificação operacional cria uma wave produtiva aprovada pelo operador; quando o relatório Batch aceita o restore por objeto, a role Batch é certificada e a wave continua até a cópia OCI.','scopeNote']
    ]);
    for(const paragraph of root.querySelectorAll(':scope > p')){
      const key=paragraph.permissionOverviewNoteKey||notes.get(paragraph.textContent);
      if(key){paragraph.permissionOverviewNoteKey=key;bind(paragraph,()=>copy(key));}
      else if(report.note&&paragraph.textContent===report.note)bind(paragraph,()=>String(report.note));
    }
    for(const [index,connection] of (report.connections||[]).entries()){
      const heading=root.querySelector('h3[data-permission-connection-index="'+index+'"]');
      mountChain(heading?.nextElementSibling,connection);
    }
  }
  const permissionDescriptions=new Map([
    ['sts:AssumeRole','helpAssume'],['s3:GetBucketLocation','helpBucketRegion'],['s3:ListBucket','helpList'],
    ['s3:GetObject','helpRead'],['s3:GetObjectVersion','helpVersion'],['s3:PutObject','helpWrite'],
    ['s3:RestoreObject','helpRestore'],['iam:PassRole','helpPassRole'],['s3:CreateJob','helpCreateJob']
  ]);
  function mountTableHelp(row,check){
    const permission=String(check.permission||'');
    help(row.querySelector('.permission-help'),()=>copy('permissionInfo',{permission}),()=>
      permission.split(' · ').map(value=>value.trim()).filter(Boolean)
        .map(value=>value+': '+copy(permissionDescriptions.get(value)||'helpOther')).join('\n\n'));
    const hints=new Map([
      ['Teste real',['probeReal','probeRealHelp']],['Simulação IAM',['probeSimulation','probeSimulationHelp']],
      ['Pode gerar custo',['probeCost','probeCostHelp']],['Sem alteração de recursos',['probeRead','probeReadHelp']],
      ['Cria ou altera recursos',['probeWrite','probeWriteHelp']]
    ]);
    for(const icon of row.cells[0].querySelectorAll('.help')){
      const keys=icon.permissionTableHelpKeys||hints.get(icon.getAttribute('aria-label'));
      if(keys){icon.permissionTableHelpKeys=keys;help(icon,keys[0],()=>copy(keys[1]));}
    }
    const led=row.querySelector('.permission-led');
    if(led&&!led.dataset.probeState){
      const status=led.permissionTableStatus??String(led.getAttribute('aria-label')||check.status||'UNKNOWN');
      led.permissionTableStatus=status;led.tabIndex=0;
      help(led,()=>copy('resultLabel',{status}),()=>copy('resultHelp',{status}));
    }
    const button=row.cells[4]?.querySelector('button[disabled]:not([data-permission-retry])');
    if(button){
      bind(button,()=>copy('testLabel'));
      const update=()=>{if(button.isConnected)window.RaijinButtonTooltips?.set(button,
        {title:copy('testLabel'),description:copy('disabledCheckHelp')});};
      bindings.push(update);update();
    }
  }
  function mount(root,report){
    bindings=[];if(!root)return;
    const modal=root.closest('.modal');
    for(const [selector,key,help] of [
      ['#project-aws-permissions-download','downloadCsv','csvHelp'],
      ['#permission-report-download-json','downloadJson','jsonHelp']
    ]){
      const button=modal?.querySelector(selector);if(!button)continue;
      bind(button,()=>copy(key));
      const update=()=>{if(button.isConnected)window.RaijinButtonTooltips?.set(button,{title:copy(key),description:copy(help)});};
      bindings.push(update);update();
    }
    for(const code of root.querySelectorAll('table code'))code.setAttribute('data-i18n-literal','');
    const groups=[...(report.connections||[]),...(report.sources||[])];
    const connectionCount=(report.connections||[]).length;
    [...root.querySelectorAll('table')].forEach((table,index)=>{
      const group=groups[index];if(!group)return;
      const headings=table.tHead?.rows[0]?.cells;
      const keys=['capability','permission','resource','evidence','action','validatedAt'];
      if(headings?.length!==keys.length||!headings[5].hasAttribute('data-permission-validated-at'))return;
      [...headings].forEach((heading,column)=>bind(heading,()=>copy(keys[column])));
      if(index<connectionCount){
        const heading=root.querySelector('h3[data-permission-connection-index="'+index+'"]');
        directLabel(heading,()=>copy('connection',{name:group.connection_label||'—'})+' ');
        bind(heading?.querySelector('small'),()=>copy('regionAndBucket',{
          region:group.region||copy('unknownRegion'),bucket:group.control_bucket||'—'}));
      }else{
        let heading=table.previousElementSibling;
        while(heading&&heading.tagName!=='H3')heading=heading.previousElementSibling;
        if(heading&&!heading.hasAttribute('data-permission-connection-index')){
          heading.dataset.permissionSourceIndex=String(index-connectionCount);
          directLabel(heading,()=>String(group.source_name??'')+' ');
          bind(heading.querySelector('small'),()=>String(group.region??''));
        }
      }
      [...table.tBodies].flatMap(body=>[...body.rows]).forEach((row,rowIndex)=>{
        const check=group.checks?.[rowIndex];if(!check||row.cells.length!==keys.length)return;
        const cell=row.cells[0],label=cell.querySelector('.permission-capability-with-led > span:not(.permission-led)');
        directLabel(label||cell,()=>capability(check.capability)||'—');
        mountTableHelp(row,check);
        directLabel(row.cells[3],()=>evidenceText(check.evidence,true)||
          (check.status==='PASSED'?copy('authorized'):copy('unconfirmed')));
        const time=row.cells[5],value=check.validated_at,parsed=date(value);
        // Probe replacements own their nodes; detached report bindings never overwrite them.
        const timeLabel=document.createElement('span');timeLabel.className='permission-validation-time';
        time.replaceChildren(timeLabel);
        if(parsed){
          const day=document.createElement('span'),clock=document.createElement('span');
          timeLabel.append(day,document.createElement('br'),clock);
          bind(day,()=>parsed.toLocaleDateString(locale()));
          bind(clock,()=>parsed.toLocaleTimeString(locale(),{hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}));
        }else bind(timeLabel,()=>copy(value==null||value===''?'notValidated':'invalidDate'));
      });
    });
    mountOverview(root,report);
  }
  function csv(report){
    const keys=['scope','origin','role','capability','permission','resource','method','result','validatedAt','awsCode','http','evidence'];
    const rows=[keys.map(key=>copy(key))];
    const append=(scope,origin,checks)=>(checks||[]).forEach(check=>{
      const evidence=check.evidence||{};
      rows.push([scope,origin,check.role||'',capability(check.capability),check.permission||'',
        check.resource||'',check.method||'',check.status||'',stamp(check.validated_at),
        evidence.aws_code??'',evidence.http_status??'',evidenceText(evidence)]);
    });
    for(const connection of report.connections||[])append(copy('connectionScope'),connection.connection_label||'',connection.checks);
    for(const source of report.sources||[])append(copy('sourceScope'),(source.source_name||'')+' · '+(source.region||''),source.checks);
    const quote=value=>'"'+String(value??'').replaceAll('"','""')+'"';
    return '\ufeff'+rows.map(row=>row.map(quote).join(';')).join('\r\n');
  }
  const localize=()=>bindings.forEach(update=>update());
  document.addEventListener('raijin:language-changed',localize);
  window.raijinI18nReady?.then(localize,()=>{});
  window.RaijinAwsPermissionReportLocale={mount,csv,copy,capability,evidenceMessage};
})();
