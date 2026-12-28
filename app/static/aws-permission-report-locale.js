(() => {
  'use strict';
  const defaults={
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
    ['Delegar role ao Batch','passRole'],['Leitura de objetos versionados','versioned']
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
  const evidenceText=(evidence,includeDecision=false)=>[
    evidence?.aws_code&&'AWS: '+evidence.aws_code,
    evidence?.http_status&&'HTTP '+evidence.http_status,
    includeDecision&&evidence?.decision&&'IAM: '+evidence.decision,evidence?.message
  ].filter(Boolean).join(' · ');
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
        const evidence=row.cells[3],text=evidenceText(check.evidence,true);
        directLabel(evidence,()=>text||(check.status==='PASSED'?copy('authorized'):copy('unconfirmed')));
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
  window.RaijinAwsPermissionReportLocale={mount,csv,copy,capability};
})();
