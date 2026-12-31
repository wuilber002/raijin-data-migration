(() => {
  const tr=(key,args)=>window.t('waveHealth.'+key,args);
  const node=(tag,text)=>{
    const el=document.createElement(tag);
    if(text)el.textContent=text;
    if(tag==='button')el.type='button';
    return el;
  };
  const banner=node('button'),modal=node('div'),panel=node('div'),header=node('div'),
    title=node('h2'),close=node('button'),content=node('div');
  banner.id='aws-health-banner';banner.hidden=true;
  modal.id='wave-health-modal';modal.className='modal hidden';
  modal.setAttribute('role','dialog');modal.setAttribute('aria-modal','true');
  title.id='wave-health-heading';modal.setAttribute('aria-labelledby',title.id);
  panel.className='modal-panel';header.className='modal-header';close.className='secondary';
  close.onclick=()=>closeModal('#wave-health-modal');
  header.append(title,close);panel.append(header,content);modal.append(panel);document.body.append(banner,modal);
  let data=null,selected=null;
  function evidence(incident){
    return ['AWS #'+incident.connection_id+' · '+incident.aws_region,
      new Date(incident.last_failure_at).toISOString(),incident.operation+' · '+incident.error_code,
      incident.message||tr('missing'),incident.request_id?'Request ID: '+incident.request_id:''].filter(Boolean).join('\n');
  }
  function copyable(text){
    const pre=node('pre',text),copy=node('button',tr('copy'));
    copy.onclick=async()=>{
      try{await navigator.clipboard.writeText(text);copy.textContent=tr('copied');}
      catch{copy.textContent=tr('manual');}
    };
    content.append(pre,copy);
  }
  function describe(issue){
    if(issue.evidence_hold && issue.incident==null)return tr('evidenceHold');
    if(issue.missing_restore && issue.incident==null)return tr('missingRestore');
    if(issue.legacy_dispatch && issue.incident==null && !issue.task)return tr('legacy');
    return tr(issue.incident!=null?'blocked':issue.severity==='danger'?'failed':'retry')+
      (issue.task?' · '+issue.task:'');
  }
  function renderEvidence(root,id){
    const page=data?.recovery?.[id];
    if(!page)return;
    const summary=[...Object.entries(page.counts),...Object.entries(page.reasons)]
      .map(([code,n])=>tr('evidence.'+code)+': '+n).join(' · ');
    root.append(node('p',tr('evidencePage',{at:new Date(page.at).toLocaleString(window.raijinLocale?.())})+' · '+summary));
    if(!page.held)return;
    root.append(node('p',tr('evidenceHelp')));
    if(['ADMIN','OPERATOR'].includes(window.raijinConsoleRole)){
      const retry=node('button',window.t('migrationWaveControl.evidenceAction'));
      retry.onclick=()=>{
        if(!modal.classList.contains('hidden'))close.click();
        window.retryRestoreEvidence(Number(id));
      };
      root.append(retry);
    }
  }
  function details(){
    title.textContent=selected?'#'+selected+' · '+tr('title'):tr('title');
    close.textContent=tr('close');content.replaceChildren();
    const issue=data.waves[selected];
    if(selected&&!issue){content.append(node('p',tr('resolved')));return;}
    if(issue)content.append(node('strong',describe(issue)));
    data.incidents.forEach((incident,i)=>{
      if(selected&&issue.incident!==i)return;
      const ids=Object.keys(data.waves).filter(id=>data.waves[id].incident===i);
      content.append(node('p',tr('affected',{sources:incident.source_ids.join(', '),waves:ids.join(', ')||'—'})));
      copyable(evidence(incident));
      if(window.raijinConsoleRole==='ADMIN'){
        const manage=node('button',tr('manage'));
        manage.onclick=()=>{close.click();window.openAwsAuthBlocks(incident.connection_id);};
        content.append(manage);
      }
      content.append(node('p',tr('action')));
    });
    for(const [id,row] of Object.entries(data.waves)){
      if(selected&&selected!==id)continue;
      if(!selected&&row.incident!=null&&!row.detail&&!row.legacy_dispatch&&!row.missing_restore)continue;
      if(row.missing_restore)content.append(node('p',tr('missingRestoreHelp')));
      if(!selected)content.append(node('p','#'+id+' · '+describe(row)));
      if(row.evidence_hold)renderEvidence(content,id);
      if(row.legacy_dispatch){
        const grant=row.legacy_dispatch;
        content.append(node('p',tr('scope',{source:grant.source_id,job:grant.job_id})),
          node('p',window.t('expressDispatch.'+grant.state)),node('p',tr('steps')));
        if(window.raijinConsoleRole==='ADMIN'){
          const review=node('button',tr('review'));
          review.onclick=async()=>{
            review.disabled=true;
            const current=()=>review.isConnected&&!modal.classList.contains('hidden')&&
              window.raijinConsoleRole==='ADMIN'&&data.waves[id]?.legacy_dispatch?.job_id===grant.job_id;
            try{
              await window.reviewLegacyDispatch(grant,current,()=>close.click());
            }catch{
              if(current())content.append(node('p',tr('unavailable')));
            }finally{review.disabled=false;}
          };
          content.append(review);
        }
      }
      if(row.detail)copyable(row.detail);
      if(row.task==='POLL_RESTORE'&&row.severity==='danger')content.append(node('p',tr('poll')));
    }
  }
  function open(id){
    selected=id;details();openModal('#wave-health-modal');
  }
  banner.onclick=()=>open(null);
  function mark(target,id){
    if(!target?.parentElement)return;
    const issue=data.waves[id],old=target.parentElement.querySelector(':scope > .wave-health-icon');
    if(!issue){old?.remove();return;}
    const button=old||node('button');
    if(!old){
      button.innerHTML='<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 3 2 21h20Z M12 9v5 M12 17v.2"/></svg>';
      target.after(button);
    }
    button.className='wave-health-icon '+issue.severity;
    const label='#'+id+' · '+describe(issue);
    button.setAttribute('aria-label',label);
    window.RaijinButtonTooltips?.set(button,{title:label,description:tr('details'),tone:issue.severity});
    button.onclick=e=>{e.stopPropagation();open(String(id));};
  }
  function paint(){
    if(!data)return;
    const count=Object.values(data.waves).filter(row=>row.severity==='danger').length;
    const stale=Date.now()-Date.parse(data.at)>90000;
    banner.hidden=!data.incidents.length&&!stale;
    banner.textContent=(data.incidents.length?tr('banner',{count:data.incidents.length}):'')+(stale?' '+tr('stale'):'');
    const heading=document.querySelector('#transfer-queue .restore-operation .queue-panel-heading .hint');
    if(heading){
      let total=heading.querySelector('.wave-health-total');
      if(!count)total?.remove();
      else{
        if(!total){total=node('button');total.className='wave-health-total';total.onclick=()=>open(null);heading.append(total);}
        total.textContent=tr('count',{count});
      }
    }
    for(const link of document.querySelectorAll('#transfer-queue .queue-wave-link'))
      mark(link,link.textContent.match(/#(\d+)/)?.[1]);
    for(const cell of document.querySelectorAll('#waves tbody tr td:first-child'))
      mark(cell.querySelector('.sw-name')||cell.firstChild,cell.textContent.match(/#(\d+)/)?.[1]);
    const report=document.getElementById('wave-report-title');
    if(report){
      const id=report.dataset.healthWave;
      mark(report,id);
      const root=document.getElementById('wave-report-evidence');
      if(root){
        const key=JSON.stringify([id,data.recovery?.[id],window.raijinLocale?.(),window.raijinConsoleRole]);
        if(root.dataset.key!==key){
          root.dataset.key=key;root.replaceChildren();renderEvidence(root,id);
        }
        root.hidden=!root.childElementCount;
      }
    }
  }
  window.RaijinWaveHealth={paint,receive(value){
    if(value&&(!data||Date.parse(value.at)>=Date.parse(data.at))){
      const changed=JSON.stringify(value.waves)!==JSON.stringify(data?.waves)||
        JSON.stringify(value.incidents)!==JSON.stringify(data?.incidents);
      data=value;
      if(changed&&!modal.classList.contains('hidden'))details();
    }
    paint();
  }};
  document.addEventListener('raijin:language-changed',()=>{
    paint();if(data&&!modal.classList.contains('hidden'))details();
  });
  if(window.raijinInitialHealth){
    window.RaijinWaveHealth.receive(window.raijinInitialHealth);
    delete window.raijinInitialHealth;
  }
  setInterval(()=>{if(data&&!document.hidden)paint();},30000);
})();
