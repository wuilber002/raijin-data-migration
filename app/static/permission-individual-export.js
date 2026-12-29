(() => {
  'use strict';
  const defaults={
    download:'Download individual checks CSV',pending:'Preparing CSV…',
    help:'Downloads the current individual-check results for this project. This does not run AWS permission checks.',
    pendingHelp:'Wait for this export. Changing the language does not start another download.',
    limited:'CSV limited to {{limit}} current results.',
    exportError:'Check export: {{details}}',invalidPage:'The individual-check results page is unavailable or invalid.',
    wrongContext:'This report belongs to another project. Open the current project report before exporting.',
    scope:'Scope',sourceId:'Source ID',permission:'Permission',prefix:'Prefix',state:'State',
    result:'Result',method:'Method',resource:'Resource',awsCode:'AWS code',http:'HTTP',
    requestId:'Request ID',decision:'IAM decision',evidence:'Evidence',updatedAt:'Updated at'
  };
  const aliases={
    download:'Baixar CSV dos testes individuais',exportError:'migrationPermission.exportError',
    permission:'Permissão',prefix:'Prefixo',state:'Estado',
    result:'Resultado',method:'Método',awsCode:'Código AWS',evidence:'Evidência'
  };
  const locale=()=>window.raijinLocale?.()||'en-US';
  function text(key,values={}){
    const alias=Object.hasOwn(aliases,key)?aliases[key]:null,full=alias||'permissionIndividualCsv.'+key;
    const translated=window.t?.(full,values);
    if(translated&&(translated!==full||alias&&!alias.startsWith('migrationPermission.')&&locale()==='pt-BR'))return translated;
    return (Object.hasOwn(defaults,key)?defaults[key]:String(key))
      .replace(/{{(\w+)}}/g,(_,name)=>String(values[name]??''));
  }
  const invalidPage=()=>Object.assign(new Error('Individual permission export page is invalid.'),{code:'PERMISSION_EXPORT_INVALID_PAGE'});
  const failure=error=>error?.code==='PERMISSION_EXPORT_INVALID_PAGE'?text('invalidPage'):String(error?.message??error);
  function timestamp(value){
    if(value==null||value==='')return '';
    const date=new Date(value);
    return Number.isFinite(date.getTime())?date.toLocaleString(locale()):String(value);
  }
  function csv(data){
    if(!Array.isArray(data?.items))throw invalidPage();
    const keys=['scope','sourceId','permission','prefix','state','result','method','resource','awsCode','http','requestId','decision','evidence','updatedAt'];
    const rows=[keys.map(key=>text(key))];
    for(const item of data.items){
      if(!item||typeof item!=='object'||Array.isArray(item))throw invalidPage();
      const checks=item.result?.checks;
      if(checks!=null&&!Array.isArray(checks))throw invalidPage();
      const check=checks?.[0]||{},evidence=check.evidence||{};
      rows.push([item.scope,item.source_id,item.permission,item.prefix,item.state,
        check.status||item.result?.reason,check.method,check.resource,evidence.aws_code,evidence.http_status,
        evidence.request_id,evidence.decision,window.RaijinAwsPermissionReportLocale?.evidenceMessage?.(evidence)??evidence.message,timestamp(item.updated_at)]);
    }
    const quote=input=>{
      let value=String(input??'');
      if(/^[\t\r\n ]*[=+@-]/.test(value))value="'"+value;
      return '"'+value.replaceAll('"','""')+'"';
    };
    return '\ufeff'+rows.map(row=>row.map(quote).join(';')).join('\r\n');
  }
  function render(button){
    const pending=Boolean(button.permissionIndividualExportPending);
    window.raijinExplicitLocale?.(button);
    const label=text(pending?'pending':'download');
    if(button.textContent!==label)button.textContent=label;
    if(button.getAttribute('aria-busy')!==String(pending))button.setAttribute('aria-busy',String(pending));
    window.RaijinButtonTooltips?.set(button,{title:label,description:text(pending?'pendingHelp':'help')});
  }
  function bind(button,{projectId,currentProject,read,notify,modal}){
    const scope=String(projectId||'');
    button.dataset.permissionIndividualExport='';render(button);
    button.onclick=async()=>{
      if(button.permissionIndividualExportPending||button.disabled)return;
      const attached=()=>button.isConnected&&modal&&!modal.classList.contains('hidden');
      if(!/^[1-9]\d*$/.test(scope)||String(currentProject()||'')!==scope){
        if(attached())notify(()=>text('wrongContext'),'warning');
        return;
      }
      if(!attached())return;
      const token={},controller=new AbortController();
      button.permissionIndividualExportPending=token;button.disabled=true;render(button);
      const invalidate=()=>controller.abort();
      const projectChanged=()=>{if(String(currentProject()||'')!==scope)invalidate();};
      document.addEventListener('raijin:project-changed',projectChanged,{signal:controller.signal});
      modal.addEventListener('raijin:modal-closed',invalidate,{once:true,signal:controller.signal});
      const observer=new MutationObserver(()=>{if(!button.isConnected)invalidate();});
      observer.observe(modal,{childList:true,subtree:true});
      const current=()=>!controller.signal.aborted&&button.permissionIndividualExportPending===token&&
        attached()&&String(currentProject()||'')===scope;
      try{
        const data=await read('/api/migration-projects/'+scope+'/aws-permission-probes',{signal:controller.signal});
        // The selected locale changes before its catalog has finished loading.
        let selection;
        do {
          selection=window.raijinLanguageReady;
          await selection;
        } while(current() && selection!==window.raijinLanguageReady);
        if(!current())return;
        const blob=new Blob([csv(data)],{type:'text/csv;charset=utf-8'}),url=URL.createObjectURL(blob);
        try{
          const link=document.createElement('a');link.href=url;
          link.download='raijin-permissoes-individuais-'+scope+'.csv';link.click();
        }finally{URL.revokeObjectURL(url);}
        if(data.more&&current())notify(()=>text('limited',{limit:(1000).toLocaleString(locale())}),true);
      }catch(error){
        if(current()&&error?.name!=='AbortError')notify(()=>text('exportError',{details:failure(error)}),true);
      }finally{
        observer.disconnect();controller.abort();
        if(button.permissionIndividualExportPending===token){
          delete button.permissionIndividualExportPending;button.disabled=false;render(button);
        }
      }
    };
  }
  const refresh=()=>document.querySelectorAll('[data-permission-individual-export]').forEach(render);
  document.addEventListener('raijin:language-changed',refresh);
  document.addEventListener('DOMContentLoaded',refresh,{once:true});
  window.raijinI18nReady?.then(refresh,()=>{});
  window.RaijinPermissionIndividualCsv={bind,csv,text};
})();
