/* Allowlisted gate transitions only. Never retain input text, file names or URLs. */
(() => {
  'use strict';
  const key='raijin-diagnostic-gates-v1';
  const reasons=new Set(['SOURCE_REQUIRED','SOURCE_DEACTIVATED','ROLE_READ_ONLY','SUBMISSION_PENDING',
    'DISCOVERY_PENDING','IMPORT_VALIDATOR_UNAVAILABLE','INVALID_PARAMETERS','FILE_REQUIRED',
    'PREVIEW_REQUIRED','PREVIEW_PENDING','PREVIEW_FAILED','OBJECTS_UNAVAILABLE','STORAGE_CLASS_MISMATCH',
    'NO_ELIGIBLE_OBJECTS','EXCLUSION_PENDING','MISSING_CSV_REQUIRED','EXCLUSION_CONSENT_REQUIRED','READY']);
  const classes=new Set(['','STANDARD','STANDARD_IA','ONEZONE_IA','INTELLIGENT_TIERING',
    'GLACIER','DEEP_ARCHIVE','GLACIER_IR','REDUCED_REDUNDANCY','EXPRESS_ONEZONE','FSX_OPENZFS']);
  const methods=new Set(['manual','automatic','prefix','priority-import','import-pipeline','dynamic']);
  const revision=new URL(document.currentScript.src).searchParams.get('v');
  const valid=row=>row&&reasons.has(row.reason)&&methods.has(row.method)&&classes.has(row.storage_class)
    &&typeof row.blocked==='boolean'&&Number.isSafeInteger(row.source_id)&&row.source_id>0
    &&typeof row.at==='string'&&/^\d{4}-\d\d-\d\dT/.test(row.at)&&Number.isFinite(Date.parse(row.at));
  const project=row=>({at:row.at,source_id:row.source_id,reason:row.reason,blocked:row.blocked,
    method:row.method,storage_class:row.storage_class,
    build_revision:/^[a-f0-9]{40}$/.test(row.build_revision||'')?row.build_revision:null});
  function read(){try{const value=JSON.parse(localStorage.getItem(key)||'[]');
    return Array.isArray(value)?value.slice(-40).filter(valid).filter(row=>Date.now()-Date.parse(row.at)>=0&&Date.now()-Date.parse(row.at)<86400000).map(project):[];
  }catch{return [];}}
  window.raijinDiagnosticContext=Object.freeze({
    capture(value){
      try{
        const row={...value,at:new Date().toISOString(),build_revision:revision};
        if(!valid(row))return;
        const values=read(),last=values.at(-1);
        if(last&&['source_id','reason','blocked','method','storage_class','build_revision'].every(field=>last[field]===row[field]))return;
        values.push(project(row));localStorage.setItem(key,JSON.stringify(values.slice(-40)));
      }catch{/* Storage disabled/quota: diagnostics must never affect the form. */}
    },snapshot:read
  });
})();
