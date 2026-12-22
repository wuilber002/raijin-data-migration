(() => {
  'use strict';
  const tierIcons=new Map([
    ['STANDARD',['#4ade80','M4 6c0-4 16-4 16 0S4 10 4 6Zm0 0 2 13q6 4 12 0l2-13']],
    ['STANDARD_IA',['#2dd4bf','M3 5h17l-1 6M3 5l2 14h5M4 9h15M16 12a5 5 0 1 0 .1 0M16 14v3l2 1']],
    ['ONEZONE_IA',['#fbbf24','M12 22S4 14 4 9a8 8 0 1 1 16 0c0 5-8 13-8 13ZM10 8l2-2v7']],
    ['INTELLIGENT_TIERING',['#60a5fa','M2 7l10-5 10 5-10 5ZM2 12l10 5 10-5M2 17l10 5 10-5']],
    ['GLACIER_IR',['#67e8f9','M14 2 4 14h7l-1 8 10-13h-7Z']],
    ['GLACIER',['#a5b4fc','M12 2v20M3 7l18 10M3 17 21 7M9 4l3 3 3-3M9 20l3-3 3 3M3 11l4-2-1-4M18 19l-1-4 4-2M3 13l4 2-1 4M18 5l-1 4 4 2']],
    ['DEEP_ARCHIVE',['#c084fc','M2 4h20v5H2ZM4 9v11h16V9M9 13h6M12 13v4m-2-2 2 2 2-2']],
    ['REDUCED_REDUNDANCY',['#fb923c','M3 3h13v13H3ZM8 19v2h13V8h-2M7 10h5']],
    ['EXPRESS_ONEZONE',['#facc15','M2 7h9M2 12h6M2 17h9M14 5l7 7-7 7']],
    ['OUTPOSTS',['#f472b6','M3 3h18v8H3ZM3 13h18v8H3ZM6 7h2M6 17h2']],
    ['FSX_OPENZFS',['#5eead4','M2 5h8l2 3h10v12H2ZM7 12h10M7 16h7']],
  ]);

  const fallback=['#cbd5e1','M3 7l9-5 9 5v10l-9 5-9-5ZM3 7l9 5 9-5M12 12v10'];
  const known=n=>Number.isSafeInteger(n)&&n>=0;
  const normalize=tier=>typeof tier==='string'&&/^[A-Z0-9_]{1,64}$/.test(tier)?tier:'UNKNOWN';
  const artwork=tier=>tierIcons.get(normalize(tier))??fallback;
  const color=tier=>artwork(tier)[0];

  // The attribute is parsed once by the SVG and again as HTML by the shared tooltip.
  function escapeText(value){
    return String(value).replaceAll('&','&amp;').replaceAll('<','&lt;')
      .replaceAll('>','&gt;').replaceAll('"','&quot;');
  }

  function formatBytes(value){
    const units=['B','KB','MB','GB','TB','PB'];
    let unit=0;
    while(value>=1024 && unit<units.length-1){value/=1024;unit++}
    return value.toLocaleString(window.raijinLocale?.()||'pt-BR',{maximumFractionDigits:2})+' '+units[unit];
  }

  // Pass totals from the current scope only. Missing values are not zero.
  // render('GLACIER', {objects: 12, bytes: 2048}, {size: 20})
  // Use tooltip: 'name' when the legend already displays the values.
  function render(tier, totals, options={}){
    const name=normalize(tier);
    const [stroke,path]=artwork(name);
    const {size,tooltip='details',formatSize}=options;
    const dimensions=Number.isSafeInteger(size)&&size>0 ? ` style="width:${size}px;height:${size}px"` : '';
    const details=[];
    const en=window.raijinLocale?.()==='en-US';
    if(tooltip!=='name'){
      if(known(totals?.bytes)){
        const format=formatSize ?? (typeof bytes==='function' ? bytes : formatBytes);
        details.push((en?'Size: ':'Tamanho: ')+format(totals.bytes));
      }
      if(known(totals?.objects)){
        details.push((en?'Files: ':'Arquivos: ')+totals.objects.toLocaleString(en?'en-US':'pt-BR'));
      }
    }
    const help=['S3 '+name,...details.map(escapeText)].join('<br>');
    return `<svg class="s3-tier-icon" role="img" tabindex="0" aria-label="S3 ${name}" aria-description="${escapeText(details.join('; '))}" data-rich-help="${escapeText(help)}" width="16" height="16" fill="none" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round" viewBox="0 0 24 24" stroke="${stroke}"${dimensions}><path d="${path}"/></svg>`;
  }

  window.RaijinS3TierIcon=Object.freeze({render,color});
  // Preserve callers passing the executive size formatter as the third argument.
  window.raijinStorageTierIcon=(name,totals,options)=>render(name,totals,
    typeof options==='function' ? {formatSize:options} : options);
  window.raijinStorageTierColor=color;

  // Keep native keyboard navigation, submitted values and text search.
  window.raijinTierTitle=select=>{
    if(select.classList.contains('tier-picker'))select.dataset.popupText=select.selectedOptions[0]?.dataset.popupText||'';
  };
  window.raijinTierOptions=select=>{
    if(!CSS.supports('appearance','base-select') || !('HTMLSelectedContentElement' in window))return;
    if(!select.classList.contains('tier-picker')){
      select.classList.add('tier-picker');
      select.addEventListener('change',()=>window.raijinTierTitle(select));
    }
    const button=document.createElement('button');
    button.type='button';
    button.append(document.createElement('selectedcontent'));
    select.prepend(button);
    for(const option of select.options){
      if(!option.value)continue;
      const name=option.value, suffix=option.textContent.slice(name.length);
      option.dataset.popupText='S3 '+name;
      option.setAttribute('aria-label',option.textContent);
      const label=document.createElement('span');
      label.className='tier-option-label';
      label.textContent=name;
      option.innerHTML=render(name,null,{tooltip:'name'});
      option.firstElementChild.removeAttribute('tabindex');
      option.append(label,suffix);
    }
    window.raijinTierTitle(select);
  };
})();
