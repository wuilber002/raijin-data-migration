/* Shared five-field editor. Schedule validity and dates are server decisions. */
window.RaijinScheduleEditor=(()=>{
  const names=['minute','hour','day','month','weekday'];
  function mount(cronGrid,{fields,el,text,copy,calendar,queuePreview,hours=[['*',()=>copy('allHours')]]}){
    const sequence=(n,start=0)=>Array.from({length:n},(_,i)=>[String(i+start),String(i+start).padStart(2,'0')]);
    const options=[['minute',sequence(60)],['hour',[...hours,...sequence(24)]],
      ['day',[['*',()=>copy('allDays')],...sequence(31,1)]],
      ['month',[['*',()=>copy('allMonths')],...sequence(12,1).map(([n,padded])=>[n,()=>{
        const name=calendar('month',Number(n));
        return padded+' - '+name[0].toLocaleUpperCase(raijinLocale())+name.slice(1);
      }])]],
      ['weekday',[['*',()=>copy('allDays')],...sequence(7).map(([n])=>[n,()=>calendar('weekday',Number(n))])]]];
    for(const [name,values] of options){
      const wrap=el('label',undefined,'report-editor-cron-field'),select=el('select');select.name=name;
      for(const [value,render] of values){
        const opt=typeof render==='function'?text('option',render):el('option',render);
        opt.value=value;select.append(opt);
      }
      wrap.append(text('span',name),select);cronGrid.append(wrap);fields[name]=select;select.addEventListener('change',queuePreview);
    }
  }
  return {mount,expression:fields=>names.map(n=>fields[n].value).join(' ')};
})();
