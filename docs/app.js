// MKU & MKS Dashboard — app.js (Option C: compressed history)

let company='ALL', stockFilter='out', activeDate='ALL', charts={};

const _HOLIDAYS=['2026-01-01','2026-01-16','2026-02-17','2026-03-19','2026-03-21','2026-03-22',
  '2026-04-03','2026-05-01','2026-05-14','2026-05-27','2026-05-31','2026-06-01'];
function _workDays(fromDate,toDate){
  let cnt=0,d=new Date(fromDate+'T00:00:00');
  const end=new Date(toDate+'T00:00:00');
  while(d<=end){
    const ds=d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0');
    if(d.getDay()!==0&&!_HOLIDAYS.includes(ds))cnt++;
    d.setDate(d.getDate()+1);
  }
  return cnt;
}

const fmtRp=n=>{if(n>=1e9)return'Rp '+(n/1e9).toFixed(1)+'B';if(n>=1e6)return'Rp '+(n/1e6).toFixed(1)+'M';if(n>=1e3)return'Rp '+(n/1e3).toFixed(0)+'K';return'Rp '+Math.round(n).toLocaleString();};
const fmtN=n=>n>=100?Math.round(n).toLocaleString():fmtQ(n);
const fmtQ=n=>{const r=Math.round(n*100)/100;return r%1===0?r.toFixed(0):r.toFixed(1);};
const pct=(a,t)=>t>0?Math.round(a/t*100):0;
const fmtD=d=>{const[,m,dy]=d.split('-');return parseInt(dy)+' '+['','Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][parseInt(m)];};
const isLatest=d=>d===RAW.latest;
const growthArr=(cur,prev)=>{if(!prev||prev===0)return'';const g=((cur-prev)/prev*100).toFixed(1);return parseFloat(g)>=0?'<span style="font-size:.6rem;font-weight:700;color:var(--grn)">&#8593; '+g+'%</span>':'<span style="font-size:.6rem;font-weight:700;color:var(--bad)">&#8595; '+Math.abs(g)+'%</span>';};
const isFull=d=>d==='ALL'?true:isLatest(d);
const COPTS={responsive:true,maintainAspectRatio:false,plugins:{legend:{labels:{color:'#8a93b0',font:{family:'Plus Jakarta Sans',size:11},boxWidth:10,padding:14}}},scales:{x:{ticks:{color:'#8a93b0',font:{family:'Plus Jakarta Sans',size:10}},grid:{color:'#f0f2f7'},border:{display:false}},y:{ticks:{color:'#8a93b0',font:{family:'Plus Jakarta Sans',size:10}},grid:{color:'#f0f2f7'},border:{display:false}}}};

const PROD_NAMES={};
function initProdNames(){
  if(typeof RAW==='undefined') return;
  Object.values(RAW.months||{}).forEach(m=>{
    Object.values(m.stock_by_date||{}).forEach(stk=>{
      (stk.MKU_full||[]).concat(stk.MKS_full||[]).concat(stk.items||[]).forEach(it=>{
        if(it.code&&it.name) PROD_NAMES[it.code]=it.name;
      });
    });
  });
  if(RAW.stock_by_date){
    Object.values(RAW.stock_by_date).forEach(stk=>{
      (stk.MKU_full||[]).concat(stk.MKS_full||[]).concat(stk.items||[]).forEach(it=>{
        if(it.code&&it.name) PROD_NAMES[it.code]=it.name;
      });
    });
  }
  if(RAW.so){
    RAW.so.forEach(r=>{
      if(r.product&&r.product_name) PROD_NAMES[r.product]=r.product_name;
    });
  }
}
function getProdName(p){
  if(!p) return '—';
  if(Object.keys(PROD_NAMES).length===0) initProdNames();
  return PROD_NAMES[p]||p;
}

function buildDT(){
  const lbl=activeDate==='ALL'?'📅 All Days':'📅 '+fmtD(activeDate);
  const mlbl=activeDate==='ALL'?'📅 All':'📅 '+fmtD(activeDate);
  const lbl_el=document.getElementById('date-dd-lbl');if(lbl_el)lbl_el.textContent=lbl;
  const mlbl_el=document.getElementById('m-date-dd-lbl');if(mlbl_el)mlbl_el.textContent=mlbl;
  const offSet=new Set(RAW.off_days||[]);
  const allDates=['ALL',...RAW.dates];
  const items=[];
  for(let i=0;i<allDates.length;i++){
    const d=allDates[i];
    const label=d==='ALL'?'All Days':fmtD(d)+(isLatest(d)?' ★':'');
    items.push(`<button class="date-dd-item ${activeDate===d?'active':''}" onclick="setDate('${d}')" style="font-size:.65rem;padding:6px 12px">${label}</button>`);
    // Insert off-day markers between this date and the next data date
    if(d!=='ALL'&&allDates[i+1]&&allDates[i+1]!=='ALL'){
      const cur=new Date(d+'T00:00:00'),nxt=new Date(allDates[i+1]+'T00:00:00');
      for(let t=new Date(cur);t<nxt;t.setDate(t.getDate()+1)){
        const ds=t.toISOString().slice(0,10);
        if(ds!==d&&offSet.has(ds))
          items.push(`<div style="font-size:.6rem;color:var(--txt3);padding:4px 12px;display:flex;align-items:center;gap:5px">📅 <span>${fmtD(ds)}</span><span style="background:#f1f5f9;border-radius:4px;padding:1px 5px;font-size:.55rem;font-weight:700;color:#64748b">OFF</span></div>`);
      }
    }
  }
  // Off days after the last data date
  (RAW.off_days||[]).filter(d=>d>RAW.dates[RAW.dates.length-1]).forEach(d=>{
    items.push(`<div style="font-size:.6rem;color:var(--txt3);padding:4px 12px;display:flex;align-items:center;gap:5px">📅 <span>${fmtD(d)}</span><span style="background:#f1f5f9;border-radius:4px;padding:1px 5px;font-size:.55rem;font-weight:700;color:#64748b">OFF</span></div>`);
  });
  const items_str=items.join('');
  ['date-dd-menu','m-date-dd-menu'].forEach(id=>{
    const el=document.getElementById(id);if(el)el.innerHTML=items_str;
  });
}
function setDate(d){
  activeDate=d;
  document.querySelectorAll('.date-dd-wrap').forEach(w=>w.classList.remove('open'));
  buildDT();renderAll();
}
function toggleDateDD(){
  const wrap=document.getElementById('date-dd-wrap');
  const mwrap=document.getElementById('m-date-dd-wrap');
  const isOpen=(wrap&&wrap.classList.contains('open'))||(mwrap&&mwrap.classList.contains('open'));
  document.querySelectorAll('.date-dd-wrap,.dl-wrap').forEach(w=>w.classList.remove('open'));
  if(!isOpen){if(wrap)wrap.classList.add('open');if(mwrap)mwrap.classList.add('open');}
}

// ── Data accessors ──────────────────────────────────────────────

// Returns full SO rows — only available for latest day
function getSO(){
  let r=RAW.so; // latest day only
  if(activeDate!=='ALL'&&activeDate!==RAW.latest)return[]; // compressed day = no rows
  if(company!=='ALL')r=r.filter(x=>x.division===(company==='MKU'?'MKU Bali':'MKS Bali'));
  return r;
}

// Returns summary for a single date (always available)
function getSummary(d){
  return RAW.so_summary[d]||{rev:0,cnt:0,cust_cnt:0,mku_rev:0,mks_rev:0,rep_rev:{},prod_rev:{},cust:{}};
}

// Aggregate summaries — company-aware
function getAggSummary(){
  const dates=activeDate==='ALL'?RAW.dates:[activeDate];
  const agg={rev:0,cnt:0,rep_rev:{},prod_rev:{},cust:{}};
  const custSet=new Set();
  const divMap={};RAW.so.forEach(r=>{divMap[r.sales]=r.division;});
  const divT=company==='MKU'?'MKU Bali':company==='MKS'?'MKS Bali':null;
  const okDiv=n=>!divT||!divMap[n]||divMap[n]===divT;
  if(divT&&dates.includes(RAW.latest)){
    RAW.so.filter(r=>r.division===divT).forEach(r=>{
      agg.rev+=r.revenue||0;agg.cnt+=1;
      agg.rep_rev[r.sales]=(agg.rep_rev[r.sales]||0)+r.revenue;
      const pn=getProdName(r.product);
      agg.prod_rev[pn]=(agg.prod_rev[pn]||0)+r.revenue;
      if(!agg.cust[r.customer])agg.cust[r.customer]={rev:0,so:0,sales:r.sales,div:r.division};
      agg.cust[r.customer].rev+=r.revenue;agg.cust[r.customer].so+=1;custSet.add(r.customer);
    });
    dates.filter(d=>d!==RAW.latest).forEach(d=>{
      const s=getSummary(d);
      agg.rev+=company==='MKU'?(s.mku_rev||0):(s.mks_rev||0);
      Object.entries(s.rep_rev||{}).forEach(([k,v])=>{if(okDiv(k))agg.rep_rev[k]=(agg.rep_rev[k]||0)+v;});
      Object.entries(s.prod_rev||{}).forEach(([k,v])=>{const pn=getProdName(k);agg.prod_rev[pn]=(agg.prod_rev[pn]||0)+v;});
      Object.entries(s.cust||{}).forEach(([k,v])=>{
        if(!okDiv(v.sales))return;
        if(!agg.cust[k])agg.cust[k]={rev:0,so:0,sales:v.sales,div:v.div};
        agg.cust[k].rev+=v.rev;agg.cust[k].so+=v.so;custSet.add(k);agg.cnt+=v.so;
      });
    });
  } else {
    dates.forEach(d=>{
      const s=getSummary(d);
      if(divT){
        agg.rev+=company==='MKU'?(s.mku_rev||0):(s.mks_rev||0);agg.cnt+=s.cnt||0;
        Object.entries(s.rep_rev||{}).forEach(([k,v])=>{if(okDiv(k))agg.rep_rev[k]=(agg.rep_rev[k]||0)+v;});
        Object.entries(s.prod_rev||{}).forEach(([k,v])=>{const pn=getProdName(k);agg.prod_rev[pn]=(agg.prod_rev[pn]||0)+v;});
        Object.entries(s.cust||{}).forEach(([k,v])=>{
          if(!okDiv(v.sales))return;
          if(!agg.cust[k])agg.cust[k]={rev:0,so:0,sales:v.sales,div:v.div};
          agg.cust[k].rev+=v.rev;agg.cust[k].so+=v.so;custSet.add(k);
        });
      } else {
        agg.rev+=s.rev||0;agg.cnt+=s.cnt||0;
        Object.entries(s.rep_rev||{}).forEach(([k,v])=>{agg.rep_rev[k]=(agg.rep_rev[k]||0)+v;});
        Object.entries(s.prod_rev||{}).forEach(([k,v])=>{const pn=getProdName(k);agg.prod_rev[pn]=(agg.prod_rev[pn]||0)+v;});
        Object.entries(s.cust||{}).forEach(([k,v])=>{
          if(!agg.cust[k])agg.cust[k]={rev:0,so:0,sales:v.sales,div:v.div};
          agg.cust[k].rev+=v.rev;agg.cust[k].so+=v.so;custSet.add(k);
        });
      }
    });
  }
  agg.cust_cnt=custSet.size;
  return agg;
}

function getDel(){
  const dates=activeDate==='ALL'?RAW.dates:[activeDate];
  let all=[];
  dates.forEach(d=>{
    const _dmk=d.slice(0,7);const _dmo=RAW.months[_dmk]||{};const _ddbd=_dmo.delivery_by_date||RAW.delivery_by_date||{};
    const dd=_ddbd[d];if(!dd)return;
    // Latest day has full records
    if(isLatest(d)){
      const soMap = {};
      if (d === RAW.latest) {
         RAW.so.forEach(s => {
            if(!soMap[s.no_so]) soMap[s.no_so] = {so:0, fj:0};
            soMap[s.no_so].so += s.so_pcs||0;
            soMap[s.no_so].fj += s.fj_pcs||0;
         });
      }
      if(company==='ALL'||company==='MKU')(dd.mku_full||[]).forEach(r=>{
         let ket = r.ket;
         if(soMap[r.no_so]) ket = soMap[r.no_so].fj >= soMap[r.no_so].so ? 'FULFILLED' : 'UNFULFILLED';
         all.push({...r,co:'MKU',date:d, ket});
      });
      if(company==='ALL'||company==='MKS')(dd.mks_full||[]).forEach(r=>{
         let ket = r.ket;
         if(soMap[r.no_so]) ket = soMap[r.no_so].fj >= soMap[r.no_so].so ? 'FULFILLED' : 'UNFULFILLED';
         all.push({...r,co:'MKS',date:d, ket});
      });
    } else {
      // Compressed: rebuild minimal records from summary
      const issues=dd.issues||[];
      if(company!=='MKU') issues.filter(r=>r.co==='MKS'||!r.co).forEach(r=>all.push({...r,date:d,ket:'UNFULFILLED'}));
      if(company!=='MKS') issues.filter(r=>r.co==='MKU').forEach(r=>all.push({...r,date:d,ket:'UNFULFILLED'}));
    }
  });
  return all;
}

// Delivery stats — company-aware
function getDelStats(){
  const dates=activeDate==='ALL'?RAW.dates:[activeDate];
  let tot=0,ful=0,by_area={};
  const allDel = getDel();
  dates.forEach(d=>{
    const ds = getSummary(d);
    const _smk=d.slice(0,7);const _smo=RAW.months[_smk]||{};const _sdbd=_smo.delivery_by_date||RAW.delivery_by_date||{};
    const dd=_sdbd[d];if(!dd)return;
    if(isLatest(d)){
      const dRows = allDel.filter(r=>r.date===d);
      tot+=dRows.length;
      ful+=dRows.filter(r=>r.ket==='FULFILLED').length;
      dRows.forEach(r=>{
         const a=(r.area||'').trim()||'All Areas';
         if(!by_area[a])by_area[a]={t:0,ok:0};
         by_area[a].t+=1;
         if(r.ket==='FULFILLED')by_area[a].ok+=1;
      });
    } else {
       if(dd.mku_tot!==undefined){            // per-company lines (stored from Dec 18 on)
         if(company!=='MKS'){tot+=dd.mku_tot;ful+=dd.mku_ok;}
         if(company!=='MKU'){tot+=dd.mks_tot;ful+=dd.mks_ok;}
       } else if(company==='ALL'){tot+=dd.tot||0;ful+=dd.ful||0;}
       else if(ds && ds.del_so !== undefined){  // older days have no company split of lines: fall back to orders
         if (company === 'MKU') { tot += ds.mku_del_so||0; ful += ds.mku_full_so||0; }
         else { tot += ds.mks_del_so||0; ful += ds.mks_full_so||0; }
       }
       Object.entries(dd.by_area||{}).forEach(([a,v])=>{if(!by_area[a])by_area[a]={t:0,ok:0};by_area[a].t+=v.t;by_area[a].ok+=v.ok;});
    }
  });
  return{tot,ful,unf:tot-ful,by_area};
}

function _buildPriceMap(){
  // Build product->unit_price from RAW.so using bs_so
  // bs_so is total line value; if so_pcs>0 use bs_so/so_pcs else use bs_so as-is
  const map={};
  (RAW.so||[]).forEach(r=>{
    if(!r.product) return;
    const qty=r.so_pcs||0;
    const val=r.bs_so||r.revenue||0;
    if(!map[r.product]&&val>0){
      map[r.product]=qty>0?val/qty:val;
    }
  });
  return map;
}

function getStk(){
  const date=activeDate==='ALL'?RAW.latest:activeDate;
  const sd=(((RAW.months[date.slice(0,7)]||{}).stock_by_date)||RAW.stock_by_date||{})[date];if(!sd)return[];
  const full=isLatest(date);
  // 'out' with no sales in the last 3 months is a catalogue leftover ('idle'), not lost-sales risk
  const T=(l,co)=>(l||[]).map(s=>({...s,co,st:s.st==='out'&&!((s.avg3m??s.avg3)>0)?'idle':s.st}));
  const mku=T(full?sd.MKU_full||sd.MKU:sd.MKU,'MKU'), mks=T(full?sd.MKS_full||sd.MKS:sd.MKS,'MKS');
  return company==='MKU'?mku:company==='MKS'?mks:[...mku,...mks];
}

function getStkSummary(){
  const date=activeDate==='ALL'?RAW.latest:activeDate;
  const mk=date.slice(0,7);
  const mo=RAW.months[mk]||{};
  const sbd=mo.stock_by_date||RAW.stock_by_date||{};
  const sd=sbd[date];if(!sd)return null;
  return sd.summary||null;
}

function getTgt(){
  const date=activeDate==='ALL'?RAW.latest:activeDate;
  return RAW.targets_by_date[date]||RAW.targets_by_date[RAW.latest];
}

// ── UI ──────────────────────────────────────────────────────────

function setCompany(c){
  company=c;
  ['all','mku','mks'].forEach(x=>{
    const cls=x==='all'?'act-all':x==='mku'?'act-mku':'act-mks';
    const match=(c==='ALL'&&x==='all')||(c===x.toUpperCase());
    ['btn-'+x,'m-btn-'+x].forEach(id=>{const el=document.getElementById(id);if(el)el.className='co-btn'+(match?' '+cls:'');});
  });
  renderAll();
}
function switchTab(n){
  document.body.dataset.tab=n;
  const tabs=['target','month','so','delivery','reps','stock','lost'];
  document.querySelectorAll('.tab').forEach((t,i)=>t.classList.toggle('active',tabs[i]===n));
  document.querySelectorAll('.tc').forEach(c=>c.classList.remove('active'));
  document.getElementById('tc-'+n).classList.add('active');
}
function mobileTab(n){
  switchTab(n);
  document.querySelectorAll('.mnav').forEach(b=>b.classList.remove('active'));
  const btn=document.getElementById('mn-'+n);if(btn)btn.classList.add('active');
  window.scrollTo({top:0,behavior:'smooth'});
}
function renderAll(){buildDT();renderKPIs();renderTarget();renderSO();renderDel();renderReps();renderStock();renderLost();}

function renderKPIs(){
  const agg=getAggSummary();
  const delStats=getDelStats();
  const stk=getStk();
  const critCount=stk.filter(s=>s.st==='critical'||s.st==='low').length; // out already excludes unsold items (see getStk)
  const dateLabel=activeDate==='ALL'?(RAW.dates.length+' days'):fmtD(activeDate);
  const allDates=RAW.dates||[];
  const curIdx=activeDate==='ALL'?allDates.length-1:allDates.indexOf(activeDate);
  const prevD=curIdx>0?allDates[curIdx-1]:null;
  // Total revenue from pencapaian (Food+Bev+Nestle)
  const _curMk=activeDate==='ALL'?RAW.latest.slice(0,7):activeDate.slice(0,7);
  const _tbd=(RAW.months[_curMk]||{}).targets_by_date||{};
  const _tdate=activeDate==='ALL'?RAW.latest:activeDate;
  const _T=(_tbd[_tdate]||{}).targets||{};
  const pencRev=(_T.FOOD&&_T.FOOD.achievement||0)+(_T.BEVERAGE&&_T.BEVERAGE.achievement||0)+(_T.BAKERY&&_T.BAKERY.achievement||0)+(_T.NESTLE&&_T.NESTLE.achievement||0);
  const totalRev=pencRev>0?pencRev:agg.rev;
  const prevT=prevD?((_tbd[prevD]||{}).targets||{}):null;
  const prevPencRev=prevT?((prevT.FOOD&&prevT.FOOD.achievement||0)+(prevT.BEVERAGE&&prevT.BEVERAGE.achievement||0)+(prevT.BAKERY&&prevT.BAKERY.achievement||0)+(prevT.NESTLE&&prevT.NESTLE.achievement||0)):0;
  // Daily SO — always single day, never summed
  const _dailyDate=activeDate==='ALL'?RAW.latest:activeDate;
  const _dailyS=getSummary(_dailyDate);
  const dailyRev=_dailyS.rev||0;
  const dailyMku=_dailyS.mku_rev||0;
  const dailyMks=_dailyS.mks_rev||0;
  const dailyCnt=_dailyS.cnt||0;
  const _dailyPrev=prevD?getSummary(prevD):{};
  const _wd=new Date(_dailyDate+'T00:00:00');_wd.setDate(_wd.getDate()-7);const _wdIso=_wd.toISOString().slice(0,10),_lastWk=(((RAW.months[_wdIso.slice(0,7)]||{}).so_summary||{})[_wdIso]||{}).rev||0,_wdName=['Sun','Mon','Tue','Wed','Thu','Fri','Sat'][_wd.getDay()];
  const dailyLbl=activeDate==='ALL'?'Latest day · '+fmtD(RAW.latest):fmtD(activeDate);
  // MKU/MKS rev from SO (company-aware)
  let mkuRev=0,mksRev=0;
  const _lost=getLost(); const lostRev=_lost.reduce((s,l)=>s+l.lost,0);
  const _topWhy=Object.entries(_lost.reduce((m,l)=>(m[l.reason]=(m[l.reason]||0)+l.lost,m),{})).sort((x,y)=>y[1]-x[1])[0];
  if(activeDate===RAW.latest||activeDate==='ALL'){
    const divMapK={};RAW.so.forEach(r=>{divMapK[r.sales]=r.division;});
    Object.entries(agg.rep_rev).forEach(([k,v])=>{if(divMapK[k]==='MKU Bali')mkuRev+=v;else if(divMapK[k]==='MKS Bali')mksRev+=v;});
  } else {
    const s=getSummary(activeDate);mkuRev=s.mku_rev||0;mksRev=s.mks_rev||0;
  }

  const delPct = delStats.tot>0?Math.round((delStats.ful/delStats.tot)*100):0;
  const delColor = delPct<95 ? 'c-bad' : 'c-grn';
  const delTxtCol = delPct<95 ? 'bad' : 'grn';
  const delIcon = delPct<95 ? '⚠️' : '🚚';

  // Today's watchlist: one line per topic, each opens the detail. Selected day only (latest when viewing the month).
  ensureOrd(renderKPIs);
  const _day=activeDate==='ALL'?RAW.latest:activeDate;
  const _dayLost=((((RAW.months[_day.slice(0,7)]||{}).delivery_by_date||{})[_day]||{}).lost||[]).filter(l=>company==='ALL'||l.co===company);
  const _dayRp=_dayLost.reduce((s,l)=>s+l.lost,0), _dayMiss=_dayLost.filter(l=>l.full).length;
  const _outSell=stk.filter(s=>s.st==='out').sort((a,b)=>(b.avg3m??b.avg3??0)-(a.avg3m??a.avg3??0));
  const _tg=repTargets(), _pace=monthPace(), _HID=new Set(['Management Bali','Sales Retail','NP5','Unknown']);
  const _behind=Object.keys(agg.rep_rev).filter(n=>!_HID.has(n)&&_tg[normRep(n)]&&_tg[normRep(n)].tg>0&&_tg[normRep(n)].ac/_tg[normRep(n)].tg<_pace-.15).length, _nReps=Object.keys(agg.rep_rev).filter(n=>!_HID.has(n)).length;
  const _hb=habitInfo(), _pc=priceInfo(true), _pcBig=(_pc||[]).filter(x=>Math.abs(x.ch)>=.10&&x.rev>=10e6);
  const _row=(cls,k,v,go)=>`<a class="${cls}" onclick="${go}"><span class="k">${k}</span><span class="v">${v}</span><span class="go">›</span></a>`;
  const _w=[];
  if(_dayLost.length)_w.push(_row('bad','Lost sales',`<b>${_dayLost.length} lines short</b> (${_dayMiss} not sent) · ${fmtRp(_dayRp)}`,"mobileTab('lost')"));
  if(_outSell.length)_w.push(_row('bad','Out of stock',`<b>${_outSell.length} selling items</b> · biggest: ${esc(_outSell[0].name)}`,"mobileTab('stock');renderStock('out')"));
  if(critCount)_w.push(_row('org','Running low',`<b>${critCount} items</b> under 7 days left`,"mobileTab('stock');renderStock('soon')"));
  if(_pc)_w.push(_row('',' Price changes',_pcBig.length?`<b>${_pcBig.length} products</b> moved 10%+ · biggest: ${esc(_pcBig[0].name)} ${_pcBig[0].ch>0?'+':'−'}${Math.abs(Math.round(_pcBig[0].ch*100))}%`:'No big product price move',"mobileTabBiz()"));
  if(_hb)_w.push(_row(_hb.length?'org':'','Gone quiet',_hb.length?`<b>${_hb.length} customers</b> overdue · ~${fmtRp(_hb.reduce((s,x)=>s+x.month,0))} a month`:'No customer is overdue',"BZ.view='habit';mobileTabBiz()"));
  if(_nReps)_w.push(_row(_behind?'org':'','Reps behind pace',_behind?`<b>${_behind} of ${_nReps} reps</b> are 15+ points behind (${Math.round(_pace*100)}% of month)`:`All reps on pace (${Math.round(_pace*100)}%)`,"mobileTab('reps')"));
  // month-end projection and a 14-day trend for the cards
  const _mk2=_tdate.slice(0,7),_tgtSum=Object.values(_T).reduce((s,t)=>s+(t.target||0),0);
  const _mEnd=new Date(+_mk2.slice(0,4),+_mk2.slice(5,7),0).toISOString().slice(0,10),_el=_workDays(_mk2+'-01',_tdate),_tot=_workDays(_mk2+'-01',_mEnd);
  const _proj=_el>0?totalRev/_el*_tot:0, _projPct=_tgtSum>0?Math.round(_proj/_tgtSum*100):0;
  const _alld=Object.keys(RAW.months).sort().flatMap(k=>RAW.months[k].dates||[]), _ix=_alld.indexOf(_dailyDate), _tr=_alld.slice(Math.max(0,_ix-13),_ix+1).map(d=>(getSummary(d).rev||(((RAW.months[d.slice(0,7)]||{}).so_summary||{})[d]||{}).rev||0));
  const _mx=Math.max(..._tr,1),_spark=_tr.length>2?`<svg class="spark" viewBox="0 0 100 26" preserveAspectRatio="none"><polyline fill="none" stroke="#14b8a6" stroke-width="1.6" vector-effect="non-scaling-stroke" points="${_tr.map((v,i)=>(i/(_tr.length-1)*100).toFixed(1)+','+(24-v/_mx*22).toFixed(1)).join(' ')}"/></svg>`:'';

  document.getElementById('kpi-strip').innerHTML=`
<div class="kpi-strip n4" style="margin-bottom:10px">
<div class="kpi-card c-mks"><div class="kpi-label">Month achievement</div><div class="kpi-value mks">${fmtRp(totalRev)}</div>${prevD&&prevPencRev>0?growthArr(totalRev,prevPencRev):''}${(u=>u.a?`<div style="font-size:.68rem;font-weight:700;color:var(--txt2);margin-top:4px">YTD ${u.range}: ${fmtRp(u.a)} · ${pct(u.a,u.t)}% ${u.yoy}</div>`:'')(ytd(+_tdate.slice(0,4)))}<div class="kpi-sub">${_tgtSum>0?'On pace for '+fmtRp(_proj)+' · '+_projPct+'% of target':'Cumulative · '+dateLabel}</div></div>
<div class="kpi-card c-grn"><div class="kpi-label">Today's sales · ${dailyLbl}</div><div class="kpi-value grn">${fmtRp(dailyRev)}</div>${_lastWk?'<div>'+growthArr(dailyRev,_lastWk)+'<span style="font-size:.6rem;color:var(--txt3)"> vs last '+_wdName+'</span></div>':''}<div class="kpi-sub">MKU ${fmtRp(dailyMku)} · MKS ${fmtRp(dailyMks)} · ${dailyCnt} orders</div>${_spark}</div>
<div class="kpi-card c-bad" style="cursor:pointer" onclick="mobileTab('lost')"><div class="kpi-label">Lost sales</div><div class="kpi-value bad">${fmtRp(lostRev)}</div><div class="kpi-sub">${_topWhy?pct(_topWhy[1],lostRev)+'% '+LOST_WHY[_topWhy[0]].short+' · ':''}see why →</div></div>
<div class="kpi-card ${delColor}"><div class="kpi-label">Fulfilment success</div><div class="kpi-value ${delTxtCol}">${delPct}%</div><div class="kpi-sub">${delStats.ful} of ${delStats.tot} lines</div></div>
</div>
<div class="watch"><h3>Today's watchlist · ${fmtD(_day)}</h3>${_w.length?`<div class="rows">${_w.join('')}</div>`:'<div class="clear">All clear: nothing needs attention.</div>'}</div>`
}

function renderTarget(){
  const {targets:T,area_targets:areas,nestle_areas:nestleA}=getTgt();
  const COL={FOOD:'#0d9488',BEVERAGE:'#059669',BAKERY:'#d97706',NESTLE:'#7c3aed'};
  const ICO={FOOD:'🍽️',BEVERAGE:'🥤',BAKERY:'🥐',NESTLE:'☕'};
  const tot_t=Object.values(T).reduce((s,t)=>s+t.target,0);
  const tot_a=Object.values(T).reduce((s,t)=>s+t.achievement,0);
  const tp=pct(tot_a,tot_t);
  const cats=Object.keys(T);
  const lastDate=activeDate==='ALL'?RAW.latest:activeDate;
  const[_ty,_tm,_td]=lastDate.split('-').map(Number);
  const dayNum=_td;
  const daysInMonth=new Date(_ty,_tm,0).getDate();

  const timePct=Math.round(dayNum/daysInMonth*100);
  const badgeCls=p=>p>=timePct?'b-grn':p>=(timePct*0.75)?'b-org':'b-red';

  const catBg={FOOD:'#f0fdfa',BEVERAGE:'#ecfdf5',BAKERY:'#fffbeb',NESTLE:'#f5f3ff'};
  const catBd={FOOD:'#99f6e4',BEVERAGE:'#a7f3d0',BAKERY:'#fde68a',NESTLE:'#ddd6fe'};
  document.getElementById('tgt-cats').innerHTML=`
    <div style="display:grid;grid-template-columns:repeat(${cats.length+1},1fr);gap:12px">
      <div style="background:linear-gradient(135deg,#f0fdfa,#ccfbf1);border:1px solid #99f6e4;border-radius:12px;padding:18px;border-top:3px solid var(--mks)">
        <div style="font-size:.61rem;font-weight:700;color:var(--mks);text-transform:uppercase;letter-spacing:.08em;margin-bottom:8px">🎯 Grand Total</div>
        <div style="font-size:2rem;font-weight:800;line-height:1;margin-bottom:4px">${tp}%</div>
        <div style="font-size:.7rem;color:var(--txt2);margin-bottom:10px">${fmtRp(tot_a)} / ${fmtRp(tot_t)}</div>
        <div class="pb"><div class="pb-fill" style="width:${Math.min(tp,100)}%;background:var(--mks)"></div></div>
      </div>
      ${cats.map(c=>{const t=T[c],p=pct(t.achievement,t.target),col=COL[c]||'#64748b';
        const bg=catBg[c]||'#f8fafc',bd=catBd[c]||'#e2e8f0';
        return`<div style="background:${bg};border:1px solid ${bd};border-radius:12px;padding:18px;border-top:3px solid ${col}">
          <div style="font-size:.61rem;font-weight:700;color:${col};text-transform:uppercase;letter-spacing:.08em;margin-bottom:8px">${ICO[c]||''} ${c}</div>
          <div style="font-size:2rem;font-weight:800;line-height:1;margin-bottom:4px">${p}%</div>
          <div style="font-size:.7rem;color:var(--txt2);margin-bottom:10px">${fmtRp(t.achievement)} / ${fmtRp(t.target)}</div>
          <div class="pb"><div class="pb-fill" style="width:${Math.min(p,100)}%;background:${col}"></div></div>
        </div>`;}).join('')}
    </div>`;

  if(charts.global)charts.global.destroy();
  charts.global=new Chart(document.getElementById('ch-global'),{type:'bar',data:{labels:['Food, Bev & Bakery'],datasets:[
    {label:'Food Target',data:[T.FOOD?.target||0],backgroundColor:'#99f6e4',borderRadius:6,stack:'a'},
    {label:'Food Achieved',data:[T.FOOD?.achievement||0],backgroundColor:'#0d9488',borderRadius:6,stack:'b'},
    {label:'Bev Target',data:[T.BEVERAGE?.target||0],backgroundColor:'#a7f3d0',borderRadius:6,stack:'c'},
    {label:'Bev Achieved',data:[T.BEVERAGE?.achievement||0],backgroundColor:'#059669',borderRadius:6,stack:'d'},
    {label:'Bakery Target',data:[T.BAKERY?.target||0],backgroundColor:'#fde68a',borderRadius:6,stack:'e'},
    {label:'Bakery Achieved',data:[T.BAKERY?.achievement||0],backgroundColor:'#d97706',borderRadius:6,stack:'f'},
  ]},options:{...COPTS,scales:{...COPTS.scales,y:{...COPTS.scales.y,ticks:{...COPTS.scales.y.ticks,callback:v=>v>=1e9?(v/1e9).toFixed(1)+'B':v>=1e6?(v/1e6).toFixed(0)+'M':v}}}}});

  if(charts.area)charts.area.destroy();
  charts.area=new Chart(document.getElementById('ch-area'),{type:'bar',data:{
    labels:areas.map(a=>a.area.length>14?a.area.slice(0,13)+'…':a.area),
    datasets:[
      {label:'Achieved',data:areas.map(a=>a.food_ach+a.bev_ach+(a.bakery_ach||0)),backgroundColor:areas.map(a=>a.area.includes('SANUR')&&a.area.includes('NAUGHTY NURIS')?'#a78bfa':a.area.includes('SEMINYAK')&&a.area.includes('NAUGHTY NURIS')?'#f59e0b':'#5eead4'),borderRadius:4,stack:'a'},
      {label:'Remaining',data:areas.map(a=>Math.max(0,(a.food_target+a.bev_target+(a.bakery_target||0))-(a.food_ach+a.bev_ach+(a.bakery_ach||0)))),backgroundColor:'#e4e8ef',stack:'a'}
    ]},options:{...COPTS,scales:{...COPTS.scales,x:{...COPTS.scales.x,stacked:true},y:{...COPTS.scales.y,stacked:true,ticks:{...COPTS.scales.y.ticks,callback:v=>v>=1e9?(v/1e9).toFixed(1)+'B':v>=1e6?(v/1e6).toFixed(0)+'M':v}}}}});

  // Build prev date area map for ↑↓ growth indicator
  // For a specific date: compare vs previous uploaded date
  // For All Days: compare latest date vs second-to-last date (day-over-day on most recent)
  const _allDates=(RAW.dates||[]).slice().sort();
  const _activeDateResolved=activeDate==='ALL'?RAW.latest:activeDate;
  const _curDIdx=_allDates.indexOf(_activeDateResolved);
  const _prevDate=_curDIdx>0?_allDates[_curDIdx-1]:null;
  const _activeMK=(_activeDateResolved||RAW.latest).slice(0,7);const _monthTbd=(RAW.months[_activeMK]||{}).targets_by_date||{};const _prevAreas=_prevDate?(_monthTbd[_prevDate]||{}).area_targets||[]:[];
  const _prevAreaMap={};_prevAreas.forEach(a=>{_prevAreaMap[a.area]=a.pct;});
  const _prevNestleArr=_prevDate?(RAW.months[_activeMK]?.targets_by_date?.[_prevDate]?.nestle_areas||null):null;

  const _areaTot=a=>a.food_ach+a.bev_ach+(a.bakery_ach||0);
  const _areaTgt=a=>a.food_target+a.bev_target+(a.bakery_target||0);
  document.getElementById('tbl-area').innerHTML=`
    <thead><tr><th>Area</th><th>Sales</th><th class="num">Food</th><th class="num">Bev</th><th class="num">Bakery</th><th class="num">Target Total</th><th class="num">Achieved</th><th>% <span style="font-weight:400;color:var(--txt3);font-size:.58rem">(on track ≥${timePct}%)</span></th></tr></thead>
    <tbody>${areas.map(a=>{const p=a.pct,cls=badgeCls(p);
      const prevP=_prevAreaMap[a.area];
      const delta=prevP!=null?p-prevP:null;
      const growthHtml=delta!=null&&delta!==0?`<span style="font-size:.6rem;font-weight:700;color:${delta>0?'var(--grn)':'var(--bad)'};margin-left:4px">${delta>0?'↑':'↓'}${Math.abs(delta)}%</span>`:'';
      const isNurisSanur=a.area.includes('NAUGHTY NURIS')&&a.area.includes('SANUR');
      const isNurisSeminyak=a.area.includes('NAUGHTY NURIS')&&a.area.includes('SEMINYAK');
      const rowCls=isNurisSanur?' class="tr-nuris-sanur"':isNurisSeminyak?' class="tr-nuris-seminyak"':'';
      const salesBadge=isNurisSanur?`<span class="badge b-pur" style="font-size:.62rem;letter-spacing:0">${a.sales}</span>`:
                       isNurisSeminyak?`<span class="badge b-org" style="font-size:.62rem;letter-spacing:0">${a.sales}</span>`:
                       `<span style="color:var(--txt2);font-size:.68rem">${a.sales}</span>`;
      const areaHtml=isNurisSanur?`<span style="color:var(--pur);font-weight:700">🍖 ${a.area}</span>`:
                     isNurisSeminyak?`<span style="color:var(--org);font-weight:700">🍖 ${a.area}</span>`:
                     `<span style="font-weight:600">${a.area}</span>`;
      return`<tr${rowCls}>
      <td>${areaHtml}</td><td>${salesBadge}</td>
      <td class="num">${fmtRp(a.food_ach)}</td><td class="num">${fmtRp(a.bev_ach)}</td><td class="num">${fmtRp(a.bakery_ach||0)}</td>
      <td class="num" style="color:var(--txt3)">${fmtRp(_areaTgt(a))}</td>
      <td class="num" style="font-weight:700">${fmtRp(_areaTot(a))}</td>
      <td><span class="badge ${cls}">${p}%</span>${growthHtml}</td></tr>`;}).join('')}</tbody>
    <tfoot><tr><td colspan="2"><strong>GRAND TOTAL</strong></td>
      <td class="num"><strong style="color:var(--mks)">${fmtRp(areas.reduce((s,a)=>s+a.food_ach,0))}</strong></td>
      <td class="num"><strong style="color:var(--grn)">${fmtRp(areas.reduce((s,a)=>s+a.bev_ach,0))}</strong></td>
      <td class="num"><strong style="color:#d97706">${fmtRp(areas.reduce((s,a)=>s+(a.bakery_ach||0),0))}</strong></td>
      <td class="num">${fmtRp(areas.reduce((s,a)=>s+_areaTgt(a),0))}</td>
      <td class="num"><strong>${fmtRp(areas.reduce((s,a)=>s+_areaTot(a),0))}</strong></td>
      <td>${(()=>{const tp2=pct(areas.reduce((s,a)=>s+_areaTot(a),0),areas.reduce((s,a)=>s+_areaTgt(a),0));const prevTotP=_prevDate?pct((_prevAreas.reduce((s,a)=>s+_areaTot(a),0)),(_prevAreas.reduce((s,a)=>s+_areaTgt(a),0))):null;const td=prevTotP!=null?tp2-prevTotP:null;const tarr=td!=null&&td!==0?`<span style="font-size:.6rem;font-weight:700;color:${td>0?'var(--grn)':' var(--bad)'};margin-left:4px">${td>0?'↑':'↓'}${Math.abs(td)}%</span>`:'';return`<span class="badge ${badgeCls(tp2)}">${tp2}%</span>${tarr}`;})()}</td></tr></tfoot>`;

  document.getElementById('nestle-table').innerHTML=`
    <thead><tr><th>Channel</th><th>Sales</th><th class="num">Target</th><th class="num">Achieved</th><th>% <span style="font-weight:400;color:var(--txt3);font-size:.58rem">(on track ≥${timePct}%)</span></th></tr></thead>
    <tbody>${(nestleA||[]).map((n,ni)=>{const p=pct(n.achievement,n.target),cls=badgeCls(p);const prevN=(_prevAreaMap&&_prevNestleArr)?_prevNestleArr[ni]:null;const prevNP=prevN?pct(prevN.achievement,prevN.target):null;const ndelta=prevNP!=null?p-prevNP:null;const narrow=ndelta!=null&&ndelta!==0?`<span style="font-size:.6rem;font-weight:700;color:${ndelta>0?'var(--grn)':'var(--bad)'};margin-left:4px">${ndelta>0?'↑':'↓'}${Math.abs(ndelta)}%</span>`:'';return`<tr>
      <td style="font-weight:600">${n.area}</td>
      <td style="color:var(--txt2);font-size:.68rem">${n.sales||'—'}</td>
      <td class="num" style="color:var(--txt3)">${fmtRp(n.target)}</td>
      <td class="num" style="font-weight:700">${fmtRp(n.achievement)}</td>
      <td><span class="badge ${cls}">${p}%</span>${narrow}</td></tr>`;}).join('')}</tbody>
    <tfoot><tr>
      <td colspan="2"><strong>GRAND TOTAL</strong></td>
      <td class="num">${fmtRp((nestleA||[]).reduce((s,n)=>s+n.target,0))}</td>
      <td class="num"><strong>${fmtRp((nestleA||[]).reduce((s,n)=>s+n.achievement,0))}</strong></td>
      <td><span class="badge ${badgeCls(pct((nestleA||[]).reduce((s,n)=>s+n.achievement,0),(nestleA||[]).reduce((s,n)=>s+n.target,0)))}">${pct((nestleA||[]).reduce((s,n)=>s+n.achievement,0),(nestleA||[]).reduce((s,n)=>s+n.target,0))}%</span></td>
    </tr></tfoot>`;

  // ── Balian table ──────────────────────────────────────────────
  const balian=getTgt().balian||[];
  // Support both old dict format and new list format
  const balianList=Array.isArray(balian)?balian:Object.entries(balian).map(([area,v])=>({area,sales:v.sales,ach:v.ach}));
  const balianTotal=balianList.reduce((s,r)=>s+r.ach,0);
  const balianEl=document.getElementById('tbl-balian');
  if(balianEl){
    if(balianList.length===0){
      balianEl.innerHTML='<tbody><tr><td colspan="3" style="text-align:center;color:var(--txt3);padding:20px">No Balian data for this date</td></tr></tbody>';
    } else {
      balianEl.innerHTML=`<thead><tr><th>Area</th><th>Sales</th><th class="num">Achievement</th></tr></thead><tbody>${balianList.map(r=>{
        const isNurisSanur=r.area.includes('NAUGHTY NURIS')&&r.area.includes('SANUR');
        const isNurisSeminyak=r.area.includes('NAUGHTY NURIS')&&r.area.includes('SEMINYAK');
        const rowCls=isNurisSanur?' class="tr-nuris-sanur"':isNurisSeminyak?' class="tr-nuris-seminyak"':'';
        const salesBadge=isNurisSanur?`<span class="badge b-pur" style="font-size:.62rem;letter-spacing:0">${r.sales}</span>`:
                         isNurisSeminyak?`<span class="badge b-org" style="font-size:.62rem;letter-spacing:0">${r.sales}</span>`:
                         `<span style="color:var(--txt2);font-size:.68rem">${r.sales}</span>`;
        const areaHtml=isNurisSanur?`<span style="color:var(--pur);font-weight:700">🍖 ${r.area}</span>`:
                       isNurisSeminyak?`<span style="color:var(--org);font-weight:700">🍖 ${r.area}</span>`:
                       `<span style="font-weight:600">${r.area}</span>`;
        return`<tr${rowCls}><td>${areaHtml}</td><td>${salesBadge}</td><td class="num" style="font-weight:700;color:${r.ach>0?'var(--org)':'var(--txt3)'}">${r.ach>0?fmtRp(r.ach):'—'}</td></tr>`;
      }).join('')}</tbody><tfoot><tr><td colspan="2"><strong>GRAND TOTAL</strong></td><td class="num"><strong style="color:var(--org)">${fmtRp(balianTotal)}</strong></td></tr></tfoot>`;
    }
  }
}

// ── shared helpers for the Orders / Reps / Delivery / Business tabs ──
const MONTH_EN=['January','February','March','April','May','June','July','August','September','October','November','December'];
const normRep=n=>String(n||'').toLowerCase().replace(/\s*\((gt|mt)\)/g,'').replace(/\s+/g,' ').trim();
const kpi=(label,val,sub,cls,click)=>`<div class="kpi-card ${cls||'c-gray'}"${click?` style="cursor:pointer" onclick="${click}"`:''}><div class="kpi-label">${label}</div><div class="kpi-value ${(cls||'').replace('c-','')}">${val}</div><div class="kpi-sub">${sub||''}</div></div>`;
// customers who bought last month but not (yet) this month — from customers.js (annual history)
let _custLoading=false;
function ensureCust(redraw){if(!_CUST&&!_custLoading){_custLoading=true;loadCustomers(redraw);}}
function lapsedInfo(){
  if(typeof _CUST==='undefined'||!_CUST)return null;
  const ck=(activeDate==='ALL'?RAW.latest:activeDate).slice(0,7), mi=parseInt(ck.slice(5,7))-1;
  if(mi<1||+ck.slice(0,4)!==_CUST.year)return null;
  const cur=MONTH_EN[mi],prev=MONTH_EN[mi-1],byRep={},list=[];
  Object.entries(_CUST.by_rep||{}).forEach(([rep,r])=>Object.values(r.customers||{}).forEach(c=>{
    if(company!=='ALL'&&c.division!==(company==='MKU'?'MKU Bali':'MKS Bali'))return;
    if((c.monthly[prev]||0)>0&&!(c.monthly[cur]||0)>0){
      const k=normRep(rep),b=byRep[k]||(byRep[k]={n:0,rp:0});b.n++;b.rp+=c.monthly[prev];
      list.push({name:c.name,rep,area:(c.area||'').replace(/\s+/g,' '),group:c.group,prev:c.monthly[prev],last:c.last_month});
    }}));
  list.sort((a,b)=>b.prev-a.prev);
  return{cur,prev,byRep,list,total:list.reduce((s,x)=>s+x.prev,0),inProgress:ck===RAW.latest.slice(0,7)};
}
// share of the month's working days already elapsed (for target pace)
function monthPace(d0){
  const d=d0||(activeDate==='ALL'?RAW.latest:activeDate),mk=d.slice(0,7),y=+mk.slice(0,4),m=+mk.slice(5,7);
  const end=new Date(y,m,0).toISOString().slice(0,10),tot=_workDays(mk+'-01',end);
  return tot>0?Math.min(1,_workDays(mk+'-01',d)/tot):1;
}
function repTargets(){
  const d=activeDate==='ALL'?RAW.latest:activeDate,t=((((RAW.months[d.slice(0,7)]||{}).targets_by_date||{})[d])||{}),out={};
  const add=(n,tg,ac)=>{const k=normRep(n),x=out[k]||(out[k]={tg:0,ac:0});x.tg+=tg||0;x.ac+=ac||0;};
  (t.area_targets||[]).forEach(r=>add(r.sales,(r.food_target||0)+(r.bev_target||0)+(r.bakery_target||0),(r.food_ach||0)+(r.bev_ach||0)+(r.bakery_ach||0)));
  (t.nestle_areas||[]).forEach(r=>add(r.sales,r.target,r.achievement));
  return out;
}

function renderSO(){
  const agg=getAggSummary();
  const isFullDay=isFull(activeDate);
  document.getElementById('so-co-lbl').textContent=company==='ALL'?'All':company;

  const _topP=Object.entries(agg.prod_rev).sort((x,y)=>y[1]-x[1])[0], _nd=(activeDate==='ALL'?RAW.dates:[activeDate]).length||1;
  document.getElementById('so-kpis').innerHTML=
    kpi('Sales',fmtRp(agg.rev),(activeDate==='ALL'?_nd+' days · ':'')+(company==='ALL'?'MKU + MKS':company),'c-mks')+
    kpi('Per day',fmtRp(agg.rev/_nd),'average','c-grn')+
    kpi('Order lines',agg.cnt.toLocaleString(),'SO lines invoiced','c-gray')+
    kpi('Customers',agg.cust_cnt.toLocaleString(),agg.cust_cnt?fmtRp(agg.rev/agg.cust_cnt)+' each':'','c-gray')+
    kpi('Top product',_topP?fmtRp(_topP[1]):'—',_topP?esc(_topP[0].length>30?_topP[0].slice(0,29)+'…':_topP[0]):'','c-pur');
  const _dr=d=>company==='MKU'?getSummary(d).mku_rev||0:company==='MKS'?getSummary(d).mks_rev||0:getSummary(d).rev||0;
  const _days=activeDate==='ALL'?RAW.dates:[activeDate], _best=[..._days].sort((a,b)=>_dr(b)-_dr(a))[0];
  const _pk=Object.keys(RAW.months).sort().filter(k=>k<(RAW.dates[0]||RAW.latest).slice(0,7)).pop(), _pm=_pk&&RAW.months[_pk];
  const _pa=_pm&&_pm.dates.length?Object.values(_pm.so_summary).reduce((s,d)=>s+(company==='MKU'?d.mku_rev||0:company==='MKS'?d.mks_rev||0:d.rev||0),0)/_pm.dates.length:0;
  const _ch=_pa>0&&activeDate==='ALL'?Math.round((agg.rev/_nd/_pa-1)*100):null;
  document.getElementById('lead-so').innerHTML=`<b>${fmtRp(agg.rev)}</b> sold ${activeDate==='ALL'?'in '+_nd+' days':'on '+fmtD(activeDate)}`+(activeDate==='ALL'?`, <b>${fmtRp(agg.rev/_nd)}</b> a day`+(_ch!=null?` — <span class="${_ch>=0?'ok':'bad'}">${Math.abs(_ch)}% ${_ch>=0?'above':'below'}</span> ${(_pm.label||'').split(' ')[0]}'s daily average`:''):'')+`. ${_best&&_days.length>1?'Best day: '+fmtD(_best)+' ('+fmtRp(_dr(_best))+'). ':''}${_topP?'<b>'+esc(_topP[0])+'</b> is '+pct(_topP[1],agg.rev)+'% of sales.':''}`;
  // daily trend: whole month, selected day highlighted, MKU/MKS stacked
  const _md=RAW.dates||[], _sel=activeDate==='ALL'?null:activeDate;
  const _dv=(d,k)=>(getSummary(d)[k]||0)/1e6, _dim=c=>_sel&&_sel!==c?.35:1;
  if(charts.rep)charts.rep.destroy();
  charts.rep=new Chart(document.getElementById('ch-rep'),{type:'bar',data:{labels:_md.map(fmtD),datasets:[
    ...(company!=='MKS'?[{label:'MKU',data:_md.map(d=>_dv(d,'mku_rev')),backgroundColor:_md.map(d=>`rgba(20,184,166,${_dim(d)})`),borderRadius:2}]:[]),
    ...(company!=='MKU'?[{label:'MKS',data:_md.map(d=>_dv(d,'mks_rev')),backgroundColor:_md.map(d=>`rgba(251,191,36,${_dim(d)})`),borderRadius:2}]:[])]},
    options:{responsive:true,maintainAspectRatio:false,onClick:(e,els)=>{if(els.length)setDate(_md[els[0].index]);},
      scales:{x:{stacked:true,grid:{display:false}},y:{stacked:true,ticks:{callback:v=>v+'M'}}},
      plugins:{legend:{position:'bottom',labels:{boxWidth:10,font:{size:10}}},tooltip:{callbacks:{label:c=>c.dataset.label+': Rp '+c.parsed.y.toFixed(1)+'M'}}}}});

  const pS=Object.entries(agg.prod_rev).sort((a,b)=>b[1]-a[1]).slice(0,10);
  if(charts.prod)charts.prod.destroy();
  charts.prod=new Chart(document.getElementById('ch-prod'),{type:'bar',data:{labels:pS.map(([n])=>n.length>28?n.slice(0,27)+'…':n),datasets:[{data:pS.map(([,v])=>v),backgroundColor:'#6ee7b7',borderRadius:6}]},options:{indexAxis:'y',...COPTS,plugins:{legend:{display:false}},scales:{x:{...COPTS.scales.x,ticks:{...COPTS.scales.x.ticks,callback:v=>v>=1e6?(v/1e6).toFixed(0)+'M':v}},y:{...COPTS.scales.y,grid:{display:false},ticks:{...COPTS.scales.y.ticks,font:{size:10}}}}}});

  const cTop=Object.entries(agg.cust).sort((a,b)=>b[1].rev-a[1].rev).slice(0,20);
  document.getElementById('tbl-cust').innerHTML=`<thead><tr><th>#</th><th>Customer</th><th>Sales</th><th class="num">Orders</th><th class="num">Revenue</th></tr></thead><tbody>${cTop.map(([n,v],i)=>`<tr><td style="color:var(--txt3);font-weight:700">${i+1}</td><td style="font-weight:600">${n}</td><td><span class="badge b-gray">${v.sales}</span></td><td class="num">${v.so}</td><td class="num" style="font-weight:700;color:var(--mks)">${fmtRp(v.rev)}</td></tr>`).join('')}</tbody>`;

  // Segment donut — Food/Bev/Nestle from pencapaian
  const _soMk=(activeDate==='ALL'?RAW.latest:activeDate).slice(0,7);
  const _soTbd=(RAW.months[_soMk]||{}).targets_by_date||{};
  const _soDate=activeDate==='ALL'?RAW.latest:activeDate;
  const _soT=(_soTbd[_soDate]||{}).targets||{};
  const segFood=(_soT.FOOD&&_soT.FOOD.achievement)||0;
  const segBev=(_soT.BEVERAGE&&_soT.BEVERAGE.achievement)||0;
  const segBakery=(_soT.BAKERY&&_soT.BAKERY.achievement)||0;
  const segNes=(_soT.NESTLE&&_soT.NESTLE.achievement)||0;
  const segTotal=segFood+segBev+segBakery+segNes;
  const segEl=document.getElementById('ch-seg');
  if(segEl&&segTotal>0){
    if(charts.seg)charts.seg.destroy();
    charts.seg=new Chart(segEl,{type:'doughnut',data:{
      labels:['Food','Beverage','Bakery','Nestlé'],
      datasets:[{data:[segFood,segBev,segBakery,segNes],
        backgroundColor:['#0d9488','#059669','#d97706','#7c3aed'],
        borderWidth:0,hoverOffset:6}]
    },options:{responsive:true,maintainAspectRatio:false,
      plugins:{legend:{position:'bottom',labels:{color:'#8a93b0',font:{size:11},padding:12}},
        tooltip:{callbacks:{label:function(ctx){return' '+ctx.label+': '+fmtRp(ctx.parsed)+' ('+Math.round(ctx.parsed/segTotal*100)+'%)';}}}
      }
    }});
  }

  // Full SO table only for latest day
  document.getElementById('so-count-lbl').textContent=agg.cnt+' orders';
  if(isFullDay){
    const so=getSO();
    document.getElementById('tbl-so').innerHTML=`<thead><tr><th>Date</th><th>No SO</th><th>Co</th><th>Customer</th><th>Sales</th><th>Product</th><th class="num">Qty</th><th class="num">Revenue</th></tr></thead><tbody>${so.map(r=>`<tr><td style="font-size:.63rem;color:var(--txt3);white-space:nowrap">${fmtD(r.date)}</td><td style="font-size:.62rem;color:var(--txt3)">${r.no_so}</td><td><span class="badge ${r.division==='MKU Bali'?'b-mku':'b-mks'}">${r.division==='MKU Bali'?'MKU':'MKS'}</span></td><td style="max-width:130px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-weight:600">${r.customer}</td><td style="color:var(--txt2);font-size:.68rem">${r.sales}</td><td style="max-width:140px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:.68rem" title="${getProdName(r.product)}">${getProdName(r.product)}</td><td class="num">${fmtQ(r.so_pcs)} <span style="color:var(--txt3)">${r.unit}</span></td><td class="num" style="font-weight:700;color:var(--mks)">${fmtRp(r.revenue)}</td></tr>`).join('')}</tbody>`;
  } else {
    document.getElementById('tbl-so').innerHTML=`<tr><td colspan="8" style="text-align:center;padding:24px;color:var(--txt3)">📦 Detailed SO rows available for latest day only.<br><span style="font-size:.68rem">Select <strong>${fmtD(RAW.latest)} ★</strong> to see full order list.</span></td></tr>`;
  }
}

let delAreaAll=false;
function renderDel(){
  const stats=getDelStats();
  const del=getDel(); // full rows for latest, issues-only for old
  const isFullDay=isFull(activeDate);

  if(stats.tot===0&&!isFullDay){
    document.getElementById('del-kpis').innerHTML=`<div class="kpi-card c-gray" style="grid-column:span 5"><div class="kpi-icon gray">🕐</div><div class="kpi-label">Delivery</div><div class="kpi-value" style="font-size:1rem">Awaiting end-of-day files</div><div class="kpi-sub">Send MKU & MKS delivery reports</div></div>`;
    document.getElementById('tbl-del').innerHTML='<tr><td colspan="8" style="text-align:center;color:var(--txt3);padding:20px">No delivery data</td></tr>';
    return;
  }

  // Insight banner
  const _worstArea=Object.entries(stats.by_area).sort((a,b)=>(b[1].t-b[1].ok)-(a[1].t-a[1].ok))[0];
  const _insightEl=document.getElementById('del-insight');
  if(_insightEl){
    if(stats.unf>0&&_worstArea){
      const _affected=new Set(del.filter(r=>r.ket==='UNFULFILLED').map(r=>r.customer)).size;
      const _lostRev=getLost().reduce((s,l)=>s+l.lost,0);
      _insightEl.innerHTML=`<div style="background:var(--bad-l);border:1px solid var(--bad);border-radius:10px;padding:10px 16px;margin-bottom:12px;font-size:.75rem;display:flex;gap:12px;align-items:center"><span style="font-size:1.2rem">⚠️</span><span><strong>${stats.unf} unfulfilled lines</strong> · ${_affected} customers affected · <strong>${fmtRp(_lostRev)}</strong> lost · Worst area: <strong>${_worstArea[0]}</strong> (${_worstArea[1].t-_worstArea[1].ok} issues)</span></div>`;
    } else {
      _insightEl.innerHTML=`<div style="background:var(--grn-l);border:1px solid var(--grn);border-radius:10px;padding:10px 16px;margin-bottom:12px;font-size:.75rem;display:flex;gap:12px;align-items:center"><span style="font-size:1.2rem">✅</span><span><strong>All ${stats.tot} deliveries fulfilled.</strong> No issues today.</span></div>`;
    }
  }

  const _L=getLost(), _dLost=_L.reduce((s,l)=>s+l.lost,0), _fp=pct(stats.ful,stats.tot);
  document.getElementById('del-kpis').innerHTML=
    kpi('Fully sent',_fp+'%',stats.ful.toLocaleString()+' of '+stats.tot.toLocaleString()+' lines · '+Object.keys(stats.by_area).length+' areas',_fp<95?'c-bad':'c-grn')+
    kpi('Short or missed',_L.length.toLocaleString(),_L.filter(l=>l.full).length+' not sent at all',_L.length?'c-bad':'c-grn')+
    kpi('Lost sales',fmtRp(_dLost),'see why →',_dLost>0?'c-bad':'c-gray',"switchTab('lost')");
  const _ws=Object.entries(stats.by_area).map(([n,v])=>({n:n.replace(/\s+/g,' '),m:v.t-v.ok,t:v.t})).sort((a,b)=>b.m-a.m), _tm=_ws.reduce((s,x)=>s+x.m,0);
  document.getElementById('del-insight').innerHTML=`<p class="lead"><span class="${_fp>=95?'ok':'bad'}">${_fp}% of delivery lines</span> were fully sent. ${_ws[0]&&_ws[0].m?`<b>${esc(_ws[0].n)}</b> has the most misses (${_ws[0].m} of ${_ws[0].t} lines); the top 3 areas are ${pct(_ws.slice(0,3).reduce((s,x)=>s+x.m,0),_tm)}% of all misses.`:'No missed lines.'}</p>`;
  // areas ranked by missed lines
  const aS=Object.entries(stats.by_area).map(([n,v])=>({n:n.replace(/\s+/g,' '),t:v.t,m:v.t-v.ok})).sort((a,b)=>b.m-a.m||b.t-a.t), mx=Math.max(...aS.map(x=>x.t),1);
  const _shown=delAreaAll?aS:aS.slice(0,8);
  document.getElementById('del-area-list').innerHTML=_shown.map(x=>`<div style="display:grid;grid-template-columns:minmax(0,1.5fr) 1.2fr 132px;gap:10px;align-items:center;padding:5px 0;font-size:.72rem"><span style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis" title="${esc(x.n)}">${esc(x.n)}</span><span style="display:flex;height:7px;border-radius:4px;background:var(--bg);overflow:hidden"><span style="width:${(x.t-x.m)/mx*100}%;background:var(--grn);opacity:.55"></span><span style="width:${x.m/mx*100}%;background:var(--bad)"></span></span><span style="text-align:right;color:var(--txt2);white-space:nowrap"><strong style="color:${x.m?'var(--bad)':'var(--grn)'}">${x.m}</strong> of ${x.t} · ${pct(x.t-x.m,x.t)}%</span></div>`).join('')+(aS.length>8?`<div style="padding-top:8px"><a class="more" onclick="delAreaAll=!delAreaAll;renderDel()">${delAreaAll?'Show top 8 only':'Show all '+aS.length+' areas'}</a></div>`:'')||'<div style="padding:14px 0;color:var(--txt3)">No delivery data</div>';
  // daily fulfilment line (both companies; stored per day as lines sent / lines)
  const _dd=(RAW.dates||[]).filter(d=>((RAW.months[d.slice(0,7)].delivery_by_date||{})[d]||{}).tot>0);
  if(charts.delDay)charts.delDay.destroy();
  charts.delDay=new Chart(document.getElementById('ch-del-day'),{type:'line',data:{labels:_dd.map(fmtD),datasets:[{data:_dd.map(d=>{const x=RAW.months[d.slice(0,7)].delivery_by_date[d];return Math.round(x.ful/x.tot*1000)/10;}),borderColor:'#059669',backgroundColor:'rgba(5,150,105,.08)',fill:true,tension:.3,pointRadius:3}]},
    options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:false},tooltip:{callbacks:{label:c=>c.parsed.y+'% fully sent'}}},scales:{y:{suggestedMin:80,suggestedMax:100,ticks:{callback:v=>v+'%',maxTicksLimit:5}},x:{grid:{display:false},ticks:{maxRotation:0,autoSkip:true,maxTicksLimit:8}}}}});

  const _ld=del.filter(r=>r.date===RAW.latest);
  document.getElementById('del-count-lbl').textContent=fmtD(RAW.latest)+' · '+_ld.length+' lines';
  if(isFullDay){
    document.getElementById('tbl-del').innerHTML=`<thead><tr><th>Co</th><th>Area</th><th>Customer</th><th>Sales</th><th>Product</th><th class="num">Qty</th><th>Unit</th><th>Status</th></tr></thead><tbody>${_ld.map(r=>`<tr><td><span class="badge ${r.co==='MKU'?'b-mku':'b-mks'}">${r.co}</span></td><td style="font-size:.68rem;color:var(--txt2);white-space:nowrap">${r.area||''}</td><td style="max-width:120px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-weight:600">${r.customer||''}</td><td style="font-size:.68rem;color:var(--txt2)">${r.sales||''}</td><td style="max-width:140px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:.68rem" title="${getProdName(r.product)}">${getProdName(r.product)}</td><td class="num">${fmtQ(r.qty_bs||0)}</td><td style="font-size:.68rem">${r.unit||''}</td><td><span class="badge ${r.ket==='FULFILLED'?'b-grn':'b-red'}">${r.ket==='FULFILLED'?'✓':'✗'}</span></td></tr>`).join('')}</tbody>`;
  } else {
    document.getElementById('tbl-del').innerHTML=`<tr><td colspan="8" style="text-align:center;padding:20px;color:var(--txt3)">🚚 Full delivery list available for latest day only.<br><span style="font-size:.68rem">Select <strong>${fmtD(RAW.latest)} ★</strong> to see all lines.</span></td></tr>`;
  }
}

function renderReps(){
  ensureCust(renderReps);ensureOrd(renderReps);
  const agg=getAggSummary(), dates=activeDate==='ALL'?RAW.dates:[activeDate], nd=dates.length||1;
  document.getElementById('reps-lbl').textContent=(company==='ALL'?'All':company)+(activeDate==='ALL'?' · '+nd+' days':' · '+fmtD(activeDate));
  const HIDE=new Set(['Management Bali','Sales Retail','NP5','Unknown']);
  const reps=Object.entries(agg.rep_rev).filter(([n])=>!HIDE.has(n)).sort((a,b)=>b[1]-a[1]);
  const total=reps.reduce((s,[,v])=>s+v,0), max=reps[0]?.[1]||1;
  const divMap={};RAW.so.forEach(r=>{divMap[r.sales]=r.division;});
  const tg=repTargets(), pace=monthPace(), lp=lapsedInfo(), crd={}, fl=coFlag();
  if(_ORD)dates.forEach(d=>{const cc=(_ORD.days[d]||{}).c||{};for(const k in cc){if(fl&&cc[k][3]!==fl)continue;const r=crd[normRep(cc[k][2])]||(crd[normRep(cc[k][2])]=[0,0]);r[0]+=cc[k][0];r[1]+=cc[k][1];}});
  // per-rep customers / orders in the selected period
  const stat={};
  dates.forEach(d=>Object.entries(getSummary(d).cust||{}).forEach(([c,v])=>{const s=stat[v.sales]||(stat[v.sales]={o:0,c:{}});s.o+=v.so;s.c[c]=(s.c[c]||0)+v.rev;}));
  // day-over-day only makes sense for a single selected day
  const di=(RAW.dates||[]).indexOf(activeDate), prev=activeDate!=='ALL'&&di>0?getSummary(RAW.dates[di-1]).rep_rev:null;
  const behind=reps.filter(([n])=>{const t=tg[normRep(n)];return t&&t.tg>0&&t.ac/t.tg<pace-.15;}).length;
  const _gap=reps.map(([n])=>({n,t:tg[normRep(n)]})).filter(x=>x.t&&x.t.tg>0).map(x=>({n:x.n,p:x.t.ac/x.t.tg})).sort((a,b)=>a.p-b.p);
  document.getElementById('reps-insight').innerHTML=`<p class="lead">${behind?`<span class="bad">${behind} of ${reps.length} reps</span> are more than 15 points behind the month's pace (${Math.round(pace*100)}%). Furthest behind: ${_gap.slice(0,3).map(x=>`<b>${esc(x.n)}</b> ${Math.round(x.p*100)}%`).join(', ')}.`:`<span class="ok">All reps are on pace</span> (${Math.round(pace*100)}% of the month).`} ${lp?`<b>${lp.list.length}</b> customers bought in ${lp.prev} but not ${lp.inProgress?'yet ':''}in ${lp.cur} (${fmtRp(lp.total)}).`:''}</p>`;
  document.getElementById('tbl-reps').innerHTML=`<thead><tr><th>#</th><th>Rep</th><th>Co</th><th class="num">Sales</th><th style="width:90px"></th><th class="num" title="Share of sales on credit terms">On credit</th><th class="num">${prev?'vs yesterday':'Per day'}</th><th class="num">Target</th><th class="num">Customers</th><th class="num">Not ordered ${lp?'in '+lp.cur:''}</th><th>Biggest customer</th></tr></thead><tbody>${reps.map(([n,rev],i)=>{
    const div=divMap[n]||'',s=stat[n]||{o:0,c:{}},cl=Object.entries(s.c).sort((a,b)=>b[1]-a[1]),big=cl[0];
    const t=tg[normRep(n)],tp=t&&t.tg>0?t.ac/t.tg:null,l=lp&&lp.byRep[normRep(n)];
    const tcol=tp==null?'var(--txt3)':tp>=pace?'var(--grn)':tp>=pace-.15?'var(--org)':'var(--bad)';
    let mid=fmtRp(rev/nd);
    if(prev){const p=prev[n]||0;mid=p>0?`<span style="color:var(${rev>=p?'--grn':'--bad'});font-weight:700">${rev>=p?'▲':'▼'} ${Math.min(Math.abs(Math.round((rev-p)/p*100)),999)}%</span>`:'new';}
    return`<tr><td style="font-weight:700;color:var(--txt3)">${i+1}</td><td style="font-weight:700">${esc(n)}</td>
      <td>${div?`<span class="badge ${div==='MKU Bali'?'b-mku':'b-mks'}">${div==='MKU Bali'?'MKU':'MKS'}</span>`:'—'}</td>
      <td class="num" style="font-weight:700">${fmtRp(rev)}</td>
      <td><div class="pb"><div class="pb-fill" style="width:${Math.round(rev/max*100)}%;background:#14b8a6"></div></div></td>
      <td class="num">${crd[normRep(n)]&&crd[normRep(n)][0]>0?pct(crd[normRep(n)][1],crd[normRep(n)][0])+'%':'…'}</td><td class="num">${mid}</td>
      <td class="num" style="font-weight:700;color:${tcol}" title="${tp==null?'No target':fmtRp(t.ac)+' of '+fmtRp(t.tg)+' · month pace '+Math.round(pace*100)+'%'}">${tp==null?'—':Math.round(tp*100)+'%'}</td>
      <td class="num">${cl.length||'—'}</td>
      <td class="num">${l?`<span style="color:var(--org);font-weight:700">${l.n}</span> <span style="color:var(--txt3);font-size:.62rem">${fmtRp(l.rp)}</span>`:lp?'—':'…'}</td>
      <td style="font-size:.68rem;max-width:170px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${big?`<span style="font-weight:600">${esc(big[0])}</span> <span style="color:var(--txt3)">${fmtRp(big[1])}</span>`:'—'}</td></tr>`;}).join('')}</tbody>`;
}

let stkSort=null, stkAll=false;
const STK_VIEWS={
  out:{t:'Out of stock',d:'Items that sell regularly but have zero stock. Reorder these first.',f:s=>s.st==='out',sort:{k:'lost',d:-1}},
  soon:{t:'Running low',d:'Less than a week of stock left at the current sales rate.',f:s=>s.st==='critical'||s.st==='low',sort:{k:'cover',d:1}},
  dead:{t:'Overstocked, slow sellers',d:'Plenty in stock but almost no sales: push or promote.',f:s=>s.st==='dead',sort:{k:'qty',d:-1}},
  idle:{t:'Out of stock, no sales in 3 months',d:'Catalogue leftovers. Safe to ignore.',f:s=>s.st==='idle',sort:{k:'name',d:1}},
  all:{t:'All active items',d:'Everything that has sold in the last 3 months.',f:s=>s.st!=='idle',sort:{k:'lost',d:-1}}};
function stkView(v){stockFilter=v;stkAll=false;stkSort=null;renderStock();}
function stkSortBy(k){stkSort=stkSort&&stkSort.k===k?{k,d:-stkSort.d}:{k,d:k==='name'||k==='cover'?1:-1};renderStock();}
function renderStock(f){
  if(f)stockFilter=f==='critical'||f==='low'?'soon':f==='ok'?'all':f;
  const stk=getStk();
  const stkSum=getStkSummary();
  const isFullDay=isFull(activeDate);
  const dl=activeDate==='ALL'?'Latest: '+fmtD(RAW.latest):fmtD(activeDate);
  
  const prodLostRev = {};
  getLost().forEach(l => { [l.code, l.product].forEach(k => { if (k) prodLostRev[k] = (prodLostRev[k] || 0) + l.lost; }); });
  stk.forEach(s => {
    s.lostRev = prodLostRev[s.code||s.c] || prodLostRev[s.name||s.n] || 0;
    const sld = s.saldo||s.s||0;
    const a3 = s.avg3m||s.avg3||s.a||0;
    if (s.st === 'ok' && sld > 10 && a3 < 1) s.st = 'dead';
  });

  const cnt=k=>stk.filter(s=>s.st===k).length;
  // totals from the stored summary (company-aware); compressed days no longer list OK/unsold items
  const sm=k=>!stkSum?null:(company==='MKU'?stkSum['mku_'+k]:company==='MKS'?stkSum['mks_'+k]:stkSum['mku_'+k]+stkSum['mks_'+k]);
  const totalSKU=sm('total')??stk.length;
  const outCnt=cnt('out'),critCnt=cnt('critical'),lowCnt=cnt('low'),deadCnt=cnt('dead');
  const idleCnt=sm('out')!=null?Math.max(sm('out')-outCnt,0):cnt('idle');

  const _tp=stk.filter(s=>s.st==='out').sort((a,b)=>(b.avg3m??b.avg3??0)-(a.avg3m??a.avg3??0))[0];
  document.getElementById('lead-stk').innerHTML=`<span class="${outCnt?'bad':'ok'}">${outCnt} items that sell regularly are out of stock</span>${_tp?` — the biggest seller out is <b>${esc(_tp.name)}</b> (about ${fmtN(_tp.avg3m??_tp.avg3??0)} ${esc(_tp.unit||'')} a month)`:''}. ${critCnt+lowCnt} more have less than a week left.`;
  const outLost=stk.filter(s=>s.st==='out').reduce((t,s)=>t+(s.lostRev||0),0);
  const card=(k,label,n,sub,cls)=>`<div class="kpi-card ${cls}${stockFilter===k?' sel':''}" style="cursor:pointer" onclick="stkView('${k}')"><div class="kpi-label">${label}</div><div class="kpi-value ${cls.replace('c-','')}">${n}</div><div class="kpi-sub">${sub}</div></div>`;
  document.getElementById('stk-kpis').innerHTML=
    card('out','Out of stock',outCnt,outLost>0?fmtRp(outLost)+' lost sales':'selling items at zero','c-bad')+
    card('soon','Running low',critCnt+lowCnt,'less than 7 days left','c-org')+
    card('dead','Overstocked',deadCnt,'stock but few sales','c-gray')+
    card('idle','Not selling',idleCnt,'out, no sales in 3 months','c-gray');

  const V=STK_VIEWS[stockFilter]||STK_VIEWS.out, av=s=>s.avg3m??s.avg3??s.a??0;
  const cover=s=>(s.saldo||0)<=0?-1:((s.buf||0)>0?s.buf:.5);
  const q=((document.getElementById('stk-q')||{}).value||'').trim().toLowerCase();
  let rows=stk.filter(V.f);
  if(q)rows=stk.filter(s=>s.st!=='idle'||stockFilter==='idle').filter(s=>((s.name||'')+' '+(s.code||'')).toLowerCase().includes(q));
  const so=stkSort||V.sort, val={name:s=>s.name||'',qty:s=>s.saldo||0,cover,sales:av,lost:s=>s.lostRev||0}[so.k];
  rows.sort((a,b)=>{const x=val(a),y=val(b);return((typeof x==='string'?x.localeCompare(y):x-y)*so.d)||(av(b)-av(a));});
  const total=rows.length, shown=stkAll?rows:rows.slice(0,50);
  document.getElementById('stk-title').textContent=q?'Search results':V.t;
  document.getElementById('stk-desc').textContent=q?total+' items match':V.d;
  const nAll=stk.filter(s=>s.st!=='idle').length;
  document.getElementById('stk-all').textContent=stockFilter==='all'?'':'Show all '+nAll+' active items';
  const th=(k,l,num,mh)=>`<th class="${num?'num ':''}${mh?'m-hide':''}" style="cursor:pointer" onclick="stkSortBy('${k}')">${l}${so.k===k?(so.d<0?' ▼':' ▲'):''}</th>`;
  const dot={out:'var(--bad)',critical:'var(--bad)',low:'var(--org)',dead:'var(--txt3)',ok:'var(--grn)',idle:'var(--border2)'};
  document.getElementById('tbl-stk').innerHTML=`<thead><tr>${th('name','Item')}${company==='ALL'?'<th class="m-hide">Co</th>':''}${th('qty','In stock',1)}${th('cover','Days left',1)}${th('sales','Sells / month',1,1)}${th('lost','Lost sales',1)}</tr></thead><tbody>${shown.map(s=>`<tr>
    <td><span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:${dot[s.st]};margin-right:9px"></span><span style="font-weight:600">${esc(s.name||'')}</span> <span style="color:var(--txt3);font-size:.68rem">${esc(s.code||'')}</span></td>
    ${company==='ALL'?`<td class="m-hide"><span class="badge ${s.co==='MKU'?'b-mku':'b-mks'}">${s.co}</span></td>`:''}
    <td class="num">${(s.saldo||0)<=0?'0':fmtN(s.saldo)} <span style="color:var(--txt3);font-size:.68rem">${esc(s.unit||'')}</span></td>
    <td class="num" style="font-weight:700;color:${(s.saldo||0)<=0||s.st==='critical'?'var(--bad)':s.st==='low'?'var(--org)':'var(--txt2)'}">${(s.saldo||0)<=0?'Out':(s.buf||0)>0?fmtN(s.buf)+' d':'<1 d'}</td>
    <td class="num m-hide">${av(s)>0?fmtN(av(s)):'—'}</td>
    <td class="num" style="font-weight:700;color:var(--bad)">${s.lostRev>0?fmtRp(s.lostRev):'<span style="color:var(--txt3);font-weight:400">—</span>'}</td></tr>`).join('')||`<tr><td colspan="6" style="text-align:center;padding:24px;color:var(--txt3)">Nothing here</td></tr>`}</tbody>${total>shown.length?`<tfoot><tr><td colspan="6" style="text-align:center"><a class="more" onclick="stkAll=true;renderStock()">Show all ${total} items</a></td></tr></tfoot>`:''}`;
}

// ── Lost sales ── one formula: (ordered − shipped) × unit price, per delivery line (pipeline: make_lost)
const LOST_WHY={
  out:{short:'out of stock',label:'Out of stock',col:'var(--bad)',act:'Buy more, chase the supplier'},
  short:{short:'short stock',label:'Not enough stock',col:'var(--org)',act:'Order larger quantities'},
  avail:{short:'stock was OK',label:'Stock was available',col:'var(--pur)',act:'Check allocation, picking, delivery'},
  unknown:{short:'unlisted item',label:'Not in stock list',col:'var(--txt3)',act:'Check the item code mapping'}};
let lostReason='all';
const esc=s=>String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;');
function getLost(){
  const out=[];
  (activeDate==='ALL'?RAW.dates:[activeDate]).forEach(d=>{
    const dd=((RAW.months[d.slice(0,7)]||{}).delivery_by_date||{})[d];
    ((dd&&dd.lost)||[]).forEach(l=>{if(company==='ALL'||l.co===company)out.push({...l,date:d});});
  });
  return out;
}
function setLostReason(k){lostReason=lostReason===k?'all':k;renderLost();}
function lostBars(id,rows){
  const mx=rows.length?rows[0][1]:1;
  document.getElementById(id).innerHTML=rows.length?rows.map(([k,v,n])=>`<div style="display:grid;grid-template-columns:minmax(0,1.7fr) 1fr 74px;gap:10px;align-items:center;padding:5px 0;font-size:.72rem"><span title="${esc(k)} · ${n} lines" style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${esc(k)}</span><span style="height:6px;border-radius:3px;background:var(--bg)"><span style="display:block;height:100%;width:${Math.max(3,v/mx*100)}%;border-radius:3px;background:var(--bad)"></span></span><span style="font-weight:700;text-align:right">${fmtRp(v)}</span></div>`).join(''):'<div style="padding:14px 0;color:var(--txt3);font-size:.74rem">Nothing lost</div>';
}
// Items that keep running out: days at zero stock (stock snapshots) vs the orders lost while out/short
function renderRepeatOut(all,dates){
  const sbd=d=>((RAW.months[d.slice(0,7)]||{}).stock_by_date||{})[d]||{};
  const outDays={};
  dates.forEach(d=>{const sd=sbd(d);['MKU','MKS'].forEach(co=>{if(company!=='ALL'&&company!==co)return;
    (sd[co]||[]).forEach(s=>{if(s.st==='out')(outDays[s.code]=outDays[s.code]||new Set()).add(d);});});});
  const now=(((RAW.months[RAW.latest.slice(0,7)]||{}).stock_by_date||{})[RAW.latest]||{});
  const byName={};['MKU_full','MKS_full'].forEach(k=>(now[k]||[]).forEach(s=>{byName[s.name.toLowerCase()]=s.code;}));
  const g={};
  all.filter(l=>l.reason==='out'||l.reason==='short').forEach(l=>{const cd=l.code||byName[l.product.toLowerCase()]||'',k=cd||l.product,x=g[k]||(g[k]={name:l.product,code:cd,rp:0,n:0,cust:new Set(),days:new Set()});
    x.rp+=l.lost;x.n++;x.cust.add(l.customer);x.days.add(l.date);});
  const cur={};['MKU_full','MKS_full'].forEach(k=>(now[k]||[]).forEach(s=>{const c=cur[s.code]=cur[s.code]||{saldo:0,st:s.st};c.saldo+=s.saldo;if(s.st==='out'||c.st==='ok')c.st=s.st;}));
  const rows=Object.values(g).map(x=>({...x,out:(outDays[x.code]||x.days).size})).filter(x=>x.out>=2||x.days.size>=2).sort((a,b)=>b.rp-a.rp).slice(0,12);
  document.getElementById('repeat-sub').textContent='out on 2+ days · of '+dates.length+' days';
  document.getElementById('tbl-repeat').innerHTML=`<thead><tr><th>Product</th><th class="num">Days out</th><th class="num">Lost orders</th><th class="num">Customers</th><th class="num">Lost</th><th>Now</th></tr></thead><tbody>${rows.map(x=>{
    const c=cur[x.code],nw=!c?'—':c.st==='out'?'<span style="color:var(--bad);font-weight:700">Still out</span>':c.st==='critical'||c.st==='low'?'<span style="color:var(--org);font-weight:700">Low · '+fmtQ(c.saldo)+'</span>':'<span style="color:var(--grn);font-weight:600">In stock · '+fmtQ(c.saldo)+'</span>';
    return `<tr><td style="font-weight:600">${esc(x.name)}</td><td class="num"><strong>${x.out}</strong> / ${dates.length}</td><td class="num">${x.n}</td><td class="num">${x.cust.size}</td><td class="num" style="font-weight:700;color:var(--bad)">${x.rp?fmtRp(x.rp):'—'}</td><td>${nw}</td></tr>`;}).join('')||'<tr><td colspan="6" style="text-align:center;padding:20px;color:var(--txt3)">No item ran out repeatedly</td></tr>'}</tbody>`;
}
function renderLost(){
  const all=getLost(), total=all.reduce((s,l)=>s+l.lost,0);
  const dates=activeDate==='ALL'?RAW.dates:[activeDate];
  const sales=dates.reduce((s,d)=>{const x=getSummary(d)||{};return s+(company==='MKU'?x.mku_rev:company==='MKS'?x.mks_rev:x.rev||0)||0;},0);
  // vs previous month, per day (months have different lengths)
  const ck=(dates[0]||RAW.latest).slice(0,7), pk=Object.keys(RAW.months).sort().filter(k=>k<ck).pop();
  let delta='';
  if(pk){
    const pm=RAW.months[pk],pd=pm.dates.length;
    const pt=pm.dates.reduce((s,d)=>s+(((pm.delivery_by_date[d]||{}).lost||[]).filter(l=>company==='ALL'||l.co===company).reduce((a,l)=>a+l.lost,0)),0);
    if(pt>0&&dates.length){const cur=total/dates.length,prev=pt/pd,ch=Math.round((cur/prev-1)*100);
      delta=`<span style="font-weight:700;color:var(--${ch>0?'bad':'grn'})">${ch>0?'▲':'▼'} ${Math.abs(ch)}%</span> per day vs ${pm.label.split(' ')[0]} (${fmtRp(prev)}/day)`;}
  }
  const incompl=dates.filter(d=>((((RAW.months[d.slice(0,7)]||{}).delivery_by_date||{})[d]||{}).lost_complete)===false).length;
  const noQty=all.filter(l=>l.short==null).length, noPrice=all.filter(l=>l.short&&!l.price).length;
  const note=(incompl||noQty||noPrice)?`<div style="font-size:.66rem;color:var(--txt3);margin-top:8px">Treat earlier totals as a floor: ${incompl?incompl+' day(s) only recorded fully-missed lines (partial shipments weren\'t stored). ':''}${noQty?noQty+' line(s) have no quantity. ':''}${noPrice?noPrice+' line(s) have no known price.':''}</div>`:'';
  document.getElementById('lost-head').innerHTML=`<div class="card" style="margin-bottom:14px"><div style="display:flex;gap:28px;align-items:flex-end;flex-wrap:wrap">
    <div><div class="kpi-label">Lost sales · ${activeDate==='ALL'?(RAW.months[ck]||{}).label||'':fmtD(activeDate)}</div><div class="kpi-value bad" style="font-size:2rem">${fmtRp(total)}</div></div>
    <div style="font-size:.78rem;line-height:1.6;color:var(--txt2)"><strong>${sales>0?(total/sales*100).toFixed(1)+'%':'—'}</strong> of sales · <strong>${all.length}</strong> lines · <strong>${new Set(all.map(l=>l.customer)).size}</strong> customers<br>${delta}</div></div>${note}</div>`;

  const byWhy={};all.forEach(l=>{const w=byWhy[l.reason]||(byWhy[l.reason]={rp:0,n:0});w.rp+=l.lost;w.n++;});
  document.getElementById('lost-why').innerHTML=Object.keys(LOST_WHY).filter(k=>byWhy[k]).map(k=>{const w=byWhy[k],c=LOST_WHY[k],on=lostReason===k;
    return `<div onclick="setLostReason('${k}')" style="cursor:pointer;padding:10px 12px;margin-bottom:8px;border-radius:10px;border:1px solid ${on?c.col:'var(--border)'};background:${on?'var(--bg)':'var(--white)'}">
      <div style="display:flex;justify-content:space-between;gap:10px;font-size:.76rem"><span><span style="display:inline-block;width:9px;height:9px;border-radius:50%;background:${c.col};margin-right:7px"></span><strong>${c.label}</strong></span><span><strong>${fmtRp(w.rp)}</strong> · ${pct(w.rp,total)}% · ${w.n} lines</span></div>
      <div style="height:5px;border-radius:3px;background:var(--bg);margin:7px 0 5px"><div style="height:100%;width:${pct(w.rp,total)}%;border-radius:3px;background:${c.col}"></div></div>
      <div style="font-size:.65rem;color:var(--txt3)">${c.act}</div></div>`;}).join('')||'<div style="padding:14px 0;color:var(--txt3);font-size:.74rem">No lost lines in this period</div>';

  if(charts.lost)charts.lost.destroy();
  charts.lost=new Chart(document.getElementById('ch-lost'),{type:'bar',
    data:{labels:dates.map(fmtD),datasets:Object.keys(LOST_WHY).map(k=>({label:LOST_WHY[k].label,backgroundColor:getComputedStyle(document.documentElement).getPropertyValue(LOST_WHY[k].col.slice(4,-1)).trim()||'#999',
      data:dates.map(d=>all.filter(l=>l.date===d&&l.reason===k).reduce((s,l)=>s+l.lost,0)/1e6),borderRadius:2}))},
    options:{responsive:true,maintainAspectRatio:false,scales:{x:{stacked:true,grid:{display:false}},y:{stacked:true,ticks:{callback:v=>v+'M'}}},
      plugins:{legend:{position:'bottom',labels:{boxWidth:10,font:{size:10}}},tooltip:{callbacks:{label:c=>c.dataset.label+': Rp '+c.parsed.y.toFixed(1)+'M'}}}}});

  renderRepeatOut(all,dates);
  const L=lostReason==='all'?all:all.filter(l=>l.reason===lostReason);
  const grp=f=>{const m={};L.forEach(l=>{const k=f(l)||'—',g=m[k]||(m[k]=[k,0,0]);g[1]+=l.lost;g[2]++;});return Object.values(m).sort((a,b)=>b[1]-a[1]).slice(0,8);};
  lostBars('lost-prod',grp(l=>l.product));lostBars('lost-area',grp(l=>l.area.replace(/\s+/g,' ')));
  lostBars('lost-rep',grp(l=>l.sales));lostBars('lost-cust',grp(l=>l.customer));

  const rows=[...L].sort((a,b)=>b.lost-a.lost||b.date.localeCompare(a.date));
  document.getElementById('lost-count').textContent=(lostReason==='all'?'':LOST_WHY[lostReason].label+' · ')+rows.length+' lines'+(rows.length>300?' (top 300)':'');
  document.getElementById('tbl-lost').innerHTML=`<thead><tr><th>Date</th><th>Co</th><th>Customer</th><th>Product</th><th class="num">Ordered</th><th class="num">Shipped</th><th class="num">Lost</th><th>Why</th></tr></thead><tbody>${rows.slice(0,300).map(l=>`<tr><td>${fmtD(l.date)}</td><td>${l.co}</td><td style="font-weight:600">${esc(l.customer)}</td><td>${esc(l.product)}</td><td class="num">${l.qty_so==null?'—':fmtQ(l.qty_so)} ${esc(l.unit)}</td><td class="num">${fmtQ(l.qty_bs)}</td><td class="num" style="font-weight:700;color:var(--bad)">${l.lost?fmtRp(l.lost):'—'}</td><td><span style="color:${LOST_WHY[l.reason].col};font-weight:600">${LOST_WHY[l.reason].short}</span></td></tr>`).join('')||'<tr><td colspan="8" style="text-align:center;padding:20px;color:var(--txt3)">Nothing lost</td></tr>'}</tbody>`;
}

function tog(id){document.getElementById(id).classList.toggle('open');}
function toggleDL(){const isOpen=document.querySelector('.dl-wrap.open')!==null;document.querySelectorAll('.dl-wrap,.date-dd-wrap').forEach(w=>w.classList.remove('open'));if(!isOpen)document.querySelectorAll('.dl-wrap').forEach(w=>w.classList.add('open'));}
document.addEventListener('click',e=>{if(!e.target.closest('.dl-wrap')&&!e.target.closest('.date-dd-wrap')){document.querySelectorAll('.dl-wrap').forEach(w=>w.classList.remove('open'));document.querySelectorAll('.date-dd-wrap').forEach(w=>w.classList.remove('open'));}});

function dlExcel(){
  if(typeof XLSX==='undefined'){alert('Excel library not loaded. Please refresh the page.');return;}
  const mon=RAW.month||'April 2026';
  const wb=XLSX.utils.book_new();
  const addSheet=(name,headers,rows)=>{
    const ws=XLSX.utils.aoa_to_sheet([headers,...rows]);
    const cols=headers.map((h,ci)=>({wch:Math.min(Math.max(h.length,...rows.map(r=>String(r[ci]||'').length))+2,45)}));
    ws['!cols']=cols;
    ws['!freeze']={xSplit:0,ySplit:1};
    XLSX.utils.book_append_sheet(wb,ws,name);
  };
  // Sheet 1: Sales Orders
  const soRows=getSO();
  addSheet('Sales Orders',
    ['Date','No SO','Division','Customer','Sales Rep','Product','SO Qty','Unit','FJ Qty','Revenue (Rp)','Type','Status'],
    soRows.map(r=>[r.date,r.no_so,r.division,r.customer,r.sales,getProdName(r.product),r.so_pcs,r.unit,r.fj_pcs,Math.round(r.revenue),r.type,r.status])
  );
  // Sheet 2: Delivery
  const delRows=getDel();
  addSheet('Delivery',
    ['Date','Division','Area','Customer','Sales Rep','Product','Qty','Unit','Status'],
    delRows.map(r=>[r.date||RAW.latest,r.co||'',r.area||'',r.customer||'',r.sales||'',getProdName(r.product),r.qty_bs||0,r.unit||'',r.ket||''])
  );
  // Sheet 3: Stock
  const stk=getStk();
  addSheet('Stock',
    ['Division','Code','Product','Unit','Stock Qty','Avg/Month','Buffer Days','Status'],
    stk.map(s=>[s.co,s.code||s.c||'',s.name||s.n||'',s.unit||s.u||'',s.saldo||s.s||0,Math.round(s.avg3m||s.a||0),(s.buf||s.bf||0)>0?parseFloat((s.buf||s.bf||0).toFixed(1)):0,s.st.toUpperCase()])
  );
  XLSX.writeFile(wb,'MKU_MKS_Data_'+mon.replace(' ','_')+'.xlsx');
  document.querySelectorAll('.dl-wrap').forEach(w=>w.classList.remove('open'));
}

function dlPDF(){
  const mon=RAW.month||'April 2026';
  const agg=getAggSummary();
  const{targets:T,area_targets:areas,nestle_areas:nestleA}=getTgt();
  const tot_t=Object.values(T).reduce((s,t)=>s+t.target,0);
  const tot_a=Object.values(T).reduce((s,t)=>s+t.achievement,0);
  const tp=pct(tot_a,tot_t);
  const lastDate=activeDate==='ALL'?RAW.latest:activeDate;
  const[_ty2,_tm2,_td2]=lastDate.split('-').map(Number);
  const dayNum=_td2;
  const daysInMonth=new Date(_ty2,_tm2,0).getDate();
  const timePct=Math.round(dayNum/daysInMonth*100);
  const top5=Object.entries(agg.rep_rev).sort((a,b)=>b[1]-a[1]).slice(0,5);
  const dateLabel=activeDate==='ALL'?'All Days':fmtD(activeDate);
  const colP=p=>p>=timePct?'#059669':p>=(timePct*0.75)?'#d97706':'#dc2626';
  const divMapPdf={};RAW.so.forEach(r=>{divMapPdf[r.sales]=r.division;});
  const htmlStr=`<!DOCTYPE html><html><head><meta charset="UTF-8"><title>${mon} Report</title>
<link href="https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;600;700;800&display=swap" rel="stylesheet">
<style>*{box-sizing:border-box;margin:0;padding:0;}body{font-family:'Plus Jakarta Sans',sans-serif;padding:28px 32px;font-size:11px;color:#1a2035;background:#fff;}.hdr{display:flex;justify-content:space-between;align-items:flex-end;margin-bottom:18px;padding-bottom:14px;border-bottom:3px solid #1a2035;}.ht{font-size:1.4rem;font-weight:800;}.mku{color:#dc2626;}.mks{color:#2563eb;}.badge-date{background:#eff4ff;color:#2563eb;font-size:.6rem;font-weight:700;padding:3px 8px;border-radius:4px;margin-top:6px;display:inline-block;}.section-title{font-size:.7rem;font-weight:800;text-transform:uppercase;letter-spacing:.06em;color:#8a93b0;margin:14px 0 7px;padding-bottom:5px;border-bottom:1px solid #e4e8ef;}.kpis{display:grid;grid-template-columns:repeat(4,1fr);gap:8px;margin-bottom:4px;}.kpi{border:1px solid #e4e8ef;border-radius:8px;padding:10px 12px;border-left:3px solid;}.kl{font-size:.55rem;font-weight:700;color:#8a93b0;text-transform:uppercase;letter-spacing:.05em;margin-bottom:3px;}.kv{font-size:1.05rem;font-weight:800;}.tgt-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:8px;margin-bottom:4px;}.tgt{border:1px solid #e4e8ef;border-radius:8px;padding:10px 12px;}.tn{font-size:.63rem;font-weight:700;margin-bottom:4px;}.tp{font-size:1.1rem;font-weight:800;margin-bottom:2px;}.pb{background:#e4e8ef;border-radius:99px;height:5px;overflow:hidden;margin-bottom:3px;}.pbf{height:5px;border-radius:99px;}.psub{font-size:.57rem;color:#8a93b0;}.grand{background:linear-gradient(135deg,#eff4ff,#dce8ff);border:1px solid #c7d8fc;border-radius:8px;padding:12px 16px;margin-bottom:10px;display:flex;align-items:center;justify-content:space-between;}.grand-pct{font-size:2rem;font-weight:800;color:#1a2035;}table{width:100%;border-collapse:collapse;font-size:.67rem;margin-bottom:10px;}th{background:#f4f6f9;padding:6px 8px;text-align:left;font-size:.55rem;font-weight:700;color:#8a93b0;text-transform:uppercase;border-bottom:1px solid #e4e8ef;}td{padding:5px 8px;border-bottom:1px solid #f4f6f9;vertical-align:middle;}td.r{text-align:right;}.pbar{background:#e4e8ef;border-radius:99px;height:4px;width:70px;display:inline-block;vertical-align:middle;overflow:hidden;}.pbar-f{height:4px;border-radius:99px;}.badge{display:inline-block;font-size:.55rem;font-weight:700;padding:2px 6px;border-radius:3px;}tfoot td{font-weight:700;background:#f8f9fd;border-top:2px solid #e4e8ef;}.ftr{margin-top:16px;padding-top:10px;border-top:1px solid #e4e8ef;display:flex;justify-content:space-between;font-size:.57rem;color:#8a93b0;}@media print{body{padding:14px 18px;}@page{margin:1cm;size:A4;}}</style></head><body>
<div class="hdr"><div><div class="ht"><span class="mku">MKU</span> &amp; <span class="mks">MKS</span> — ${mon} Report</div><div class="badge-date">📅 ${dateLabel} · Generated ${new Date().toLocaleDateString('id-ID')}</div></div><div style="font-size:.63rem;color:#8a93b0;text-align:right">Area Manager Dashboard<br><strong style="color:#1a2035">Confidential</strong></div></div>
<div class="section-title">📊 Key Performance Indicators</div>
<div class="kpis">
  <div class="kpi" style="border-left-color:#2563eb"><div class="kl">Total Revenue</div><div class="kv" style="color:#2563eb">${fmtRp(agg.rev)}</div><div style="font-size:.58rem;color:#8a93b0;margin-top:2px">${agg.cnt} orders · ${agg.cust_cnt} customers</div></div>
  <div class="kpi" style="border-left-color:#059669"><div class="kl">Monthly Target</div><div class="kv" style="color:${colP(tp)}">${tp}%</div><div style="font-size:.58rem;color:#8a93b0;margin-top:2px">${fmtRp(tot_a)} / ${fmtRp(tot_t)}</div></div>
  <div class="kpi" style="border-left-color:#7c3aed"><div class="kl">Nestlé Target</div><div class="kv" style="color:${colP(pct(T.NESTLE?.achievement||0,T.NESTLE?.target||1))}">${pct(T.NESTLE?.achievement||0,T.NESTLE?.target||1)}%</div><div style="font-size:.58rem;color:#8a93b0;margin-top:2px">${fmtRp(T.NESTLE?.achievement||0)} / ${fmtRp(T.NESTLE?.target||0)}</div></div>
  <div class="kpi" style="border-left-color:#d97706"><div class="kl">Time Elapsed</div><div class="kv" style="color:#d97706">${timePct}%</div><div style="font-size:.58rem;color:#8a93b0;margin-top:2px">Day ${dayNum} of ${daysInMonth} · on-track ≥${timePct}%</div></div>
</div>
<div class="section-title">🎯 Target vs Achievement</div>
<div class="grand"><div><div style="font-size:.6rem;font-weight:700;color:#2563eb;text-transform:uppercase;margin-bottom:4px">🎯 Grand Total (Food + Bev + Bakery + Nestlé)</div><div style="font-size:.68rem;color:#4a5472">${fmtRp(tot_a)} achieved of ${fmtRp(tot_t)} target</div></div><div class="grand-pct">${tp}%</div></div>
<div class="tgt-grid">${Object.entries(T).map(([c,t])=>{const p=pct(t.achievement,t.target),col=colP(p);return`<div class="tgt"><div class="tn">${{FOOD:'🍽️ FOOD',BEVERAGE:'🥤 BEVERAGE',BAKERY:'🥐 BAKERY',NESTLE:'☕ NESTLÉ'}[c]||c}</div><div class="tp" style="color:${col}">${p}%</div><div class="pb"><div class="pbf" style="width:${Math.min(p,100)}%;background:${col}"></div></div><div class="psub">${fmtRp(t.achievement)} / ${fmtRp(t.target)}</div></div>`;}).join('')}</div>
<div class="section-title">📍 Area Performance Detail</div>
<table><thead><tr><th>Area</th><th>Sales Rep</th><th class="r">Food Ach</th><th class="r">Bev Ach</th><th class="r">Bakery Ach</th><th class="r">Target</th><th class="r">Achieved</th><th>Progress (≥${timePct}%)</th></tr></thead>
<tbody>${(areas||[]).map(a=>{const p=a.pct,col=colP(p),bkA=a.bakery_ach||0,bkT=a.bakery_target||0;
  const isNurisSanur=a.area.includes('NAUGHTY NURIS')&&a.area.includes('SANUR');
  const isNurisSeminyak=a.area.includes('NAUGHTY NURIS')&&a.area.includes('SEMINYAK');
  const salesBadge=isNurisSanur?`<span class="badge" style="background:#f5f3ff;color:#7c3aed;font-weight:700">${a.sales}</span>`:
                   isNurisSeminyak?`<span class="badge" style="background:#fffbeb;color:#d97706;font-weight:700">${a.sales}</span>`:
                   `<span style="color:#8a93b0;font-size:.61rem">${a.sales}</span>`;
  const areaLabel=isNurisSanur?`<span style="color:#7c3aed;font-weight:700">${a.area}</span>`:
                  isNurisSeminyak?`<span style="color:#d97706;font-weight:700">${a.area}</span>`:
                  a.area;
  return`<tr><td style="font-weight:600;font-size:.65rem">${areaLabel}</td><td>${salesBadge}</td><td class="r">${fmtRp(a.food_ach)}</td><td class="r">${fmtRp(a.bev_ach)}</td><td class="r">${fmtRp(bkA)}</td><td class="r" style="color:#8a93b0">${fmtRp(a.food_target+a.bev_target+bkT)}</td><td class="r" style="font-weight:700">${fmtRp(a.food_ach+a.bev_ach+bkA)}</td><td><div style="display:flex;align-items:center;gap:5px"><div class="pbar"><div class="pbar-f" style="width:${Math.min(p,100)}%;background:${col}"></div></div><span style="font-weight:700;color:${col}">${p}%</span></div></td></tr>`;}).join('')}</tbody>
<tfoot><tr><td colspan="2">GRAND TOTAL</td><td class="r" style="color:#2563eb">${fmtRp((areas||[]).reduce((s,a)=>s+a.food_ach,0))}</td><td class="r" style="color:#059669">${fmtRp((areas||[]).reduce((s,a)=>s+a.bev_ach,0))}</td><td class="r" style="color:#d97706">${fmtRp((areas||[]).reduce((s,a)=>s+(a.bakery_ach||0),0))}</td><td class="r">${fmtRp((areas||[]).reduce((s,a)=>s+a.food_target+a.bev_target+(a.bakery_target||0),0))}</td><td class="r">${fmtRp((areas||[]).reduce((s,a)=>s+a.food_ach+a.bev_ach+(a.bakery_ach||0),0))}</td><td><span style="font-weight:700;color:${colP(tp)}">${tp}%</span></td></tr></tfoot></table>
<div class="section-title">☕ Nestlé Channel Detail</div>
<table><thead><tr><th>Channel</th><th>Sales Rep</th><th class="r">Target</th><th class="r">Achievement</th><th>Progress</th></tr></thead>
<tbody>${(nestleA||[]).map(n=>{const p=pct(n.achievement,n.target),col=colP(p);return`<tr><td style="font-weight:600">${n.area}</td><td style="color:#8a93b0;font-size:.61rem">${n.sales||'—'}</td><td class="r" style="color:#8a93b0">${fmtRp(n.target)}</td><td class="r" style="font-weight:700">${fmtRp(n.achievement)}</td><td><div style="display:flex;align-items:center;gap:5px"><div class="pbar"><div class="pbar-f" style="width:${Math.min(p,100)}%;background:${col}"></div></div><span style="font-weight:700;color:${col}">${p}%</span></div></td></tr>`;}).join('')}</tbody>
<tfoot><tr><td colspan="2">GRAND TOTAL</td><td class="r">${fmtRp((nestleA||[]).reduce((s,n)=>s+n.target,0))}</td><td class="r">${fmtRp((nestleA||[]).reduce((s,n)=>s+n.achievement,0))}</td><td><span style="font-weight:700;color:${colP(pct((nestleA||[]).reduce((s,n)=>s+n.achievement,0),(nestleA||[]).reduce((s,n)=>s+n.target,0)))}">${pct((nestleA||[]).reduce((s,n)=>s+n.achievement,0),(nestleA||[]).reduce((s,n)=>s+n.target,0))}%</span></td></tr></tfoot></table>
<div class="section-title">👥 Top Sales Reps</div>
<table><thead><tr><th>#</th><th>Rep</th><th>Division</th><th class="r">Revenue</th></tr></thead>
<tbody>${top5.map(([n,rv],i)=>{const div=divMapPdf[n]||'—';return`<tr><td style="font-weight:800;color:#8a93b0">${i===0?'🥇':i===1?'🥈':i===2?'🥉':i+1}</td><td style="font-weight:700">${n}</td><td><span class="badge" style="background:${div==='MKU Bali'?'#fef2f2':'#eff4ff'};color:${div==='MKU Bali'?'#dc2626':'#2563eb'}">${div==='MKU Bali'?'MKU':div==='MKS Bali'?'MKS':'—'}</span></td><td class="r" style="font-weight:700;color:#2563eb">${fmtRp(rv)}</td></tr>`;}).join('')}</tbody></table>
<div class="ftr"><span>MKU &amp; MKS Area Dashboard</span><span>${mon} · ${dateLabel}</span><span>Internal Use Only · Confidential</span></div>
</body></html>`;
  const w=window.open('','_blank');
  if(!w){alert('Please allow popups for this site to open the print report.');return;}
  w.document.write(htmlStr);
  w.document.close();
  setTimeout(()=>w.print(),800);
  document.querySelectorAll('.dl-wrap').forEach(w=>w.classList.remove('open'));
}

// ── customers.js loader ───────────────────────────────────────────────────────
let _CUST=null;
function loadCustomers(cb){
  if(_CUST){cb();return;}
  const s=document.createElement('script');
  s.src='customers.js';
  s.onload=function(){_CUST=window.CUSTOMERS||null;cb();};
  s.onerror=function(){console.warn('customers.js not loaded');cb();};
  document.body.appendChild(s);
}

// ── Month-on-Month ────────────────────────────────────────────────────────────
const _MONTHS=['January','February','March','April','May','June','July','August','September','October','November','December'];
// one month's {t:target, a:actual}: published daily figures if that month has them, else the monthly totals
function monthTot(k){
  const tbd=(RAW.months[k]||{}).targets_by_date;
  const src=tbd?tbd[Object.keys(tbd).sort().pop()]?.targets:(RAW.monthly||{})[k];
  const v=Object.values(src||{});
  return{t:v.reduce((s,x)=>s+(x.target||0),0),a:v.reduce((s,x)=>s+(x.achievement||0),0)};
}
// newest day with data (RAW.latest follows the month dropdown, so it can't be used here)
function newestDay(){const m=RAW.months[Object.keys(RAW.months).sort().pop()];return[...(m.dates||[])].sort().pop()||RAW.latest;}
// year to date: months with sales; growth compares finished months only with the same months last year
function ytd(y){
  const last=newestDay(),partial=+last.slice(8)<new Date(+last.slice(0,4),+last.slice(5,7),0).getDate();
  let t=0,a=0,full=0,cmpA=0,cmpP=0,end=-1;
  _MONTHS.forEach((_,i)=>{
    const mm=String(i+1).padStart(2,'0'),k=y+'-'+mm,c=monthTot(k);full+=c.t;
    if(!c.a)return;t+=c.t;a+=c.a;end=i;
    const p=monthTot((y-1)+'-'+mm);
    if(p.a&&!(partial&&k===last.slice(0,7))){cmpA+=c.a;cmpP+=p.a;}
  });
  const range=end<0?'':end===0?'Jan':'Jan–'+_MONTHS[end].slice(0,3);
  return{t,a,full,range,yoy:cmpP?growthArr(cmpA,cmpP):''};
}
function renderMonths(sel){
  const el=document.getElementById('month-view');
  if(!el)return;
  const last=newestDay();
  const years=[...new Set([...Object.keys(RAW.months),...Object.keys(RAW.monthly||{}).filter(k=>monthTot(k).a)].map(k=>+k.slice(0,4)))].sort();
  const y=sel||years[years.length-1],hasPrev=years.includes(y-1);
  const partial=+last.slice(8)<new Date(+last.slice(0,4),+last.slice(5,7),0).getDate();
  const badge=(a,t)=>{if(!a||!t)return'—';const p=pct(a,t),c=p>=100?['grn','grn']:p>=80?['org','org']:['red','bad'];return`<span class="badge b-${c[0]}">${p}%</span><div class="pb" style="margin-top:4px"><div class="pb-fill" style="width:${Math.min(p,100)}%;background:var(--${c[1]})"></div></div>`;};
  let prev=0;
  const rows=_MONTHS.map((name,i)=>{
    const mm=String(i+1).padStart(2,'0'),k=y+'-'+mm,{t,a}=monthTot(k);
    const soFar=partial&&k===last.slice(0,7);
    const vs=!soFar&&a&&growthArr(a,hasPrev?monthTot((y-1)+'-'+mm).a:prev)||'—';
    prev=a;
    return`<tr><td>${name}${soFar?' (so far)':''}</td><td class="num">${t?fmtRp(t):'—'}</td><td class="num">${a?fmtRp(a):'—'}</td><td>${badge(a,t)}</td><td class="num m-hide">${vs}</td></tr>`;
  }).join('');
  const u=ytd(y);
  const tabs=years.length>1?years.map(v=>`<button class="date-dd-btn" style="${v===y?'border-color:var(--mks);color:var(--mks)':''}" onclick="renderMonths(${v})">${v}</button>`).join(''):`<span class="card-sub">${y}</span>`;
  el.innerHTML=`<div class="card" style="margin-bottom:14px"><div class="card-hdr"><div class="card-title"><div class="ci mks">📅</div>Year-To-Date</div><div style="display:flex;gap:6px">${tabs}</div></div><div class="tbl-wrap"><table class="tbl"><thead><tr><th>Month</th><th class="num">Target</th><th class="num">Actual</th><th>Achievement</th><th class="num m-hide">vs ${hasPrev?y-1:'previous month'}</th></tr></thead><tbody>${rows}</tbody><tfoot><tr><td>YTD ${u.range}</td><td class="num">${fmtRp(u.t)}</td><td class="num">${fmtRp(u.a)}</td><td>${badge(u.a,u.t)}</td><td class="num m-hide">${u.yoy}</td></tr>${u.full>u.t?`<tr><td>Full year ${y}</td><td class="num">${fmtRp(u.full)}</td><td class="num">${fmtRp(u.a)}</td><td>${badge(u.a,u.full)}</td><td class="m-hide"></td></tr>`:''}</tfoot></table></div><div style="font-size:.63rem;color:var(--txt3);margin-top:8px">Before tax. Excludes Balian, Management Bali and Sales Retail.${y===2026?' Jan–Mar calculated from the yearly sales file; other months from Data Pencapaian.':''}</div></div>`;
}

function renderMonthOnly(k){
  const src={...RAW.monthly[k]};
  // some months have no separate Bakery target (it sits inside Food): show them together
  if(src.BAKERY&&!src.BAKERY.target){src['FOOD & BAKERY']={target:src.FOOD.target,achievement:src.FOOD.achievement+src.BAKERY.achievement};delete src.FOOD;delete src.BAKERY;}
  const v=Object.values(src),sum=f=>v.reduce((s,x)=>s+x[f],0);
  const row=(name,x,tag)=>`<tr><${tag}>${name}</${tag}><td class="num">${fmtRp(x.target)}</td><td class="num">${fmtRp(x.achievement)}</td><td class="num"><strong>${pct(x.achievement,x.target)}%</strong></td></tr>`;
  document.getElementById('month-only').innerHTML=`<div class="card"><div class="card-hdr"><div class="card-title"><div class="ci mks">📅</div>${new Date(k+'-01T00:00:00').toLocaleString('en-US',{month:'long',year:'numeric'})}</div><span class="card-sub">Monthly totals</span></div><div class="tbl-wrap"><table class="tbl"><thead><tr><th>Category</th><th class="num">Target</th><th class="num">Actual</th><th class="num">Achieved</th></tr></thead><tbody>${Object.keys(src).map(c=>row(c.toLowerCase().replace(/\b\w/g,x=>x.toUpperCase()),src[c],'td')).join('')}</tbody><tfoot>${row('Total',{target:sum('target'),achievement:sum('achievement')},'td')}</tfoot></table></div><div style="font-size:.63rem;color:var(--txt3);margin-top:8px">No daily orders, delivery or stock for this month. Before tax. Excludes Balian, Management Bali and Sales Retail.</div></div>`;
}

function renderMoM(){
  const momEl=document.getElementById('mom-trend');
  if(!momEl||typeof RAW.months==='undefined')return;
  const monthKeys=Object.keys(RAW.months).sort();
  const curKey=typeof _mk!=='undefined'?_mk:monthKeys[monthKeys.length-1];
  const curIdx=monthKeys.indexOf(curKey);
  if(curIdx<1){momEl.innerHTML='';return;}
  const prevKey=monthKeys[curIdx-1];
  const curMo=RAW.months[curKey]||{},prevMo=RAW.months[prevKey]||{};
  const curDates=curMo.dates||[],prevDates=prevMo.dates||[];
  const curDN=curDates.length?parseInt(curDates[curDates.length-1].split('-')[2]):1;
  const prevDN=prevDates.length?parseInt(prevDates[prevDates.length-1].split('-')[2]):1;
  const curDIM=new Date(parseInt(curKey.split('-')[0]),parseInt(curKey.split('-')[1]),0).getDate();
  // Use pencapaian totals (Food+Bev+Nestle) for MoM — matches management reporting
  const _curLastDate=curDates[curDates.length-1];
  const _prevLastDate=prevDates[prevDates.length-1];
  const _curT=Object.values((curMo.targets_by_date||{})[_curLastDate]?.targets||{});
  const _prevT=Object.values((prevMo.targets_by_date||{})[_prevLastDate]?.targets||{});
  const _curRevTgt=_curT.reduce((s,t)=>s+(t.achievement||0),0);
  const _prevRevTgt=_prevT.reduce((s,t)=>s+(t.achievement||0),0);
  // Fallback to SO summary if pencapaian not available
  const _curRevSO=Object.values(curMo.so_summary||{}).reduce((s,d)=>s+(d.rev||0),0);
  const _prevRevSO=Object.values(prevMo.so_summary||{}).reduce((s,d)=>s+(d.rev||0),0);
  const curRev=_curRevTgt>0?_curRevTgt:_curRevSO;
  const prevRev=_prevRevTgt>0?_prevRevTgt:_prevRevSO;
  const _curMonthStart=curKey+'-01';
  const _prevMonthStart=prevKey+'-01';
  const _curElapsed=_workDays(_curMonthStart,_curLastDate);
  const _prevElapsed=_workDays(_prevMonthStart,_prevLastDate);
  const curRate=_curElapsed>0?curRev/_curElapsed:0;
  const prevRate=_prevElapsed>0?prevRev/_prevElapsed:0;
  const rateChg=prevRate>0?Math.round((curRate-prevRate)/prevRate*100):0;
  const col=rateChg>=0?'var(--grn)':'var(--bad)';
  const curTgt=Object.values((curMo.targets_by_date||{})[curDates[curDates.length-1]]?.targets||{}).reduce((s,t)=>s+(t.target||0),0)||0;
  const _projY=parseInt(curKey.split('-')[0]),_projM=parseInt(curKey.split('-')[1]);
  const _monthStart=curKey+'-01';
  const _projEnd=new Date(_projY,_projM,0).toISOString().slice(0,10);
  const _projStart=curKey+'-'+String(curDN+1).padStart(2,'0');
  const _elapsedWork=_workDays(_monthStart,curDates[curDates.length-1]);
  const daysLeft=curDN<curDIM?_workDays(_projStart,_projEnd):0;
  const curRateWork=_elapsedWork>0?curRev/_elapsedWork:0;
  const projRev=curRev+(curRateWork*daysLeft);
  const reqPace=curTgt>0&&daysLeft>0?Math.round((curTgt-curRev)/daysLeft):0;
  const projPct=curTgt>0?Math.round(projRev/curTgt*100):0;
  const projCol=projPct>=100?'var(--grn)':projPct>=80?'var(--org)':'var(--bad)';
  momEl.innerHTML=`<div class="card" style="margin-bottom:14px"><div class="card-hdr"><div class="card-title"><div class="ci mks">📈</div>Month-on-Month Run Rate</div><span class="card-sub">${prevMo.label||prevKey} → ${curMo.label||curKey}</span></div><div class="cols4"><div style="text-align:center;padding:12px;background:var(--bg);border-radius:10px"><div style="font-size:.6rem;font-weight:700;color:var(--txt3);text-transform:uppercase;margin-bottom:6px">${prevMo.label||prevKey}</div><div style="font-size:1rem;font-weight:800">${fmtRp(prevRev)}</div><div style="font-size:.63rem;color:var(--txt3);margin-top:3px">${fmtRp(prevRate)}/day · ${prevDates.length} days</div></div><div style="text-align:center;padding:12px;background:var(--bg);border-radius:10px"><div style="font-size:.6rem;font-weight:700;color:var(--txt3);text-transform:uppercase;margin-bottom:6px">${curMo.label||curKey} (${curDN} days)</div><div style="font-size:1rem;font-weight:800">${fmtRp(curRev)}</div><div style="font-size:.63rem;color:var(--txt3);margin-top:3px">${fmtRp(curRate)}/day</div></div><div style="text-align:center;padding:12px;background:var(--bg);border-radius:10px"><div style="font-size:.6rem;font-weight:700;color:var(--txt3);text-transform:uppercase;margin-bottom:6px">Run Rate Change</div><div style="font-size:1.4rem;font-weight:800;color:${col}">${rateChg>=0?'▲':'▼'} ${Math.abs(rateChg)}%</div><div style="font-size:.63rem;color:var(--txt3);margin-top:3px">${fmtRp(curRate)}/day vs ${fmtRp(prevRate)}/day</div></div><div style="text-align:center;padding:12px;background:var(--mks-l);border-radius:10px;border:1px solid #99f6e4"><div style="font-size:.6rem;font-weight:700;color:var(--mks);text-transform:uppercase;margin-bottom:6px">Projected Month-End</div><div style="font-size:1.1rem;font-weight:800;color:${projCol}">${fmtRp(projRev)}</div><div style="font-size:.7rem;font-weight:800;color:${projCol};margin-top:2px">${projPct}% of target</div><div style="font-size:.6rem;color:var(--txt3);margin-top:3px">${reqPace>0?'Need '+fmtRp(reqPace)+'/day · ':''} ${daysLeft} days left</div></div></div></div>`;
}

// ── Daily order store (orders.js): order rhythm, credit, price changes ──
let _ORD=null,_ordLoading=false;
function loadOrders(cb){
  if(_ORD){cb();return;}
  const s=document.createElement('script');s.src='orders.js';
  s.onload=function(){_ORD=(typeof ORDERS!=='undefined')?ORDERS:null;cb();};
  s.onerror=function(){console.warn('orders.js not loaded');cb();};
  document.body.appendChild(s);
}
function ensureOrd(redraw){if(!_ORD&&!_ordLoading){_ordLoading=true;loadOrders(redraw);}}
const coFlag=()=>company==='MKU'?'U':company==='MKS'?'S':null;
const median=a=>{const s=[...a].sort((x,y)=>x-y);return s.length?s[Math.floor(s.length/2)]:0;};
// customers that normally order every N working days but have gone quiet for much longer
function habitInfo(){
  if(!_ORD)return null;
  const days=Object.keys(_ORD.days).sort(),last=days.length-1,fl=coFlag(),hist={};
  days.forEach((d,i)=>{const c=_ORD.days[d].c;for(const k in c){if(c[k][0]<=0||(fl&&c[k][3]!==fl))continue;const h=hist[k]||(hist[k]={rep:c[k][2],d:[],r:[]});h.d.push(i);h.r.push(c[k][0]);h.rep=c[k][2];}});
  const out=[];
  for(const [name,h] of Object.entries(hist)){
    if(h.d.length<5)continue;
    const med=Math.max(1,median(h.d.slice(1).map((x,i)=>x-h.d[i]))),since=last-h.d[h.d.length-1];
    if(since>Math.max(2*med,med+4)&&since<=60){
      let s60=0;h.d.forEach((x,i)=>{if(x>last-60)s60+=h.r[i];});
      out.push({name,rep:h.rep,every:med,since,month:s60/60*22,n:h.d.length});
    }
  }
  return out.sort((a,b)=>b.month-a.month);
}
// share of sales on credit terms (Credit vs Cash on the sales order). This is the sale, not the unpaid balance.
function creditInfo(){
  if(!_ORD)return null;
  const fl=coFlag(),ck=RAW.latest.slice(0,7),pk=Object.keys(RAW.months).sort().filter(k=>k<ck).pop(),agg=(mk)=>{let t=0,c=0;const cust={};
    Object.keys(_ORD.days).filter(d=>d.startsWith(mk)).forEach(d=>{const cc=_ORD.days[d].c;for(const k in cc){if(fl&&cc[k][3]!==fl)continue;t+=cc[k][0];c+=cc[k][1];const x=cust[k]||(cust[k]=[0,0,cc[k][2]]);x[0]+=cc[k][0];x[1]+=cc[k][1];}});return{t,c,cust};};
  const cur=agg(ck),prev=pk?agg(pk):null;
  return{cur,prev,ck,pk,top:Object.entries(cur.cust).filter(([,v])=>v[1]>0).sort((a,b)=>b[1][1]-a[1][1]).slice(0,10)};
}
// average selling price: last 5 selling days vs the 15 before (per product)
function priceInfo(full){
  if(!_ORD)return null;
  const ser={};
  Object.keys(_ORD.days).sort().forEach(d=>{const p=_ORD.days[d].p;for(const k in p){if(p[k][1]>0)(ser[k]||(ser[k]={n:p[k][0],s:[]})).s.push([p[k][2]/p[k][1],p[k][2]]);}});
  const out=[];
  for(const [code,x] of Object.entries(ser)){
    if(x.s.length<8)continue;
    const nw=x.s.slice(-5),bf=x.s.slice(-20,-5),a=median(bf.map(v=>v[0])),b=median(nw.map(v=>v[0]));
    const rv=nw.reduce((s,v)=>s+v[1],0);if(a>0&&Math.abs(b/a-1)>=.05&&rv>=3e6)out.push({name:x.n,before:a,now:b,ch:b/a-1,rev:rv});
  }
  const seen=new Set();
  return out.sort((a,b)=>Math.abs(b.ch)*b.rev-Math.abs(a.ch)*a.rev).filter(x=>!seen.has(x.name)&&seen.add(x.name)).slice(0,full?999:10);
}

// ── Business tab ──────────────────────────────────────────────────────────────
const BZ={area:false,lap:false,top:false,view:'habit'};
const titleCase=s=>String(s||'').toLowerCase().replace(/\b\w/g,c=>c.toUpperCase());
function bizCard(title,sub,body,extra){return`<div class="card" style="height:100%"><div class="card-hdr"><div class="card-title">${title}</div><span class="card-sub">${sub||''}</span></div>${body}${extra||''}</div>`;}
function renderBusiness(){
  loadCustomers(function(){
    if(!_CUST)return;
    const months=_CUST.months||[], areas=Object.values(_CUST.areas||{}).sort((a,b)=>b.total-a.total);
    const allC=Object.entries(_CUST.by_rep||{}).flatMap(([rep,r])=>Object.values(r.customers||{}).map(c=>({...c,rep})));
    const latestMon=months[months.length-1];
    const activeNow=allC.filter(c=>(c.monthly[latestMon]||0)>0).length;
    const lp=lapsedInfo(), srt=[...allC].sort((a,b)=>b.total-a.total), gt=srt.reduce((s,c)=>s+c.total,0);
    const n20=Math.max(1,Math.round(srt.length*.2)), p20=gt>0?Math.round(srt.slice(0,n20).reduce((s,c)=>s+c.total,0)/gt*100):0;
    // the current month is partial: project it at the pace of working days so far, so it compares fairly with full months
    const pace=monthPace(RAW.latest), inProg=MONTH_EN[+RAW.latest.slice(5,7)-1]===latestMon, f=inProg&&pace>0?1/pace:1;
    const more=(flag,n,total)=>total>n?`<div style="padding-top:10px"><a class="more" onclick="BZ.${flag}=!BZ.${flag};renderBusiness()">${BZ[flag]?'Show fewer':'Show more'}</a></div>`:'';

    document.getElementById('biz-area').innerHTML=`<p class="lead">${lp?`<span class="bad">${lp.list.length} customers</span> bought in ${lp.prev} but not ${lp.inProgress?'yet ':''}in ${lp.cur} — <b>${fmtRp(lp.total)}</b> to win back. `:''}<b>${p20}%</b> of this year's revenue comes from just ${n20} customers.</p>
      <div class="kpi-strip n4">
        ${kpi('Customers',allC.length.toLocaleString(),'<b>'+activeNow+'</b> ordered in '+latestMon,'c-mks')}
        ${lp?kpi('Not ordered '+(lp.inProgress?'yet ':'')+'in '+lp.cur,lp.list.length.toLocaleString(),'bought in '+lp.prev+' · '+fmtRp(lp.total),'c-org'):''}
        ${kpi('Top 20% of customers',p20+'%','of this year\'s revenue · '+n20+' customers','c-pur')}
        ${kpi('Best area',esc(areas[0]?areas[0].name.replace(/\s+/g,' '):'—'),areas[0]?fmtRp(areas[0].total)+' this year':'','c-grn')}</div>`;

    // customers to call: by order habit (default) or by calendar month
    const elL=document.getElementById('biz-lapsed');
    if(elL){
      const hb=habitInfo(), vw=BZ.view==='habit'&&hb?'habit':'month';
      const tabs=`<div class="seg"><a class="${vw==='habit'?'on':''}" onclick="BZ.view='habit';renderBusiness()">By order habit</a><a class="${vw==='month'?'on':''}" onclick="BZ.view='month';renderBusiness()">By month</a></div>`;
      if(vw==='habit'){
        const L=hb.slice(0,BZ.lap?40:10);
        elL.innerHTML=bizCard('Customers to follow up','quiet much longer than their usual rhythm',tabs+`<table class="tbl"><thead><tr><th>Customer</th><th class="num">Usually every</th><th class="num">Quiet for</th><th class="num">Per month</th></tr></thead><tbody>${L.map(x=>`<tr><td><div style="font-weight:600">${esc(x.name)}</div><div style="font-size:.68rem;color:var(--txt3)">${esc(x.rep)}</div></td><td class="num">${x.every} d</td><td class="num" style="font-weight:700;color:var(--bad)">${x.since} d</td><td class="num" style="font-weight:700">${fmtRp(x.month)}</td></tr>`).join('')||'<tr><td colspan="4" style="padding:16px;color:var(--txt3)">Nobody is overdue</td></tr>'}</tbody></table><div style="font-size:.68rem;color:var(--txt3);padding-top:8px">Days are working days. ${hb.length} customers are overdue; "per month" is their sales over the last 60 working days.</div>`,more('lap',10,hb.length));
      } else elL.innerHTML=lp?bizCard('Customers to follow up','Bought in '+lp.prev+', not '+(lp.inProgress?'yet ':'')+'in '+lp.cur,
        tabs+`<table class="tbl"><thead><tr><th>Customer</th><th class="num">${lp.prev} sales</th></tr></thead><tbody>${lp.list.slice(0,BZ.lap?40:10).map(x=>`<tr><td><div style="font-weight:600">${esc(x.name)}</div><div style="font-size:.68rem;color:var(--txt3)">${esc(x.rep)} · ${esc(x.area)}</div></td><td class="num" style="font-weight:700">${fmtRp(x.prev)}</td></tr>`).join('')}</tbody></table>`,more('lap',10,lp.list.length)):'';
    }

    // credit + price cards (need orders.js)
    const cr=creditInfo(), pr=priceInfo(), elC=document.getElementById('biz-credit'), elPr=document.getElementById('biz-price');
    if(elC)elC.innerHTML=cr?bizCard('Sold on credit',cr.ck+' · credit terms, not unpaid balance',
      `<p style="font-size:.82rem;margin:0 0 10px"><b>${pct(cr.cur.c,cr.cur.t)}%</b> of ${MONTH_EN[+cr.ck.slice(5,7)-1]} sales (${fmtRp(cr.cur.c)}) are on credit${cr.prev?` — ${pct(cr.prev.c,cr.prev.t)}% in ${MONTH_EN[+cr.pk.slice(5,7)-1]}`:''}.</p><table class="tbl"><thead><tr><th>Customer</th><th class="num">On credit</th><th class="num">Of their sales</th></tr></thead><tbody>${cr.top.map(([n,v])=>`<tr><td><div style="font-weight:600">${esc(n)}</div><div style="font-size:.68rem;color:var(--txt3)">${esc(v[2])}</div></td><td class="num" style="font-weight:700">${fmtRp(v[1])}</td><td class="num">${pct(v[1],v[0])}%</td></tr>`).join('')}</tbody></table>`):bizCard('Sold on credit','','<div style="padding:14px 0;color:var(--txt3)">Loading…</div>');
    if(elPr)elPr.innerHTML=pr?bizCard('Price changes','average selling price · last 5 selling days vs the 15 before · over Rp 3M sold',
      `<table class="tbl"><thead><tr><th>Product</th><th class="num">Before</th><th class="num">Now</th><th class="num">Change</th></tr></thead><tbody>${pr.map(x=>`<tr><td style="font-weight:600">${esc(x.name)}</td><td class="num">${fmtRp(x.before)}</td><td class="num">${fmtRp(x.now)}</td><td class="num" style="font-weight:700;color:${x.ch>0?'var(--grn)':'var(--bad)'}">${x.ch>0?'▲':'▼'} ${Math.abs(Math.round(x.ch*100))}%</td></tr>`).join('')||'<tr><td colspan="4" style="padding:16px;color:var(--txt3)">No price moved 5% or more</td></tr>'}</tbody></table><div style="font-size:.68rem;color:var(--txt3);padding-top:8px">A different customer mix can move an average price, so treat large swings as a prompt to check.</div>`):bizCard('Price changes','','<div style="padding:14px 0;color:var(--txt3)">Loading…</div>');
    if(!_ORD)ensureOrd(renderBusiness);

    // where revenue comes from
    const segs=Object.entries(_CUST.segments||{}).sort((a,b)=>b[1].total-a[1].total), st=segs.reduce((s,[,v])=>s+v.total,0), sm=segs[0]?segs[0][1].total:1;
    const elS=document.getElementById('biz-seg');
    if(elS)elS.innerHTML=bizCard('Where revenue comes from','by customer type · this year',
      segs.slice(0,8).map(([n,v])=>`<div style="display:grid;grid-template-columns:minmax(0,1.3fr) 1.4fr 96px;gap:10px;align-items:center;padding:7px 0;font-size:.74rem"><span style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis" title="${v.cust_count} customers">${esc(titleCase(n))}</span><span style="height:7px;border-radius:4px;background:var(--bg)"><span style="display:block;height:100%;width:${Math.max(3,v.total/sm*100)}%;border-radius:4px;background:#14b8a6"></span></span><span style="text-align:right;white-space:nowrap"><strong>${fmtRp(v.total)}</strong> <span style="color:var(--txt3)">${pct(v.total,st)}%</span></span></div>`).join(''));

    // areas
    const cols=months.slice(-2), elA=document.getElementById('biz-areas');
    if(elA){
      const rows=BZ.area?areas:areas.slice(0,10);
      elA.innerHTML=bizCard('Areas','this year\'s biggest first'+(inProg?' · '+latestMon+' is partial, so the trend uses the projected month ('+Math.round(pace*100)+'% of working days done)':''),
        `<div class="tbl-wrap"><table class="tbl"><thead><tr><th>Area</th>${cols.map((m,i)=>`<th class="num">${m.slice(0,3)}${inProg&&i===cols.length-1?' so far':''}</th>`).join('')}${inProg?'<th class="num">Projected</th>':''}<th class="num">vs ${cols.length>1?cols[0].slice(0,3):'—'}</th></tr></thead><tbody>${rows.map(a=>{
          const v=cols.map(m=>a.monthly[m]||0), last=v[v.length-1]*f, prev=v.length>1?v[0]:0, tr=prev>0?Math.round((last-prev)/prev*100):0;
          const col=tr>0?'var(--grn)':tr<0?'var(--bad)':'var(--txt3)';
          return`<tr><td style="font-weight:600">${esc(a.name.replace(/\s+/g,' '))}</td>${v.map(x=>`<td class="num">${fmtRp(x)}</td>`).join('')}${inProg?`<td class="num" style="font-weight:600">${fmtRp(last)}</td>`:''}<td class="num" style="font-weight:700;color:${col}">${tr>0?'▲ '+tr+'%':tr<0?'▼ '+Math.abs(tr)+'%':'—'}</td></tr>`;}).join('')}</tbody></table></div>`,more('area',10,areas.length));
    }

    // top customers
    const elP=document.getElementById('biz-pareto');
    if(elP){
      let cum=0;const top=srt.slice(0,BZ.top?30:10).map(c=>({...c,cum:(cum+=c.total)/gt*100}));
      elP.innerHTML=bizCard('Top customers',n20+' customers ('+Math.round(n20/srt.length*100)+'%) make '+p20+'% of revenue',
        `<div class="tbl-wrap"><table class="tbl"><thead><tr><th>#</th><th>Customer</th><th>Rep</th><th class="num">This year</th><th class="num">Share</th><th class="num">Running total</th></tr></thead><tbody>${top.map((c,i)=>`<tr><td style="color:var(--txt3)">${i+1}</td><td style="font-weight:600">${esc(c.name)}</td><td>${esc(c.rep)}</td><td class="num" style="font-weight:700">${fmtRp(c.total)}</td><td class="num">${(c.total/gt*100).toFixed(1)}%</td><td class="num" style="color:var(--txt3)">${Math.round(c.cum)}%</td></tr>`).join('')}</tbody></table></div>`,more('top',10,30));
    }
    renderCustomerSearch(((document.getElementById('cs-q')||{}).value)||'');
  });
}

function renderCustomerSearch(q){
  const el=document.getElementById('biz-cust');
  if(!el||!_CUST)return;
  if(!document.getElementById('cs-q'))el.innerHTML=`<div class="card"><div class="card-hdr"><div class="card-title">Find a customer</div><span class="card-sub" id="cs-count"></span></div><input id="cs-q" type="search" placeholder="Type a customer or rep name…" oninput="renderCustomerSearch(this.value)" style="width:100%;font:inherit;font-size:.78rem;padding:9px 12px;border:1px solid var(--border);border-radius:8px;margin-bottom:10px"><div class="tbl-wrap" id="cs-res" style="max-height:360px;overflow-y:auto"></div></div>`;
  const res=document.getElementById('cs-res'), cnt=document.getElementById('cs-count'), s=(q||'').trim().toLowerCase();
  if(s.length<2){cnt.textContent='';res.innerHTML='<div style="padding:14px 0;color:var(--txt3);font-size:.76rem">Search to see a customer\'s total, last order and status.</div>';return;}
  const all=Object.entries(_CUST.by_rep||{}).flatMap(([rep,rd])=>Object.values(rd.customers||{}).map(c=>({...c,rep}))).filter(c=>c.name.toLowerCase().includes(s)||c.rep.toLowerCase().includes(s)).sort((a,b)=>b.total-a.total);
  const cur=(_CUST.months||[]).slice(-1)[0], prev=(_CUST.months||[]).slice(-2,-1)[0];
  cnt.textContent=all.length+' found'+(all.length>40?' · top 40':'');
  res.innerHTML=`<table class="tbl"><thead><tr><th>Customer</th><th>Rep</th><th>Segment</th><th class="num">This year</th><th>Last order</th><th>Status</th></tr></thead><tbody>${all.slice(0,40).map(c=>{const a=c.last_month===cur,r=c.last_month===prev,col=a?'var(--grn)':r?'var(--org)':'var(--bad)',bg=a?'var(--grn-l)':r?'var(--org-l)':'var(--bad-l)';return`<tr><td style="font-weight:600">${esc(c.name)}</td><td>${esc(c.rep)}</td><td style="color:var(--txt2)">${esc(titleCase(c.group||'—'))}</td><td class="num" style="font-weight:700">${fmtRp(c.total)}</td><td style="color:var(--txt3)">${c.last_month||'—'}</td><td><span style="font-size:.7rem;font-weight:700;color:${col};background:${bg};padding:2px 8px;border-radius:4px">${a?'Active':r?'Last month':'Inactive'}</span></td></tr>`;}).join('')||'<tr><td colspan="6" style="padding:16px;color:var(--txt3)">No match</td></tr>'}</tbody></table>`;
}

function switchTabBiz(){switchTab('biz');renderBusiness();}
function mobileTabBiz(){mobileTab('biz');renderBusiness();}

renderAll();
renderMoM();
renderMonths();

