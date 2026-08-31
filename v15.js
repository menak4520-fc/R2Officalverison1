/* R2 GAMES V15 - production fixes for rooms, today's news and server-authoritative Ultimate Team. */
(function(){
'use strict';
const $=id=>document.getElementById(id);
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let player={id:'',name:'لاعب R2'};
try{player=JSON.parse(localStorage.getItem('r2_v11_player')||'null')||player}catch{}
const ID=/^\d{16}$/;
function toast(t){if(typeof window.showToast==='function')window.showToast(t);else alert(t)}
async function api(url,opt={}){const r=await fetch(url,{cache:'no-store',headers:{Accept:'application/json','Content-Type':'application/json'},...opt});const text=await r.text();let d;try{d=JSON.parse(text)}catch{throw Error('استجابة السيرفر غير صالحة')};if(!r.ok||d.ok===false)throw Error(d.error||'تعذر تنفيذ الطلب');return d}
function syncPlayer(x){if(!x)return;player={...player,...x};localStorage.setItem('r2_v11_player',JSON.stringify(player));if(window.R2?.state){const st=window.R2.state;Object.assign(st,{xb:Number(x.xb||0),points:Number(x.points||0),coins:Number(x.coins||0),xp:Number(x.xp||0),level:Number(x.level||1),freeDrafts:Number(x.freeDrafts||0)});if(Array.isArray(x.ownedPlayers)){st.team=x.ownedPlayers.slice(0,11);st.bench=x.ownedPlayers.slice(11)}try{window.R2.render()}catch{}}}
async function refreshPlayer(){if(!ID.test(String(player.id||'')))return;try{const d=await api('/api/player/'+encodeURIComponent(player.id));syncPlayer(d.player)}catch{}}
async function openFreeDraft(){
  if(!ID.test(String(player.id||'')))return toast('لم يتم إنشاء Player ID بعد');
  try{
    const d=await api('/api/draft/open-free',{method:'POST',body:JSON.stringify({playerId:player.id})});
    const a=$('r2-action');if(!a)return;
    a.innerHTML='<div class="r2-card"><h3>🎁 Draft مجاني — اختر لاعبًا واحدًا</h3><p>اختر لاعبًا واحدًا فقط لإضافته إلى Ultimate Team.</p>'+(d.choices||[]).map((c,i)=>`<button class="btn" data-r2-free="${i}" style="margin:5px">${esc(c.name)} — ${esc(c.pos)} — ⚡ ${c.rating}</button>`).join('')+'</div>';
    a.querySelectorAll('[data-r2-free]').forEach((b,i)=>b.onclick=async()=>{try{const r=await api('/api/draft/open-free/claim',{method:'POST',body:JSON.stringify({playerId:player.id,draftId:d.draftId,index:i})});syncPlayer(r.player);a.innerHTML='<div class="r2-card">🎉 تمت إضافة <b>'+esc(r.card.name)+'</b> إلى التشكيلة الأساسية إذا كان بها مكان.</div>';toast('تم اختيار اللاعب وإضافته للفريق')}catch(e){toast(e.message)}});
  }catch(e){toast(e.message)}
}
async function paidDraft(n){
  if(!ID.test(String(player.id||'')))return toast('لم يتم إنشاء Player ID بعد');
  try{const d=await api('/api/draft/open-paid',{method:'POST',body:JSON.stringify({playerId:player.id,count:n})});syncPlayer(d.player);const a=$('r2-action');if(a)a.innerHTML='<div class="r2-card"><h3>🎯 Draft</h3>'+d.cards.map(c=>`<div class="r2-player">${esc(c.name)} — ${esc(c.pos)} — ⚡ ${c.rating}</div>`).join('')+'<p>تمت إضافة اللاعبين إلى Ultimate Team بدون تكرار.</p></div>';toast('تم خصم '+d.price+' POINTS وإضافة '+d.count+' لاعب');}catch(e){toast(e.message)}
}
function openDraftMenu(){const a=$('r2-action');if(!a)return;a.innerHTML='<div class="r2-card"><h3>🎯 Draft</h3><button class="btn" data-r2-paid="1">1 لاعب — 2000 POINTS</button><button class="btn" data-r2-paid="5">5 لاعبين — 9750 POINTS</button><button class="btn" data-r2-paid="10">10 لاعبين — 17500 POINTS</button>'+(Number(player.freeDrafts||0)>0?'<button class="btn" data-r2-free-open="1">🎁 افتح الـDraft المجاني</button>':'')+'</div>';a.querySelectorAll('[data-r2-paid]').forEach(b=>b.onclick=()=>paidDraft(Number(b.dataset.r2Paid)));a.querySelector('[data-r2-free-open]')?.addEventListener('click',openFreeDraft)}
async function news(){const e=$('r2-news-list');if(!e)return;e.innerHTML='<div class="r2-card">📰 جاري تحديث أخبار اليوم...</div>';try{const d=await api('/api/news/refresh',{method:'POST',body:'{}'});if(d.items?.length)renderNews(d.items);setTimeout(async()=>{try{const x=await api('/api/news');renderNews(x.items||[])}catch{}},1800)}catch(err){e.innerHTML='<div class="r2-card">⚠️ تعذر تحديث الأخبار الآن. سيتم إعادة المحاولة تلقائيًا.</div>'}}
function renderNews(items){const e=$('r2-news-list');if(!e)return;if(!items?.length){e.innerHTML='<div class="r2-card">لا توجد أخبار حديثة متاحة الآن. حاول التحديث بعد قليل.</div>';return}e.innerHTML=items.slice(0,45).map(x=>`<div class="r2-card" style="margin-bottom:8px"><b>${esc(x.title)}</b><div class="r2-small">${esc(x.source||'R2 NEWS')} — ${esc(x.publishedAt||'')}</div><a href="${esc(x.link||'#')}" target="_blank" rel="noopener" style="color:#ffd700">قراءة الخبر</a></div>`).join('')}
function patch(){
 if(window.R2){window.R2.openDraftMenu=openDraftMenu;window.R2.openDraft=paidDraft;window.R2.openFreeDraft=openFreeDraft;}
 window.loadR2News=news;
 const oldOpen=window.openModal;if(oldOpen&&!oldOpen.__v15){window.openModal=function(id){oldOpen(id);if(id==='newsModal')news();if(id==='ultimateModal')refreshPlayer()};window.openModal.__v15=true}
 refreshPlayer();
}
patch();
})();
