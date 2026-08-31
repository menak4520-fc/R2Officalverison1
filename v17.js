/* R2 GAMES V17 - hard authoritative room/auction + friend quick-match + reward bridge */
(function(){
'use strict';
const $=id=>document.getElementById(id);
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
let player={}; try{player=JSON.parse(localStorage.getItem('r2_v11_player')||'{}')}catch{}
const ID=/^\d{16}$/;
const api=async(url,opt={})=>{const r=await fetch(url,{cache:'no-store',...opt,headers:{Accept:'application/json','Content-Type':'application/json',...(opt.headers||{})}});const t=await r.text();let d;try{d=JSON.parse(t)}catch{throw Error('استجابة السيرفر غير صالحة')};if(!r.ok||d.ok===false)throw Error(d.error||'تعذر الاتصال بالسيرفر');return d};
function toast(x){if(typeof showToast==='function')showToast(x);else alert(x)}
function me(){try{return JSON.parse(localStorage.getItem('r2_v11_player')||'{}')}catch{return {}}}
function code(){return String(window.r2Room?.code||'').toUpperCase()}
function online(){return !!window.r2Socket?.connected}
function waitSocket(timeout=10000){return new Promise((resolve,reject)=>{if(online())return resolve();let done=false;const finish=(ok)=>{if(done)return;done=true;clearTimeout(tm);ok?resolve():reject(Error('السيرفر غير متصل'))};const tm=setTimeout(()=>finish(false),timeout);window.r2Socket?.once('connect',()=>finish(true))})}

/* One deterministic auction sequence supplied by the server. */
let oldAuctionStart=null, oldLoadAuction=null;
function installAuction(){
  if(typeof window.startAuctionGame==='function'&&!oldAuctionStart) oldAuctionStart=window.startAuctionGame;
  if(typeof window.loadAuctionCard==='function'&&!oldLoadAuction) oldLoadAuction=window.loadAuctionCard;
  if(!oldAuctionStart)return false;
  window.startAuctionGame=function(){
    const c=code();
    if(c && window.r2Room?.started && ['auction','five'].includes(window.r2Room.game)){
      const b=Number($('budget-select')?.value||0);
      if(!b)return toast('اختر الميزانية أولًا');
      if(!online())return toast('السيرفر غير متصل');
      window.r2AuctionBudget=b;
      window.r2Socket.emit('auction:setup',{code:c,budget:b},r=>{
        if(!r?.ok)return toast(r?.error||'تعذر بدء المزاد');
        if(r.waiting)toast('⏳ في انتظار اللاعب الثاني ليؤكد نفس إعدادات المزاد');
        if(r.auction)beginAuction(r.auction);
      });
      return;
    }
    return oldAuctionStart.apply(this,arguments);
  };
  window.loadAuctionCard=function(){
    if(code()&&window.__r2Auction?.cards?.length){
      const round=Number(window.auctionRound||0), card=window.__r2Auction.cards[round];
      if(!card)return oldLoadAuction&&oldLoadAuction.apply(this,arguments);
      window.currentCard=card;
      $('card-rating')&&($('card-rating').innerText=card.rating);
      $('card-pos')&&($('card-pos').innerText=card.pos);
      $('card-name')&&($('card-name').innerText=card.name);
      $('card-type')&&($('card-type').innerText=card.type||'');
      $('current-bid')&&($('current-bid').innerText=window.currentBidVal||10);
      return;
    }
    return oldLoadAuction&&oldLoadAuction.apply(this,arguments);
  };
  return true;
}
function beginAuction(a){
  window.__r2Auction=a;
  window.r2AuthoritativeDeck={};
  (a.cards||[]).forEach(c=>{(window.r2AuthoritativeDeck[c.pos] ||= []).push(c)});
  const b=Number(a.budget||window.r2AuctionBudget||$('budget-select')?.value||0);
  if($('budget-select'))$('budget-select').value=String(b);
  if(oldAuctionStart){
    window.__r2StartingAuthoritative=true;
    try{oldAuctionStart.apply(window,[])}finally{window.__r2StartingAuthoritative=false}
  }
  window.__r2AuctionState=a;
  if(typeof window.loadAuctionCard==='function')window.loadAuctionCard();
}
function patchAuctionEvents(){
  if(!window.r2Socket||window.__r2v17Auction)return;
  window.__r2v17Auction=true;
  window.r2Socket.on('auction:start',x=>{if(x?.auction)beginAuction(x.auction)});
  window.r2Socket.on('game:sync',x=>{
    const a=x?.state?.data?.auction;if(!a||!code())return;
    window.__r2AuctionState=a;
    if(typeof a.currentBid==='number'){window.currentBidVal=a.currentBid;$('current-bid')&&($('current-bid').innerText=a.currentBid)}
    const self=me().id, budget=a.budgetByPlayer?.[self];
    if(budget!=null){const p=window.activeTurn===1?'p1-budget':'p2-budget';$(p)&&($(p).innerText=budget)}
    const turnId=x.state.turn;const players=window.r2Room?.players||[];const idx=players.findIndex(p=>p.id===turnId);if(idx>=0){window.activeTurn=idx+1;typeof window.updateTurnDisplay==='function'&&window.updateTurnDisplay()}
  });
}
function patchBids(){
  if(!window.r2Socket||window.__r2v17Bids)return;
  window.__r2v17Bids=true;
  const send=(type,amount)=>{if(!code()||!online())return toast('السيرفر غير متصل');window.r2Socket.emit('game:event',{code:code(),type,data:{amount:Number(amount)}} ,r=>{if(!r?.ok)toast(r?.error||'المزايدة رفضها السيرفر')})};
  window.placeBid=function(amount){
    if(!code()||!window.r2Room?.started)return typeof window.__r2oldPlaceBid==='function'?window.__r2oldPlaceBid(amount):null;
    const next=Number(window.currentBidVal||10)+Number(amount||0);send('auction:bid',next);
  };
  window.submitCustomBid=function(){const v=Number($('custom-bid-input')?.value||0);if(!v)return;send('auction:bid',v)};
  window.surrenderBid=function(){if(code()&&window.r2Room?.started)send('auction:surrender',0)};
}
function patchQuick(){
  window.quickMatch=async function(){
    try{
      const d=await api('/api/friends/'+me().id);const fs=d.friends||[];
      if(!fs.length)return toast('لا يوجد أصدقاء مقبولون');
      const list=fs.map((f,i)=>`${i+1}. ${f.name} (${f.id})`).join('\n');const n=Number(prompt('اختر صديقًا للمباراة:\n'+list));const f=fs[n-1];if(!f)return;
      const g=['auction','five','deal','blind','guess','hidden'];const pick=Number(prompt('اختر اللعبة:\n1 المزاد برو ماكس\n2 الملعب الخماسي\n3 DEAL OR NO DEAL\n4 المزاد الأعمى\n5 تخمين اللاعب\n6 اللاعب الخفي'));const game=g[pick-1];if(!game)return;
      await waitSocket();window.r2Socket.emit('quick:invite',{playerId:me().id,friendId:f.id,game},r=>{if(!r?.ok)toast(r?.error||'فشل إرسال طلب المباراة');else toast('📨 تم إرسال طلب المباراة')});
    }catch(e){toast(e.message)}
  };
  if(window.r2Socket&&!window.__r2v17Quick){window.__r2v17Quick=true;window.r2Socket.on('quick:invite',inv=>{const ok=confirm(`⚡ ${inv.from?.name||'صديقك'} أرسل لك طلب مباراة في ${inv.game}.\nقبول؟`);if(ok)window.r2Socket.emit('quick:accept',{fromId:inv.from.id,playerId:me().id,name:me().name,game:inv.game},r=>{if(!r?.ok)toast(r?.error||'تعذر قبول المباراة')})})}
}
function patchRewards(){
  if(!window.R2||window.R2.__v17)return;
  const old=window.R2.completeGame;
  window.R2.completeGame=async function(game='deal',result={}){
    const p=me(); if(!ID.test(String(p.id||'')))return old.call(window.R2,game,result);
    const key=(game||'game')+':'+location.pathname+':'+Date.now().toString(36);
    try{
      const d=await api('/api/player/'+p.id); const before=d.player;
      const r=await api('/api/player/single-complete',{method:'POST',body:JSON.stringify({playerId:p.id,game,claimKey:key,result})});
      localStorage.setItem('r2_v11_player',JSON.stringify(r.player));
      if(window.R2.state){Object.assign(window.R2.state,{xb:r.player.xb,points:r.player.points,coins:r.player.coins,xp:r.player.xp,level:r.player.level,freeDrafts:r.player.freeDrafts});window.R2.render&&window.R2.render()}
      toast(`🎁 +${r.reward?.xb||15} XB — +${r.reward?.points||0} POINTS — +${r.reward?.coins||0} MARKET COINS`);
      return r;
    }catch(e){return old.call(window.R2,game,result)}
  };
  window.R2.__v17=true;
}
function boot(){
  installAuction();patchAuctionEvents();patchBids();patchQuick();patchRewards();
  setInterval(()=>{installAuction();patchAuctionEvents();patchBids();patchQuick();patchRewards()},1000);
}
if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',boot);else boot();
})();
