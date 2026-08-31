/* R2 GAMES V16 - authoritative bridge, shared game catalog, friend quick-match and AI fixes. */
(function(){
'use strict';
const $=id=>document.getElementById(id);
const json=async(r)=>{const t=await r.text();try{return JSON.parse(t)}catch{throw new Error('السيرفر أعاد استجابة غير صالحة')}};
async function api(url,opt={}){const r=await fetch(url,{cache:'no-store',...opt,headers:{Accept:'application/json','Content-Type':'application/json',...(opt.headers||{})}});const d=await json(r);if(!r.ok||d.ok===false)throw new Error(d.error||'تعذر تنفيذ الطلب');return d}
function playerLocal(){try{return JSON.parse(localStorage.getItem('r2_v11_player')||'{}')}catch{return {}}}
let me=playerLocal();
let socket=null;
function ensureId(){return api('/api/player/init',{method:'POST',body:JSON.stringify({playerId:/^\d{16}$/.test(me.id||'')?me.id:'',name:me.name||'لاعب R2'})}).then(d=>{me=d.player;localStorage.setItem('r2_v11_player',JSON.stringify(me));return me})}
function toast(t){if(typeof window.showToast==='function')window.showToast(t);else alert(t)}
function gameLabel(g){return ({auction:'المزاد برو ماكس',five:'الملعب الخماسي',deal:'DEAL OR NO DEAL',blind:'المزاد الأعمى',guess:'تخمين اللاعب',hidden:'اللاعب الخفي'})[g]||g}
function currentRoomCode(){return String(window.r2Room?.code||'').toUpperCase()}
function injectPlayButton(room){
  const status=$('room-status'); if(!status)return;
  let b=$('r2-play-now');
  if(room && room.playerCount===2 && !room.started){
    if(!b){b=document.createElement('button');b.id='r2-play-now';b.className='btn';b.style.width='100%';b.style.marginTop='10px';b.textContent='🎮 العب الآن';status.parentElement.appendChild(b)}
    b.disabled=!!room.readyCount && room.players?.some(p=>p.id===me.id&&p.ready);
    b.textContent=b.disabled?'⏳ في انتظار اللاعب الثاني...':'🎮 العب الآن';
    b.onclick=()=>{if(!socket||!socket.connected)return toast('السيرفر غير متصل');socket.emit('room:play-now',{code:currentRoomCode()},r=>{if(!r?.ok)toast(r?.error||'تعذر بدء المباراة');else renderRoom(r.room||room)})};
  } else if(b && room?.started){b.remove()}
}
function renderRoom(room){if(!room)return;window.r2Room={...(window.r2Room||{}),code:room.code,game:room.game};const s=$('room-status');if(s){s.innerHTML=`🟢 متصل — ${room.playerCount}/2 — ${gameLabel(room.game)}<br>جاهز: ${room.readyCount}/2`;injectPlayButton(room)}}
function openSelectedGame(game){
  try{
    if(game==='auction'||game==='five'){startAuctionSetup(game==='auction'?11:5);return}
    if(game==='deal'){startDealOrNoDeal();return}
    if(game==='blind'){showSection('blind-setup');return}
    if(game==='guess'){startGuessPlayerGame();return}
    if(game==='hidden'){startHiddenPlayerGame();return}
  }catch(e){toast('تعذر فتح اللعبة: '+e.message)}
}
function connectSocket(){
  if(typeof io!=='function')return;
  socket=io({transports:['polling'],upgrade:true,reconnection:true,reconnectionAttempts:Infinity,reconnectionDelay:700,timeout:7000});
  window.r2Socket=socket;
  socket.on('connect',()=>{
    socket.emit('identify',{playerId:me.id,name:me.name},r=>{if(r?.player){me=r.player;localStorage.setItem('r2_v11_player',JSON.stringify(me));}});
    if(currentRoomCode()) socket.emit('room:state-request',{code:currentRoomCode()},r=>{if(r?.ok)renderRoom(r.room)});
  });
  socket.on('room:connected',renderRoom);
  socket.on('room:ready-state',renderRoom);
  socket.on('room:players',renderRoom);
  socket.on('room:restored',x=>{window.r2Room={...(window.r2Room||{}),...x.room};renderRoom(x.room)});
  socket.on('game:start',x=>{window.r2Room={...(window.r2Room||{}),...x.room};renderRoom(x.room);setTimeout(()=>openSelectedGame(x.game),100)});
  socket.on('quick:invite',invite=>{
    const ok=confirm(`⚡ ${invite.from?.name||'صديقك'} دعاك لمباراة ${gameLabel(invite.game)}.\nهل تريد القبول؟`);
    if(ok)socket.emit('quick:accept',{fromId:invite.from.id,playerId:me.id,name:me.name,game:invite.game},r=>{if(!r?.ok)toast(r?.error||'تعذر قبول المباراة')});
  });
  socket.on('quick:matched',x=>{window.r2Room=x.room;renderRoom(x.room);toast('⚡ تم إنشاء المباراة. اضغط العب الآن')});
  socket.on('player:data',p=>{me=p;localStorage.setItem('r2_v11_player',JSON.stringify(p))});
  socket.on('friends:request',()=>refreshFriends());
  socket.on('friends:accepted',()=>refreshFriends());
}
async function roomCreate(){
  const status=$('room-status');if(status)status.textContent='⏳ جاري إنشاء الغرفة على السيرفر...';
  try{await ensureId();if(!socket?.connected)throw new Error('اتصال Socket.IO غير متاح');const game=String($('room-game-select')?.value||'auction');const password=$('room-password-enabled')?.checked?String($('room-password')?.value||''):'';socket.emit('room:create',{game,password,playerId:me.id,name:me.name},r=>{if(!r?.ok)throw new Error(r?.error||'تعذر إنشاء الغرفة');window.r2Room=r;const g=$('generated-code');if(g)g.textContent=r.code;renderRoom(r)})}catch(e){if(status)status.textContent='🔴 '+e.message;const g=$('generated-code');if(g)g.textContent='------'}}
async function roomJoin(){
  const code=String($('join-code-input')?.value||'').trim().toUpperCase();if(!/^[A-Z0-9]{8}$/.test(code))return toast('اكتب كود الغرفة المكون من 8 حروف وأرقام');
  try{await ensureId();if(!socket?.connected)throw new Error('السيرفر غير متصل');const password=String($('join-password-input')?.value||'');socket.emit('room:join',{code,password,playerId:me.id,name:me.name},r=>{if(!r?.ok)return toast(r?.error||'تعذر الاتصال بالغرفة');window.r2Room=r;renderRoom(r)})}catch(e){toast(e.message)}
}
function patchRoomFunctions(){window.generateNewRoomCode=roomCreate;window.connectRoom=roomJoin}
async function refreshFriends(){
  if(!/^\d{16}$/.test(me.id||''))return;try{const d=await api('/api/friends/'+me.id);const list=$('friends-list');if(list){const friends=d.friends||[];list.innerHTML=friends.length?friends.map(f=>`<div class="r2-card">👤 ${f.name}<br><small>${f.id} — ${f.online?'🟢 متصل':'⚪ غير متصل'}</small></div>`).join(''):'لا يوجد أصدقاء بعد.'}const inbox=$('r2-inbox');if(inbox){inbox.innerHTML=(d.incomingRequests||[]).map(f=>`<div class="r2-card">📨 طلب صداقة من ${f.name}<br><button class="btn" onclick="R2V16.acceptFriend('${f.id}')">قبول</button> <button class="btn btn-danger" onclick="R2V16.rejectFriend('${f.id}')">رفض</button></div>`).join('')||'لا توجد طلبات جديدة.'}}catch(e){}}
async function addFriend(){const id=String($('friend-id-input')?.value||'').trim();if(!/^\d{16}$/.test(id))return toast('اكتب ID صحيح من 16 رقم');try{await api('/api/friends/add',{method:'POST',body:JSON.stringify({playerId:me.id,name:me.name,friendId:id})});toast('📨 تم إرسال طلب الصداقة');if($('friend-id-input'))$('friend-id-input').value='';refreshFriends()}catch(e){toast(e.message)}}
async function acceptFriend(id){try{await api('/api/friends/accept',{method:'POST',body:JSON.stringify({playerId:me.id,friendId:id})});refreshFriends()}catch(e){toast(e.message)}}
async function rejectFriend(id){try{await api('/api/friends/reject',{method:'POST',body:JSON.stringify({playerId:me.id,friendId:id})});refreshFriends()}catch(e){toast(e.message)}}
async function quickMatchFriend(){
  await ensureId(); const d=await api('/api/friends/'+me.id);const friends=d.friends||[];if(!friends.length)return toast('أضف صديقًا واقبل الطلب أولًا');
  const choices=friends.map((f,i)=>`${i+1}. ${f.name} (${f.id})`).join('\n');const pick=Number(prompt('اختر الصديق:\n'+choices));if(!pick||!friends[pick-1])return;const friend=friends[pick-1];
  const games=['auction','five','deal','blind','guess','hidden'];const g=prompt('اختر اللعبة:\n1 المزاد برو ماكس\n2 الملعب الخماسي\n3 DEAL OR NO DEAL\n4 المزاد الأعمى\n5 تخمين اللاعب\n6 اللاعب الخفي');const game=games[Number(g)-1];if(!game)return;
  if(!socket?.connected)return toast('السيرفر غير متصل');socket.emit('quick:invite',{playerId:me.id,friendId:friend.id,game},r=>{if(!r?.ok)toast(r?.error||'تعذر إرسال دعوة المباراة');else toast('📨 تم إرسال طلب المباراة لصديقك')});
}
function patchFriends(){window.sendFriendRequest=addFriend;window.quickMatch=quickMatchFriend;window.R2V16={acceptFriend,rejectFriend,refreshFriends}}
async function prepareDeck(){
  const code=currentRoomCode();if(!code)return;try{const d=await api('/api/rooms/'+code+'/game/deck?playerId='+encodeURIComponent(me.id));window.r2AuthoritativeDeck=d.deck;window.r2AuthoritativeRevision=d.revision}catch(e){console.warn('[R2] deck sync failed',e.message)}
}
function wrapGameStarts(){
  const starts=['startAuctionGame','startDealOrNoDeal','startBlindAuctionGame','startHiddenPlayerGame'];
  for(const name of starts){const old=window[name];if(typeof old!=='function'||old.__v16)return;const w=function(){if(currentRoomCode()&&window.r2Room?.started){prepareDeck().finally(()=>old.apply(this,arguments));}else old.apply(this,arguments)};w.__v16=true;window[name]=w}
}
function auctionSyncPatch(){
  if(!window.r2Socket)return;
  const send=(type,data)=>{if(window.__r2ApplyingRemote)return;const code=currentRoomCode();if(code&&window.r2Socket.connected)window.r2Socket.emit('game:event',{code,type,data})};
  const oldBid=window.placeBid;
  if(typeof oldBid==='function'&&!oldBid.__v16){const w=function(amount){oldBid.apply(this,arguments);send('auction:bid',{amount:Number(currentBidVal),budget:Number(activeTurn===1?budgetP2:budgetP1)});};w.__v16=true;window.placeBid=w}
  const oldCustom=window.submitCustomBid;
  if(typeof oldCustom==='function'&&!oldCustom.__v16){const w=function(){const amount=Number($('custom-bid-input')?.value||0);oldCustom.apply(this,arguments);if(amount>0)send('auction:bid',{amount,budget:Number(activeTurn===1?budgetP2:budgetP1)});};w.__v16=true;window.submitCustomBid=w}
  const oldSurrender=window.surrenderBid;
  if(typeof oldSurrender==='function'&&!oldSurrender.__v16){const w=function(){oldSurrender.apply(this,arguments);send('auction:surrender',{});};w.__v16=true;window.surrenderBid=w}
  window.r2Socket.on('game:event',ev=>{
    if(!ev||ev.by===me.id||!currentRoomCode())return;
    window.__r2ApplyingRemote=true;
    try{
      if(ev.type==='auction:bid'){const amount=Number(ev.data?.amount);if(Number.isFinite(amount)){const input=$('custom-bid-input');if(input){input.value=String(amount);const fn=window.submitCustomBid;if(fn)fn()}}}
      else if(ev.type==='auction:surrender'){if(window.surrenderBid)window.surrenderBid()}
    }finally{window.__r2ApplyingRemote=false}
  });
}

function aiGuessPatch(){
 const old=window.submitGuess;if(typeof old==='function'&&!old.__v16){const w=function(){old.apply(this,arguments);if(typeof selectedMode!=='undefined'&&selectedMode==='ai'&&guessTurn===1){setTimeout(()=>{if(guessTurn!==2)return;const ans=guessCurrent?.[0]||'';const input=$('guess-answer');if(input){input.value=ans;const fake=window.submitGuess;if(fake!==w)fake();else { // execute original answer path directly
   old.call(window);
 }}},1500)}};w.__v16=true;window.submitGuess=w}
}
function aiBlindPatch(){
 const old=window.blindEnterBid;if(typeof old==='function'&&!old.__v16){const w=function(n){if(n===1&&typeof selectedMode!=='undefined'&&selectedMode==='ai'){old.call(this,n);setTimeout(()=>{const budget=Math.max(1,Number(blindBudgetTwo||0));const rating=Number(blindCard?.rating||85);blindBidTwo=Math.min(budget,Math.max(1,Math.round(rating/10)));window.resolveBlindBid()},700)}else old.apply(this,arguments)};w.__v16=true;window.blindEnterBid=w}
}
function aiHiddenPatch(){
 const old=window.chooseHidden;if(typeof old==='function'&&!old.__v16){const w=function(secret){old.apply(this,arguments);if(typeof selectedMode!=='undefined'&&selectedMode==='ai'&&hiddenTurn===2){setTimeout(()=>{const choose=(hiddenVisible?.rating||0)>=(hiddenSecret?.rating||0)?false:true;old.call(this,choose)},1300)}};w.__v16=true;window.chooseHidden=w}
}
function aiCaptainPatch(){
 const old=window.goToCaptainSelection;if(typeof old==='function'&&!old.__v16){const w=function(){old.apply(this,arguments);if(typeof selectedMode!=='undefined'&&selectedMode==='ai'){const s=$('select-cap-p2');if(s&&p2Squad?.length){const best=[...p2Squad].sort((a,b)=>b.rating-a.rating)[0];s.value=best.name;const l=$('cap-p2-label');if(l)l.textContent='كابتن '+p2Name+': '+best.name+' ⭐'}}};w.__v16=true;window.goToCaptainSelection=w}
}
async function init(){try{await ensureId()}catch(e){console.warn('[R2] player init failed',e.message)}connectSocket();setTimeout(auctionSyncPatch,300);patchRoomFunctions();patchFriends();wrapGameStarts();aiGuessPatch();aiBlindPatch();aiHiddenPatch();aiCaptainPatch();refreshFriends();}
window.R2V16={init,prepareDeck,refreshFriends,acceptFriend,rejectFriend};
if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',init);else init();
})();
