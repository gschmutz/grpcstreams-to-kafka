// Reusable credit-based backpressure simulator. Markup: <div class="bpsim"></div>
// Model (per tick): the client wants to send OFFERED msgs; with a limit it may only send while it holds credits.
// Kafka confirms KAFKA msgs per tick (FIFO); each confirmed message is Acked and returns one credit.
(function(){
document.querySelectorAll('.bpsim').forEach(el=>{
  const OFFERED=50, MAXBAR=2000;
  let kafka=20, limit=200, bounded=true, inFlight=0, credits=limit, blocked=0, ticks=0, sent=0, acked=0;
  el.innerHTML=`<div class="mode"><button data-m="1" class="sel">Manual flow control (limit)</button><button data-m="0">No limit (read everything)</button></div>
  <label>Kafka confirms per tick: <b class="kv"></b><br><input type="range" min="5" max="60" value="20" class="k"></label>
  <label>max-in-flight (credits): <b class="lv"></b><br><input type="range" min="50" max="1000" step="50" value="200" class="l"></label>
  <div>Un-acked messages held by the service (in-flight):</div>
  <div class="bar"><div class="fill"></div><div class="mark"></div></div>
  <div class="out"></div>`;
  const $=s=>el.querySelector(s), fill=$('.fill'), mark=$('.mark'), out=$('.out');
  const sync=()=>{$('.kv').textContent=kafka;$('.lv').textContent=limit;mark.style.left=(bounded?Math.min(100,limit/MAXBAR*100):-5)+'%';};
  const reset=()=>{inFlight=0;credits=limit;blocked=0;ticks=0;sent=0;acked=0;sync();};
  $('.k').oninput=e=>{kafka=+e.target.value;reset();};
  $('.l').oninput=e=>{limit=+e.target.value;reset();};
  el.querySelectorAll('.mode button').forEach(b=>b.onclick=()=>{bounded=b.dataset.m==='1';
    el.querySelectorAll('.mode button').forEach(x=>x.classList.toggle('sel',x===b));reset();});
  setInterval(()=>{
    ticks++;
    const send=bounded?Math.min(OFFERED,credits):OFFERED;
    if(bounded&&send<OFFERED)blocked++;
    inFlight+=send;credits-=send;sent+=send;
    const done=Math.min(inFlight,kafka);inFlight-=done;acked+=done;
    if(bounded)credits+=done;
    fill.style.width=Math.min(100,inFlight/MAXBAR*100)+'%';fill.classList.toggle('hot',inFlight>MAXBAR*0.9||(!bounded&&inFlight>limit*2));
    out.innerHTML=`client offers ${OFFERED}/tick &middot; accepted ${send}/tick &middot; acked ${done}/tick<br>in-flight ${inFlight} `+
      (bounded?`(never above ${limit})<br>client blocked ${Math.round(blocked/ticks*100)}% of ticks: it is slowed to Kafka's speed`:
      `<br><b style="color:#b42318">grows without bound: this is heap memory (and lost work on a crash)</b>`);
  },200);
  sync();
});})();
