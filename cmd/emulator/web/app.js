"use strict";

const $ = id => document.getElementById(id);
const nodeButtons = [...document.querySelectorAll(".node")];
const clock = new Intl.DateTimeFormat("ru-RU", {timeZone:"UTC",timeStyle:"medium"});
const shardButtons = [];
const series = [
  ["requested","#c1b1ff"],["sent","#7cc8ff"],["ok","#85edb7"],
  ["failed","#ffa397"],["skipped","#f6cc7a"]
];
let state, selected = 0, selectedShard = 0, online = false, pending = false;
let adjusting = false, routeTimer, watchedKey = "", readingPending = false;
let expectedKey = "", expectedValue = "", lastEvents = "", lastProof = "";
let readVersion = 0, refreshVersion = 0;

function group() { return state.shards[selectedShard]; }

function hasQuorum(shard) {
  const members = shard.replicas.filter(r => r.ready && state.nodes[r.node].running);
  const needed = Math.floor(shard.replicas.length/2)+1;
  return members.some(r => 1+members.filter(peer => state.links.some(l =>
    l.up && ((l.a === r.node && l.b === peer.node) || (l.b === r.node && l.a === peer.node))
  )).length >= needed);
}

function initShards() {
  if (shardButtons.length) return;
  state.shards.forEach((s,i) => {
    const button = document.createElement("button");
    button.className = "shard-card";
    const name = document.createElement("strong"), leaders = document.createElement("span");
    const placement = document.createElement("span"), stats = document.createElement("small");
    leaders.className = "shard-leaders"; placement.className = "placement";
    name.textContent = s.id;
    placement.textContent = s.replicas.map(r => state.nodes[r.node].name).join(" · ");
    button.append(name,leaders,placement,stats);
    button.onclick = () => { selectedShard = i; display(); };
    shardButtons.push(button);
    $("shards").append(button);
  });
  if ($("key").value === "demo/message") $("key").value = state.shards[0].key;
  $("key-count").value = state.key_count; $("value-bytes").value = state.value_bytes;
  resolveKey();
}

async function resolveKey() {
  const key = $("key").value;
  if (!key) { $("key-route").textContent = "Введите ключ"; return; }
  try {
    const response = await fetch("/api/key?key="+encodeURIComponent(key),{signal:AbortSignal.timeout(3000)});
    if (!response.ok) throw Error(response.statusText);
    const route = await response.json();
    if ($("key").value === key) $("key-route").textContent = "Ключ → "+route.shard;
  } catch {
    if ($("key").value === key) $("key-route").textContent = "Шард недоступен";
  }
}

function canvasContext(canvas) {
  const {width,height} = canvas.getBoundingClientRect();
  const scale = window.devicePixelRatio || 1;
  canvas.width = Math.round(width*scale); canvas.height = Math.round(height*scale);
  const ctx = canvas.getContext("2d");
  ctx.scale(scale,scale);
  return {ctx,width,height};
}

function drawMap() {
  const canvas = $("edges"), {ctx} = canvasContext(canvas);
  const origin = canvas.getBoundingClientRect();
  const points = nodeButtons.map(el => {
    const r = el.getBoundingClientRect();
    return [r.left+r.width/2-origin.left,r.top+r.height/2-origin.top];
  });
  const members = new Set(group().replicas.map(r => r.node));
  for (const {a,b,up} of state.links) {
    if (!members.has(a) || !members.has(b)) continue;
    const active = up && state.nodes[a].running && state.nodes[b].running;
    ctx.strokeStyle = active ? "#72aa8c" : up ? "#555e62" : "#c07c72";
    ctx.setLineDash(active ? [] : [5,6]);
    ctx.lineWidth = 2; ctx.beginPath();
    ctx.moveTo(...points[a]); ctx.lineTo(...points[b]); ctx.stroke();
    if (!up) {
      const x = (points[a][0]+points[b][0])/2, y = (points[a][1]+points[b][1])/2;
      ctx.fillStyle = "#392b2b"; ctx.beginPath(); ctx.arc(x,y,9,0,Math.PI*2); ctx.fill();
      ctx.fillStyle = "#ffa397"; ctx.textAlign = "center"; ctx.font = "16px monospace";
      ctx.fillText("×",x,y+5);
    }
  }
}

function drawChart() {
  const samples = group().history || [];
  const {ctx,width,height} = canvasContext($("chart"));
  const peak = Math.max(10,...samples.flatMap(s => series.map(([key]) => s[key])));
  const left = 42, bottom = height-4;
  ctx.font = "12px monospace"; ctx.textAlign = "right"; ctx.fillStyle = "#aab4c2";
  ctx.fillText(String(peak),left-6,12); ctx.fillText("0",left-6,bottom);
  for (const y of [5,height/2,bottom]) {
    ctx.strokeStyle = "#343b45"; ctx.setLineDash([2,4]);
    ctx.beginPath(); ctx.moveTo(left,y); ctx.lineTo(width,y); ctx.stroke();
  }
  for (const [key,color] of series) {
    ctx.setLineDash(key === "requested" ? [4,3] : []);
    ctx.strokeStyle = color; ctx.lineWidth = 1.8; ctx.lineJoin = "round"; ctx.beginPath();
    samples.forEach((s,i) => {
      const x = left+(width-left)*(60-samples.length+i)/59;
      const y = bottom-(bottom-5)*s[key]/peak;
      if (i===0) ctx.moveTo(x,y); else ctx.lineTo(x,y);
    });
    ctx.stroke();
  }
}

function displayProof() {
  const proof = state.proof;
  $("proof-status").hidden = !proof.stage;
  $("proof-status").className = proof.stage || "";
  $("proof-status").textContent = proof.message || "";
  const signature = JSON.stringify(proof);
  if (signature === lastProof) return;
  lastProof = signature;
  $("proof-details").hidden = !proof.results?.length && !proof.recovery?.length;
  const recovery = (proof.recovery || []).map(replica => {
    const div = document.createElement("div");
    div.className = "proof-row";
    const applied = (replica.applied/1048576).toFixed(1);
    const target = replica.target ? " / "+(replica.target/1048576).toFixed(1) : "";
    const status = replica.ready ? "Готова" : replica.code === "OK" ? "Применение WAL" : "Нет ответа · "+replica.code;
    div.textContent = replica.shard+" · "+replica.node+" · "+applied+target+" МБ · "+status;
    return div;
  });
  const results = (proof.results || []).map(result => {
    const div = document.createElement("div");
    div.className = "proof-row";
    const count = (result.readings || []).filter(r => r.code === "OK" && r.value === result.value).length;
    div.textContent = result.shard+" · "+count+"/3 совпали · "+result.key+" = "+JSON.stringify(result.value);
    return div;
  });
  $("proof-readings").replaceChildren(...recovery,...results);
}

function display() {
  const locked = !online || pending || state?.busy;
  for (const id of ["load","power","network","write","read","rate","rate-number","key-count","value-bytes","sample-key","restore","proof","key","value"]) $(id).disabled = locked;
  $("live").textContent = online ? state?.busy ? "Проверка данных…" : "Стенд онлайн" : "Нет соединения";
  $("live").classList.toggle("online",online);
  if (!state) return;
  initShards();
  const shard = group(), {nodes,rate} = state;
  shardButtons.forEach((button,i) => {
    const s = state.shards[i], latest = s.history?.at(-1);
    button.setAttribute("aria-pressed",String(i === selectedShard));
    button.classList.toggle("degraded",!hasQuorum(s));
    const leaders = s.replicas.filter(r => r.leader).map(r => nodes[r.node].name);
    button.querySelector(".shard-leaders").textContent = leaders.length ? "Лидер · "+leaders.join(", ") : "Выборы лидера";
    button.querySelector("small").textContent = (hasQuorum(s) ? "Большинство доступно" : "Потерян кворум")+" · "+(latest?.ok || 0)+" подтверждено/с · "+(latest?.failed || 0)+" ошибок/с";
  });
  $("topology-title").textContent = shard.id;
  $("load-title").textContent = "Нагрузка · "+shard.id;
  $("sample-key").textContent = "Ключ для "+shard.id;
  nodeButtons.forEach((el,i) => {
    const n = nodes[i], r = shard.replicas.find(r => r.node === i);
    el.setAttribute("aria-pressed",String(selected === i));
    el.classList.toggle("off",!n.running);
    el.classList.toggle("leader",Boolean(n.running && r?.leader));
    el.classList.toggle("absent",!r);
    el.querySelector("small").textContent = !n.running ? "Выключена" : !r ? "Без реплики" : n.isolated ? r.leader ? "Лидер · изоляция" : "Изолирована" : r.leader ? "Лидер" : r.ready ? "Реплика" : "Запуск…";
  });
  const quorum = hasQuorum(shard);
  $("quorum").textContent = quorum ? "Для записи · 2 из 3" : "Нет кворума";
  $("quorum").className = "pill "+(quorum ? "good" : "bad");
  $("connections").textContent = "Остановка и изоляция действуют на весь узел";
  const n = nodes[selected], r = shard.replicas.find(r => r.node === selected);
  $("selected").textContent = n.name;
  $("node-info").textContent = !n.running ? "Процесс остановлен" : !r ? "Без реплики "+shard.id : r.ready ? "Применено "+r.offset.toLocaleString("ru-RU")+" Б" : "Ожидание готовности";
  $("power").textContent = n.running ? "Остановить узел" : "Запустить узел";
  $("power").className = n.running ? "danger" : "primary";
  $("network").textContent = n.isolated ? "Вернуть в сеть" : "Изолировать узел";
  const latest = shard.history?.at(-1);
  for (const [id,key] of [["requested","requested"],["sent","sent"],["throughput","ok"],["failures","failed"],["skipped","skipped"]]) $(id).textContent = latest?.[key] || 0;
  $("latency").textContent = latest?.ok ? latest.p95.toLocaleString("ru-RU",{maximumFractionDigits:1})+" мс" : "—";
  $("load-status").textContent = rate ? "Всего "+rate+"/с" : "Пауза";
  $("load-status").className = rate ? "pill good" : "pill";
  $("load").textContent = rate ? "Остановить" : "Запустить";
  $("load").className = rate ? "" : "primary";
  $("rate").max = $("rate-number").max = state.max_rate;
  if (rate && !adjusting && !pending) {
    if (rate) $("rate").value = $("rate-number").value = rate;
    $("key-count").value = state.key_count; $("value-bytes").value = state.value_bytes;
  }
  const events = state.events || [], signature = JSON.stringify(events.at(-1));
  if (signature !== lastEvents) {
    lastEvents = signature;
    $("latest-event").textContent = events.at(-1)?.text || "";
    $("events").replaceChildren(...events.slice().reverse().map(e => {
      const li = document.createElement("li"), time = document.createElement("time");
      time.dateTime = e.time; time.textContent = clock.format(new Date(e.time));
      li.append(time,document.createTextNode(e.text)); return li;
    }));
  }
  displayProof(); drawMap(); drawChart();
}

async function refresh() {
  const version = ++refreshVersion;
  try {
    const response = await fetch("/api/state",{signal:AbortSignal.timeout(3000)});
    if (!response.ok) throw Error(response.statusText);
    const next = await response.json();
    if (version !== refreshVersion) return;
    state = next; online = true;
  } catch {
    if (version !== refreshVersion) return;
    online = false;
  }
  display();
}

async function action(body) {
  const response = await fetch("/api/action",{
    method:"POST",headers:{"Content-Type":"application/json"},
    body:JSON.stringify(body),signal:AbortSignal.timeout(5000)
  });
  if (!response.ok) throw Error((await response.text()).trim());
  return response.json();
}

async function perform(fn) {
  if (pending || !online || state.busy) return;
  pending = true; $("error").hidden = true; display();
  try { await fn(); }
  catch (error) { $("error").textContent = error.message; $("error").hidden = false; }
  finally { await refresh(); pending = false; display(); }
}

function renderReadings(rows,key) {
  $("readings").replaceChildren(...rows.map(row => {
    const div = document.createElement("div"), name = document.createElement("span");
    const data = document.createElement("code"), note = document.createElement("small");
    div.className = "reading"; name.textContent = row.node;
    data.textContent = row.code === "OK" ? JSON.stringify(row.value) : row.code === "NotFound" ? "Ключ отсутствует" : row.code;
    if (row.code !== "OK") data.className = "unavailable";
    if (row.code === "OK" && key === expectedKey) {
      const matches = row.value === expectedValue;
      note.textContent = matches ? "Совпадает" : "Другое значение";
      if (!matches) data.className = "different";
    }
    div.append(name,data,note); return div;
  }));
}

async function readKey(key,selectShard) {
  if (readingPending) return;
  readingPending = true;
  const version = readVersion;
  try {
    const response = await action({action:"read",key});
    if (version !== readVersion || key !== $("key").value) return;
    if (selectShard) selectedShard = state.shards.findIndex(s => s.id === response.shard);
    renderReadings(response.readings,key);
  } finally { readingPending = false; }
}

async function inspect(write) {
  const key = $("key").value, value = $("value").value;
  if (!$("key").reportValidity()) return;
  await perform(async () => {
    watchedKey = key;
    if (write) {
      $("result").textContent = "Ожидание подтверждения…";
      try {
        await action({action:"write",key,value});
        expectedKey = key; expectedValue = value;
        $("result").textContent = "Запись подтверждена. Сравнение реплик обновляется.";
      } catch (error) {
        $("result").textContent = "Подтверждение не получено. Проверьте значения реплик.";
        throw error;
      }
    } else $("result").textContent = "Значения реплик · "+clock.format(new Date())+" UTC";
    await readKey(key,true);
  });
}

nodeButtons.forEach((el,i) => el.onclick = () => { selected = i; display(); });
$("power").onclick = () => perform(() => action({action:state.nodes[selected].running ? "kill" : "start",index:selected}));
$("network").onclick = () => perform(() => action({action:state.nodes[selected].isolated ? "reconnect" : "isolate",index:selected}));
$("restore").onclick = () => perform(() => action({action:"restore"}));
$("proof").onclick = () => perform(() => action({action:"proof"}));

function loadConfig(rate) {
  return {action:"load",rate,key_count:Number($("key-count").value),value_bytes:Number($("value-bytes").value)};
}
function validLoad() {
  return ["rate-number","key-count","value-bytes"].every(id => $(id).reportValidity());
}
$("rate").oninput = () => { adjusting = true; $("rate-number").value = $("rate").value; };
for (const id of ["rate-number","key-count","value-bytes"]) {
  $(id).oninput = () => {
    adjusting = true;
    if ($("rate-number").validity.valid) $("rate").value = $("rate-number").value;
  };
  $(id).onchange = async () => {
    if (!validLoad()) return;
    if (state.rate) await perform(() => action(loadConfig(Number($("rate-number").value))));
    adjusting = false;
  };
}
$("rate").onchange = $("rate-number").onchange;
$("load").onclick = () => {
  if (!state.rate && !validLoad()) return;
  const request = state.rate ? {action:"load",rate:0} : loadConfig(Number($("rate-number").value));
  perform(() => action(request));
};

$("key").oninput = () => {
  clearTimeout(routeTimer); readVersion++; watchedKey = "";
  $("key-route").textContent = "Определение шарда…"; $("readings").replaceChildren();
  $("result").textContent = "Прочитайте ключ, чтобы сравнить реплики.";
  routeTimer = setTimeout(resolveKey,150);
};
$("sample-key").onclick = () => { $("key").value = group().key; $("key").oninput(); };
$("kv").onsubmit = event => { event.preventDefault(); inspect(true); };
$("read").onclick = () => inspect(false);
new ResizeObserver(() => { if (state) { drawMap(); drawChart(); } }).observe($("map"));

async function poll() {
  await refresh();
  if (online && !pending && watchedKey && $("watch").checked) {
    try { await readKey(watchedKey,false); } catch { /* The next poll retries the read. */ }
  }
  setTimeout(poll,700);
}
poll();
