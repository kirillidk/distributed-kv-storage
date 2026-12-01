"use strict";

const $ = id => document.getElementById(id);
const nodeButtons = [...document.querySelectorAll(".node")];
const clock = new Intl.DateTimeFormat("ru-RU", {timeZone: "UTC", timeStyle: "medium"});
let state, selected = 0, pending = false, online = false, pollID = 0;
let lastEvents = "", adjustingRate = false;

function canvasContext(canvas) {
  const {width, height} = canvas.getBoundingClientRect();
  const scale = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * scale);
  canvas.height = Math.round(height * scale);
  const ctx = canvas.getContext("2d");
  ctx.scale(scale, scale);
  return {ctx, width, height};
}

function drawMap() {
  const canvas = $("edges");
  const {ctx} = canvasContext(canvas);
  const origin = canvas.getBoundingClientRect();
  const points = nodeButtons.map(el => {
    const rect = el.getBoundingClientRect();
    return [rect.left + rect.width/2 - origin.left, rect.top + rect.height/2 - origin.top];
  });
  for (const {a, b, up} of state.links) {
    const active = up && state.nodes[a].running && state.nodes[b].running;
    ctx.strokeStyle = active ? "#72aa8c" : up ? "#555e62" : "#c07c72";
    ctx.setLineDash(active ? [] : [5, 6]);
    ctx.lineWidth = 2;
    ctx.beginPath();
    ctx.moveTo(...points[a]);
    ctx.lineTo(...points[b]);
    ctx.stroke();
    if (!up) {
      const x = (points[a][0] + points[b][0])/2, y = (points[a][1] + points[b][1])/2;
      ctx.fillStyle = "#392b2b";
      ctx.beginPath(); ctx.arc(x, y, 10, 0, Math.PI*2); ctx.fill();
      ctx.fillStyle = "#ffa397"; ctx.textAlign = "center"; ctx.font = "16px monospace";
      ctx.fillText("×", x, y+5);
    }
  }
}

function drawChart() {
  const samples = state.history || [];
  const {ctx, width, height} = canvasContext($("chart"));
  const peak = Math.max(10, ...samples.map(s => Math.max(s.ok, s.failed)));
  for (const y of [2, height/2, height-2]) {
    ctx.strokeStyle = "#343b45"; ctx.setLineDash([2,4]);
    ctx.beginPath(); ctx.moveTo(0,y); ctx.lineTo(width,y); ctx.stroke();
  }
  ctx.setLineDash([]);
  for (const [field, color] of [["ok","#85edb7"],["failed","#ffa397"]]) {
    if (field === "failed" && !samples.some(s => s.failed)) continue;
    ctx.strokeStyle = color; ctx.lineWidth = 2; ctx.lineJoin = "round"; ctx.beginPath();
    samples.forEach((s,i) => {
      const x = width * (60-samples.length+i)/59, y = height-2 - (height-5)*s[field]/peak;
      if (i === 0) ctx.moveTo(x,y); else ctx.lineTo(x,y);
    });
    ctx.stroke();
  }
}

function display() {
  const locked = !online || pending;
  for (const id of ["load","power","network","write","read","rate"]) $(id).disabled = locked;
  $("live").textContent = online ? "Стенд онлайн" : "Нет соединения";
  $("live").classList.toggle("online",online);
  if (!state) return;
  const {nodes,links,rate} = state;
  nodeButtons.forEach((el,i) => {
    const n = nodes[i];
    el.setAttribute("aria-pressed", String(selected === i));
    el.classList.toggle("off", !n.running);
    el.classList.toggle("leader", n.leader);
    el.querySelector("small").textContent = !n.running ? "Выключена" : n.leader ? "Лидер" : n.ready ? "Реплика" : "Запуск…";
  });
  const quorum = links.some(l => l.up && nodes[l.a].ready && nodes[l.b].ready);
  $("quorum").textContent = quorum ? "Кворум возможен" : "Нет готовой пары";
  $("quorum").className = "pill " + (quorum ? "good" : "bad");
  $("connections").textContent = "Связи: " + links.filter(l => l.up).length + " / 3";
  const n = nodes[selected];
  $("selected").textContent = n.name;
  $("node-info").textContent = n.ready ? "Смещение: " + n.offset.toLocaleString("ru-RU") + " Б" : n.running ? "Ожидание готовности" : "Процесс остановлен";
  $("power").textContent = n.running ? "Остановить" : "Запустить";
  $("power").className = n.running ? "danger" : "primary";
  $("network").textContent = isolated() ? "Вернуть в сеть" : "Изолировать";
  const latest = state.history?.at(-1);
  $("throughput").textContent = latest?.ok || 0;
  $("failures").textContent = latest?.failed || 0;
  $("latency").textContent = latest && latest.ok+latest.failed > 0 ? latest.p95.toLocaleString("ru-RU",{maximumFractionDigits:1})+" мс" : "—";
  $("load-status").textContent = rate ? rate+" зап/с" : "Пауза";
  $("load-status").className = rate ? "pill good" : "pill";
  $("load").textContent = rate ? "Остановить нагрузку" : "Запустить нагрузку";
  $("load").className = (rate ? "" : "primary ")+"wide";
  if (rate && !adjustingRate) $("rate").value = rate;
  $("rate-label").textContent = $("rate").value+" зап/с";

  const events = state.events || [];
  const signature = JSON.stringify(events.at(-1));
  if (signature !== lastEvents) {
    lastEvents = signature;
    $("events").replaceChildren(...events.slice().reverse().map(e => {
      const li = document.createElement("li"), time = document.createElement("time");
      time.dateTime = e.time; time.textContent = clock.format(new Date(e.time));
      li.append(time,document.createTextNode(e.text)); return li;
    }));
  }
  drawMap(); drawChart();
}

function isolated() {
  return state.nodes[selected].isolated;
}

async function refresh() {
  const id = ++pollID;
  try {
    const res = await fetch("/api/state", {signal: AbortSignal.timeout(3000)});
    if (!res.ok) throw Error(res.statusText);
    const next = await res.json();
    if (id !== pollID) return;
    state = next; online = true;
  } catch {
    if (id !== pollID) return;
    online = false;
  }
  display();
}

async function action(body) {
  const res = await fetch("/api/action", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(body), signal: AbortSignal.timeout(4500)});
  if (!res.ok) throw Error((await res.text()).trim());
  return res.json();
}

async function perform(fn) {
  if (pending || !online) return;
  pending = true; $("error").hidden = true; display();
  try { await fn(); }
  catch (err) { $("error").textContent = err.message; $("error").hidden = false; }
  finally { await refresh(); pending = false; display(); }
}

nodeButtons.forEach((el,i) => el.onclick = () => { selected = i; display(); });
$("power").onclick = () => perform(() => action({action: state.nodes[selected].running ? "kill":"start",index:selected}));
$("network").onclick = () => perform(() => action({action: isolated() ? "reconnect":"isolate",index:selected}));
$("rate").oninput = () => { adjustingRate = true; $("rate-label").textContent = $("rate").value+" зап/с"; };
$("rate").onchange = async () => {
  const rate = Number($("rate").value);
  if (state.rate) await perform(() => action({action:"load",rate}));
  adjustingRate = false; display();
};
$("load").onclick = () => perform(() => action({action:"load",rate: state.rate ? 0 : Number($("rate").value)}));

async function inspect(write) {
  const key = $("key").value, value = $("value").value;
  if (!key) { $("key").reportValidity(); return; }
  await perform(async () => {
    $("readings").replaceChildren();
    $("result").textContent = write ? "Ожидание подтверждения записи…" : "Чтение реплик…";
    try {
      if (write) await action({action:"write",key,value});
      const rows = await action({action:"read",key});
      $("result").textContent = (write ? "Запись подтверждена. " : "")+"Значения «"+key+"» на "+clock.format(new Date())+" UTC";
      rows.forEach(row => {
        const div = document.createElement("div"), name = document.createElement("span"), data = document.createElement("code");
        div.className = "reading"; name.textContent = row.node;
        data.textContent = row.code === "OK" ? JSON.stringify(row.value) : row.code === "NotFound" ? "Ключ отсутствует" : row.code;
        if (row.code !== "OK") data.className = "unavailable";
        div.append(name,data); $("readings").append(div);
      });
    } catch (err) {
      $("result").textContent = write ? "Не удалось получить подтверждение операции." : "Ошибка чтения.";
      throw err;
    }
  });
}
$("kv").onsubmit = e => { e.preventDefault(); inspect(true); };
$("read").onclick = () => inspect(false);
new ResizeObserver(() => { if (state) { drawMap(); drawChart(); } }).observe($("map"));
async function poll() { await refresh(); setTimeout(poll, 800); }
poll();
