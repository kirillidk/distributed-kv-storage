"use strict";

const $ = id => document.getElementById(id);
const graphs = [];
// Large manifests can have hundreds of graphs. Only paint those near the viewport.
const visibleGraphs = new Set();
const visibility = new IntersectionObserver(entries => {
  for (const entry of entries) {
    const graph = graphs[Number(entry.target.dataset.graph)];
    if (!graph || graph.panel !== entry.target) continue;
    if (entry.isIntersecting) {
      visibleGraphs.add(graph);
      drawGraph(graph);
    } else {
      visibleGraphs.delete(graph);
    }
  }
}, {root: $("map"), rootMargin: "110px 0px"});
const clock = new Intl.DateTimeFormat("ru-RU", {timeZone:"UTC",timeStyle:"medium"});
const shardButtons = [];
let large = false, allLinks = false;
const series = [
  ["requested","#c1b1ff"],["sent","#7cc8ff"],["ok","#85edb7"],
  ["failed","#ffa397"],["timeouts","#e0aaff"],["skipped","#f6cc7a"]
];
let state, selected = 0, selectedShard = 0, online = false, pending = false;
let adjusting = false, routeTimer, watchedKey = "";
let expectedKey = "", expectedValue = "", lastEvents = "", lastProof = "";
let readVersion = 0, refreshVersion = 0;

function group() { return state.shards[selectedShard]; }

function powerLabel(node,single) {
  return (node.running ? "Остановить " : "Запустить ") + (single ? "реплику" : "узел");
}

function isolationAvailable(index) {
  return !state.direct_peers || state.nodes[index].isolation_available;
}

function canToggleIsolation(index) {
  return isolationAvailable(index) && (!state.attached || state.nodes[index].running);
}

function isolationLabel(index) {
  const node = state.nodes[index];
  if (!isolationAvailable(index)) return "Изоляция недоступна";
  if (node.isolated) return "Вернуть в сеть";
  const single = state.shards.filter(s => s.replicas.some(r => r.node === index)).length === 1;
  if (!single) return "Изолировать узел";
  return state.shards.some(s => s.replicas.some(r => r.node === index && r.leader)) ?
    "Изолировать лидера" : "Изолировать реплику";
}

function readyCount(shard) {
  return shard.replicas.filter(r => state.nodes[r.node].running &&
    (state.final_demo ? finalDashboard.get(shard.id,r.node)?.ready : r.ready)).length;
}

function quorumLabel(shard,available) {
  if (available === null) return "Нет статуса Raft";
  let voters = shard.replicas.length;
  if (state.final_demo) {
    const reports = shard.replicas.map(r => finalDashboard.get(shard.id,r.node)).filter(Boolean);
    const active = reports.find(r => r.has_quorum && r.node_id === r.leader_id) || reports[0];
    if (active?.joint) return available ? "Совместный состав" : "Нет кворума";
    if (!active?.voters) return available ? "Кворум есть" : "Нет кворума";
    voters = active.voters;
  }
  return (available ? "Кворум есть" : "Нет кворума")+" · нужно "+(Math.floor(voters/2)+1);
}

function hasQuorum(shard) {
  if (state.final_demo) return state.dashboard?.quorum?.[shard.id] ?? null;
  const members = shard.replicas.filter(r => r.ready && state.nodes[r.node].running);
  const needed = Math.floor(shard.replicas.length/2)+1;
  return members.some(r => 1+members.filter(peer => state.links.some(l =>
    l.up && ((l.a === r.node && l.b === peer.node) || (l.b === r.node && l.a === peer.node))
  )).length >= needed);
}

function topologyKey({nodes,shards}) {
  return JSON.stringify([nodes.map(n => n.name),shards.map(s => [s.id,s.replicas.map(r => [r.node,r.column])])]);
}

function selectShard(index) {
  const followSample = large && !watchedKey && $("key").value === group().key;
  selectedShard = index;
  if (followSample && $("key").value !== group().key) $("sample-key").onclick();
  if (!group().replicas.some(r => r.node === selected)) selected = group().replicas[0].node;
  if (large && !allLinks) {
    graphs.forEach((g,i) => { g.panel.hidden = i !== index; });
  }
  // Scroll inside the panels only, keeping the controls in place.
  for (const item of [shardButtons[index],graphs[index]?.panel]) {
    if (!item || item.hidden) continue;
    const container = item.parentElement;
    const bounds = container.getBoundingClientRect(), rect = item.getBoundingClientRect();
    if (rect.top < bounds.top) container.scrollTop += rect.top-bounds.top;
    else if (rect.bottom > bounds.bottom) container.scrollTop += rect.bottom-bounds.bottom;
  }
}

function nextIssue(level) {
  for (let step=1; step<=shardButtons.length; step++) {
    const index = (selectedShard+step)%shardButtons.length;
    if (shardButtons[index].dataset.level === level) {
      selectShard(index);
      display();
      break;
    }
  }
}

$("shards").onkeydown = event => {
  const page = Math.max(1,Math.floor($("shards").clientHeight / shardButtons[selectedShard].offsetHeight));
  const steps = {ArrowLeft:-1,ArrowRight:1,ArrowUp:-1,ArrowDown:1,PageUp:-page,PageDown:page,
    Home:-selectedShard,End:shardButtons.length-1-selectedShard};
  if (!Object.hasOwn(steps,event.key)) return;
  event.preventDefault();
  const index = Math.max(0,Math.min(shardButtons.length-1,selectedShard+steps[event.key]));
  selectShard(index);
  display();
  shardButtons[index].focus({preventScroll:true});
};

$("warning-next").onclick = () => nextIssue("warning");
$("critical-next").onclick = () => nextIssue("critical");
$("show-all").onclick = () => {
  allLinks = !allLinks;
  $("show-all").setAttribute("aria-pressed",String(allLinks));
  $("show-all").textContent = allLinks ? "Только выбранный" : "Все связи";
  $("map").classList.toggle("focused",!allLinks);
  for (const g of graphs) g.panel.hidden = false;
  selectShard(selectedShard);
  display();
};

$("query").oninput = () => $("query").setCustomValidity("");
$("lookup").onsubmit = event => {
  event.preventDefault();
  const input = $("query"), q = input.value.trim().toLowerCase();
  const node = state.nodes.findIndex(n => n.name.toLowerCase() === q);
  let index = state.shards.findIndex(s => s.id.toLowerCase() === q);
  if (index < 0 && node >= 0) {
    const hosts = s => s.replicas.some(r => r.node === node);
    index = hosts(group()) ? selectedShard : state.shards.findIndex(hosts);
    if (index >= 0) selected = node;
  }
  if (index < 0) {
    input.setCustomValidity("Введите точное имя шарда или узла");
    input.reportValidity();
    return;
  }
  selectShard(index);
  input.value = "";
  display();
};

// Keep positions stable during elections. Shared nodes appear once per
// shard on the large map, with controls still targeting the physical node.
function addGraph(indices, shardIndex) {
  const overview = shardIndex !== undefined;
  const panel = document.createElement("div"), canvas = document.createElement("canvas");
  panel.className = "graph";
  canvas.setAttribute("aria-hidden","true");
  panel.append(canvas);
  const count = indices.length;
  if (overview) {
    const label = document.createElement("span");
    label.className = "graph-label";
    label.textContent = state.shards[shardIndex].id;
    panel.append(label);
    panel.onclick = () => { selectShard(shardIndex); display(); };
    if (count > 3) {
      panel.classList.add("wide");
      panel.style.height = Math.max(180,count*24)+"px";
    }
  } else {
    panel.style.height = Math.max(166,Math.ceil(count/2)*70+26)+"px";
  }
  const buttons = new Map();
  indices.forEach((i,k) => {
    const button = document.createElement("button"), name = document.createElement("strong");
    button.className = "node";
    if (!overview) {
      button.style.left = k%2 ? "75%" : k === count-1 ? "50%" : "25%";
      button.style.top = count <= 2 ? "50%" : 48+Math.floor(k/2)*70+"px";
    } else if (count <= 3) {
      const top = count === 3 && k === 0;
      button.style.left = top || count === 1 ? "50%" : k === count-1 ? "76%" : "24%";
      button.style.top = count < 3 ? "55%" : top ? "23%" : "77%";
    } else {
      const angle = 2*Math.PI*k/count;
      button.style.left = 50+28*Math.sin(angle)+"%";
      button.style.top = 50-32*Math.cos(angle)+"%";
    }
    name.textContent = state.nodes[i].name;
    button.append(name,document.createElement("small"));
    button.onclick = event => {
      event.stopPropagation();
      selected = i;
      if (overview) selectShard(shardIndex);
      display();
    };
    buttons.set(i,button);
    panel.append(button);
  });
  panel.dataset.graph = graphs.length;
  graphs.push({panel,canvas,buttons,shardIndex});
  $("map").append(panel);
  visibility.observe(panel);
}

function initTopology() {
  if (shardButtons.length) return;
  const count = state.nodes.length;
  if (state.attached) {
    const load = document.querySelector(".load"), replication = $("replication-panel");
    if (load.parentElement !== replication.parentElement) load.before(replication);
  }
  large = state.shards.length > 8 || count > 6;
  $("navigator").hidden = false;
  $("show-all").hidden = !large;
  $("map").classList.toggle("focused",large && !allLinks);
  if (large) {
    $("map").classList.add("overview");
    state.shards.forEach((s,i) => addGraph(s.replicas.map(r => r.node),i));
  } else {
    addGraph(state.nodes.map((_,i) => i));
  }
  state.shards.forEach((s,i) => {
    const button = document.createElement("button");
    button.className = "shard-row";
    const name = document.createElement("strong");
    name.textContent = s.id;
    button.append(name);
    for (let k=0; k<5; k++) button.append(document.createElement("span"));
    button.onclick = () => { selectShard(i); display(); };
    shardButtons.push(button);
    $("shards").append(button);
  });
  selectShard(selectedShard);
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
  for (const graph of visibleGraphs) drawGraph(graph);
}

function drawGraph({panel,canvas,buttons,shardIndex}) {
  const overview = shardIndex !== undefined;
  const shard = state.shards[shardIndex ?? selectedShard];
  panel.classList.toggle("current",shardIndex === selectedShard);
  const {ctx} = canvasContext(canvas);
  const origin = canvas.getBoundingClientRect();
  const points = new Map();
  buttons.forEach((el,i) => {
    const n = state.nodes[i], r = shard.replicas.find(r => r.node === i);
    el.setAttribute("aria-pressed",String(selected === i && shard === group()));
    el.classList.toggle("off",!n.running);
    el.classList.toggle("isolated",n.isolated);
    el.classList.toggle("leader",Boolean(n.running && r?.leader));
    el.classList.toggle("absent",!r);
    const formerLeader = n.isolated && state.attached && finalDashboard.get(shard.id,i)?.leader_id === n.name;
    const status = !n.running ? "Выключена" : !r ? "Без реплики" : formerLeader ? "Прежний лидер" :
      n.isolated ? r.leader ? "Лидер · изоляция" : "Изолирована" : r.leader ? "Лидер" : r.ready ? "Реплика" : "Запуск…";
    el.querySelector("small").textContent = status;
    el.title = n.name+" · "+shard.id+" · "+status;
    el.setAttribute("aria-label",el.title);
    if (!r) return;
    const rect = el.getBoundingClientRect();
    points.set(i,[rect.left+rect.width/2-origin.left,rect.top+rect.height/2-origin.top]);
  });
  for (const {a,b,up} of state.links) {
    const from = points.get(a), to = points.get(b);
    if (!from || !to) continue;
    const active = up && state.nodes[a].running && state.nodes[b].running;
    ctx.strokeStyle = active ? "#72aa8c" : up ? "#555e62" : "#c07c72";
    ctx.setLineDash(active ? [] : [5,6]);
    ctx.lineWidth = 2; ctx.beginPath();
    ctx.moveTo(...from); ctx.lineTo(...to); ctx.stroke();
    if (!up) {
      const x = (from[0]+to[0])/2, y = (from[1]+to[1])/2;
      ctx.fillStyle = "#392b2b"; ctx.beginPath(); ctx.arc(x,y,overview ? 7 : 9,0,Math.PI*2); ctx.fill();
      ctx.fillStyle = "#ffa397"; ctx.textAlign = "center"; ctx.font = "16px monospace";
      ctx.fillText("×",x,y+5);
    }
  }
}

function drawChart() {
  drawLoadChart($("chart"),group().history || []);
}

function loadSample(sample,key) {
  return key === "failed" ? (sample?.failed || 0) - (sample?.timeouts || 0) : sample?.[key] || 0;
}

function loadSummary(sample) {
  return loadSample(sample,"ok")+" подтв./с · "+loadSample(sample,"failed")+" ошибок/с · "+loadSample(sample,"timeouts")+" таймаутов/с";
}

function drawLoadChart(canvas,samples) {
  const {ctx,width,height} = canvasContext(canvas);
  if (!width || !height) return;
  const peak = Math.max(10,...samples.flatMap(s => series.map(([key]) => loadSample(s,key))));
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
      const y = bottom-(bottom-5)*loadSample(s,key)/peak;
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
    div.textContent = result.shard+" · "+count+"/"+state.shards.find(s => s.id === result.shard).replicas.length+" совпали · "+result.key+" = "+JSON.stringify(result.value);
    return div;
  });
  $("proof-readings").replaceChildren(...recovery,...results);
}

function display() {
  $("restore").hidden = $("proof").hidden = !!state?.attached;
  $("read-proxy").hidden = !state?.attached;
  const locked = !online || pending || state?.busy;
  for (const id of ["load","power","network","write","read","read-proxy","rate","rate-number","key-count","value-bytes","sample-key","restore","proof","key","value"]) $(id).disabled = locked;
  $("live").textContent = online ? state?.busy ? "Проверка данных…" : "Стенд онлайн" : "Нет соединения";
  $("live").classList.toggle("online",online);
  if (!state) return;
  if (location.hash === "#replicas") {
    replicaTable.render(locked);
    return;
  }
  initTopology();
  const shard = group(), {nodes,rate} = state;
  let ready = 0, replicas = 0, availableShards = 0;
  const totals = {healthy:0,warning:0,critical:0};
  shardButtons.forEach((button,i) => {
    const s = state.shards[i], latest = s.history?.at(-1);
    button.setAttribute("aria-pressed",String(i === selectedShard));
    const available = hasQuorum(s);
    replicas += s.replicas.length;
    const count = readyCount(s);
    ready += count;
    if (available) availableShards++;

    const leaders = s.replicas.filter(r => r.leader && nodes[r.node].running).map(r => nodes[r.node].name);
    const impaired = count !== s.replicas.length || s.replicas.some(r => nodes[r.node].isolated);
    const level = available === false ? "critical" :
      available === null || impaired || leaders.length !== 1 || latest?.failed || latest?.skipped ? "warning" : "healthy";
    totals[level]++;
    button.tabIndex = i === selectedShard ? 0 : -1;
    button.dataset.level = level;
    const leader = leaders.length === 1 ? leaders[0] : "Выборы";
    const readiness = count+"/"+s.replicas.length;
    const label = quorumLabel(s,available);
    const values = [leader,readiness,label,latest?.ok || 0,latest?.failed || 0];
    values.forEach((value,k) => {
      const cell = button.children[k+1];
      if (cell.textContent !== String(value)) cell.textContent = value;
    });
    button.title = s.replicas.map(r => nodes[r.node].name).join(" · ")+" — "+loadSummary(latest);
    button.setAttribute("aria-label",[s.id,"Лидер "+leader,"Готовы "+readiness,label,loadSummary(latest)].join(" · "));
  });
  for (const [level,count] of Object.entries(totals)) {
    $(level+"-count").textContent = count;
    if (level !== "healthy") $(level+"-next").disabled = !count;
  }
  $("counts").textContent = `Узлов ${nodes.filter(n => n.running).length}/${nodes.length} · Шардов с кворумом ${availableShards}/${state.shards.length} · Реплик ${ready}/${replicas}`;
  $("topology-title").textContent = shard.id;
  $("load-title").textContent = "Нагрузка · "+shard.id;
  $("sample-key").textContent = "Ключ для "+shard.id;
  const quorum = hasQuorum(shard);
  $("quorum").textContent = quorumLabel(shard,quorum);
  $("quorum").className = "pill "+(quorum ? "good" : quorum === false ? "bad" : "");
  const n = nodes[selected], r = shard.replicas.find(r => r.node === selected);
  $("connections").textContent = isolationAvailable(selected) ?
    state.attached ? "Изоляция блокирует Raft на всех шардах узла" : "Остановка и изоляция действуют на весь узел" :
    "Изоляция недоступна";
  $("selected").textContent = n.name;
  $("node-info").textContent = !n.running ? "Процесс остановлен" : !r ? "Без реплики "+shard.id : r.ready ? "Применено "+r.offset.toLocaleString("ru-RU")+" Б" : "Ожидание готовности";
  $("power").textContent = powerLabel(n,state.shards.filter(s => s.replicas.some(r => r.node === selected)).length === 1);
  $("power").className = n.running ? "danger" : "primary";
  $("network").textContent = isolationLabel(selected);
  $("network").disabled = locked || !canToggleIsolation(selected);
  const latest = shard.history?.at(-1);
  for (const [id,key] of [["requested","requested"],["sent","sent"],["throughput","ok"],["failures","failed"],["timeouts","timeouts"],["skipped","skipped"]]) $(id).textContent = loadSample(latest,key);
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
    // A restart on the same UI port can load a different manifest.
    if (state && topologyKey(next) !== topologyKey(state)) {
      const growing = state.final_demo && next.final_demo &&
        next.nodes.length > state.nodes.length &&
        state.nodes.every((n,i) => n.name === next.nodes[i].name) &&
        state.shards.length === next.shards.length &&
        state.shards.every((s,i) => s.id === next.shards[i].id);
      if (!growing) {
        location.reload();
        return;
      }
      visibility.disconnect();
      visibleGraphs.clear();
      for (const graph of graphs) graph.panel.remove();
      for (const button of shardButtons) button.remove();
      graphs.length = shardButtons.length = 0;
      replicaTable.reset();
    }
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
    body:JSON.stringify(body),signal:AbortSignal.timeout(state.attached && ["kill","start","isolate","reconnect"].includes(body.action) ? 16000 : 5000)
  });
  if (!response.ok) throw Error((await response.text()).trim());
  return response.json();
}

async function perform(fn) {
  if (pending || !online || state.busy) return;
  pending = true; $("error").hidden = true; $("detail-error").hidden = true; display();
  try { await fn(); }
  catch (error) {
    const target = $("detail").open ? $("detail-error") : $("error");
    target.textContent = error.message;
    target.hidden = false;
  }
  finally { await refresh(); pending = false; display(); }
}

function renderReadings(rows,key) {
  const expected = key === expectedKey;
  // After a reload there is no remembered write. The first replica can be
  // the isolated one, so compare the values themselves, independent of order.
  const counts = new Map();
  for (const row of rows) {
    if (row.code === "OK") counts.set(row.value,(counts.get(row.value) || 0)+1);
  }
  // Immediately after an acknowledged write most copies may still be applying it.
  const matching = expected ? counts.get(expectedValue) || 0 : Math.max(0,...counts.values());
  const common = [...counts.keys()].filter(value => counts.get(value) === matching);
  const value = expected ? expectedValue : common.length === 1 ? common[0] : undefined;
  $("replication-result").textContent = matching === rows.length && rows.length ?
    `Значения из движков · синхронизировано ${matching}/${rows.length}` :
    `Значения из движков · совпало ${matching}/${rows.length}`;
  $("readings").replaceChildren(...rows.map(row => {
    const div = document.createElement("div"), name = document.createElement("span");
    const data = document.createElement("code"), note = document.createElement("small");
    div.className = "reading";
    name.textContent = row.column ? row.column.toUpperCase()+" · "+row.node : row.node;
    data.textContent = row.code === "OK" ? JSON.stringify(row.value) : row.code === "NotFound" ? "Ключ отсутствует" : row.code;
    if (row.code !== "OK") data.className = "unavailable";
    if (row.code === "OK" && value !== undefined) {
      const matches = row.value === value;
      note.textContent = matches ? "Совпадает" : "Другое значение";
      if (!matches) data.className = "different";
    }
    div.append(name,data,note); return div;
  }));
}

async function readKey(key,followKey) {
  // A manual comparison or a new write supersedes an in-flight poll.
  const version = ++readVersion;
  const response = await action({action:"read",key});
  if (version !== readVersion || key !== $("key").value) return;
  if (followKey) selectShard(state.shards.findIndex(s => s.id === response.shard));
  renderReadings(response.readings,key);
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
        $("result").textContent = state.attached ? "Запись через proxy подтверждена." : "Запись подтверждена.";
      } catch (error) {
        $("result").textContent = state.attached ? "Подтверждение не получено. Проверьте значение ключа." : "Подтверждение не получено. Проверьте значения реплик.";
        throw error;
      }
    }
    await readKey(key,true);
  });
}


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
  $("result").textContent = "";
  $("replication-result").textContent = "Значения из движков реплик";
  routeTimer = setTimeout(resolveKey,150);
};
$("sample-key").onclick = () => { $("key").value = group().key; $("key").oninput(); };
$("kv").onsubmit = event => { event.preventDefault(); inspect(true); };
$("read").onclick = () => inspect(false);
$("read-proxy").onclick = () => {
  if (!$("key").reportValidity()) return;
  perform(async () => {
    const row = await action({action:"read-proxy",key:$("key").value});
    $("result").textContent = "Чтение через proxy · "+(row.code === "OK" ? JSON.stringify(row.value) : row.code);
  });
};
new ResizeObserver(() => { if (state) { drawMap(); drawChart(); } }).observe($("map"));

async function poll() {
  await refresh();
  if (location.hash !== "#replicas" && online && !pending && watchedKey && $("watch").checked) {
    try { await readKey(watchedKey,false); } catch { /* The next poll retries the read. */ }
  }
  setTimeout(poll,state?.dashboard?.operation?.phase === "RUNNING" ? 200 : 700);
}
function changeView() {
  const table = location.hash === "#replicas";
  document.body.classList.toggle("table-view",table);
  if (!table) {
    $("detail").close();
    if (document.fullscreenElement) document.exitFullscreen();
  }
  display();
  if (!table && state) selectShard(selectedShard);
}
window.addEventListener("hashchange",changeView);
changeView();
poll();
