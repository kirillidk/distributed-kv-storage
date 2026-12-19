"use strict";

// Keep row and button identities stable while the dashboard polls the cluster.
const replicaTable = (() => {
  const el = id => document.getElementById(id);
  const dialog = el("detail"), rows = [];
  const hosted = new Map();
  let issuesOnly = false, current = 0, instance = 0;

  function element(tag,text) {
    const node = document.createElement(tag);
    node.textContent = text;
    return node;
  }

  function cell(parent, label, onClick) {
    const button = element("button","");
    button.append(element("strong",label),element("span",""));
    button.onclick = onClick;
    parent.append(button);
    return button;
  }

  function build() {
    const columns = [...new Set(state.shards.flatMap(s => s.replicas.map(r => r.column)))].sort();
    for (const column of columns) {
      const header = element("th","Колонка "+column);
      header.scope = "col";
      el("column-head").append(header);
    }
    for (const s of state.shards) {
      for (const r of s.replicas) {
        if (!hosted.has(r.node)) hosted.set(r.node,[]);
        hosted.get(r.node).push(s.id);
      }
    }
    state.shards.forEach((s,index) => {
      const tr = document.createElement("tr"), th = document.createElement("th");
      th.scope = "row";
      tr.append(th);
      const label = cell(th,s.id,() => openDetail(index));
      const cells = columns.map(column => {
        const td = tr.insertCell();
        const pos = s.replicas.findIndex(r => r.column === column);
        if (pos < 0) {
          td.textContent = "—";
          return null;
        }
        const node = s.replicas[pos].node;
        const button = cell(td,state.nodes[node].name,() => openDetail(index,node));
        const count = hosted.get(node).length;
        if (count > 1) {
          td.classList.add("shared");
          const badge = element("small","×"+count);
          badge.title = "Шардов на инстансе: "+count;
          button.firstChild.append(badge);
        }
        return {node,pos,td,button};
      });
      const names = [s.id,...s.replicas.map(r => state.nodes[r.node].name)];
      rows.push({tr,label,cells,search:names.join(" ").toLowerCase()});
      el("matrix").append(tr);
    });
  }

  function replicaStatus(r) {
    const n = state.nodes[r.node];
    if (!n.running) return ["off","Остановлен"];
    if (n.isolated) return ["isolated","Изоляция"];
    if (!r.ready) return ["waiting","Не готова"];
    return r.leader ? ["leader","Лидер"] : ["ready","Реплика"];
  }

  function paint(button,kind,label) {
    if (button.dataset.kind !== kind) button.dataset.kind = kind;
    if (button.lastChild.textContent !== label) button.lastChild.textContent = label;
  }

  function render(locked) {
    if (!rows.length) build();
    const query = el("filter").value.trim().toLowerCase();
    let shown = 0, problems = 0;
    rows.forEach(({tr,label,cells,search},i) => {
      const s = state.shards[i], quorum = hasQuorum(s);
      const election = s.replicas.filter(r => r.leader).length !== 1;
      const impaired = s.replicas.some(r => !r.ready || state.nodes[r.node].isolated || !state.nodes[r.node].running);
      const issue = !quorum || impaired || election;
      if (issue) problems++;
      tr.hidden = (issuesOnly && !issue) || !search.includes(query);
      if (tr.hidden) return;
      shown++;
      paint(label,!quorum ? "off" : issue ? "waiting" : "normal",
        !quorum ? "Нет кворума" : election ? "Выборы" : impaired ? "Сбой" : "");
      cells.forEach((entry,k) => {
        if (!entry) return;
        const {node,pos,td,button} = entry;
        const r = s.replicas[pos];
        // Instance boundaries are independent in each column, even after filtering.
        const prev = rows[i-1];
        td.classList.toggle("continued",!!prev && !prev.tr.hidden && prev.cells[k]?.node === node);
        paint(button,...replicaStatus(r));
      });
    });
    el("table-count").textContent = !online ? "Нет соединения" :
      (state.busy ? "Проверка данных · " : "")+shown+" из "+rows.length;
    el("issues").textContent = "Проблемные · "+problems;
    el("no-matches").hidden = shown !== 0;
    if (dialog.open) updateDetail(locked);
  }

  function openDetail(index,node) {
    current = index;
    const s = state.shards[current];
    instance = node ?? (s.replicas.find(r => r.leader) || s.replicas[0]).node;
    el("detail-error").hidden = true;
    el("siblings").replaceChildren();
    for (const r of s.replicas) {
      cell(el("siblings"),state.nodes[r.node].name,() => {
        instance = r.node;
        updateDetail(!online || pending || state.busy);
      });
    }
    updateDetail(!online || pending || state.busy);
    dialog.showModal();
  }

  function updateDetail(locked) {
    const s = state.shards[current], n = state.nodes[instance];
    const r = s.replicas.find(r => r.node === instance);
    const latest = s.history?.at(-1);
    el("detail-title").textContent = "Шард "+s.id;
    el("detail-summary").textContent = !online ? "Нет соединения" :
      (hasQuorum(s) ? "Есть кворум" : "Нет кворума")+" · "+(latest?.ok || 0)+" подтверждено/с · "+(latest?.failed || 0)+" ошибок/с";
    s.replicas.forEach((other,i) => {
      const button = el("siblings").children[i];
      paint(button,...replicaStatus(other));
      button.setAttribute("aria-pressed",String(other.node === instance));
    });
    const fields = [
      ["Инстанс",n.name],["Колонка",r.column],
      ["Процесс",n.running ? "Запущен" : "Остановлен"],
      ["Сеть",state.direct_peers ? "Прямые соединения · изоляция недоступна" : n.isolated ? "Изоляция" : "Подключена"],
      ["Реплика",!n.running ? "Недоступна" : !r.ready ? "Не готова" : r.leader ? "Лидер" : "Готова"],
      ["Применено",n.running && r.ready ? r.offset.toLocaleString("ru-RU")+" Б" : "—"]
    ];
    const affected = hosted.get(instance);
    el("affected").hidden = affected.length === 1;
    el("affected").textContent = "Действия с инстансом затронут все его шарды ("+affected.length+"): "+affected.join(", ");
    el("detail-info").replaceChildren(...fields.flatMap(([label,value]) => [element("dt",label),element("dd",value)]));
    el("detail-network").textContent = n.isolated ? "Вернуть в сеть" : "Изолировать узел";
    el("detail-power").textContent = n.running ? "Остановить узел" : "Запустить узел";
    el("detail-power").className = n.running ? "danger" : "primary";
    el("detail-network").disabled = locked || state.direct_peers;
    el("detail-power").disabled = locked;
  }

  el("filter").oninput = () => { if (state) display(); };
  el("issues").onclick = () => {
    issuesOnly = !issuesOnly;
    el("issues").setAttribute("aria-pressed",String(issuesOnly));
    display();
  };
  el("dismiss").onclick = () => dialog.close();
  el("detail-network").onclick = () => perform(() => action({action:state.nodes[instance].isolated ? "reconnect" : "isolate",index:instance}));
  el("detail-power").onclick = () => perform(() => action({action:state.nodes[instance].running ? "kill" : "start",index:instance}));
  el("diagram").onclick = () => {
    dialog.close();
    initTopology();
    selected = instance;
    selectShard(current);
    location.hash = "top";
  };
  el("expand").hidden = !document.fullscreenEnabled;
  el("expand").onclick = async () => {
    try {
      if (document.fullscreenElement) await document.exitFullscreen();
      else await document.documentElement.requestFullscreen();
    } catch {
      el("expand").hidden = true;
    }
  };
  document.addEventListener("fullscreenchange",() => {
    el("expand").textContent = document.fullscreenElement ? "Свернуть" : "На весь экран";
  });
  return {render};
})();
