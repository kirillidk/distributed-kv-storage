"use strict";

const finalDashboard = (() => {
  const el = id => document.getElementById(id);
  const number = value => value == null ? "—" : typeof value === "string" && /^\d+$/.test(value)
    ? BigInt(value).toLocaleString("ru-RU") : Number(value).toLocaleString("ru-RU");
  const bytes = value => value == null ? "—" : number(value) + " Б";
  const mib = value => value == null ? "—" : Number(value) >= 9223372036854775000 ? "Без лимита" :
    (Number(value) / 1048576).toLocaleString("ru-RU", {maximumFractionDigits: 1}) + " МиБ";
  const short = value => value ? value.slice(0,8) : "—";
  const get = (shard,node) => state.dashboard?.replicas?.[state.nodes[node]?.name]?.[shard];
  const change = (kind,shard,node) => state.dashboard?.[kind]?.[state.nodes[node]?.name]?.[shard];
  const isLeader = r => !!r?.has_quorum && r.leader_id === r.node_id;
  function role(r, isolated) {
    if (!r) return "—";
    if (r.leader_id !== r.node_id) return r.leader_id ? "Реплика" : "Нет лидера";
    if (isolated) return "Прежний лидер";
    return isLeader(r) ? "Лидер" : "Без кворума";
  }
  const readiness = r => !r ? "Нет статуса" : r.ready ? "Готова" : r.pid === "0" ? "Запуск" : "Догоняет WAL";

  function render(locked) {
    if (!state.final_demo) return;
    el("replicas").classList.add("final-demo");
    const view = state.dashboard, op = view?.operation;
    $("rollout").hidden = false;
    $("final-panels").hidden = false;
    const adding = Object.keys(op?.joins || {}).length > 0;
    const column = view?.joining_column?.toUpperCase();
    const addition = column ? "Колонка "+column : "Добавление колонки";
    const rows = Object.values(view?.replicas || {}).flatMap(Object.values);
    const total = state.shards.reduce((n,s) => n+s.replicas.length,0);
    const ready = rows.filter(r => r.ready).length;
    const phases = {RUNNING:"Выполняется",COMPLETED:"Завершено",FAILED:"Ошибка"};
    el("rollout-phase").textContent = !online || !view?.coordinator_ok ? "Координатор обновлений недоступен" : (adding ? addition+" · " : "") + (phases[op?.phase] || "Исходная конфигурация");
    el("rollout-phase").dataset.phase = view?.coordinator_ok ? op?.phase || "" : "unavailable";
    el("rollout-generation").textContent = "Поколение " + (view?.coordinator_ok ? number(op?.generation || "0") : "—");
    el("rollout-progress").textContent = (op ? "Применено " + op.completed + " из " + op.total + " · " : "") + "Готовы " + (rows.length ? ready : "—") + " из " + total;
    el("current-revision").textContent = short(view?.current_revision); el("current-revision").title = view?.current_revision || "";
    el("target-revision").textContent = short(op?.revision); el("target-revision").title = op?.revision || "";
    const changed = Object.values(view?.changes || {}).reduce((n,r) => n+Object.keys(r).length,0);
    el("rollout-changed").textContent = view?.has_baseline ? "Замен в поколении "+number(view.comparison_generation)+" · "+changed : Number(view?.comparison_generation) > 0 ? "Сравнение PID недоступно" : "";
    el("rollout-error").hidden = op?.phase !== "FAILED";
    el("rollout-error").textContent = op?.phase === "FAILED" ? [op.failed_shard_id,op.failed_node_id,op.error].filter(Boolean).join(" · ") : "";

    const selector = el("compare-shard");
    if (!selector.options.length) state.shards.forEach(s => selector.add(new Option(s.id,s.id)));
    const shard = state.shards.find(s => s.id === selector.value) || state.shards[0];
    if (!shard) return;
    const replicas = ["b","c"].map(column => {
      const member = shard.replicas.find(r => r.column === column);
      return member ? get(shard.id,member.node) : null;
    });
    const comparable = online && state.rate === 0 && state.active_load === 0 && view?.settled?.[shard.id] &&
      replicas.every(r => r?.metrics?.logical != null && r.metrics.stored != null) &&
      replicas[0].metrics.logical === replicas[1].metrics.logical &&
      replicas[0].applied_offset === replicas[1].applied_offset;
    el("compare-state").textContent = !online || !view?.replicas || !Object.keys(view.replicas).length ? "Нет свежих данных" : state.rate ? "Нагрузка идёт · объёмы могут различаться" :
      state.active_load ? "Завершаем записи" : !view?.settled?.[shard.id] ? "Ждём догона реплик" :
      comparable ? "Общий offset " + number(replicas[0].applied_offset) : "Нет сопоставимых замеров";
    el("compare-state").classList.toggle("caught-up",!!comparable);
    replicas.forEach((r,i) => {
      const prefix = i ? "c" : "b", m = r?.metrics;
      el(prefix+"-mode").textContent = m?.compression || "—";
      el(prefix+"-logical").textContent = bytes(m?.logical); el(prefix+"-stored").textContent = bytes(m?.stored);
      el(prefix+"-limit").textContent = mib(m?.memory_limit); el(prefix+"-rss").textContent = bytes(m?.rss);
      el(prefix+"-saved").textContent = comparable && Number(m.logical) > 0 ? (100*(1-Number(m.stored)/Number(m.logical))).toLocaleString("ru-RU",{maximumFractionDigits:1})+"%" : "—";
    });
    el("table-load-title").textContent = "Запись · "+shard.id;
    const latest = shard.history?.at(-1);
    for (const [id,key] of [["table-ok","ok"],["table-errors","failed"],["table-timeouts","timeouts"],["table-skips","skipped"]]) el(id).textContent = number(loadSample(latest,key));
    el("table-p95").textContent = latest?.ok ? Number(latest.p95).toLocaleString("ru-RU",{maximumFractionDigits:1})+" мс" : "—";
    el("table-load-label").textContent = state.rate ? state.rate+" попыток/с на кластер" : state.active_load ? "Завершаем записи" : "Пауза";
    el("table-load").textContent = state.rate ? "Остановить" : "Запустить"; el("table-load").disabled = locked;
    drawLoadChart(el("table-chart"),shard.history || []);
  }

  function details(shard,node) {
    const r=get(shard,node), m=r?.metrics;
    return [
      ["Роль",role(r,state.nodes[node].isolated)],["Готовность движка",readiness(r)],["Билд движка",r?.build || "—"],["Ожидаемый билд",r?.expected_build || "—"],
      ["PID сейчас",r?.pid === "0" ? "—" : r?.pid || "—"],
      ["PID при обновлении",change("changes",shard,node) ? change("changes",shard,node).before+" → "+change("changes",shard,node).after : "—"],
      ["PID при перезапуске",change("restarts",shard,node) ? change("restarts",shard,node).before+" → "+change("restarts",shard,node).after : "—"],
      ["Сжатие",m?.compression || "—"],["Лимит Go",mib(m?.memory_limit)],["RSS процесса",bytes(m?.rss)],
      ["Логический объём значений",bytes(m?.logical)],["Объём хранения значений",bytes(m?.stored)],
      ["Ревизия движка",short(r?.engine_revision)],["Версия сборки",m?.version || "—"],
      ["Применено",bytes(r?.applied_offset)],["Подтверждено Raft",bytes(r?.commit_offset)],["Граница восстановления",bytes(r?.recovery_offset)],
      ["Отставание от commit",r ? bytes((BigInt(r.commit_offset) > BigInt(r.applied_offset) ? BigInt(r.commit_offset)-BigInt(r.applied_offset) : 0n).toString()) : "—"],["Терм Raft",r?.term || "—"],["Последняя ошибка",r?.error || "—"]
    ];
  }
  el("compare-shard").onchange = () => display();
  el("table-load").onclick = () => perform(() => action({action:"load",rate:state.rate ? 0 : state.default_load_rate}));
  return {render,get,change,isLeader,role,readiness,details};
})();
