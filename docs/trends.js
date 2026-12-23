"use strict";

// Compare arbitrary literal phrases with the same FTS5 query used by the daily cache.
// Only retrieve counts by month and office. All filtering and charting is local.
const trendExamples = [
  ["Climate", "climate change, global warming, climate crisis"],
  ["Health care", "Affordable Care Act, Obamacare"],
  ["Technology", "artificial intelligence, ChatGPT"]
];
const trendColors = ["#255693", "#b54c19", "#00786d", "#814893", "#925e00"];
const trendService = "https://dpwillis-congress-press-search.hf.space/press.json";
const trendCache = new Map();
let trendSQL, trendSnapshot, trendObserver, trendRequest;

function parsePhrases(input) {
  const unique = new Map();
  for (const part of input.split(",")) {
    const term = part.trim().replace(/\s+/g," ");
    if (!term) continue;
    if (term.length > 100 || !/[\p{L}\p{N}]/u.test(term)) {
      throw new Error("Use 1–100 characters and at least one letter or number in each phrase.");
    }
    unique.set(term.toLowerCase(), term);
  }
  if (!unique.size || unique.size > trendColors.length) {
    throw new Error("Enter one to five phrases separated by commas.");
  }
  return [...unique.values()];
}

async function trendQuery(sql, signal, bindings={}) {
  const args = new URLSearchParams({sql, _shape:"array", ...bindings});
  const res = await fetch(trendService + "?" + args, {
    signal:AbortSignal.any([signal,AbortSignal.timeout(30000)])
  });
  if (!res.ok) throw new Error("Search could not finish. Try again or use a more specific phrase.");
  const rows = await res.json();
  if (!Array.isArray(rows)) throw new Error("Unexpected search response. Try again.");
  return rows;
}

async function searchTrends(term, signal, detail) {
  if (!trendSQL) {
    const res = await fetch("trends.sql", {signal});
    if (!res.ok) throw new Error("The search query could not be loaded. Reload this page.");
    trendSQL = await res.text();
  }
  let sql = term ? trendSQL.replaceAll("/*fts ", "").replaceAll(" */", "") : trendSQL;
  if (detail) {
    sql = sql.split("-- Monthly totals")[0] + `
      SELECT r.date, r.title, r.url, n.member, n.party_code, n.region
      FROM normalized n JOIN releases r ON r.rowid = n.id
      WHERE n.month BETWEEN :start AND :end
        AND (:party='' OR n.party_code=:party)
        AND (:state='' OR n.region=:state)
        AND (:chamber='' OR n.house=:chamber)
      ORDER BY r.date DESC, r.url LIMIT 10 OFFSET :offset`;
  }
  if (!term) {
    // Datasette limits each SQL statement to eight seconds. Scan by rowid in
    // bounded pages when the daily cache is missing or behind the live index.
    const [{last}] = await trendQuery("SELECT max(rowid) AS last FROM releases",signal);
    const pageSQL = sql.replace("WHERE /*fts", "WHERE r.rowid BETWEEN :lo AND :hi AND /*fts");
    const rows = [];
    const size = 150000;
    for (let lo=1; lo<=last; lo+=size) {
      const page = await trendQuery(pageSQL,signal,{lo,hi:lo+size-1});
      for (const row of page) rows.push({...row,counts:JSON.parse(row.counts)});
    }
    // A month can span pages. aggregateTrends sums counts and unions member IDs.
    return rows.sort((a,b) => a.month.localeCompare(b.month));
  }
  // SQL parameters and the FTS phrase grammar have separate escaping rules.
  const rows = await trendQuery(sql,signal,{...detail,phrase:'"' + term.replaceAll('"','""') + '"'});
  return detail ? rows : rows.map(row => ({...row, counts:JSON.parse(row.counts)}));
}

async function trendSeries(terms, signal) {
  if (manifest.trends && !trendSnapshot) {
    try {
      trendSnapshot = await load(manifest.trends);
    } catch {
      // A failed or missing build cache should not prevent live searches.
      trendSnapshot = {};
    }
  }
  if (signal.aborted) return;
  const keys = ["", ...terms.map(t => t.toLowerCase())];
  // Presets remain available during a search service restart.
  if (trendSnapshot && keys.every(k => Object.hasOwn(trendSnapshot,k))) {
    return keys.map(k => trendSnapshot[k]);
  }
  // The daily Space restart and Pages publication can finish in either order.
  // Never divide fresh results by an older monthly population.
  for (let attempt=0; attempt<2; attempt++) {
    const data = [];
    for (const key of keys) {
      let rows = trendCache.get(key);
      if (!rows && attempt===0 && Object.hasOwn(trendSnapshot || {},key)) rows = trendSnapshot[key];
      if (!rows) {
        rows = await searchTrends(key,signal);
        trendCache.set(key,rows);
        if (trendCache.size > 18) trendCache.delete(trendCache.keys().next().value);
      }
      if (signal.aborted) return;
      data.push(rows);
    }
    if (data.every(rows => rows.every(row => row.version === data[0][0]?.version))) return data;
    trendCache.clear();
  }
  throw new Error("The search index is updating. Please retry shortly.");
}

function aggregateTrends(series, {from,to,party,chamber,state,interval}) {
  const step = {month:1, quarter:3, year:12}[interval];
  const lastMonth = series[0].at(-1).month;
  const buckets = [];
  for (let year=from; year<=to; year++) {
    for (let m=1; m<=12; m+=step) {
      const month = year + "-" + String(m).padStart(2,"0");
      if (month > lastMonth) break;
      const label = step === 12 ? String(year) : step === 3 ? year + " Q" + Math.ceil(m/3) : month;
      const end = year + "-" + String(m+step-1).padStart(2,"0");
      buckets.push({label, start:month, end, counts:series.map(() => 0), members:series.map(() => new Set())});
    }
  }
  series.forEach((rows,i) => {
    for (const {month,counts} of rows) {
      const offset = (+month.slice(0,4)-from)*12 + +month.slice(5,7)-1;
      const bucket = buckets[Math.floor(offset/step)];
      if (!bucket) continue;
      for (const [id,p,s,c,n] of counts) {
        if ((party && p !== party) || (state && s !== state) || (chamber && c !== chamber)) continue;
        bucket.counts[i] += n;
        bucket.members[i].add(id);
      }
    }
  });
  return buckets.map(({label,start,end,counts,members}) => ({
    label, start, end, base:counts[0], counts:counts.slice(1), members:members.slice(1).map(ids => ids.size)
  }));
}

function trendValue(row,i,metric) {
  if (!row.base) return null;
  if (metric === "share") return 100*row.counts[i]/row.base;
  return metric === "members" ? row.members[i] : row.counts[i];
}

function trendFormat(value,metric) {
  if (value === null) return "—";
  if (metric !== "share") return number(value);
  if (value > 0 && value < .01) return "<0.01%";
  return +value.toFixed(2) + "%";
}

function trendChart(rows, terms, filters) {
  const {metric} = filters;
  const host = $("trend-chart");
  const detail = $("trend-detail");
  const labels = terms.map((term,i) =>
    `<span class="phrase" style="--series:${trendColors[i]}">${html(term)}</span>`);
  const values = terms.map((_,i) => rows.map(row => trendValue(row,i,metric)));
  const peak = Math.max(1e-5,...values.flat().filter(v => v !== null));
  const magnitude = Math.pow(10,Math.floor(Math.log10(peak / 4)));
  const unit = [1,2,2.5,5,10].map(n => n*magnitude).find(n => n*4 >= peak) || 10*magnitude;
  const max = 4*Math.max(metric === "share" ? .01 : 1, metric === "share" ? unit : Math.ceil(unit));
  const height = 260, top = 14, bottom = 225, left = 65;
  let selected = rows.findLastIndex(row => row.base);
  function draw() {
    const width = host.clientWidth;
    if (!width) return;
    const right = width-32;
    const x = i => rows.length===1 ? (left+right)/2 : left+(right-left)*i/(rows.length-1);
    const y = n => bottom-(bottom-top)*n/max;
    const grid = Array.from({length:5},(_,i) => {
      const v = i*max/4;
      return `<line x1="${left}" y1="${y(v)}" x2="${right}" y2="${y(v)}" stroke="#d9dfe7"/>
        <text x="${left-8}" y="${y(v)+4}" text-anchor="end">${html(trendFormat(v,metric))}</text>`;
    }).join("");
    const spacing = filters.interval === "year" ? 44 : 76;
    const tickCount = Math.min(rows.length,Math.max(2, Math.floor((right-left)/spacing)+1));
    const ticks = Array.from({length:tickCount},(_,t) => {
      const i = Math.round(t*(rows.length-1)/Math.max(1,tickCount-1));
      return `<text x="${x(i)}" y="248" text-anchor="middle">${rows[i].label}</text>`;
    }).join("");
    const lines = values.map((series,i) => {
      let d = "", points = "";
      series.forEach((value,j) => {
        if (value === null) return;
        d += (series[j-1] == null ? "M" : "L") + x(j) + " " + y(value);
        if (rows.length < 40 || (series[j-1] == null && series[j+1] == null)) {
          points += `<circle cx="${x(j)}" cy="${y(value)}" r="3"/>`;
        }
      });
      return `<g fill="${trendColors[i]}"><path d="${d}" fill="none" stroke="${trendColors[i]}" stroke-linejoin="round" stroke-width="2.5"/>${points}</g>`;
    }).join("");
    host.innerHTML = `<svg width="100%" height="${height}" aria-hidden="true">${grid}${ticks}${lines}<g id="cursor"></g></svg>`;
    function inspect(i) {
      selected = Math.min(rows.length-1,Math.max(0,i));
      const row = rows[selected];
      $("cursor").innerHTML = `<line x1="${x(selected)}" x2="${x(selected)}" y1="${top}" y2="${bottom}" stroke="#6a7381" stroke-dasharray="4 4"/>` +
        (row.base ? values.map((v,j)=>`<circle fill="${trendColors[j]}" stroke="white" stroke-width="1.5" cx="${x(selected)}" cy="${y(v[selected])}" r="5"/>`).join("") : "");
      detail.innerHTML = `<strong>${row.label} · ${row.base ? number(row.base)+" releases" : "No coverage"}</strong>
        <div class="controls">${labels.map((s,j)=>`<span>${s} <b>${html(trendFormat(values[j][selected],metric))}</b></span>`).join("")}</div>`;
      host.setAttribute("aria-valuenow",selected);
      host.setAttribute("aria-valuetext",detail.innerText);
    }
    host.onpointermove = host.onpointerdown = e => inspect(rows.length===1 ? 0 :
      Math.round((e.clientX-host.getBoundingClientRect().left-left)/(right-left)*(rows.length-1)));
    host.onclick = () => showTrendReleases(rows[selected],terms,filters);
    host.onkeydown = e => {
      if (e.key === "Enter") host.onclick();
      const positions = {ArrowRight:selected+1,ArrowLeft:selected-1,Home:0,End:rows.length-1};
      if (Object.hasOwn(positions,e.key)) {
        e.preventDefault();
        inspect(positions[e.key]);
      }
    };
    inspect(selected);
  }
  trendObserver = new ResizeObserver(draw);
  trendObserver.observe(host);
  draw();
}

function trendTable(rows,terms,metric) {
  const headers = ["Period","All releases",...terms];
  const cells = rows.map(row => [row.label,number(row.base),...terms.map((_,i) =>
    trendFormat(trendValue(row,i,metric),metric))]);
  return `<details><summary>Data table · ${rows.length} periods</summary>
    <div class="scroll-table"><table><thead><tr>${headers.map(h=>`<th>${html(h)}</th>`).join("")}</tr></thead>
    <tbody>${cells.map(row=>`<tr>${row.map(c=>`<td>${html(c)}</td>`).join("")}</tr>`).join("")}</tbody></table></div></details>`;
}

function trendCSV(rows,terms,{party,chamber,state}) {
  const records = [["Period","Party","Chamber","State","Phrase","Total releases","Matching releases","Share (%)","Distinct members"]];
  for (const row of rows) terms.forEach((term,i) => {
    records.push([row.label,party || "All",chamber || "All",state || "All",term,row.base,row.base ? row.counts[i] : "",
      row.base ? trendValue(row,i,"share").toFixed(6) : "",row.base ? row.members[i] : ""]);
  });
  return records.map(row => row.map(cell => {
    const value = String(cell).replace(/^[=+@-]/,"'$&").replaceAll('"','""');
    return '"' + value + '"';
  }).join(",")).join("\r\n");
}

function downloadTrends(rows,terms,filters) {
  const csv = trendCSV(rows,terms,filters);
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([csv],{type:"text/csv;charset=utf-8"}));
  a.download = "congress-press-trends.csv";
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href),1000);
}

async function showTrends(current) {
  trendRequest?.abort();
  trendRequest = new AbortController();
  const {signal} = trendRequest;
  trendObserver?.disconnect();
  $("stats").innerHTML = "";
  $("workspace").hidden = false;
  $("status").textContent = "";
  const input = params.get("phrases") ?? trendExamples[0][1];
  $("panel").innerHTML = `
    <form id="trend-form">
      <div class="controls filters">
        <label class="grow">Phrases separated by commas (up to five)
          <input id="phrases" type="search" maxlength="510" placeholder="e.g. climate change, global warming">
        </label>
        <button class="primary" type="submit">Compare</button>
      </div>
      <div class="controls examples">Examples ${trendExamples.map(([label],i) =>
        `<button type="button" data-example="${i}" class="link">${label}</button>`).join("")}</div>
    </form>
    <p class="note">Searches titles and full text for consecutive words. Each release counts once per phrase. <a href="#method">How it works</a></p>
    <p id="trend-message" role="status">Loading monthly counts…</p>
    <div id="trend-output" hidden>
      <div class="controls filters" id="trend-filters">
        <label>Party<select id="party"><option value="">All parties</option><option value="D">Democratic</option><option value="R">Republican</option><option value="I">Independent</option></select></label>
        <label>Chamber<select id="chamber"><option value="">Both chambers</option><option value="H">House</option><option value="S">Senate</option></select></label>
        <label>State / territory<select id="state"><option value="">All states</option></select></label>
        <label>Interval<select id="interval"><option value="year">Yearly</option><option value="quarter">Quarterly</option><option value="month">Monthly</option></select></label>
        <label>Measure<select id="metric"><option value="share">Share of releases</option><option value="count">Release count</option><option value="members">Distinct members</option></select></label>
      </div>
      <div id="trend-results"></div>
    </div>`;
  $("phrases").value = input;
  const submit = value => {
    try {
      const terms = parsePhrases(value);
      navigate({phrases:terms.join(", ")});
    } catch (error) {
      $("trend-message").textContent = error.message;
    }
  };
  $("trend-form").onsubmit = e => {
    e.preventDefault();
    submit($("phrases").value);
  };
  for (const button of document.querySelectorAll("[data-example]")) {
    button.onclick = () => submit(trendExamples[button.dataset.example][1]);
  }
  $("from").disabled = $("to").disabled = true;
  let terms,series;
  try {
    terms = parsePhrases(input);
    series = await trendSeries(terms,signal);
    if (current !== revision || signal.aborted) return;
    if (!series[0].length) throw new Error("No monthly totals available.");
  } catch (error) {
    if (current !== revision || signal.aborted) return;
    $("trend-message").textContent = error instanceof TypeError
      ? "The search service is unavailable. Retry Compare or choose a saved example." : error.message;
    return;
  }

  const all = series[0];
  const first = +all[0].month.slice(0,4), last = +all.at(-1).month.slice(0,4);
  const states = new Set();
  for (const row of all) for (const entry of row.counts) if (entry[2]) states.add(entry[2]);
  for (const state of [...states].sort()) $("state").add(new Option(state,state));
  for (const id of ["from","to"]) {
    $(id).disabled = false;
    $(id).replaceChildren();
    for (let year=first; year<=last; year++) $(id).add(new Option(year,year));
    $(id).value = id === "from" ? Math.min(last, Math.max(first,2013)) : last;
  }
  const ids = ["from","to","party","chamber","state","interval","metric"];
  for (const id of ids) {
    if ([...$(id).options].some(opt => opt.value === params.get(id))) $(id).value = params.get(id);
    $(id).onchange = () => {
      if (+$("from").value > +$("to").value) $(id==="to" ? "from" : "to").value = $(id).value;
      update();
    };
  }
  if (+$("from").value > +$("to").value) $("to").value = $("from").value;
  $("trend-message").textContent = "";
  $("trend-output").hidden = false;

  function update() {
    trendObserver?.disconnect();
    const filters = Object.fromEntries(ids.map(id => [id,$(id).value]));
    filters.from = +filters.from;
    filters.to = +filters.to;
    const {metric} = filters;
    params = new URLSearchParams({view:"trends",phrases:terms.join(", ")});
    for (const [key,value] of Object.entries(filters)) if (value) params.set(key,value);
    history.replaceState(null,"","?" + params);
    $("feedback").textContent = "";
    const rows = aggregateTrends(series,filters);
    const base = total(rows.map(r=>r.base));
    const totals = terms.map((_,i) => total(rows.map(r=>r.counts[i])));
    $("stats").innerHTML = [[number(base),"Releases in scope"],[terms.length,"Phrases"],
      [all.at(-1).month,"Latest indexed month"]].map(([value,label]) =>
      `<div class="stat"><b>${html(value)}</b><small>${label}</small></div>`).join("");
    if (!base) {
      $("trend-results").innerHTML = '<p class="box">No releases for these filters and years. Try expanding the range or clearing a filter.</p>';
      return;
    }
    const summary = terms.map((term,i)=>`<span class="phrase" style="--series:${trendColors[i]}">${html(term)} · ${number(totals[i])}</span>`).join("");
    $("trend-results").innerHTML = `
      <section class="box">
        <div class="row"><h3>${$("metric").selectedOptions[0].text} by ${{year:"year",quarter:"quarter",month:"month"}[filters.interval]}</h3>
          <button type="button" id="trend-csv">Download CSV</button></div>
        <p class="note">Matching releases across the selected years</p>
        <div class="controls trend-legend">${summary}</div>
        ${totals.some(n=>n) ? `
          <div id="trend-chart" tabindex="0" role="slider" aria-label="Inspect period with the arrow keys" aria-valuemin="0" aria-valuemax="${rows.length-1}"></div>
          <div id="trend-detail"></div>
          <p class="note">Click a period on the chart or use the arrow keys and press Enter to see matching releases.</p>
          <div id="trend-releases" hidden></div>` : '<p>No matching releases. Try another phrase or broaden the filters.</p>'}
      </section>
      <p class="note">Gaps indicate no coverage. The latest interval may be incomplete. Coverage is sparse before 2013.</p>
      ${trendTable(rows,terms,metric)}`;
    $("trend-csv").onclick = () => downloadTrends(rows,terms,filters);
    if (totals.some(n=>n)) trendChart(rows,terms,filters);
  }
  update();
}

async function showTrendReleases(row,terms,{state,party,chamber},index,offset=0) {
  const host = $("trend-releases");
  host.hidden = false;
  const selected = index ?? row.counts.findIndex(n => n > 0);
  host.innerHTML = `<div class="row"><h3>Matching releases · ${row.label}</h3>
    <button type="button" class="link">Close</button></div>`;
  host.querySelector("button").onclick = () => {
    host.hidden = true;
    $("trend-chart").focus();
  };
  if (selected < 0) {
    host.insertAdjacentHTML("beforeend", row.base ? "No matches this period." : "No archive coverage this period.");
    return;
  }
  const tabs = document.createElement("div");
  tabs.className = "controls";
  terms.forEach((term,i) => {
    if (!row.counts[i]) return;
    const button = document.createElement("button");
    button.textContent = term + " (" + number(row.counts[i]) + ")";
    button.setAttribute("aria-pressed",i===selected);
    if (i===selected) button.className = "primary";
    button.onclick = () => showTrendReleases(row,terms,{state,party,chamber},i);
    tabs.append(button);
  });
  const list = document.createElement("div");
  list.setAttribute("role","status");
  list.textContent = "Loading releases…";
  host.append(tabs,list);
  host.scrollIntoView({block:"nearest"});
  try {
    const records = await searchTrends(terms[selected],trendRequest.signal,
      {start:row.start,end:row.end,party,state,chamber,offset});
    if (!list.isConnected) return;
    if (!records.length) {
      list.textContent = "The search index has changed. Reload to refresh the counts.";
      return;
    }
    list.innerHTML = `<ul class="list">${records.map(r =>
      `<li class="release"><small>${dateLabel(r.date)}<br>${html(r.party_code)}–${html(r.region)}</small>
       <a href="${html(/^https?:\/\//i.test(r.url) ? r.url : "#")}">${html(r.title || "Untitled release")}</a></li>`).join("")}</ul>`;
    const pages = document.createElement("div");
    pages.className = "controls";
    for (const [label,move] of [["← Previous",-10],["Next →",10]]) {
      if (offset+move < 0 || offset+move >= row.counts[selected]) continue;
      const button = document.createElement("button");
      button.textContent = label;
      button.onclick = () => showTrendReleases(row,terms,{state,party,chamber},selected,offset+move);
      pages.append(button);
    }
    list.append(pages);
    if (offset) host.scrollIntoView({block:"start"});
  } catch {
    list.textContent = "Could not load the releases. Select the phrase to retry.";
  }
}

if (typeof module !== "undefined") {
  module.exports = {parsePhrases, aggregateTrends, trendValue, trendCSV};
}
