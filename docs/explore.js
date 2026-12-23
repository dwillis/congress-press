"use strict";

const $ = id => document.getElementById(id);
const html = value => String(value).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
  .replaceAll(">", "&gt;").replaceAll('"', "&quot;");
const number = value => value.toLocaleString("en-US");
const percent = value => (100 * value).toFixed(1) + "%";
const total = values => values.reduce((a, b) => a + b, 0);
const dateLabel = day => new Date(day + "T00:00:00Z").toLocaleDateString("en-US",
  {month: "short", day: "numeric", year: "numeric", timeZone: "UTC"});
const normalize = text => text.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase();
const views = ["profile", "similar", "copies", "trends"];
let manifest, profiles, groups, period, view, member, members, params, historyRows;
let revision = 0;
const cache = new Map();

async function load(file) {
  if (cache.has(file)) return cache.get(file);
  const response = await fetch("explore-data/" + file);
  if (!response.ok) throw new Error(file + " " + response.status);
  let data;
  if (file.endsWith(".gz")) {
    // A server may already have expanded the file via Content-Encoding.
    const bytes = new Uint8Array(await response.arrayBuffer());
    const body = new Blob([bytes]).stream();
    data = await new Response(bytes[0] === 31 && bytes[1] === 139 ?
      body.pipeThrough(new DecompressionStream("gzip")) : body).json();
  } else {
    data = await response.json();
  }
  if (cache.size >= 8) cache.delete(cache.keys().next().value);
  cache.set(file, data);
  return data;
}

function url(changes) {
  const next = new URLSearchParams(params);
  for (const [key, value] of Object.entries(changes)) {
    if (!value) next.delete(key);
    else next.set(key, value);
  }
  return "?" + next;
}

function navigate(changes) {
  history.pushState(null, "", url(changes));
  render();
}

function tab(viewName, key) {
  const next = new URLSearchParams({period, view: viewName});
  if (key) next.set("member", key);
  return "?" + next;
}

function label(key) {
  const p = profiles[key];
  return p.name + " (" + p.party[0] + "–" + p.state + ", " + p.chamber + ")";
}

function memberLink(key) {
  return `<a href="${tab("profile", key)}">${html(profiles[key].name)}</a>`;
}

function updateChoices() {
  const query = normalize($("filter").value.trim());
  const stateCode = query.length === 2 && members.some(key => profiles[key].state.toLowerCase() === query);
  const choices = members.filter(key => stateCode ? profiles[key].state.toLowerCase() === query :
    normalize(label(key) + " " + profiles[key].party).includes(query));
  const select = $("member");
  select.replaceChildren();
  if (view === "copies" && !query) select.add(new Option("All offices", ""));
  else if (query) select.add(new Option(choices.length ? "Select a match (" + choices.length + ")" : "No matches", ""));
  for (const key of choices) select.add(new Option(label(key), key));
  if (!query) select.value = member;
  select.disabled = !choices.length;
}

function showError(error) {
  console.error(error);
  $("workspace").hidden = true;
  $("status").innerHTML = 'Unable to load Explore data. <a href="">Reload the page</a> or try another period. For local use, build the data and serve docs over HTTP.';
}

async function render() {
  const current = ++revision;
  params = new URLSearchParams(location.search);
  const periods = Object.keys(manifest.periods).reverse();
  period = periods.includes(params.get("period")) ? params.get("period") : periods[0];
  view = views.includes(params.get("view")) ? params.get("view") : "profile";
  const trends = view === "trends";
  $("period").value = period;
  for (const id of ["period-label", "find-label", "member-label"]) $(id).hidden = trends;
  $("range").hidden = $("trend-title").hidden = !trends;
  for (const name of views) {
    $(name).href = name === "trends" ? "?view=trends" : tab(name, "");
    if (view === name) $(name).setAttribute("aria-current", "page");
    else $(name).removeAttribute("aria-current");
  }
  $("feedback").textContent = "";
  $("status").textContent = "Loading…";
  $("workspace").hidden = true;
  try {
    if (trends) {
      document.title = "Phrase trends | Congress Press";
      await showTrends(current);
      return;
    }
    const [data, matches, historyData] = await Promise.all([load(period + ".json"),
      view === "copies" ? load(period + "-copies.json") : null,
      view === "profile" ? load("history.json") : null]);
    if (revision !== current) return;
    profiles = data;
    historyRows = historyData;
    groups = matches;
    members = Object.keys(data).sort((a, b) => profiles[a].name.localeCompare(profiles[b].name));
    const requested = params.get("member");
    member = members.includes(requested) ? requested : "";
    if (!member && view !== "copies") {
      member = members.includes("W000779") ? "W000779" :
        members.reduce((a, b) => data[a].total >= data[b].total ? a : b);
    }
    params.set("view", view);
    params.set("period", period);
    if (member) params.set("member", member);
    else params.delete("member");
    history.replaceState(null, "", url({}));
    const stats = manifest.periods[period];
    $("stats").innerHTML = [[number(stats.total), "Releases"], [number(stats.members), "Members"],
      [number(stats.groups), "Shared groups"], [dateLabel(stats.last), "Latest release"]]
      .map(([value, title]) => `<div class="stat"><b>${value}</b><small>${title}</small></div>`).join("");
    for (const name of ["profile", "similar"]) $(name).href = tab(name, member);
    $("filter").value = "";
    updateChoices();
    $("status").textContent = requested && !members.includes(requested)
      ? "No records for the requested member in these years. Showing the default selection." : "";
    $("workspace").hidden = false;
    document.title = (view === "copies" ? "Congressional Copy Machine" : profiles[member].name + " | " + $(view).textContent) + " | Congress Press";
    if (view === "profile") showProfile();
    if (view === "similar") showSimilar();
    if (view === "copies") await showCopies(current);
  } catch (error) {
    if (current === revision) showError(error);
  }
}

function heading(title, subtitle, links = "") {
  return `<div class="row heading"><div><h2>${html(title)}</h2><p class="note">${html(subtitle)}</p></div>${links}</div>`;
}

function chart(p, axis) {
  const subjects = axis === 0;
  const labels = subjects ? manifest.subjects : manifest.actions;
  const counts = subjects ? p.topics : p.actions;
  const rows = counts.map((count, i) => [labels[i], count]).filter(row => row[1]).sort((a,b) => b[1]-a[1]);
  const bars = rows.map(([title, count]) => `
    <div class="metric">
      <div class="row"><span>${html(title)}</span><strong>${number(count)} · ${percent(count/p.total)}</strong></div>
      <div class="track"><div style="width:${percent(count/p.total)}"></div></div>
    </div>`);
  return `<section class="box">
    <h3>${subjects ? "Policy subjects" : "Announcement types"}</h3>
    <p class="note">${number(p.tagged[axis])} of ${number(p.total)} releases matched at least one category.</p>
    ${bars.slice(0,5).join("")}
    ${bars.length > 5 ? `<details><summary>Show ${bars.length-5} more</summary>${bars.slice(5).join("")}</details>` : ""}
    </section>`;
}

function showProfile() {
  const p = profiles[member];
  const dates = p.months.map((n,i) => new Date(+period, i, 1).toLocaleDateString("en-US",
    {month:"short", year:"numeric"}) + " · " + n);
  const max = Math.max(...p.months);
  const bars = p.months.map((n,i) => `<div class="month" style="height:${percent(n/max)}" title="${dates[i]}"></div>`);
  $("panel").innerHTML = heading(p.name, [p.party, p.state, p.chamber, number(p.total) + " releases",
    number(p.texts) + " with text"].join(" · "),
    `<div class="controls"><a class="button primary" href="${tab("similar",member)}">Find similar members</a>
    <a class="button" href="${tab("copies",member)}">Shared releases</a></div>`) + `
    <section class="box">
      <div class="row"><h3>Monthly releases</h3><small>Peak month · ${dates[p.months.indexOf(max)]}</small></div>
      <div class="timeline" role="img" aria-label="${dates.join(", ")}">${bars.join("")}</div>
      <div class="years"><span>${period}</span><span>${+period+1}</span></div>
      <details><summary>Monthly counts</summary><div class="cols">${[0,12].map(start =>
        "<div>" + dates.slice(start,start+12).join("<br>") + "</div>").join("")}</div></details>
    </section>
    <div class="cols">${chart(p,0)}${chart(p,1)}</div>
    <p class="note">Shares of all releases, based on keywords. A release can appear in several categories or none. <a href="#method">About the data</a></p>
    ${showHistory()}
    <section class="box"><h3>Latest releases in this period</h3><ul class="list">${p.recent.map(([day,title,link]) =>
      `<li class="release"><small>${dateLabel(day)}</small><a href="${html(link)}">${html(title)}</a></li>`).join("")}</ul></section>`;
}

function showHistory() {
  const records = historyRows[member] || [];
  if (records.length < 2) return "";
  return `<section class="box tablebox">
    <h3>Across the archive</h3>
    <p class="note">Most frequent tags by period. Coverage varies and the latest period may be incomplete.</p>
    <table><thead><tr><th>Years</th><th class="num">Releases</th><th>Subject</th><th>Type</th></tr></thead>
    <tbody>${records.map(([year, count, topic, action]) => `
      <tr class="${year === +period ? "selected" : ""}">
        <td><a href="${html(url({period:year}))}">${year}–${String(year+1).slice(-2)}</a></td>
        <td class="num">${number(count)}</td>
        <td>${manifest.subjects[topic] || "—"}</td>
        <td>${manifest.actions[action] || "—"}</td>
      </tr>`).join("")}</tbody></table>
    </section>`;
}

function mix(counts) {
  const sum = total(counts);
  return counts.map(n => n / sum);
}

function showSimilar() {
  const p = profiles[member];
  const field = params.get("by") === "actions" ? "actions" : "topics";
  const axis = field === "actions" ? 1 : 0;
  const labels = axis ? manifest.actions : manifest.subjects;
  const other = params.get("other") === "1";
  const same = params.get("same") === "1";
  $("panel").innerHTML = heading("Closest matches for " + p.name,
    p.tagged[axis] + " matching releases · " + p.party + " · " + p.chamber,
    `<a class="button" href="${tab("profile",member)}">View profile</a>`) + `
    <div class="controls">
      <label>Compare by<select id="basis"><option value="topics">Policy subjects</option><option value="actions">Announcement types</option></select></label>
      <label>Party<select id="other"><option value="">Any party</option><option value="1">Other parties</option></select></label>
      <label>Chamber<select id="same"><option value="">Both chambers</option><option value="1">Same chamber</option></select></label>
    </div>
    <p class="note">Overlap measures the share of category tags the members have in common. It does not measure policy agreement. <a href="#method">How scores work</a></p>
    <p id="jump"></p><div id="ranks"></div><div id="comparison"></div>`;
  for (const [id, param, value] of [["basis","by",field],["other","other",other],["same","same",same]]) {
    $(id).value = value === true ? "1" : value || "";
    $(id).onchange = () => navigate({[param]: $(id).value});
  }
  if (p.tagged[axis] < 20) {
    $("ranks").innerHTML = '<p class="box">This member has fewer than 20 matching releases. Try another period or comparison type.</p>';
    return;
  }
  const a = mix(p[field]);
  const ranks = members.filter(id => {
    const b = profiles[id];
    return id !== member && b.tagged[axis] >= 20 && (!same || b.chamber === p.chamber) &&
      (!other || (b.party !== p.party && b.party !== "Unknown" && p.party !== "Unknown"));
  }).map(id => {
    const b = mix(profiles[id][field]);
    const shared = a.map((share,i) => Math.min(share, b[i]));
    return {id, b, score: total(shared), top: labels[shared.indexOf(Math.max(...shared))]};
  }).sort((x,y) => y.score-x.score);
  if (!ranks.length) {
    $("ranks").innerHTML = '<p class="box">No qualifying matches. Try a different period or filter.</p>';
    return;
  }
  const requested = ranks.find(r => r.id === params.get("match"));
  const selected = requested || ranks[0];
  const message = params.has("match") && !requested
    ? "The selected comparison is unavailable with these filters. " : "";
  $("jump").innerHTML = message + `<a href="#comparison">Compare with ${html(profiles[selected.id].name)} (${percent(selected.score)}) or select another member ↓</a>`;
  const rows = ranks.slice(0,10);
  $("ranks").innerHTML = `<div class="box tablebox"><h3>Top matches among ${ranks.length} offices</h3>
    <table><thead><tr><th>Compare with</th><th class="hide-small">Largest shared category</th><th class="num">Overlap</th></tr></thead>
    <tbody>${rows.map(r => `<tr class="${selected === r ? "selected" : ""}">
        <td><button class="link" data-id="${r.id}" aria-pressed="${selected === r}">${html(label(r.id))}</button>
        <small>${profiles[r.id].tagged[axis]} matching releases</small></td>
        <td class="hide-small">${r.top}</td><td class="num"><strong>${percent(r.score)}</strong>
        <div class="track"><div style="width:${percent(r.score)}"></div></div></td></tr>`).join("")}</tbody></table></div>`;
  function compare(id) {
    history.pushState(null, "", url({match:id}));
    params = new URLSearchParams(location.search);
    showSimilar();
    $("comparison").scrollIntoView({block:"start"});
    $("pair").focus({preventScroll:true});
  }
  $("ranks").querySelectorAll("button").forEach(button => {
    button.onclick = () => compare(button.dataset.id);
  });
  const breakdown = labels.map((title,i) => ({title, x:a[i], y:selected.b[i]}))
    .filter(r => r.x || r.y).sort((l,r) => (r.x+r.y)-(l.x+l.y));
  $("comparison").innerHTML = `<section class="box tablebox">
    <div class="row">
      <label class="grow">Compare with any eligible member<select id="pair"></select></label>
      <div><strong class="big">${percent(selected.score)}</strong> overlap
      <p class="note">Rank ${ranks.indexOf(selected)+1} of ${ranks.length} · ${profiles[selected.id].tagged[axis]} matching releases</p></div>
    </div>
    <h3>Share of ${axis ? "announcement" : "subject"} tags</h3>
    <table><thead><tr><th>Category</th><th class="num">${memberLink(member)}</th>
    <th class="num">${memberLink(selected.id)}</th></tr></thead><tbody>${breakdown.map(r =>
    `<tr><td>${r.title}</td><td class="num">${percent(r.x)}</td><td class="num">${percent(r.y)}</td></tr>`).join("")}</tbody></table></section>`;
  const eligible = new Set(ranks.map(r => r.id));
  for (const id of members) {
    if (eligible.has(id)) $("pair").add(new Option(label(id), id));
  }
  $("pair").value = selected.id;
  $("pair").onchange = () => compare($("pair").value);
}

async function showCopies(current) {
  const group = groups.find(g => g.id === params.get("group"));
  if (group) {
    $("panel").innerHTML = '<p class="box" role="status">Loading the original texts…</p>';
    const month = await load(group.date.slice(0,7) + ".json.gz");
    if (current !== revision) return;
    if (month[group.id]) {
      showVersions(group, month[group.id]);
      return;
    }
  }
  $("panel").innerHTML = heading("Congressional Copy Machine", member ? "Featuring " + label(member) : "Shared releases from different offices") + `
    ${params.has("group") ? '<p role="status">This group is no longer available. Browse the latest results below.</p>' : ""}
    <p>Find releases with substantial shared wording within seven days. Joint announcements and quoted letters often match. <a href="#method">How we compare texts</a></p>
    <div class="controls filters">
      <label class="grow">Search group headlines<input type="search" id="query" placeholder="e.g. housing"></label>
      <label>Offices<select id="parties"><option value="">All groups</option><option value="1">Multiple parties</option></select></label>
      <label>Sort by<select id="order"><option value="">Newest first</option><option value="1">Most offices</option></select></label>
    </div>
    <p class="note" role="status" id="count"></p><div id="results"></div>`;
  for (const id of ["query","parties","order"]) {
    $(id).value = params.get(id) || "";
    $(id).oninput = () => {
      history.replaceState(null, "", url({[id]:$(id).value, page:null, group:null}));
      params = new URLSearchParams(location.search);
      showResults();
    };
  }
  showResults();
}

function showResults() {
  const query = normalize($("query").value.trim());
  const filtered = groups.filter(g => (!member || g.members.includes(member)) &&
    (!query || normalize(g.title).includes(query)) &&
    (!$("parties").value || new Set(g.members.map(id => profiles[id].party).filter(p => p !== "Unknown")).size > 1));
  if ($("order").value) filtered.sort((a,b) => b.members.length - a.members.length);
  const pages = Math.ceil(filtered.length/10);
  const page = Math.min(pages, Math.max(1, parseInt(params.get("page"),10) || 1));
  $("count").textContent = pages ? number(filtered.length) + " groups · Page " + page + " of " + pages :
    "No groups found. Try different filters or a different period.";
  $("results").innerHTML = filtered.slice((page-1)*10,page*10).map(g => `
    <article class="box result">
      <div class="eyebrow">${dateLabel(g.date)} · ${g.members.length} offices</div>
      <h3><a href="${html(url({group:g.id}))}">${html(g.title)}</a></h3>
      <p class="note">${g.members.map(id => html(profiles[id].name + " (" + profiles[id].party[0] + "–" + profiles[id].state + ")")).join(" · ")}</p>
      <div class="row"><a class="button" href="${html(url({group:g.id}))}">Compare versions →</a></div>
    </article>`).join("") + `<nav aria-label="Search results">
    ${page > 1 ? `<a class="button" href="${html(url({page:page-1,group:null}))}">← Previous</a>` : ""}
    ${page < pages ? `<a class="button" href="${html(url({page:page+1,group:null}))}">Next →</a>` : ""}</nav>`;
}

// Keep original offsets for highlighting. Compare the same five-word sets as Python.
function phrases(text) {
  const tokens = [...text.matchAll(/[\p{L}\p{N}]+/gu)];
  const words = tokens.map(t => t[0].toLowerCase());
  const grams = words.slice(4).map((_,i) => words.slice(i,i+5).join(" "));
  return {text, tokens, grams, unique:new Set(grams)};
}

function highlight(a,b) {
  const shared = new Set();
  a.grams.forEach((g,i) => {
    if (b.unique.has(g)) for (let j=i; j<i+5; j++) shared.add(j);
  });
  let end = 0, result = "";
  a.tokens.forEach((token,i) => {
    const word = html(token[0]);
    result += html(a.text.slice(end,token.index)) + (shared.has(i) ? word : "<mark>" + word + "</mark>");
    end = token.index + token[0].length;
  });
  return result + html(a.text.slice(end));
}

function showVersions(group, versions) {
  const keys = group.members;
  let left = keys.indexOf(params.get("left"));
  if (left < 0) left = Math.max(0, keys.indexOf(member));
  let right = keys.indexOf(params.get("right"));
  if (right < 0 || right === left) right = left === 0 ? 1 : 0;
  const a = phrases(versions[left].text), b = phrases(versions[right].text);
  const shared = [...a.unique].filter(g => b.unique.has(g)).length;
  const score = 2*shared/(a.unique.size+b.unique.size);
  const version = (id,index,text) => {
    const v = versions[index];
    return `<article class="box version">
      <label>${id === "left" ? "First" : "Second"} version<select id="${id}">${keys.map((key,i) =>
        `<option value="${i}" ${index === i ? "selected" : ""}>${html(label(key))}</option>`).join("")}</select></label>
      <small>${dateLabel(v.date)} · ${memberLink(v.member)}</small>
      <h4><a href="${html(v.url)}">${html(v.title)}</a></h4>
      <div class="text">${text}</div></article>`;
  };
  $("panel").innerHTML = `
    <p><a href="${html(url({group:null,left:null,right:null}))}">← Back to groups</a></p>
    ${heading(group.title, keys.length + " offices · First observed " + dateLabel(group.date))}
    <p><strong class="big">${percent(score)}</strong> phrase overlap · ${number(shared)} distinct five-word phrases in common</p>
    <p class="note"><mark>Highlighted words</mark> fall outside shared five-word phrases. Case and punctuation are ignored.</p>
    <div class="cols">${version("left",left,highlight(a,b))}${version("right",right,highlight(b,a))}</div>`;
  for (const id of ["left","right"]) {
    $(id).onchange = () => {
      let first = +$("left").value, second = +$("right").value;
      if (first === second) [first, second] = [right, left];
      history.pushState(null, "", url({left:keys[first],right:keys[second]}));
      params = new URLSearchParams(location.search);
      showVersions(group,versions);
      $(id).focus({preventScroll:true});
    };
  }
}

async function init() {
  manifest = await load("index.json");
  for (const start of Object.keys(manifest.periods).reverse()) {
    $("period").add(new Option(start + "–" + (+start+1), start));
  }
  $("period").onchange = () => navigate({period:$("period").value, page:null, group:null, left:null, right:null, match:null});
  $("filter").oninput = updateChoices;
  $("filter").onkeydown = event => {
    if (event.key === "Enter" && $("filter").value.trim() && $("member").options.length > 1) {
      $("member").selectedIndex = 1;
      $("member").onchange();
    }
  };
  $("member").onchange = () => navigate({member:$("member").value, page:null, group:null, left:null, right:null, match:null});
  $("share").onclick = async () => {
    try {
      await navigator.clipboard.writeText(location.href);
      $("feedback").textContent = "Link copied";
    } catch {
      $("feedback").textContent = "Copy the address in your browser.";
    }
  };
  window.addEventListener("popstate", () => {
    if (params.toString() !== new URLSearchParams(location.search).toString()) render();
  });
  document.addEventListener("click", event => {
    if (event.target.closest('a[href="#method"]')) $("method").open = true;
  });
  await render();
}

init().catch(showError);
