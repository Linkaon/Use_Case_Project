// Market — back-office. Tout ce qui est affiché vient des API (via la gateway), rien n'est écrit à la main.
const S = { token: sessionStorage.getItem("token"), refresh: sessionStorage.getItem("refresh"),
            roles: JSON.parse(sessionStorage.getItem("roles") || "[]"), tab: "overview", timer: null, products: [] };
const $ = (sel) => document.querySelector(sel);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const euros = (c) => ((c || 0) / 100).toLocaleString("fr-FR", { style: "currency", currency: "EUR" });
const pct = (r) => (r == null ? "—" : (r * 100).toFixed(1) + " %");
const dt = (s) => (s ? new Date(s).toLocaleString("fr-FR") : "—");
const has = (...roles) => roles.some((r) => S.roles.includes(r));
const badge = (v) => `<span class="badge ${esc(v)}">${esc(v)}</span>`;

// ---------------------------------------------------------------- API
async function api(path, opts = {}, retry = true) {
  const res = await fetch(path, { ...opts, headers: { "Content-Type": "application/json", Authorization: `Bearer ${S.token}`, ...(opts.headers || {}) } });
  if (res.status === 401 && retry && S.refresh) {           // jeton expiré : on le renouvelle une fois
    const r = await fetch("/v1/auth/refresh", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ refresh_token: S.refresh }) });
    if (r.ok) { saveTokens(await r.json()); return api(path, opts, false); }
  }
  if (res.status === 401) { logout(); throw new Error("Session expirée"); }
  if (res.status === 403) throw new Error("403 — votre rôle ne permet pas cette action");
  if (!res.ok) throw new Error(`${res.status} — ${(await res.text()).slice(0, 200)}`);
  return res.status === 204 ? null : res.json();
}
async function gql(query, variables = {}) {
  const out = await api("/v1/graphql", { method: "POST", body: JSON.stringify({ query, variables }) });
  if (out.errors) throw new Error(out.errors.map((e) => `${e.extensions?.code || ""} ${e.message}`).join(" ; "));
  return out.data;
}
function saveTokens(t) {
  S.token = t.access_token; S.refresh = t.refresh_token; S.roles = t.roles || S.roles;
  sessionStorage.setItem("token", S.token); sessionStorage.setItem("refresh", S.refresh); sessionStorage.setItem("roles", JSON.stringify(S.roles));
}

// ---------------------------------------------------------------- Connexion
$("#login-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const f = new FormData(e.target);
  const res = await fetch("/v1/auth/login", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ email: f.get("email"), password: f.get("password") }) });
  if (!res.ok) { $("#login-error").textContent = res.status === 429 ? "Trop de tentatives, patientez." : "Identifiant ou mot de passe incorrect"; return; }
  saveTokens(await res.json()); start();
});
function logout() { sessionStorage.clear(); location.reload(); }
$("#logout").onclick = logout;

// ---------------------------------------------------------------- Onglets
const TAB_ROLES = { overview: ["admin", "catalog_manager", "analyst", "logistics"], orders: ["admin", "analyst", "logistics"],
                    catalog: ["admin", "catalog_manager", "analyst", "logistics"], logistics: ["admin", "analyst", "logistics"], observability: ["admin"] };
document.querySelectorAll("#tabs button").forEach((b) => {
  b.onclick = () => showTab(b.dataset.tab);
});
function showTab(tab) {
  S.tab = tab;
  document.querySelectorAll("#tabs button").forEach((b) => b.classList.toggle("active", b.dataset.tab === tab));
  document.querySelectorAll(".tab").forEach((s) => (s.hidden = s.id !== `tab-${tab}`));
  api("/v1/events", { method: "POST", body: JSON.stringify({ type: "page_view", page: tab }) }).catch(() => {}); // -> Kafka
  refresh();
}
async function refresh() {
  try { await LOADERS[S.tab](); } catch (err) { console.warn(err); flash(err.message); }
}
function flash(msg) { const el = $(`#tab-${S.tab}`); let p = el.querySelector(".error.tab-error"); if (!p) { p = document.createElement("p"); p.className = "error tab-error"; el.prepend(p); } p.textContent = msg; setTimeout(() => (p.textContent = ""), 6000); }

// ---------------------------------------------------------------- 1. Vue d'ensemble
async function loadOverview() {
  const d = await api("/v1/dashboard/summary");
  const k = d.kpis;
  $("#kpis").innerHTML = [
    ["Commandes du jour", k.orders_today], ["Chiffre d'affaires", euros(k.revenue_today_cents)],
    ["Panier moyen", euros(k.average_basket_cents)], ["Taux de rupture", pct(k.stockout_rate)],
    ["Paiements en échec", k.failed_payments_today],
  ].map(([l, v]) => `<div class="kpi"><div class="label">${l}</div><div class="value">${esc(v)}</div></div>`).join("");
  const max = Math.max(1, ...d.hourly.map((h) => h.orders));
  $("#hourly-chart").innerHTML = d.hourly.length ? d.hourly.map((h) => `<div class="bar" style="height:${(h.orders / max) * 100}%"><b>${h.orders}</b><span>${esc(h.hour.slice(0, 2))}h</span></div>`).join("") : '<p class="muted">En attente des premières fenêtres Spark…</p>';
  $("#low-stock").innerHTML = "<tr><th>Produit</th><th>Catégorie</th><th>Stock</th><th>Seuil</th></tr>" +
    d.low_stock.map((s) => `<tr><td>${esc(s.name || "#" + s.product_id)}</td><td>${esc(s.category)}</td><td>${badge(s.quantity)}</td><td>${s.low_stock_threshold}</td></tr>`).join("");
  $("#freshness").textContent = k.freshness_seconds != null ? `Données streaming mises à jour il y a ${Math.round(k.freshness_seconds)} s` : "";
  renderAlerts(d.alerts);
}

// ---------------------------------------------------------------- 2. Commandes
async function loadOrders() {
  const status = $("#order-status").value, channel = $("#order-channel").value;
  const d = await api(`/v1/orders?limit=30${status ? "&status=" + status : ""}${channel ? "&channel=" + channel : ""}`);
  $("#orders-table").innerHTML = "<tr><th>Référence</th><th>Client</th><th>Canal</th><th>Montant</th><th>Date</th><th>Statut</th></tr>" +
    d.items.map((o) => `<tr class="clickable" data-id="${o.id}"><td>${o.reference}</td><td>${esc(o.customer_name)}</td><td><span class="badge ch-${esc(o.channel)}">${esc(o.channel)}</span></td><td>${euros(o.total_cents)}</td><td>${dt(o.created_at)}</td><td>${badge(o.status)} <span class="muted small">${esc(o.failure_reason || "")}</span></td></tr>`).join("");
  document.querySelectorAll("#orders-table tr.clickable").forEach((tr) => (tr.onclick = () => showOrder(tr.dataset.id)));
}
$("#order-status").onchange = loadOrders;
$("#order-channel").onchange = loadOrders;
async function showOrder(id) {
  const o = await api(`/v1/orders/${id}`);
  const box = $("#order-detail"); box.hidden = false;
  box.innerHTML = `<h3>${o.reference} — ${esc(o.customer_name)} ${badge(o.status)}</h3><table><tr><th>Produit</th><th>Qté</th><th>Prix unitaire</th></tr>` +
    o.items.map((i) => `<tr><td>${esc(i.product_name || "#" + i.product_id)}</td><td>${i.quantity}</td><td>${euros(i.unit_price_cents)}</td></tr>`).join("") + `</table><p>Total : <b>${euros(o.total_cents)}</b></p>`;
}

// ---------------------------------------------------------------- 3. Catalogue (GraphQL)
async function loadCatalog() {
  const search = $("#catalog-search").value.trim() || null;
  const d = await gql(`query($search:String){ products(search:$search, limit:100){ productId name category priceCents status attributes tags description stock { quantity lowStock } salesStats { unitsSold7d rank } } }`, { search });
  S.products = d.products;
  const canEdit = has("admin", "catalog_manager");
  $("#new-product").hidden = !canEdit;
  $("#catalog-table").innerHTML = "<tr><th>#</th><th>Nom</th><th>Catégorie</th><th>Prix</th><th>Stock</th><th>Caractéristiques</th><th>Ventes 7 j</th><th>Statut</th><th></th></tr>" +
    d.products.map((p) => `<tr><td>${p.productId}</td><td>${esc(p.name)}</td><td>${esc(p.category)}</td><td>${euros(p.priceCents)}</td>
      <td>${p.stock ? (p.stock.lowStock ? badge(p.stock.quantity) : p.stock.quantity) : "—"}</td>
      <td class="small">${esc(Object.entries(p.attributes || {}).map(([k, v]) => `${k}: ${Array.isArray(v) ? v.join("/") : v}`).join(" · "))}</td>
      <td>${p.salesStats ? `${p.salesStats.unitsSold7d} (n°${p.salesStats.rank})` : "—"}</td><td>${badge(p.status)}</td>
      <td>${canEdit ? `<button class="ghost" data-edit="${p.productId}">Modifier</button> ${p.status === "active" ? `<button class="ghost" data-archive="${p.productId}">Archiver</button>` : ""}` : ""}</td></tr>`).join("");
  document.querySelectorAll("[data-edit]").forEach((b) => (b.onclick = () => openForm(S.products.find((p) => p.productId == b.dataset.edit))));
  document.querySelectorAll("[data-archive]").forEach((b) => (b.onclick = async () => {
    try { await gql("mutation($id:Int!){ archiveProduct(productId:$id){ productId status } }", { id: +b.dataset.archive }); loadCatalog(); } catch (e) { flash(e.message); }
  }));
}
let searchTimer; $("#catalog-search").oninput = () => { clearTimeout(searchTimer); searchTimer = setTimeout(loadCatalog, 300); };
$("#new-product").onclick = () => openForm(null);
$("#cancel-product").onclick = () => ($("#product-form").hidden = true);
function openForm(p) {
  const f = $("#product-form"); f.hidden = false; $("#product-error").textContent = "";
  $("#product-form-title").textContent = p ? `Modifier ${p.name}` : "Nouveau produit";
  f.productId.value = p?.productId || ""; f.name.value = p?.name || ""; f.category.value = p?.category || "";
  f.price.value = p ? p.priceCents / 100 : ""; f.tags.value = (p?.tags || []).join(", "); f.description.value = p?.description || "";
  f.attributes.value = JSON.stringify(p?.attributes || {}, null, 0);
}
$("#product-form").addEventListener("submit", async (e) => {
  e.preventDefault(); const f = e.target;
  try {
    const input = { name: f.name.value, category: f.category.value, priceCents: Math.round(parseFloat(f.price.value) * 100),
      tags: f.tags.value.split(",").map((t) => t.trim()).filter(Boolean), description: f.description.value, attributes: JSON.parse(f.attributes.value || "{}") };
    if (f.productId.value) await gql("mutation($id:Int!,$i:ProductUpdateInput!){ updateProduct(productId:$id, input:$i){ productId } }", { id: +f.productId.value, i: input });
    else await gql("mutation($i:ProductInput!){ createProduct(input:$i){ productId } }", { i: input });
    f.hidden = true; loadCatalog();
  } catch (err) { $("#product-error").textContent = err.message; }
});

// ---------------------------------------------------------------- 4. Logistique
async function loadLogistics() {
  const d = await api("/v1/dashboard/logistics");
  $("#warehouses").innerHTML = d.warehouses.map((w) => {
    const rate = w.streaming_fill_rate ?? w.fill_rate;
    return `<div class="card"><h3>${esc(w.name)} ${badge(w.status)}</h3>
      <div class="gauge"><div class="${rate > d.threshold ? "hot" : ""}" style="width:${Math.min(100, rate * 100)}%"></div></div>
      <p><b>${pct(rate)}</b> rempli — ${w.units} / ${w.capacity_units} unités</p>
      <p class="small muted">streaming : ${pct(w.streaming_fill_rate)} · base : ${pct(w.fill_rate)}</p></div>`;
  }).join("");
}

// ---------------------------------------------------------------- 5. Observabilité
async function loadObservability() {
  const d = await api("/v1/dashboard/observability");
  $("#services-table").innerHTML = "<tr><th>Service</th><th>Temps de réponse p95</th><th>Taux d'erreur</th><th>Débit</th><th>Statut</th></tr>" +
    d.services.map((s) => `<tr><td>${esc(s.label)}</td><td>${s.p95_ms != null ? s.p95_ms + " ms" : "—"}</td>
      <td>${s.error_rate != null ? pct(s.error_rate) : s.lag_messages != null ? "lag " + s.lag_messages + " msg" : "—"}</td>
      <td>${s.throughput_rps} ${s.key === "kafka-pipeline" ? "msg/s" : "req/s"}</td><td>${badge(s.status)}</td></tr>`).join("");
  $("#breakers").innerHTML = "<tr><th>Dépendance</th><th>État</th></tr>" + d.circuit_breakers.map((b) => `<tr><td>${esc(b.name)}</td><td>${badge(b.state)}</td></tr>`).join("");
  $("#prom-alerts").innerHTML = "<tr><th>Alerte</th><th>Cible</th></tr>" + (d.firing_alerts.length ? d.firing_alerts.map((a) => `<tr><td>${badge(a.alertname)}</td><td>${esc(a.job || a.name || a.query || "")}</td></tr>`).join("") : '<tr><td colspan="2" class="muted">Aucune</td></tr>');
}

const LOADERS = { overview: loadOverview, orders: loadOrders, catalog: loadCatalog, logistics: loadLogistics, observability: loadObservability };

// ---------------------------------------------------------------- Alertes temps réel (SSE avec le jeton)
function alertItem(a, fresh) {
  return `<li class="${esc(a.severity)} ${fresh ? "new" : ""}"><b>${esc(a.type)}</b> — ${esc(a.message)}<br><span class="muted small">${dt(a.created_at || a.event_time)}</span></li>`;
}
function renderAlerts(list) { if (!$("#alerts").dataset.live) $("#alerts").innerHTML = list.map((a) => alertItem(a)).join(""); }
async function streamAlerts() {
  try {
    const res = await fetch("/v1/alerts/stream", { headers: { Authorization: `Bearer ${S.token}` } });
    if (!res.ok) throw new Error(res.status);
    $("#live-dot").classList.add("on");
    const reader = res.body.getReader(); const dec = new TextDecoder(); let buf = "";
    for (;;) {
      const { value, done } = await reader.read(); if (done) break;
      buf += dec.decode(value, { stream: true });
      let i;
      while ((i = buf.indexOf("\n\n")) >= 0) {
        const chunk = buf.slice(0, i); buf = buf.slice(i + 2);
        if (chunk.startsWith("event: alert")) {
          const a = JSON.parse(chunk.split("\ndata: ")[1]);
          $("#alerts").dataset.live = "1";
          $("#alerts").insertAdjacentHTML("afterbegin", alertItem(a, true));
          while ($("#alerts").children.length > 40) $("#alerts").lastChild.remove();
        }
      }
    }
  } catch (e) { console.warn("SSE", e); }
  $("#live-dot").classList.remove("on");
  setTimeout(streamAlerts, 3000); // reconnexion automatique
}

// ---------------------------------------------------------------- Démarrage
async function start() {
  $("#login-view").hidden = true; $("#app-view").hidden = false;
  try { const me = await api("/v1/auth/me"); S.roles = me.roles; $("#whoami").textContent = `utilisateur ${me.sub} · ${me.roles.join(", ")}`; } catch { return; }
  document.querySelectorAll("#tabs button").forEach((b) => (b.hidden = !has(...TAB_ROLES[b.dataset.tab])));
  const first = Object.keys(TAB_ROLES).find((t) => has(...TAB_ROLES[t])) || "overview";
  showTab(first);
  api("/v1/alerts?limit=30").then(renderAlerts).catch(() => {});
  streamAlerts();
  S.timer = setInterval(refresh, 5000);
}
if (S.token) start();
