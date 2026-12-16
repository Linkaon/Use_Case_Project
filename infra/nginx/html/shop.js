// Boutique en ligne publique. Chaque action du visiteur part dans Kafka (via shop-api) et chaque achat
// passe par la même saga que les autres commandes : le back-office le voit en direct.
"use strict";
const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const euros = (cents) => (cents / 100).toLocaleString("fr-FR", { style: "currency", currency: "EUR" });
const uid = () => (crypto.randomUUID ? crypto.randomUUID() : Date.now().toString(36) + Math.random().toString(36).slice(2, 12));

// --- état : produits affichés, panier (conservé dans le navigateur), visite en cours
let products = [];
let category = "";
let cart = JSON.parse(localStorage.getItem("market_cart") || "[]");  // [{product_id, name, price_cents, quantity, available}]
let pendingKey = null;  // Idempotency-Key du paiement en cours (réutilisée si on réessaie)
function sessionId() {
  let s = sessionStorage.getItem("market_session");
  if (!s) { s = "web-" + uid(); sessionStorage.setItem("market_session", s); }
  return s;
}
const saveCart = () => { localStorage.setItem("market_cart", JSON.stringify(cart)); renderCart(); };

async function api(path, options = {}) {
  const r = await fetch(path, { ...options, headers: { "Content-Type": "application/json", ...(options.headers || {}) } });
  const body = r.headers.get("content-type")?.includes("json") ? await r.json() : {};
  if (!r.ok) throw Object.assign(new Error(typeof body.detail === "string" ? body.detail : "Erreur " + r.status), { status: r.status });
  return body;
}
function track(type, product_id = null) {  // navigation -> Kafka (sans bloquer l'écran)
  api("/v1/shop/events", { method: "POST", body: JSON.stringify({ session_id: sessionId(), type, product_id }) }).catch(() => {});
}

// --- catalogue
const AVAIL = { en_stock: ["En stock", "ok"], bientot_epuise: ["Bientôt épuisé", "low"], rupture: ["Rupture de stock", "out"] };
const PALETTE = ["#2563eb", "#db2777", "#059669", "#d97706", "#7c3aed", "#0891b2", "#dc2626"];
const color = (s) => PALETTE[[...s].reduce((a, c) => a + c.charCodeAt(0), 0) % PALETTE.length];

async function loadCategories() {
  try {
    const cats = await api("/v1/shop/categories");
    $("#categories").innerHTML = ["", ...cats].map((c) => `<button class="chip${c === category ? " active" : ""}" data-cat="${esc(c)}">${c ? esc(c) : "Tout"}</button>`).join("");
    document.querySelectorAll(".chip").forEach((b) => (b.onclick = () => { category = b.dataset.cat; loadCategories(); loadProducts(); }));
  } catch { /* la grille affichera l'erreur */ }
}
async function loadProducts() {
  const q = new URLSearchParams();
  if (category) q.set("category", category);
  if ($("#search").value.trim()) q.set("search", $("#search").value.trim());
  $("#status").textContent = "Chargement…";
  try {
    products = await api("/v1/shop/products?" + q);
    $("#status").textContent = products.length ? "" : "Aucun produit ne correspond à votre recherche.";
    renderGrid();
  } catch (e) {
    $("#status").textContent = e.status === 429 ? "Trop de requêtes, réessayez dans un instant." : "La boutique est momentanément indisponible.";
  }
}
function renderGrid() {
  $("#grid").innerHTML = products.map((p) => {
    const [label, cls] = AVAIL[p.availability];
    return `<article class="product" data-id="${p.product_id}">
      <div class="thumb" style="background:${color(p.category)}"><span>${esc(p.name.slice(0, 1))}</span><em>${esc(p.category)}</em></div>
      <div class="body">
        <h3>${esc(p.name)}</h3>
        <p class="desc">${esc(p.description || "")}</p>
        <div class="foot"><strong>${euros(p.price_cents)}</strong><span class="avail ${cls}">${label}</span></div>
        <button class="add" data-id="${p.product_id}" ${p.available <= 0 ? "disabled" : ""}>Ajouter au panier</button>
      </div>
    </article>`;
  }).join("");
  document.querySelectorAll(".product .add").forEach((b) => (b.onclick = (ev) => { ev.stopPropagation(); addToCart(+b.dataset.id); }));
  document.querySelectorAll(".product").forEach((c) => (c.onclick = () => showProduct(+c.dataset.id)));
}
function showProduct(id) {
  const p = products.find((x) => x.product_id === id);
  if (!p) return;
  track("product_view", id);
  const attrs = Object.entries(p.attributes || {}).map(([k, v]) => `<li><b>${esc(k.replace(/_/g, " "))}</b> : ${esc(Array.isArray(v) ? v.join(", ") : v)}</li>`).join("");
  const [label, cls] = AVAIL[p.availability];
  $("#product-detail").innerHTML = `
    <div class="thumb big" style="background:${color(p.category)}"><span>${esc(p.name.slice(0, 1))}</span><em>${esc(p.category)}</em></div>
    <h2>${esc(p.name)}</h2><p>${esc(p.description || "")}</p>
    ${attrs ? `<ul class="attrs">${attrs}</ul>` : ""}
    <div class="foot"><strong>${euros(p.price_cents)}</strong><span class="avail ${cls}">${label}${p.available > 0 ? ` (${p.available})` : ""}</span></div>
    <button id="dialog-add" ${p.available <= 0 ? "disabled" : ""}>Ajouter au panier</button>`;
  $("#dialog-add").onclick = () => { addToCart(id); $("#product-dialog").close(); };
  $("#product-dialog").showModal();
}

// --- panier
function addToCart(id) {
  const p = products.find((x) => x.product_id === id);
  if (!p || p.available <= 0) return;
  const line = cart.find((l) => l.product_id === id);
  const max = Math.min(10, p.available);
  if (line) line.quantity = Math.min(max, line.quantity + 1);
  else cart.push({ product_id: id, name: p.name, price_cents: p.price_cents, quantity: 1, available: p.available });
  track("add_to_cart", id);
  pendingKey = null;  // panier modifié : nouveau paiement
  saveCart();
  openCart();
}
function changeQty(id, delta) {
  const line = cart.find((l) => l.product_id === id);
  if (!line) return;
  line.quantity = Math.min(10, Math.min(line.available || 10, line.quantity + delta));
  if (line.quantity <= 0) cart = cart.filter((l) => l !== line);
  if (delta > 0) track("add_to_cart", id);
  pendingKey = null;
  saveCart();
}
function renderCart() {
  const count = cart.reduce((n, l) => n + l.quantity, 0);
  const total = cart.reduce((n, l) => n + l.quantity * l.price_cents, 0);
  $("#cart-count").textContent = count;
  $("#cart-total").textContent = euros(total);
  $("#cart-lines").innerHTML = cart.length ? cart.map((l) => `
    <div class="line">
      <div><b>${esc(l.name)}</b><br><span class="muted">${euros(l.price_cents)}</span></div>
      <div class="qty">
        <button class="ghost" data-id="${l.product_id}" data-d="-1" aria-label="Retirer un">−</button>
        <span>${l.quantity}</span>
        <button class="ghost" data-id="${l.product_id}" data-d="1" aria-label="Ajouter un">+</button>
      </div>
      <strong>${euros(l.quantity * l.price_cents)}</strong>
    </div>`).join("") : '<p class="muted">Votre panier est vide.</p>';
  document.querySelectorAll(".qty button").forEach((b) => (b.onclick = () => changeQty(+b.dataset.id, +b.dataset.d)));
  $("#checkout-form").hidden = !cart.length;
}
function openCart() { $("#cart").hidden = false; $("#backdrop").hidden = false; }
function closeCart() { $("#cart").hidden = true; $("#backdrop").hidden = true; $("#result").hidden = true; }

// --- paiement : la commande passe par orders-api -> saga stock + paiement -> Kafka -> Spark -> back-office
$("#checkout-form").onsubmit = async (ev) => {
  ev.preventDefault();
  const f = new FormData(ev.target);
  pendingKey = pendingKey || uid();  // même clé si on réessaie après une erreur réseau : jamais de double paiement
  $("#pay").disabled = true; $("#pay").textContent = "Paiement en cours…";
  const box = $("#result");
  try {
    const res = await api("/v1/shop/checkout", {
      method: "POST", headers: { "Idempotency-Key": pendingKey },
      body: JSON.stringify({ customer: { name: f.get("name"), email: f.get("email") }, session_id: sessionId(),
                             items: cart.map((l) => ({ product_id: l.product_id, quantity: l.quantity })) }),
    });
    box.className = "result " + (res.ok ? "ok" : "ko");
    box.innerHTML = res.ok
      ? `<h3>Merci ${esc(f.get("name"))} !</h3><p>${esc(res.message)}</p><p>Référence : <b>${esc(res.reference)}</b> — ${euros(res.total_cents)}</p>`
      : `<h3>${esc(res.message)}</h3><p>Référence : ${esc(res.reference)}. Aucun montant n'a été débité ; votre panier est conservé.</p>`;
    if (res.ok) {
      cart = []; saveCart();
      sessionStorage.removeItem("market_session");  // nouvelle visite
    }
    pendingKey = null;
    loadProducts();  // le stock affiché a changé
  } catch (e) {
    box.className = "result ko";
    box.innerHTML = `<p>${esc(e.status === 429 ? "Trop de tentatives de paiement, patientez une minute." : e.message)}</p>`;
    if (e.status && e.status < 500) pendingKey = null;
  } finally {
    box.hidden = false;
    $("#pay").disabled = false; $("#pay").textContent = "Payer";
  }
};

$("#cart-button").onclick = openCart;
$("#cart-close").onclick = closeCart;
$("#backdrop").onclick = closeCart;
let searchTimer;
$("#search").oninput = () => { clearTimeout(searchTimer); searchTimer = setTimeout(loadProducts, 300); };
$("#search-form").onsubmit = (ev) => { ev.preventDefault(); loadProducts(); };

renderCart();
loadCategories();
loadProducts();
track("page_view");
