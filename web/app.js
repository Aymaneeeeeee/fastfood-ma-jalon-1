const $ = (s) => document.querySelector(s),
  fmt = (n) =>
    new Intl.NumberFormat("fr-MA", { maximumFractionDigits: 0 }).format(n),
  money = (n) =>
    new Intl.NumberFormat("fr-MA", {
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    }).format(n / 100);
const escapeHTML = (s) =>
  String(s).replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  );
let data,
  view = "overview",
  request = 0;
const titles = {
  overview: [
    "Une vue claire sur chaque commande.",
    "Suivez l'activité, les revenus et la qualité de votre historique au Maroc.",
  ],
  restaurants: [
    "Les restaurants, en perspective.",
    "Comparez les établissements par chiffre d’affaires et diversité de clientèle.",
  ],
  quality: [
    "La confiance commence par la donnée.",
    "Doublons, statuts et référentiel : les indicateurs de votre historique.",
  ],
  architecture: [
    "Du signal à la décision.",
    "Un pipeline Bronze / Silver / Gold, du batch au streaming.",
  ],
};
function metric(label, value, unit, hint, accent = false) {
  return `<div class="card ${accent ? "accent" : ""}"><div class="metric-label">${label}<span>↗</span></div><div class="metric">${value} <small>${unit}</small></div><div class="hint">${hint}</div></div>`;
}
function bars(rows) {
  const max = Math.max(...rows.map((r) => r.revenue), 1);
  return rows
    .map(
      (r) =>
        `<div class="bar-row"><span>${escapeHTML(r.city)}</span><div class="track"><div class="fill" style="width:${(r.revenue / max) * 100}%"></div></div><strong>${money(r.revenue)}</strong></div>`,
    )
    .join("");
}
function chart(rows) {
  if (!rows.length)
    return '<div class="empty">Aucune livraison sur cette période.</div>';
  const max = Math.max(...rows.map((r) => r.revenue), 1),
    x = (i) => 45 + (i * 570) / Math.max(rows.length - 1, 1),
    y = (v) => 170 - (v / max) * 140;
  const points = rows.map((r, i) => `${x(i)},${y(r.revenue)}`).join(" ");
  return `<svg class="chart" viewBox="0 0 650 215" role="img" aria-label="Chiffre d’affaires par jour"><defs><linearGradient id="area" x1="0" x2="0" y1="0" y2="1"><stop stop-color="#a5c473" stop-opacity=".4"/><stop offset="1" stop-color="#a5c473" stop-opacity="0"/></linearGradient></defs>${[0, 1, 2, 3].map((i) => `<line x1="45" y1="${30 + i * 47}" x2="620" y2="${30 + i * 47}" stroke="#edf1e9"/><text x="0" y="${34 + i * 47}">${fmt((max * (3 - i)) / 3 / 100 / 1000)}k</text>`).join("")}<polygon points="45,170 ${points} ${x(rows.length - 1)},170" fill="url(#area)"/><polyline points="${points}" fill="none" stroke="#698e47" stroke-width="2.5"/>${rows.map((r, i) => `<circle cx="${x(i)}" cy="${y(r.revenue)}" r="3.5" fill="#fff" stroke="#698e47" stroke-width="2"/><text text-anchor="middle" x="${x(i)}" y="200">${r.date.slice(8)}/${r.date.slice(5, 7)}</text>`).join("")}</svg>`;
}
function table(rows) {
  return `<div class="table-wrap"><table><thead><tr><th>#</th><th>RESTAURANT</th><th>VILLE</th><th>CATÉGORIE</th><th>LIVRÉES</th><th>CA · MAD</th></tr></thead><tbody>${rows.map((r, i) => `<tr><td>${String(i + 1).padStart(2, "0")}</td><td class="restaurant-name">${escapeHTML(r.name)}<div class="hint">${escapeHTML(r.id)} · ${r.customers} clients distincts</div></td><td>${escapeHTML(r.city)}</td><td><span class="badge">${escapeHTML(r.category)}</span></td><td>${fmt(r.orders)}</td><td><strong>${money(r.revenue)}</strong></td></tr>`).join("")}</tbody></table>${rows.length ? "" : '<div class="empty">Aucun résultat pour ces filtres.</div>'}</div>`;
}
function render() {
  const d = data;
  $("#title").textContent = titles[view][0];
  $("#subtitle").textContent = titles[view][1];
  $("#breadcrumb").textContent = document.querySelector(
    `[data-view="${view}"] span`,
  ).textContent;
  let html = "";
  if (view === "overview") {
    html = `<div class="kpis">${metric("Chiffre d’affaires", money(d.revenue), "MAD", "<strong>Livraisons uniques</strong> · hors annulations", true)}${metric("Commandes livrées", fmt(d.delivered), "", "Une seule livraison par commande")}${metric("Panier moyen", money(d.average), "MAD", "CA / commandes livrées")}${metric("Événements analysés", fmt(d.events), "", `${fmt(d.duplicates)} doublons identifiés`)}</div><div class="grid"><article class="card"><h2>L'activité au fil des jours</h2><p class="caption">Chiffre d’affaires livré · MAD · dates UTC</p>${chart(d.daily)}</article><article class="card"><h2>Le Maroc, ville par ville</h2><p class="caption">Répartition du chiffre d’affaires · MAD</p>${bars(d.cities)}</article></div><article class="card"><div class="table-heading"><div><h2>Les restaurants en tête</h2><p class="caption">Top 5 par chiffre d’affaires livré</p></div><span>${d.restaurants.length} établissements actifs</span></div>${table(d.restaurants.slice(0, 5))}</article>`;
  }
  if (view === "restaurants")
    html = `<article class="card"><h2>Classement des établissements</h2><p class="caption">CA en MAD · export CSV en centimes · filtres appliqués à toutes les lignes</p>${table(d.restaurants)}</article>`;
  if (view === "quality")
    html = `<div class="kpis">${metric("Événements bruts", fmt(d.events), "", "Avant dédoublonnage")}${metric("Événements uniques", fmt(d.unique_events), "", "Clé : order_id + status", true)}${metric("Doublons", fmt(d.duplicates), "", `${((100 * d.duplicates) / Math.max(d.events, 1)).toFixed(2)} % des événements`)}${metric("Livraisons hors référentiel", fmt(d.orphans), "", "Conservées dans les agrégats")}</div><div class="grid"><article class="card"><h2>Statuts dédoublonnés</h2><p class="caption">Un événement par commande et statut</p>${bars(Object.entries(d.statuses).map(([city, revenue]) => ({ city, revenue: revenue * 100 })))}</article><article class="card"><h2>Règles de calcul</h2><p class="info">Le CA retient uniquement DELIVERED, une fois par order_id. Les montants sont additionnés en centimes. Les autres statuts sont conservés pour la qualité. Les restaurants absents du référentiel restent visibles.<br><br>Les filtres de date portent sur event_time en UTC, bornes incluses. Ils ne reconstruisent pas une cohorte de commandes.</p></article></div>`;
  if (view === "architecture")
    html = `<article class="card"><h2>Le parcours de la donnée</h2><p class="caption">Architecture complète · Kafka, Spark, MinIO et Delta Lake</p><div class="architecture"><div class="node">01 · Production<small>producer.py<br>JSONL / Kafka orders</small></div><div class="node">02 · Bronze<small>MinIO · bucket lake<br>Historique brut</small></div><div class="node">03 · Silver<small>Spark SQL<br>Parquet par ville</small></div><div class="node">04 · Analyse<small>RDD · SQL<br>GraphFrames / GraphX</small></div></div><p class="info">Un Master Spark, deux Workers et Kafka à trois partitions. Les parties 1 à 6 exportent leurs résultats dans artifacts/. Le batch utilise aussi un calcul Python local ; les vues Graphes et Streaming affichent les mesures Spark.</p></article><article class="card" style="margin-top:22px"><h2>Des résultats traçables</h2><p class="info">Historique simulé reproductible, graine 42. Bronze conserve les événements ; Silver dédoublonne par commande et statut. L'analyse de graphe relie les clients aux restaurants référencés. PageRank et composantes connexes sont calculés par le script GraphFrames, et ne sont pas simulés dans cette interface.</p></article>`;
  $("#content").innerHTML = html;
}
async function refresh() {
  const id = ++request;
  $("#notice").textContent = "Chargement…";
  const q = new URLSearchParams({
    city: $("#city").value,
    start: $("#start").value,
    end: $("#end").value,
  });
  try {
    const res = await fetch("/api/analytics?" + q);
    if (!res.ok)
      throw Error(
        "Impossible de lire les données. Vérifiez le fichier historique puis relancez le serveur.",
      );
    const next = await res.json();
    if (id !== request) return;
    data = next;
    if ($("#city").options.length === 1) {
      next.available_cities.forEach((c) => $("#city").add(new Option(c, c)));
      $("#start").min = $("#end").min = next.dates[0] || "";
      $("#start").max = $("#end").max = next.dates.at(-1) || "";
    }
    $("#notice").textContent = "";
    $("#export").href = "/api/export?" + q;
    render();
  } catch (e) {
    if (id === request) {
      $("#notice").textContent = e.message;
      $("#content").innerHTML = "";
    }
  }
}
document.querySelectorAll("[data-view]").forEach((b) =>
  b.addEventListener("click", () => {
    view = b.dataset.view;
    document
      .querySelectorAll("[data-view]")
      .forEach((x) => x.classList.toggle("active", x === b));
    if (data) render();
  }),
);
["city", "start", "end"].forEach((id) =>
  $("#" + id).addEventListener("change", refresh),
);
$("#reset").addEventListener("click", () => {
  ["city", "start", "end"].forEach((id) => ($("#" + id).value = ""));
  refresh();
});
refresh();
