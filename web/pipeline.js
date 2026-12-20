/* Streaming data always comes from real Spark artifacts; no generated telemetry. */
const pipelineTitles = {
  streaming: [
    "Le pipeline, au rythme des événements.",
    "Micro-batches, watermarks et Delta Lake · dernières mesures enregistrées, actualisées toutes les 5 secondes.",
  ],
  graphs: [
    "Les relations derrière les commandes.",
    "Degrés, PageRank et composantes connexes issus de GraphFrames.",
  ],
};
Object.assign(titles, pipelineTitles);
const baseRender = render;
let telemetry;
render = function () {
  const telemetryView = view === "streaming" || view === "graphs";
  $(".filterbar").hidden = telemetryView;
  $("#export").hidden = telemetryView;
  document.querySelector("footer span:last-child").textContent = telemetryView
    ? "Source : résultats Spark enregistrés · horodatages UTC"
    : "Source : historique simulé · Calcul local Python · MAD";
  if (view !== "streaming" && view !== "graphs") {
    baseRender();
    return;
  }
  $("#title").textContent = titles[view][0];
  $("#subtitle").textContent = titles[view][1];
  $("#breadcrumb").textContent = document.querySelector(
    `[data-view="${view}"] span`,
  ).textContent;
  $("#content").innerHTML =
    '<div class="card empty">Lecture des métriques Spark…</div>';
  loadTelemetry();
};
async function loadTelemetry() {
  const current = view;
  if (current !== "streaming" && current !== "graphs") return;
  try {
    const res = await fetch("/api/pipeline");
    if (!res.ok) throw Error("Métriques indisponibles");
    const d = await res.json();
    if (view !== current) return;
    telemetry = d;
    if (current === "streaming") {
      let html = `<article class="card"><h2>Du producteur aux indicateurs durables</h2><div class="architecture"><div class="node">Kafka<small>orders · 3 partitions</small></div><div class="node">Bronze<small>Messages JSON bruts</small></div><div class="node">Silver<small>Parquet · ville / date</small></div><div class="node">Gold<small>Delta · fenêtres 10 min</small></div></div><p class="caption">Ces mesures sont des instantanés enregistrés : leur présence ne garantit pas qu'une requête est encore active. Les filtres de l'historique ne s'appliquent pas à cette page.</p></article>`;
      if (!d.queries.length)
        html +=
          '<article class="card empty" style="margin-top:22px">Aucune exécution streaming enregistrée.<p>Lancez les parties 5 et 6 du README pour afficher les micro-batches mesurés.</p></article>';
      else
        html += `<article class="card" style="margin-top:22px"><h2>Derniers micro-batches enregistrés</h2><div class="table-wrap"><table><thead><tr><th>REQUÊTE</th><th>BATCH</th><th>LIGNES</th><th>DÉBIT / S</th><th>WATERMARK UTC</th><th>REJETÉS TARDIFS</th></tr></thead><tbody>${d.queries.map((q) => `<tr><td>${escapeHTML(q.name)}</td><td>${q.batch}</td><td>${fmt(q.rows)}</td><td>${Number(q.rate).toFixed(2)}</td><td>${escapeHTML(q.watermark || "—")}</td><td>${fmt(q.dropped_late)}</td></tr>`).join("")}</tbody></table></div><p class="caption">Horodatage : ${escapeHTML(
          d.queries
            .map((q) => q.timestamp)
            .sort()
            .at(-1) || "—",
        )}</p></article>`;
      html += `<article class="card" style="margin-top:22px"><h2>KPI Gold · tumbling 10 minutes</h2><p class="caption">Commandes = CREATED ; CA = DELIVERED · aperçu exporté lors de l’inspection batch.</p>${
        d.gold.length
          ? `<div class="table-wrap"><table><thead><tr><th>VILLE</th><th>DÉBUT UTC</th><th>COMMANDES</th><th>LIVRÉES</th><th>CA MAD</th></tr></thead><tbody>${d.gold
              .slice(-5)
              .map(
                (r) =>
                  `<tr><td>${escapeHTML(r.city)}</td><td>${escapeHTML(r.window_start)}</td><td>${r.commandes}</td><td>${r.livrees}</td><td>${money(r.ca_centimes)}</td></tr>`,
              )
              .join("")}</tbody></table></div>`
          : '<p class="info">Aucun résultat Gold exporté. Les fenêtres sont publiées après franchissement du watermark ; lancez ensuite la partie 6 avec --inspect.</p>'
      }<p class="caption">${d.history.length} versions Delta enregistrées dans le dernier export.</p></article>`;
      $("#content").innerHTML = html;
    } else {
      const g = d.graph;
      if (!g) {
        $("#content").innerHTML =
          '<article class="card empty">Aucune exécution GraphFrames enregistrée.<p>Exécutez partie_4_graphframes.py pour afficher les résultats mesurés.</p></article>';
        return;
      }
      $("#content").innerHTML =
        `<div class="kpis">${metric("Sommets", fmt(g.sommets), "", "Clients + restaurants", true)}${metric("Arêtes", fmt(g.aretes), "", "Couples client / restaurant")}${metric("Composantes", fmt(g.composantes.composantes), "", "Composantes connexes")}${metric("Plus grande", fmt(g.composantes.plus_grande), "", "Nombre de sommets")}</div><article class="card"><h2>Les restaurants par PageRank</h2><p class="caption">resetProbability = 0,15 · 10 itérations · classement GraphFrames</p><div class="table-wrap"><table><thead><tr><th>#</th><th>RESTAURANT</th><th>VILLE</th><th>PAGERANK</th></tr></thead><tbody>${g.top_pagerank.map((r, i) => `<tr><td>${i + 1}</td><td>${escapeHTML(r.name)}</td><td>${escapeHTML(r.city)}</td><td>${r.pagerank}</td></tr>`).join("")}</tbody></table></div></article>`;
    }
  } catch (e) {
    if (view === current)
      $("#content").innerHTML =
        '<article class="card empty">' + escapeHTML(e.message) + "</article>";
  }
}
setInterval(loadTelemetry, 5000);
