/* Assistant analyste (maquette) — visible pour le rôle analyst uniquement.
   Aucun LLM n'est appelé : les réponses sont simulées, mais elles reprennent les vrais chiffres déjà chargés
   par la console (state.summary, state.products, state.orders). Chargé après app.js et actions.js. */
(function () {
  const SUGGESTIONS = [
    ["summary", "Résume l’activité du jour"],
    ["failures", "Pourquoi des paiements échouent ?"],
    ["stock", "Quels compléments risquent la rupture ?"],
    ["catalog", "Comment se répartit notre gamme ?"],
    ["peak", "Quelle heure a été la plus chargée ?"],
    ["sql", "Écris le SQL des ventes de protéines et de créatine"],
  ];
  let open = false, greeted = false, busy = false;

  const isAnalyst = () => { try { return decodeClaims(state.token).roles.includes("analyst"); } catch { return false; } };
  const euros = (cents) => money(cents);
  const esc = (value) => escapeHtml(value);
  const dayLabel = (iso) => new Intl.DateTimeFormat("fr-FR", { day: "numeric", month: "long" }).format(new Date(`${iso}T12:00:00`));
  const age = (seconds) => { const s = Math.round(seconds ?? 0); return s < 90 ? `${s} s` : s < 5400 ? `${Math.round(s / 60)} min` : `${Math.round(s / 3600)} h`; };

  // ------------------------------------------------------------------ simulated answers (real figures)
  function answer(intent) {
    const s = state.summary;
    if (!s && !["sql", "help", "catalog"].includes(intent)) {
      return "<p>Je n’ai pas encore reçu les chiffres du tableau de bord. Actualisez la page dans quelques secondes.</p>";
    }
    switch (intent) {
      case "summary": {
        const rate = s.orders ? Math.round((s.failed_payments / s.orders) * 100) : 0;
        return `<p>Voici l’activité du <b>${esc(dayLabel(s.day))}</b> :</p>
          <ul><li><b>${number(s.orders)}</b> commandes créées, dont <b>${number(s.paid_orders)}</b> payées</li>
          <li>Chiffre d’affaires : <b>${euros(s.revenue_cents)}</b>, panier moyen <b>${euros(s.avg_basket_cents)}</b></li>
          <li><b>${number(s.failed_payments)}</b> paiements refusés (${rate} % des commandes)</li>
          <li>${number(s.alerts.length)} alerte(s) temps réel ces 30 dernières minutes</li></ul>
          <p class="ai-note">Source : flux Kafka → Spark, dernier calcul il y a ${age(s.freshness_seconds)}.</p>`;
      }
      case "failures": {
        if (!s.failed_payments) return "<p>Aucun paiement refusé aujourd’hui.</p>";
        const spike = s.alerts.find((a) => a.alert_type === "payment_failure_spike");
        return `<p><b>${number(s.failed_payments)}</b> paiements ont été refusés aujourd’hui.</p>
          <p>Dans cette plateforme, la règle métier refuse tout paiement <b>au-dessus de 200 €</b> : ce sont donc surtout
          des paniers importants. À chaque refus, la saga a rendu le stock réservé.</p>
          ${spike ? `<p><b>Attention :</b> Un pic a été détecté : <i>${esc(spike.detail)}</i>.</p>` : ""}
          <p><b>Piste :</b> proposer le paiement en plusieurs fois au-delà de 200 € (trois pots de whey 2 kg suffisent à dépasser ce seuil), et suivre le taux de refus par heure.</p>`;
      }
      case "stock": {
        if (!s.low_stock.length) return "<p>Aucun produit sous le seuil de stock bas (5 unités).</p>";
        const rows = s.low_stock.slice(0, 5).map((p) => `<li><b>${esc(productName(p.product_id))}</b> : ${number(p.product_total)} unité(s)</li>`).join("");
        return `<p>${number(s.low_stock.length)} produit(s) sous le seuil de 5 unités :</p><ul>${rows}</ul>
          <p>Taux de rupture du catalogue suivi : <b>${(s.out_of_stock_rate * 100).toLocaleString("fr-FR", { maximumFractionDigits: 1 })} %</b>.
          Je vous conseille de prévenir l’équipe logistique pour un réassort, en priorité sur les références à forte rotation (whey, créatine).</p>`;
      }
      case "peak": {
        if (!s.hourly.length) return "<p>Pas encore de commande aujourd’hui.</p>";
        const top = s.hourly.reduce((a, b) => (b.orders > a.orders ? b : a));
        const hour = new Date(top.hour).getHours();
        return `<p>L’heure la plus chargée est <b>${String(hour).padStart(2, "0")} h – ${String((hour + 1) % 24).padStart(2, "0")} h</b>,
          avec <b>${number(top.orders)}</b> commande(s).</p><p class="ai-note">Calculé sur les fenêtres d’une minute de Spark, regroupées par heure.</p>`;
      }
      case "catalog": {
        const products = state.products.filter((p) => p.status === "active");
        if (!products.length) return "<p>Le catalogue n’est pas encore chargé. Ouvrez l’onglet Catalogue puis reposez la question.</p>";
        const groups = new Map();
        for (const p of products) groups.set(p.category, [...(groups.get(p.category) || []), p]);
        const rows = [...groups].sort((a, b) => b[1].length - a[1].length).map(([category, items]) => {
          const prices = items.map((p) => p.priceCents);
          const range = Math.min(...prices) === Math.max(...prices) ? euros(prices[0]) : `${euros(Math.min(...prices))} – ${euros(Math.max(...prices))}`;
          return `<li><b>${esc(category)}</b> : ${number(items.length)} référence(s), ${range}</li>`;
        }).join("");
        return `<p>La gamme active compte <b>${number(products.length)}</b> références dans <b>${number(groups.size)}</b> catégories :</p><ul>${rows}</ul>
          <p class="ai-note">Chaque catégorie a ses propres caractéristiques (protéines par dose, contenance d’un shaker…), d’où le catalogue dans MongoDB.</p>`;
      }
      case "sql":
        return `<p>Voici la requête, sur la table <code>consumption.sales_by_category</code> du lac :</p>
          <pre class="ai-code">SELECT category,
       SUM(units_sold)    AS unites,
       SUM(revenue_euros) AS ca_euros
FROM   consumption.sales_by_category
WHERE  category IN ('Protéines', 'Créatine')
GROUP  BY category
ORDER  BY ca_euros DESC;</pre>
          <p class="ai-note">Lecture seule : votre rôle analyste ne peut rien modifier.</p>`;
      default:
        return `<p>Bonne question ! Dans cette version de démonstration, je ne suis pas encore relié à un modèle de langage :
          je sais répondre aux questions proposées ci-dessous, à partir des vrais chiffres de la plateforme.</p>`;
    }
  }

  function intentOf(text) {
    const t = text.toLowerCase();
    if (/résum|activit|aujourd|journée|bilan/.test(t)) return "summary";
    if (/paiement|échou|echou|refus/.test(t)) return "failures";
    if (/stock|rupture|réassort/.test(t)) return "stock";
    if (/heure|pic|chargé|charge/.test(t)) return "peak";
    if (/gamme|catalogue|réparti|repartit/.test(t)) return "catalog";
    if (/sql|requête|requete|catégor|protéine|créatine/.test(t)) return "sql";
    return "help";
  }

  // ------------------------------------------------------------------ UI
  function build() {
    document.body.insertAdjacentHTML("beforeend", `
      <button class="ai-fab hidden" id="ai-fab" type="button" aria-label="Ouvrir l’assistant analyste" aria-expanded="false">
        <span class="ai-fab-icon">✦</span><span class="ai-fab-text">Assistant</span>
      </button>
      <section class="ai-panel hidden" id="ai-panel" role="dialog" aria-label="Assistant analyste">
        <header class="ai-head">
          <span class="ai-avatar">✦</span>
          <div><strong>Assistant analyste</strong><small><span class="ai-dot"></span>Démo · réponses simulées</small></div>
          <button class="ai-close" id="ai-close" type="button" aria-label="Fermer">×</button>
        </header>
        <div class="ai-messages" id="ai-messages" aria-live="polite"></div>
        <div class="ai-suggestions" id="ai-suggestions"></div>
        <form class="ai-input" id="ai-form">
          <input id="ai-text" autocomplete="off" placeholder="Posez une question sur les ventes, les stocks de whey…" aria-label="Votre question">
          <button type="submit" aria-label="Envoyer">➤</button>
        </form>
      </section>`);
    $("#ai-suggestions").innerHTML = SUGGESTIONS.map(([id, label]) => `<button type="button" data-intent="${id}">${esc(label)}</button>`).join("");
    $("#ai-fab").addEventListener("click", () => toggle());
    $("#ai-close").addEventListener("click", () => toggle(false));
    $("#ai-suggestions").addEventListener("click", (event) => {
      const chip = event.target.closest("[data-intent]");
      if (chip) ask(chip.textContent, chip.dataset.intent);
    });
    $("#ai-form").addEventListener("submit", (event) => {
      event.preventDefault();
      const text = $("#ai-text").value.trim();
      if (text) { $("#ai-text").value = ""; ask(text, intentOf(text)); }
    });
    document.addEventListener("keydown", (event) => { if (event.key === "Escape" && open) toggle(false); });
  }

  function push(role, html) {
    const box = $("#ai-messages");
    box.insertAdjacentHTML("beforeend", `<div class="ai-msg ai-${role}">${html}</div>`);
    box.scrollTop = box.scrollHeight;
  }

  function ask(text, intent) {
    if (busy) return;
    busy = true;
    push("user", `<p>${esc(text)}</p>`);
    $("#ai-suggestions").classList.add("compact");  // shown in full until the first question
    push("bot ai-typing", "<span></span><span></span><span></span>");
    window.setTimeout(() => {
      $("#ai-messages .ai-typing")?.remove();
      push("bot", answer(intent));
      busy = false;
    }, 700 + Math.random() * 500);
  }

  function toggle(force) {
    open = force ?? !open;
    $("#ai-panel").classList.toggle("hidden", !open);
    $("#ai-fab").setAttribute("aria-expanded", String(open));
    if (open && !greeted) {
      greeted = true;
      push("bot", "<p>Bonjour, je suis l’assistant d’analyse FitMarket. Je m’appuie sur les chiffres temps réel de la plateforme : ventes de compléments, stocks, paiements. Que voulez-vous savoir ?</p>");
    }
    if (open) $("#ai-text").focus();
  }

  function sync() {  // show for analysts only, hide (and close) for everyone else
    const show = isAnalyst();
    $("#ai-fab").classList.toggle("hidden", !show);
    if (!show && open) toggle(false);
  }

  build();
  sync();
  const _updateUser = updateUser;
  updateUser = function () { _updateUser(); sync(); };
})();
