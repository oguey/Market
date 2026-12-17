# Projet Market — Dossier technique

**Mastère Spécialisé Data & Generative AI Engineering — Bloc 1 : Construire, superviser et développer une architecture de stockage et de traitement de données**

Équipe : Ahmed Amamou, Oumou Khairy Gueye — Dépôt : `github.com/oguey/Market`

---

## Sommaire

1. Contexte et besoins
2. Architecture cible
3. Volet 1 — Stockage des données (SQL et NoSQL)
4. Volet 2 — Data Lake et Lakehouse
5. Volet 3 — Plateforme de microservices et API
6. Volet 4 — Traitement temps réel
7. Performance des pipelines
8. Scalabilité, disponibilité et résilience
9. Qualité, sécurité et exploitation
10. Difficultés rencontrées et arbitrages
11. Répartition du travail
12. Annexes : correspondance avec la grille d'évaluation, matrice des droits, démonstration

---

## 1. Contexte et besoins

**FitMarket** est un e-commerçant fictif de **nutrition sportive** (protéines, créatine, barres, compléments,
accessoires), organisé en plusieurs domaines (catalogue, commandes, paiement, logistique). Sa plateforme actuelle repose sur des bases relationnelles cloisonnées, un reporting à J+1 et aucune vision temps
réel. La direction data demande une plateforme capable :

- d'unifier le stockage transactionnel et analytique de tous les domaines ;
- d'exposer données et fonctions aux équipes internes (BI, marketing, logistique) par des API documentées ;
- de détecter en quasi temps réel les événements critiques (rupture de stock, échecs de paiement, pic d'activité) ;
- d'absorber les pics (soldes, Black Friday) sans dégradation de service.

Le livrable visible est une **console d'exploitation à cinq onglets** : *Vue d'ensemble* (chiffres du jour,
commandes par heure, alertes en direct), *Commandes*, *Catalogue*, *Logistique* (remplissage des entrepôts,
alerte au-delà de 90 %) et *Observabilité* (santé de chaque service). Le sujet précise que le jury vérifie que
**ce que l'écran affiche vient des bases, des API et du flux Kafka**, et non de chiffres écrits à la main :
c'est le fil conducteur de nos choix.

### Contraintes que nous nous sommes fixées

| Contrainte | Conséquence sur l'architecture |
|---|---|
| Tout démarre avec **une seule commande** (`docker compose up`) | Composants open source conteneurisés, aucun compte cloud |
| Le jury doit pouvoir rejouer la démonstration sur un **portable de 8 Go** | Mémoire bornée par composant, une seule JVM Spark pour le temps réel |
| Aucune donnée sensible dans le dépôt | Secrets dans `.env` (non versionné), modèle `.env.exemple` |
| Données justes avant tout pour l'argent et le stock (CAP : cohérence) | PostgreSQL ACID pour commandes, stock et paiements |
| Le temps réel coûte cher : seulement là où l'attente se paie | Streaming pour paiement et logistique, micro-lot pour l'analyste, API classique pour le catalogue |

---

## 2. Architecture cible

La plateforme suit les cinq couches du sujet (schéma détaillé : `docs/ARCHITECTURE.md`).

| Couche | Composants | Rôle |
|---|---|---|
| 1. Sources | Console web, services métier, script de démonstration | Produisent transactions et événements |
| 2. Ingestion et streaming | Kafka (mode KRaft), topics `market.orders` et `market.stock` (3 partitions chacun), Spark Structured Streaming | Transport ordonné des événements, calcul par fenêtres, alertes |
| 3. Stockage | PostgreSQL 16 (un schéma et un rôle par service), MongoDB 7 (catalogue), stockage S3 RustFS (lac en 4 zones, Parquet + Delta Lake) | OLTP cohérent, documents souples, historique analytique |
| 4. Services et API | 6 microservices FastAPI derrière une passerelle NGINX (JWT, limite de débit, bascule) ; REST + GraphQL versionnés `/v1` | Seule porte d'accès aux données |
| 5. Consommateurs | Console 5 onglets, Grafana, Prometheus, Jaeger, Kafka UI, catalogue de données | Exploitation, BI, supervision |

**Principe structurant : chaque service possède ses données.** Un service ne lit jamais les tables d'un autre ;
il appelle son API. Une commande traverse ainsi quatre services (Commandes → Catalogue pour les prix, Stock pour
la réservation, Paiement pour l'encaissement) et une saga rend le stock si le paiement échoue.

**Deux chemins pour les données :**

- **Chemin opérationnel et temps réel.** Les services publient leurs événements dans Kafka après chaque
  changement validé. Spark calcule fenêtres, états et alertes et les écrit dans une **couche de service**
  (schéma PostgreSQL `analytics`), lue par l'API `dashboard` qui alimente la console. Délai visé : quelques secondes.
- **Chemin analytique.** Les bases et le flux Kafka sont copiés dans la zone *raw* du lac, puis nettoyés
  (*staging*), pseudonymisés et contrôlés (*curated*, tables Delta), et agrégés (*consumption*) pour la BI.

| Service | Données | API | Appelle |
|---|---|---|---|
| orders | PostgreSQL `orders` | REST `/v1/orders`, `/v1/customers` | catalog, inventory, payments ; publie `market.orders` |
| inventory | PostgreSQL `inventory` | REST `/v1/inventory`, `/v1/warehouses`, `/v1/reservations` | publie `market.stock` |
| payments | PostgreSQL `payments` | REST `/v1/payments` (refus au-delà de 200 €) | — |
| catalog (×2) | MongoDB `catalog` | GraphQL `/v1/graphql` | — |
| auth | PostgreSQL `auth` | REST `/v1/auth/*` (login, refresh, utilisateurs, rôles) | — |
| dashboard | PostgreSQL `analytics` (lecture seule) | REST `/v1/dashboard/*` | — |

---

## 3. Volet 1 — Stockage des données (SQL et NoSQL)

### 3.1 Choix des moteurs (ADR-001, ADR-002, ADR-003)

| Données | Moteur | Pourquoi | Écarté |
|---|---|---|---|
| Commandes, stock, paiements, utilisateurs | **PostgreSQL** | Transactions ACID, contraintes `CHECK` et clés étrangères, verrous de ligne (`SELECT … FOR UPDATE`) : vendre un produit qui n'est plus en stock est le premier risque métier. Choix **CP** au sens CAP. | MongoDB (transactions multi-documents plus lourdes, données régulières) ; Cassandra (cohérence à terme : « vérifier puis décrémenter » n'est pas sûr) |
| Catalogue produits | **MongoDB** | Caractéristiques variables selon la catégorie (saveur et protéines par dose d'une whey, contenance et matière d'un shaker), lectures fréquentes, écritures rares | PostgreSQL `jsonb` (le sujet demande un moteur NoSQL ; indexation de nombreux attributs moins naturelle) |

**Un serveur PostgreSQL, un schéma et un rôle par service** (`orders_svc`, `inventory_svc`, `payments_svc`,
`auth_svc`, plus `streaming_svc` et `dashboard_svc` pour la couche de service). La base elle-même interdit à un
service de lire les tables d'un autre ; un test le prouve (`permission denied`). Il n'y a donc **aucune clé
étrangère ni jointure entre services** : `product_id` et `order_id` sont des liens que le code vérifie (Commandes
refuse un produit inconnu ou archivé avec une erreur 422).

### 3.2 Modélisation et intégrité

- **orders** : `customers`, `orders`, `order_items`. Une commande et ses lignes sont écrites dans une seule
  transaction ; `UNIQUE(idempotency_key)` garantit qu'une même requête rejouée ne crée qu'une commande.
- **inventory** : `warehouses` (capacité), `stock` (clé produit × entrepôt, `CHECK (quantity >= 0)`),
  `reservations` et `reservation_items` (clé `order_id` : une réservation par commande, idempotente).
- **payments** : un paiement par commande (index unique sur `order_id`).
- **auth** : `users` (mot de passe haché bcrypt), `roles`, `user_roles`.
- **analytics** (couche de service du temps réel) : `order_windows`, `warehouse_fill`, `product_stock`, `alerts`,
  avec des clés naturelles qui rendent chaque écriture idempotente (§ 6.4).
- Les prix sont **en centimes** (entiers) dans les deux bases : aucune erreur d'arrondi.

La réservation verrouille les lignes de stock **dans un ordre fixe** (`product_id` trié), ce qui évite les
interblocages entre commandes concurrentes, et peut prélever sur plusieurs entrepôts dans la même transaction.
Même si le code avait un défaut, la contrainte `CHECK` rend la survente impossible.

### 3.3 Index, mesurés avec EXPLAIN

Sur un jeu de **300 052 commandes** (script `db/postgres/volet1/01_generate_load.sql`), la requête « 10 dernières
commandes d'un client » passe de **3 064 pages lues et 30 ms** (Seq Scan) à **17 pages et 0,09 ms** (Index Scan)
grâce à l'index composite. Le script de preuve retire l'index dans une transaction puis fait `ROLLBACK` : l'index
réel n'est jamais perdu.

Côté MongoDB, sur 5 000 produits (`tests/test_catalog_indexes.py`) :

| Requête | Sans index | Avec index |
|---|---|---|
| Produit par `product_id` | COLLSCAN, 5 000 documents lus | IXSCAN, 1 document |
| Produits d'une catégorie | COLLSCAN, 5 000 | IXSCAN, 1 000 |
| Recherche « whey » | COLLSCAN, 5 000 | index texte (TEXT_MATCH), 100 |

Index du catalogue : `product_id` unique, `category`, `tags`, index texte français sur `name + description`.
Un validateur `$jsonSchema` contrôle les champs fixes ; `attributes` reste libre.

### 3.4 Partitionnement (ADR-009)

Le sujet suggère de découper les commandes par date. PostgreSQL impose que toute clé primaire ou contrainte
`UNIQUE` d'une table partitionnée contienne la colonne de partition : partitionner `orders.orders` aurait
cassé `UNIQUE(idempotency_key)` (l'idempotence de la saga) et la clé étrangère des lignes. **Nous partitionnons
donc le journal `orders.order_events`** (partitions mensuelles, alimenté par un trigger, sans changement de code).
Une requête sur le mois courant ne lit qu'une partition (`Subplans Removed: 16`, 13 ms contre 34 ms sans filtre
de date). Les anciens mois se détachent instantanément ; une partition DEFAULT sert de filet de sécurité.

### 3.5 Sauvegarde et restauration testées

- **PostgreSQL** (`db/postgres/volet1/05_backup_restore_test.sh`) : `pg_dump` au format compressé + sauvegarde
  des rôles, restauration dans une base temporaire, comparaison du nombre de lignes par table et d'une somme de
  contrôle des commandes, vérification que les droits par service ont survécu. Sur 300 052 commandes : archive de
  18 Mo, restauration identique.
- **MongoDB** (`db/mongo/volet1/backup_restore_test.sh`) : `mongodump` en archive compressée, restauration dans
  une base temporaire, comparaison du nombre de documents, d'une empreinte, des index et du validateur.

---

## 4. Volet 2 — Data Lake et Lakehouse (ADR-011)

### 4.1 Stockage objet et zones

Le lac repose sur un stockage **compatible S3** dans Docker. MinIO, le choix évident, a cessé de distribuer ses
images en 2026 : nous utilisons **RustFS**. Les jobs n'utilisent que l'API S3 standard, ce qui permet de changer
de stockage en modifiant une URL. Un compartiment par zone :

| Zone | Contenu | Format | Données personnelles | Passage à la zone suivante |
|---|---|---|---|---|
| **raw** | Copie fidèle des sources (8 tables PostgreSQL, la collection MongoDB, tous les messages Kafka) | Parquet, par date | Oui — accès restreint | À chaque extraction (batch) ou chaque minute (flux) ; rien n'est modifié |
| **staging** | Données dédoublonnées et normalisées ; lignes invalides dans `_rejected` avec leur raison | Parquet / Delta | Oui — accès restreint | Quand les types, formats et doublons sont traités |
| **curated** | Tables de confiance ; email remplacé par un code (SHA-256 salé), nom supprimé | **Delta Lake** | Non | Quand la pseudonymisation est faite **et** que les contrôles bloquants passent |
| **consumption** | Agrégats métier : ventes par jour et par catégorie, stock par entrepôt, historique du streaming | Delta Lake | Non | Quand une question métier est servie ; documenté au catalogue |

Le schéma `auth` n'est jamais extrait (empreintes de mots de passe).

### 4.2 Transformation avec Spark

Une chaîne de jobs PySpark, lancée à la demande et ordonnée par `depends_on` :
`lake-extract` (PostgreSQL et MongoDB → raw) → `lake-staging` (normalisation, dédoublonnage, rejets, rapport)
→ `lake-curated` (pseudonymisation, contrôles qualité, tables Delta) → `lake-consumption` (agrégats + catalogue).
Le flux de stock alimente aussi le lac en continu : la requête `raw_events` copie chaque message Kafka en zone raw
(puits fichier exactly-once), la requête `stock_lake` écarte les événements invalides dans
`staging/_rejected/stock_events` et ajoute les valides à `curated/stock_events`. Le lac est donc alimenté **en
batch et en streaming**, comme le demande le sujet.

### 4.3 Qualité des données

Contrôles **bloquants** (le job s'arrête avant toute écriture) : unicité des clés (`customers.id`,
`orders.id`, `products.product_id`, unicité des emails), références valides (`orders → customers`,
`order_items → orders`, `payments → orders`, `stock → warehouses`). Contrôles **d'avertissement** : lignes de
commande vers un produit inconnu du catalogue, total d'une commande égal à la somme de ses lignes. Chaque exécution
écrit un rapport (`curated/_quality`) : règle, gravité, nombre de violations, résultat. Les lignes rejetées sont
gardées avec la raison du rejet, jamais supprimées en silence.

### 4.4 Lakehouse : Delta Lake et retour dans le temps

Les zones curated et consumption sont en **Delta Lake** : écritures atomiques (jamais de table à moitié écrite),
schéma contrôlé, historique des versions. Le job `lake-time-travel` affiche l'historique d'une table, compte les
lignes de chaque version (`versionAsOf`), montre les lignes ajoutées entre deux versions et peut **restaurer** une
version (`RESTORE … TO VERSION AS OF n`, lui-même une nouvelle version : on peut revenir en avant).

### 4.5 Catalogue de données et protection des données personnelles

`docs/DATA_CATALOG.md` est **généré à partir des schémas réels** à chaque exécution de `lake-consumption` : pour
chaque jeu de données, sa zone, sa source, son responsable, sa date de mise à jour, ses colonnes et ses types.
Conformément au RGPD (minimisation, pseudonymisation), l'email client est remplacé par un code dès la sortie de
staging (le sel est un secret de `.env`, on garde le domaine pour l'analyse), le nom est supprimé, et les zones
raw et staging, qui contiennent encore des données personnelles, sont réservées à l'équipe data.

---

## 5. Volet 3 — Plateforme de microservices et API

### 5.1 Découpage et contrats (ADR-001, ADR-003, ADR-007)

Six services, chacun avec ses données : les quatre du sujet (commandes, stock, paiement, catalogue), plus
**auth** (connexion) et **dashboard** (chiffres temps réel). Toutes les routes sont versionnées sous `/v1` ; un
changement incompatible irait dans `/v2` à côté de `/v1`.

- **REST** (commandes, stock, paiement, auth, dashboard) : le contrat OpenAPI de chaque service est **versionné
  dans le dépôt** et un test échoue si le code s'en écarte. Il est généré depuis le code puis relu en revue :
  c'est un écart assumé au « contrat d'abord » strict (deux sources de vérité avec FastAPI), documenté dans l'ADR-007.
- **GraphQL** (catalogue) : vraiment *schema-first* — `schema.graphql` est écrit d'abord, les resolvers
  l'implémentent (bibliothèque Ariadne). L'écran demande exactement les champs dont il a besoin. CRUD complet ;
  un produit qui a pu être commandé est **archivé** plutôt que supprimé (la suppression est réservée à l'admin).

### 5.2 Passerelle API (ADR-012)

NGINX est la **porte d'entrée unique** (port 3000) : il sert la console et route `/api/<service>/…`. Pour chaque
appel protégé, il demande au service auth (`/v1/auth/me`) si le jeton est valide (`auth_request`) : jeton absent,
falsifié, expiré ou de type *refresh* → 401 JSON sans atteindre le service. **Limite de débit** par adresse IP :
20 requêtes/s (rafale de 40) pour l'API, 10 par minute pour la connexion (contre la force brute) → 429 avec
`Retry-After`. Kong ou Traefik ont été écartés : un composant lourd de plus pour six petits services.

### 5.3 Authentification et autorisation (ADR-006, ADR-010)

- **Authentification** : `POST /v1/auth/login` vérifie le mot de passe (bcrypt, coût 12, temps constant même pour
  un email inconnu) et rend un **JWT d'accès de 15 minutes** et un jeton de renouvellement de 7 jours. Le JWT ne
  contient que `sub` (identifiant, jamais l'email), `roles` et `exp`.
- **Autorisation (RBAC)** : cinq rôles (admin, catalog_manager, analyst, logistics, service_account). Chaque
  service **revérifie** le jeton (défense en profondeur) et applique la matrice des droits avec une dépendance
  réutilisable `require_roles(...)` ; en GraphQL, le contrôle est fait **par resolver**. En cas de doute, l'accès
  est refusé. Chaque refus (401/403) est journalisé avec l'utilisateur et l'action ; chaque action d'admin
  (création d'utilisateur, attribution de rôles) aussi.
- Les appels entre services utilisent un jeton court (5 min) du rôle `service_account`.
- Démonstration : sans jeton → 401 ; jeton expiré → 401 ; analyst sur `POST /v1/orders` → 403 ; admin → 201.

### 5.4 Cohérence : saga et idempotence (ADR-004)

Une commande touche trois bases ; une transaction distribuée n'est pas possible entre services HTTP.
Commandes **orchestre une saga** : prix au catalogue → commande `pending` (en une transaction) → réservation de
stock → paiement → confirmation. Si le paiement est refusé, la **compensation** rend le stock
(`/reservations/{id}/release`) et la commande passe en `payment_failed`. L'idempotence est garantie à chaque
étape (en-tête `Idempotency-Key` côté Commandes, clé `order_id` côté Stock et Paiement) : rejouer une requête
ne réserve ni n'encaisse jamais deux fois, ce qui rend les retries sûrs. Une saga chorégraphiée par Kafka a été
écartée : flux dispersé, plus difficile à démontrer et à déboguer.

### 5.5 Résilience (ADR-005)

Chaque appel sortant passe par **bulkhead** (10 appels simultanés par dépendance, refus immédiat au-delà) →
**circuit breaker** (ouvert après 3 échecs, demi-ouvert après 10 s) → **retry** (2 essais avec attente
exponentielle, seulement sur erreur réseau ou 5xx) → **timeout** (2 s). Quand un circuit est ouvert, Commandes
refuse la commande **avant toute écriture**. L'état des disjoncteurs est exporté vers Prometheus. Démonstration :
`docker compose stop inventory`, les commandes répondent 503 puis `circuit open`, Grafana montre le circuit ouvert.

### 5.6 Observabilité (ADR-013, ADR-016)

- **Métriques** : chaque service expose `/metrics` (requêtes, latence, codes HTTP, disjoncteurs,
  `service_health`) ; la passerelle via un exporteur NGINX ; le streaming ses propres métriques. Prometheus
  collecte toutes les 5 s.
- **Tableaux de bord Grafana** provisionnés : *Vue d'ensemble* (une tuile OK/DÉGRADÉ par composant, débit,
  latence p95, erreurs, refus d'accès, disjoncteurs, alertes actives) et *Temps réel* (débit, lag Kafka, latence
  p95/p99, fraîcheur, alertes par type, rejets).
- **Traces** OpenTelemetry vers Jaeger : une commande = une trace à travers les quatre services et les requêtes SQL.
- **Logs** lisibles avec le nom du service, l'utilisateur et l'action.
- **Alertes** (`observability/prometheus/alerts.yml`) : service arrêté, service dégradé (sa base ne répond plus),
  taux d'erreurs > 1 %, disjoncteur ouvert, lag Kafka > 1 000 messages, latence temps réel p95 > 5 s.

---

## 6. Volet 4 — Traitement temps réel (ADR-014, ADR-015)

### 6.1 Où le temps réel est-il utile ? Un arbitrage par rôle

Le streaming coûte plus cher qu'un traitement par lot ; nous l'utilisons là où l'attente se paie, en suivant le
tableau du sujet.

| Rôle | Besoin | Notre choix | Indicateurs suivis |
|---|---|---|---|
| service_account (paiement) | Voir un pic d'échecs de paiement avant la fin de la commande | Streaming, fenêtres d'1 min, alerte ≥ 3 échecs | Alertes, latence, écart de comptage = 0 après panne |
| admin (exploitation) | Savoir en quelques secondes qu'un service ou le flux est dégradé | Collecte toutes les 5 s, alertes Prometheus | Délai panne → alerte < 10 s, lag, taux d'erreurs |
| logistics | Voir un entrepôt ≥ 90 % ou une rupture avant qu'elle arrive | Streaming, chemin rapide toutes les 2 s, partitions par entrepôt | Latence événement → écran p95, débit |
| analyst (BI) | Ventes du jour, pic de commandes | **Micro-lot de 10 s** suffisant (adéquation « moyenne ») | Fraîcheur < 60 s, temps de réponse API |
| catalog_manager | Voir un prix modifié pris en compte | **Pas de streaming** : une API classique suffit | Erreurs des mutations |

### 6.2 Événements et topics Kafka

- `market.orders` — publié par Commandes à chaque changement de statut (`order.status_changed`), **clé =
  order_id** : tous les événements d'une commande restent dans l'ordre dans une même partition.
- `market.stock` — publié par Stock après chaque mouvement validé (`stock.changed` : réglage, réservation,
  restitution, plus une photo complète au démarrage), **clé = warehouse_id** comme le recommande le sujet pour la
  logistique. Les événements portent des **valeurs absolues** (quantité de la ligne, total du produit, remplissage
  de l'entrepôt) : un consommateur n'a besoin que du dernier événement par clé, et un événement perdu ou rejoué
  ne laisse jamais un total faux.
- Publication **après la validation** de la transaction (on n'annonce jamais un changement annulé), non
  bloquante : si Kafka est indisponible, une commande n'est ni ralentie ni refusée. Producteur idempotent,
  `acks=all`. Trois partitions par topic, Kafka en mode KRaft (sans ZooKeeper).

### 6.3 Traitement avec Spark Structured Streaming

Une seule application Spark (une JVM) exécute quatre requêtes, chacune avec son **checkpoint** :

| Requête | Entrée | Traitement | Sortie | Déclenchement |
|---|---|---|---|---|
| orders | `market.orders` | Watermark 2 min, dédoublonnage par `event_id`, **fenêtres d'1 minute** par statut, alertes « pic d'échecs de paiement » et « pic de commandes » | `analytics.order_windows`, `analytics.alerts`, historique Delta | 10 s |
| stock | `market.stock` | Contrôle qualité, **état compact** (dernier événement par entrepôt et par produit), alertes saturation ≥ 90 %, stock bas, rupture | `analytics.warehouse_fill`, `product_stock`, `alerts` | 2 s |
| stock_lake | `market.stock` | Rejets avec raison, ajout Delta | `staging/_rejected`, `curated/stock_events` | 1 min |
| raw_events | les deux topics | Copie fidèle | `raw/events` (Parquet, par topic et par jour) | 1 min |

Flink a été envisagé et écarté : Spark et Delta sont déjà utilisés par le lac, un seul moteur à faire tourner et à
expliquer. Une simple boucle d'interrogation de la base a été écartée : charge sur PostgreSQL, aucun historique,
pas de rejeu.

### 6.4 Tolérance aux pannes et exactly-once

Kafka → Spark est « au moins une fois » : après une panne, Spark relit depuis le checkpoint et **rejoue le dernier
micro-lot**. Trois mécanismes rendent ce rejeu sans effet :

1. dédoublonnage par `event_id` dans la limite du watermark ;
2. écritures **idempotentes** dans la couche de service : `UPSERT` sur des clés naturelles (fenêtre × statut,
   entrepôt, produit, type d'alerte × objet × fenêtre), dans une seule transaction par lot ; un état n'est
   remplacé que par un événement **plus récent** ;
3. écritures Delta idempotentes (`txnAppId` + `txnVersion` = numéro de lot).

Nous obtenons ainsi un **exactly-once en effet** sur ce que voit l'écran. Démonstration : arrêter le conteneur
de streaming, envoyer 4 paiements refusés, le relancer : la fenêtre affiche 4, ni 0 ni 8.

### 6.5 Du flux à l'écran : la couche de service (ADR-015)

Les résultats de Spark sont écrits par `UPSERT` dans le schéma PostgreSQL `analytics` (rôle `streaming_svc` :
INSERT/UPDATE seulement) et lus par le service **dashboard** (rôle `dashboard_svc` : SELECT seulement), qui
alimente les onglets Vue d'ensemble et Logistique. Nous avons écarté la lecture directe des tables Delta par l'API
(lecture d'objets S3 à chaque requête, nombreuses petites versions) et un cache en mémoire alimenté par Kafka
(état perdu au redémarrage). Le Delta garde l'historique ; PostgreSQL garde la petite vue courante servie à l'écran,
avec des lectures de quelques millisecondes.

### 6.6 Surveillance du flux

Le job expose par requête : messages lus et traités par seconde, **lag Kafka** (calculé par le job, car Spark
garde ses offsets dans le checkpoint et non dans un groupe de consommateurs), durée des micro-lots, erreurs,
lignes rejetées, alertes par type et **latence événement → couche de service** (histogramme). Le service dashboard
exporte la **fraîcheur** des données servies.

---

## 7. Performance des pipelines (ADR-017)

### 7.1 Leviers d'optimisation retenus

| Levier | Où | Effet recherché |
|---|---|---|
| Index ciblés (composite, texte) | PostgreSQL, MongoDB | Lectures OLTP en millisecondes (§ 3.3) |
| Partitionnement par date et élagage des partitions | `orders.order_events` | Requêtes récentes sur une seule partition |
| Partitions Kafka par clé métier | `market.orders`, `market.stock` | Parallélisme tout en gardant l'ordre par commande / par entrepôt |
| **Séparation chemin rapide / chemin lac** | streaming du stock | Sortir les écritures Delta du chemin vers l'écran |
| Déclenchement adapté au rôle | 2 s (logistique), 10 s (analyste), 1 min (lac) | Payer la fraîcheur seulement là où elle sert |
| Lots d'une minute vers le lac | `raw_events`, `stock_lake` | Moins de petits fichiers et de versions Delta |
| État compact et valeurs absolues | stock | Pas de cumul d'état, pas de recalcul |
| `maxOffsetsPerTrigger` | lecture Kafka | Lots bornés après un arrêt (reprise régulière, pas d'à-coup) |
| Mémoire bornée et `shuffle.partitions = 2` | Spark | Adapté au volume d'un poste, pas de tâches vides |

### 7.2 Mesure avant / après

**Changement mesuré.** Le flux de stock écrivait l'état servi à l'écran **et** le lac (Delta) dans le même
micro-lot, toutes les 10 s. Il est désormais séparé en deux requêtes : un chemin rapide qui ne fait que des UPSERT
toutes les 2 s, et un chemin lac qui écrit en Delta une fois par minute (ADR-017).

**Méthode.** Même machine, mêmes conteneurs ; seule l'image du streaming change. `scripts/measure_latency.py`
fait 20 changements de stock à travers la passerelle et, pour chacun, interroge l'API lue par l'écran jusqu'à
voir la nouvelle valeur (détails et sorties brutes : `docs/PERFORMANCE.md`).

| Indicateur (20 changements de stock) | Avant | Après | Cible |
|---|---:|---:|---:|
| Latence événement → écran, p50 | 8,64 s | **2,97 s** | – |
| Latence événement → écran, p95 | 9,60 s | **4,22 s** | < 5 s, atteinte |
| Latence événement → écran, max | 10,23 s | **4,62 s** | – |
| Durée d'un micro-lot de stock, médiane (max) | 3,7 s (10,5 s) | **1,3 s (2,8 s)** | – |
| Commits Delta sur `curated/stock_events` | 21 | **3** | moins de petits fichiers |

Le p95 baisse de 56 % et passe sous la cible. Deux effets : l'écran n'attend plus jusqu'à 10 s le prochain
déclenchement, et un lot n'attend plus les commits Delta sur S3. Le lac reçoit toujours chaque événement, mais en
un lot par minute : 7 fois moins de versions et de petits fichiers.

### 7.3 Indicateurs suivis

| Indicateur | Cible (sujet) | Source |
|---|---|---|
| Latence événement → écran p95 (logistique) | < 5 s | `measure_latency.py`, `market_stream_event_latency_seconds` |
| Fraîcheur des données servies (analyste) | < 60 s | `market_dashboard_data_freshness_seconds` |
| Lag du consommateur | < 1 000 messages | `market_stream_kafka_lag_messages` |
| Délai panne → alerte (admin) | < 10 s | règles Prometheus (collecte et évaluation toutes les 5 s) |
| Écart de comptage après panne | 0 | démonstration arrêt / relance du streaming |
| Temps de réponse API p95 | < 500 ms | `http_request_duration_seconds` |
| Lignes rejetées | suivi | `market_stream_rejected_rows_total`, rapport qualité |

---

## 8. Scalabilité, disponibilité et résilience (ADR-016)

**Montée en charge.** Les services sont sans état : on les multiplie. Le catalogue, le plus sollicité en lecture
lors des pics, tourne en **deux instances** ; `docker compose up -d --scale catalog=3` en ajoute. Le DNS de Docker
renvoie toutes les instances, la passerelle les alterne et Prometheus découvre chaque instance. Kafka absorbe les
pics d'écriture (le flux est découplé des services) et ses partitions permettent d'ajouter des consommateurs.
PostgreSQL grandit d'abord verticalement, puis par réplicas de lecture ; le journal partitionné garde les requêtes
récentes rapides quand l'historique grossit.

**Disponibilité.** Si une instance du catalogue tombe, la passerelle rejoue la lecture sur l'autre
(`proxy_next_upstream`, jamais pour un POST non idempotent). Tous les conteneurs redémarrent automatiquement ;
le streaming reprend depuis ses checkpoints ; Commandes continue de fonctionner sans Kafka.

**Résilience.** Timeout, retry, circuit breaker et bulkhead (§ 5.5), saga avec compensation et idempotence
(§ 5.4), contrôles d'intégrité en base (§ 3.2), alertes en moins de 10 s (§ 5.6).

**Limites assumées et plan B.** PostgreSQL, MongoDB et Kafka tournent en un seul exemplaire pour tenir sur un
portable de 8 Go. En production, dans cet ordre : réplica PostgreSQL en flux avec bascule automatique (Patroni ;
les services n'ont besoin que de changer `POSTGRES_HOST`) ; replica set MongoDB de 3 membres ; Kafka à 3 brokers
avec `replication.factor = 3` et `min.insync.replicas = 2` (le producteur utilise déjà `acks=all`) ; checkpoints
du streaming sur stockage partagé ; Alertmanager pour pousser les alertes.

---

## 9. Qualité, sécurité et exploitation

- **Tests automatiques** : 105 tests sur une vraie base PostgreSQL 16 et un vrai MongoDB 7 démarrés dans le
  processus (sans Docker), avec les vrais scripts d'initialisation : saga et compensation, idempotence, circuit
  breaker, RBAC (401/403), isolation des schémas, contrats d'API, couche de service (rejeu idempotent, événement
  tardif), événements Kafka, index MongoDB. Plus 10 tests Spark (fenêtres, dédoublonnage, qualité, état compact,
  alertes) exécutés dans l'image Spark. L'intégration continue (GitHub Actions) lance les deux suites à chaque push.
- **Secrets** : aucun mot de passe dans le dépôt ; `.env` non versionné ; mots de passe hachés (bcrypt) ; clé JWT
  et sel de pseudonymisation dans `.env`.
- **Démarrage** : une commande (`docker compose up -d --build`), décrite dans le README, avec les comptes de
  démonstration et un script qui rejoue chaque scénario du jury.
- **Moindre privilège** partout : un rôle SQL par service, un rôle applicatif minimal par utilisateur, le
  dashboard en lecture seule, le streaming sans droit de suppression.

---

## 10. Difficultés rencontrées et arbitrages

| Difficulté | Arbitrage |
|---|---|
| MinIO a retiré ses images Docker en 2026 : `docker compose up` échouait | RustFS, compatible S3 ; jobs limités à l'API S3 standard pour rester remplaçables (ADR-011) |
| Partitionner `orders.orders` cassait l'idempotence et la clé étrangère des lignes | Partitionnement du journal `order_events` (ADR-009) |
| Le streaming n'était visible que dans Grafana, l'écran calculait ses chiffres dans le navigateur | Couche de service `analytics` + service dashboard (ADR-015) |
| Les écritures Delta sur S3 (~8 s par lot) dépassaient la cible de latence logistique | Chemin rapide séparé du chemin lac (ADR-017) |
| Contrat d'abord strict vs. FastAPI qui génère OpenAPI | Contrats générés, versionnés et vérifiés par test ; GraphQL vraiment schema-first (ADR-007) |
| La plateforme complète plus un second job Spark épuisaient la mémoire d'un poste de 8 Go | Mémoire bornée par composant, une seule JVM pour le temps réel, jobs batch un par un |
| Un modèle `.env.exemple` incomplet empêchait un premier démarrage | Toutes les variables documentées, démarrage testé depuis un clone vierge |
| Le « jour » du tableau de bord était calculé en UTC (minuit à Paris = 23 h UTC la veille) | Jour métier en heure de Paris, couvert par un test |
| Exactly-once de bout en bout avec Kafka → Spark → PostgreSQL | Au-moins-une-fois + rejeu rendu sans effet (dédoublonnage, UPSERT, Delta idempotent) |
| Publication d'un événement perdue si le service tombe entre la base et Kafka | Accepté (best effort) ; plan B : patron *outbox* |

---

## 11. Répartition du travail

Le projet a été mené à deux, chaque membre portant des volets entiers et relisant ceux de l'autre.

| Membre | Contributions principales |
|---|---|
| **Ahmed Amamou** | Découpage en microservices et socle commun (JWT/RBAC, client résilient, observabilité) ; services Commandes (saga, idempotence), Stock, Paiement, Catalogue GraphQL ; suite de tests sur vraies bases et CI ; contrats d'API ; couche de service temps réel et service dashboard ; flux de stock (Kafka → Spark → lac et écran) ; alertes Prometheus et tuiles d'état Grafana ; haute disponibilité du catalogue ; optimisation et mesure de la latence ; preuves MongoDB ; documentation (README, architecture, ADR-001 à 008 et 015 à 017) |
| **Oumou Khairy Gueye** | Modèle de données initial et scripts PostgreSQL/MongoDB ; preuves du volet 1 (index, partitionnement, sauvegarde) ; service d'authentification ; lac de données (extraction, staging, curated, consumption, catalogue) ; passerelle NGINX ; Prometheus, Grafana et traces OpenTelemetry ; Kafka et Spark Structured Streaming (fenêtres, checkpoint, alerte de paiement) ; console web et gestion des rôles (ADR-009 à 014) |

---

## 12. Annexes

### A. Correspondance avec la grille d'évaluation

| Compétence | Ce que nous montrons | Sections |
|---|---|---|
| C1.1 Base relationnelle | Schémas par service, intégrité, transactions, EXPLAIN, partitionnement, sauvegarde testée | 3.1–3.5 |
| C1.2 Base NoSQL | Catalogue à attributs variables, validateur, index texte, explain, sauvegarde testée | 3.1, 3.3, 3.5 |
| C1.3 Data Lake | 4 zones sur S3, Delta et time travel, qualité, pseudonymisation, catalogue, ingestion batch et flux | 4 |
| C1.4 Infrastructure scalable et résiliente | Instances multiples et bascule, résilience des appels, alertes < 10 s, plan B argumenté | 5.5, 5.6, 8 |
| C2.1 API | REST + GraphQL versionnés, contrats testés, passerelle, JWT + RBAC | 5.1–5.4 |
| C2.2 Système distribué / streaming | Kafka partitionné, fenêtres, watermark, état, checkpoint, exactly-once en effet, alertes à l'écran | 6 |
| C2.3 Transformation multi-sources | PostgreSQL + MongoDB + Kafka → lac, rejets motivés, contrôles qualité | 4.2–4.3, 6.3 |
| C2.4 Performance des pipelines | Leviers, indicateurs, mesure avant/après | 7 |

### B. Liste des ADR

ADR-001 Quatre services, une base par service · ADR-002 PostgreSQL pour commandes, stock et paiement · ADR-003
MongoDB et GraphQL schema-first pour le catalogue · ADR-004 Saga orchestrée et idempotence · ADR-005 Timeout,
retry, circuit breaker, bulkhead · ADR-006 JWT vérifié dans chaque service, RBAC dans le code · ADR-007 Contrats
REST versionnés · ADR-008 Tests sur vraies bases sans Docker · ADR-009 Partitionnement du journal des commandes ·
ADR-010 Service d'authentification · ADR-011 Lakehouse RustFS, quatre zones, Spark et Delta · ADR-012 Passerelle
NGINX · ADR-013 Traces OpenTelemetry et Jaeger · ADR-014 Kafka et Spark Structured Streaming · ADR-015 Couche de
service temps réel · ADR-016 Disponibilité, montée en charge et alertes · ADR-017 Optimisation du flux de stock.

### C. Scénario de démonstration

Voir le README, section *Demo for the jury* : commandes payées, saga avec paiement refusé, saturation d'entrepôt
et stock bas, RBAC 401/403/201, formulaire du catalogue, panne et reprise du streaming, circuit breaker, bascule
d'une instance du catalogue, zones du lac et time travel, mesure de latence.
