---
title: FitMarket — Plateforme data de bout en bout
subtitle: Dossier technique · Bloc 1 — Construire, superviser et développer une architecture de stockage et de traitement de données
cert: RNCP 40875 — Expert en ingénierie des données
program: Mastère Spécialisé Data & Generative AI Engineering
repo: https://anonymous.4open.science/r/fitmarket-data-platform-6D54/
team: Projet collectif — équipe de deux membres
date: Décembre 2026
---

## Synthèse

FitMarket est un e-commerçant fictif de nutrition sportive (protéines, créatine, barres, compléments, accessoires). Son système d'information repose sur des bases cloisonnées par domaine et un reporting calculé la nuit : une rupture de stock ou une série d'échecs de paiement n'est découverte que le lendemain. Nous avons conçu et réalisé une **plateforme data de bout en bout** qui unifie le stockage transactionnel et analytique, expose les données par des API sécurisées et détecte les événements critiques **en quelques secondes**.

La solution est un prototype fonctionnel de **18 conteneurs** qui démarre avec une seule commande. Elle couvre les quatre volets du sujet : stockage SQL et NoSQL, lac de données de type *lakehouse*, plateforme de microservices et d'API, traitement temps réel. Chaque choix est justifié par un *Architecture Decision Record* (17 ADR) et chaque affirmation importante est appuyée par une mesure ou un test reproductible.

| Indicateur | Résultat obtenu |
|---|---|
| Latence événement → écran (logistique), p95 | **9,60 s → 4,22 s** après optimisation (cible du sujet : < 5 s) |
| Requête « 10 dernières commandes d'un client » (300 052 commandes) | **30 ms → 0,09 ms** grâce à un index composite |
| Recherche dans le catalogue (5 000 produits) | **5 000 → 100** documents lus grâce à l'index texte |
| Garantie de traitement du flux | *Exactly-once* en effet : ni perte ni doublon après un arrêt volontaire |
| Une commande tracée de bout en bout | 4 services, 51 étapes, 103 ms (OpenTelemetry) |
| Qualité logicielle | 107 tests sur de vraies bases + 10 tests Spark, exécutés à chaque *push* |
| Données de démonstration | 2 440 commandes sur 90 jours (pic du Black Friday : 110 commandes) |

Le code source complet, anonymisé, est disponible à l'adresse suivante : **https://anonymous.4open.science/r/fitmarket-data-platform-6D54/**.

## Sommaire

[TOC]

## 1. Contexte et enjeux

### 1.1 L'entreprise et son problème

FitMarket vend en ligne des produits de nutrition sportive. Son activité est organisée en domaines — catalogue, commandes, paiement, logistique — qui disposent chacun de leur propre base de données. Cette organisation pose trois problèmes métier :

- **Une vision en retard.** Le reporting est calculé la nuit (J+1). Si la whey tombe en rupture à 10 h, l'équipe logistique le découvre le lendemain matin, après avoir perdu une journée de ventes.
- **Aucune alerte.** Une série de paiements refusés, un entrepôt presque plein ou un pic de commandes passent inaperçus.
- **Des pics difficiles à absorber.** Les soldes et le Black Friday multiplient le trafic, alors que l'infrastructure actuelle n'a pas été pensée pour monter en charge.

### 1.2 Ce que la direction data attend

La direction data nous demande une plateforme capable :

- d'unifier le stockage transactionnel et analytique de tous les domaines ;
- d'exposer les données aux équipes internes (BI, marketing, logistique) par des API documentées et sécurisées ;
- de détecter en quasi temps réel les événements critiques (rupture de stock, pic d'échecs de paiement, pic de commandes) ;
- d'absorber les pics d'activité sans dégradation de service.

Le livrable visible est une **console d'exploitation à cinq onglets** — Vue d'ensemble, Commandes, Catalogue, Logistique, Observabilité. Le sujet précise que le jury vérifie que **ce que l'écran affiche vient réellement des bases, des API et du flux Kafka**, et non de chiffres calculés à la main : c'est le fil conducteur de nos choix.

### 1.3 Contraintes et critères de décision

| Contrainte | Conséquence sur l'architecture |
|---|---|
| Démarrage en **une seule commande** | Composants open source conteneurisés (Docker Compose), aucun compte cloud |
| Démonstration sur un **portable de 8 Go** devant le jury | Mémoire bornée par composant, une seule JVM Spark pour le temps réel |
| L'argent et le stock doivent rester **exacts** | Base relationnelle ACID pour commandes, stock et paiements (choix CP du théorème CAP) |
| Données personnelles des clients (RGPD) | Pseudonymisation dans le lac, moindre privilège, aucun secret dans le dépôt |
| Le temps réel coûte cher | Streaming seulement là où quelques secondes comptent (paiement, logistique) |
| Délai d'un semestre, équipe de deux | Socle commun réutilisé par tous les services, tests automatiques dès le début |

## 2. Architecture cible

### 2.1 Vue d'ensemble

La plateforme suit les cinq couches proposées par le sujet. La figure ci-dessous montre chaque couche avec ses outils, les flux qui les relient et les préoccupations transverses.

![Architecture de la plateforme FitMarket : cinq couches et préoccupations transverses](img/diagramme-architecture.png)

Deux règles structurent l'ensemble :

- **Chaque service possède ses données.** Un service ne lit jamais les tables d'un autre : il appelle son API. La base elle-même l'impose, avec un schéma et un rôle SQL par service.
- **Deux chemins pour la donnée, selon l'urgence.** Le chemin temps réel (service → Kafka → Spark → couche de service → écran) prend quelques secondes ; le chemin analytique (bases et Kafka → lac → BI) privilégie l'historique et la qualité.

### 2.2 Les composants

| Service | Rôle | Données | API |
|---|---|---|---|
| Commandes | Crée les commandes et orchestre la saga | PostgreSQL, schéma `orders` | REST `/v1/orders`, `/v1/customers` |
| Stock | Quantités par entrepôt, réservations | PostgreSQL, schéma `inventory` | REST `/v1/inventory`, `/v1/reservations` |
| Paiement | Encaisse (refuse au-delà de 200 €) | PostgreSQL, schéma `payments` | REST `/v1/payments` |
| Catalogue (×2) | Produits et caractéristiques | MongoDB, collection `catalog` | GraphQL `/v1/graphql` |
| Auth | Connexion, jetons, rôles | PostgreSQL, schéma `auth` | REST `/v1/auth/*` |
| Dashboard | Chiffres temps réel pour l'écran | PostgreSQL, schéma `analytics` (lecture seule) | REST `/v1/dashboard/*` |

Les composants d'infrastructure sont Kafka (mode KRaft, deux topics de trois partitions), Spark Structured Streaming, un stockage objet compatible S3 (RustFS) au format Delta Lake, une passerelle NGINX, et la chaîne de supervision Prometheus, Grafana et Jaeger.

![La console d'exploitation : Vue d'ensemble alimentée par le flux temps réel](img/console-overview.png)

## 3. Stockage des données (C1.1, C1.2)

### 3.1 Le bon moteur pour chaque donnée

| Données | Moteur retenu | Justification | Alternatives écartées |
|---|---|---|---|
| Commandes, stock, paiements, utilisateurs | **PostgreSQL 16** | Transactions ACID, contraintes `CHECK` et clés étrangères, verrous de ligne : la survente est le premier risque métier. Choix **CP** du théorème CAP. | MongoDB (transactions multi-documents plus lourdes, données régulières) ; Cassandra (cohérence à terme : « vérifier puis décrémenter » n'est pas sûr) |
| Catalogue produits | **MongoDB 7** | Caractéristiques différentes selon la catégorie : saveur et protéines par dose pour une whey, contenance et matière pour un shaker. Lectures fréquentes, écritures rares. | PostgreSQL `jsonb` (le sujet demande un moteur NoSQL ; indexer de nombreux attributs variables est moins naturel) |

### 3.2 Modélisation et intégrité (PostgreSQL)

Un seul serveur PostgreSQL héberge **un schéma et un rôle par service** (`orders_svc`, `inventory_svc`, `payments_svc`, `auth_svc`, plus `streaming_svc` et `dashboard_svc` pour la couche temps réel). Un service ne peut techniquement pas lire les tables d'un autre ; un test automatique le prouve (`permission denied`). Il n'y a donc ni clé étrangère ni jointure entre services : le lien `product_id` entre PostgreSQL et MongoDB est vérifié par le service Commandes, qui refuse un produit inconnu ou archivé.

- Une commande et ses lignes sont écrites **dans une seule transaction**.
- Le stock porte la contrainte `CHECK (quantity >= 0)` : même si le code avait un défaut, la base refuserait de vendre un produit absent.
- Les réservations verrouillent les lignes de stock **dans un ordre fixe**, ce qui évite les interblocages entre commandes concurrentes.
- `UNIQUE(idempotency_key)` garantit qu'une même requête rejouée ne crée qu'une commande.
- Les prix sont stockés **en centimes** (entiers) : aucune erreur d'arrondi.

### 3.3 Performance mesurée : index et partitionnement

Sur un jeu de **300 052 commandes**, la requête « les dix dernières commandes d'un client » passe de **3 064 pages lues et 30 ms** (parcours séquentiel) à **17 pages et 0,09 ms** grâce à un index composite (`EXPLAIN ANALYZE`). Le script de preuve retire l'index dans une transaction annulée : l'index réel n'est jamais perdu.

Le sujet suggère de partitionner les commandes par date. PostgreSQL impose qu'une contrainte d'unicité d'une table partitionnée contienne la colonne de partition : partitionner `orders.orders` aurait cassé l'idempotence des commandes. **Nous partitionnons donc le journal des événements de commande par mois** (alimenté par un déclencheur, sans changement de code). Une requête sur le mois courant écarte 16 partitions sur 17 (13 ms contre 34 ms).

### 3.4 Le catalogue dans MongoDB

Chaque produit est un document. Les champs communs (identifiant, nom, catégorie, prix, statut) sont contrôlés par un validateur `$jsonSchema` ; le champ `attributes` reste libre. Un produit déjà commandé est **archivé** plutôt que supprimé.

| Requête (5 000 produits) | Sans index | Avec index |
|---|---|---|
| Produit par identifiant | parcours complet, 5 000 documents lus | `IXSCAN`, 1 document |
| Produits d'une catégorie | 5 000 | 1 000 |
| Recherche texte « whey » | 5 000 | 100 (index texte français) |

![Le catalogue : chaque produit garde ses propres caractéristiques](img/console-catalog.png)

### 3.5 Sauvegarde et restauration testées

Les deux bases disposent d'un script qui **sauvegarde, restaure dans une base temporaire et compare** : nombre de lignes ou de documents, somme de contrôle, index, droits par service et validateur. La sauvegarde PostgreSQL de 300 052 commandes (18 Mo) se restaure à l'identique.

## 4. Lac de données et transformations (C1.3, C2.3)

### 4.1 Quatre zones sur un stockage objet

Le lac repose sur un stockage **compatible S3**. MinIO, le choix habituel, a cessé de distribuer ses images en 2026 : nous utilisons **RustFS** et seulement l'API S3 standard, ce qui permet de changer de fournisseur en modifiant une adresse.

![Les quatre zones du lac et ce qui fait passer une donnée d'une zone à l'autre](img/diagramme-lac.png)

| Zone | Contenu | Format | Accès |
|---|---|---|---|
| **raw** | Copie fidèle des sources : 8 tables PostgreSQL, la collection MongoDB, chaque message Kafka | Parquet, par date | Restreint (données personnelles) |
| **staging** | Données dédoublonnées et normalisées ; lignes invalides gardées à part avec la raison du rejet | Parquet / Delta | Restreint |
| **curated** | Tables de confiance : email remplacé par un code, nom supprimé, contrôles qualité passés | **Delta Lake** | Équipe data |
| **consumption** | Agrégats métier : ventes par jour et par catégorie, stock par entrepôt | Delta Lake | BI |

Le schéma `auth` (empreintes de mots de passe) n'est jamais extrait.

### 4.2 Transformer plusieurs sources de façon fiable

Une chaîne de jobs **Spark** transforme les données zone par zone : extraction des bases vers *raw*, nettoyage vers *staging*, pseudonymisation et contrôles vers *curated*, agrégation vers *consumption*. Le flux Kafka alimente aussi le lac **en continu** : chaque message est copié en *raw* (écriture exactly-once), et les événements de stock valides sont ajoutés à *curated* chaque minute. Le lac est donc alimenté **en batch et en streaming**, à partir de **trois sources** (PostgreSQL, MongoDB, Kafka).

Exécution réelle de la chaîne batch sur l'historique de démonstration (rapport produit par le job *staging*) :

| Table | Lignes lues | Après dédoublonnage | Conservées | Rejetées |
|---|---:|---:|---:|---:|
| orders | 2 493 | 2 493 | 2 493 | 0 |
| order_items | 3 426 | 3 426 | 3 426 | 0 |
| payments | 2 464 | 2 464 | 2 464 | 0 |
| customers | 152 | 152 | 152 | 0 |
| reservations / lignes | 51 / 55 | 51 / 55 | 51 / 55 | 0 |
| products (MongoDB) | 6 | 6 | 6 | 0 |

Les données de démonstration étant générées proprement, aucune ligne n'est rejetée ici ; le mécanisme de rejet est vérifié par les tests automatiques (événements illisibles, quantités négatives, identifiants manquants).

Contrôles du passage en *curated* sur la même exécution : **11 contrôles, 11 réussis**.

| Contrôle | Gravité | Violations | Résultat |
|---|---|---:|---|
| Unicité des identifiants (clients, commandes, lignes, produits) | bloquant | 0 | OK |
| Unicité des emails clients | bloquant | 0 | OK |
| Commandes → clients, lignes → commandes, paiements → commandes, stock → entrepôts | bloquant | 0 | OK |
| Lignes de commande → produits du catalogue (MongoDB) | avertissement | 0 | OK |
| Total d'une commande = somme de ses lignes | avertissement | 0 | OK |

Extrait de la zone *consumption* — chiffre d'affaires par catégorie sur 90 jours :

| Catégorie | Unités vendues | Commandes | Chiffre d'affaires |
|---|---:|---:|---:|
| Protéines | 945 | 776 | 70 785,50 € |
| Snacks | 1 241 | 883 | 30 900,90 € |
| Créatine | 814 | 594 | 24 338,60 € |
| Pré-workout | 359 | 262 | 12 529,10 € |
| Vitamines | 579 | 423 | 11 522,10 € |
| Accessoires | 300 | 225 | 2 970,00 € |

Dans la table client de *consumption*, l'email n'apparaît plus que sous forme de code (`email_hash`) et de domaine : l'analyse par client reste possible sans exposer l'identité.

![Le stockage objet RustFS : un compartiment par zone du lac](img/rustfs-buckets.png)

### 4.3 Qualité, traçabilité et protection des données

- **Contrôles bloquants** (rien n'est écrit si l'un échoue) : unicité des clés, références valides entre tables (commande → client, ligne → commande, paiement → commande, stock → entrepôt).
- **Contrôles d'avertissement** : ligne de commande vers un produit inconnu du catalogue, total d'une commande égal à la somme de ses lignes.
- Chaque exécution écrit un **rapport de qualité** ; les lignes rejetées sont conservées avec leur motif, jamais supprimées en silence.
- Un **catalogue de données** est généré à partir des schémas réels : pour chaque jeu de données, sa zone, sa source, son responsable, sa date de mise à jour et ses colonnes.
- **RGPD** : minimisation et pseudonymisation dès la sortie de *staging* — l'email devient un code (SHA-256 salé, sel conservé hors du dépôt), le nom est supprimé, les zones contenant encore des données personnelles sont réservées à l'équipe data.

### 4.4 Lakehouse : historique et retour arrière

Les zones *curated* et *consumption* sont au format **Delta Lake** : écritures atomiques (jamais de table à moitié écrite), schéma contrôlé, historique des versions. Un job dédié affiche l'historique d'une table, compte les lignes de chaque version et peut **restaurer une version passée** (`RESTORE … TO VERSION AS OF n`) — la restauration étant elle-même une nouvelle version, on peut revenir en avant.

## 5. Plateforme de microservices et API (C2.1)

### 5.1 Exposer les données : REST et GraphQL, versionnés

Toutes les routes sont versionnées sous `/v1` ; un changement incompatible irait dans `/v2`, à côté. Les services REST disposent d'un **contrat OpenAPI versionné dans le dépôt**, vérifié par un test à chaque *push* : si le code s'écarte du contrat, le test échoue. Le catalogue expose une API **GraphQL écrite d'abord sous forme de schéma** (*schema-first*) : l'écran demande exactement les champs dont il a besoin. Une API documentée est générée automatiquement pour chaque service (Swagger).

![Documentation interactive de l'API Commandes (OpenAPI)](img/swagger-orders.png)

### 5.2 Une porte d'entrée unique et sécurisée

La **passerelle NGINX** est le seul point d'entrée. Pour chaque appel, elle demande au service d'authentification si le jeton est valide ; un jeton absent, falsifié ou expiré reçoit une erreur **401** sans atteindre le service. Elle limite aussi le débit par adresse IP (20 requêtes par seconde pour l'API, 10 connexions par minute contre la force brute). Kong et Traefik ont été écartés : un composant lourd de plus pour six petits services.

### 5.3 Authentification et droits (RBAC)

- **Authentification** : connexion par email et mot de passe (haché avec bcrypt), qui renvoie un **jeton JWT de 15 minutes** et un jeton de renouvellement. Le jeton contient l'identifiant et les rôles, jamais l'email.
- **Autorisation** : cinq rôles (admin, catalog_manager, analyst, logistics, service_account). Chaque service **revérifie** le jeton et le rôle : défense en profondeur. En GraphQL, le contrôle est fait **résolveur par résolveur**. Un rôle insuffisant reçoit une erreur **403**, journalisée avec l'utilisateur et l'action.
- Les appels entre services utilisent un jeton technique court du rôle `service_account`.

| Action | admin | catalog_manager | analyst | logistics |
|---|:-:|:-:|:-:|:-:|
| Lire les commandes | ✓ | – | ✓ | ✓ |
| Créer une commande | ✓ | – | – | – |
| Créer ou modifier un produit | ✓ | ✓ | – | – |
| Modifier le stock | ✓ | – | – | ✓ |
| Lire les chiffres temps réel | ✓ | ✓ | ✓ | ✓ |
| Gérer les utilisateurs et les rôles | ✓ | – | – | – |

### 5.4 Cohérence entre services : la saga

Une commande touche trois bases ; une transaction distribuée n'est pas possible entre services HTTP. Le service Commandes **orchestre une saga** : chaque étape a sa compensation. Si le paiement est refusé, le stock réservé est **rendu automatiquement**. L'idempotence est garantie à chaque étape (clé `Idempotency-Key` côté Commandes, `order_id` côté Stock et Paiement) : rejouer une requête ne réserve ni n'encaisse jamais deux fois, ce qui rend les nouvelles tentatives automatiques sûres.

![Déroulement d'une commande : saga orchestrée et compensation](img/diagramme-saga.png)

![Historique réaliste des commandes, avec leurs statuts](img/console-orders.png)

## 6. Traitement temps réel (C2.2)

### 6.1 Où le temps réel est-il vraiment utile ?

Le streaming coûte plus cher qu'un traitement par lot ; nous l'utilisons seulement là où l'attente se paie.

| Rôle | Besoin | Choix | Indicateurs suivis |
|---|---|---|---|
| Paiement (service_account) | Voir un pic d'échecs de paiement avant la fin de la commande | Streaming, fenêtres d'une minute | Alertes, écart de comptage nul après panne |
| Exploitation (admin) | Savoir en quelques secondes qu'un service est dégradé | Collecte toutes les 5 s, alertes | Délai panne → alerte, lag, taux d'erreurs |
| Logistique | Voir un entrepôt à 90 % ou une rupture avant qu'elle arrive | Streaming, chemin rapide toutes les 2 s | Latence événement → écran p95 |
| Analyste (BI) | Ventes du jour, pics de commandes | Micro-lot de 10 s suffisant | Fraîcheur < 60 s |
| Catalogue | Voir un prix modifié | **Pas de streaming** : une API classique suffit | Erreurs des mutations |

### 6.2 Événements, partitions et traitement

Les services publient leurs événements dans Kafka **après la validation** de la transaction : on n'annonce jamais un changement annulé. Le topic des commandes est partitionné par commande, celui du stock **par entrepôt** : les événements d'un même entrepôt restent ordonnés, et le traitement se parallélise entre entrepôts. Les événements de stock portent des **valeurs absolues** (stock total, capacité), si bien qu'un événement perdu ou rejoué ne laisse jamais un total faux.

Une application **Spark Structured Streaming** exécute quatre requêtes, chacune avec son point de reprise (*checkpoint*) : comptage des commandes par fenêtre d'une minute avec dédoublonnage et *watermark* de deux minutes ; état compact des entrepôts et des produits toutes les deux secondes ; écriture des rejets et de l'historique dans le lac chaque minute ; copie brute de tous les messages en zone *raw*.

![Le chemin temps réel : quatre requêtes Spark, de Kafka jusqu'à l'écran](img/diagramme-streaming.png)

![Les messages du topic market.stock dans Kafka UI](img/kafka-ui-messages.png)

### 6.3 Exactly-once « en effet »

Kafka → Spark est « au moins une fois » : après une panne, Spark relit depuis son *checkpoint* et rejoue le dernier micro-lot. Trois mécanismes rendent ce rejeu sans effet : le dédoublonnage par identifiant d'événement, des écritures idempotentes (*UPSERT* sur des clés naturelles, dans une transaction par lot, un état n'étant remplacé que par un événement plus récent) et des écritures Delta idempotentes. Démonstration : on arrête le job, on envoie quatre paiements refusés, on le relance — la fenêtre affiche 4, ni 0 ni 8.

### 6.4 Du flux à l'écran

Les résultats de Spark sont écrits dans une petite **couche de service** (schéma PostgreSQL `analytics`) et lus par le service Dashboard, en lecture seule, en quelques millisecondes. Lire directement les tables Delta à chaque rafraîchissement de l'écran aurait coûté des centaines de millisecondes ; le lac garde l'historique. Cinq alertes apparaissent ainsi dans la console : pic d'échecs de paiement, pic de commandes, entrepôt à 90 % ou plus, stock bas, rupture.

![Grafana : supervision du flux (débit, lag, latence, alertes)](img/grafana-temps-reel.png)

## 7. Performance des pipelines (C2.4)

### 7.1 Leviers d'optimisation

| Levier | Où | Effet recherché |
|---|---|---|
| Index ciblés (composite, texte) | PostgreSQL, MongoDB | Lectures en millisecondes |
| Partitionnement par mois et élagage | Journal des commandes | Requêtes récentes sur une seule partition |
| Partitions Kafka par clé métier | Commandes, stock | Parallélisme en gardant l'ordre |
| **Séparation chemin rapide / chemin lac** | Flux de stock | Sortir les écritures Delta du chemin vers l'écran |
| Fréquence adaptée au rôle | 2 s, 10 s, 1 min | Payer la fraîcheur seulement là où elle sert |
| Lots d'une minute vers le lac | raw, curated | Moins de petits fichiers et de versions Delta |
| État compact et valeurs absolues | Stock | Pas de cumul d'état, rejeu sans risque |

### 7.2 Mesure avant / après

Le flux de stock écrivait à la fois l'état affiché et le lac (Delta sur S3) dans le même micro-lot, toutes les 10 secondes. Nous l'avons séparé en deux requêtes : un **chemin rapide** qui ne fait que des *UPSERT* toutes les 2 secondes, et un **chemin lac** qui écrit en Delta une fois par minute. Même machine, mêmes conteneurs, seule l'image du streaming change ; un script fait 20 changements de stock à travers la passerelle et mesure le temps jusqu'à ce que l'API lue par l'écran affiche la nouvelle valeur.

| Indicateur (20 changements de stock) | Avant | Après | Cible |
|---|---:|---:|---:|
| Latence événement → écran, p50 | 8,64 s | **2,97 s** | – |
| Latence événement → écran, p95 | 9,60 s | **4,22 s** | < 5 s, atteinte |
| Latence événement → écran, max | 10,23 s | **4,62 s** | – |
| Durée d'un micro-lot, médiane (max) | 3,7 s (10,5 s) | **1,3 s (2,8 s)** | – |
| Commits Delta pour ces 20 changements | 21 | **3** | Moins de petits fichiers |

Le p95 baisse de **56 %** et passe sous la cible. Le lac reçoit toujours chaque événement, mais en un lot par minute : sept fois moins de versions et de petits fichiers.

### 7.3 Indicateurs suivis en continu

Le job de streaming expose, pour chaque requête, le débit, le **lag Kafka**, la durée des micro-lots, les erreurs, les lignes rejetées et un histogramme de latence ; le service Dashboard expose la **fraîcheur** des données servies. Ces indicateurs alimentent le tableau de bord Grafana « Temps réel » et les règles d'alerte (lag supérieur à 1 000 messages, latence p95 supérieure à 5 s).

## 8. Scalabilité, disponibilité et résilience (C1.4)

### 8.1 Tenir la charge

Les services sont sans état : on les multiplie. Le catalogue, le plus sollicité en lecture lors des soldes, tourne en **deux instances** ; une commande suffit pour en ajouter. La passerelle alterne entre les instances et rejoue une lecture échouée sur l'autre (jamais une écriture). Kafka absorbe les pics d'écriture, découplés des services, et ses partitions permettent d'ajouter des consommateurs. PostgreSQL grandit d'abord verticalement, puis par réplicas de lecture.

### 8.2 Résister aux pannes

- **Appels entre services** : délai maximal (2 s), nouvelles tentatives (2, seulement sur erreur réseau ou 5xx), **circuit breaker** (ouvert après 3 échecs : la commande est refusée avant toute écriture) et cloisonnement (*bulkhead*, 10 appels simultanés par dépendance).
- **Cohérence** : saga avec compensation et idempotence à chaque étape.
- **Données** : contraintes d'intégrité en base, sauvegardes restaurées et comparées.
- **Flux** : reprise depuis les *checkpoints* ; Commandes continue de fonctionner même si Kafka est arrêté.
- **Exemple** : si le service Paiement s'arrête, les premières commandes reçoivent une erreur 503 et le stock réservé est rendu ; après trois échecs le circuit s'ouvre et les commandes sont refusées immédiatement ; le reste de la plateforme continue de fonctionner, et tout repart seul au retour du service.

### 8.3 Voir les pannes en moins de 10 secondes

Prometheus collecte toutes les 5 secondes. Chaque service expose un indicateur de santé qui distingue un service **arrêté** d'un service **dégradé** (sa base ne répond plus). Six règles d'alerte couvrent l'arrêt, la dégradation, le taux d'erreurs, le circuit ouvert, le lag et la latence. Une trace OpenTelemetry suit chaque commande à travers les services.

![Grafana : une tuile OK / DÉGRADÉ par composant, débit, latence et erreurs](img/grafana-vue-ensemble.png)

![Jaeger : une commande tracée à travers 4 services (51 étapes, 103 ms)](img/jaeger-trace-commande.png)

### 8.4 Limites assumées et plan de production

PostgreSQL, MongoDB et Kafka tournent en un seul exemplaire pour tenir sur un portable de 8 Go. En production, dans cet ordre : réplica PostgreSQL avec bascule automatique (Patroni) ; *replica set* MongoDB de trois membres ; Kafka à trois brokers avec un facteur de réplication de 3 ; points de reprise du streaming sur stockage partagé ; Alertmanager pour envoyer les alertes. Les services n'ont besoin que d'une adresse de base différente : aucun changement de code.

## 9. Sécurité, conformité et coûts

| Domaine | Mesures |
|---|---|
| Secrets | Aucun mot de passe dans le dépôt : fichier `.env` non versionné, modèle `.env.exemple` documenté |
| Mots de passe | Hachés avec bcrypt (coût 12), comparaison en temps constant |
| Moindre privilège | Un rôle SQL par service ; dashboard en lecture seule ; streaming sans droit de suppression ; cinq rôles applicatifs |
| Traçabilité | Chaque refus 401/403 et chaque action d'administration est journalisé |
| RGPD | Pseudonymisation dans le lac, minimisation (nom supprimé), zones sensibles à accès restreint, aucune donnée personnelle dans les jetons |
| Exposition | Passerelle unique avec limitation du débit ; ports internes à fermer avant tout déploiement réel |

**Coûts.** Tous les composants sont open source et gratuits (licences Apache 2.0, PostgreSQL, SSPL pour MongoDB en usage interne). La plateforme tourne sur un poste de 8 Go, sans abonnement cloud : le coût du prototype est nul hors temps de développement. Une solution cloud managée (stockage objet, Kafka managé, Databricks) aurait réduit l'exploitation mais aurait coûté plusieurs centaines d'euros par mois et empêché le jury de rejouer la démonstration ; elle reste la cible naturelle d'une mise en production.

## 10. Qualité et exploitation

- **Tests automatiques** : 107 tests s'exécutent sur une vraie base PostgreSQL 16 et un vrai MongoDB 7, avec les vrais scripts d'initialisation — saga et compensation, idempotence, circuit breaker, droits (401/403), isolation des schémas, contrats d'API, couche de service, index MongoDB. 10 tests supplémentaires valident la logique Spark (fenêtres, dédoublonnage, qualité, alertes) dans l'image Spark.
- **Intégration continue** : GitHub Actions lance les deux suites à chaque *push*.
- **Démarrage** : `docker compose up` ; un script de démonstration rejoue chaque scénario (commandes, paiement refusé, saturation, stock bas, droits, idempotence) à travers la passerelle.
- **Données réalistes** : un générateur crée 90 jours d'historique (2 440 commandes, 150 clients) avec une saisonnalité crédible — week-ends plus chargés, Black Friday, période de Noël.

![Observabilité dans la console : santé et métriques de chaque service](img/console-observability.png)

## 11. Démarche et organisation

Le projet a été mené à deux sur un semestre, en itérations courtes, chaque membre portant des volets entiers et relisant le travail de l'autre. Le dépôt a servi de référence unique : une branche par fonctionnalité, des *commits* courts et explicites, une revue avant fusion et l'intégration continue comme garde-fou.

| Membre | Contributions principales |
|---|---|
| **Membre A** | Microservices et socle commun (JWT et rôles, client résilient, observabilité) ; services Commandes, Stock, Paiement, Catalogue ; tests et intégration continue ; couche de service temps réel et service Dashboard ; flux de stock ; alertes ; haute disponibilité du catalogue ; mesure et optimisation de la latence |
| **Membre B** | Modèle de données et scripts PostgreSQL et MongoDB ; preuves du volet 1 (index, partitionnement, sauvegarde) ; service d'authentification ; lac de données (extraction, zones, catalogue) ; passerelle NGINX ; Prometheus, Grafana et traces ; Kafka et Spark Structured Streaming ; console web |

Chaque décision structurante a été consignée dans un ADR (contexte, options, décision, conséquences), ce qui a permis de trancher vite et de garder la trace des compromis.

## 12. Difficultés rencontrées et arbitrages

| Difficulté | Arbitrage |
|---|---|
| MinIO a retiré ses images Docker en 2026 | RustFS, compatible S3 ; jobs limités à l'API S3 standard (ADR-011) |
| Partitionner les commandes cassait l'idempotence | Partitionner le journal des événements de commande (ADR-009) |
| Le temps réel n'atteignait pas l'écran | Couche de service `analytics` et service Dashboard (ADR-015) |
| Écritures Delta sur S3 trop lentes pour la logistique | Chemin rapide séparé du chemin lac (ADR-017) |
| La plateforme complète saturait un poste de 8 Go | Mémoire bornée par composant, une seule JVM pour le temps réel |
| *Exactly-once* de bout en bout avec Kafka → Spark → PostgreSQL | Au moins une fois + rejeu rendu sans effet |
| Haute disponibilité complète impossible sur 8 Go | Démontrée sur le catalogue, plan de production écrit (ADR-016) |
| Contrat d'API strictement écrit avant le code | Contrats générés, versionnés et vérifiés par test ; GraphQL réellement *schema-first* (ADR-007) |

## 13. Limites et perspectives

- **Publication des événements** : si un service tombe entre l'écriture en base et l'envoi à Kafka, l'événement est perdu. Le patron *outbox* (événement écrit dans la même transaction, publié par un relais) est la prochaine étape.
- **Jetons** : signés par une clé partagée (HS256) ; un passage à une signature asymétrique (RS256) s'impose si les services quittent un réseau de confiance.
- **Haute disponibilité** : bases et Kafka en un seul exemplaire (voir 8.4).
- **Assistant analyste** : une maquette d'assistant conversationnel est intégrée à la console pour le rôle analyste ; ses réponses sont construites à partir des vrais chiffres de la plateforme, sans modèle de langage pour l'instant. Le brancher sur un LLM, en lecture seule sur la couche de service, ouvrirait l'analyse en langage naturel aux équipes métier.

![Maquette de l'assistant analyste, réponses construites à partir des chiffres réels](img/console-assistant.png)

## Conclusion

La plateforme FitMarket répond au besoin de départ : l'équipe voit ses ventes, ses paiements et ses stocks en quelques secondes au lieu du lendemain, les données sont exposées par des API sécurisées et documentées, et l'architecture résiste aux pannes de ses composants. Chaque choix a été arbitré entre plusieurs options, consigné dans un ADR et vérifié par une mesure ou un test. Les limites connues sont identifiées, avec un plan de mise en production ordonné.

## Annexes

### A. Correspondance avec la grille d'évaluation

| Compétence | Ce que nous démontrons | Chapitre |
|---|---|---|
| C1.1 Base relationnelle | Schémas par service, intégrité, transactions, index mesurés, partitionnement, sauvegarde testée | 3 |
| C1.2 Base NoSQL | Catalogue à attributs variables, validateur, index texte mesuré, sauvegarde | 3 |
| C1.3 Data Lake | Quatre zones sur S3, Delta et retour arrière, qualité, pseudonymisation, catalogue | 4 |
| C1.4 Infrastructure scalable et résiliente | Instances multiples et bascule, résilience des appels, alertes en moins de 10 s, plan de production | 8 |
| C2.1 API | REST et GraphQL versionnés, contrats testés, passerelle, JWT et rôles | 5 |
| C2.2 Streaming | Kafka partitionné, fenêtres, watermark, état, reprise, exactly-once en effet, alertes à l'écran | 6 |
| C2.3 Transformation multi-sources | PostgreSQL, MongoDB et Kafka vers le lac, rejets motivés, contrôles qualité | 4 |
| C2.4 Performance des pipelines | Leviers, indicateurs, mesure avant / après | 7 |

### B. Décisions d'architecture (ADR)

ADR-001 Quatre services, une base par service · ADR-002 PostgreSQL pour commandes, stock et paiement · ADR-003 MongoDB et GraphQL *schema-first* pour le catalogue · ADR-004 Saga orchestrée et idempotence · ADR-005 Timeout, retry, circuit breaker, bulkhead · ADR-006 JWT vérifié dans chaque service · ADR-007 Contrats REST versionnés · ADR-008 Tests sur de vraies bases · ADR-009 Partitionnement du journal des commandes · ADR-010 Service d'authentification · ADR-011 Lakehouse : RustFS, quatre zones, Spark et Delta · ADR-012 Passerelle NGINX · ADR-013 Traces OpenTelemetry et Jaeger · ADR-014 Kafka et Spark Structured Streaming · ADR-015 Couche de service temps réel · ADR-016 Disponibilité, montée en charge et alertes · ADR-017 Optimisation du flux de stock. Le texte complet de chaque ADR est dans le dépôt (`docs/ADR.md`).

### C. Démarrer la plateforme

```
cp .env.exemple .env
docker compose up -d --build
python3 scripts/demo.py seed
python3 scripts/seed_history.py
```

Console : http://localhost:3000 · Grafana : http://localhost:3001 · Kafka UI : http://localhost:8090 · Jaeger : http://localhost:16686.

### D. Glossaire

| Terme | Définition |
|---|---|
| ACID | Une opération réussit en entier ou pas du tout, et les données restent justes |
| ADR | Fiche d'une page qui explique une décision technique, ses options et ses conséquences |
| Checkpoint | Point de sauvegarde qui permet à un traitement de flux de reprendre là où il s'était arrêté |
| Circuit breaker | Coupe les appels vers un service en panne pour que le reste ne tombe pas |
| Exactly-once | Chaque événement est compté une seule fois, ni perdu ni en double |
| Idempotent | Envoyer deux fois la même demande produit le même résultat qu'une seule fois |
| Lag | Nombre de messages Kafka pas encore traités |
| p95 | Valeur que 95 % des mesures ne dépassent pas |
| Saga | Suite d'étapes dont chacune peut être compensée si une étape suivante échoue |
| Watermark | Retard maximal accepté pour un événement dans une fenêtre de temps |
