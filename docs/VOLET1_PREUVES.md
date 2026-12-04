# Volet 1 — Preuves (SQL et NoSQL)

Chaque preuve se rejoue sur la plateforme lancée (`docker compose up -d`). Les scripts sont montés en lecture
seule dans les conteneurs (`/volet1`). Aucun ne modifie les données réelles : les lignes de charge sont
repérables et supprimables, les restaurations se font dans une base temporaire.

## PostgreSQL

| # | Preuve | Commande | Ce qu'on montre au jury |
|---|--------|----------|--------------------------|
| 1 | Jeu de données volumineux (≈ 300 000 commandes) | `docker compose exec postgres psql -U market_admin -d market -f /volet1/01_generate_load.sql` | Volume réaliste pour que les plans aient un sens |
| 2 | Index : EXPLAIN avant / après | `docker compose exec postgres psql -U market_admin -d market -f /volet1/02_explain_before_after.sql` | « 10 dernières commandes d'un client » : 3 064 pages et 30 ms (Seq Scan) → 17 pages et 0,09 ms (Index Scan) |
| 3 | Partitionnement par mois | `… -f /volet1/03_partition_order_events.sql` puis `… -f /volet1/04_partition_proof.sql` | `Subplans Removed: 16` : une requête sur le mois courant ne lit qu'une partition (ADR-009) |
| 4 | Sauvegarde + restauration testée | `docker compose exec postgres bash /volet1/05_backup_restore_test.sh` | Mêmes nombres de lignes, même somme de contrôle des commandes, droits par service restaurés |
| 5 | Nettoyage de la charge | `… -f /volet1/00_cleanup_load.sql` | Retour à l'état initial |

Intégrité (dans `db/postgres/init/`) : clés étrangères à l'intérieur d'un schéma, `CHECK (quantity >= 0)`,
`CHECK (total_cents >= 0)`, `UNIQUE(idempotency_key)`, une commande et ses lignes dans une seule transaction.
Isolation : un schéma et un rôle par service (`tests/test_isolation.py` prouve le `permission denied`).

## MongoDB (catalogue)

| # | Preuve | Commande | Ce qu'on montre au jury |
|---|--------|----------|--------------------------|
| 6 | Index : explain avant / après | `pytest -s tests/test_catalog_indexes.py` | Sur 5 000 produits : par id 5 000 → 1 document lu, par catégorie 5 000 → 1 000, recherche texte 5 000 → 100 (`TEXT_MATCH` au lieu de `COLLSCAN`) |
| 7 | Sauvegarde + restauration testée | `docker compose exec mongo bash /volet1/backup_restore_test.sh` | Mêmes documents, même empreinte, mêmes index, validateur `$jsonSchema` restauré |
| 8 | Schéma souple mais contrôlé | `db/mongo/init/01_collections.js` | Champs fixes validés (`$jsonSchema`), `attributes` libre selon la catégorie |

Index du catalogue (`services/catalog/main.py`, `ensure_indexes`) : `product_id` unique, `category`, `tags`,
index texte français sur `name + description`.
