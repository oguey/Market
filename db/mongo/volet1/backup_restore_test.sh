#!/bin/bash
# Volet 1 : sauvegarde MongoDB + restauration TESTEE (equivalent de db/postgres/volet1/05_backup_restore_test.sh).
# Se lance DANS le conteneur mongo, sans toucher a la base d'origine :
#   docker compose exec mongo bash /volet1/backup_restore_test.sh
# On sauvegarde, on restaure dans une base temporaire, on compare (documents, empreinte, index, validateur), on nettoie.
set -euo pipefail

DB="${MONGO_INITDB_DATABASE:-market}"
RESTORE_DB="${DB}_restore_test"
DIR="${BACKUP_DIR:-/tmp/backups}"
STAMP="$(date +%Y%m%d_%H%M%S)"
FILE="$DIR/${DB}_${STAMP}.archive.gz"
AUTH=(--username "$MONGO_INITDB_ROOT_USERNAME" --password "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin)
mkdir -p "$DIR"

# Empreinte : nombre de documents, hash des (product_id, prix, statut), index et presence du validateur $jsonSchema
fingerprint() {
  mongosh --quiet "${AUTH[@]}" "$1" --eval '
    const c = db.catalog;
    const rows = c.find({}, {_id: 0, product_id: 1, price_cents: 1, status: 1}).sort({product_id: 1}).toArray();
    const info = db.getCollectionInfos({name: "catalog"})[0] || {options: {}};
    print("documents|" + rows.length);
    print("checksum|" + hex_md5(JSON.stringify(rows)));
    print("indexes|" + c.getIndexes().map(i => i.name).sort().join(","));
    print("validator|" + (info.options.validator ? "jsonSchema" : "absent"));'
}

echo "== 1/5 Empreinte de la base d'origine ($DB)"
fingerprint "$DB" | tee "$DIR/before_${STAMP}.txt"

echo "== 2/5 Sauvegarde (mongodump, archive compressee, index et validateur inclus)"
mongodump "${AUTH[@]}" --db "$DB" --archive="$FILE" --gzip --quiet
echo "   $FILE ($(du -h "$FILE" | cut -f1))"

echo "== 3/5 Restauration dans une base temporaire ($RESTORE_DB)"
mongosh --quiet "${AUTH[@]}" "$RESTORE_DB" --eval 'db.dropDatabase()' >/dev/null
mongorestore "${AUTH[@]}" --archive="$FILE" --gzip --nsFrom="${DB}.*" --nsTo="${RESTORE_DB}.*" --quiet

echo "== 4/5 Comparaison"
fingerprint "$RESTORE_DB" > "$DIR/after_${STAMP}.txt"
if diff -q "$DIR/before_${STAMP}.txt" "$DIR/after_${STAMP}.txt" >/dev/null; then
  echo "   OK : memes documents, meme empreinte, memes index, validateur restaure."
else
  echo "   ECHEC : differences entre l'original et la restauration :"
  diff "$DIR/before_${STAMP}.txt" "$DIR/after_${STAMP}.txt" || true
  exit 1
fi

echo "== 5/5 Nettoyage de la base temporaire (KEEP_RESTORE=1 pour la garder)"
[ "${KEEP_RESTORE:-0}" = "1" ] || mongosh --quiet "${AUTH[@]}" "$RESTORE_DB" --eval 'db.dropDatabase()' >/dev/null
echo "Termine. Archive : $FILE"
