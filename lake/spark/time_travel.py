"""Volet 2 - Time travel Delta : historique d'une table, lecture d'une version passee, retour en arriere.

    docker compose run --rm lake-time-travel                       # curated/orders : historique + comparaison
    docker compose run --rm lake-time-travel curated/stock_events  # table alimentee par le streaming
    docker compose run --rm lake-time-travel curated/orders --restore 0   # RESTORE a la version 0

Chaque ecriture Delta (overwrite du batch, append du streaming) cree une nouvelle version dans _delta_log :
les fichiers des versions precedentes restent en place tant qu'aucun VACUUM ne les supprime, d'ou la lecture
`versionAsOf` et le RESTORE (lui-meme une nouvelle version : on peut revenir en avant).
"""
import argparse
import os

from pyspark.sql import functions as F

from staging import build_spark

BUCKETS = {"raw": os.getenv("RAW_URI", "s3a://raw"), "staging": os.getenv("STAGING_URI", "s3a://staging"),
           "curated": os.getenv("CURATED_URI", "s3a://curated"),
           "consumption": os.getenv("CONSUMPTION_URI", "s3a://consumption")}
KEYS = {"orders": "id", "customers": "id", "order_items": "id", "payments": "id", "products": "product_id",
        "stock_events": "event_id"}


def path_of(table: str) -> str:
    zone, _, name = table.partition("/")
    if zone not in BUCKETS or not name:
        raise SystemExit(f"table attendue sous la forme <zone>/<nom>, ex. curated/orders (recu : {table})")
    return f"{BUCKETS[zone]}/{name}"


def history(spark, path):
    h = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
    return h.select("version", F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss").alias("timestamp"), "operation",
                    F.col("operationMetrics.numOutputRows").alias("rows_written")).orderBy(F.desc("version"))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("table", nargs="?", default="curated/orders")
    parser.add_argument("--restore", type=int, metavar="VERSION", help="remet la table dans l'etat de VERSION")
    args = parser.parse_args()

    path = path_of(args.table)
    spark = build_spark("market-time-travel", {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    }, uris=[path])
    spark.sparkContext.setLogLevel("ERROR")

    print(f"\n=== Historique de {args.table} ({path})")
    hist = history(spark, path)
    hist.show(10, truncate=False)
    versions = [r["version"] for r in hist.select("version").collect()]
    latest = versions[0]

    print("=== Nombre de lignes par version (lecture versionAsOf)")
    for v in versions[:5]:
        n = spark.read.format("delta").option("versionAsOf", v).load(path).count()
        print(f"  version {v:>3} : {n} lignes")

    key = KEYS.get(path.rsplit("/", 1)[-1])
    if key and len(versions) > 1:
        prev = versions[1]
        now_df = spark.read.format("delta").load(path)
        old_df = spark.read.format("delta").option("versionAsOf", prev).load(path)
        added = now_df.join(old_df.select(key), key, "left_anti")
        print(f"\n=== Lignes presentes dans la version {latest} mais pas dans la version {prev} : {added.count()}")
        added.limit(10).show(truncate=False)

    if args.restore is not None:
        print(f"=== RESTORE de {args.table} a la version {args.restore}")
        spark.sql(f"RESTORE TABLE delta.`{path}` TO VERSION AS OF {args.restore}").show(truncate=False)
        history(spark, path).show(5, truncate=False)
        print(f"Lignes apres restauration : {spark.read.format('delta').load(path).count()} "
              f"(la restauration est elle-meme une version : on peut revenir a la version {latest}).")


if __name__ == "__main__":
    main()
