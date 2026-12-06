"""Point d'entree du temps reel : une seule application Spark (une JVM) pour les quatre requetes.

  orders      Kafka market.orders -> fenetres d'1 min + alertes -> analytics (ecran) + Delta
  stock       Kafka market.stock  -> qualite, etat compact, alertes -> analytics (ecran), toutes les 2 s
  stock_lake  Kafka market.stock  -> staging/_rejected + curated/stock_events (Delta), toutes les minutes
  raw_events  les deux topics    -> zone raw du lac (Parquet)

Chaque requete a son propre checkpoint : arreter le conteneur puis le relancer reprend chacune la ou elle
s'etait arretee. Metriques Prometheus sur METRICS_PORT (label `query`).
    docker compose stop streaming   puis   docker compose start streaming
"""
import os

from staging import build_spark
from stream_metrics import Metrics, make_listener
import stream_orders
import stream_stock

METRICS_PORT = int(os.getenv("METRICS_PORT", "8008"))


def main():
    from prometheus_client import start_http_server

    spark = build_spark("market-streaming", extra_conf={
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "2",
        "spark.databricks.delta.snapshotPartitions": "2",
        "spark.databricks.delta.merge.repartitionBeforeWrite.enabled": "false",
    }, uris=[stream_orders.CONSUMPTION])
    spark.sparkContext.setLogLevel("WARN")

    metrics = Metrics()
    start_http_server(METRICS_PORT)
    spark.streams.addListener(make_listener(metrics))

    stream_orders.start(spark, metrics)
    stream_stock.start_stock(spark, metrics)
    stream_stock.start_stock_lake(spark, metrics)
    stream_stock.start_raw(spark)
    spark.streams.awaitAnyTermination()  # une requete en echec arrete le conteneur, Docker le relance


if __name__ == "__main__":
    main()
