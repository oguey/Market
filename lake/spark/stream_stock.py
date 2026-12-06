"""Volet 2 + 4 - Logistique : Kafka (market.stock) -> Spark -> lac (raw, staging/_rejected, curated) + analytics.

Requete "raw_events" : chaque message Kafka des deux topics est copie tel quel dans la zone raw du lac
(Parquet, partitionne par topic et par jour). Le puits fichier de Spark est exactly-once grace au checkpoint.

Le flux de stock est lu par DEUX requetes, separees pour la performance (ADR-017) :

Requete "stock" (chemin rapide, vers l'ecran, declenchement toutes les 2 s) :
  * controle qualite : seules les lignes valides passent ;
  * etat compact : on ne garde que le dernier evenement par entrepot et par produit (les evenements portent
    des valeurs absolues), ecrit par UPSERT dans analytics.warehouse_fill et analytics.product_stock ;
  * alertes : entrepot >= 90 % de remplissage, produit sous le seuil de stock bas, produit en rupture.
  Aucune ecriture Delta dans ce chemin : c'est elle qui coutait ~8 s par micro-lot sur le stockage S3.

Requete "stock_lake" (chemin lac, toutes les minutes) :
  * lignes en erreur mises de cote dans staging/_rejected/stock_events (Delta), avec la raison, et comptees ;
  * lignes valides ajoutees a curated/stock_events (Delta, idempotent par numero de lot) ;
  * un lot par minute = moins de petits fichiers et moins de versions Delta.
"""
import os
import time
from datetime import datetime, timezone

from pyspark.sql import Window, functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

import serving
from stream_orders import KAFKA_SERVERS, MAX_PER_TRIGGER, TOPIC as ORDERS_TOPIC, TRIGGER, append_idempotent

STOCK_TOPIC = os.getenv("KAFKA_STOCK_TOPIC", "market.stock")
RAW = os.getenv("RAW_URI", "s3a://raw")
STAGING = os.getenv("STAGING_URI", "s3a://staging")
CURATED = os.getenv("CURATED_URI", "s3a://curated")
CHECKPOINTS = os.getenv("STREAM_CHECKPOINT_ROOT", "/checkpoints")
SATURATION = float(os.getenv("SATURATION_THRESHOLD", "0.90"))
LOW_STOCK = int(os.getenv("LOW_STOCK_THRESHOLD", "5"))
STOCK_TRIGGER = os.getenv("STOCK_TRIGGER", "2 seconds")        # chemin ecran
LAKE_TRIGGER = os.getenv("STOCK_LAKE_TRIGGER", "1 minute")      # chemin lac
ALERT_BUCKET_MIN = 10  # une alerte d'etat (entrepot, produit) par objet et par tranche de 10 minutes

STOCK_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("reason", StringType()),
    StructField("warehouse_id", LongType()),
    StructField("warehouse_name", StringType()),
    StructField("product_id", LongType()),
    StructField("quantity", LongType()),
    StructField("product_total", LongType()),
    StructField("stored_units", LongType()),
    StructField("capacity_units", LongType()),
    StructField("occurred_at", StringType()),
])


# ------------------------------------------------------------------ logique pure (testee sans Kafka)
def parse_stock(raw):
    """`value` JSON -> colonnes typees. On garde le JSON d'origine pour les lignes rejetees."""
    return (raw.select(F.col("value").cast("string").alias("payload"))
            .withColumn("e", F.from_json("payload", STOCK_SCHEMA)).select("payload", "e.*")
            .withColumn("occurred_at", F.to_timestamp("occurred_at")))


def quality(events):
    """(valides, rejetes) : les regles de la zone staging appliquees au flux, avec la raison du rejet."""
    reason = (F.when(F.col("event_id").isNull(), "json illisible ou event_id absent")
              .when(F.col("occurred_at").isNull(), "date invalide")
              .when(F.col("warehouse_id").isNull(), "warehouse_id absent")
              .when(F.col("capacity_units").isNull() | (F.col("capacity_units") <= 0), "capacite invalide")
              .when(F.col("stored_units").isNull() | (F.col("stored_units") < 0), "stock entrepot negatif")
              .when(F.col("product_id").isNotNull() & (F.col("quantity").isNull() | (F.col("quantity") < 0)
                                                       | F.col("product_total").isNull()
                                                       | (F.col("product_total") < 0)), "quantite invalide"))
    tagged = events.withColumn("reject_reason", reason)
    valid = tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason", "payload")
    rejected = tagged.filter(F.col("reject_reason").isNotNull()).select("payload", "reject_reason")
    return valid, rejected


def latest_per(df, key):
    """Dernier evenement par cle (etat compact) : les evenements portent des valeurs absolues."""
    w = Window.partitionBy(key).orderBy(F.col("occurred_at").desc(), F.col("event_id").desc())
    return df.filter(F.col(key).isNotNull()).withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def warehouse_rows(valid) -> list[dict]:
    rows = (latest_per(valid, "warehouse_id")
            .select("warehouse_id", "warehouse_name", "stored_units", "capacity_units", "occurred_at",
                    F.round(F.col("stored_units") / F.col("capacity_units"), 4).alias("fill_rate"))
            .collect())
    return [r.asDict() for r in rows]


def product_rows(valid) -> list[dict]:
    rows = latest_per(valid, "product_id").select("product_id", "product_total", "occurred_at").collect()
    return [r.asDict() for r in rows]


def _bucket(ts: datetime) -> datetime:
    return ts.replace(minute=ts.minute - ts.minute % ALERT_BUCKET_MIN, second=0, microsecond=0)


def stock_alerts(warehouses, products, saturation=SATURATION, low=LOW_STOCK) -> list[dict]:
    alerts = []
    for w in warehouses:
        if w["fill_rate"] >= saturation:
            alerts.append({"alert_type": "warehouse_saturation", "entity": f"warehouse:{w['warehouse_id']}",
                           "window_start": _bucket(w["occurred_at"]), "value": float(w["fill_rate"]),
                           "threshold": saturation,
                           "detail": f"{w['warehouse_name'] or w['warehouse_id']} rempli a "
                                     f"{float(w['fill_rate']) * 100:.0f} %"})
    for p in products:
        kind = "out_of_stock" if p["product_total"] == 0 else "low_stock" if p["product_total"] <= low else None
        if kind:
            alerts.append({"alert_type": kind, "entity": f"product:{p['product_id']}",
                           "window_start": _bucket(p["occurred_at"]), "value": p["product_total"],
                           "threshold": 0 if kind == "out_of_stock" else low,
                           "detail": f"produit {p['product_id']} : {p['product_total']} unite(s) restante(s)"})
    return alerts


# ------------------------------------------------------------------ requetes
def _kafka(spark, topics):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVERS)
            .option("subscribe", topics)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", MAX_PER_TRIGGER)
            .option("failOnDataLoss", "false")
            .load())


def start_raw(spark):
    """Zone raw : copie fidele des messages (aucune transformation), exactly-once par le puits fichier."""
    raw = (_kafka(spark, f"{ORDERS_TOPIC},{STOCK_TOPIC}")
           .select("topic", "partition", "offset", F.col("key").cast("string").alias("key"),
                   F.col("value").cast("string").alias("value"), F.col("timestamp").alias("kafka_timestamp"),
                   F.to_date("timestamp").alias("ingest_date")))
    return (raw.writeStream.queryName("raw_events").format("parquet")
            .option("path", f"{RAW}/events")
            .option("checkpointLocation", f"{CHECKPOINTS}/raw_events")
            .partitionBy("topic", "ingest_date")
            .trigger(processingTime="1 minute")  # moins de petits fichiers : la fraicheur du raw n'est pas critique
            .start())


def start_stock(spark, metrics, conninfo=None):
    """Chemin rapide : Kafka -> etat compact + alertes -> PostgreSQL analytics (ecran). Pas de Delta ici."""
    events = parse_stock(_kafka(spark, STOCK_TOPIC))

    def write_batch(batch_df, batch_id):
        t0 = time.time()
        valid, _ = quality(batch_df)
        valid = valid.persist()
        try:
            warehouses, products = warehouse_rows(valid), product_rows(valid)
            if not warehouses and not products:
                return
            alerts = stock_alerts(warehouses, products)
            serving.write([(serving.WAREHOUSE_FILL, warehouses), (serving.PRODUCT_STOCK, products),
                           (serving.ALERTS, alerts)], conninfo)
            for a in alerts:
                metrics.alerts.labels(a["alert_type"]).inc()
            now = datetime.now(timezone.utc)
            for r in warehouses + products:
                metrics.latency.labels("stock").observe(
                    max(0.0, (now - r["occurred_at"].replace(tzinfo=timezone.utc)).total_seconds()))
            print(f"[stock] batch {batch_id}: {len(warehouses)} entrepot(s), {len(products)} produit(s), "
                  f"{len(alerts)} alerte(s), {time.time() - t0:.1f}s", flush=True)
        except Exception:
            metrics.errors.labels("stock").inc()
            raise
        finally:
            valid.unpersist()

    return (events.writeStream.queryName("stock").outputMode("append")
            .foreachBatch(write_batch)
            .option("checkpointLocation", f"{CHECKPOINTS}/stock_serving")
            .trigger(processingTime=STOCK_TRIGGER)
            .start())


def start_stock_lake(spark, metrics):
    """Chemin lac : controle qualite -> staging/_rejected + curated/stock_events (Delta), une fois par minute."""
    events = parse_stock(_kafka(spark, STOCK_TOPIC))

    def write_batch(batch_df, batch_id):
        batch_df.persist()
        try:
            if batch_df.isEmpty():
                return
            t0 = time.time()
            valid, rejected = quality(batch_df)
            n_rejected = rejected.count()
            if n_rejected:
                metrics.rejected.labels("stock").inc(n_rejected)
                append_idempotent(rejected, f"{STAGING}/_rejected/stock_events", "stock-rejected", batch_id)
            append_idempotent(valid.withColumn("event_date", F.to_date("occurred_at")),
                              f"{CURATED}/stock_events", "stock-curated", batch_id)
            print(f"[stock_lake] batch {batch_id}: {n_rejected} rejet(s), {time.time() - t0:.1f}s", flush=True)
        except Exception:
            metrics.errors.labels("stock_lake").inc()
            raise
        finally:
            batch_df.unpersist()

    return (events.writeStream.queryName("stock_lake").outputMode("append")
            .foreachBatch(write_batch)
            .option("checkpointLocation", f"{CHECKPOINTS}/stock_lake")
            .trigger(processingTime=LAKE_TRIGGER)
            .start())
