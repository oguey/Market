"""Volet 4 - Temps reel : Kafka (market.orders) -> Spark Structured Streaming -> PostgreSQL analytics + Delta.

Ce que fait la requete "orders" :
  * lit les evenements de commande dans Kafka (offsets suivis dans le checkpoint) ;
  * retire les doublons par event_id (dropDuplicatesWithinWatermark) ;
  * compte les commandes par fenetre d'1 minute et par statut, avec un watermark de 2 minutes ;
  * leve deux alertes : "pic d'echecs de paiement" (>= ALERT_THRESHOLD echecs dans une fenetre) et
    "pic de commandes" (>= ORDER_SPIKE_THRESHOLD commandes creees dans une fenetre) ;
  * ecrit fenetres et alertes par UPSERT dans PostgreSQL (schema analytics, lu par l'API dashboard -> ecran) ;
  * ajoute stats et alertes dans Delta (consumption/streaming/...) de facon idempotente (txnAppId/txnVersion).

Garantie : exactly-once "en effet". Kafka -> Spark est au moins une fois ; le checkpoint rejoue le dernier lot
apres une panne ; le dedoublonnage, l'UPSERT et l'ecriture Delta idempotente rendent ce rejeu sans effet.
"""
import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

import serving

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_ORDERS_TOPIC", "market.orders")
CONSUMPTION = os.getenv("CONSUMPTION_URI", "s3a://consumption")
CHECKPOINT = os.getenv("STREAM_CHECKPOINT", "/checkpoints/orders")
WINDOW = os.getenv("STREAM_WINDOW", "1 minute")
WATERMARK = os.getenv("STREAM_WATERMARK", "2 minutes")
TRIGGER = os.getenv("STREAM_TRIGGER", "10 seconds")
MAX_PER_TRIGGER = int(os.getenv("STREAM_MAX_OFFSETS_PER_TRIGGER", "1000"))
ALERT_THRESHOLD = int(os.getenv("ALERT_THRESHOLD", "3"))
ORDER_SPIKE_THRESHOLD = int(os.getenv("ORDER_SPIKE_THRESHOLD", "10"))

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("order_id", LongType()),
    StructField("customer_id", LongType()),
    StructField("status", StringType()),
    StructField("total_cents", LongType()),
    StructField("occurred_at", StringType()),
])


# ------------------------------------------------------------------ logique pure (testee sans Kafka)
def parse_events(raw):
    """Colonne Kafka `value` (octets JSON) -> colonnes typees. Un message illisible est ecarte."""
    parsed = raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*")
    return (parsed.withColumn("occurred_at", F.to_timestamp("occurred_at"))
            .filter(F.col("event_id").isNotNull() & F.col("occurred_at").isNotNull() & F.col("status").isNotNull()))


def deduplicate(events):
    """Watermark (retard maximum accepte) + un evenement n'est compte qu'une fois, meme rejoue."""
    return (events.withWatermark("occurred_at", WATERMARK)
            .dropDuplicatesWithinWatermark(["event_id"]))


def window_stats(events):
    return (events.groupBy(F.window("occurred_at", WINDOW).alias("w"), "status")
            .agg(F.count("*").alias("orders"), F.sum("total_cents").alias("amount_cents"),
                 F.max("occurred_at").alias("last_event_at"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "status", "orders", "amount_cents", "last_event_at"))


def detect_alerts(stats, threshold=ALERT_THRESHOLD):
    return (stats.filter((F.col("status") == "payment_failed") & (F.col("orders") >= threshold))
            .select("window_start", "window_end",
                    F.lit("payment_failure_spike").alias("alert_type"),
                    F.col("orders").alias("failed_orders"),
                    F.col("amount_cents").alias("failed_amount_cents"),
                    F.lit(threshold).alias("threshold"))
            .withColumn("detected_at", F.current_timestamp()))


# ------------------------------------------------------------------ ecriture idempotente (Delta)
def append_idempotent(df, path, app_id, batch_id):
    """Ajout rapide (sans relire la table). Delta memorise le dernier `txnVersion` ecrit pour `txnAppId` :
    si Spark rejoue le meme micro-lot apres une panne, l'ecriture est ignoree -> jamais de doublon.
    Une fenetre mise a jour plusieurs fois donne plusieurs lignes : la plus recente (updated_at) fait foi."""
    (df.withColumn("batch_id", F.lit(batch_id)).withColumn("updated_at", F.current_timestamp())
       .write.format("delta").mode("append")
       .option("mergeSchema", "true")  # tolere l'ajout de colonnes (tables creees par une version precedente)
       .option("txnAppId", app_id).option("txnVersion", batch_id).save(path))


# ------------------------------------------------------------------ alertes pour la couche de service
def alert_rows(rows, failure_threshold=ALERT_THRESHOLD, spike_threshold=ORDER_SPIKE_THRESHOLD) -> list[dict]:
    """Fenetres (dicts) -> alertes a ecrire dans analytics.alerts. Cle (type, 'orders', fenetre) : idempotent."""
    alerts = []
    for r in rows:
        if r["status"] == "payment_failed" and r["orders"] >= failure_threshold:
            alerts.append({"alert_type": "payment_failure_spike", "threshold": failure_threshold,
                           "detail": f"{r['orders']} paiements refuses en 1 min "
                                     f"({(r['amount_cents'] or 0) / 100:.2f} EUR)"})
        elif r["status"] == "pending" and r["orders"] >= spike_threshold:
            alerts.append({"alert_type": "order_spike", "threshold": spike_threshold,
                           "detail": f"{r['orders']} commandes creees en 1 min"})
        else:
            continue
        alerts[-1].update(entity="orders", window_start=r["window_start"], value=r["orders"])
    return alerts


# ------------------------------------------------------------------ requete
def start(spark, metrics, conninfo=None):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_SERVERS)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")      # premier demarrage : tout l'historique ; ensuite : le checkpoint
           .option("maxOffsetsPerTrigger", MAX_PER_TRIGGER)
           .option("failOnDataLoss", "false")
           .load())
    stats = window_stats(deduplicate(parse_events(raw)))

    def write_batch(batch_df, batch_id):
        rows = [r.asDict() for r in batch_df.collect()]  # une poignee de fenetres : on les lit une seule fois
        if not rows:
            return  # rien de nouveau : pas d'ecriture inutile
        t0 = time.time()
        try:
            alerts = alert_rows(rows)
            # 1) Metriques d'abord : l'alerte apparait dans Grafana sans attendre les ecritures
            failed = max((r["orders"] for r in rows if r["status"] == "payment_failed"), default=0)
            if failed:
                metrics.failures(int(failed))
            for a in alerts:
                metrics.alerts.labels(a["alert_type"]).inc()
            # 2) Couche de service (ecran) : UPSERT dans une transaction, rejouable sans effet
            serving.write([(serving.ORDER_WINDOWS, rows), (serving.ALERTS, alerts)], conninfo)
            now = datetime.now(timezone.utc)
            for r in rows:
                if r["last_event_at"] is not None:
                    metrics.latency.labels("orders").observe(
                        max(0.0, (now - r["last_event_at"].replace(tzinfo=timezone.utc)).total_seconds()))
            # 3) Historique Delta (lakehouse), idempotent par numero de lot
            stats_df = batch_df.drop("last_event_at")
            append_idempotent(stats_df, f"{CONSUMPTION}/streaming/order_stats", "orders-stats", batch_id)
            if any(a["alert_type"] == "payment_failure_spike" for a in alerts):
                append_idempotent(detect_alerts(stats_df), f"{CONSUMPTION}/streaming/alerts", "orders-alerts", batch_id)
            print(f"[orders] batch {batch_id}: {len(rows)} fenetres, {len(alerts)} alerte(s), "
                  f"{time.time() - t0:.1f}s", flush=True)
        except Exception:
            metrics.errors.labels("orders").inc()
            raise

    return (stats.writeStream.queryName("orders").outputMode("update")
            .foreachBatch(write_batch)
            .option("checkpointLocation", CHECKPOINT)
            .trigger(processingTime=TRIGGER)
            .start())
