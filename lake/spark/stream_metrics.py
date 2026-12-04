"""Metriques Prometheus du streaming, une serie par requete (label `query`) : debit, lag Kafka, duree des
micro-lots, erreurs, alertes, latence evenement -> couche de service, lignes rejetees."""
import json
import time

ALERT_TTL_S = 90  # une alerte reste "active" dans Grafana 90 s apres le dernier echec de la fenetre


class Metrics:
    def __init__(self):
        from prometheus_client import Counter, Gauge, Histogram
        q = ["query"]
        self.input_rate = Gauge("market_stream_input_rows_per_second", "Messages lus par seconde", q)
        self.processed_rate = Gauge("market_stream_processed_rows_per_second", "Messages traites par seconde", q)
        self.lag = Gauge("market_stream_kafka_lag_messages", "Messages Kafka disponibles mais pas encore traites", q)
        self.batch_ms = Gauge("market_stream_batch_duration_ms", "Duree du dernier micro-lot", q)
        self.batches = Counter("market_stream_batches_total", "Micro-lots traites", q)
        self.errors = Counter("market_stream_errors_total", "Erreurs de traitement", q)
        self.alerts = Counter("market_stream_alerts_total", "Alertes levees", ["alert_type"])
        self.rejected = Counter("market_stream_rejected_rows_total", "Evenements invalides mis de cote", q)
        self.latency = Histogram("market_stream_event_latency_seconds",
                                 "Delai entre l'evenement et sa disponibilite dans la couche de service", q,
                                 buckets=(0.5, 1, 2, 5, 10, 15, 20, 30, 60, 120))
        self.failed_window = Gauge("market_stream_payment_failures_window",
                                   "Echecs de paiement dans la fenetre la plus recente (0 si calme depuis 90 s)")
        self._failed, self._seen = 0, 0.0
        self.failed_window.set_function(lambda: self._failed if time.time() - self._seen < ALERT_TTL_S else 0)

    def failures(self, count: int):
        self._failed, self._seen = count, time.time()


def kafka_lag(progress) -> int:
    """Somme, sur les partitions, de (dernier offset Kafka - offset traite)."""
    try:
        src = progress.sources[0]
        end, latest = json.loads(src.endOffset), json.loads(src.latestOffset)
        return sum(int(latest[t][p]) - int(end[t].get(p, 0)) for t in latest for p in latest[t])
    except Exception:
        return 0


def make_listener(metrics):
    from pyspark.sql.streaming import StreamingQueryListener

    class Listener(StreamingQueryListener):
        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            p = event.progress
            name = p.name or "unnamed"
            metrics.input_rate.labels(name).set(p.inputRowsPerSecond or 0)
            metrics.processed_rate.labels(name).set(p.processedRowsPerSecond or 0)
            metrics.lag.labels(name).set(kafka_lag(p))
            metrics.batch_ms.labels(name).set((p.durationMs or {}).get("triggerExecution", 0))
            metrics.batches.labels(name).inc()

        def onQueryIdle(self, event):
            pass

        def onQueryTerminated(self, event):
            if event.exception:
                metrics.errors.labels("terminated").inc()

    return Listener()
