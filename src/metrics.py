# src/metrics.py
import time
import logging
from typing import List

logger = logging.getLogger(__name__)

class MetricsCollector:
    def __init__(self):
        self.start_time = time.time()
        self.latencies: List[float] = []
        self.processing_times: List[float] = []

    def record_latency(self, event_time: float):
        """Enregistre la latence (temps entre production et traitement)"""
        self.latencies.append(time.time() - event_time)

    def report(self, processor, q_size: int):
        elapsed = time.time() - self.start_time
        throughput = processor.events_processed / max(elapsed, 0.01)
        
        avg_latency = (sum(self.latencies) / len(self.latencies)
                       if self.latencies else 0)
        
        # Calcul du taux d'événements utiles
        total_handled = processor.events_processed
        useful_rate = ((total_handled - len(processor.dropped_events)) / 
                       max(total_handled, 1) * 100)
        
        logger.info(
            f"\n{'='*60}\n"
            f"[MÉTRIQUES] temps écoulé={elapsed:.1f}s\n"
            f"  → Événements traités: {processor.events_processed}\n"
            f"  → Débit: {throughput:.1f} evt/s\n"
            f"  → Latence moyenne: {avg_latency:.2f}s\n"
            f"  → Backlog (queue): {q_size}\n"
            f"  → Taux utilité: {useful_rate:.1f}%\n"
            f"  → État actif: {len(processor.state)} fenêtres ouvertes\n"
            f"  → Acceptés tardifs: {len(processor.late_events)}\n"
            f"  → Rejetés (trop tard): {len(processor.dropped_events)}\n"
            f"{'='*60}"
        )