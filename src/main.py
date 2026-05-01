# src/main.py
import queue
import time
import json
import logging
import pathlib
import signal
import sys
from src.events import AttendanceEvent
from src.source import AttendanceEventSource
from src.processor import StreamProcessor
from src.checkpoint import save_checkpoint, load_checkpoint
from src.sink import export_attendance_csv, export_json, generate_run_report
from src.metrics import MetricsCollector

# Configuration
WINDOW_SIZE = 3600  # 1 heure en secondes
ALLOWED_LATENESS = 300  # 5 minutes
CHECKPOINT_INTERVAL = 10  # secondes
QUEUE_MAXSIZE = 50
WATERMARK_MARGIN = 10.0  # secondes
EVENTS_FILE = "data/attendance_events.json"
CHECKPOINT_PATH = "checkpoints/attendance_state.json"

# Configuration des logs
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        logging.FileHandler("logs/pipeline.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("attendance-pipeline")

class PipelineRunner:
    def __init__(self):
        self.running = True
        signal.signal(signal.SIGINT, self._signal_handler)
    
    def _signal_handler(self, sig, frame):
        logger.info("Signal d'arrêt reçu, fermeture propre...")
        self.running = False
    
    def run(self):
        # Création des dossiers
        for d in ["outputs", "logs", "checkpoints", "data"]:
            pathlib.Path(d).mkdir(exist_ok=True)
        
        # Chargement des événements
        events_path = pathlib.Path(EVENTS_FILE)
        if not events_path.exists():
            logger.error(f"Fichier d'événements non trouvé: {EVENTS_FILE}")
            return
        
        events_raw = json.loads(events_path.read_text())
        logger.info(f"Chargé {len(events_raw)} événements de pointage")
        
        # Initialisation
        q = queue.Queue(maxsize=QUEUE_MAXSIZE)
        processor = StreamProcessor(WINDOW_SIZE, ALLOWED_LATENESS, WATERMARK_MARGIN)
        metrics = MetricsCollector()
        
        # Reprise depuis checkpoint
        load_checkpoint(processor, CHECKPOINT_PATH)
        
        # Lancement de la source
        source = AttendanceEventSource(events_raw, q, delay=0.3)
        source_thread = source.start()
        
        # Boucle principale
        last_checkpoint = time.time()
        start_time = time.time()
        
        logger.info("Pipeline démarré - traitement des pointages étudiants")
        
        while self.running:
            try:
                raw = q.get(timeout=2.0)
            except queue.Empty:
                if not source_thread.is_alive():
                    logger.info("Source terminée, arrêt du pipeline...")
                    break
                continue
            
            if raw is None:
                logger.info("Sentinel reçu, fin du flux.")
                break
            
            # Traitement de l'événement
            event = AttendanceEvent.from_dict(raw)
            status = processor.process_event(event)
            metrics.record_latency(event.event_time)
            processor.flush_closed_windows()
            
            # Checkpoint périodique
            if time.time() - last_checkpoint >= CHECKPOINT_INTERVAL:
                save_checkpoint(processor, CHECKPOINT_PATH)
                last_checkpoint = time.time()
            
            # Métriques
            metrics.report(processor, q.qsize())
        
        # Flush final des fenêtres restantes
        logger.info(f"Flush final: {len(processor.state)} fenêtres restantes")
        for key in list(processor.state.keys()):
            course_id, campus_id, wk = key
            state = processor.state[key]
            record = {
                "course_id": course_id,
                "campus_id": campus_id,
                "window_start": wk,
                "window_start_iso": time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(wk)),
                "window_end": wk + WINDOW_SIZE,
                "window_end_iso": time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(wk + WINDOW_SIZE)),
                **state.to_dict()
            }
            processor.flushed_windows.append(record)
        processor.state.clear()
        
        duration = time.time() - start_time
        
        # Export des résultats
        export_attendance_csv(processor.flushed_windows, "outputs/attendance_aggregates.csv")
        export_json(processor.late_events, "outputs/late_attendance.json")
        export_json(processor.dropped_events, "outputs/dropped_attendance.json")
        generate_run_report(processor, duration, "outputs/run_report.json")
        save_checkpoint(processor, CHECKPOINT_PATH)
        
        logger.info(f"Pipeline terminé en {duration:.2f}s")
        
        # Rapport final
        self._print_summary(processor)
    
    def _print_summary(self, processor):
        """Affiche un résumé final"""
        print("\n" + "="*60)
        print("RÉSUMÉ DU TRAITEMENT DES POINTAGES ÉTUDIANTS")
        print("="*60)
        
        # Statistiques globales
        print(f"\n📊 STATISTIQUES GLOBALES:")
        print(f"   Événements reçus: {processor.events_processed}")
        print(f"   Fenêtres produites: {len(processor.flushed_windows)}")
        print(f"   Acceptés tardifs: {len(processor.late_events)}")
        print(f"   Rejetés (trop tard): {len(processor.dropped_events)}")
        
        # Résumé par cours
        courses = {}
        for w in processor.flushed_windows:
            course = w["course_id"]
            if course not in courses:
                courses[course] = {
                    "windows": 0,
                    "total_present": 0,
                    "total_late": 0,
                    "total_absent": 0
                }
            courses[course]["windows"] += 1
            courses[course]["total_present"] += w["present"]
            courses[course]["total_late"] += w["late"]
            courses[course]["total_absent"] += w["absent"]
        
        print(f"\n📚 RÉSUMÉ PAR COURS:")
        for course, stats in courses.items():
            total = stats["total_present"] + stats["total_late"] + stats["total_absent"]
            attendance_rate = (stats["total_present"] + stats["total_late"]) / max(total, 1) * 100
            punctuality = stats["total_present"] / max(stats["total_present"] + stats["total_late"], 1) * 100
            print(f"\n   {course}:")
            print(f"      Présents: {stats['total_present']}")
            print(f"      Retards: {stats['total_late']}")
            print(f"      Absents: {stats['total_absent']}")
            print(f"      Taux présence: {attendance_rate:.1f}%")
            print(f"      Ponctualité: {punctuality:.1f}%")
        
        print("\n" + "="*60)

def main():
    runner = PipelineRunner()
    runner.run()

if __name__ == "__main__":
    main()