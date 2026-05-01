# src/checkpoint.py
import json
import pathlib
import logging
from src.processor import CourseAttendanceState

logger = logging.getLogger(__name__)

def save_checkpoint(processor, path: str):
    """Sauvegarde l'état complet du processeur"""
    state_ser = {}
    for (course_id, campus_id, wk), state in processor.state.items():
        key_str = f"{course_id}|{campus_id}|{wk}"
        state_dict = state.to_dict()
        # Convertir les sets en listes pour JSON
        state_dict["unique_students"] = list(state.unique_students)
        state_dict["gps_points"] = state.gps_points
        state_ser[key_str] = state_dict
    
    payload = {
        "max_event_time": processor.max_event_time,
        "events_processed": processor.events_processed,
        "state": state_ser,
    }
    
    p = pathlib.Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(payload, indent=2))
    logger.info(f"Checkpoint sauvegardé → {path} ({len(state_ser)} clés)")

def load_checkpoint(processor, path: str) -> bool:
    """Charge l'état depuis un checkpoint"""
    p = pathlib.Path(path)
    if not p.exists():
        logger.info("Pas de checkpoint trouvé, démarrage à froid.")
        return False
    
    data = json.loads(p.read_text())
    processor.max_event_time = data["max_event_time"]
    processor.events_processed = data["events_processed"]
    
    for key_str, state_dict in data["state"].items():
        parts = key_str.split("|")
        course_id, campus_id, wk_str = parts[0], parts[1], parts[2]
        
        state = CourseAttendanceState()
        state.total_students = state_dict["total_records"]
        state.present_count = state_dict["present"]
        state.late_count = state_dict["late"]
        state.absent_count = state_dict["absent"]
        state.excused_count = state_dict["excused"]
        state.unknown_count = state_dict["unknown"]
        state.unique_students = set(state_dict.get("unique_students", []))
        state.gps_points = [tuple(p) for p in state_dict.get("gps_points", [])]
        
        processor.state[(course_id, campus_id, int(float(wk_str)))] = state
    
    logger.info(f"Checkpoint chargé ← {path} ({len(processor.state)} clés)")
    return True