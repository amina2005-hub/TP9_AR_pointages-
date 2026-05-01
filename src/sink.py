# src/sink.py
import csv
import json
import pathlib
import logging
from typing import List, Dict

logger = logging.getLogger(__name__)

def export_attendance_csv(records: List[dict], path: str):
    """Exporte les agrégats de pointage en CSV"""
    if not records:
        logger.warning("Aucun agrégat de pointage à exporter.")
        return
    
    p = pathlib.Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    
    fieldnames = [
        "course_id", "campus_id", "window_start", "window_start_iso",
        "window_end", "window_end_iso", "total_records", "unique_students",
        "present", "late", "absent", "excused", "unknown",
        "attendance_rate", "punctuality_rate", "gps_points_count"
    ]
    
    with open(p, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)
    
    logger.info(f"Agrégats de pointage exportés → {path} ({len(records)} lignes)")

def export_json(data, path: str):
    p = pathlib.Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(data, indent=2, default=str))
    logger.info(f"JSON exporté → {path}")

def generate_run_report(processor, duration: float, path: str):
    """Génère un rapport d'exécution du pipeline"""
    report = {
        "pipeline_type": "student_attendance_processing",
        "events_processed": processor.events_processed,
        "windows_flushed": len(processor.flushed_windows),
        "late_accepted": len(processor.late_events),
        "dropped_too_late": len(processor.dropped_events),
        "duration_seconds": round(duration, 2),
        "throughput_eps": round(processor.events_processed / max(duration, 0.01), 2),
        "remaining_state_keys": len(processor.state),
        "summary_by_course": _summarize_by_course(processor.flushed_windows),
        "late_events_summary": _summarize_late_events(processor.late_events),
    }
    export_json(report, path)

def _summarize_by_course(windows: List[dict]) -> Dict:
    """Résumé par cours"""
    summary = {}
    for w in windows:
        course = w["course_id"]
        if course not in summary:
            summary[course] = {
                "windows_count": 0,
                "avg_attendance_rate": 0,
                "total_present": 0,
                "total_late": 0,
                "total_absent": 0
            }
        summary[course]["windows_count"] += 1
        summary[course]["total_present"] += w["present"]
        summary[course]["total_late"] += w["late"]
        summary[course]["total_absent"] += w["absent"]
    
    # Calcul des moyennes
    for course in summary:
        total = summary[course]["total_present"] + summary[course]["total_late"] + summary[course]["total_absent"]
        if total > 0:
            summary[course]["avg_attendance_rate"] = round(
                (summary[course]["total_present"] + summary[course]["total_late"]) / total * 100, 2
            )
    
    return summary

def _summarize_late_events(late_events: List[dict]) -> Dict:
    """Résumé des événements en retard"""
    if not late_events:
        return {"count": 0, "avg_lateness": 0, "by_course": {}}
    
    avg_lateness = sum(e["lateness_s"] for e in late_events) / len(late_events)
    by_course = {}
    for e in late_events:
        course = e["course_id"]
        by_course[course] = by_course.get(course, 0) + 1
    
    return {
        "count": len(late_events),
        "avg_lateness_s": round(avg_lateness, 2),
        "by_course": by_course
    }