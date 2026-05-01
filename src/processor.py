# src/processor.py
import queue
import logging
import time
from dataclasses import dataclass, field
from typing import Dict, Tuple, List, Optional
from src.events import AttendanceEvent

logger = logging.getLogger(__name__)

@dataclass
class CourseAttendanceState:
    """État agrégé par cours"""
    total_students: int = 0
    present_count: int = 0
    late_count: int = 0
    absent_count: int = 0
    excused_count: int = 0
    unknown_count: int = 0
    unique_students: set = field(default_factory=set)
    gps_points: List[Tuple[float, float]] = field(default_factory=list)
    
    def update(self, event: AttendanceEvent):
        self.total_students += 1
        self.unique_students.add(event.student_id)
        
        # Comptage par statut
        if event.status == "present":
            self.present_count += 1
            if event.is_valid_location():
                self.gps_points.append((event.latitude, event.longitude))
        elif event.status == "late":
            self.late_count += 1
        elif event.status == "absent":
            self.absent_count += 1
        elif event.status == "excused":
            self.excused_count += 1
        else:
            self.unknown_count += 1
    
    @property
    def attendance_rate(self) -> float:
        """Taux de présence (present + late) / total"""
        if self.total_students == 0:
            return 0.0
        return (self.present_count + self.late_count) / self.total_students
    
    @property
    def punctuality_rate(self) -> float:
        """Taux de ponctualité (present / (present + late))"""
        on_time = self.present_count + self.late_count
        if on_time == 0:
            return 0.0
        return self.present_count / on_time
    
    def to_dict(self) -> dict:
        return {
            "total_records": self.total_students,
            "unique_students": len(self.unique_students),
            "present": self.present_count,
            "late": self.late_count,
            "absent": self.absent_count,
            "excused": self.excused_count,
            "unknown": self.unknown_count,
            "attendance_rate": round(self.attendance_rate * 100, 2),
            "punctuality_rate": round(self.punctuality_rate * 100, 2),
            "gps_points_count": len(self.gps_points),
        }


class StreamProcessor:
    def __init__(self, window_size: int = 3600,  # 1 heure par défaut
                 allowed_lateness: int = 300,    # 5 minutes de tolérance
                 watermark_margin: float = 10.0): # 10 secondes de marge
        self.window_size = window_size
        self.allowed_lateness = allowed_lateness
        # Clé = (course_id, campus_id, window_start)
        self.state: Dict[Tuple[str, str, int], CourseAttendanceState] = {}
        self.max_event_time: float = 0.0
        self.watermark_margin = watermark_margin
        self.late_events: List[dict] = []
        self.dropped_events: List[dict] = []
        self.flushed_windows: List[dict] = []
        self.events_processed = 0

    @property
    def watermark(self) -> float:
        return self.max_event_time - self.watermark_margin

    def _window_key(self, event_time: float) -> int:
        """Calcule le début de la fenêtre tumbling"""
        return int(event_time // self.window_size) * self.window_size

    def process_event(self, event: AttendanceEvent) -> str:
        self.events_processed += 1
        wk = self._window_key(event.event_time)
        window_end = wk + self.window_size
        self.max_event_time = max(self.max_event_time, event.event_time)

        # Vérification du retard
        if self.watermark > window_end:
            lateness = self.watermark - window_end
            if lateness > self.allowed_lateness:
                self.dropped_events.append({
                    "attendance_id": event.attendance_id,
                    "student_id": event.student_id,
                    "course_id": event.course_id,
                    "reason": "too-late",
                    "lateness_s": round(lateness, 1),
                    "watermark": self.watermark,
                    "window_end": window_end
                })
                logger.warning(f"DROPPED {event.attendance_id} "
                             f"(student={event.student_id}, lateness={lateness:.0f}s)")
                return "dropped"
            else:
                self.late_events.append({
                    "attendance_id": event.attendance_id,
                    "student_id": event.student_id,
                    "course_id": event.course_id,
                    "reason": "late-accepted",
                    "lateness_s": round(lateness, 1)
                })
                logger.info(f"LATE-ACCEPTED {event.attendance_id} "
                          f"(lateness={lateness:.1f}s)")

        # Mise à jour de l'état par clé composite (course, campus, window)
        key = (event.course_id, event.campus_id, wk)
        if key not in self.state:
            self.state[key] = CourseAttendanceState()
        self.state[key].update(event)
        return "ok"

    def flush_closed_windows(self):
        """Flush les fenêtres dont window_end <= watermark"""
        to_flush = []
        for (course_id, campus_id, wk), state in self.state.items():
            window_end = wk + self.window_size
            if self.watermark >= window_end:
                to_flush.append((course_id, campus_id, wk, state))
        
        for course_id, campus_id, wk, state in to_flush:
            record = {
                "course_id": course_id,
                "campus_id": campus_id,
                "window_start": wk,
                "window_start_iso": time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(wk)),
                "window_end": wk + self.window_size,
                "window_end_iso": time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(wk + self.window_size)),
                **state.to_dict()
            }
            self.flushed_windows.append(record)
            del self.state[(course_id, campus_id, wk)]
            logger.info(f"FLUSH window: {course_id}@{campus_id} [{wk}]: "
                       f"attendance_rate={state.attendance_rate*100:.1f}%")