# src/events.py
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

@dataclass
class AttendanceEvent:
    attendance_id: str
    student_id: str
    course_id: str
    campus_id: str
    event_time: float  # epoch seconds
    status: str  # present, late, absent, excused
    latitude: Optional[float] = None
    longitude: Optional[float] = None

    @classmethod
    def from_dict(cls, d: dict) -> "AttendanceEvent":
        et = datetime.fromisoformat(d["event_time"]).timestamp()
        
        # Gérer status invalide
        status = d.get("status", "unknown")
        if status == "N/A" or status is None:
            status = "unknown"
        
        # Gérer coordonnées invalides
        lat = d.get("latitude")
        lon = d.get("longitude")
        if isinstance(lat, str) or lat is None:
            lat = None
        else:
            lat = float(lat)
        if isinstance(lon, str) or lon is None:
            lon = None
        else:
            lon = float(lon)
            
        return cls(
            attendance_id=d["attendance_id"],
            student_id=d["student_id"],
            course_id=d["course_id"],
            campus_id=d["campus_id"],
            event_time=et,
            status=status,
            latitude=lat,
            longitude=lon,
        )
    
    def is_valid_location(self) -> bool:
        """Vérifie si les coordonnées GPS sont valides"""
        return self.latitude is not None and self.longitude is not None