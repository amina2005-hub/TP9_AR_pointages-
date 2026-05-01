# src/source.py
import queue
import threading
import time
import logging
from typing import List, Dict, Optional

logger = logging.getLogger(__name__)

class AttendanceEventSource:
    """Source qui émet des événements de pointage étudiants"""
    
    def __init__(self, events_json: List[Dict], q: queue.Queue,
                 delay: float = 0.3):
        self.events = events_json
        self.queue = q
        self.delay = delay

    def run(self):
        for raw in self.events:
            self.queue.put(raw)
            logger.info(f"Source: émis {raw['attendance_id']} "
                       f"(student={raw['student_id']}, course={raw['course_id']})")
            time.sleep(self.delay)
        self.queue.put(None)  # sentinel
        logger.info("Source: flux de pointage terminé (sentinel envoyé)")

    def start(self) -> threading.Thread:
        t = threading.Thread(target=self.run, daemon=True, name="attendance-source")
        t.start()
        return t