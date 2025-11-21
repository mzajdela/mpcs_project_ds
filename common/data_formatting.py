#this file defines how redis data will be structured in our system
from enum import Enum

class CurrStatus(str, Enum):
    #using string enum will help with json serialization
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETE = "COMPLETE"
    FAILED = "FAILED"


#to decide: json structure for tasks?