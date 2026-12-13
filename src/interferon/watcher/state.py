"""Per-container state machine (§4.6)."""
from enum import Enum
class ContainerState(str, Enum):
    UNKNOWN="UNKNOWN"; HEALTHY="HEALTHY"; DEGRADED="DEGRADED"; DOWN="DOWN"; RECOVERING="RECOVERING"; STOPPED="STOPPED"
