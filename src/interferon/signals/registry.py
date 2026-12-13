"""Signal registry: classification priority chain + creation."""
from typing import Any
from interferon.signals.builtins import DEFAULT_PRIORITIES, DOCKER_EVENT_MAP, EXIT_CODE_SIGNALS
from interferon.signals.roles import ROLE_SIGNALS
from interferon.signals.schema import Signal, SignalPriority

class SignalRegistry:
    signal_cls: type[Signal] = Signal
    def __init__(self) -> None:
        self.event_map = dict(DOCKER_EVENT_MAP); self.exit_code_signals = dict(EXIT_CODE_SIGNALS)
        self.default_priorities: dict[str,SignalPriority] = dict(DEFAULT_PRIORITIES)
        self.role_signals: dict[str,dict[str,str]] = {k:dict(v) for k,v in ROLE_SIGNALS.items()}
    def classify(self, action: str, exit_code: int|None, labels: dict[str,str]) -> tuple[str|None,str|None]:
        sig = labels.get(f"interferon.signals.{action}"); reason = labels.get(f"interferon.signals.{action}.reason")
        if sig: return sig, reason
        if action=="die" and exit_code==0: return "container_stopped", None  # §4.10 (label override above still wins)
        role = labels.get("interferon.role")
        if role and action in self.role_signals.get(role, {}): return self.role_signals[role][action], None
        if action=="die" and exit_code is not None and exit_code in self.exit_code_signals:
            return self.exit_code_signals[exit_code], None
        if action in self.event_map: return self.event_map[action], None
        return None, None
    def default_priority(self, name: str) -> SignalPriority:
        if name in self.default_priorities: return self.default_priorities[name]
        # derived conventions: *_down of known critical roles handled in builtins; *_expired/_healthy/_recovering info
        if name.endswith(("_expired","_healthy","_recovering","_restarted","_stopped")): return SignalPriority.INFO
        return SignalPriority.WARNING
    def register_role(self, name: str, **action_map: str) -> None: self.role_signals[name]=action_map
    def register_priority(self, name: str, priority: SignalPriority|str) -> None: self.default_priorities[name]=SignalPriority(priority) if isinstance(priority,str) else priority
    def register_event_map(self, action: str, name: str) -> None: self.event_map[action]=name
    def register_exit_code(self, code: int, name: str) -> None: self.exit_code_signals[code]=name
    def create_signal(self, *, signal_type: str, container: str, exit_code: int|None=None, image: str|None=None,
                      labels: dict[str,str]|None=None, project_signature: str|None=None, docker_event_id: str|None=None,
                      reason: str|None=None, priority: SignalPriority|str|None=None, **kwargs: Any) -> Signal:
        return self.signal_cls.create(type=signal_type, container=container,
            priority=priority or self.default_priority(signal_type), exit_code=exit_code, image=image,
            container_labels=labels or {}, project_signature=project_signature, docker_event_id=docker_event_id,
            reason=reason, **kwargs)
