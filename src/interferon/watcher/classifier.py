"""Docker event -> Signal classification (§4.13)."""
from typing import Any
from interferon.signals.registry import SignalRegistry
from interferon.signals.schema import Signal

_reg=SignalRegistry()
def parse_event(event: dict[str,Any]) -> dict:
    attrs=(event.get("Actor") or {}).get("Attributes") or {}
    # normalize label keys: docker sends plain keys; keep as-is
    ec=attrs.get("exitCode")
    try: exit_code=int(ec) if ec is not None else event.get("exit_code")
    except (TypeError,ValueError): exit_code=None
    name=attrs.get("name") or event.get("container") or (event.get("id") or event.get("ID") or "?")
    return {"action":event.get("Action") or event.get("status") or event.get("action"),
            "container_id":(event.get("Actor") or {}).get("ID") or event.get("container_id") or event.get("ID") or attrs.get("id",""),
            "name":str(name).lstrip("/"), "image":attrs.get("image") or event.get("image"),
            "exit_code":exit_code, "labels":dict(attrs), "event_id":event.get("id") if event.get("Action") else event.get("docker_event_id")}

def classify_event(event: dict[str,Any], registry: SignalRegistry|None=None, project_signature: str|None=None) -> Signal|None:
    p=parse_event(event); reg=registry or _reg
    name,reason=reg.classify(p["action"] or "", p["exit_code"], p["labels"])
    if name is None: return None
    proj=project_signature or p["labels"].get("com.docker.compose.project")
    return reg.create_signal(signal_type=name, container=p["name"], exit_code=p["exit_code"], image=p["image"],
        labels=p["labels"], project_signature=proj, docker_event_id=p["event_id"], reason=reason)
