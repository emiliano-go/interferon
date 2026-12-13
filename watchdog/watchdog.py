"""interferon-watchdog: ~60-line stdlib poller (§10.4 Option B)."""
import http.client, json, os, socket, time, urllib.request, urllib.error
TARGET=os.environ.get("WATCHDOG_TARGET","interferon")
HEALTH=os.environ.get("WATCHDOG_HEALTH_URL","http://interferon:8765/health")
INTERVAL=float(os.environ.get("WATCHDOG_INTERVAL","5")); FAILURES=int(os.environ.get("WATCHDOG_FAILURES","3"))
COOLDOWN=float(os.environ.get("WATCHDOG_COOLDOWN","30")); DOCKER_SOCK=os.environ.get("WATCHDOG_DOCKER_SOCKET","/var/run/docker.sock")

def healthy() -> bool:
    try:
        with urllib.request.urlopen(HEALTH, timeout=3) as r: return r.status==200
    except Exception: return False

def restart(target: str=TARGET) -> bool:
    body=b""
    req=f"POST /v1.41/containers/{target}/restart HTTP/1.1\r\nHost: localhost\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n"
    s=socket.socket(socket.AF_UNIX); s.settimeout(10); s.connect(DOCKER_SOCK)
    try: s.sendall(req.encode()+body); data=s.recv(4096); return b" 204" in data.split(b"\r\n")[0] or b" 200" in data.split(b"\r\n")[0]
    finally: s.close()

def main() -> None:
    fails=0; last_restart=0.0
    print(f"watchdog watching {TARGET} via {HEALTH}", flush=True)
    while True:
        if healthy(): fails=0
        else:
            fails+=1; print(f"health check failed ({fails}/{FAILURES})", flush=True)
            if fails>=FAILURES and time.time()-last_restart>=COOLDOWN:
                try: print(f"restarting {TARGET}: {restart()}", flush=True)
                except Exception as e: print(f"restart failed: {e}", flush=True)
                last_restart=time.time(); fails=0
        time.sleep(INTERVAL)

if __name__=="__main__": main()
