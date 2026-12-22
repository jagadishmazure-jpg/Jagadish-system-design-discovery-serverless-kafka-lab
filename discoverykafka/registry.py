"""Service discovery: a registry with heartbeats and expiry.

Instances register (service name -> address) and heartbeat. Miss the
heartbeat window and the entry expires, so callers never receive a
dead address. Client-side discovery: the caller picks. Load-balancer
discovery: one stable name, the balancer picks. In Kubernetes the
Service name plays the balancer role.
"""


class Registry:
    def __init__(self, heartbeat_window=30):
        self.heartbeat_window = heartbeat_window
        self._entries = {}  # (service, address) -> last heartbeat tick
        self._rr = {}       # service -> round-robin cursor

    def register(self, service, address, tick):
        self._entries[(service, address)] = tick

    def heartbeat(self, service, address, tick):
        if (service, address) in self._entries:
            self._entries[(service, address)] = tick
            return True
        return False

    def deregister(self, service, address):
        self._entries.pop((service, address), None)

    def healthy(self, service, tick):
        """Live addresses; expired entries are evicted, never returned."""
        live = []
        for (svc, addr), last in list(self._entries.items()):
            if svc != service:
                continue
            if tick - last <= self.heartbeat_window:
                live.append(addr)
            else:
                del self._entries[(svc, addr)]
        return sorted(live)

    def discover_client_side(self, service, tick):
        """Caller-side pick: round-robin over healthy instances."""
        live = self.healthy(service, tick)
        if not live:
            return None
        idx = self._rr.get(service, 0) % len(live)
        self._rr[service] = idx + 1
        return live[idx]

    def discover_via_balancer(self, service, tick, balancer_name=None):
        """Balancer-side pick behind one stable name (e.g. a K8s Service)."""
        live = self.healthy(service, tick)
        if not live:
            return None
        name = balancer_name or f"{service}.internal"
        idx = self._rr.get(name, 0) % len(live)
        self._rr[name] = idx + 1
        return {"via": name, "instance": live[idx], "healthy_count": len(live)}
