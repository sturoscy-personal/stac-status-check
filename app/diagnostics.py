"""Connection / auth diagnostics, independent of the Kafka client."""
import socket
import ssl
import time

from . import config as cfg

HINTS = {
    "tls": "TLS handshake/verification failed. For a private CA set KAFKA_SSL_CA_LOCATION (and mount the file); "
           "otherwise check the broker certificate, hostname, and expiry.",
    "auth": "SASL authentication failed. Check KAFKA_SASL_USERNAME/PASSWORD and KAFKA_SASL_MECHANISM "
            "(SCRAM-SHA-256 vs SCRAM-SHA-512 vs PLAIN).",
    "dns": "DNS resolution failed for a broker address. Check the hostname and the container's DNS.",
    "network": "Cannot reach the broker. Check host/port in KAFKA_BOOTSTRAP_SERVERS, firewalls/security groups, "
               "and that the listener matches KAFKA_SECURITY_PROTOCOL.",
    "protocol": "Broker closed the connection during the handshake, which usually means KAFKA_SECURITY_PROTOCOL "
                "does not match the listener (e.g. SASL_SSL against a PLAINTEXT port, or the reverse).",
    "topic_acl": "Not authorized for this topic. The user needs Describe and Read ACLs on it.",
    "group_acl": "Not authorized for this consumer group. The user needs Describe on the group.",
    "unknown_topic": "Topic not in metadata: it doesn't exist, the name is wrong, or the user lacks Describe on it.",
}


def hint_for(name: str, reason: str) -> str | None:
    n, r = (name or "").upper(), (reason or "").lower()
    if "TOPIC_AUTHORIZATION" in n:
        return HINTS["topic_acl"]
    if "GROUP_AUTHORIZATION" in n:
        return HINTS["group_acl"]
    if "UNKNOWN_TOPIC" in n:
        return HINTS["unknown_topic"]
    if "security.protocol" in r:
        return HINTS["protocol"]
    if "connection refused" in r or "timed out" in r or "no route" in r:
        return HINTS["network"]
    if n == "_RESOLVE" or "resolve" in r or "name or service not known" in r:
        return HINTS["dns"]
    if n == "_SSL" or "handshake" in r or "certificate" in r or "ssl error" in r:
        return HINTS["tls"]
    if n == "_AUTHENTICATION" or "authentication" in r or "sasl error" in r:
        return HINTS["auth"]
    if n in ("_TRANSPORT", "_ALL_BROKERS_DOWN", "_TIMED_OUT") or "connect" in r:
        return HINTS["network"]
    return None


def safe_config() -> dict:
    return {
        "security_protocol": cfg.SECURITY_PROTOCOL,
        "sasl_mechanism": cfg.SASL_MECHANISM if cfg.SECURITY_PROTOCOL.startswith("SASL") else None,
        "sasl_password_set": bool(cfg.SASL_PASSWORD),
        "custom_ca": bool(cfg.SSL_CA_LOCATION),
        "topics": cfg.TOPICS,
        "watch_groups": cfg.WATCH_GROUPS,
    }


def config_warnings() -> list[str]:
    w = []
    if cfg.SECURITY_PROTOCOL.startswith("SASL") and not (cfg.SASL_USERNAME and cfg.SASL_PASSWORD):
        w.append("SASL protocol selected but KAFKA_SASL_USERNAME/PASSWORD is empty (is .env loaded?)")
    if cfg.BOOTSTRAP.startswith("localhost"):
        w.append("KAFKA_BOOTSTRAP_SERVERS is localhost; inside a container this is the container itself")
    if cfg.SSL_CA_LOCATION:
        import os
        if not os.path.exists(cfg.SSL_CA_LOCATION):
            w.append("KAFKA_SSL_CA_LOCATION does not exist in the container (mount it)")
    return w


def probe_bootstrap(timeout: float = 5.0) -> list[dict]:
    """DNS -> TCP -> (TLS) check for each bootstrap server."""
    use_tls = "SSL" in cfg.SECURITY_PROTOCOL
    results = []
    for entry in [s.strip() for s in cfg.BOOTSTRAP.split(",") if s.strip()]:
        host, _, port_s = entry.rpartition(":")
        if not host:
            host, port_s = entry, "9092"
        r: dict = {"server": entry, "dns": None, "tcp": None, "tls": None, "error": None, "hint": None}
        try:
            infos = socket.getaddrinfo(host, int(port_s), type=socket.SOCK_STREAM)
            r["dns"] = sorted({i[4][0] for i in infos})
        except Exception as e:
            r["error"], r["hint"] = f"DNS: {e}", HINTS["dns"]
            results.append(r)
            continue
        t0 = time.time()
        try:
            sock = socket.create_connection((host, int(port_s)), timeout=timeout)
            r["tcp"] = f"connected in {int((time.time() - t0) * 1000)}ms"
        except Exception as e:
            r["error"], r["hint"] = f"TCP: {e}", HINTS["network"]
            results.append(r)
            continue
        if use_tls:
            try:
                ctx = ssl.create_default_context(cafile=cfg.SSL_CA_LOCATION or None)
                with ctx.wrap_socket(sock, server_hostname=host) as s:
                    cert = s.getpeercert() or {}
                    r["tls"] = {
                        "version": s.version(),
                        "subject": dict(x[0] for x in cert.get("subject", ())) or None,
                        "not_after": cert.get("notAfter"),
                    }
            except Exception as e:
                r["error"], r["hint"] = f"TLS: {e}", HINTS["tls"]
        else:
            sock.close()
        results.append(r)
    return results
