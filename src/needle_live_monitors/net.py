"""Keys from .env and one JSON HTTP helper. Errors come back as data: {"_error": code, "_body": text}."""
import json
import os
import urllib.error
import urllib.request


def load_env(path=".env"):
    """Exported variables win over .env lines."""
    if os.path.exists(path):
        for line in open(path):
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.strip().removeprefix("export ").split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def key(name):
    v = os.environ.get(name)
    if not v:
        raise SystemExit(f"{name} is not set (see .env.example)")
    return v


def call(method, url, headers, body=None, timeout=30):
    req = urllib.request.Request(url, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"content-type": "application/json", **headers})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            out = json.loads(r.read() or b"{}")
        if not isinstance(out, dict):   # every endpoint we call answers an object: anything else is a malformed answer
            return {"_error": "malformed", "_body": str(out)[:200]}
        return out
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode(errors="replace")[:500]
        except Exception:   # a cut error body must not turn an error into an exception
            body = ""
        return {"_error": e.code, "_body": body}
    except Exception as e:
        return {"_error": "net", "_body": str(e)[:200]}
