import io
import json
import urllib.error

import pytest

from needle_live_monitors import judge


def http(code):
    return urllib.error.HTTPError("u", code, "x", {}, io.BytesIO())


def fake_urlopen(script):
    def opener(req, timeout=None):
        step = script.pop(0)
        if isinstance(step, Exception):
            raise step
        return io.BytesIO(json.dumps(step).encode())
    return opener


@pytest.fixture(autouse=True)
def quiet(monkeypatch):
    monkeypatch.setattr(judge.time, "sleep", lambda s: None)
    monkeypatch.setattr(judge, "key", lambda name: "k")


def test_a_rate_limit_is_waited_out_not_counted(monkeypatch):
    ok = {"choices": [{"message": {"content": '{"same": []}'}}], "usage": {}}
    script = [http(429)] * 8 + [ok]
    monkeypatch.setattr(judge.urllib.request, "urlopen", fake_urlopen(script))
    answer, _, err = judge.ask("p")
    assert answer == {"same": []} and err is None and not script


def test_other_errors_still_fail_after_three_tries(monkeypatch):
    script = [ValueError("bad")] * 3
    monkeypatch.setattr(judge.urllib.request, "urlopen", fake_urlopen(script))
    answer, _, err = judge.ask("p")
    assert answer is None and "bad" in err and not script


def test_endless_rate_limit_fails_after_the_waits(monkeypatch):
    script = [http(429)] * (judge.BUSY_WAITS + judge.TRIES)
    monkeypatch.setattr(judge.urllib.request, "urlopen", fake_urlopen(script))
    answer, _, err = judge.ask("p")
    assert answer is None and "429" in err and not script


def test_embeddings_wait_out_a_rate_limit(monkeypatch):
    v = [0.0] * judge.EMBED_DIMS
    v[0] = 1.0
    script = [http(429)] * 5 + [{"data": [{"index": 0, "embedding": v}]}]
    monkeypatch.setattr(judge.urllib.request, "urlopen", fake_urlopen(script))
    out = judge.embed(["t"])
    assert len(out) == 1 and not script
