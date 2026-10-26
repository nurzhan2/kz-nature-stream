import json

from src.config import STATS


def load():
    if STATS.exists():
        return json.loads(STATS.read_text(encoding="utf-8"))
    return {}


def put(**kw):
    s = load()
    s.update(kw)
    STATS.parent.mkdir(exist_ok=True)
    STATS.write_text(json.dumps(s, indent=2, ensure_ascii=False), encoding="utf-8")
