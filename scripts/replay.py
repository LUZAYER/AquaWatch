"""CLI scenario replay + reset against the in-process DataStore (no server needed)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from backend.ingestion import DataStore  # noqa: E402

DATA = ROOT / "data" / "Data_Pack"


def main():
    sc = sys.argv[1] if len(sys.argv) > 1 else "b"
    store = DataStore(DATA)
    store.load_baseline()
    if sc in ("reset", "none"):
        print("reset baseline")
        return
    res = store.replay_scenario(sc)
    print(res)


if __name__ == "__main__":
    main()
