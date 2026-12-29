"""Run the offline fixture through Kafka, Delta Lake and the evaluation pipeline."""

import json
import os
import tempfile
from argparse import ArgumentParser
from datetime import datetime
from pathlib import Path

from analytics import analyze
from ingest import build
from signals import PROFILES, Config


def publish(config, output):
    """Build in a sibling staging folder so a failed run cannot replace a working demo."""
    output = Path(output).expanduser().resolve()
    if output.exists():
        raise FileExistsError(
            f"{output} already exists. Please choose another --output."
        )
    output.parent.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=output.parent, prefix=".staging-") as staging:
        results = Path(staging) / "results"
        build(config, results)
        analyze(results)
        if output.exists():
            raise FileExistsError(output)
        results.rename(output)
    return output


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PROFILES, default="demo")
    parser.add_argument("--vehicles", type=int)
    parser.add_argument("--days", type=int)
    parser.add_argument("--seed", type=int, default=226)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    base = PROFILES[args.profile]
    cfg = Config(
        vehicles=args.vehicles if args.vehicles is not None else base.vehicles,
        days=args.days if args.days is not None else base.days,
        seed=args.seed,
    )
    default = Path("build") / datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    location = publish(cfg, args.output or default)
    Path("build").mkdir(exist_ok=True)
    with tempfile.NamedTemporaryFile("w", dir="build", delete=False) as stream:
        json.dump({"folder": str(location)}, stream)
    os.replace(stream.name, "build/latest.json")
    print("Open", location / "dashboard.html")
    print("Serve the dashboard and API with python -m uvicorn app:app --host 127.0.0.1")


if __name__ == "__main__":
    main()
