"""Install the official validation assets. Only this installation step uses the network."""

import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen


def install(manifest: Path, destination: Path):
    contents = manifest.read_bytes()
    destination.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination) as staging:
        for name, source in json.loads(contents).items():
            if name != Path(name).name or not source["url"].startswith("https://"):
                raise ValueError(f"Invalid source for {name}")
            with urlopen(source["url"], timeout=60) as response:
                data = response.read(64 * 1024 * 1024)
            if hashlib.sha256(data).hexdigest() != source["sha256"]:
                raise ValueError(f"Checksum mismatch for {name}")
            (Path(staging) / name).write_bytes(data)
        for file in Path(staging).iterdir():
            file.replace(destination / file.name)
        (destination / "peppol-rules.json").write_bytes(contents)


if __name__ == "__main__":
    here = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=here.parents[1] / "packaging/peppol-rules.json")
    parser.add_argument("--destination", type=Path, default=here / "rules")
    args = parser.parse_args()
    install(args.manifest, args.destination)
