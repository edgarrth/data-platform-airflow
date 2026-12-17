"""Runtime independiente del spark-submit financiero, fijado por hash."""

import hashlib
import shutil
import tarfile
import urllib.request
from pathlib import Path

ROOT = Path("artifacts/rtm")


def prepare(*, download=False):
    (ROOT / "jars").mkdir(parents=True, exist_ok=True)
    allowed = set()
    for line in Path("infrastructure/rtm.lock").read_text().splitlines():
        sha, url = line.split()
        directory = ROOT / "jars" if url.endswith(".jar") else ROOT
        out = directory / url.split("/")[-1]
        if out.suffix == ".jar":
            allowed.add(out)
        if not out.is_file() and download:
            tmp = out.with_suffix(".part")
            with urllib.request.urlopen(url, timeout=90) as source, tmp.open("wb") as target:
                shutil.copyfileobj(source, target)
            tmp.replace(out)
        with out.open("rb") as data:
            if hashlib.file_digest(data, "sha256").hexdigest() != sha:
                raise ValueError("Dependencia RTM alterada " + out.name)
        if out.name.endswith(".tar.gz") and download:
            with tarfile.open(out) as archive:
                archive.extractall(ROOT, filter="data")
    if allowed != set((ROOT / "jars").glob("*.jar")):
        raise ValueError("JAR ajeno al lock RTM")


if __name__ == "__main__":
    prepare(download=True)
