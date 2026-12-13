"""Construye la imagen sin acceso de Docker al árbol de secretos del host."""

import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.evidence import ROOT

DOCKERFILE = ROOT / "infrastructure/images/runtime/source-api/Dockerfile"


def main() -> None:
    with TemporaryDirectory(dir=ROOT / "artifacts") as tmp:
        context = Path(tmp)
        install = [
            "uv",
            "pip",
            "install",
            "--python",
            sys.executable,
            "--target",
            str(context / "packages"),
            "--link-mode",
            "copy",
            "--only-binary=:all:",
        ]
        subprocess.run(
            [*install, "--require-hashes", "-r", "locks/requirements-preview.lock"], check=True
        )
        subprocess.run(
            [
                *install,
                "--offline",
                "--no-deps",
                *[
                    str(ROOT / "artifacts/wheels" / f"axiz_{name}-0.1.0-py3-none-any.whl")
                    for name in ("data_engineering", "simulators")
                ],
            ],
            check=True,
        )
        subprocess.run(
            [
                "docker",
                "build",
                "--network=none",
                "-t",
                "edep-source-api:0.1.0",
                "-f",
                str(DOCKERFILE),
                str(context),
            ],
            check=True,
        )


if __name__ == "__main__":
    main()
