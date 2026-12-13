"""Genera el archivo fijo para la sonda técnica sin tocar el servidor SFTP."""

from pe.axiz.data_engineering.airflow.sftp_probe import BLOCK, BLOCKS, timed_read

from scripts.evidence import ROOT


def main() -> None:
    path = ROOT / "artifacts/fixtures/g0/parallel.bin"
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        with path.open("xb") as stream:
            for _ in range(BLOCKS):
                stream.write(BLOCK)
    with path.open("rb") as source:
        size = timed_read(source)["bytes_read"]
    print(f"{path.relative_to(ROOT)} verificado, {size} bytes")


if __name__ == "__main__":
    main()
