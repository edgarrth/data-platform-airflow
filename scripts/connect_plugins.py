"""Preparación offline de los plugins de Debezium."""

from scripts.evidence import ROOT
from scripts.lakehouse.dependencies import checksum, fetch

DIGESTS = {
    "postgres": "0b2ec2bb5b84dacf4501773aca754bba05c299ca2ae278985f1af260460af955",
    "mongodb": "e6f463f095416a07f85eb5d6827437bd6c127203cb7bd683918e34c693072fcb",
}


def main():
    for source, digest in DIGESTS.items():
        base = "debezium-connector-" + source
        artifact = ROOT / "artifacts/connect" / (base + "-3.7.1.Final-plugin.tar.gz")
        if not artifact.exists():
            fetch(
                artifact,
                digest,
                f"https://repo.maven.apache.org/maven2/io/debezium/{base}/3.7.1.Final/{artifact.name}",
            )
        if checksum(artifact) != digest:
            raise ValueError("Plugin alterado")


if __name__ == "__main__":
    main()
