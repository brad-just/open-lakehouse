"""Checks that the tightly coupled streaming versions agree (docs/streaming.md, rule S12)."""

import re

from lakehouse.checks.base import Check, Finding, RepoContext

_FLINK_IMAGE = "docker/flink/Dockerfile"
_SPARK_IMAGE = "docker/spark/Dockerfile"
_PYFLINK = "docker/flink/pyproject.toml"
_MANIFEST = "src/lakehouse/streaming/deploy.py"


class VersionCheck(Check):
    """Flink is one version everywhere it is named, and Iceberg is one release in the Flink and Spark images."""

    name = "versions"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Compare the versions each file declares."""
        if not (ctx.root / _FLINK_IMAGE).is_file():
            return []
        out: list[Finding] = []

        def find(file: str, pattern: str) -> str:
            match = re.search(pattern, (ctx.root / file).read_text(encoding="utf-8"))
            if match is None:
                out.append(self.finding(f"{file}: no version found for {pattern!r}"))
                return ""
            return match.group(1)

        def expect(what: str, found: str, wanted: str) -> None:
            if found and wanted and found != wanted:
                out.append(self.finding(f"{what} is {found}, expected {wanted}"))

        flink = find(_FLINK_IMAGE, r"FROM flink:(\d+\.\d+\.\d+)-")
        minor = flink.rpartition(".")[0]
        expect(f"{_PYFLINK}: apache-flink", find(_PYFLINK, r"apache-flink==([\d.]+)"), flink)
        expect(f"{_MANIFEST}: flink-python jar", find(_MANIFEST, r"flink-python-([\d.]+)\.jar"), flink)
        expect(f"{_MANIFEST}: flinkVersion", find(_MANIFEST, r"\"v(\d+_\d+)\""), minor.replace(".", "_"))
        expect(f"{_FLINK_IMAGE}: Kafka connector", find(_FLINK_IMAGE, r"connector-kafka-[\d.]+-([\d.]+)\.jar"), minor)
        expect(f"{_FLINK_IMAGE}: Iceberg runtime", find(_FLINK_IMAGE, r"flink-runtime-([\d.]+)/"), minor)

        iceberg = find(_SPARK_IMAGE, r"ICEBERG_VERSION=([\d.]+)")
        expect(f"{_FLINK_IMAGE}: Iceberg", find(_FLINK_IMAGE, r"flink-runtime-[\d.]+-([\d.]+)\.jar"), iceberg)
        expect(f"{_FLINK_IMAGE}: iceberg-aws-bundle", find(_FLINK_IMAGE, r"aws-bundle-([\d.]+)\.jar"), iceberg)

        operator = ctx.registry.components.get("flink-operator") if ctx.registry else None
        if ctx.registry and operator:
            url = str(ctx.registry.repositories.get(operator.repo, ""))
            expect("components/registry.yaml: flink-operator repository", url.rpartition("-")[2], operator.version)
        return out
