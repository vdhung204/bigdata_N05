#!/usr/bin/env python3
"""Fail fast when the real services required by the integrated Airflow DAG are unavailable."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Callable, Mapping

EXPECTED_MYSQL_COUNTS = ("20994", "370090", "1955380")
REQUIRED_COMMANDS = (
    "java",
    "javac",
    "hdfs",
    "pig",
    "beeline",
    "mysql",
    "mysqladmin",
    "flume-ng",
)


def _run(label: str, command: list[str], runner: Callable = subprocess.run) -> str:
    result = runner(
        command,
        check=False,
        capture_output=True,
        text=True,
        timeout=45,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise RuntimeError(
            f"{label} check failed (exit {result.returncode})"
            + (f": {detail[-1200:]}" if detail else "")
        )
    return (result.stdout or "").strip()


def _jdbc_password(env: Mapping[str, str]) -> str:
    password = env.get("AQ_JDBC_PASSWORD", "")
    if not password:
        secret = Path.home() / ".config" / "air_quality" / "jdbc_password"
        if not secret.is_file():
            raise RuntimeError(
                "Missing JDBC reader password. Run 04_JDBC/setup_reader.sh "
                "or provide AQ_JDBC_PASSWORD to the Airflow worker."
            )
        password = secret.read_text(encoding="utf-8").strip()
    if not re.fullmatch(r"[a-f0-9]{48}", password):
        raise RuntimeError("JDBC reader password must be the 48-character secret created by setup_reader.sh")
    return password


def _check_mysql(password: str, runner: Callable) -> None:
    query = (
        "SELECT "
        "(SELECT COUNT(*) FROM air_quality.aqs_sites), "
        "(SELECT COUNT(*) FROM air_quality.aqs_monitors), "
        "(SELECT COUNT(*) FROM air_quality.daily_aqi_by_county);"
    )
    with tempfile.TemporaryDirectory(prefix="n05-mysql-preflight-") as temporary:
        option_file = Path(temporary) / "client.cnf"
        option_file.write_text(
            "[client]\n"
            "user=tv2_jdbc_reader\n"
            f"password={password}\n"
            "host=127.0.0.1\n"
            "port=3306\n"
            "protocol=tcp\n",
            encoding="utf-8",
        )
        option_file.chmod(0o600)
        output = _run(
            "MySQL reader",
            [
                "mysql",
                f"--defaults-extra-file={option_file}",
                "--batch",
                "--skip-column-names",
                "--execute",
                query,
            ],
            runner,
        )
    counts = tuple(output.split())
    if counts != EXPECTED_MYSQL_COUNTS:
        raise RuntimeError(
            "MySQL source-table counts do not match the TV2 handoff: "
            f"expected {EXPECTED_MYSQL_COUNTS}, got {counts or 'no result'}"
        )


def _check_flume(env: Mapping[str, str], runner: Callable) -> None:
    pid_file_value = env.get("AQ_FLUME_AGENT_PID_FILE", "").strip()
    if pid_file_value:
        pid_file = Path(pid_file_value).expanduser()
        if not pid_file.is_file():
            raise RuntimeError(f"Flume PID file does not exist: {pid_file}")
        try:
            pid = int(pid_file.read_text(encoding="utf-8").strip())
            if pid <= 1:
                raise ValueError("PID must be greater than 1")
            os.kill(pid, 0)
            command_line = (Path("/proc") / str(pid) / "cmdline").read_bytes().replace(b"\x00", b" ").decode(
                "utf-8", errors="replace"
            )
            if "org.apache.flume.node.Application" not in command_line:
                raise ValueError("PID does not identify the Flume agent JVM")
        except (OSError, ValueError) as error:
            raise RuntimeError(f"Flume agent is not running according to {pid_file}") from error
        return

    _run(
        "Flume agent process",
        ["pgrep", "-af", "org.apache.flume.node.Application"],
        runner,
    )


def run_preflight(
    env: Mapping[str, str] | None = None,
    *,
    which: Callable[[str], str | None] = shutil.which,
    runner: Callable = subprocess.run,
) -> None:
    env = dict(os.environ if env is None else env)

    required = list(REQUIRED_COMMANDS)
    if not env.get("AQ_FLUME_AGENT_PID_FILE"):
        required.append("pgrep")
    missing = [command for command in required if which(command) is None]
    if missing:
        raise RuntimeError("Missing required commands on the Airflow worker: " + ", ".join(missing))

    data_root = Path(env.get("AQ_DATA_ROOT", str(Path.home() / "air_quality_data"))).expanduser()
    spool = Path(env.get("AQ_LOG_SPOOL", str(data_root / "logs" / "spool"))).expanduser()
    spool.mkdir(parents=True, exist_ok=True)
    if not os.access(spool, os.W_OK):
        raise RuntimeError(f"Flume spool directory is not writable: {spool}")

    jdbc_jar = Path(
        env.get(
            "AQ_JDBC_JAR",
            str(Path.home() / "bigdata-install" / "jdbc" / "mysql-connector-j-8.0.33.jar"),
        )
    ).expanduser()
    if not jdbc_jar.is_file():
        raise RuntimeError(f"MySQL Connector/J not found: {jdbc_jar}")

    password = _jdbc_password(env)

    _run("Java runtime", ["java", "-version"], runner)
    _run("Java compiler", ["javac", "-version"], runner)
    _run("Pig CLI", ["pig", "-version"], runner)
    _run("HDFS", ["hdfs", "dfs", "-ls", "/"], runner)
    _run(
        "MySQL service",
        ["mysqladmin", "--host=127.0.0.1", "--port=3306", "ping", "--silent"],
        runner,
    )
    _check_mysql(password, runner)

    beeline_url = env.get("HIVE_BEELINE_URL", "jdbc:hive2://localhost:10000/default").strip()
    if not beeline_url.startswith("jdbc:hive2://"):
        raise RuntimeError("HIVE_BEELINE_URL must be a JDBC HiveServer2 URL")
    _run(
        "HiveServer2",
        ["beeline", "-u", beeline_url, "--silent=true", "--showHeader=false", "-e", "SELECT 1"],
        runner,
    )
    _check_flume(env, runner)

    print("PREFLIGHT_OK: HDFS, MySQL/JDBC, HiveServer2, Pig/Java and Flume agent are ready.")


def main() -> int:
    try:
        run_preflight()
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"PREFLIGHT_FAILED: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
