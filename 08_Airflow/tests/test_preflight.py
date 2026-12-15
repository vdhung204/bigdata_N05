import sys
import tempfile
import unittest
from pathlib import Path
from subprocess import CompletedProcess

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from preflight import run_preflight


class PreflightTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        root = Path(self.temporary.name)
        self.jar = root / "mysql-connector-j-8.0.33.jar"
        self.jar.write_bytes(b"test jar placeholder")
        self.env = {
            "HOME": str(root),
            "AQ_DATA_ROOT": str(root / "data"),
            "AQ_LOG_SPOOL": str(root / "data" / "logs" / "spool"),
            "AQ_JDBC_JAR": str(self.jar),
            "AQ_JDBC_PASSWORD": "a" * 48,
            "HIVE_BEELINE_URL": "jdbc:hive2://localhost:10000/default",
        }
        self.mysql_output = "20994\t370090\t1955380\n"
        self.flume_returncode = 0
        self.missing_command = None
        self.commands = []

    def which(self, command):
        if command == self.missing_command:
            return None
        return f"/usr/bin/{command}"

    def runner(self, command, **kwargs):
        self.commands.append(command)
        if command[0] == "mysql":
            return CompletedProcess(command, 0, self.mysql_output, "")
        if command[0] == "pgrep":
            return CompletedProcess(command, self.flume_returncode, "123 flume agent\n", "")
        if command[0] == "beeline":
            return CompletedProcess(command, 0, "1\n", "")
        return CompletedProcess(command, 0, "", "")

    def test_passes_when_real_service_checks_are_ready(self):
        run_preflight(self.env, which=self.which, runner=self.runner)
        self.assertTrue(Path(self.env["AQ_LOG_SPOOL"]).is_dir())
        self.assertTrue(any(command[0] == "hdfs" for command in self.commands))
        self.assertTrue(any(command[0] == "mysql" for command in self.commands))
        self.assertTrue(any(command[0] == "beeline" for command in self.commands))
        self.assertTrue(any(command[0] == "pgrep" for command in self.commands))

    def test_fails_when_a_required_command_is_missing(self):
        self.missing_command = "pig"
        with self.assertRaisesRegex(RuntimeError, "pig"):
            run_preflight(self.env, which=self.which, runner=self.runner)

    def test_fails_when_mysql_table_counts_do_not_match_handoff(self):
        self.mysql_output = "20994\t10\t1955380\n"
        with self.assertRaisesRegex(RuntimeError, "MySQL source-table counts"):
            run_preflight(self.env, which=self.which, runner=self.runner)

    def test_fails_when_flume_agent_is_not_running(self):
        self.flume_returncode = 1
        with self.assertRaisesRegex(RuntimeError, "Flume agent process"):
            run_preflight(self.env, which=self.which, runner=self.runner)

    def test_fails_when_jdbc_driver_is_missing(self):
        self.env["AQ_JDBC_JAR"] = str(Path(self.temporary.name) / "missing.jar")
        with self.assertRaisesRegex(RuntimeError, "Connector/J not found"):
            run_preflight(self.env, which=self.which, runner=self.runner)


if __name__ == "__main__":
    unittest.main()
