#!/usr/bin/env python3
"""Verify that two standby Node processes resume fenced MySQL state after SIGKILL."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time

from release import Lab, MYSQL, ROOT, TABLE, log, sha256, wait_for


DATABASES = {"admindb": "xdts_manager", "db-a": "workload", "db-b": "workload"}
NODES = ("a", "b")
GTID_SET = re.compile(r"[0-9A-Za-z_:,\- \t\r\n]+")
TARGET_TABLES = """
CREATE DATABASE xdts_meta;
CREATE TABLE xdts_meta.xdts_load_receipt (
    pipeline_id VARBINARY(128) NOT NULL,
    receipt_id VARBINARY(67) NOT NULL,
    skipped JSON NOT NULL,
    origin JSON NOT NULL,
    PRIMARY KEY (pipeline_id, receipt_id)
) ENGINE=InnoDB;
CREATE TABLE workload.apply_audit (
    sequence BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id BIGINT NOT NULL,
    operation CHAR(1) NOT NULL
) ENGINE=InnoDB;
CREATE TRIGGER workload.audit_insert AFTER INSERT ON workload.events
FOR EACH ROW INSERT INTO workload.apply_audit(event_id, operation) VALUES (NEW.id, 'I');
CREATE TRIGGER workload.audit_update AFTER UPDATE ON workload.events
FOR EACH ROW INSERT INTO workload.apply_audit(event_id, operation) VALUES (NEW.id, 'U');
"""


class StandbyLab(Lab):
    def setup(self):
        self.docker("network", "create", "--label", f"io.xdts.standby={self.name}", self.core)
        self.networks.append(self.core)
        mysql_env = self.directory / "mysql.env"
        self.secret_file(mysql_env, f"MYSQL_ROOT_PASSWORD={self.password}\nMYSQL_ROOT_HOST=%\n")
        setup = {
            "admindb": "CREATE DATABASE xdts_manager;\nCREATE DATABASE xdts_node_a;\nCREATE DATABASE xdts_node_b;\n",
            "db-a": TABLE,
            "db-b": TABLE + TARGET_TABLES,
        }
        for database, sql_text in setup.items():
            script = self.directory / f"{database}.sql"
            script.write_text(sql_text)
            args = ["--skip-log-bin", "--max-allowed-packet=128M"] if database == "admindb" else [
                "--server-id=" + ("701" if database == "db-a" else "702"), "--log-bin=mysql-bin", "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON", "--binlog-format=ROW", "--binlog-row-image=FULL", "--binlog-row-metadata=FULL",
            ]
            self.run(database, self.core, "--env-file", str(mysql_env), "-v",
                     f"{script}:/docker-entrypoint-initdb.d/setup.sql:ro", self.options.image,
                     "--innodb-buffer-pool-size=96M", *args)
        with ThreadPoolExecutor() as workers:
            list(workers.map(self.wait_database, DATABASES.items()))

        self.manager_config(key_file="credential.key")
        self.service("manager", "manager", "-p", "127.0.0.1::8080")
        self.wait_manager()
        self.login()
        if (self.directory / "manager/.xdts/manager/ca.key.xdts-key").exists():
            raise RuntimeError("Manager initialized the default key despite an explicit credentialKeyFile")
        self.report["cases"]["manager_explicit_key"] = True

        for node in NODES:
            identity = self.post("/api/nodes", {"name": node, "enabled": True, "listen": ":2088", "advertise": f"tls://{node}:2088"})
            self.nodes[node] = identity["id"]
            runtime = self.directory / f"{node}-primary"
            runtime.mkdir(mode=0o700)
            package = self.call(f'/api/nodes/{identity["id"]}/deployment', {})
            with tarfile.open(fileobj=io.BytesIO(package), mode="r:gz") as archive:
                archive.extractall(runtime, filter="data")
            self.create_key_file(runtime / "state.key")
            self.configure_node(runtime, shared_storage_dsn=f"root:{self.password}@tcp(admindb:3306)/xdts_node_{node}")
            self.service(f"{node}-primary", "node", alias=node)

        def online():
            running = self.docker("inspect", "--format", "{{.State.Running}}",
                                  *(self.container(f"{node}-primary") for node in NODES)).splitlines()
            if "false" in running:
                raise RuntimeError("A primary Node stopped before becoming ready")
            nodes = {item["name"]: item for item in self.snapshot()["nodes"] if item["status"] == "ONLINE"}
            return nodes if all(node in nodes for node in NODES) else False

        nodes = wait_for("the two enrolled primary Nodes", online, timeout=self.options.timeout)
        self.report["capabilities"] = {node: nodes[node]["system"]["capabilities"] for node in NODES}
        sources = {}
        for node in NODES:
            source = {"name": f"mysql-{node}", "host": f"db-{node}", "port": 3306, "node_id": self.nodes[node],
                      "username": "root", "password": self.password}
            if node == "b":
                source["properties"] = {"atomic_receipt_schema": "xdts_meta"}
            sources[node] = self.post("/api/sources", source)["id"]
        mapping = self.post("/api/mappings", {"name": "standby rows", "column_mode": "INCLUDE",
                             "source_table": {"schema": "workload", "name": "events"},
                             "target_table": {"schema": "workload", "name": "events"}})["id"]
        self.channels["ab"] = self.post("/api/channels", {"name": "standby", "status": "STOP", "sync_mode": "ROW",
                                                       "sync_consistency": "BASE"})["id"]
        pipeline = self.post("/api/pipelines", {"name": "standby", "channel_id": self.channels["ab"],
                             "source_id": sources["a"], "target_id": sources["b"], "mapping_ids": [mapping], "parameters": {
                                 "selector_mode": "BINLOG", "server_id": 4301, "parallelism": 4, "batch_size": 64,
                                 "load_batch_size": 64, "poll_interval_ms": 50, "retry_limit": 3,
                                 "conflict_policy": "UPSERT", "fullsync_mode": "segmented_replay"}})
        self.pipelines["ab"] = pipeline["id"]

    def service(self, replica, command, *options, alias=None):
        self.run(replica, self.core, "-v", f"{self.directory / replica}:/runtime",
                 "-v", f"{self.options.binary}:/xdts:ro", "-w", "/runtime", "--entrypoint", "/xdts",
                 *options, self.options.image, command, alias=alias)

    def owner_token(self, node):
        return self.db_sql("admindb", f"SELECT session FROM xdts_node_{node}.xdts_node_storage_owner WHERE id=1;")

    def start_standbys(self):
        tokens = {node: self.owner_token(node) for node in NODES}
        if not all(len(token) == 32 for token in tokens.values()):
            raise RuntimeError("Could not establish both primary ownership tokens")
        for node in NODES:
            primary = self.directory / f"{node}-primary"
            standby = self.directory / f"{node}-standby"
            standby.mkdir(mode=0o700)
            shutil.copytree(primary / "pki", standby / "pki")
            for name in ("node.yaml", "state.key"):
                shutil.copy2(primary / name, standby / name)
            self.service(f"{node}-standby", "node", alias=node)
        wait_for("standbys waiting for the ownership lock", lambda: all(
            "waiting for shared node storage" in self.logs(f"{node}-standby") for node in NODES), timeout=self.options.timeout)
        for node in NODES:
            if self.owner_token(node) != tokens[node] or "node starting" in self.logs(f"{node}-standby"):
                raise RuntimeError(f"{node} standby became active before the primary was interrupted")
        return tokens

    def check_progress(self, gtid):
        progress = self.positions().get(self.pipelines["ab"], {}).get("gtid", "")
        if not GTID_SET.fullmatch(progress):
            return False
        return self.sql("a", f"SELECT GTID_SUBSET('{gtid}', '{progress}');") == "1"

    @contextmanager
    def paused(self, role):
        self.docker("pause", self.container(role))
        try:
            yield
        finally:
            self.docker("unpause", self.container(role))

    def exercise(self):
        self.insert("a", 1, 64, "standby-seed", 64)
        self.full_sync("ab")
        self.change_channel("ab", "START")
        wait_for("source SELECT checkpoint", lambda: self.pipelines["ab"] in self.positions(), timeout=self.options.timeout)
        if not self.has_row("b", 64):
            raise RuntimeError("Initial full sync did not reach the primary target")
        self.report["mysql"] = {database: self.db_sql(database, "SELECT VERSION();") for database in DATABASES}
        self.report["shared_mysql_max_allowed_packet"] = int(self.db_sql("admindb", "SELECT @@max_allowed_packet;"))
        tokens = self.start_standbys()
        pipeline = self.pipelines["ab"]

        def queued():
            count = int(self.db_sql("admindb", f"""
                SELECT COUNT(*) FROM xdts_node_b.xdts_p2p_inbox
                WHERE queue LIKE '%{pipeline}%' AND encrypted AND LENGTH(body) > 0;
            """))
            return count if count >= 2 else False

        def promoted(node):
            if self.docker("inspect", "--format", "{{.State.Running}}", self.container(f"{node}-standby")) != "true":
                raise RuntimeError(f"{node} standby stopped before promotion")
            return self.owner_token(node) != tokens[node] and "node starting" in self.logs(f"{node}-standby")

        with self.paused("a-standby"):
            with self.paused("db-b"):
                self.insert("a", 101, 128, "takeover-pending", 64)
                pending = wait_for("both pending writes durable in the encrypted target inbox", queued, timeout=self.options.timeout)
                log(f"{pending} encrypted target inbox payloads persisted with target MySQL paused")
                begin = time.monotonic()
                self.docker("kill", "--signal", "KILL", *(self.container(f"{node}-primary") for node in NODES))
                for node in NODES:
                    primary = f"{node}-primary"
                    self.docker("rm", "-v", self.container(primary))
                    self.containers.remove(self.container(primary))
                    shutil.rmtree(self.directory / primary)
                wait_for("target standby promoted without the primary directories", lambda: promoted("b"), timeout=self.options.timeout)

            wait_for("target standby applying persisted rows while the source standby is paused",
                     lambda: self.sql("b", "SELECT COUNT(*) FROM workload.events WHERE id BETWEEN 101 AND 228;") == "128",
                     timeout=self.options.timeout)
            if self.owner_token("a") != tokens["a"]:
                raise RuntimeError("Source standby acquired ownership while it was paused")
            log("Target standby applied all 128 outstanding rows while the source standby was paused")
            self.insert("a", 301, 64, "takeover-offline", 64)

        wait_for("source standby promoted without the primary directories", lambda: promoted("a"), timeout=self.options.timeout)
        self.insert("a", 401, 64, "takeover-live", 64)
        final = self.sql("a", "SELECT @@GLOBAL.gtid_executed;")
        if not GTID_SET.fullmatch(final):
            raise RuntimeError("Fixture source returned an unexpected GTID set")
        wait_for("writes made during and after source failover and their checkpoint",
                 lambda: self.has_row("b", 364) and self.has_row("b", 464) and self.check_progress(final),
                 timeout=self.options.timeout)

        source_hash, target_hash = (self.stream_digest(node) for node in NODES)
        if source_hash != target_hash:
            raise RuntimeError("Source and promoted target projections differ")
        audit = self.sql("b", "SELECT COUNT(*), COUNT(DISTINCT event_id), SUM(operation <> 'I') FROM workload.apply_audit;")
        if audit != "320\t320\t0":
            raise RuntimeError(f"Expected exactly one INSERT for each of 320 rows, got {audit}")
        receipts = int(self.sql("b", f"SELECT COUNT(*) FROM xdts_meta.xdts_load_receipt WHERE pipeline_id='{pipeline}';"))
        if receipts == 0:
            raise RuntimeError("Target never produced atomic receipts")
        for node in NODES:
            if (self.directory / f"{node}-standby" / "data").exists():
                raise RuntimeError(f"{node} standby used local runtime storage")
        self.report["cases"]["standby_failover"] = {"primaries_sigkill": 2, "primary_directories_removed": 2,
            "standbys_promoted": 2, "encrypted_target_inbox_payloads_at_kill": pending, "rows": 320,
            "rows_replayed_while_source_standby_paused": 128, "rows_committed_while_source_standby_paused": 64,
            "target_insert_audits": 320, "duplicate_target_writes": 0, "mysql_receipts": receipts,
            "source_and_target_sha256": source_hash, "checkpoint_gtid": final, "recovery_seconds": round(time.monotonic() - begin, 3)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "bin" / "xdts")
    parser.add_argument("--image", default=MYSQL)
    parser.add_argument("--timeout", type=int, default=150)
    parser.add_argument("--report", type=Path, required=True)
    options = parser.parse_args()
    options.binary = options.binary.resolve()
    if not options.binary.is_file() or not os.access(options.binary, os.X_OK) or options.timeout < 1:
        parser.error("A Linux XDTS executable and a positive timeout are required")
    with tempfile.TemporaryDirectory(prefix="xdts-standby-") as directory:
        lab = StandbyLab(directory, options)
        log(f"Docker standby drill in {lab.name}")
        success = False
        try:
            lab.report["binary_sha256"] = sha256(options.binary)
            lab.setup()
            lab.exercise()
            success = True
        except Exception as error:
            print(lab.redact(error), file=sys.stderr)
            for node in NODES:
                for replica in ("primary", "standby"):
                    role = f"{node}-{replica}"
                    if lab.container(role) in lab.containers:
                        try:
                            log(f"{role} diagnostics:\n{lab.logs(role, '--tail', '25')}")
                        except (subprocess.SubprocessError, OSError):
                            pass
        finally:
            lab.cleanup(success)
        if not success:
            return 1
        options.report.parent.mkdir(parents=True, exist_ok=True)
        options.report.write_text(json.dumps(lab.report, indent=2) + "\n")
        log(f"Passed Docker standby drill: {options.report}")
        return 0


if __name__ == "__main__":
    sys.exit(main())
