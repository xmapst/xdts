#!/usr/bin/env python3
"""Run the XDTS release matrix on isolated local Docker networks."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.cookiejar
import io
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request


ROOT = Path(__file__).resolve().parents[2]
EDGES = ("ab", "ba", "bc", "ad")
ROLES = "abcd"
API = "/apis/api.mysql.xdts.io/v1alpha1"
MYSQL = "mysql:8.4"
TABLE = """CREATE DATABASE workload;
CREATE TABLE workload.events (
    id BIGINT NOT NULL PRIMARY KEY,
    payload VARBINARY(192) NOT NULL,
    rev INT NOT NULL,
    amount DECIMAL(30,6) NOT NULL,
    document JSON NOT NULL
) ENGINE=InnoDB;
"""
ATOMIC_RECEIPTS = """CREATE DATABASE xdts_meta;
CREATE TABLE xdts_meta.xdts_load_receipt (
    pipeline_id VARBINARY(128) NOT NULL,
    receipt_id VARBINARY(67) NOT NULL,
    skipped JSON NOT NULL,
    origin JSON NOT NULL,
    PRIMARY KEY (pipeline_id, receipt_id)
) ENGINE=InnoDB;
"""
PROJECTION = """SELECT id,HEX(payload),rev,amount,JSON_UNQUOTE(JSON_EXTRACT(document,'$.tag')),
JSON_EXTRACT(document,'$.bucket') FROM workload.events ORDER BY id;"""


def log(message):
    print(time.strftime("%H:%M:%S"), message, flush=True)


def wait_for(description, predicate, *, timeout, interval=1):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (urllib.error.URLError, subprocess.CalledProcessError, ConnectionError, TimeoutError) as error:
            last = str(error)
        time.sleep(interval)
    raise RuntimeError(f"Timed out waiting for {description}; last retry error: {last}")


def sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


class Lab:
    def __init__(self, directory, options):
        self.directory = Path(directory)
        self.name = self.directory.name
        self.core = f"{self.name}-core"
        self.edge = f"{self.name}-edge"
        self.options = options
        self.containers = []
        self.networks = []
        self.password = secrets.token_hex(24)
        self.admin = secrets.token_hex(24)
        self.reader = self.api_client()
        self.base = ""
        self.nodes = {}
        self.pipelines = {}
        self.channels = {}
        self.report = {"cases": {}}

    def redact(self, message):
        return str(message).replace(self.password, "[redacted]").replace(self.admin, "[redacted]")

    def docker(self, *args, input=None, timeout=120):
        result = subprocess.run(["docker", *args], capture_output=True, text=True, input=input, timeout=timeout)
        if result.returncode:
            raise subprocess.CalledProcessError(result.returncode, ("docker", *args[:2]),
                                                stderr=self.redact(result.stderr))
        return result.stdout.strip()

    def logs(self, role, *args):
        result = subprocess.run(["docker", "logs", *args, self.container(role)], stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, check=True, timeout=60)
        return self.redact(result.stdout)

    def container(self, role):
        return f"{self.name}-{role}"

    def run(self, role, network, *args, alias=None):
        name = self.container(role)
        self.containers.append(name)
        self.docker("run", "-d", "--name", name, "--label", f"io.xdts.release={self.name}",
                    "--network", network, "--network-alias", alias or role, *args)

    def secret_file(self, path, body):
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
            file.write(body)

    def create_key_file(self, path):
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
            file.write(secrets.token_bytes(32))

    def manager_config(self, *, key_file=None):
        runtime = self.directory / "manager"
        runtime.mkdir(mode=0o700)
        dsn = f"root:{self.password}@tcp(admindb:3306)/xdts_manager"
        config = f"""apiVersion: core.mysql.xdts.io/v1alpha1
kind: ManagerConfiguration
spec:
  p2p:
    listen: ":2088"
    advertise: tls://manager:2088
  log:
    level: debug
  manager:
    listen: ":8080"
    adminUsername: admin
    adminPassword: {json.dumps(self.admin)}
    schemaDSN: {json.dumps(dsn)}
"""
        if key_file:
            self.create_key_file(runtime / key_file)
            config += f"    credentialKeyFile: {json.dumps(key_file)}\n"
        self.secret_file(runtime / "manager.yaml", config)

    def configure_node(self, runtime, *, shared_storage_dsn=None):
        path = runtime / "node.yaml"
        # The deployment archive already contains enrollment, network settings and the SQLite path.
        lines = path.read_text().splitlines(keepends=True)
        spec = lines.index("spec:\n") + 1
        first_setting = lines[spec]
        indent = " " * (len(first_setting) - len(first_setting.lstrip()))
        lines.insert(spec, f"{indent}log: {{level: debug}}\n")
        if shared_storage_dsn:
            storage = next(index + 1 for index, line in enumerate(lines) if line.strip() == "storage:")
            first_storage_setting = lines[storage]
            indent = " " * (len(first_storage_setting) - len(first_storage_setting.lstrip()))
            lines[storage:storage] = [f"{indent}mysqlDSN: {json.dumps(shared_storage_dsn)}\n",
                                      f"{indent}keyFile: state.key\n"]
        path.write_text("".join(lines))

    def setup(self):
        for network in (self.core, self.edge):
            self.docker("network", "create", "--label", f"io.xdts.release={self.name}", network)
            self.networks.append(network)
        mysql_env = self.directory / "mysql.env"
        self.secret_file(mysql_env, f"MYSQL_ROOT_PASSWORD={self.password}\nMYSQL_ROOT_HOST=%\n")
        ready = {"admindb": "xdts_manager"}
        for index, role in enumerate((*ROLES, "admindb"), start=1):
            is_business = role in ROLES
            db = "db-" + role if is_business else role
            sql = self.directory / (db + ".sql")
            schema = TABLE if is_business else "CREATE DATABASE xdts_manager;\n"
            sql.write_text(schema + ATOMIC_RECEIPTS if role == "d" else schema)
            image = self.options.images[role] if is_business else self.options.runtime_image
            server = [f"--server-id={700 + index}", "--log-bin=mysql-bin", "--gtid-mode=ON",
                      "--enforce-gtid-consistency=ON", "--binlog-format=ROW", "--binlog-row-image=FULL",
                      "--binlog-row-metadata=FULL", "--binlog-transaction-compression=OFF"] if is_business else ["--skip-log-bin"]
            self.run(db, self.edge if role == "d" else self.core, "--env-file", str(mysql_env),
                     "-v", f"{sql}:/docker-entrypoint-initdb.d/setup.sql:ro", image, *server,
                     "--innodb-buffer-pool-size=96M")
            if is_business:
                ready[db] = "workload"
        with ThreadPoolExecutor() as pool:
            list(pool.map(self.wait_database, ready.items()))

        self.manager_config()
        self.peer("manager", self.options.binary)
        self.wait_manager()
        self.login()

        for role in (*ROLES, "relay"):
            node = self.post("/api/nodes", {"name": role, "enabled": True,
                                              "listen": ":2088", "advertise": f"tls://{role}:2088"})
            self.nodes[role] = node["id"]
            runtime = self.directory / role
            runtime.mkdir(mode=0o700)
            route = f'/api/nodes/{node["id"]}/deployment'
            package = self.call(route, {})
            with tarfile.open(fileobj=io.BytesIO(package), mode="r:gz") as archive:
                archive.extractall(runtime, filter="data")
            self.configure_node(runtime)
            binary = self.options.legacy_binary if role == self.options.legacy_node else self.options.binary
            self.peer(role, binary or self.options.binary)

        def online():
            nodes = {node["name"]: node for node in self.snapshot()["nodes"] if node["status"] == "ONLINE"}
            return nodes if all(role in nodes for role in (*ROLES, "relay")) else False

        nodes = wait_for("all Nodes and Relay online", online, timeout=120)
        capabilities = {role: nodes[role].get("system", {}).get("capabilities", []) for role in ROLES}
        observed = {role: "target-ordered-setl" in values for role, values in capabilities.items()}
        if not self.options.legacy_binary and not all(observed.values()):
            raise RuntimeError(f"Current Nodes lack target-ordered capability: {observed}")
        if self.options.legacy_binary and (observed[self.options.legacy_node] or not all(
                capable for role, capable in observed.items() if role != self.options.legacy_node)):
            raise RuntimeError(f"Expected one older Node without target-ordered capability: {observed}")
        self.report["capabilities"] = capabilities
        self.report["mysql"] = {role: {"version": self.sql(role, "SELECT VERSION();"),
                                        "image": self.docker("inspect", "--format", "{{.Image}}", self.container("db-" + role))}
                                for role in ROLES}
        log(f"Nodes online with target ordering {observed}")

        sources = {}
        for role in ROLES:
            source = {"name": f"MySQL {role}", "host": f"db-{role}", "port": 3306,
                      "node_id": self.nodes[role], "username": "root", "password": self.password}
            if role == "d":
                source["properties"] = {"atomic_receipt_schema": "xdts_meta"}
            sources[role] = self.post("/api/sources", source)["id"]
        mapping = self.post("/api/mappings", {"name": "release rows", "column_mode": "INCLUDE",
                             "source_table": {"schema": "workload", "name": "events"},
                             "target_table": {"schema": "workload", "name": "events"}})["id"]
        for index, edge in enumerate(EDGES, start=1):
            source, target = edge
            channel = self.post("/api/channels", {"name": edge, "status": "STOP", "sync_mode": "ROW", "sync_consistency": "BASE"})["id"]
            self.channels[edge] = channel
            pipeline = self.post("/api/pipelines", {"name": edge, "channel_id": channel, "source_id": sources[source],
                                  "target_id": sources[target], "mapping_ids": [mapping], "parameters": {
                                      "selector_mode": "BINLOG", "server_id": 4300 + index, "parallelism": 4,
                                      "batch_size": 500, "load_batch_size": 200, "poll_interval_ms": 100,
                                      "retry_limit": 3, "conflict_policy": "UPSERT", "fullsync_mode":
                                      "consistent_snapshot" if edge == "ad" else "segmented_replay"}})
            self.pipelines[edge] = pipeline["id"]

    def peer(self, role, binary):
        command = role if role in {"manager", "relay"} else "node"
        ports = ("-p", "127.0.0.1::8080") if role == "manager" else ()
        self.run(role, self.edge if role == "d" else self.core,
                 "-v", f"{self.directory / role}:/runtime", "-v", f"{binary}:/xdts:ro",
                 "-w", "/runtime", "--entrypoint", "/xdts", *ports, self.options.runtime_image, command)
        if role in {"manager", "relay"}:
            self.docker("network", "connect", "--alias", role, self.edge, self.container(role))

    def wait_database(self, item):
        database, schema = item
        statement = f"SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='{schema}';"
        wait_for(f"{database} initialization", lambda: self.db_sql(database, statement) == "1", timeout=150)

    def mysql_command(self, database):
        return ["docker", "exec", "-i", self.container(database), "sh", "-c",
                'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --host=127.0.0.1 --user=root --batch --raw --skip-column-names']

    def db_sql(self, database, statement):
        return self.docker(*self.mysql_command(database)[1:], input=statement, timeout=180)

    def sql(self, role, statement):
        return self.db_sql("db-" + role, statement)

    @staticmethod
    def api_client():
        return urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def call(self, route, payload=None, *, allowed=(), revision=None):
        data = None if payload is None else json.dumps(payload).encode()
        headers = {"Content-Type": "application/json", "X-XDTS-Request": "1"}
        if revision is not None:
            headers["X-XDTS-Revision"] = str(revision)
        request = urllib.request.Request(self.base + route, data, headers)
        try:
            with self.reader.open(request, timeout=20) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            with error:
                if error.code in allowed:
                    return error.code
                body = self.redact(error.read().decode(errors="replace"))
            raise RuntimeError(f"{route} returned HTTP {error.code}: {body}") from None

    def post(self, route, payload=None):
        return json.loads(self.call(route, payload or {}))

    def snapshot(self):
        return self.post("/api/snapshot", {"compact": True})

    def wait_manager(self):
        address = self.docker("port", self.container("manager"), "8080/tcp").splitlines()[0]
        self.base = "http://127.0.0.1:" + address.rsplit(":", 1)[1]
        wait_for("Manager readiness", lambda: self.call("/readyz", allowed=(503,)) != 503, timeout=120)

    def login(self):
        self.post("/api/login", {"username": "admin", "password": self.admin})

    def change_channel(self, edge, status):
        return self.post(f"/api/channels/{self.channels[edge]}/state", {"status": status})

    def positions(self):
        states = self.snapshot()["statuses"]
        return {state["pipeline_id"]: state["position"] for state in states
                if state["stage"] == "SELECT" and state.get("position")}

    def full_sync(self, edge):
        spec = {"nodeID": self.nodes[edge[0]], "pipelineID": self.pipelines[edge], "action": "full-sync"}
        caps = self.report["capabilities"][edge[0]]
        if "bounded-full-sync" in caps:
            spec["fullSyncCompletion"] = "START_INCREMENTAL" if edge == "ad" else "KEEP_PAUSED"
        command = wait_for(f"{edge} stopped configuration", lambda: self.start_full_sync(spec), timeout=120)
        identifier = command["id"]
        if edge == "ad" and "consistent-snapshot-resume" in caps:
            runtime = next((item for item in self.snapshot().get("commands", []) if item["id"] == identifier), {})
            if runtime.get("snapshot_resume") is not True:
                raise RuntimeError("The A → D consistent snapshot command did not negotiate snapshot resume")
            self.report["cases"]["consistent_snapshot_resume_negotiated"] = True
            log("A → D consistent snapshot negotiated resumable staging with atomic target receipts")

        def completed():
            status = self.post(f"{API}/commands/{identifier}/get")["status"]
            if status["phase"] == "FAILED" or status["phase"].startswith("CANCEL"):
                raise RuntimeError(f"Full sync {edge} failed: {self.redact(status)}")
            return status if status["phase"] == "SUCCEEDED" else False

        result = wait_for(f"{edge} full sync", completed, timeout=self.options.timeout, interval=2)
        log(f"Full sync {edge} completed")
        return result

    def start_full_sync(self, spec):
        result = self.call(f"{API}/commands/create", {"apiVersion": "api.mysql.xdts.io/v1alpha1", "kind": "Command", "spec": spec},
                           allowed=(409,))
        return False if result == 409 else json.loads(result)

    def insert(self, role, low, count, tag, transaction_size):
        statements = [f"SET SESSION cte_max_recursion_depth={transaction_size + 1};"]
        for first in range(low, low + count, transaction_size):
            last = min(first + transaction_size, low + count) - 1
            statements.append(f"""INSERT INTO workload.events(id,payload,rev,amount,document)
WITH RECURSIVE seq(n) AS (SELECT {first} UNION ALL SELECT n+1 FROM seq WHERE n<{last})
SELECT n,CONCAT('{tag}:',n,UNHEX('00FF')),MOD(n,97),CAST(n AS DECIMAL(30,6))/1000000,
JSON_OBJECT('tag','{tag}','bucket',MOD(n,19)) FROM seq;""")
        # mysql runs in autocommit mode. Each INSERT is a separate transaction.
        self.sql(role, "\n".join(statements))

    def stream_digest(self, role):
        # Buffer the output on disk so a failed MySQL process cannot deadlock
        # the pipe and the million-row digest stays bounded in process memory.
        with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
            process = subprocess.run(self.mysql_command("db-" + role), input=PROJECTION.encode(), stdout=output,
                                     stderr=errors, timeout=self.options.timeout)
            if process.returncode:
                errors.seek(0)
                raise RuntimeError(self.redact(errors.read().decode(errors="replace")))
            output.seek(0)
            return hashlib.file_digest(output, "sha256").hexdigest()

    def verify(self, label, spans, updates=None):
        updates = updates or {}
        count = sum(size for _, size, _ in spans) - sum(value is None for value in updates.values())
        expected = hashlib.sha256()
        for low, size, tag in sorted(spans):
            for key in range(low, low + size):
                if key not in updates:
                    payload, revision = f"{tag}:{key}".encode() + b"\x00\xff", key % 97
                elif updates[key] is None:
                    continue
                else:
                    payload, revision = updates[key]
                row = f"{key}\t{payload.hex().upper()}\t{revision}\t{key // 1000000}.{key % 1000000:06d}\t{tag}\t{key % 19}\n"
                expected.update(row.encode())
        next_report = time.monotonic() + 60
        with ThreadPoolExecutor(max_workers=4) as pool:
            def counts():
                nonlocal next_report
                current = list(pool.map(lambda role: int(self.sql(role, "SELECT COUNT(*) FROM workload.events;")), ROLES))
                if all(rows == count for rows in current):
                    return current
                if time.monotonic() >= next_report:
                    progress = ", ".join(f"{role.upper()} {rows:,}" for role, rows in zip(ROLES, current))
                    log(f"{label}: waiting for {count:,} rows per database ({progress})")
                    next_report = time.monotonic() + 60
                return False

            wait_for(label, counts, timeout=self.options.timeout, interval=3)
            results = dict(zip(ROLES, pool.map(self.stream_digest, ROLES)))
        digest = expected.hexdigest()
        if any(value != digest for value in results.values()):
            raise RuntimeError(f"{label}: expected digest {digest}, got {results}")
        self.report["cases"][label] = {"rows_per_mysql": count, "sha256": digest}
        log(f"{label}: {count:,} rows match independently calculated SHA-256 on all four MySQL servers")

    def change_relay_policy(self, role, policy, relays):
        node_id = self.nodes[role]
        snapshot = self.snapshot()
        node = next(node for node in snapshot["nodes"] if node["id"] == node_id)
        update = {key: node[key] for key in ("name", "enabled", "listen", "advertise")}
        update.update(relay_policy=policy, relays=relays)
        self.call(f"/api/nodes/{node_id}/update", update, revision=snapshot["revision"])

    def has_route(self, first, second, via=""):
        response = self.post("/api/transport")
        a, b = self.nodes[first], self.nodes[second]
        links = {(report["node_id"], link["peer_id"]) for report in response.get("node_reports", [])
                 for link in report.get("links", []) if link.get("via", "") == via}
        return {(a, b), (b, a)} <= links

    def verify_order(self):
        actual = {}
        capabilities = self.report["capabilities"]
        for edge in EDGES:
            expected = all("target-ordered-setl" in capabilities[role] for role in edge)
            per_claim = {}
            for line in self.logs(edge[1]).splitlines():
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if (event.get("pipeline_id"), event.get("stage"), event.get("outcome")) != (
                        self.pipelines[edge], "load", "completed") or not event.get("input_events"):
                    continue
                sequence = event.get("window_sequence", 0)
                per_claim.setdefault((event.get("generation"), event.get("leadership")), []).append(sequence)
            count = sum(len(values) for values in per_claim.values())
            ordered = sum(seq > 0 for values in per_claim.values() for seq in values)
            if not count or bool(ordered) != expected or any(values != sorted(values) for values in per_claim.values()):
                raise RuntimeError(f"Unexpected Load sequencing on {edge}: {per_claim}")
            actual[edge] = {"batches": count, "sequenced": ordered}
        self.report["cases"]["load_order"] = actual

    def browser(self):
        if self.options.skip_browser:
            self.report["cases"]["console"] = "skipped"
            return
        script = Path(__file__).with_name("console.cjs")
        subprocess.run(["node", str(script), self.options.playwright_module], check=True,
                       input=json.dumps({"url": self.base, "password": self.admin}), text=True, timeout=120)
        self.report["cases"]["console"] = (
            "login, first-run guide, read-only navigation, keyboard navigation, 21 pages and Device ID/GTID dialogs "
            "at desktop and narrow widths, four-pipeline views, full-sync and Relay pages, logout"
        )

    def exercise(self):
        full_rows = self.options.full_rows
        spans = [(1, full_rows, "a-full"), (1_000_001, full_rows, "b-full")]
        for role, (low, count, tag) in zip("ab", spans):
            self.insert(role, low, count, tag, self.options.transaction_rows)
        scans = {edge: self.full_sync(edge) for edge in EDGES}
        self.report["cases"]["full_sync_commands"] = {edge: value.get("fullSync", {}) for edge, value in scans.items()}
        self.verify("full_sync", spans)
        if self.report["cases"].get("consistent_snapshot_resume_negotiated"):
            receipts = int(self.sql("d", "SELECT COUNT(*) FROM xdts_meta.xdts_load_receipt;"))
            if not receipts:
                raise RuntimeError("The A → D consistent snapshot left no atomic target receipts")
            self.report["cases"]["consistent_snapshot_target_receipts"] = receipts
        self.browser()
        for edge in EDGES:
            if edge != "ad":
                self.change_channel(edge, "START")
        wait_for("automatic incremental start on a→d", lambda: any(
            channel["id"] == self.channels["ad"] and channel["status"] == "START" for channel in self.snapshot()["channels"]), timeout=90)
        pipelines = set(self.pipelines.values())
        wait_for("four SELECT checkpoints", lambda: pipelines.issubset(self.positions()), timeout=120)

        relay_probe = (3_000_001, 1, "relay-before")
        self.insert("a", *relay_probe, 1)
        spans.append(relay_probe)
        relay_id = self.nodes["relay"]
        wait_for("dedicated Relay reported by A and D", lambda: self.has_route("a", "d", relay_id), timeout=90)
        wait_for("first dedicated-relayed write", lambda: self.has_row("d", relay_probe[0]), timeout=60)
        wait_for("direct A and B route", lambda: self.has_route("a", "b"), timeout=90)
        self.change_relay_policy("a", "required", [relay_id])
        wait_for("retirement of the direct A and B route", lambda: not self.has_route("a", "b"), timeout=90)
        required_probe = (3_000_006, 1, "relay-required")
        self.insert("a", *required_probe, 1)
        spans.append(required_probe)
        wait_for("explicit Relay replacing the direct A and B route",
                 lambda: self.has_route("a", "b", relay_id) and self.has_row("b", required_probe[0]), timeout=90)
        self.docker("stop", "-t", "5", self.container("relay"))
        recovery_probe = (3_000_002, 1, "relay-after")
        reverse_probe = (3_000_005, 1, "relay-reverse")
        self.insert("a", *recovery_probe, 1)
        self.insert("b", *reverse_probe, 1)
        wait_for("B to C replicating while Relay is stopped", lambda: self.has_row("c", reverse_probe[0]), timeout=60)
        if self.has_row("b", recovery_probe[0]) or self.has_row("a", reverse_probe[0]):
            raise RuntimeError("A and B bypassed the required Relay")
        self.docker("start", self.container("relay"))
        spans.extend((recovery_probe, reverse_probe))
        wait_for("Relay online after restart", lambda: any(node["id"] == relay_id and node["status"] == "ONLINE"
                                                         for node in self.snapshot()["nodes"]), timeout=90)
        wait_for("relayed writes across restart", lambda: self.has_row("b", recovery_probe[0]) and
                 self.has_row("d", recovery_probe[0]) and self.has_row("a", reverse_probe[0]), timeout=90)
        self.change_relay_policy("a", "auto", [])
        self.report["cases"]["relay_restart"] = True
        self.report["cases"]["required_relay_live_update"] = True
        log("Live required Relay selection, bidirectional delivery and recovery verified")

        self.docker("stop", "-t", "8", self.container("manager"))
        manager_probe = (3_000_003, 1, "manager-stopped")
        self.insert("a", *manager_probe, 1)
        spans.append(manager_probe)
        wait_for("replication while Manager is stopped", lambda: self.has_row("b", manager_probe[0]), timeout=90)
        self.docker("start", self.container("manager"))
        self.wait_manager()
        self.login()
        self.report["cases"]["manager_restart"] = True
        log("Replication while Manager was stopped and API recovery verified")

        self.docker("kill", self.container("d"))
        node_probe = (3_000_004, 1, "target-stopped")
        self.insert("a", *node_probe, 1)
        self.docker("start", self.container("d"))
        spans.append(node_probe)
        wait_for("target Node restart and pending row", lambda: self.has_row("d", node_probe[0]), timeout=120)
        self.report["cases"]["target_node_restart"] = True
        log("Pending copy across target Node SIGKILL verified")

        count = self.options.incremental_rows
        incremental = [(10_000_001, count // 2, "a-incr"), (20_000_001, count - count // 2, "b-incr")]
        began = time.monotonic()
        with ThreadPoolExecutor(max_workers=2) as pool:
            writes = [pool.submit(self.insert, role, *span, self.options.transaction_rows)
                      for role, span in zip("ab", incremental)]
            for future in writes:
                future.result()
        spans.extend(incremental)
        self.sql("a", "UPDATE workload.events SET payload='modified',rev=903 WHERE id=1; DELETE FROM workload.events WHERE id=2;")
        self.verify("incremental", spans, {1: (b"modified", 903), 2: None})
        self.report["incremental_elapsed_seconds"] = round(time.monotonic() - began, 3)
        self.verify_order()

    def has_row(self, role, key):
        return self.sql(role, f"SELECT COUNT(*) FROM workload.events WHERE id={key};") == "1"

    def cleanup(self, success):
        errors = []
        if not success:
            for role in ("manager", "relay", *ROLES):
                if self.container(role) in self.containers:
                    try:
                        log(f"{role} diagnostics:\n{self.logs(role, '--tail', '20')}")
                    except (subprocess.SubprocessError, OSError):
                        pass
        for container in reversed(self.containers):
            try:
                self.docker("rm", "-fv", container, timeout=45)
            except subprocess.CalledProcessError as error:
                if "No such container" not in error.stderr:
                    errors.append(error.stderr)
        for network in reversed(self.networks):
            try:
                self.docker("network", "rm", network, timeout=45)
            except subprocess.CalledProcessError as error:
                errors.append(error.stderr)
        if errors:
            raise RuntimeError("Docker cleanup failed: " + "; ".join(errors))


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "bin" / "xdts")
    parser.add_argument("--legacy-binary", type=Path, help="compatible Linux binary from before target-ordered SETL")
    parser.add_argument("--legacy-node", choices=("b", "c"), default="b")
    parser.add_argument("--quick", action="store_true", help="use small row counts for a smoke run")
    parser.add_argument("--full-rows", type=int, help="initial rows per writer; full release default 10000")
    parser.add_argument("--incremental-rows", type=int, help="total incremental inserts; full release default one million")
    parser.add_argument("--transaction-rows", type=int, default=2000)
    parser.add_argument("--timeout", type=int, default=2100, help="maximum seconds per data convergence stage")
    parser.add_argument("--runtime-image", default=MYSQL)
    parser.add_argument("--mysql-image", action="append", default=[], metavar="NODE=IMAGE", help="override a/b/c/d MySQL image")
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--skip-browser", action="store_true", help="explicitly omit the Chromium checks")
    parser.add_argument("--playwright-module", default="playwright", help="Node module name or installed absolute path")
    options = parser.parse_args()
    options.binary = options.binary.resolve()
    if options.legacy_binary:
        options.legacy_binary = options.legacy_binary.resolve()
    for binary in (options.binary, options.legacy_binary):
        if binary and (not binary.is_file() or not os.access(binary, os.X_OK)):
            parser.error(f"executable Linux binary unavailable at {binary}")
    options.full_rows = (80 if options.quick else 10_000) if options.full_rows is None else options.full_rows
    options.incremental_rows = (180 if options.quick else 1_000_000) if options.incremental_rows is None else options.incremental_rows
    if not 2 <= options.full_rows < 1_000_000 or not 2 <= options.incremental_rows < 10_000_000 or options.transaction_rows < 1 or options.timeout < 1:
        parser.error("invalid row counts, transaction size, or timeout")
    options.images = dict(a="mysql:8.0", b="mysql:9.7.4", c=MYSQL, d="mysql:8.0")
    for setting in options.mysql_image:
        role, _, image = setting.partition("=")
        if role not in options.images or not image:
            parser.error("--mysql-image requires a/b/c/d=IMAGE")
        options.images[role] = image
    return options


def main():
    options = arguments()
    with tempfile.TemporaryDirectory(prefix="xdts-release-") as directory:
        # Freeze the release under test even if the repository is rebuilt.
        options.binary = Path(shutil.copy2(options.binary, Path(directory) / "current-xdts"))
        if options.legacy_binary:
            options.legacy_binary = Path(shutil.copy2(options.legacy_binary, Path(directory) / "legacy-xdts"))
        lab = Lab(directory, options)
        lab.report.update(binary_sha256=sha256(options.binary), legacy_node=options.legacy_node if options.legacy_binary else None,
                          legacy_binary_sha256=sha256(options.legacy_binary) if options.legacy_binary else None,
                          full_rows_per_writer=options.full_rows, incremental_inserts=options.incremental_rows)
        log(f"Docker lab {lab.name} and release binary SHA-256 {lab.report['binary_sha256']}")
        success = False
        try:
            lab.setup()
            lab.exercise()
            success = True
        except Exception as error:
            print(lab.redact(error), file=sys.stderr)
        finally:
            lab.cleanup(success)
        if not success:
            return 1
        options.report.parent.mkdir(parents=True, exist_ok=True)
        options.report.write_text(json.dumps(lab.report, indent=2, ensure_ascii=False) + "\n")
        log(f"Passed Docker release matrix: {options.report}")
        return 0


if __name__ == "__main__":
    sys.exit(main())
