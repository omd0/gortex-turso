#!/usr/bin/env python3
"""Exercise one real daemon and one MCP connection across two SQLite stores."""

import json
import os
import pathlib
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time


def git(root, *args):
    subprocess.run(["git", "-C", str(root), *args], check=True, stdout=subprocess.DEVNULL)


def repo(base, name, symbol, padding=0):
    root = base / name
    root.mkdir()
    git(root, "init", "-q")
    (root / "main.go").write_text(f"package main\n\nfunc {symbol}() {{}}\n")
    for i in range(padding):
        (root / f"extra{i}.txt").write_text(f"fixture {i}\n")
    git(root, "add", ".")
    git(root, "-c", "user.name=Smoke", "-c", "user.email=smoke@example.test",
        "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
    return root


def sql_names(path):
    with sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True) as conn:
        assert conn.execute("PRAGMA quick_check(nodes)").fetchone() == ("ok",)
        return {row[0] for row in conn.execute("SELECT DISTINCT name FROM nodes")}


def query_both(sockpath, small, big, small_symbol="MainFixture", big_symbol="BigFixture"):
    with socket.socket(socket.AF_UNIX) as conn:
        conn.settimeout(10)
        conn.connect(str(sockpath))
        with conn.makefile("rwb") as stream:
            def send(obj):
                stream.write(json.dumps(obj).encode() + b"\n")
                stream.flush()

            def response(id):
                while True:
                    frame = json.loads(stream.readline())
                    if frame.get("id") == id:
                        return frame

            send({"version": 1, "mode": "mcp", "cwd": str(small), "client": "smoke", "role": "operator"})
            assert json.loads(stream.readline())["ok"]
            send({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
                "protocolVersion": "2024-11-05", "capabilities": {},
                "clientInfo": {"name": "smoke", "version": "1"}}})
            assert "result" in response(1)
            send({"jsonrpc": "2.0", "method": "notifications/initialized"})
            for id, path, symbol in [(2, small, small_symbol), (3, big, big_symbol), (4, small, small_symbol)]:
                send({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {
                    "name": "search", "arguments": {"operation": "symbols", "query": symbol},
                    "_meta": {"cwd": str(path)}}})
                result = response(id)
                assert "error" not in result and not result["result"].get("isError"), result
                assert symbol in json.dumps(result["result"]), result


def ready(binary, env):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        result = subprocess.run([binary, "daemon", "status", "--format", "json"], env=env,
                                capture_output=True, text=True, timeout=8)
        if result.returncode == 0:
            status = json.loads(result.stdout)
            if status["ready"] and len(status["tracked_repos"]) == 2 and all(
                not r.get("unloaded") for r in status["tracked_repos"]
            ):
                return status
        time.sleep(0.25)
    raise AssertionError("both repositories did not become ready")


def smoke(binary):
    with tempfile.TemporaryDirectory(prefix="gx-stores-") as temp:
        base = pathlib.Path(temp)
        small, big = repo(base, "small", "MainFixture"), repo(base, "big", "BigFixture", 2)
        conf = base / "config" / "gortex"
        conf.mkdir(parents=True)
        (conf / "config.yaml").write_text(f"repos:\n  - path: {small}\n  - path: {big}\n")
        env = dict(os.environ, XDG_CONFIG_HOME=str(conf.parent), XDG_CACHE_HOME=str(base / "cache"),
                   XDG_DATA_HOME=str(base / "data"), GORTEX_DAEMON_SOCKET=str(base / "daemon.sock"),
                   GORTEX_DAEMON_PIDFILE=str(base / "daemon.pid"), GORTEX_SHARED_STORE_MAX_TRACKED_FILES="2")
        main_db = base / "data" / "gortex" / "store" / "store.sqlite"
        big_db = big / ".gortex" / "isolated-store" / "store.sqlite"
        for boot in range(2):
            with (base / "daemon.log").open("w+") as log:
                proc = subprocess.Popen([binary, "--no-progress", "daemon", "start", "--embeddings=false"],
                                        env=env, cwd=base, stdout=log, stderr=log)
                try:
                    status = ready(binary, env)
                    assert status["pid"] == proc.pid, status
                    query_both(base / "daemon.sock", small, big)
                    main_names, big_names = sql_names(main_db), sql_names(big_db)
                    assert "MainFixture" in main_names and "BigFixture" not in main_names
                    assert "BigFixture" in big_names and "MainFixture" not in big_names
                    assert not (small / ".gortex" / "isolated-store").exists()
                    git(big, "check-ignore", ".gortex/isolated-store/store.sqlite")
                    print(f"BOOT_{boot + 1}_OK: one MCP connection, two databases, no cross-store rows")
                except Exception:
                    log.seek(0)
                    print("".join(log.readlines()[-20:]), file=sys.stderr)
                    raise
                finally:
                    proc.terminate()
                    proc.wait(timeout=30)


if __name__ == "__main__":
    smoke(str(pathlib.Path(sys.argv[1]).resolve()))
