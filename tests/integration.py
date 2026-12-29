"""Linux loopback tests against real provider processes and a ZooKeeper server."""
import os
import secrets
import select
import socket
import struct
import subprocess
import sys
import time
import unittest
from concurrent.futures import ThreadPoolExecutor


def frame(body):
    return struct.pack("!I", len(body)) + body


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    proc.stdout.close()


class RpcTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.env = dict(os.environ, RPC_NAMESPACE="rpc_test_" + secrets.token_hex(6),
                       RPC_IP="127.0.0.1")
        zk = cls.env.get("RPC_ZK", "127.0.0.1:2181").split(",")[0]
        host, port = zk.rsplit(":", 1)
        deadline = time.monotonic() + 30
        while True:
            try:
                with socket.create_connection((host, int(port)), timeout=1):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.25)

        cls.nodes = {}
        for name in ("node_a", "node_b"):
            proc = subprocess.Popen([SERVER, "0", name], env=cls.env,
                                    stdout=subprocess.PIPE, text=True)
            cls.addClassCleanup(stop, proc)
            if not select.select([proc.stdout], [], [], 15)[0]:
                raise TimeoutError(f"{name} registration timed out")
            ready = proc.stdout.readline().split()
            if len(ready) != 2 or ready[0] != "READY":
                raise RuntimeError(f"{name} failed to start")
            cls.nodes[name] = (proc, int(ready[1]))

    def call(self, method, a, b, count=1, timeout_ms=2000, error=None):
        cmd = [CLIENT, method, str(a), str(b), str(count), str(timeout_ms)]
        run = subprocess.run(cmd, env=self.env, text=True, capture_output=True, timeout=25)
        self.assertEqual(run.returncode, 1 if error else 0, run.stderr)
        if error:
            self.assertIn(error, run.stderr.lower())
            return
        rows = run.stdout.splitlines()
        self.assertEqual(len(rows), count)
        return rows

    def connect(self):
        return socket.create_connection(("127.0.0.1", self.nodes["node_a"][1]), timeout=3)

    def test_01_round_robin(self):
        rows = self.call("add", 2, 3, count=6)
        self.assertCountEqual(rows[:2], ["node_a 5", "node_b 5"])
        self.assertEqual(rows, rows[:2] * 3)

    def test_02_signed_operands(self):
        self.assertIn(self.call("sub", -7, 5)[0], ["node_a -12", "node_b -12"])

    def test_03_unknown_method(self):
        self.call("missing", 1, 2, error="unknown method")

    def test_04_deadline(self):
        self.call("delay", 500, 7, timeout_ms=80, error="timeout")

    def test_05_fragmented_and_coalesced_frames(self):
        # 固定的 proto3 样本分别代表 id=1 和 id=2 的 add(2, 3)。
        body = b"\x12\x03add\x1a\x04\x08\x02\x10\x03"
        first = frame(b"\x08\x01" + body)
        second = frame(b"\x08\x02" + body)
        with self.connect() as sock, sock.makefile("rb") as stream:
            sock.sendall(first[:2])
            time.sleep(0.03)
            sock.sendall(first[2:8])
            time.sleep(0.03)
            sock.sendall(first[8:] + second)
            for request_id in (1, 2):
                expected = frame(bytes([8, request_id]) + b"\x12\x06node_a\x1a\x02\x08\x05")
                self.assertEqual(stream.read(len(expected)), expected)

    def test_06_reject_bad_frames(self):
        for data in (struct.pack("!I", 1024 * 1024 + 1), frame(b"\xff")):
            with self.subTest(data=data), self.connect() as sock:
                sock.sendall(data)
                try:
                    self.assertEqual(sock.recv(1), b"")
                except ConnectionResetError:
                    pass
        self.assertCountEqual(self.call("add", 7, 4, count=2), ["node_a 11", "node_b 11"])

    def test_07_parallel_clients(self):
        # 每个客户端进程建立自己的注册中心会话并轮询两台实例。
        def exercise(i):
            rows = self.call("add", i * 100, 7, count=25, timeout_ms=5000)
            value = i * 100 + 7
            self.assertCountEqual(rows[:2], [f"node_a {value}", f"node_b {value}"])
            self.assertEqual(rows, rows[:2] * 12 + rows[:1])
            return len(rows)

        with ThreadPoolExecutor(max_workers=4) as pool:
            self.assertEqual(sum(pool.map(exercise, range(4))), 100)

    def test_08_provider_removal(self):
        # 最后一个用例关闭第二个实例，等待临时节点从服务列表中消失。
        proc, _ = self.nodes["node_b"]
        self.assertIsNone(proc.poll())
        proc.terminate()
        self.assertEqual(proc.wait(timeout=5), 0)
        deadline = time.monotonic() + 8
        while True:
            try:
                self.assertEqual(self.call("add", 1, 2, count=4), ["node_a 3"] * 4)
                break
            except AssertionError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.2)


if __name__ == "__main__":
    SERVER, CLIENT = sys.argv[1:3]
    unittest.main(argv=[sys.argv[0], *sys.argv[3:]], verbosity=2)
