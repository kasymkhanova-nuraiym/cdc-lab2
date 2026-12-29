import json
import os
import threading
import time
import queue
import uuid
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vector_clock = {NODE_ID: 0}
messages = []
received_ids = set()
seen = {}
pending = {}
kv_store = {}
kv_counters = {}
lock = threading.Lock()

outboxes = {peer: queue.Queue() for peer in PEERS}


def deliver(peer, outbox):
    while True:
        message = outbox.get()

        while True:
            try:
                request = urllib.request.Request(
                    f"http://{peer}" + message.get("_path", "/receive"),
                    data=json.dumps(message).encode(),
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )

                with urllib.request.urlopen(request, timeout=1):
                    break

            except OSError:
                time.sleep(0.2)

        outbox.task_done()


def record(message):
    sender = message["from"]
    seen[sender] = seen.get(sender, 0) + 1
    messages.append({
        "text": message["text"],
        "from": message["from"],
        "lamport": message["lamport"],
        "vc": message["vc"].copy()
    })


def drain_pending():
    global lamport

    while True:
        progress = False

        for mid, message in list(pending.items()):
            if all(seen.get(node, 0) >= count
                   for node, count in message["seen"].items()):

                lamport = max(lamport, message["lamport"]) + 1

                for node, counter in message["vc"].items():
                    vector_clock[node] = max(
                        vector_clock.get(node, 0), counter
                    )

                vector_clock[NODE_ID] += 1
                record(message)
                del pending[mid]
                progress = True

        if not progress:
            break


def before(a, b):
    keys = set(a) | set(b)
    return (
        all(a.get(k, 0) <= b.get(k, 0) for k in keys)
        and any(a.get(k, 0) < b.get(k, 0) for k in keys)
    )


def equal_clocks(a, b):
    return all(
        a.get(k, 0) == b.get(k, 0)
        for k in set(a) | set(b)
    )


def merge_version(key, version):
    versions = kv_store.get(key, [])

    for old in versions:
        if equal_clocks(version["vc"], old["vc"]):
            return

        if before(version["vc"], old["vc"]):
            return

    kv_store[key] = [
        old for old in versions
        if not before(old["vc"], version["vc"])
    ] + [version]


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(
            self.rfile.read(
                int(self.headers.get("Content-Length", 0))
            ) or "{}"
        )

    def do_GET(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]

            with lock:
                versions = list(kv_store.get(key, []))

            return self.reply(200, {"versions": versions})

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport

        if self.path == "/replicate":
            body = self.body()

            with lock:
                merge_version(body["key"], body["version"])

            return self.reply(200, {"status": "ok"})

        if self.path == "/say":
            body = self.body()

            with lock:
                lamport += 1
                vector_clock[NODE_ID] += 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": body["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": vector_clock.copy(),
                    "seen": seen.copy()
                }

                received_ids.add(message["id"])
                record(message)

                for outbox in outboxes.values():
                    outbox.put(message)

            return self.reply(200, {"status": "ok"})

        if self.path == "/receive":
            message = self.body()

            with lock:
                if message["id"] not in received_ids:
                    received_ids.add(message["id"])
                    pending[message["id"]] = message
                    drain_pending()

            return self.reply(200, {"status": "ok"})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            body = self.body()

            with lock:
                vc = body.get("context", {}).copy()

                counter = max(
                    kv_counters.get(key, 0),
                    vc.get(NODE_ID, 0)
                ) + 1

                kv_counters[key] = counter
                vc[NODE_ID] = counter

                version = {
                    "value": body["value"],
                    "vc": vc
                }

                merge_version(key, version)

                replication = {
                    "_path": "/replicate",
                    "key": key,
                    "version": version
                }

                for outbox in outboxes.values():
                    outbox.put(replication)

            return self.reply(200, {"status": "ok"})

        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for peer, outbox in outboxes.items():
    threading.Thread(
        target=deliver,
        args=(peer, outbox),
        daemon=True
    ).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
