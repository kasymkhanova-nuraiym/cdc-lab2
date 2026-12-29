# Notes

**Team:** Nuraiym Kasymkhanova, Anel Moldash

## How to run my image

From the repository directory on the main branch:

```bash
export IMAGE=ghcr.io/kasymkhanova-nuraiym/cdc-lab2:$(git rev-parse HEAD)
docker pull "$IMAGE"
docker compose up -d
curl http://localhost:8001/health
```

## One design decision and why

We used separate FIFO message queues and background workers
for each peer. This allows the server to respond immediately
without waiting for other nodes. If a network connection fails,
the worker retries delivery. Unique message IDs prevent
duplicate processing, while FIFO queues preserve channel order
for the Chandy-Lamport snapshot.

## One bug I had, how I found it, and a link to the commit that fixed it

During initial testing, all three Part 1 tests failed with
HTTP 404 because the /say endpoint was not implemented.
We identified the problem using pytest and implemented message
delivery, logging, and Lamport clocks.

After the implementation, all three Part 1 tests passed.

Fix: https://github.com/kasymkhanova-nuraiym/cdc-lab2/commit/7e2c0fb

## Final testing

All 14 local tests passed successfully, including network
partition recovery, causal ordering, replicated storage,
chaos testing, and distributed snapshots.
