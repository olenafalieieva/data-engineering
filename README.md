# Replicated Log

A master node accepts messages over HTTP and replicates each one to two secondary nodes. A write waits until the required number of nodes have stored it (the write concern, 1–3, default is 3).

- **Master**: `POST /append`, `GET /list`, `GET /status` (port 8080)
- **Secondaries**: `POST /append` (used by the master), `GET /list`, `GET /health` (ports 8081 and 8082)

## Prerequisites

- **Docker** (Docker Desktop, or Docker Engine with the Compose plugin), to run the containers
- **JDK 17 or newer**, plus **sbt**, to build and test locally (sbt downloads Scala and the dependencies itself)

Docker needs nothing else installed.

## Run in Docker

From the project root:

```bash
docker compose up -d --build
```

This builds the image once per service and starts three containers:

| Service  | Port | Role                                |
|----------|------|-------------------------------------|
| `master` | 8080 | Accepts writes, replicates them     |
| `slave1` | 8081 | Secondary, id `slave1`              |
| `slave2` | 8082 | Secondary, id `slave2`              |

Check that they are running:

```bash
docker compose ps
```

### Send messages

Append with the default write concern (3, i.e. master plus both secondaries):

```bash
curl -X POST localhost:8080/append \
  -H 'Content-Type: application/json' \
  -d '{"content":"hello","writeConcern":3}'
```

The response is `200` with `"success":true` when the write concern is met. If it is not met, the response is `503` with the error text.

Read the stored messages from each node:

```bash
curl localhost:8080/list
curl localhost:8081/list
curl localhost:8082/list
```

### Write concern (`w`)

The write concern `w` sets how many nodes must store a message before the master responds. It counts the master itself, so:

| `w` | Master responds after                              | Typical use                       |
|-----|----------------------------------------------------|-----------------------------------|
| 1   | Storing on the master only                         | Fastest; secondaries catch up later |
| 2   | The master and one secondary have stored it        | Survives loss of one node         |
| 3   | The master and both secondaries have stored it     | Full replication (the default)    |

Valid values are `1` to `N`, where `N` is the number of nodes (3 with two secondaries). Replication to the other secondaries continues in the background after the master responds. A value outside that range returns `400`.

Over HTTP, pass `writeConcern` in the JSON body. Omitting it means 3:

```bash
# w=1: returns immediately, even if a secondary is slow
curl -X POST localhost:8080/append -H 'Content-Type: application/json' \
  -d '{"content":"fast","writeConcern":1}'

# w=2: returns after the master and one secondary have stored it
curl -X POST localhost:8080/append -H 'Content-Type: application/json' \
  -d '{"content":"two","writeConcern":2}'

# w=3: waits for both secondaries
curl -X POST localhost:8080/append -H 'Content-Type: application/json' \
  -d '{"content":"all","writeConcern":3}'
```

If the required number of nodes can't store the message (for example, a secondary is down), the response is `503` with `"Not enough confirmations"`. The master keeps the message in its own list in that case.

In the console, add the concern after the message: `append <msg> <concern>`. Without it the concern is 3.

Messages are applied on every node in the same order the master received them, even when a secondary receives them out of order.

### Use the master's console

The master also has an interactive console (`append <msg> [concern]`, `list`, `exit`):

```bash
docker compose attach master
```

Console examples:

```text
> append hello          # writeConcern=3: master plus all secondaries
> append hello 1        # writeConcern=1: master only, returns immediately
> append hello 2        # writeConcern=2: master plus one secondary
> list
> exit
```

### Master request reference

| Request | Body | Response |
|---------|------|----------|
| `POST /append` | `{"content":"hello","writeConcern":3}` | `200` with `success`, `messageId`, `confirmations` |
| `POST /append` | `{"content":"hello"}` (no `writeConcern`) | Same as `writeConcern` 3 |
| `POST /append` | `writeConcern` outside `1`–`3`, or no `content` | `400`, empty body |
| `POST /append` | Write concern not reached | `503` with `error`: `Not enough confirmations` |
| `GET /list` | | `200` with all messages on the master |
| `GET /status` | | `200` with the health of each secondary, e.g. `{"slave1":"Healthy","slave2":"Suspected"}` |

```bash
# Default write concern (3)
curl -X POST localhost:8080/append -H 'Content-Type: application/json' \
  -d '{"content":"hello"}'

# Invalid write concern (400)
curl -i -X POST localhost:8080/append -H 'Content-Type: application/json' \
  -d '{"content":"hello","writeConcern":4}'

# List messages
curl localhost:8080/list
```

Detach without stopping the container with `Ctrl+P` then `Ctrl+Q`. Typing `exit` or pressing `Ctrl+C` stops the master container. Start it again with `docker compose up -d`.

### Stop and clean up

```bash
docker compose down
```

Stores are in memory only. Restarting the containers starts with empty stores.

### Simulate a slow secondary

Each secondary can delay storing every message by a number of milliseconds. The delay defaults to 0. Set it when starting the containers:

```bash
SLAVE2_DELAY_MS=5000 docker compose up -d
```

`SLAVE1_DELAY_MS` works the same way for `slave1`. With a 5-second delay on `slave2`, an append with write concern 3 takes about 5 seconds, while write concern 1 returns straight away. Run `docker compose up -d` without the variable to reset the delay.

### Pause a secondary

`docker pause` freezes a container without stopping it, so the secondary keeps its messages and does not answer requests. This simulates a node that is unreachable for a while.

Find the container name, then pause and resume it:

```bash
docker compose ps                       # find the name, e.g. replicated-log-slave1-1
docker pause replicated-log-slave1-1    # freeze slave1
docker unpause replicated-log-slave1-1  # resume it
```

While `slave1` is paused, the master's heartbeats fail, so `GET /status` shows it as Suspected and then Unhealthy. Writes with a write concern that needs `slave1` return `503`, and a write concern of 1 still succeeds. Messages written during the pause are kept on the master. After `unpause`, the next heartbeat marks the secondary Healthy again, and it receives the missed messages in order:

```bash
curl localhost:8080/status    # slave1 goes Suspected, then Unhealthy, then Healthy after unpause
curl localhost:8081/list      # matches the master's list after catch-up
```

### Health checks and retries

The master sends a heartbeat (`GET /health`) to each secondary every second (`--heartbeat-ms` changes this). Each secondary is in one of three states, shown by `GET /status` or the master's `status` command:

```
Healthy -> Suspected -> Unhealthy
```

- **Healthy**: the last check or send succeeded. Messages are sent directly. Any message that has not been acknowledged within 2 heartbeats is sent again on the next heartbeat.
- **Suspected**: the first failure. New messages are not sent directly; they wait for retries, which happen every 2 heartbeats (slower than when Healthy).
- **Unhealthy**: 3 consecutive failures. Retries stop and heartbeats keep checking. A successful heartbeat returns the secondary to Healthy and sends the messages it missed, in order.

A secondary that receives a message more than once (for example, a retry whose ACK was lost) stores it only once, because each message has a sequence number.

## Run the unit tests (from scratch)

These steps assume a fresh clone of the repository and sbt installed (see [Prerequisites](#prerequisites)).

```bash
git clone <repository-url>
cd replicated-log
```

Run all tests:

```bash
sbt test
```

The first run downloads sbt, Scala, and the project dependencies, so it takes longer.

## Run without Docker

Run each node as its own process, in its own terminal window or tab, from the project root. Don't start a node with `&` in the background: a node that reads the console is suspended in the background and stops serving HTTP.

```bash
sbt stage
EP="slave1=http://localhost:8081,slave2=http://localhost:8082,slave3=http://localhost:8083"
```

`sbt stage` builds the distribution into `target/universal/stage`. Run it again after any code change.

The `bin` scripts set the classpath for you. If you prefer, `java -cp "target/universal/stage/lib/*" org.replog.MasterApplication ...` (and `org.replog.SecondaryApplication`) runs the same code.

### Start the nodes

| Terminal | Command |
|----------|---------|
| A: slave1 | `target/universal/stage/bin/secondary-application --id slave1 --port 8081` |
| B: master | `target/universal/stage/bin/replicated-log --port 8080 --slave-endpoints "$EP"` |
| C: commands | `curl` commands (below) |

List every secondary in `--slave-endpoints`, even the ones that are not running yet. The master needs to know them so it can replicate to them later.

### Start secondaries later

A secondary does not have to be running when the master starts, and you can start it at any time. The master keeps every message that a secondary has not acknowledged, and sends them all when the secondary becomes reachable. A secondary that starts after several messages were written receives all of them, in order, within a few seconds (one heartbeat plus the retry).

While a secondary is down, use a write concern that the running nodes can meet. For example, with only the master and `slave1` running, `writeConcern: 2` succeeds and `writeConcern: 3` returns `503`. The message is stored on the master either way.

Write while slave2 and slave3 are down, using write concern 1:

```bash
curl -X POST localhost:8080/append -H 'Content-Type: application/json' -d '{"content":"first","writeConcern":1}'
curl -X POST localhost:8080/append -H 'Content-Type: application/json' -d '{"content":"second","writeConcern":1}'
```

Start slave2 in terminal D, then check it after a few seconds. It should hold "first" and "second":

```bash
target/universal/stage/bin/secondary-application --id slave2 --port 8082   # terminal D
curl localhost:8082/list                                                   # terminal C
```

Start slave3 later in terminal E. It also receives everything written so far:

```bash
target/universal/stage/bin/secondary-application --id slave3 --port 8083   # terminal E
curl localhost:8083/list                                                   # terminal C
```

Check the health of each secondary at any time with `curl localhost:8080/status`.

### Console and HTTP

Each terminal running a node has a console. In the master's terminal, type `append <msg> [concern]`, `list`, `status`, or `exit` at the `>` prompt. In a secondary's terminal, type `list` or `exit`. The HTTP commands work from any terminal, so the console is only needed if you want to type commands by hand.

Stop a node with `exit` at its prompt, or with `pkill -f 'org.replog.'` to stop all of them.

### Known limitation

Secondaries keep messages in memory only. A secondary that is restarted gets an empty store. The master does not resend messages it already has acknowledged, so the restarted secondary waits for the first message it is missing and does not apply later ones. A secondary that is only paused (e.g. `kill -STOP`) or unreachable for a while catches up fully, because the master still holds the messages it missed.

### Options

Master options: `--port`, `--network http` (the only supported mode), `--slave-endpoints slave1=http://host:8081,slave2=http://host:8082`, `--heartbeat-ms <ms>` (health check interval, default 1000).

Secondary options: `--id`, `--port`, `--delay <ms>` (sleeps before storing each message, used to test blocking replication).
