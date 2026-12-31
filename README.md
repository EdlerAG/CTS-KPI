# Distributed key-value storage

[![tests](https://github.com/EdlerAG/CTS-KPI/actions/workflows/tests.yml/badge.svg)](https://github.com/EdlerAG/CTS-KPI/actions/workflows/tests.yml)

A key-value store that keeps working when some of its machines go down. I built it step by step for the distributed systems course at Igor Sikorsky KPI in autumn 2026. A live demo where you can break the nodes yourself is on [edler.pp.ua](https://edler.pp.ua/storage/).

![Grafana dashboard: nine nodes are up, keys are spread over three shards](docs/grafana.png)

## How it works

```mermaid
flowchart LR
  client([Client]) --> C[Coordinator]
  agent([AI agent]) --> M[MCP server] --> C
  C --> L1 & L2
  subgraph shard-1
    L1[Leader] ~~~ F1[Follower] ~~~ F2[Follower]
  end
  subgraph shard-2
    L2[Leader] ~~~ F3[Follower] ~~~ F4[Follower]
  end
  L1 & L2 --> W[(Write-ahead log)]
  W --> F1 & F2 & F3 & F4
```

- **Sharding.** The coordinator places keys with consistent hashing: SHA-256 and 100 virtual nodes per shard.
- **Replication.** Every shard has a leader and two followers. The leader appends each change to a log, and the followers read it from the place where they stopped.
- **Quorums.** With three copies, a write needs two confirmations and a read asks two copies, so a read always meets the newest write.
- **Conflicts.** Every record carries a version, and the newest one wins. Deleted keys leave a mark, so an old copy cannot bring them back.
- **Rebalancing.** A new shard takes its part of the keys in the background.
- **Monitoring.** Prometheus, Grafana, alerts, and one trace id that follows a request through all services.
- **MCP server.** An AI agent can read and write records, but cannot touch the cluster itself.

## What I measured

**Adding a third shard to 10,000 keys** moves 36% of them with consistent hashing. A plain `hash % N` would move 66%.

![Share of moved keys and how they are spread over three shards](docs/shards.png)

**Price of reliability.** In a run of 100 operations in Docker, waiting for two confirmations raised the median write time from 74 to 108 ms.

**Losing nodes.** With one follower down, reads and writes continue. With two down, writes are refused instead of being lost, and after a restart the followers catch up from the saved position.

![Terminal: the write quorum holds with one node down and is refused with two](docs/quorum.png)

**Alert.** Prometheus reports a node that went down.

![Prometheus with the NodeDown alert firing](docs/alert.png)

## Run it

You need Docker.

```bash
cd Lab_4_Monitoring_MCP
docker compose up -d --build
```

| What | Address |
|---|---|
| API | http://localhost:8000/docs |
| Grafana, `admin` / `admin` | http://localhost:3000 |
| Alerts | http://localhost:9090/alerts |
| MCP server | http://localhost:8020/mcp |

Stop a copy and watch what happens: `docker compose stop shard-1-follower-2`.

## Folders

Each lab is a complete version of the project at that stage. The descriptions inside are in Ukrainian.

| Folder | What was added |
|---|---|
| [`Lab_1_Infrastructure`](Lab_1_Infrastructure) | AWS network and access rules in Terraform |
| [`Lab_2_Sharding`](Lab_2_Sharding) | Coordinator, two shards, consistent hashing |
| [`Lab_3_Replication`](Lab_3_Replication) | Log, followers, quorums, load test |
| [`Lab_4_Monitoring_MCP`](Lab_4_Monitoring_MCP) | Metrics, alerts, rebalancing, MCP server. **Start here** |
| [`Bonus_Tasks`](Bonus_Tasks) | Four rate limiting algorithms, a cache, a chatbot over MCP |

## Limits

- When a leader goes down, its shard can still be read but not written: a new leader is not elected automatically.
- The log service is a single process.
