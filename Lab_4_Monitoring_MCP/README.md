# Лабораторна 4 (Мілстоун 4): Моніторинг, відмови та MCP

**Мета:** зробити кластер повністю спостережуваним (Prometheus, Grafana, структуровані JSON-логи з `trace_id`, алерти, `/health`, `/version`), розвʼязувати конфлікти через версіонування + Last-Write-Wins (LWW), реалізувати фонове ребалансування та відкрити сховище AI-агентам через MCP.

---

## Архітектура та файли
- [coordinator/app.py](coordinator/app.py) — Prometheus `/metrics`, JSON-логи з `X-Trace-Id`, `/health`, `/version`, LWW-кворуми й фонове ребалансування (`/admin/rebalance`).
- [shard/app.py](shard/app.py) та [shard/storage.py](shard/storage.py) — LWW за `(version_ts_ns, node_id)` + tombstones для `DELETE`, метрики `kv_shard_keys_count`, `kv_replication_lag_offsets`, `kv_replication_lag_seconds`, `/health`, `/version`.
- [monitoring/prometheus/prometheus.yml](monitoring/prometheus/prometheus.yml) та [alerts.yml](monitoring/prometheus/alerts.yml) — збір метрик та 3 правила алертів (`NodeDown`, `HighP99Latency`, `HighReplicationLag`).
- [monitoring/grafana/dashboards/kv_cluster.json](monitoring/grafana/dashboards/kv_cluster.json) — авто-підключений дашборд у Grafana (`http://localhost:3000`, логін/пароль `admin` / `admin`).
- [mcp_server/server.py](mcp_server/server.py) — MCP-сервер (`EXISTS`, `CREATE`, `READ`, `DELETE` + read-only ресурс `kv://cluster/health`), підтримує `stdio` і `streamable-http` (`http://localhost:8020/mcp`).
- [docker-compose.yml](docker-compose.yml) — повний стек (WAL, координатор, 6 реплік, Prometheus, Grafana, MCP-сервер + профіль `scale` для `shard-3`).

---

## Запуск

### 1. Запуск усього стека
```powershell
cd Lab_4_Monitoring_MCP
docker compose up -d --build
```
- **API Координатора / Swagger:** `http://localhost:8000/docs`
- **Health та Version:** `http://localhost:8000/health` та `http://localhost:8000/version`
- **Prometheus + Алерти:** `http://localhost:9090/alerts`
- **Grafana Дашборд:** `http://localhost:3000` (`admin` / `admin`) → Dashboards → `KV Store Cluster Dashboard (Lab 4)`
- **MCP Server (Streamable HTTP):** `http://localhost:8020/mcp`

### 2. Наповнити графіки трафіком і перевірити `trace_id`
```powershell
python scripts/generate_traffic.py
# Знайти X-Trace-Id із відповіді та прослідкувати його через усі контейнери:
docker compose logs | Select-String "trace-id-з-відповіді"
```

### 3. Перевірка MCP-сервера через MCP-клієнт
Конфіг для підключення в Claude Desktop / Claude Code / Q CLI / Antigravity (`stdio`):
```json
{
  "mcpServers": {
    "kpi-kv-store": {
      "command": "python",
      "args": [
        "mcp_server/server.py",
        "--transport",
        "stdio"
      ],
      "env": {
        "COORDINATOR_URL": "http://localhost:8000"
      }
    }
  }
}
```
Або для **n8n** (MCP Client Tool node → HTTP Streamable): `http://localhost:8020/mcp` (або `http://host.docker.internal:8020/mcp`, якщо n8n у Docker).  
Швидкий автотест живого MCP-виклику:
```powershell
python scripts/test_mcp_client.py
```

### 4. Демо алерта `NodeDown` і фонового ребалансування (`shard-3`)
```powershell
# 1) Алерт NodeDown у Prometheus:
docker compose stop shard-1-follower-2
# Через 15 секунд на http://localhost:9090/alerts загориться FIRING NodeDown
docker compose start shard-1-follower-2

# 2) Фонове ребалансування при додаванні 3-го шарда:
docker compose --profile scale up -d
Invoke-RestMethod http://localhost:8000/admin/rebalance/status
```
