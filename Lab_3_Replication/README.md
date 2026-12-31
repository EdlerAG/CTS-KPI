# Лабораторна 3 (Мілстоун 3): Реплікація

**Мета:** зробити систему стійкою до падіння окремих вузлів — кожен шард має 3 репліки (1 лідер + 2 фолловери), реплікацію через append-only WAL-лог подій, балансування читань і кворуми $R + W > N$.

---

## Архітектура та файли
- [wal_service/app.py](wal_service/app.py) — сервіс append-only WAL-логу на диску (`/logs/{shard_id}.jsonl`) з монотонною нумерацією `offset` та `fsync`.
- [shard/app.py](shard/app.py) та [shard/storage.py](shard/storage.py) — репліка шарда (`ROLE=leader|follower`). Лідер приймає записи, публікує в WAL і чекає підтвердження від $W - 1$ фолловерів. Фолловер читає WAL, персистентно зберігає `last_applied_offset` у SQLite і після рестарту досинхронізовується лише з пропущеного `offset`.
- [coordinator/app.py](coordinator/app.py) — балансування читань (`READ`/`EXISTS`) по всіх **живих** репліках (round-robin) + опитування $R$ реплік із вибором найсвіжішої версії (`offset`).
- [docker-compose.yml](docker-compose.yml) — `wal-service` + `coordinator` + 6 реплік (по 3 на `shard-1` та `shard-2`).
- [scripts/load_test.py](scripts/load_test.py) — навантажувальний тест (`W=1, R=1` vs `W=2, R=2`).
- [tests/test_replication.py](tests/test_replication.py) — автотести.

---

## Запуск

### 1. Запуск кластера (8 контейнерів)
```powershell
cd Lab_3_Replication
docker compose up -d --build
```
Перевірити стан усіх 6 реплік і їхній `offset`:
```powershell
curl.exe http://localhost:8000/shards
```

### 2. Демонстрація запису, читань із різних реплік і падіння вузла
```powershell
# Створити таблицю й записати дані (W=2, R=2 за замовчуванням)
Invoke-RestMethod -Method Post http://localhost:8000/tables -ContentType "application/json" -Body '{"name":"users","partition_key":"user_id"}'
Invoke-RestMethod -Method Post "http://localhost:8000/tables/users/records?w=2" -ContentType "application/json" -Body '{"partition_key":"alice","value":{"role":"admin"}}'

# Декілька читань з r=1: у полі queried_replicas по черзі з'являються leader, follower-1, follower-2
1..4 | ForEach-Object { Invoke-RestMethod "http://localhost:8000/tables/users/records/alice?r=1" }

# Зупиняємо одного фолловера — читання з r=2 і записи з w=2 продовжують працювати!
docker compose stop shard-1-follower-1 shard-2-follower-1
Invoke-RestMethod "http://localhost:8000/tables/users/records/alice?r=2"

# Повертаємо фолловерів — вони досинхронізовуються лише з останнього offset
docker compose start shard-1-follower-1 shard-2-follower-1
```

### 3. Навантажувальний тест (до і після кворумної реплікації)
```powershell
python scripts/load_test.py
```
