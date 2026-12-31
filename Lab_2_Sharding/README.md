# Лабораторна 2 (Мілстоун 2): Шардинг

**Мета:** побудувати розподілене key-value сховище, навчитися розкладати дані по кількох вузлах через сервіс-координатор, який маршрутизує кожен ключ на відповідний шард.

---

## Архітектура та файли
- [openapi.yaml](openapi.yaml) — OpenAPI 3.1 специфікація (реєстрація таблиць зі складеним ключем + `EXISTS`, `CREATE`, `READ`, `DELETE`). Живий Swagger доступний на `http://localhost:8000/docs`.
- [coordinator/app.py](coordinator/app.py) та [coordinator/hashing.py](coordinator/hashing.py) — координатор із `ConsistentHashRing` (`vnodes = 100`, SHA-256) і режимом `modulo` для порівняння.
- [shard/app.py](shard/app.py) та [shard/storage.py](shard/storage.py) — вузол-шард на SQLite (WAL mode) з автореєстрацією при старті та підтримкою `partition_key + sort_key`.
- [docker-compose.yml](docker-compose.yml) — координатор + 2 шарди (`shard-1`, `shard-2`) + профіль `scale` для додавання `shard-3`.
- [.github/workflows/deploy.yml](.github/workflows/deploy.yml) — GitHub Actions CI/CD (тести, збірка/пуш образів у GHCR, автодеплой на EC2).
- [scripts/compare_hashing.py](scripts/compare_hashing.py) — експеримент на 10 000 ключів (порівняння `hash % N` vs `ConsistentHashRing`).
- [tests/test_sharding.py](tests/test_sharding.py) — автотести.

---

## Запуск

### 1. Запуск кластера
```powershell
cd Lab_2_Sharding
docker compose up -d --build
```
Перевірити зареєстровані шарди:
```powershell
curl.exe http://localhost:8000/shards
```

### 2. Перевірка CRUD і складеного ключа (PowerShell)
```powershell
# Реєстрація таблиці зі складеним ключем
Invoke-RestMethod -Method Post http://localhost:8000/tables -ContentType "application/json" -Body '{"name":"orders","partition_key":"user_id","sort_key":"order_id"}'

# CREATE
Invoke-RestMethod -Method Post http://localhost:8000/tables/orders/records -ContentType "application/json" -Body '{"partition_key":"user-42","sort_key":"2026-11-25#002","value":{"total":300}}'
Invoke-RestMethod -Method Post http://localhost:8000/tables/orders/records -ContentType "application/json" -Body '{"partition_key":"user-42","sort_key":"2026-11-25#001","value":{"total":150}}'

# EXISTS
Invoke-RestMethod "http://localhost:8000/tables/orders/records/user-42/exists?sort_key=2026-11-25%23001"

# READ (усі замовлення user-42, відсортовані за sort_key)
Invoke-RestMethod "http://localhost:8000/tables/orders/records/user-42"

# DELETE
Invoke-RestMethod -Method Delete "http://localhost:8000/tables/orders/records/user-42?sort_key=2026-11-25%23001"
```

### 3. Експеримент consistent hashing (2 → 3 шарди)
```powershell
python scripts/compare_hashing.py
```
Додати 3-й живий шард у Docker Compose:
```powershell
docker compose --profile scale up -d shard-3
```
