# Нагрузочный стенд (`paper_golib/bench`)

Воспроизводимый Docker-стенд для нагрузочного тестирования планировщика выборочного чтения:

- **MinIO** (`localhost:9000`, консоль `:9001`, бакет `archives`) — S3-совместимое объектное хранилище ZIP-архивов, ключ объекта равен `UUID` архива.
- **PostgreSQL** (`localhost:5432`, БД `bench`) — таблица `archives (id UUID PRIMARY KEY, size BIGINT)`.
- **ClickHouse** (`localhost:8123` HTTP, `localhost:9009` native TCP, БД `bench`) — таблица `archive_entries (id UUID, parent_file_id UUID, zip_offset UInt64, size UInt64, scenario LowCardinality(String), gap_bytes UInt64, selected UInt8)`.
- **Toxiproxy** (`localhost:8474` API, `localhost:9002` прокси на `minio:9000`) — опциональная эмуляция сетевой задержки и ограничения пропускной способности канала.

## Сценарии, создаваемые командой `seed`

- `control` — контрольный архив из таблицы 1 (6 кадров по 4 КиБ с пропусками 4, 32, 96, 384 и 768 КиБ).
- `gap_0kib` .. `gap_1024kib` — все 9 параметрических сценариев из таблицы 3 (по 4 архива × 64 кадра × 8 КиБ, пропуски `0, 4, 16, 64, 128, 256, 512, 768, 1024` КиБ).
- `real_clustered` — 6 архивов по 200 сжимаемых кадров логов переменного размера (2–24 КиБ), кластерная выборка ~26 % кадров.
- `real_sparse_skewed` — 8 архивов по 150 кадров (2–24 КиБ) с перекосом нагрузки (2 плотных архива + 6 разреженных).
- `real_mixed_large` — 4 архива со смешанными мелкими (4–16 КиБ) и отдельными крупными (160–320 КиБ) кадрами.

## Быстрый запуск

1. Поднять инфраструктуру:

```bash
docker compose -f docker-compose.yml up -d
```

2. Загрузить архивы и индексы:

```bash
go run ./cmd/bench seed
```

3. Проверить все 6 конфигураций таблицы 2 на живом MinIO (`bytes.Equal` + декодирование zstd):

```bash
go run ./cmd/bench verify-control
```

4. Запустить замеры напрямую через MinIO или через Toxiproxy (эмуляция S3: задержка 30 мс, канал 125 МБ/с = 1 Гбит/с):

```bash
go run ./cmd/bench run -concurrency 8 -pairs 10 -gap-kib 256 -range-kib 2048 -items 16

go run ./cmd/bench run \
  -s3-endpoint http://localhost:9002 \
  -toxiproxy -latency-ms 30 -jitter-ms 5 -bandwidth-kbps 125000 \
  -concurrency 8 -pairs 10 -gap-kib 256 -range-kib 2048 -items 16
```
