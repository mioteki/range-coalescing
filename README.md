# Range coalesce

Библиотека на чистом Go (без сторонних зависимостей) для планирования и параллельного выполнения выборочного чтения фрагментов из S3-совместимых объектных хранилищ с объединением близких диапазонов.

## Состав модуля

- `planner.go` — чистый планировщик `Plan(fragments []Fragment, opts PlanOptions) ([]PlannedRange, error)` с группировкой по `ArchiveKey`, сортировкой по `Offset` и жадным объединением по трём ограничениям (`GapSize`, `RangeSize`, `ItemsInRange`).
- `executor.go` — слой исполнения поверх минимального интерфейса `RangeReader` (`Fetch`, `Execute`) с общим пулом горутин, отменой по `context.Context` и восстановлением исходного порядка фрагментов по `InputIndex`.
- `planner_test.go` — модульные тесты (включая все 6 конфигураций контрольной выборки 2 МиБ и побайтовую проверку `bytes.Equal`) и бенчмарки масштабируемости (`BenchmarkPlan256`, `BenchmarkPlan1000`, `BenchmarkPlan10000`).

## Запуск тестов и бенчмарков

```bash
go test -v -race ./...
go test -bench=. -benchmem ./...
```
