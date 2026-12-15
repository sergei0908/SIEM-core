# SIEM Core

Учебный проект открытого ядра SIEM с корреляцией событий. Нагрузочный стенд сравнивает конвейеры Vector → Kafka → Vector → ClickHouse и Vector → ClickHouse на потоке LANL DNS.

## Результаты эксперимента

При целевой подаче 150 тыс. событий/с прямая запись достигла **148 288 событий/с**, схема с Kafka — **76 514 событий/с**. Все 12 проверок записи в ClickHouse доставили по **40 821 591 уникальному событию**. На каждую конфигурацию пришёлся один полный прогон на одном хосте. [Отчёт, графики и исходные CSV](docs/lanl-full-benchmark.md)

## Воспроизведение

Нужны Windows PowerShell, Python 3 и Docker Desktop. Скачайте `dns.txt.gz` в `datasets/raw/lanl/`. Адрес архива и его контрольная сумма указаны в [каталоге датасетов](datasets/README.md).

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\experiments\run_lanl_benchmarks.ps1
```

Для отдельного этапа добавьте `-Stage`, например `-Stage Drain`. CSV сохраняются в новой папке под `results/`.
