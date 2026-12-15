# Интеграционный стенд Vector → ClickHouse

Стенд принимает NDJSON на `http://127.0.0.1:18084/` и сохраняет нормализованные поля вместе с исходной записью в `siem.events`. Дисковый буфер Vector и данные ClickHouse находятся в отдельных Docker-томах.

## Запуск

Из корня репозитория запустите в PowerShell:

```powershell
docker compose -f deploy/compose.yml up -d --wait

$id = 'dns-' + [guid]::NewGuid().ToString('N')
$body = @{event_id=$id; dataset='lanl-dns'; raw_event='31,C161,C2109'} | ConvertTo-Json -Compress
Invoke-WebRequest -UseBasicParsing -Uri http://127.0.0.1:18084/ -Method Post `
  -ContentType 'application/x-ndjson' -Body ($body + [char]10)

docker compose -f deploy/compose.yml exec -T clickhouse clickhouse-client --user siem `
  --password siem-local-dev --query "SELECT event_id, source_host, destination_host, event_time_offset_s, raw_event FROM siem.events WHERE event_id='$id'"
```

Запись выполняется пачками. Если первая проверка пришлась на незавершённую вставку, повторите SQL-запрос через несколько секунд. Команда `docker compose -f deploy/compose.yml stop` останавливает стенд и сохраняет тома. Пример использует пароль локального стенда. Для другого пароля задайте `SIEM_CLICKHOUSE_PASSWORD` до первого запуска.

## Контракт событий

| Поле входного NDJSON | Назначение |
|---|---|
| `event_id` | Обязательный непустой строковый идентификатор. Источник сохраняет один и тот же ID при повторной отправке. |
| `dataset` | Обязательное непустое имя набора или источника, например `lanl-dns` или `linux-auth`. |
| `raw_event` | Обязательная исходная строка. Обработчик LANL DNS разбирает её как `offset,source_host,destination_host`. |
| `event_type` | Для LANL DNS Vector выставляет `dns.lookup`. Для остальных источников требуется непустая строка, например `authentication`. |
| `event_time` | Необязательное время события в RFC 3339. LANL DNS имеет относительное время, которое сохраняется отдельно в `event_time_offset_s`. |
| `source_host`, `destination_host` | Необязательные поля нормализованного события. Для LANL DNS Vector извлекает их из исходной строки. |
| `attributes` | Необязательный JSON-объект. В ClickHouse сохраняется как `attributes_json`. Здесь можно передавать имя пользователя, исход аутентификации или другие поля источника. |

Пример нормализованного события для проверки интеграции с детекцией:

```json
{"event_id":"fixture-auth-1","dataset":"linux-auth","event_type":"authentication","event_time":"2026-12-06T12:00:00Z","source_host":"linux-01","attributes":{"user":"student","outcome":"failure"},"raw_event":"sshd: failed login for student"}
```

Vector записывает `collected_at` при обработке входа. ClickHouse добавляет `stored_at` при вставке. Для задержки записи используйте разность этих отметок. Для временных окон корреляции используйте `event_time` или относительное время набора. Валидный JSON, отклонённый при нормализации, сохраняется отдельно в `/var/lib/vector/rejected.ndjson` внутри контейнера Vector. Проверяйте появление события именно в `siem.events`, если нужна гарантия видимости для детектора.

`MergeTree` допускает повторные `event_id`. Детектор и коррелятор должны учитывать повторную доставку при чтении.
