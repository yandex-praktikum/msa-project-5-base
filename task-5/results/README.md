# Task 5. Мониторинг, оповещение и логирование TradeWare

## 1. Проблемы, которые закрывает решение

Изучив кейс TradeWare, я понял, что у них нет не просто «мониторинга», а вообще понимания того, что происходит внутри системы в пиковые моменты. Главные слепые зоны:

1. **Нет наблюдаемости за Batch-процессами.** Метрики VM и WildFly не скажут, на каком именно шаге упал Spring Batch и сколько записей он успел прочитать. В итоге о проблеме узнают, когда клиенты уже не видят остатков.
2. **Логи разрознены.** Логи лежат файлами на серверах. Если пользователь загрузил CSV, монолит отправил его в GCS, а batch упал на 45-тысячной строке — чтобы собрать эту картину, инженеру нужно вручную бегать по серверам и грепать файлы.
3. **Нет алертов.** О падении пайплайна узнают постфактум, а не в момент, когда оно случилось.

**Цель:** собрать единый контур (метрики + логи + алерты), который даст прозрачность работы ETL и онлайн-компонентов.

---

## 2. Выбор стека

Тут я старался не изобретать велосипед и взял инструменты, которые нативно дружат с Java/Spring и K8s.

*   **Prometheus** (для метрик). Он идеально подходит, потому что Spring Boot Actuator и Micrometer отдают метрики в `/actuator/prometheus` вообще без танцев с бубном. WildFly тоже умеет отдавать метрики в нужном формате. Базу PostgreSQL будем мониторить через стандартный `postgres_exporter`.
*   **Grafana** (для визуализации). Единый дашборд, где в одном окне видно и графики Spring Batch, и загрузку процессора, и логи.
*   **Alertmanager** (для оповещений). Штатная штука от Prometheus. Настраиваем правила, и он сам шлет алерты в Slack или на почту дежурному.
*   **Loki + Promtail** (для логов). *Почему не ELK?* Потому что Elasticsearch — это очень тяжелый зверь, который съест кучу RAM (3+ ГБ только на старте). Для нашей инфраструктуры это перебор. Loki гораздо легче, индексирует только labels (например, `app=batch`), а сами тексты логов хранит в GCS, что дешево.
*   **OpenTelemetry** (опционально). Для сквозной трассировки. Позволяет увидеть весь путь файла от браузера до БД.

---

## 3. Ключевые метрики и алерты

### 3.1. Spring Batch (наш ETL)
Спринг-батч (начиная с 4.2) умеет сам отдавать метрики, если включить `spring.batch.job.metrics.enabled=true`. Что именно смотрим:
*   `spring_batch_job_seconds_count{status="FAILED"}` — прямое доказательство, что остатки не обновились.
*   `spring_batch_step_seconds_count` — сколько времени тратится на шаг валидации (обычно это самое узкое место).
*   `spring_batch_job_active_seconds` — если джоба висит больше 30 минут (при норме в 30 секунд), значит, что-то пошло не так.

**Пример алерта на падение:**
```yaml
- alert: BatchJobFailed
  expr: increase(spring_batch_job_seconds_count{status="FAILED"}[15m]) > 0
  for: 0m
  labels:
    severity: critical
  annotations:
    summary: "Spring Batch job {{ $labels.job_name }} failed"
```

**Алерт на зависание (job на 2000 строк должен летать, а не висеть полчаса):**
```yaml
- alert: BatchJobStuck
  expr: spring_batch_job_active_seconds > 1800
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "Job {{ $labels.job_name }} runs > 30 min"
```

### 3.2. WildFly (монолит)
Для монолита важно понять, не забился ли пул коннектов к БД (та самая проблема из кейса, когда всё встает).
*   `jboss_datasource_connections_available` — если падает к нулю, новые запросы встают в очередь.
*   `jboss_undertow_active_sessions` — если резко падает, значит, UI «отвалился».

**Алерт на забитый пул:**
```yaml
- alert: WildFlyConnectionPoolExhausted
  expr: jboss_datasource_connections_available / jboss_datasource_connections_max < 0.1
  for: 2m
  labels:
    severity: critical
  annotations:
    summary: "WildFly connection pool < 10% free"
```

### 3.3. PostgreSQL
*   `pg_locks_count` — если резко растет, значит, начались взаимоблокировки (deadlocks).
*   `pg_stat_database_xact_rollback` — если много откатов, приложение массово ловит ошибки.

**Алерт на откаты:**
```yaml
- alert: PostgresHighRollback
  expr: rate(pg_stat_database_xact_rollback[5m]) > 10
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "High rollback rate on PostgreSQL"
```

### 3.4. K8s и JVM
*   `kube_pod_container_status_restarts_total` — если поды батча рестартятся, значит их убивает OOMKiller.
*   `jvm_gc_pause_seconds_sum` — долгие паузы GC могут «вешать» интерфейс.

---

## 4. Логирование

### 4.1. Что и как пишем
Все сервисы (Spring Batch, WildFly, K8s) должны писать логи в **JSON** (через `logstash-logback-encoder` для Java). Это нужно, чтобы Loki мог их нормально парсить.

**Самое важное:** сквозная корреляция по `traceId`.
Когда пользователь загружает файл, монолит генерирует `traceId` и передает его в Spring Batch через HTTP-заголовок. В итоге в Grafana можно просто вбить `{traceId="abc-123"}` и увидеть всю историю: пользователь загрузил файл -> монолит сохранил в GCS -> batch начал обработку -> упал на строке 45231 -> ошибка формата.

### 4.2. Как собираем
Используем стандартную для K8s связку:
`Pod (stdout) -> Promtail (DaemonSet на каждой ноде) -> Loki -> Grafana`
Promtail собирает логи со всех подов, навешивает лейблы (`app`, `namespace`) и отправляет в Loki. В Grafana переключаемся между метриками и логами в одном интерфейсе.

---

## 5. C4-диаграмма с контуром наблюдаемости

*Исходник диаграммы лежит в файле `c4-observability.puml`.*

![Observability Container Diagram](c4-observability.png)

По сравнению с Task 4 я добавил:
*   **Prometheus** — скрапит эндпоинты всех сервисов.
*   **Grafana + Alertmanager** — визуализация и раздача алертов.
*   **Loki + Promtail** — централизованный сбор логов.
*   **OpenTelemetry** — для трассировки.

---
