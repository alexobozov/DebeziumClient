## Архитектура проекта

* **`postgres`** — БД с включённой логической репликацией (`wal_level=logical`). При первом запуске инициализируется скриптом `init.sql` (создаются таблицы `users` и `orders` с тестовыми данными).
* **`kafka`** — брокер сообщений Apache Kafka в режиме KRaft (без Zookeeper).
* **`connect`** — сервис Kafka Connect с плагином Debezium PostgreSQL Connector (`postgres-shop-connector`), который читает WAL-лог БД, отправляет события в Kafka и отдаёт JMX-метрики.
* **`debezium-client`** — консьюмер, который подписывается на топики `shop.public.users` и `shop.public.orders`, десериализует события и выводит изменения в консоль.
* **`prometheus`** — сервер мониторинга для сбора метрик.
* **`grafana`** — система визуализации метрик.

### Конфигурационные файлы

* **`connector-config.json`** — конфигурация Debezium PostgreSQL Connector (`postgres-shop-connector`). Задаёт параметры подключения к БД `shop_db`, плагин логического декодирования (`pgoutput`), префикс топиков (`shop`) и фильтр `table.include.list` (`public.users,public.orders`), благодаря которому изменения отслеживаются **только** в двух целевых таблицах.
* **`prometheus.yml`** — конфигурация сервера мониторинга Prometheus. Определяет интервал опроса (`scrape_interval`) и целевой эндпоинт `connect:9404` для регулярного сбора JMX-метрик с сервиса Kafka Connect.

### Структура репозитория

```text
DebeziumClient/
├── docker-compose.yaml                  
├── Dockerfile                           
├── pom.xml                              
├── init.sql                             # Создание таблиц users, orders и тестовых записей
├── connector-config.json                # Конфигурация Debezium PostgreSQL Connector
├── prometheus.yml                       # Конфигурация сбора метрик Prometheus
├── jmx-exporter/                        # Агент и правила парсинга JMX-метрик Kafka Connect
│   ├── jmx_prometheus_javaagent.jar
│   └── kafka-connect.yml
└── src/main/
    ├── resources/
    │   └── application.properties       
    └── java/org/example/
        ├── Main.java                    
        ├── config/
        │   └── KafkaModule.java         
        ├── consumer/
        │   ├── AbstractConsumerTask.java 
        │   └── CdcConsumerTask.java     
        ├── model/
        │   ├── DebeziumEvent.java       # Модель конверта Debezium
        │   ├── User.java                # DTO-модель таблицы users
        │   └── Order.java               # DTO-модель таблицы orders
        └── serde/
            └── DebeziumDeserializer.java # Типизированный десериализатор
```

---

## Настройки Debezium Connector (`connector-config.json`)

Файл `connector-config.json` содержит конфигурацию для регистрации коннектора через REST API Kafka Connect:

| Параметр | Значение | Назначение |
| :--- | :--- | :--- |
| **`name`** | `postgres-shop-connector` | Уникальное имя коннектора в кластере Kafka Connect. |
| **`connector.class`** | `io.debezium.connector.postgresql.PostgresConnector` | Класс коннектора Debezium для работы с PostgreSQL. |
| **`plugin.name`** | `pgoutput` | Встроенный плагин логического декодирования PostgreSQL (не требует установки сторонних расширений в БД). |
| **`database.hostname`** | `postgres` | Имя сервиса (хоста) PostgreSQL в сети Docker Compose. |
| **`database.port`** | `5432` | Порт подключения к PostgreSQL. |
| **`database.user`** | `postgres` | Пользователь БД с правами на репликацию (`REPLICATION`). |
| **`database.password`** | `postgres` | Пароль пользователя БД. |
| **`database.dbname`** | `shop_db` | Имя отслеживаемой базы данных. |
| **`topic.prefix`** | `shop` | Префикс, который добавляется к именам всех создаваемых топиков (формат: `<prefix>.<schema>.<table>`). |
| **`table.include.list`** | `public.users,public.orders` | Белый список отслеживаемых таблиц. Гарантирует, что CDC-события захватываются **только** из таблиц `users` и `orders`. |

---

## Шаг 1. Подготовка и запуск инфраструктуры

Откройте терминал в корне проекта.

### 1. Скачивание JMX Exporter
```bash
mkdir -p jmx-exporter
curl -fL https://github.com/prometheus/jmx_exporter/releases/download/1.5.0/jmx_prometheus_javaagent-1.5.0.jar \
  -o jmx-exporter/jmx_prometheus_javaagent.jar
```

### 2. Сборка и запуск контейнеров
```bash
sudo docker compose up -d --build
```

Проверьте, что все 6 контейнеров перешли в статус `Up`:
```bash
sudo docker compose ps -a
```

---

## Шаг 2. Регистрация и проверка Debezium Connector

### 1. Регистрация коннектора
```bash
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ -d @connector-config.json
```

### 2. Проверка статуса коннектора
Убедитесь, что коннектор и его задача (`tasks`) успешно запустились и перешли в состояние `RUNNING`:
```bash
curl -s http://localhost:8083/connectors/postgres-shop-connector/status
```
Ожидаемый фрагмент ответа:
```json
{
  "name": "postgres-shop-connector",
  "connector": {
    "state": "RUNNING"
  },
  "tasks": [
    {
      "id": 0,
      "state": "RUNNING"
    }
  ]
}
```

### 3. Проверка созданных топиков в Kafka
Убедитесь, что в брокере создались топики только для таблиц `users` и `orders`:
```bash
sudo docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```
В списке должны быть топики: `shop.public.users` и `shop.public.orders`.

---

## Шаг 3. Проверка получения данных консьюмером и тестирование

### 1. Просмотр логов клиента
Подключитесь к выводу контейнера `debezium-client`:
```bash
sudo docker logs -f debezium-client
```
При старте консьюмер считает начальный снимок (`SNAPSHOT`) записей, добавленных скриптом `init.sql`.

### 2. Проверка операций `INSERT`, `UPDATE` и `DELETE`
В соседнем терминале выполните SQL-запросы к базе `shop_db` (изменяем и удаляем только что созданный заказ, не затрагивая исходные данные из `init.sql`):
```bash
sudo docker exec -it postgres psql -U postgres -d shop_db -c "
INSERT INTO users (name, email) VALUES ('Иван Петров', 'ivan@test.ru');
INSERT INTO orders (user_id, product_name, quantity) VALUES (1, 'Монитор 27', 1);
UPDATE orders SET quantity = 3 WHERE product_name = 'Монитор 27';
DELETE FROM orders WHERE product_name = 'Монитор 27';
"
```
В терминале с логами `debezium-client` мгновенно отобразятся события с типом операции (`INSERT`, `UPDATE`, `DELETE`) и состоянием записи `before -> after`.

### 3. Нагрузочный тест (проверка всплеска событий на графиках)
Для генерации резкого скачка метрик добавьте 1000 записей одной транзакцией через `generate_series`:
```bash
sudo docker exec -it postgres psql -U postgres -d shop_db -c "
INSERT INTO orders (user_id, product_name, quantity)
SELECT 
    1 + (i % 4), 
    'Load Test Product #' || i, 
    1 + (i % 10)
FROM generate_series(1, 1000) AS i;
"
```
После проверки пика на графиках в Grafana удалите сгенерированные тестовые записи (это также вызовет всплеск событий `DELETE`):
```bash
sudo docker exec -it postgres psql -U postgres -d shop_db -c "
DELETE FROM orders WHERE product_name LIKE 'Load Test Product #%';
"
```

---

## Шаг 4. Настройка и проверка мониторинга

### 1. Проверка сбора метрик в Prometheus
* Откройте веб-интерфейс Prometheus: `http://localhost:9090/targets`
* Убедитесь, что для таргета `kafka-connect` (`connect:9404`) отображается статус **`UP`**.
* При необходимости сырые метрики можно проверить напрямую по адресу `http://localhost:9404/metrics`.

### 2. Настройка дашборда в Grafana

1. **Вход в Grafana:**
   * Откройте `http://localhost:3000` в браузере.
   * Введите логин **`admin`** и пароль **`1qaz@WSX`**.

2. **Подключение Prometheus:**
   * Перейдите в раздел **Connections → Data sources**.
   * Нажмите **Add data source** и выберите **Prometheus**.
   * В поле **Prometheus server URL** укажите `http://prometheus:9090`.
   * Нажмите **Save & test** внизу страницы (должно появиться зелёное уведомление *Successfully queried the Prometheus API*).

3. **Создание дашборда:**
   * Перейдите в раздел **Dashboards**.
   * В правом верхнем углу нажмите **New → New dashboard**.
   * Нажмите **+ Add visualization** и выберите источник **Prometheus**.

4. **Создание 3 графиков на дашборде:**
   *(Для каждого графика в нижнем блоке запроса переключите режим с `Builder` на **`Code`**, вставьте формулу и нажмите **Run queries**, а в правой панели выберите тип визуализации и впишите заголовок в поле **Title**).*

   * **График 1. Статус работы коннектора (`Stat`)**
     * **Формула (`Code`):** `debezium_postgres_connected{context="streaming", server="shop"}`
     * **Тип визуализации:** `Stat`
     * **Описание:** показывает состояние подключения коннектора к БД (`1` — активен и читает WAL-лог, `0` — остановлен или потеряна связь).
     * *После настройки нажмите **Save dashboard** в правом верхнем углу, задайте имя `Debezium CDC Monitoring` и вернитесь назад через **← Back to dashboard**.*

   * **График 2. Всего захвачено событий (`Stat` или `Time series`)**
     * *На верхней панели дашборда нажмите **Add → Visualization**.*
     * **Формула (`Code`):** `sum(debezium_postgres_totalnumberofeventsseen{server="shop"})`
     * **Тип визуализации:** `Stat`
     * **Описание:** суммарное количество всех считанных изменений из базы данных (начальный снимок `snapshot` + поток `streaming`).
     * *Вернитесь на дашборд через **← Back to dashboard**.*

   * **График 3. Скорость потока событий, events/sec (`Time series`)**
     * *На верхней панели дашборда нажмите **Add → Visualization**.*
     * **Формула (`Code`):** `rate(debezium_postgres_totalnumberofeventsseen{context="streaming", server="shop"}[1m])`
     * **Тип визуализации:** `Time series`
     * **Описание:** интенсивность передачи новых изменений в реальном времени (показывает всплески при массовых вставках/удалениях).
     * *Вернитесь на дашборд через **← Back to dashboard**.*

5. **Включение автообновления и сохранение:**
   * В правом верхнем углу дашборда выберите диапазон времени **`Last 15 minutes`** и частоту обновления **`5s`**.
   * Нажмите **Save dashboard**, чтобы сохранить итоговую компоновку графиков.
