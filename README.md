# ВышМаркет

КПО, домашнее задание № 4. Борисов Вадим Денисович, БПИ255.

У пользователя один счёт. Он пополняет его и оформляет заказы, а оплата проходит в фоне. Цена передаётся при создании заказа. Каталог и склад в этой версии отсутствуют.

## Запуск

Нужны Docker и Docker Compose. Из корня проекта выполните:

```sh
docker compose up --build -d --wait
docker compose ps
curl -fsS http://localhost:8080/health
```

Запуск первого контейнера RabbitMQ может занять несколько секунд. Внешнее API доступно на `http://localhost:8080`. У RabbitMQ и каждого PostgreSQL свой именованный том, поэтому обычные `docker compose down` и `docker compose up -d` сохраняют заказы, баланс и очередь.

## API

Передавайте `X-User-ID` в запросах со счётом и заказами. Идентификатор содержит от 1 до 64 латинских букв, цифр, точек, подчёркиваний или дефисов. В учебной среде его задаёт клиент. В инфраструктуре из задания идентификатор приходит от доверенного компонента.

Суммы и баланс выражены в целых копейках. Сумма операции от 1 до 1 000 000 000 000, баланс от 0 до 1 000 000 000 000. Для запросов с JSON передавайте `Content-Type: application/json`.

| Метод | Путь | Тело запроса | Результат |
| --- | --- | --- | --- |
| GET | `/health` | | `200`, Gateway запущен |
| POST | `/accounts` | | `201`, счёт с нулевым балансом |
| POST | `/accounts/top-up` | `{"amount":10000}` | `200`, счёт после пополнения |
| GET | `/accounts/balance` | | `200`, объект с `user_id` и `balance` |
| POST | `/orders` | `{"amount":3500,"description":"Термокружка"}` | `202`, созданный заказ в статусе `NEW` |
| GET | `/orders` | | `200`, массив заказов пользователя от новых к старым |
| GET | `/orders/{id}` | | `200`, заказ с текущим статусом |

Описание заказа можно опустить. Максимальная длина описания — 500 символов. Заказ содержит `id`, `user_id`, `amount`, `description`, `status`, `created_at` и `updated_at`. При создании заголовок `Location` указывает на `/orders/{id}`.

Повторное создание счёта или превышение предела баланса при пополнении возвращает `409`. Для отсутствующего счёта или недоступного пользователю заказа API возвращает `404`. У ошибок есть поля `code` и `message`. Список и отдельный заказ выбираются по идентификатору пользователя из заголовка.

У нового заказа статус `NEW`. При успешном списании он становится `FINISHED`. При отсутствии счёта или нехватке средств он становится `CANCELLED`, с причиной `account_not_found` или `insufficient_funds` в поле `failure_reason`. Эти статусы окончательные. Два вызова `POST /orders` создают два заказа с разными ID. Гарантия однократного списания привязана к ID заказа.

## Архитектура

- **Gateway** принимает публичные HTTP-запросы и маршрутизирует пути `/accounts` и `/orders`. Запросы к `/health` проверяют сам Gateway.
- **Orders Service** хранит заказы, задания на оплату и идентификаторы обработанных результатов в своём PostgreSQL (`orders-db`).
- **Payments Service** хранит счета, результаты списаний, идентификаторы обработанных заданий и исходящие результаты в своём PostgreSQL (`payments-db`).
- **RabbitMQ** передаёт задания `payment.requested` в очередь `payments.requests` и результаты `payment.result` в `orders.results`. У каждого сообщения есть стабильный ID из соответствующей записи outbox.

Заказы меняет только Orders, балансы меняет только Payments. У каждого сервиса свой пользователь PostgreSQL и своя схема таблиц. Между сервисами передаются значения полей событий.

```mermaid
sequenceDiagram
    actor User as Пользователь
    participant Gateway
    participant Orders
    participant OrdersDB as PostgreSQL Orders
    participant Rabbit as RabbitMQ
    participant Payments
    participant PaymentsDB as PostgreSQL Payments
    User->>Gateway: POST /orders
    Gateway->>Orders: POST /orders
    Orders->>OrdersDB: COMMIT заказа NEW и задания в outbox
    Orders-->>User: 202 Accepted через Gateway
    Orders->>Rabbit: payment.requested
    Rabbit->>Payments: Доставка задания
    Payments->>PaymentsDB: COMMIT inbox, результата, баланса и outbox
    Payments-->>Rabbit: ACK задания
    Payments->>Rabbit: payment.result
    Rabbit->>Orders: Доставка результата
    Orders->>OrdersDB: COMMIT статуса и inbox
    Orders-->>Rabbit: ACK результата
    User->>Gateway: GET /orders/{id}
    Gateway->>Orders: GET /orders/{id}
    Orders-->>User: FINISHED или CANCELLED через Gateway
```

### Доставка и обработка сообщений

1. **Transactional Outbox в Orders.** Заказ и событие на оплату записываются одной транзакцией. Событие остаётся в БД, пока фоновый отправитель не опубликует его в RabbitMQ и не получит publisher confirm. Для публикации включена проверка маршрутизации, чтобы сообщение без подходящей очереди осталось в outbox. Payments публикует результат через такой же outbox.
2. **Transactional Inbox в Payments.** Обработчик записывает ID входящего сообщения, сохраняет результат по `order_id`, обновляет счёт при успешной оплате и записывает исходящее событие в одной транзакции. Повтор того же ID обрабатывается через inbox. Уникальность `order_id` в inbox и таблице оплат защищает и от двух событий с разными ID для одного заказа.
3. **Баланс при параллельной работе.** Обе операции блокируют строку счёта через `SELECT … FOR UPDATE` до конца транзакции. Поэтому проверки остатка и предела пополнения используют актуальный баланс. Списание дополнительно проверяет остаток в `UPDATE`, а ограничение `CHECK` в PostgreSQL удерживает баланс в заданном диапазоне. Неуспешная попытка тоже фиксируется по ID заказа.
4. **Приём результата в Orders.** Сервис сопоставляет результат с заказом и сохраняет запись в inbox вместе с переходом из `NEW` в конечный статус. Уже завершённый заказ сохраняет свой статус при повторной доставке.
5. **Подтверждения и повторы.** Потребитель отправляет ACK после коммита. Если процесс остановится до коммита, изменения откатятся и брокер сможет доставить сообщение снова. Если коммит прошёл, а ACK потерялся, повтор увидит запись в inbox. Если брокер подтвердил публикацию, а отправитель не успел отметить исходящее событие, запись будет опубликована повторно с тем же ID. Так доставка остаётся at-least-once, а списание по конкретному заказу происходит effectively exactly once.

Очереди RabbitMQ сохраняются на диске вместе с сообщениями. При временной ошибке входящее сообщение возвращается в очередь для повторной обработки. При недоступности RabbitMQ отправитель держит исходящее событие в БД до восстановления соединения. Некорректные сообщения отправляются в `payments.requests.dead` или `orders.results.dead`, чтобы их можно было разобрать отдельно.

## Демонстрация

Импортируйте [коллекцию Postman](VyshMarket.postman_collection.json) и запустите её через Collection Runner по порядку. Она создаёт отдельного пользователя на каждый прогон, пополняет баланс на 10 000 копеек, оплачивает заказ на 3 500 и проверяет остаток 6 500. Коллекция проверяет отказы из-за нехватки денег и отсутствия счёта, а также доступ к чужому заказу. Запросы статуса опрашивают API до терминального состояния.

Проверку с параллельными заказами и пополнениями можно запустить без Postman. Система должна быть уже запущена через Compose.

```sh
python3 scripts/check_api.py
```

### Заказ во время остановки Payments

Создайте и пополните новый счёт, остановите Payments и отправьте заказ.

```sh
user="outage-$(date +%s)"
curl -fsS -X POST -H "X-User-ID: $user" http://localhost:8080/accounts
curl -fsS -H "X-User-ID: $user" -H 'Content-Type: application/json' \
  -d '{"amount":10000}' http://localhost:8080/accounts/top-up
docker compose stop payments
curl -fsS -H "X-User-ID: $user" -H 'Content-Type: application/json' \
  -d '{"amount":3500,"description":"Заказ во время остановки Payments"}' http://localhost:8080/orders
curl -fsS -H "X-User-ID: $user" http://localhost:8080/orders
docker compose start payments
```

До запуска Payments заказ остаётся `NEW`. После запуска повторяйте чтение до завершения заказа. Ожидаются `FINISHED` и баланс 6 500.

```sh
curl -fsS -H "X-User-ID: $user" http://localhost:8080/orders
curl -fsS -H "X-User-ID: $user" http://localhost:8080/accounts/balance
```

Для проверки отказа RabbitMQ повторите демонстрацию с новым счётом, указав `rabbitmq` в командах `stop` и `start`. Пока брокер выключен, задание на оплату хранится в outbox Orders.

### Повторная доставка задания

После успешной оплаты в предыдущем сценарии выполните команды в той же оболочке. Исходная запись будет отправлена с прежним ID, а её копия — с новым ID. У обеих записей один `order_id`.

```sh
docker compose exec -T orders-db psql -X -U orders -d orders -v ON_ERROR_STOP=1 -v buyer="$user" <<'SQL'
WITH replay AS (
    UPDATE outbox SET published_at = NULL
    WHERE id = (
        SELECT id FROM outbox
        WHERE routing_key = 'payment.requested' AND body->>'user_id' = :'buyer'
        ORDER BY created_at, id LIMIT 1
    )
    RETURNING routing_key, body
)
INSERT INTO outbox (routing_key, body)
SELECT routing_key, body FROM replay;
SQL
```

Дождитесь, пока обе строки этого пользователя будут отмечены как опубликованные, а счётчики `messages_ready` и `messages_unacknowledged` для `payments.requests` и `orders.results` станут равны нулю. Заказ должен остаться `FINISHED`, баланс — 6 500.

```sh
docker compose exec -T orders-db psql -X -U orders -d orders -v buyer="$user" <<'SQL'
SELECT id, published_at FROM outbox WHERE body->>'user_id' = :'buyer';
SQL
docker compose exec -T rabbitmq rabbitmqctl -q list_queues name messages_ready messages_unacknowledged
curl -fsS -H "X-User-ID: $user" http://localhost:8080/accounts/balance
```

## Тесты

```sh
go test ./...
go test -race ./...
go vet ./...
```

Тесты с PostgreSQL запускаются с переменными `ORDERS_TEST_DATABASE_URL` и `PAYMENTS_TEST_DATABASE_URL`. Они создают отдельные схемы и проверяют откат при отказе outbox, дубли оплаты и параллельные списания. См. [тесты Orders](internal/orders/orders_test.go) и [тесты Payments](internal/payments/payments_test.go).

Чтобы измерить покрытие вместе с тестами PostgreSQL, запустите Compose и выполните из корня проекта следующие команды. Покрытие по функциям получится в терминале.

```sh
network=$(docker inspect -f '{{range $name, $net := .NetworkSettings.Networks}}{{$name}}{{end}}' \
  "$(docker compose ps -q orders-db)")
docker run --rm --network "$network" --volume "$PWD:/src:ro" --workdir /src \
  -e ORDERS_TEST_DATABASE_URL='postgres://orders:orders_local@orders-db:5432/orders?sslmode=disable' \
  -e PAYMENTS_TEST_DATABASE_URL='postgres://payments:payments_local@payments-db:5432/payments?sslmode=disable' \
  golang:1.25-alpine sh -ec 'go test -count=1 -coverprofile=/tmp/coverage.out ./... && go tool cover -func=/tmp/coverage.out'
```

Порядок подтверждений публикации и настройка quorum-очередей описаны в документации RabbitMQ. [Consumer Acknowledgements and Publisher Confirms](https://www.rabbitmq.com/docs/4.2/confirms), [Quorum Queues](https://www.rabbitmq.com/docs/4.2/quorum-queues).

## Использование ИИ и вклад студента

Я спроектировал архитектуру и реализовал сервисы заказов и оплаты и настроил для каждого сервиса отдельную базу PostgreSQL в Docker Compose. Codex настроил RabbitMQ. Также Codex собрал запуск через Docker Compose, подготовил README. Postman-коллекцию делали вместе. Настроил PostgreSQL в Docker Compose и выделил отдельную базу для каждого сервиса. Я проверил параллельные операции с балансом и восстановление после остановки сервисов. Также частично кодекс помогал с тестами.