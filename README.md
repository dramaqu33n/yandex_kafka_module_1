# 1. Описание проекта

Приложение реализует потоковую обработку сообщений через Kafka.
Producer отправляет телеметрию нефтяных скважин.
Два consumers обрабатывают данные:

* SingleMessageConsumer — по одному сообщению
* BatchMessageConsumer — пакетами по 10 сообщений

Каждый из consumers запускается в двух экземплярах.

# 2. Инструкции по запуску

`docker compose up -d`

# 3. Проверка работоспособности

### Kafka UI

Веб-интерфейс доступен по адресу http://localhost:8080/

* В Brokers три брокера
* В Topics присутствует топик telemetry-topic, Number of messages = 100 (producer отправляет 100 сообщений)
* В топике telemetry-topic три партиции, replication factor = 2, Next Offset каждой отличен от 0
* В Consumers два консьюмера по 2 инстанса, в подписках есть telemetry-topic

### Логи

* Продюсер

    `docker logs yandex_kafka_module_1-producer-1`

    В логах продюсера присутствуют записи вида "Отправлено: well=well-02, sensor=24, metric=pressure, value=60.72 bar"

    `docker logs yandex_kafka_module_1-producer-1 | wc -l`

    Количество записей = 100

* Консьюмеры

    `docker logs yandex_kafka_module_1-single-consumer-1`
    `docker logs yandex_kafka_module_1-batch-consumer-2`
    `docker logs yandex_kafka_module_1-batch-consumer-1`
    `docker logs yandex_kafka_module_1-single-consumer-2`

    В логах консьюмеров присутствуют записи вида "Получено событие телеметрии: well=well-03, sensor=86, metric=temperature, value=3.24 celsius"
