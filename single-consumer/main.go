package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const timeoutMs = 100

// OilWellTelemetry - структура, описывающая события телеметрии нефтяных скважин
type OilWellTelemetry struct {
	WellID    string  `json:"well_id"`
	SensorID  int     `json:"sensor_id"`
	Metric    string  `json:"metric"`
	Value     float64 `json:"value"`
	Unit      string  `json:"unit"`
	Timestamp int64   `json:"timestamp"`
}

func main() {
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)
	SingleMessageConsumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  "kafka-0:9092,kafka-1:9092,kafka-2:9092",
		"group.id":           "single-message-group",
		"session.timeout.ms": 6000,
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": true,
	})
	if err != nil {
		log.Fatalf("Невозможно создать консьюмера: %s\n", err)
	}
	defer SingleMessageConsumer.Close()
	err = SingleMessageConsumer.SubscribeTopics([]string{"telemetry-topic"}, nil)
	if err != nil {
		log.Fatalf("Невозможно подписаться на топик: %s\n", err)
	}
	run := true
	for run {
		select {
		case sig := <-sigchan:
			fmt.Printf("Передан сигнал %v: приложение останавливается\n", sig)
			run = false
		default:
			ev := SingleMessageConsumer.Poll(timeoutMs)

			if ev == nil {
				continue
			}

			switch e := ev.(type) {

			case *kafka.Message:
				telemetry := OilWellTelemetry{}
				err := json.Unmarshal(e.Value, &telemetry)
				if err != nil {
					fmt.Printf("Ошибка десериализации: %s\n", err)
				} else {

					fmt.Printf("Получено событие телеметрии: well=%s, sensor=%d, metric=%s, value=%.2f %s\n",
						telemetry.WellID, telemetry.SensorID, telemetry.Metric, telemetry.Value, telemetry.Unit)
				}

			case kafka.Error:
				fmt.Fprintf(os.Stderr, "Kafka error: %v\n", e)

			}
		}
	}
}
