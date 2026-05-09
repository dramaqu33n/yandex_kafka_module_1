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
	BatchMessageConsumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  "kafka-0:9092,kafka-1:9092,kafka-2:9092",
		"group.id":           "batch-message-group",
		"session.timeout.ms": 6000,
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": false,
		"fetch.min.bytes":    1024, // брокер не ответит консьюмеру, пока не накопит 1024 байт данных
		"fetch.max.wait.ms":  500,  // но по истечении 500 мс ответит, даже если не накопил
	})
	if err != nil {
		log.Fatalf("Невозможно создать консьюмера: %s\n", err)
	}
	defer BatchMessageConsumer.Close()
	err = BatchMessageConsumer.SubscribeTopics([]string{"telemetry-topic"}, nil)
	if err != nil {
		log.Fatalf("Невозможно подписаться на топик: %s\n", err)
	}

	batch := make([]*kafka.Message, 0, 10)
	run := true
	for run {
		select {
		case sig := <-sigchan:
			fmt.Printf("Передан сигнал %v: приложение останавливается\n", sig)
			run = false
		default:
			ev := BatchMessageConsumer.Poll(timeoutMs)
			if ev == nil {
				continue
			}
			switch e := ev.(type) {
			case *kafka.Message:
				batch = append(batch, e)
				if len(batch) >= 10 {
					for _, e := range batch {
						telemetry := OilWellTelemetry{}
						err := json.Unmarshal(e.Value, &telemetry)
						if err != nil {
							fmt.Printf("Ошибка десериализации: %s\n", err)
						} else {

							fmt.Printf("Получено событие телеметрии: well=%s, sensor=%d, metric=%s, value=%.2f %s\n",
								telemetry.WellID, telemetry.SensorID, telemetry.Metric, telemetry.Value, telemetry.Unit)
						}
					}
					_, err := BatchMessageConsumer.Commit()
					if err != nil {
						log.Printf("Ошибка при коммите: %v", err)
					}
					batch = batch[:0]
				}
			case kafka.Error:
				fmt.Fprintf(os.Stderr, "%% Error: %v: %v\n", e.Code(), e)
			default:
				fmt.Printf("Другие события %v\n", e)
			}
		}
	}
}
