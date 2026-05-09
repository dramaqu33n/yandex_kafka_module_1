package main

import (
	"encoding/json"
	"fmt"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"log"
	"math/rand"
	"time"
)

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
	// Три скважины оснащены датчиками температуры и давления
	wells := []string{"well-01", "well-02", "well-03"}
	metrics := []string{"temperature", "pressure"}
	units := []string{"celsius", "bar"}

	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "kafka-0:9092,kafka-1:9092,kafka-2:9092",
		"acks":              "all",
		"retries":           5,
	})
	if err != nil {
		log.Fatalf("Невозможно создать продюсера: %s\n", err)
	}
	log.Printf("Продюсер создан %v\n", p)
	defer p.Close()
	topic := "telemetry-topic"
	deliveryChan := make(chan kafka.Event, 100)
	go func() {
		for e := range deliveryChan {
			m := e.(*kafka.Message)
			if m.TopicPartition.Error != nil {
				fmt.Printf("Ошибка доставки сообщения: %v\n", m.TopicPartition.Error)
			}
		}
	}()

	for i := 1; i <= 100; i++ {
		metricType := rand.Intn(2)
		telemetry := OilWellTelemetry{
			WellID:    wells[rand.Intn(len(wells))],
			SensorID:  rand.Intn(100) + 1,
			Metric:    metrics[metricType],
			Value:     rand.Float64() * 100,
			Unit:      units[metricType],
			Timestamp: time.Now().Unix(),
		}
		telemetryJson, err := json.Marshal(telemetry)
		if err != nil {
			fmt.Printf("Невозможно сериализовать сообщение: %s\n", err)
			continue
		}

		err = p.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{
				Topic:     &topic,
				Partition: kafka.PartitionAny,
			},
			Value: telemetryJson,
		}, deliveryChan)
		if err != nil {
			fmt.Printf("Ошибка отправки: %v\n", err)
		}
		fmt.Printf("Отправлено: well=%s, sensor=%d, metric=%s, value=%.2f %s\n",
			telemetry.WellID, telemetry.SensorID, telemetry.Metric, telemetry.Value, telemetry.Unit)

		time.Sleep(100 * time.Millisecond)
	}
	p.Flush(1000)
	close(deliveryChan)
}
