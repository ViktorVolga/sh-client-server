package main

import (
	"log"
	"net/http"
	"time"

	messagehandler "sh-client-server/messageHandler"

	"github.com/IBM/sarama"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func createConsumerConfig() *sarama.Config {
	config := sarama.NewConfig()
	config.Version = sarama.V2_5_0_0 // Укажите версию Kafka
	config.Consumer.Return.Errors = true
	return config
}

func handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("Error while connecting", err)
		return
	}
	defer conn.Close()

	//temperature := 25.5

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	brokers := []string{"localhost:9092"}

	consumer, err := sarama.NewConsumer(brokers, createConsumerConfig())
	if err != nil {
		log.Fatalf("Error while creating kafka consumer: %v", err)
	}
	defer consumer.Close()

	partitionConsumer, err := consumer.ConsumePartition("temperature", 0, sarama.OffsetNewest)
	if err != nil {
		log.Fatalf("Error with gettin consume partition : %v", err)
	}
	defer partitionConsumer.Close()

	// Читаем сообщения из топика

	//for {
	//	select {
	//	case msg := <-partitionConsumer.Messages():
	//		log.Printf("Получено сообщение: ключ = %s, значение = %s, раздел = %d, offset = %d\n",
	//			string(msg.Key), string(msg.Value), msg.Partition, msg.Offset)
	//	case err := <-partitionConsumer.Errors():
	//		log.Printf("Ошибка при чтении сообщения: %v\n", err)
	//	case <-signals:
	//		log.Println("Завершение работы...")
	//		return
	//	}
	//}
	for {
		select {
		//case <-ticker.C:
		//	err := conn.WriteJSON(map[string]interface{}{
		//		"temperature": temperature,
		//		"timestamp":   time.Now().Format(time.RFC3339),
		//	})
		//	if err != nil {
		//		log.Println("Error while sending data", err)
		//		return
		//	}
		case msg := <-partitionConsumer.Messages():
			temperature, err := messagehandler.NewTemperatureMessage(msg.Value)
			if err != nil {
				log.Println("can't read temperature from message", err)
			}
			unixTime := temperature.GetMTimeStamp()
			tm := time.Unix(int64(unixTime)/1000, 0)
			formattedTime := tm.Format("02-01-2006 15:04:05")
			err1 := conn.WriteJSON(map[string]interface{}{
				"temperature": temperature.GetMTemperature(),
				"timestamp":   formattedTime,
				"deviceId":    temperature.GetMDeviceId(),
				"sensorId":    temperature.GetMSensorId(),
			})
			if err1 != nil {
				log.Println("can't send temperature to the client", err1)
			}
		}
	}
}

func main() {
	http.HandleFunc("/ws", handleWebSocket)

	log.Println("Server started on http://localhost:8080")
	http.ListenAndServe(":8080", nil)
}
