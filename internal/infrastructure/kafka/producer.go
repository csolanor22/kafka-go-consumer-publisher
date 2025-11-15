package kafka

import (
	"context"
	"encoding/json"
	"first-project/internal/domain"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaProducer implementa MessageProducer usando Kafka
type KafkaProducer struct {
	writer *kafka.Writer
}

// NewKafkaProducer crea una nueva instancia de KafkaProducer
func NewKafkaProducer(broker string) *KafkaProducer {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(broker),
		Balancer:     &kafka.LeastBytes{},
		WriteTimeout: 10 * time.Second,
		RequiredAcks: kafka.RequireOne,
	}

	return &KafkaProducer{
		writer: writer,
	}
}

// Publish publica un evento en un topic de Kafka
func (p *KafkaProducer) Publish(topic string, event *domain.Event) error {
	eventJSON, err := json.Marshal(event)
	if err != nil {
		return err
	}

	message := kafka.Message{
		Key:   []byte(string(event.Type)),
		Value: eventJSON,
		Time:  time.Now(),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := p.writer.WriteMessages(ctx, kafka.Message{
		Topic: topic,
		Key:   message.Key,
		Value: message.Value,
		Time:  message.Time,
	}); err != nil {
		log.Printf("Error publishing message to topic %s: %v", topic, err)
		return err
	}

	log.Printf("Message published to topic %s: %s", topic, string(eventJSON))
	return nil
}

// Close cierra la conexión del producer
func (p *KafkaProducer) Close() error {
	return p.writer.Close()
}

