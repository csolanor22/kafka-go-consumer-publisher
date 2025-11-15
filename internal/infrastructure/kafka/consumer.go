package kafka

import (
	"context"
	"encoding/json"
	"first-project/internal/domain"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaConsumer implementa MessageConsumer usando Kafka
type KafkaConsumer struct {
	reader *kafka.Reader
	broker string
}

// NewKafkaConsumer crea una nueva instancia de KafkaConsumer
func NewKafkaConsumer(broker string) *KafkaConsumer {
	return &KafkaConsumer{
		broker: broker,
	}
}

// Consume consume mensajes de un topic de Kafka
func (c *KafkaConsumer) Consume(topic string, handler func(event *domain.Event) error) error {
	// Crear el reader para el topic
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{c.broker},
		Topic:          topic,
		GroupID:        "user-service-group",
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: time.Second,
		StartOffset:    kafka.LastOffset,
	})

	c.reader = reader

	// Manejar señales para cerrar gracefully
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down consumer...")
		reader.Close()
	}()

	log.Printf("Starting to consume messages from topic: %s", topic)

	ctx := context.Background()
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			log.Printf("Error fetching message: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		var event domain.Event
		if err := json.Unmarshal(message.Value, &event); err != nil {
			log.Printf("Error unmarshaling message: %v", err)
			reader.CommitMessages(ctx, message)
			continue
		}

		log.Printf("Received message: %s", string(message.Value))

		// Procesar el evento
		if err := handler(&event); err != nil {
			log.Printf("Error processing event: %v", err)
			// En producción, podrías implementar un dead letter queue aquí
		} else {
			// Commit solo si se procesó correctamente
			if err := reader.CommitMessages(ctx, message); err != nil {
				log.Printf("Error committing message: %v", err)
			}
		}
	}
}

// Close cierra la conexión del consumer
func (c *KafkaConsumer) Close() error {
	if c.reader != nil {
		return c.reader.Close()
	}
	return nil
}

