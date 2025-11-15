package main

import (
	"first-project/internal/http/handlers"
	"first-project/internal/http/router"
	"first-project/internal/infrastructure/kafka"
	"first-project/internal/infrastructure/repository"
	"first-project/internal/usecase"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
)

const (
	kafkaBroker = "kafka:9093"
	kafkaTopic  = "user-events"
)

func main() {
	// Obtener broker de Kafka desde variable de entorno o usar default
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = kafkaBroker
	}

	// Inicializar Kafka Producer
	kafkaProducer := kafka.NewKafkaProducer(broker)
	defer kafkaProducer.Close()

	// Inicializar repositorio (infraestructura)
	userRepo := repository.NewInMemoryUserRepository()

	// Inicializar casos de uso con el producer
	userUseCase := usecase.NewUserUseCase(userRepo, kafkaProducer, kafkaTopic)

	// Inicializar handlers
	userHandler := handlers.NewUserHandler(userUseCase)
	messageHandler := handlers.NewMessageHandler(kafkaProducer)

	// Configurar router
	r := router.NewRouter(userHandler, messageHandler)

	// Inicializar Kafka Consumer
	kafkaConsumer := kafka.NewKafkaConsumer(broker)
	eventHandler := kafka.NewEventHandler()

	// Iniciar consumer en una goroutine
	go func() {
		if err := kafkaConsumer.Consume(kafkaTopic, eventHandler.HandleEvent); err != nil {
			log.Printf("Error consuming messages: %v", err)
		}
	}()

	// Configurar cierre graceful
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Iniciar servidor HTTP en una goroutine
	server := &http.Server{
		Addr:    ":8080",
		Handler: r,
	}

	go func() {
		log.Println("Server starting on :8080")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("Server failed to start:", err)
		}
	}()

	// Esperar señal de cierre
	<-sigChan
	log.Println("Shutting down server...")

	// Cerrar consumer
	if err := kafkaConsumer.Close(); err != nil {
		log.Printf("Error closing consumer: %v", err)
	}

	// Cerrar producer
	if err := kafkaProducer.Close(); err != nil {
		log.Printf("Error closing producer: %v", err)
	}

	log.Println("Server stopped")
}
