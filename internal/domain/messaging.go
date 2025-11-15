package domain

// MessageProducer define la interfaz para publicar mensajes
type MessageProducer interface {
	Publish(topic string, event *Event) error
	Close() error
}

// MessageConsumer define la interfaz para consumir mensajes
type MessageConsumer interface {
	Consume(topic string, handler func(event *Event) error) error
	Close() error
}

