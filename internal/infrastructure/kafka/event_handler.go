package kafka

import (
	"encoding/json"
	"first-project/internal/domain"
	"log"
)

// EventHandler maneja los eventos recibidos de Kafka
type EventHandler struct {
	// Aquí puedes agregar dependencias necesarias para procesar eventos
	// Por ejemplo: otros repositorios, servicios, etc.
}

// NewEventHandler crea una nueva instancia de EventHandler
func NewEventHandler() *EventHandler {
	return &EventHandler{}
}

// HandleEvent procesa un evento recibido de Kafka
func (h *EventHandler) HandleEvent(event *domain.Event) error {
	log.Printf("Processing event: %s", event.Type)

	switch event.Type {
	case domain.EventUserCreated:
		return h.handleUserCreated(event)
	case domain.EventUserUpdated:
		return h.handleUserUpdated(event)
	case domain.EventUserDeleted:
		return h.handleUserDeleted(event)
	default:
		log.Printf("Unknown event type: %s", event.Type)
		return nil
	}
}

// handleUserCreated procesa el evento de usuario creado
func (h *EventHandler) handleUserCreated(event *domain.Event) error {
	var payload domain.UserEventPayload
	payloadBytes, err := json.Marshal(event.Payload)
	if err != nil {
		return err
	}

	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		return err
	}

	log.Printf("User created event received - ID: %d, Name: %s, Email: %s",
		payload.ID, payload.Name, payload.Email)

	// Aquí puedes agregar lógica adicional:
	// - Enviar email de bienvenida
	// - Crear registro en otro sistema
	// - Actualizar cache
	// - etc.

	return nil
}

// handleUserUpdated procesa el evento de usuario actualizado
func (h *EventHandler) handleUserUpdated(event *domain.Event) error {
	var payload domain.UserEventPayload
	payloadBytes, err := json.Marshal(event.Payload)
	if err != nil {
		return err
	}

	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		return err
	}

	log.Printf("User updated event received - ID: %d, Name: %s, Email: %s",
		payload.ID, payload.Name, payload.Email)

	// Aquí puedes agregar lógica adicional

	return nil
}

// handleUserDeleted procesa el evento de usuario eliminado
func (h *EventHandler) handleUserDeleted(event *domain.Event) error {
	var payload domain.UserEventPayload
	payloadBytes, err := json.Marshal(event.Payload)
	if err != nil {
		return err
	}

	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		return err
	}

	log.Printf("User deleted event received - ID: %d, Name: %s, Email: %s",
		payload.ID, payload.Name, payload.Email)

	// Aquí puedes agregar lógica adicional:
	// - Limpiar datos relacionados
	// - Notificar a otros servicios
	// - etc.

	return nil
}

