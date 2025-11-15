package handlers

import (
	"encoding/json"
	"first-project/internal/domain"
	"first-project/internal/http/dto"
	"first-project/pkg/utils"
	"net/http"
	"time"
)

// MessageHandler maneja las peticiones HTTP relacionadas con mensajes de Kafka
type MessageHandler struct {
	producer domain.MessageProducer
}

// NewMessageHandler crea una nueva instancia de MessageHandler
func NewMessageHandler(producer domain.MessageProducer) *MessageHandler {
	return &MessageHandler{
		producer: producer,
	}
}

// SendMessage maneja el envío de un mensaje a Kafka
func (h *MessageHandler) SendMessage(w http.ResponseWriter, r *http.Request) {
	var req dto.SendMessageRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		utils.ErrorResponse(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	// Validar que el topic no esté vacío
	if req.Topic == "" {
		utils.ErrorResponse(w, http.StatusBadRequest, "Topic is required")
		return
	}

	if req.Type == "" {
		utils.ErrorResponse(w, http.StatusBadRequest, "Type is required")
		return
	}

	// Crear el evento
	event := &domain.Event{
		Type:      domain.EventType(req.Type),
		Payload:   req.Payload,
		Timestamp: time.Now().Unix(),
	}

	// Publicar el mensaje
	if err := h.producer.Publish(req.Topic, event); err != nil {
		utils.ErrorResponse(w, http.StatusInternalServerError, "Error publishing message: "+err.Error())
		return
	}

	utils.SuccessResponse(w, http.StatusOK, "Message sent successfully", map[string]interface{}{
		"topic":     req.Topic,
		"type":      req.Type,
		"timestamp": event.Timestamp,
	})
}
