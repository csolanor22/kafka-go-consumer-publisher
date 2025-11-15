package dto

// SendMessageRequest representa la petición para enviar un mensaje a Kafka
type SendMessageRequest struct {
	Topic   string      `json:"topic" binding:"required"`
	Type    string      `json:"type" binding:"required"`
	Payload interface{} `json:"payload" binding:"required"`
}
