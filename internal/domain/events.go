package domain

// EventType representa el tipo de evento
type EventType string

const (
	EventUserCreated EventType = "user.created"
	EventUserUpdated EventType = "user.updated"
	EventUserDeleted EventType = "user.deleted"
)

// Event representa un evento de dominio
type Event struct {
	Type      EventType   `json:"type"`
	Payload   interface{}  `json:"payload"`
	Timestamp int64       `json:"timestamp"`
}

// UserEventPayload representa el payload de eventos relacionados con usuarios
type UserEventPayload struct {
	ID        int    `json:"id"`
	Name      string `json:"name"`
	Email     string `json:"email"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
}

