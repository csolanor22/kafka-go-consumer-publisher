package usecase

import (
	"errors"
	"first-project/internal/domain"
	"time"
)

// UserUseCase define los casos de uso para usuarios
type UserUseCase struct {
	userRepo      domain.UserRepository
	eventProducer domain.MessageProducer
	topic         string
}

// NewUserUseCase crea una nueva instancia de UserUseCase
func NewUserUseCase(userRepo domain.UserRepository, eventProducer domain.MessageProducer, topic string) *UserUseCase {
	return &UserUseCase{
		userRepo:      userRepo,
		eventProducer: eventProducer,
		topic:         topic,
	}
}

// CreateUser crea un nuevo usuario
func (uc *UserUseCase) CreateUser(name, email string) (*domain.User, error) {
	if name == "" {
		return nil, errors.New("name is required")
	}
	if email == "" {
		return nil, errors.New("email is required")
	}

	user := &domain.User{
		Name:      name,
		Email:     email,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	if err := uc.userRepo.Create(user); err != nil {
		return nil, err
	}

	// Publicar evento de usuario creado
	uc.publishUserEvent(domain.EventUserCreated, user)

	return user, nil
}

// GetUserByID obtiene un usuario por su ID
func (uc *UserUseCase) GetUserByID(id int) (*domain.User, error) {
	if id <= 0 {
		return nil, errors.New("invalid user ID")
	}

	return uc.userRepo.GetByID(id)
}

// GetAllUsers obtiene todos los usuarios
func (uc *UserUseCase) GetAllUsers() ([]*domain.User, error) {
	return uc.userRepo.GetAll()
}

// UpdateUser actualiza un usuario existente
func (uc *UserUseCase) UpdateUser(id int, name, email string) (*domain.User, error) {
	if id <= 0 {
		return nil, errors.New("invalid user ID")
	}

	user, err := uc.userRepo.GetByID(id)
	if err != nil {
		return nil, err
	}

	if name != "" {
		user.Name = name
	}
	if email != "" {
		user.Email = email
	}
	user.UpdatedAt = time.Now()

	if err := uc.userRepo.Update(user); err != nil {
		return nil, err
	}

	// Publicar evento de usuario actualizado
	uc.publishUserEvent(domain.EventUserUpdated, user)

	return user, nil
}

// DeleteUser elimina un usuario
func (uc *UserUseCase) DeleteUser(id int) error {
	if id <= 0 {
		return errors.New("invalid user ID")
	}

	// Obtener el usuario antes de eliminarlo para el evento
	user, err := uc.userRepo.GetByID(id)
	if err != nil {
		return err
	}

	if err := uc.userRepo.Delete(id); err != nil {
		return err
	}

	// Publicar evento de usuario eliminado
	uc.publishUserEvent(domain.EventUserDeleted, user)

	return nil
}

// publishUserEvent publica un evento relacionado con un usuario
func (uc *UserUseCase) publishUserEvent(eventType domain.EventType, user *domain.User) {
	if uc.eventProducer == nil {
		return
	}

	payload := domain.UserEventPayload{
		ID:        user.ID,
		Name:      user.Name,
		Email:     user.Email,
		CreatedAt: user.CreatedAt.Format(time.RFC3339),
		UpdatedAt: user.UpdatedAt.Format(time.RFC3339),
	}

	event := &domain.Event{
		Type:      eventType,
		Payload:   payload,
		Timestamp: time.Now().Unix(),
	}

	if err := uc.eventProducer.Publish(uc.topic, event); err != nil {
		// Log error pero no fallar la operación principal
		// En producción, podrías usar un logger estructurado aquí
	}
}

