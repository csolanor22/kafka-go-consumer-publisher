package domain

import "time"

// User representa la entidad de usuario en el dominio
type User struct {
	ID        int       `json:"id"`
	Name      string    `json:"name"`
	Email     string    `json:"email"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// UserRepository define la interfaz para el repositorio de usuarios
type UserRepository interface {
	Create(user *User) error
	GetByID(id int) (*User, error)
	GetAll() ([]*User, error)
	Update(user *User) error
	Delete(id int) error
}

