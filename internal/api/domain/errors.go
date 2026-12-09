package domain

import (
	"errors"
)

var (
	ErrTodoNotFound = errors.New("todo not found")
	// ErrInvalidBatch is returned when a batch request is semantically
	// invalid (e.g. an empty identifier list after decoding).
	ErrInvalidBatch = errors.New("invalid batch todo request")
)
