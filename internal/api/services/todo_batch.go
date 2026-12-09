package services

import (
	"blaze/internal/api/domain"
	"blaze/pkg/models"
	"blaze/pkg/storage"
	"context"
	"errors"
)

// BatchUpdateTodoStatus applies one target completion state to a group of
// todo ids. Duplicate ids are treated as a single entry (first occurrence
// wins for response ordering). The storage layer provides the atomic
// all-or-nothing transaction; this layer owns the business normalization
// and error translation.
func (s *TodoService) BatchUpdateTodoStatus(ctx context.Context, request models.BatchUpdateTodoStatusRequest) ([]models.Todo, error) {
	ids := DedupeIDs(request.IDs)
	if len(ids) == 0 {
		return nil, domain.ErrInvalidBatch
	}

	todos, err := s.todoDb.BatchUpdateTodoStatus(ctx, ids, request.Completed)
	if err != nil {
		if errors.Is(err, storage.ErrTodoNotFound) {
			return nil, domain.ErrTodoNotFound
		}
		return nil, err
	}

	return todos, nil
}

// DeleteTodo removes a single todo and translates the storage not-found
// sentinel into the domain error mapped to HTTP 404.
func (s *TodoService) DeleteTodo(ctx context.Context, id string) error {
	if id == "" {
		return domain.ErrTodoNotFound
	}

	err := s.todoDb.DeleteTodoById(ctx, id)
	if err != nil {
		if errors.Is(err, storage.ErrTodoNotFound) {
			return domain.ErrTodoNotFound
		}
		return err
	}
	return nil
}

// DedupeIDs returns ids with duplicates removed while preserving the order
// of first appearance.
func DedupeIDs(ids []string) []string {
	seen := make(map[string]struct{}, len(ids))
	result := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	return result
}
