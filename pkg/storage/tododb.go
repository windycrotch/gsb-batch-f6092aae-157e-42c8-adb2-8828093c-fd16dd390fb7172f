package storage

import (
	"blaze/pkg/models"
	"context"
	"database/sql"
	"errors"
	"sync"

	"github.com/jmoiron/sqlx"
)

type TodoStorage struct {
	db *sqlx.DB

	// writeMu serializes mutating operations (batch transition and delete)
	// inside this process. SQLite is a single-writer database; holding this
	// lock across the whole check-and-write transaction makes concurrent
	// batches and deletes linearizable without SQLITE_BUSY errors. The
	// batch transaction itself also uses BEGIN IMMEDIATE so the guarantee
	// holds across separate processes/connections as well.
	writeMu sync.Mutex
}

func NewTodoStorage(db *sql.DB) *TodoStorage {
	client := sqlx.NewDb(db, "sqlite3")
	return &TodoStorage{db: client}
}

func (s *TodoStorage) GetTodos(ctx context.Context) ([]models.Todo, error) {
	query := `SELECT id, title, completed, version FROM todos ORDER BY rowid`

	todos := []models.Todo{}
	err := s.db.SelectContext(ctx, &todos, query)
	if err != nil {
		return nil, err
	}
	return todos, nil
}

func (s *TodoStorage) GetTodoById(ctx context.Context, id string) (models.Todo, error) {
	query := `
		SELECT id, title, completed, version
		FROM todos WHERE id = ?
	`

	todo := models.Todo{}
	err := s.db.GetContext(ctx, &todo, query, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return models.Todo{}, ErrTodoNotFound
		}
		return models.Todo{}, err
	}
	return todo, nil
}

func (s *TodoStorage) CreateTodo(ctx context.Context, newTodo models.Todo) error {
	query := `
		INSERT INTO todos (id, title, completed) 
		VALUES (:id, :title, :completed)
	`

	_, err := s.db.NamedExecContext(ctx, query, &newTodo)
	if err != nil {
		return err
	}
	return nil
}

func (s *TodoStorage) UpdateTodoStatus(ctx context.Context, id string, completed bool) error {
	query := `UPDATE todos SET completed = ?, version = version + 1 WHERE id = ? AND completed <> ?`

	_, err := s.db.ExecContext(ctx, query, completed, id, completed)
	return err
}

// DeleteTodoById removes a single todo. It returns ErrTodoNotFound when no
// row matches the id, so callers can map the outcome to HTTP 404.
func (s *TodoStorage) DeleteTodoById(ctx context.Context, id string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	query := `DELETE FROM todos WHERE id = ?`

	result, err := s.db.ExecContext(ctx, query, id)
	if err != nil {
		return err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrTodoNotFound
	}
	return nil
}
