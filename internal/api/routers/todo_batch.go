package routers

import (
	"blaze/internal/api/services"
	"blaze/pkg/httpx"
	"blaze/pkg/models"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/render"
)

// MountTodoBatchRoutes registers the batch status transition and the
// single-todo deletion endpoints added to the todo API.
//
//	POST   /todos/batch          atomic batch status transition
//	POST   /todos/batch-status   alias for clients using a descriptive path
//	DELETE /todos/{id}           delete one todo
func MountTodoBatchRoutes(router chi.Router, errMap httpx.ApiErrorMap, todoService *services.TodoService) {
	batchHandler := BatchUpdateTodoStatusHandler(errMap, todoService)
	router.Post("/todos/batch", batchHandler)
	router.Post("/todos/batch-status", batchHandler)

	router.Delete("/todos/{id}", DeleteTodoHandler(errMap, todoService))
}

// BatchUpdateTodoStatusHandler decodes the batch request and returns the
// latest state of every requested todo (de-duplicated, in request order)
// after the atomic transition. A missing id makes the service reject the
// whole batch with 404 and no change is persisted.
func BatchUpdateTodoStatusHandler(errMap httpx.ApiErrorMap, todoService *services.TodoService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()

		request, err := httpx.DecodeBody[models.BatchUpdateTodoStatusRequest](r)
		if err != nil {
			httpx.RenderError(w, r, errMap, err)
			return
		}

		todos, err := todoService.BatchUpdateTodoStatus(ctx, request)
		if err != nil {
			httpx.RenderError(w, r, errMap, err)
			return
		}

		render.JSON(w, r, todos)
	}
}

// DeleteTodoHandler removes a single todo. Unknown ids yield 404; a
// successful deletion answers 204 No Content.
func DeleteTodoHandler(errMap httpx.ApiErrorMap, todoService *services.TodoService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		id := chi.URLParam(r, "id")

		if err := todoService.DeleteTodo(ctx, id); err != nil {
			httpx.RenderError(w, r, errMap, err)
			return
		}

		w.WriteHeader(http.StatusNoContent)
	}
}
