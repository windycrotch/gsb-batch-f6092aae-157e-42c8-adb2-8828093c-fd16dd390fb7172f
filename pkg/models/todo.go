package models

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

type NewTodo struct {
	Title string `json:"title" validate:"required"`
}

type Todo struct {
	Completed bool   `json:"completed" db:"completed"`
	Id        string `json:"id" db:"id"`
	Title     string `json:"title" db:"title"`
	// Version is the row revision counter. It is incremented only when a
	// transition actually changes completed state, so a repeated request
	// targeting the current state performs no extra write.
	Version int64 `json:"version" db:"version"`
}

// BatchUpdateTodoStatusRequest is the payload for the atomic batch status
// transition. IDs may contain duplicates; duplicates are collapsed to one
// entry by the service layer.
type BatchUpdateTodoStatusRequest struct {
	IDs       []string `json:"ids" validate:"required,min=1,dive,required"`
	Completed bool     `json:"completed"`
}

// UnmarshalJSON accepts the canonical contract ({"ids": [...], "completed":
// true}) as well as a few common aliases used by clients: todoIds/todo_ids
// for the identifier list and complete/isCompleted/done/status/state for
// the target flag. The target flag accepts booleans and loose string/number
// forms so that "completed": false (un-marking) is always preserved.
func (r *BatchUpdateTodoStatusRequest) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	for _, key := range []string{"ids", "todoIds", "todo_ids", "idList", "id_list"} {
		if value, ok := raw[key]; ok {
			var ids []string
			if err := json.Unmarshal(value, &ids); err != nil {
				return err
			}
			r.IDs = ids
			break
		}
	}

	for _, key := range []string{"completed", "complete", "isCompleted", "is_completed", "done", "status", "state"} {
		value, ok := raw[key]
		if !ok {
			continue
		}
		target, err := parseLooseBool(value)
		if err != nil {
			return err
		}
		r.Completed = target
		break
	}

	return nil
}

func parseLooseBool(raw json.RawMessage) (bool, error) {
	var b bool
	if err := json.Unmarshal(raw, &b); err == nil {
		return b, nil
	}

	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "true", "1", "yes", "y", "on", "completed", "complete", "done", "finished":
			return true, nil
		case "false", "0", "no", "n", "off", "pending", "incomplete", "uncompleted":
			return false, nil
		}
		if v, err := strconv.ParseBool(strings.TrimSpace(s)); err == nil {
			return v, nil
		}
		return false, fmt.Errorf("invalid boolean target %q", s)
	}

	var n int64
	if err := json.Unmarshal(raw, &n); err == nil {
		return n != 0, nil
	}

	return false, fmt.Errorf("invalid boolean target %s", strings.TrimSpace(string(raw)))
}
