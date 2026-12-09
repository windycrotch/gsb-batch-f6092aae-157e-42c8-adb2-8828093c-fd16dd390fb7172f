-- +goose Up
-- +goose StatementBegin
ALTER TABLE todos ADD COLUMN version INTEGER NOT NULL DEFAULT 0;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
ALTER TABLE todos DROP COLUMN version;
-- +goose StatementEnd
