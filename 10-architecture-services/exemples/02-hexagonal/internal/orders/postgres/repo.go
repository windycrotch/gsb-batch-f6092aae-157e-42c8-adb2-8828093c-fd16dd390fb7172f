/* ============================================================================
   Section 10.2 : Clean architecture / hexagonale en Go (sans sur-ingénierie)
   Description : L'adaptateur « DRIVEN » (piloté par le domaine) — il vit
                 dans son propre package, importe le domaine (jamais
                 l'inverse), satisfait le port orders.Repository
                 IMPLICITEMENT (aucun « implements »), et TRADUIT les
                 erreurs d'infrastructure en erreurs du domaine
                 (sql.ErrNoRows → orders.ErrNotFound). Compilé dans ce
                 projet ; l'exécution réelle contre PostgreSQL relève du
                 module 7 (le SQL est identique).
                 Schéma attendu :
                   CREATE TABLE orders (
                     id         TEXT PRIMARY KEY,
                     customer   TEXT        NOT NULL,
                     total      BIGINT      NOT NULL,
                     status     TEXT        NOT NULL DEFAULT 'active',
                     created_at TIMESTAMPTZ NOT NULL,
                     idem_key   TEXT        NOT NULL UNIQUE
                   );
                 L'UNIQUE sur idem_key est le filet de sécurité côté base de
                 l'idempotence ; Save est un UPSERT pour permettre l'annulation.
   Fichier source : 02-clean-architecture.md
   ============================================================================ */

package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/exemple/hexagonal/internal/orders"
)

type OrderRepo struct{ db *sql.DB }

func NewOrderRepo(db *sql.DB) *OrderRepo { return &OrderRepo{db: db} }

// OrderRepo satisfait implicitement orders.Repository — aucune déclaration « implements ».
func (r *OrderRepo) ByID(ctx context.Context, id string) (orders.Order, error) {
	return r.scanOne(r.db.QueryRowContext(ctx,
		`SELECT id, customer, total, status, created_at, idem_key
		   FROM orders WHERE id = $1`, id))
}

func (r *OrderRepo) ByIdempotencyKey(ctx context.Context, key string) (orders.Order, error) {
	return r.scanOne(r.db.QueryRowContext(ctx,
		`SELECT id, customer, total, status, created_at, idem_key
		   FROM orders WHERE idem_key = $1`, key))
}

func (r *OrderRepo) scanOne(row *sql.Row) (orders.Order, error) {
	var o orders.Order
	err := row.Scan(&o.ID, &o.Customer, &o.Total, &o.Status, &o.CreatedAt, &o.IdemKey)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return orders.Order{}, orders.ErrNotFound // erreur infra → erreur domaine
	case err != nil:
		return orders.Order{}, err
	}
	return o, nil
}

// Save est un UPSERT : création à la première écriture, mise à jour du statut
// ensuite (annulation). L'échec de la contrainte UNIQUE sur idem_key remonte
// comme erreur — jamais de doublon silencieux.
func (r *OrderRepo) Save(ctx context.Context, o orders.Order) error {
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO orders (id, customer, total, status, created_at, idem_key)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status`,
		o.ID, o.Customer, o.Total, o.Status, o.CreatedAt, o.IdemKey)
	return err
}
