/* ============================================================================
   Section 10.2 : Clean architecture / hexagonale en Go (sans sur-ingénierie)
   Description : L'adaptateur « DRIVEN » de persistance DURABLE sans base
                 externe — un journal JSONL « append-only » : chaque Save
                 ajoute UNE ligne (création ou changement de statut), donc
                 l'écriture reste O(1) quel que soit le nombre de commandes.
                 Au démarrage, le journal est rejoué pour reconstruire les
                 index en mémoire : les commandes et leurs statuts (y compris
                 « annulée ») survivent au redémarrage du processus.
                 L'écriture disque précède la mise à jour des index : si le
                 disque échoue, Save retourne une erreur et rien n'apparaît
                 comme persisté. Le fichier est vidé (flush) à chaque écriture.
   Fichier source : 02-clean-architecture.md
   ============================================================================ */

package filestore

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/exemple/hexagonal/internal/orders"
)

// record est la ligne JSON persistée (le DTO de stockage, propre à l'adaptateur).
type record struct {
	ID        string    `json:"id"`
	Customer  string    `json:"customer"`
	Total     int64     `json:"total_cents"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	IdemKey   string    `json:"idem_key"`
}

// OrderRepo satisfait implicitement orders.Repository.
type OrderRepo struct {
	mu      sync.Mutex
	file    *os.File
	buf     *bufio.Writer
	byID    map[string]orders.Order
	byIdemK map[string]orders.Order
}

// Open ouvre (ou crée) le journal et rejoue son contenu : l'état survit au
// redémarrage, les commandes annulées RESTENT annulées.
func Open(path string) (*OrderRepo, error) {
	r := &OrderRepo{
		byID:    map[string]orders.Order{},
		byIdemK: map[string]orders.Order{},
	}

	// 1. Rejouer le journal existant (s'il existe).
	if f, err := os.Open(path); err == nil {
		err = r.replay(f)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("relecture du journal %s : %w", path, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	// 2. Rouvrir en ajout pour les écritures à venir.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	r.file = f
	r.buf = bufio.NewWriter(f)
	return r, nil
}

// Close vide le tampon et ferme le fichier.
func (r *OrderRepo) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.buf.Flush(); err != nil {
		return err
	}
	return r.file.Close()
}

func (r *OrderRepo) replay(rd io.Reader) error {
	dec := json.NewDecoder(rd)
	for {
		var rec record
		if err := dec.Decode(&rec); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		r.apply(toOrder(rec))
	}
}

// apply met à jour les index (appelé sous verrou, ou au chargement).
func (r *OrderRepo) apply(o orders.Order) {
	r.byID[o.ID] = o
	r.byIdemK[o.IdemKey] = o
}

func (r *OrderRepo) ByID(_ context.Context, id string) (orders.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	o, ok := r.byID[id]
	if !ok {
		return orders.Order{}, orders.ErrNotFound
	}
	return o, nil
}

func (r *OrderRepo) ByIdempotencyKey(_ context.Context, key string) (orders.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	o, ok := r.byIdemK[key]
	if !ok {
		return orders.Order{}, orders.ErrNotFound
	}
	return o, nil
}

// Save persiste D'ABORD, puis met à jour les index : jamais de commande
// « réussie » qui ne serait pas réellement enregistrée.
func (r *OrderRepo) Save(_ context.Context, o orders.Order) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	line, err := json.Marshal(toRecord(o))
	if err != nil {
		return err
	}
	if _, err := r.buf.Write(append(line, '\n')); err != nil {
		return err
	}
	if err := r.buf.Flush(); err != nil { // données remises à l'OS : survit au redémarrage
		return err
	}
	r.apply(o)
	return nil
}

func toRecord(o orders.Order) record {
	return record{
		ID:        o.ID,
		Customer:  o.Customer,
		Total:     o.Total,
		Status:    o.Status,
		CreatedAt: o.CreatedAt,
		IdemKey:   o.IdemKey,
	}
}

func toOrder(rec record) orders.Order {
	return orders.Order{
		ID:        rec.ID,
		Customer:  rec.Customer,
		Total:     rec.Total,
		Status:    rec.Status,
		CreatedAt: rec.CreatedAt,
		IdemKey:   rec.IdemKey,
	}
}
