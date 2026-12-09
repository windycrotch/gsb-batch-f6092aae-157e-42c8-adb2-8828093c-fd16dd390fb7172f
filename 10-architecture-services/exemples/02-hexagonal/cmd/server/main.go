/* ============================================================================
   Section 10.2 : Clean architecture / hexagonale en Go (sans sur-ingénierie)
   Description : Le composition root — lui-même un adaptateur : il relie le
                 monde extérieur au domaine par de simples constructeurs,
                 AUCUN framework d'injection. La démo prouve : (1) la
                 satisfaction IMPLICITE du port par les adaptateurs
                 (PostgreSQL ET fichier JSONL : les lignes var _ compilent) ;
                 (2) le VRAI bénéfice du port : tester le domaine SANS base —
                 le faux en mémoire memRepo (écrit à la main, quelques
                 lignes) ; (3) la chaîne complète driving → use case →
                 driven : POST /orders idempotent (même requête → même
                 numéro), POST /orders/{id}/cancel (une seule fois, 409
                 ensuite, 404 si absente), GET /orders/{id} qui reflète le
                 statut, et la persistance : après « redémarrage » (réouverture
                 du journal), les commandes et annulations sont toujours là.
   Fichier source : 02-clean-architecture.md
   Lancer : go run ./cmd/server        (aucune base requise)
   ============================================================================ */

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"

	"github.com/exemple/hexagonal/internal/orders"
	"github.com/exemple/hexagonal/internal/orders/filestore"
	"github.com/exemple/hexagonal/internal/orders/httpapi"
	"github.com/exemple/hexagonal/internal/orders/postgres"
)

// La satisfaction implicite, PROUVÉE à la compilation : si l'un de ces
// adaptateurs cessait de satisfaire le port Repository, ça ne compilerait pas.
var (
	_ orders.Repository = (*postgres.OrderRepo)(nil)
	_ orders.Repository = (*filestore.OrderRepo)(nil)
)

// memRepo : le faux en mémoire du cours — quelques lignes écrites à la main,
// il satisfait orders.Repository. C'est LE bénéfice concret du port.
type memRepo struct {
	mu      sync.Mutex
	byID    map[string]orders.Order
	byIdemK map[string]orders.Order
}

func newMemRepo() *memRepo {
	return &memRepo{byID: map[string]orders.Order{}, byIdemK: map[string]orders.Order{}}
}

func (m *memRepo) ByID(_ context.Context, id string) (orders.Order, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.byID[id]
	if !ok {
		return orders.Order{}, orders.ErrNotFound
	}
	return o, nil
}

func (m *memRepo) ByIdempotencyKey(_ context.Context, key string) (orders.Order, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.byIdemK[key]
	if !ok {
		return orders.Order{}, orders.ErrNotFound
	}
	return o, nil
}

func (m *memRepo) Save(_ context.Context, o orders.Order) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.byID[o.ID] = o
	m.byIdemK[o.IdemKey] = o
	return nil
}

func main() {
	ctx := context.Background()

	fmt.Println("=== Le domaine testé SANS base : le faux en mémoire ===")
	repo := newMemRepo()
	svc := orders.NewService(repo) // le port accepte n'importe quel adaptateur

	o, err := svc.Place(ctx, "Alice", 8900, "")
	fmt.Println("Place(Alice, 8900) →", o.ID, "· err =", err)

	dup, _ := svc.Place(ctx, "Alice", 8900, "")
	fmt.Println("Place(Alice, 8900) →", dup.ID, "(idempotent : même numéro ✔)")

	_, err = svc.Place(ctx, "Bob", 0, "")
	fmt.Println("Place(Bob, 0)      → règle métier :", err)

	_, err = repo.ByID(ctx, "absent")
	fmt.Println("ByID(absent)       → ErrNotFound :", errors.Is(err, orders.ErrNotFound))

	fmt.Println()
	fmt.Println("=== Persistance durable : le journal JSONL survit au redémarrage ===")
	journal := filepath.Join(".", "orders-demo.jsonl")
	repo1, err := filestore.Open(journal)
	if err != nil {
		fmt.Println("ouverture du journal :", err)
		return
	}
	svc1 := orders.NewService(repo1)
	kept, _ := svc1.Place(ctx, "Émé", 4200, "demo-cmd-1")
	cancelled, _ := svc1.Cancel(ctx, kept.ID)
	fmt.Println("Place puis Cancel  →", cancelled.ID, "statut =", cancelled.Status)
	repo1.Close()

	repo2, _ := filestore.Open(journal) // « redémarrage » : on rejoue le journal
	defer repo2.Close()
	svc2 := orders.NewService(repo2)
	again, _ := svc2.Place(ctx, "Émé", 4200, "demo-cmd-1")
	fmt.Println("Après redémarrage  → même clé →", again.ID, "statut =", again.Status,
		"(annulation conservée ✔)")
	_, err = svc2.Cancel(ctx, kept.ID)
	fmt.Println("Re-cancel          →", err, "(déjà annulée ✔)")

	fmt.Println()
	fmt.Println("=== La chaîne complète : adaptateur HTTP → use case → dépôt ===")
	api := httpapi.New(svc2)
	mux := http.NewServeMux()
	api.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, _ := http.Post(srv.URL+"/orders", "application/json",
		strings.NewReader(`{"customer":"Chloé","total":12900}`))
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	fmt.Println("POST /orders (12900)   →", resp.StatusCode, strings.TrimSpace(string(body)))
	fmt.Println("(total_cents : le tag JSON vit dans le DTO de l'adaptateur, pas dans l'entité ✔)")

	resp2, _ := http.Post(srv.URL+"/orders", "application/json",
		strings.NewReader(`{"customer":"Chloé","total":12900}`))
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	fmt.Println("POST /orders (doublon) →", resp2.StatusCode, strings.TrimSpace(string(body2)),
		"(même numéro ✔)")

	resp3, _ := http.Post(srv.URL+"/orders", "application/json",
		strings.NewReader(`{"customer":"Dan","total":0}`))
	resp3.Body.Close()
	fmt.Println("POST /orders (0)       →", resp3.StatusCode, "(la règle métier remonte en 422 ✔)")

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/orders/"+again.ID+"/cancel", nil)
	resp4, _ := http.DefaultClient.Do(req)
	resp4.Body.Close()
	fmt.Println("POST cancel (déjà annulée) →", resp4.StatusCode, "(409 : conflit explicite ✔)")

	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/orders/ord-inexistant/cancel", nil)
	resp5, _ := http.DefaultClient.Do(req)
	resp5.Body.Close()
	fmt.Println("POST cancel (absente)      →", resp5.StatusCode, "(404, pas 500 ✔)")
}
