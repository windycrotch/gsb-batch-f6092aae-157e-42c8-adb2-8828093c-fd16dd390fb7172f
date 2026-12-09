/* ============================================================================
   Section 10.2 : Clean architecture / hexagonale en Go (sans sur-ingénierie)
   Description : Tests de bout en bout de l'adaptateur HTTP — idempotence
                 sous 50 requêtes concurrentes, annulation concurrente (une
                 seule acceptée, 409 pour les autres), 404 sur commande
                 absente, 422 sur montant invalide, 500 identifiable quand le
                 dépôt est en panne, et latence : P95 < 200 ms à 200 requêtes
                 concurrentes, aucune requête au-delà d'1 s.
   Fichier source : 02-clean-architecture.md
   ============================================================================ */

package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/exemple/hexagonal/internal/orders"
	"github.com/exemple/hexagonal/internal/orders/filestore"
	"github.com/exemple/hexagonal/internal/orders/httpapi"
)

// memRepo : faux en mémoire sûr en concurrence, avec compteur et panne injectable.
type memRepo struct {
	mu      sync.Mutex
	byID    map[string]orders.Order
	byIdemK map[string]orders.Order
	fail    error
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
	if m.fail != nil {
		return m.fail
	}
	m.byID[o.ID] = o
	m.byIdemK[o.IdemKey] = o
	return nil
}

func (m *memRepo) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.byID)
}

func newServer(t *testing.T, repo orders.Repository) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	httpapi.New(orders.NewService(repo)).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

type orderDTO struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

func postOrder(t *testing.T, url, body string) (int, orderDTO) {
	t.Helper()
	resp, err := http.Post(url+"/orders", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var dto orderDTO
	_ = json.NewDecoder(resp.Body).Decode(&dto)
	return resp.StatusCode, dto
}

// 50 requêtes concurrentes identiques → UNE commande en dépôt, un seul numéro.
func TestConcurrentIdenticalOrdersProduceOneRecord(t *testing.T) {
	repo := newMemRepo()
	srv := newServer(t, repo)

	const n = 50
	ids := make([]string, n)
	codes := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp, err := http.Post(srv.URL+"/orders", "application/json",
				strings.NewReader(`{"customer":"Alice","total":1000}`))
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			var dto orderDTO
			_ = json.NewDecoder(resp.Body).Decode(&dto)
			ids[i], codes[i] = dto.ID, resp.StatusCode
		}(i)
	}
	wg.Wait()

	for i := range codes {
		if codes[i] != http.StatusOK {
			t.Fatalf("requête %d : statut %d", i, codes[i])
		}
		if ids[i] == "" || ids[i] != ids[0] {
			t.Fatalf("requête %d : numéro %q ≠ %q", i, ids[i], ids[0])
		}
	}
	if got := repo.count(); got != 1 {
		t.Fatalf("commandes en dépôt = %d, attendu 1", got)
	}
}

// Annulations concurrentes : exactement une acceptée (200), les autres en
// conflit explicite (409) — jamais de double prise d'effet silencieuse.
func TestConcurrentCancelsExactlyOneAccepted(t *testing.T) {
	repo := newMemRepo()
	srv := newServer(t, repo)

	_, dto := postOrder(t, srv.URL, `{"customer":"Bob","total":500}`)

	const n = 20
	codes := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, srv.URL+"/orders/"+dto.ID+"/cancel", nil)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			resp.Body.Close()
			codes[i] = resp.StatusCode
		}(i)
	}
	wg.Wait()

	var ok, conflict int
	for _, c := range codes {
		switch c {
		case http.StatusOK:
			ok++
		case http.StatusConflict:
			conflict++
		default:
			t.Fatalf("statut inattendu : %d", c)
		}
	}
	if ok != 1 || conflict != n-1 {
		t.Fatalf("acceptées = %d, conflits = %d (attendu 1 et %d)", ok, conflict, n-1)
	}

	// La consultation reflète l'annulation.
	resp, err := http.Get(srv.URL + "/orders/" + dto.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got orderDTO
	_ = json.NewDecoder(resp.Body).Decode(&got)
	if got.Status != orders.StatusCancelled {
		t.Fatalf("statut consulté = %q, attendu %q", got.Status, orders.StatusCancelled)
	}
}

// Codes d'erreur explicites : 404 (absente), 409 (déjà annulée), 422 (montant).
func TestErrorStatuses(t *testing.T) {
	srv := newServer(t, newMemRepo())

	// Annulation d'une commande inexistante → 404 (pas 500, pas succès muet).
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/orders/ord-fantome/cancel", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("cancel absente : %d, attendu 404", resp.StatusCode)
	}

	// Consultation d'une commande inexistante → 404.
	resp, err = http.Get(srv.URL + "/orders/ord-fantome")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("get absente : %d, attendu 404", resp.StatusCode)
	}

	// Montant non positif → 422.
	code, _ := postOrder(t, srv.URL, `{"customer":"Dan","total":0}`)
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("montant nul : %d, attendu 422", code)
	}

	// Double annulation → 200 puis 409.
	_, dto := postOrder(t, srv.URL, `{"customer":"Eve","total":100}`)
	for i, want := range []int{http.StatusOK, http.StatusConflict} {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/orders/"+dto.ID+"/cancel", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("annulation n°%d : %d, attendu %d", i+1, resp.StatusCode, want)
		}
	}
}

// Dépôt en panne → 500 identifiable, et rien n'est consultable ensuite.
func TestRepositoryFailureIsVisible(t *testing.T) {
	repo := newMemRepo()
	repo.fail = errors.New("disque plein")
	srv := newServer(t, repo)

	code, dto := postOrder(t, srv.URL, `{"customer":"Fred","total":100}`)
	if code != http.StatusInternalServerError {
		t.Fatalf("dépôt en panne : %d, attendu 500", code)
	}
	if dto.ID != "" {
		t.Fatalf("un numéro a été retourné alors que rien n'est persisté : %q", dto.ID)
	}
}

// Chaîne complète sur le dépôt DURABLE : 200 requêtes concurrentes,
// P95 < 200 ms, aucune requête ≥ 1 s (pas d'attente de verrou excessive).
func TestLatencyUnderConcurrency(t *testing.T) {
	repo, err := filestore.Open(filepath.Join(t.TempDir(), "orders.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { repo.Close() })
	srv := newServer(t, repo)

	const n = 200
	lat := make([]time.Duration, n)
	codes := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start := time.Now()
			resp, err := http.Post(srv.URL+"/orders", "application/json",
				strings.NewReader(fmt.Sprintf(`{"customer":"client-%d","total":100}`, i)))
			if err != nil {
				t.Error(err)
				return
			}
			resp.Body.Close()
			lat[i], codes[i] = time.Since(start), resp.StatusCode
		}(i)
	}
	wg.Wait()

	for i, c := range codes {
		if c != http.StatusOK {
			t.Fatalf("requête %d : statut %d", i, c)
		}
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p95 := lat[int(float64(n)*0.95)-1]
	if max := lat[n-1]; max >= time.Second {
		t.Fatalf("latence max = %v, aucune requête ne doit atteindre 1 s", max)
	}
	if p95 >= 200*time.Millisecond {
		t.Fatalf("P95 = %v, attendu < 200 ms", p95)
	}
	t.Logf("P95 = %v, max = %v", p95, lat[n-1])
}
