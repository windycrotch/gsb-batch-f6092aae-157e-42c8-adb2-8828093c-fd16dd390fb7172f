/* ============================================================================
   Section 10.2 : Clean architecture / hexagonale en Go (sans sur-ingénierie)
   Description : Tests du DOMAINE — idempotence, annulation, concurrence et
                 propagation des pannes du dépôt, sans aucune infrastructure
                 (le faux en mémoire suffit, c'est le bénéfice du port).
   Fichier source : 02-clean-architecture.md
   ============================================================================ */

package orders_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/exemple/hexagonal/internal/orders"
)

// memRepo : faux en mémoire, sûr en concurrence, qui compte ses écritures.
type memRepo struct {
	mu      sync.Mutex
	byID    map[string]orders.Order
	byIdemK map[string]orders.Order
	saves   int
	fail    error // si non nil, toutes les écritures échouent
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
	m.saves++
	return nil
}

func (m *memRepo) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.byID)
}

// 50 soumissions concurrentes de la MÊME commande → une seule créée,
// toutes reçoivent le même numéro.
func TestPlaceConcurrentSameOrderCreatesOneRecord(t *testing.T) {
	repo := newMemRepo()
	svc := orders.NewService(repo)

	const n = 50
	ids := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			o, err := svc.Place(context.Background(), "Alice", 1000, "")
			ids[i], errs[i] = o.ID, err
		}(i)
	}
	wg.Wait()

	for i := range errs {
		if errs[i] != nil {
			t.Fatalf("Place %d : %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Fatalf("numéros différents : %q vs %q", ids[i], ids[0])
		}
	}
	if got := repo.count(); got != 1 {
		t.Fatalf("commandes en dépôt = %d, attendu 1", got)
	}
}

// Une clé Idempotency-Key explicite déduplique aussi.
func TestPlaceWithExplicitIdempotencyKey(t *testing.T) {
	repo := newMemRepo()
	svc := orders.NewService(repo)
	ctx := context.Background()

	o1, err := svc.Place(ctx, "Bob", 500, "cle-123")
	if err != nil {
		t.Fatal(err)
	}
	o2, err := svc.Place(ctx, "Bob", 500, "cle-123")
	if err != nil {
		t.Fatal(err)
	}
	if o1.ID != o2.ID {
		t.Fatalf("même clé → numéros différents : %q vs %q", o1.ID, o2.ID)
	}
	if repo.count() != 1 {
		t.Fatalf("commandes = %d, attendu 1", repo.count())
	}
}

// Après la fenêtre d'idempotence, une clé DÉRIVÉE identique crée une nouvelle
// commande (le « court délai » est passé).
func TestDerivedKeyExpiresAfterWindow(t *testing.T) {
	repo := newMemRepo()
	svc := orders.NewService(repo, orders.WithIdempotencyWindow(0)) // fenêtre nulle
	ctx := context.Background()

	o1, _ := svc.Place(ctx, "Cara", 700, "")
	o2, _ := svc.Place(ctx, "Cara", 700, "")
	if o1.ID == o2.ID {
		t.Fatal("fenêtre expirée : une nouvelle commande aurait dû être créée")
	}
}

// Annulations concurrentes : une seule est acceptée, les autres obtiennent
// ErrAlreadyCancelled ; l'état final est « annulée », une fois.
func TestConcurrentCancelOnlyOneSucceeds(t *testing.T) {
	repo := newMemRepo()
	svc := orders.NewService(repo)
	ctx := context.Background()

	o, err := svc.Place(ctx, "Dan", 900, "")
	if err != nil {
		t.Fatal(err)
	}

	const n = 20
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = svc.Cancel(ctx, o.ID)
		}(i)
	}
	wg.Wait()

	var ok, conflicts int
	for _, err := range errs {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, orders.ErrAlreadyCancelled):
			conflicts++
		default:
			t.Fatalf("erreur inattendue : %v", err)
		}
	}
	if ok != 1 || conflicts != n-1 {
		t.Fatalf("acceptées = %d, conflits = %d (attendu 1 et %d)", ok, conflicts, n-1)
	}

	got, err := svc.Get(ctx, o.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != orders.StatusCancelled {
		t.Fatalf("statut final = %q, attendu %q", got.Status, orders.StatusCancelled)
	}
}

// Place et Cancel concurrents sur la même commande : l'état final est
// uniquement déterminé — jamais d'état intermédiaire incohérent.
func TestPlaceAndCancelRaceDeterministic(t *testing.T) {
	for trial := 0; trial < 50; trial++ {
		repo := newMemRepo()
		svc := orders.NewService(repo)
		ctx := context.Background()

		first, err := svc.Place(ctx, "Eve", 100, "")
		if err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		var placed orders.Order
		var cancelErr error
		wg.Add(2)
		go func() { defer wg.Done(); placed, _ = svc.Place(ctx, "Eve", 100, "") }()
		go func() { defer wg.Done(); _, cancelErr = svc.Cancel(ctx, first.ID) }()
		wg.Wait()

		if placed.ID != first.ID {
			t.Fatalf("essai %d : doublon créé pendant la course", trial)
		}
		got, err := svc.Get(ctx, first.ID)
		if err != nil {
			t.Fatal(err)
		}
		if cancelErr == nil && got.Status != orders.StatusCancelled {
			t.Fatalf("essai %d : annulation acceptée mais statut = %q", trial, got.Status)
		}
		if repo.count() != 1 {
			t.Fatalf("essai %d : %d commandes en dépôt", trial, repo.count())
		}
	}
}

// Annuler une commande absente → ErrNotFound (→ 404 côté HTTP, pas 500).
func TestCancelUnknownOrderIsNotFound(t *testing.T) {
	svc := orders.NewService(newMemRepo())
	_, err := svc.Cancel(context.Background(), "ord-inexistant")
	if !errors.Is(err, orders.ErrNotFound) {
		t.Fatalf("err = %v, attendu ErrNotFound", err)
	}
}

// Montant non positif → règle métier.
func TestPlaceRejectsNonPositiveTotal(t *testing.T) {
	svc := orders.NewService(newMemRepo())
	for _, total := range []int64{0, -1, -5000} {
		if _, err := svc.Place(context.Background(), "Fred", total, ""); !errors.Is(err, orders.ErrInvalidTotal) {
			t.Fatalf("total %d : err = %v, attendu ErrInvalidTotal", total, err)
		}
	}
}

// Dépôt en panne : l'échec est propagé et RIEN n'apparaît comme créé.
func TestPlacePropagatesRepositoryFailure(t *testing.T) {
	repo := newMemRepo()
	repo.fail = errors.New("disque plein")
	svc := orders.NewService(repo)

	_, err := svc.Place(context.Background(), "Gus", 100, "")
	if err == nil {
		t.Fatal("une panne du dépôt doit remonter comme erreur")
	}
	if repo.count() != 0 {
		t.Fatal("aucune commande ne doit exister après un échec d'écriture")
	}
}
