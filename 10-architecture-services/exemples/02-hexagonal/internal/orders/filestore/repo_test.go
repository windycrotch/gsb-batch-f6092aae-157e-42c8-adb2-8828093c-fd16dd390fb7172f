/* ============================================================================
   Section 10.2 : Clean architecture / hexagonale en Go (sans sur-ingénierie)
   Description : Tests de l'adaptateur fichier — la persistance survit au
                 redémarrage : commandes ET annulations sont rejouées depuis
                 le journal, une commande annulée ne redevient jamais active.
   Fichier source : 02-clean-architecture.md
   ============================================================================ */

package filestore_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/exemple/hexagonal/internal/orders"
	"github.com/exemple/hexagonal/internal/orders/filestore"
)

// Après réouverture du journal (« redémarrage »), les commandes et leurs
// statuts — y compris « annulée » — sont toujours là.
func TestStateSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orders.jsonl")
	ctx := context.Background()

	repo1, err := filestore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	svc1 := orders.NewService(repo1)

	active, err := svc1.Place(ctx, "Alice", 1000, "")
	if err != nil {
		t.Fatal(err)
	}
	cancelled, err := svc1.Place(ctx, "Bob", 2000, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc1.Cancel(ctx, cancelled.ID); err != nil {
		t.Fatal(err)
	}
	if err := repo1.Close(); err != nil {
		t.Fatal(err)
	}

	// « Redémarrage » : nouvelle instance sur le même fichier.
	repo2, err := filestore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer repo2.Close()
	svc2 := orders.NewService(repo2)

	got, err := svc2.Get(ctx, active.ID)
	if err != nil {
		t.Fatalf("commande active perdue au redémarrage : %v", err)
	}
	if got.Status != orders.StatusActive {
		t.Fatalf("statut = %q, attendu %q", got.Status, orders.StatusActive)
	}

	got, err = svc2.Get(ctx, cancelled.ID)
	if err != nil {
		t.Fatalf("commande annulée perdue au redémarrage : %v", err)
	}
	if got.Status != orders.StatusCancelled {
		t.Fatalf("annulation perdue au redémarrage : statut = %q", got.Status)
	}

	// Une commande annulée ne peut toujours pas être ré-annulée.
	if _, err := svc2.Cancel(ctx, cancelled.ID); err == nil {
		t.Fatal("ré-annulation acceptée après redémarrage")
	}

	// L'idempotence survit aussi au redémarrage : même clé → même numéro.
	dup, err := svc2.Place(ctx, "Alice", 1000, "")
	if err != nil {
		t.Fatal(err)
	}
	if dup.ID != active.ID {
		t.Fatalf("idempotence perdue au redémarrage : %q vs %q", dup.ID, active.ID)
	}
}

// Réouvertures successives : le journal ne duplique rien.
func TestMultipleReopensKeepSingleRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orders.jsonl")
	ctx := context.Background()

	var id string
	for i := 0; i < 3; i++ {
		repo, err := filestore.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		svc := orders.NewService(repo)
		o, err := svc.Place(ctx, "Cara", 500, "cle-stable")
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			id = o.ID
		} else if o.ID != id {
			t.Fatalf("réouverture %d : numéro différent %q vs %q", i, o.ID, id)
		}
		repo.Close()
	}
}
