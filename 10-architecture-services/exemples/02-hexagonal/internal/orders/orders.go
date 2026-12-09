/* ============================================================================
   Section 10.2 : Clean architecture / hexagonale en Go (sans sur-ingénierie)
   Description : Le DOMAINE — un package Go PUR : aucune dépendance technique
                 (pas de tag JSON, pas de database/sql, pas de framework).
                 Il contient l'entité Order (avec son statut), les erreurs du
                 domaine (ErrNotFound, ErrAlreadyCancelled, ErrInvalidTotal),
                 le PORT Repository (l'interface déclarée ICI, côté
                 consommateur, implémentée ailleurs par les adaptateurs) et
                 les use cases Service.Place / Service.Cancel / Service.Get.
                 Place est IDEMPOTENT : la même commande (même client, même
                 montant, dans la fenêtre d'idempotence — ou même en-tête
                 Idempotency-Key) retourne la commande existante au lieu d'en
                 créer une nouvelle. Cancel est définitif : une commande
                 annulée ne peut pas être annulée deux fois. Un mutex
                 interne sérialise Place/Cancel : l'état final d'une commande
                 est toujours uniquement déterminé, même sous concurrence.
                 Les dépendances pointent VERS ce package ; lui n'importe rien.
   Fichier source : 02-clean-architecture.md
   ============================================================================ */

package orders

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Statuts possibles d'une commande.
const (
	StatusActive    = "active"
	StatusCancelled = "cancelled"
)

// Order est une entité du domaine : des données et des règles, rien de plus.
type Order struct {
	ID        string
	Customer  string
	Total     int64 // en centimes
	Status    string
	CreatedAt time.Time
	IdemKey   string // clé d'idempotence (dérivée ou fournie par le client)
}

// Erreurs du domaine — l'adaptateur HTTP les traduit en codes de statut.
var (
	ErrNotFound         = errors.New("commande introuvable")
	ErrAlreadyCancelled = errors.New("commande déjà annulée")
	ErrInvalidTotal     = errors.New("le montant doit être positif")
)

// Repository est un PORT : l'interface dont le domaine a besoin pour
// persister. Déclarée ICI (côté consommateur), implémentée ailleurs
// (adaptateur PostgreSQL, fichier JSONL, faux en mémoire dans les tests).
// Save est un « upsert » : il crée la commande ou met à jour son statut.
type Repository interface {
	ByID(ctx context.Context, id string) (Order, error)
	ByIdempotencyKey(ctx context.Context, key string) (Order, error)
	Save(ctx context.Context, o Order) error
}

// Service porte la logique métier (les « use cases »).
// Il ACCEPTE une interface (le port) et RETOURNE une struct concrète.
type Service struct {
	repo       Repository
	idemWindow time.Duration

	// mu sérialise Place et Cancel : vérifier-puis-écrire est atomique,
	// donc l'état final d'une commande est uniquement déterminé même si
	// des requêtes concurrentes visent la même commande. Les sections
	// critiques sont courtes (quelques ms), très en dessous d'1 s.
	mu sync.Mutex
}

// Option configure le Service.
type Option func(*Service)

// WithIdempotencyWindow règle la fenêtre pendant laquelle une soumission
// identique (même client + même montant, sans clé explicite) est dédupliquée.
func WithIdempotencyWindow(d time.Duration) Option {
	return func(s *Service) { s.idemWindow = d }
}

func NewService(repo Repository, opts ...Option) *Service {
	s := &Service{repo: repo, idemWindow: time.Minute}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Place crée une commande — ou retourne celle déjà créée par une soumission
// identique. Idempotence :
//   - idemKey explicite (en-tête Idempotency-Key) : dédupliquée sans expiration ;
//   - sinon, clé dérivée (client + montant) : dédupliquée dans la fenêtre
//     idemWindow (« même client, même commande, en peu de temps »).
//
// Si le dépôt échoue, l'erreur est propagée et RIEN n'est considéré comme créé.
func (s *Service) Place(ctx context.Context, customer string, total int64, idemKey string) (Order, error) {
	if total <= 0 {
		return Order{}, ErrInvalidTotal // règle métier
	}
	key, explicit := deriveKey(customer, total, idemKey)

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, err := s.repo.ByIdempotencyKey(ctx, key); err == nil {
		// Une clé explicite ne expire jamais ; une clé dérivée seulement
		// dans la fenêtre d'idempotence.
		if explicit || time.Since(existing.CreatedAt) < s.idemWindow {
			return existing, nil // même numéro de commande, pas de doublon
		}
	} else if !errors.Is(err, ErrNotFound) {
		return Order{}, err // panne du dépôt : échec identifiable
	}

	o := Order{
		ID:        newID(),
		Customer:  customer,
		Total:     total,
		Status:    StatusActive,
		CreatedAt: time.Now(),
		IdemKey:   key,
	}
	if err := s.repo.Save(ctx, o); err != nil {
		return Order{}, err // pas de « succès » non persisté
	}
	return o, nil
}

// Cancel annule une commande existante. Une commande déjà annulée donne
// ErrAlreadyCancelled (409) ; une commande absente donne ErrNotFound (404).
func (s *Service) Cancel(ctx context.Context, id string) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	o, err := s.repo.ByID(ctx, id)
	if err != nil {
		return Order{}, err // ErrNotFound incluse
	}
	if o.Status == StatusCancelled {
		return Order{}, ErrAlreadyCancelled
	}
	o.Status = StatusCancelled
	if err := s.repo.Save(ctx, o); err != nil {
		return Order{}, err
	}
	return o, nil
}

// Get retourne une commande par son numéro (ErrNotFound si absente).
func (s *Service) Get(ctx context.Context, id string) (Order, error) {
	return s.repo.ByID(ctx, id)
}

// deriveKey construit la clé d'idempotence : explicite si le client en fournit
// une, sinon dérivée du couple (client, montant).
func deriveKey(customer string, total int64, idemKey string) (key string, explicit bool) {
	if idemKey != "" {
		return "hdr\x1f" + idemKey, true
	}
	return "auto\x1f" + customer + "\x1f" + strconv.FormatInt(total, 10), false
}

// newID : unique même après redémarrage du processus (horodatage ns + séquence).
var seq atomic.Int64

func newID() string {
	return fmt.Sprintf("ord-%d-%d", time.Now().UnixNano(), seq.Add(1))
}
