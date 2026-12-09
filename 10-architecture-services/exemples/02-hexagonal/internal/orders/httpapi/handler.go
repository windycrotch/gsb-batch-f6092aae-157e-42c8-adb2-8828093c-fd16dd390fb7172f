/* ============================================================================
   Section 10.2 : Clean architecture / hexagonale en Go (sans sur-ingénierie)
   Description : L'adaptateur « DRIVING » (il pilote l'application) — et
                 l'ASYMÉTRIE VOLONTAIRE du cours : ce handler dépend
                 DIRECTEMENT de *orders.Service (pas d'interface « au cas
                 où » : rien ne la justifie), tandis que le côté base a un
                 port (il a réellement plusieurs implémentations). C'est
                 aussi ici que vivent les tags JSON : orderResponse est le
                 DTO HTTP — l'entité du domaine, elle, n'en porte aucun ;
                 l'adaptateur fait la traduction (total → total_cents).
                 Routes :
                   POST /orders              passer une commande (idempotent,
                                             en-tête Idempotency-Key optionnel)
                   GET  /orders/{id}         consulter (statut inclus)
                   POST /orders/{id}/cancel  annuler (une seule fois)
                 Traduction des erreurs du domaine :
                   ErrInvalidTotal     → 422
                   ErrNotFound         → 404
                   ErrAlreadyCancelled → 409
                   autre (dépôt en panne) → 500, échec identifiable
   Fichier source : 02-clean-architecture.md
   ============================================================================ */

package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/exemple/hexagonal/internal/orders"
)

// Handler dépend DIRECTEMENT de *orders.Service : pas d'interface « au cas où ».
type Handler struct{ svc *orders.Service }

func New(svc *orders.Service) *Handler { return &Handler{svc: svc} }

// orderResponse est le DTO HTTP : c'est LUI qui porte les tags JSON, pas l'entité.
type orderResponse struct {
	ID       string `json:"id"`
	Customer string `json:"customer"`
	Total    int64  `json:"total_cents"`
	Status   string `json:"status"`
}

func toResponse(o orders.Order) orderResponse {
	return orderResponse{ID: o.ID, Customer: o.Customer, Total: o.Total, Status: o.Status}
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /orders", h.place)
	mux.HandleFunc("GET /orders/{id}", h.get)
	mux.HandleFunc("POST /orders/{id}/cancel", h.cancel)
}

func (h *Handler) place(w http.ResponseWriter, r *http.Request) {
	// Décoder la requête entrante (le DTO d'entrée, propre à l'adaptateur)…
	var req struct {
		Customer string `json:"customer"`
		Total    int64  `json:"total"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// …appeler le use case (idempotent : même requête → même numéro)…
	o, err := h.svc.Place(r.Context(), req.Customer, req.Total, r.Header.Get("Idempotency-Key"))
	if err != nil {
		writeError(w, err)
		return
	}
	// …puis mapper l'entité vers le DTO de sortie.
	writeJSON(w, http.StatusOK, toResponse(o))
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	o, err := h.svc.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toResponse(o))
}

func (h *Handler) cancel(w http.ResponseWriter, r *http.Request) {
	o, err := h.svc.Cancel(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toResponse(o))
}

// writeError traduit les erreurs du domaine en codes HTTP explicites :
// jamais de 500 pour une commande absente, jamais de succès silencieux.
func writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, orders.ErrInvalidTotal):
		status = http.StatusUnprocessableEntity // règle métier violée
	case errors.Is(err, orders.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, orders.ErrAlreadyCancelled):
		status = http.StatusConflict
	}
	http.Error(w, err.Error(), status)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
