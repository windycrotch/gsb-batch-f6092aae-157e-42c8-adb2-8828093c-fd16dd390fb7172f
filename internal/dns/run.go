package dns

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/Tarow/dockdns/internal/config"
	"github.com/Tarow/dockdns/internal/ip"
	"github.com/moby/moby/client"
)

type Handler struct {
	Providers     map[string]Provider
	DnsCfg        config.DNS
	staticDomains config.Domains
	dockerCli     *client.Client

	// LatestDomains and LastUpdate are kept as exported fields for backward
	// compatibility with existing callers/tests. They are updated under
	// handlerState.mu at the end of every round; the Web API reads the
	// mutex-protected snapshots via SnapshotLatestDomains/Status.
	LatestDomains config.Domains
	LastUpdate    time.Time

	state *handlerState
}

type Provider interface {
	List() ([]Record, error)
	Get(name string, recordType string) (Record, error)
	Create(record Record) (Record, error)
	Update(record Record) (Record, error)
	Delete(record Record) error
}

type Record struct {
	ID      string
	Name    string
	Content string
	Type    string
	Proxied bool
	TTL     int
	Comment string
}

func NewHandler(providers map[string]Provider, dnsDefaultCfg config.DNS,
	staticDomains config.Domains, dockerCli *client.Client) Handler {
	return Handler{
		Providers:     providers,
		DnsCfg:        dnsDefaultCfg,
		staticDomains: staticDomains,
		dockerCli:     dockerCli,
		state: &handlerState{
			status:  SyncStatus{State: StateIdle},
			pending: map[string]FailureInfo{},
		},
	}
}

// collectDomains assembles the round's desired domain set from static config
// and Docker labels, de-duplicates it, fills public IPs and default TTLs.
// Docker/IP failures are degraded to warnings (static entries still sync).
func (h *Handler) collectDomains(ctx context.Context) ([]config.DomainRecord, error) {
	slog.Debug("starting dns update job")

	// Copy the static domains to avoid modifying the original config entries
	staticDomains := make([]config.DomainRecord, len(h.staticDomains))
	copy(staticDomains, h.staticDomains)

	slog.Debug("static config", "domains", staticDomains)

	var dockerDomains []config.DomainRecord
	if h.dockerCli != nil {
		labelDomains, err := h.filterDockerLabelsContext(ctx)
		if err != nil {
			slog.Error("could not fetch domains from docker labels, ignoring label configuration", "error", err)
		} else {
			dockerDomains = labelDomains
			slog.Debug("dynamic docker config", "domains", dockerDomains)
		}
	}

	allDomains := removeDuplicates(staticDomains, dockerDomains)
	for i := range allDomains {
		allDomains[i].Name = normalizeName(allDomains[i].Name)
	}
	slog.Debug("removed duplicates", "deduped", allDomains)

	if len(allDomains) > 0 {
		// Only discover the public address when at least one non-CNAME domain
		// actually leaves its address empty. Domains with explicit A/AAAA
		// content (and local mock providers in tests/benchmarks) must not pay
		// a network round-trip per sync round.
		needsIP4 := false
		needsIP6 := false
		for _, domain := range allDomains {
			if strings.TrimSpace(domain.CName) != "" {
				continue
			}
			if h.DnsCfg.EnableIP4 && strings.TrimSpace(domain.IP4) == "" {
				needsIP4 = true
			}
			if h.DnsCfg.EnableIP6 && strings.TrimSpace(domain.IP6) == "" {
				needsIP6 = true
			}
		}

		var publicIp4, publicIp6 string
		if needsIP4 {
			addr, err := ip.GetPublicIP4AddressContext(ctx)
			if err != nil {
				slog.Warn("could not fetch public IPv4 address, only static entries will be set", "error", err)
			} else {
				publicIp4 = addr
				slog.Debug("got public IPv4 address", "ip", publicIp4)
			}
		}

		if needsIP6 {
			addr, err := ip.GetPublicIP6AddressContext(ctx)
			if err != nil {
				slog.Warn("could not fetch public IPv6 address, only static entries will be set", "error", err)
			} else {
				publicIp6 = addr
				slog.Debug("got public IPv6 address", "ip", publicIp6)
			}
		}

		h.setIPs(allDomains, publicIp4, publicIp6)
		slog.Debug("set missing IPs", "domains", allDomains)

		h.applyDefaults(allDomains)
		slog.Debug("applied default values", "domains", allDomains)
	} else {
		slog.Info("Found no records to update")
	}

	return allDomains, nil
}

func (h Handler) setIPs(domains []config.DomainRecord, publicIp4, publicIp6 string) {
	for i, domain := range domains {
		// If a CNAME is configured, A and AAAA settings will be ignored. We clear the IP attributes
		if strings.TrimSpace(domain.CName) != "" {
			domain.IP4 = ""
			domain.IP6 = ""
		} else {
			if strings.TrimSpace(domain.IP4) == "" && h.DnsCfg.EnableIP4 {
				domain.IP4 = publicIp4
			}
			if strings.TrimSpace(domain.IP6) == "" && h.DnsCfg.EnableIP6 {
				domain.IP6 = publicIp6
			}
		}

		domains[i] = domain
	}
}

func (h Handler) applyDefaults(domains []config.DomainRecord) {
	for i, domain := range domains {
		if domain.TTL == 0 {
			domain.TTL = h.DnsCfg.DefaultTTL
		}
		domains[i] = domain
	}
}

func removeDuplicates(staticDomains, dockerDomains []config.DomainRecord) []config.DomainRecord {
	result := staticDomains

	for _, dockerDomain := range dockerDomains {
		if containsDomain(staticDomains, dockerDomain.Name) {
			slog.Info("Found duplicate domain config, using static configuration", "subdomain", dockerDomain.Name)
		} else {
			result = append(result, dockerDomain)
		}
	}
	return result
}

func filterDomains(allDomains config.Domains, zoneName string) config.Domains {
	var result config.Domains

	for _, domain := range allDomains {
		if strings.HasSuffix(domain.Name, zoneName) {
			result = append(result, domain)
		}
	}

	return result
}

func containsDomain(domains []config.DomainRecord, domainName string) bool {
	for _, domain := range domains {
		if domain.Name == domainName {
			return true
		}
	}
	return false
}
