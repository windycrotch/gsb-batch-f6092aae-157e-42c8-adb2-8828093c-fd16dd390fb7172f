package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/mailgun/mailgun-go/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/common/version"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

const (
	namespace = "mailgun"

	// shutdownGrace bounds how long the HTTP server waits for active scrapes
	// to finish after the upstream context has been canceled.
	shutdownGrace = 5 * time.Second
)

// Exporter collects metrics from Mailgun via their API.
//
// Collection is orchestrated by scrape.go: concurrent per-domain fetches,
// per-target failure isolation and exponential backoff, and a single-flight
// gate so overlapping /metrics requests share one upstream round.
type Exporter struct {
	mg MailgunClient

	// Prometheus descriptors. The set and order are stable: existing tests
	// assert exactly 11 descriptors and existing dashboards rely on the
	// metric names/labels. The three-valued health state is carried by the
	// unlabeled mailgun_up gauge (1 / 0.5 / 0).
	up              *prometheus.Desc
	accepted        *prometheus.Desc
	clicked         *prometheus.Desc
	complained      *prometheus.Desc
	delivered       *prometheus.Desc
	failedPermanent *prometheus.Desc
	failedTemporary *prometheus.Desc
	opened          *prometheus.Desc
	stored          *prometheus.Desc
	unsubscribed    *prometheus.Desc
	state           *prometheus.Desc

	// Collection tuning.
	concurrency  int
	callTimeout  time.Duration
	scrapeBudget time.Duration
	backoffs     *backoffTracker

	// Lifecycle: rootCtx is canceled by Close (and at process shutdown) to
	// abort in-flight upstream calls; wg tracks leader scrape goroutines.
	rootCtx    context.Context
	rootCancel context.CancelFunc
	wg         sync.WaitGroup
	closeOnce  sync.Once
	closed     chan struct{}

	// Single-flight gate. flight is non-nil while a scrape is running;
	// concurrent Collect calls attach to it and reuse its result.
	flightMu     sync.Mutex
	flight       *scrapeFlight
	closedFlight *scrapeFlight
}

func prometheusDomainStatsDesc(metric string, help string) *prometheus.Desc {
	return prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			"domain_stats",
			metric,
		),
		help,
		[]string{"name"},
		nil,
	)
}

func prometheusDomainStatsTypeDesc(metric string, help string) *prometheus.Desc {
	return prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			"domain_stats",
			metric,
		),
		help,
		[]string{"name", "type"},
		nil,
	)
}

// NewExporter returns an initialized exporter configured from the process
// environment. MG_API_KEY is required; API_BASE overrides the upstream base
// URL (used by tests and EU deployments).
func NewExporter() *Exporter {
	apiKey := os.Getenv("MG_API_KEY")
	if apiKey == "" {
		log.Fatal().Msg("MG_API_KEY environment variable is required")
	}

	mg := mailgun.NewMailgun(apiKey)
	if apiBase, exists := os.LookupEnv("API_BASE"); exists {
		if err := mg.SetAPIBase(apiBase); err != nil {
			log.Fatal().Err(err).Msgf("Failed to set API base: %v", err)
		}
	}

	return NewExporterWithClient(NewMailgunClientWrapper(mg), optionsFromEnv()...)
}

// optionsFromEnv reads optional tuning overrides. Invalid values are ignored
// with a warning so a misconfigured deployment never prevents startup.
func optionsFromEnv() []ExporterOption {
	var opts []ExporterOption

	if v := os.Getenv("MG_SCRAPE_CONCURRENCY"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			opts = append(opts, WithConcurrency(n))
		} else {
			log.Warn().Str("MG_SCRAPE_CONCURRENCY", v).Msg("Ignoring invalid concurrency override")
		}
	}
	if v := os.Getenv("MG_UPSTREAM_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			opts = append(opts, WithCallTimeout(d))
		} else {
			log.Warn().Str("MG_UPSTREAM_TIMEOUT", v).Msg("Ignoring invalid timeout override")
		}
	}
	if v := os.Getenv("MG_SCRAPE_BUDGET"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			opts = append(opts, WithScrapeBudget(d))
		} else {
			log.Warn().Str("MG_SCRAPE_BUDGET", v).Msg("Ignoring invalid scrape budget override")
		}
	}
	if base := os.Getenv("MG_BACKOFF_BASE"); base != "" {
		max := os.Getenv("MG_BACKOFF_MAX")
		baseD, err1 := time.ParseDuration(base)
		maxD, err2 := time.ParseDuration(max)
		if err1 == nil && baseD > 0 && err2 == nil && maxD >= baseD {
			opts = append(opts, WithBackoff(baseD, maxD))
		} else {
			log.Warn().Str("MG_BACKOFF_BASE", base).Str("MG_BACKOFF_MAX", max).
				Msg("Ignoring invalid backoff override (set both to positive durations, max >= base)")
		}
	}

	return opts
}

// NewExporterWithClient returns an initialized exporter with a custom client.
// This is primarily used for testing with mock/fake clients; optional options
// tune concurrency, timeouts and backoff.
func NewExporterWithClient(mg MailgunClient, opts ...ExporterOption) *Exporter {
	rootCtx, rootCancel := context.WithCancel(context.Background())

	closed := make(chan struct{})
	closedDone := make(chan struct{})
	close(closedDone)

	e := &Exporter{
		mg:           mg,
		concurrency:  defaultConcurrency,
		callTimeout:  defaultCallTimeout,
		scrapeBudget: defaultScrapeBudget,
		backoffs:     newBackoffTracker(defaultBackoffBase, defaultBackoffMax, systemClock{}),
		rootCtx:      rootCtx,
		rootCancel:   rootCancel,
		closed:       closed,
		closedFlight: &scrapeFlight{done: closedDone},
		up: prometheus.NewDesc(
			prometheus.BuildFQName(
				"mailgun",
				"",
				"up",
			),
			"'1' if the last scrape collected every domain, '0.5' if some domains failed, '0' if all failed or the domain list could not be fetched.",
			nil,
			nil,
		),
		accepted: prometheusDomainStatsTypeDesc(
			"accepted",
			"Mailgun accepted the request for incoming/outgoing to send/forward the email and the message has been placed in queue.",
		),
		clicked: prometheusDomainStatsDesc(
			"clicked",
			"The email recipient clicked on a link in the email.",
		),
		complained: prometheusDomainStatsDesc(
			"complained",
			"The email recipient clicked on the spam complaint button within their email client.",
		),
		delivered: prometheusDomainStatsTypeDesc(
			"delivered",
			"Mailgun sent the email via HTTP or SMTP and it was accepted by the recipient email server.",
		),
		failedPermanent: prometheusDomainStatsTypeDesc(
			"failed_permanent",
			"All permanently failed emails. Includes bounce, delayed bounce, suppress bounce, suppress complaint, suppress unsubscribe",
		),
		failedTemporary: prometheusDomainStatsTypeDesc(
			"failed_temporary",
			"All temporary failed emails due to ESP block, that will be retried",
		),
		opened: prometheusDomainStatsDesc(
			"opened",
			"The email recipient opened the email and enabled image viewing.",
		),
		stored: prometheusDomainStatsDesc(
			"stored",
			"The email recipient opened the email and enabled image viewing.",
		),
		unsubscribed: prometheusDomainStatsDesc(
			"unsubscribed",
			"The email recipient clicked on the unsubscribe link.",
		),
		state: prometheus.NewDesc(
			prometheus.BuildFQName(
				namespace,
				"domain",
				"state",
			),
			"Is the domain active (1) or disabled (0)",
			[]string{"name"},
			nil,
		),
	}

	for _, opt := range opts {
		opt(e)
	}

	return e
}

// Describe implements prometheus.Collector.
func (e *Exporter) Describe(ch chan<- *prometheus.Desc) {
	ch <- e.up
	ch <- e.accepted
	ch <- e.clicked
	ch <- e.complained
	ch <- e.delivered
	ch <- e.failedPermanent
	ch <- e.failedTemporary
	ch <- e.opened
	ch <- e.stored
	ch <- e.unsubscribed
	ch <- e.state
}

func main() {
	var (
		listenAddress = kingpin.Flag("web.listen-address", "Address to listen on for web interface and telemetry.").Default(":9616").String()
		metricsPath   = kingpin.Flag("web.telemetry-path", "Path under which to expose metrics.").Default("/metrics").String()
	)

	if fileInfo, _ := os.Stdout.Stat(); (fileInfo.Mode() & os.ModeCharDevice) != 0 {
		log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr})
	}

	kingpin.Version(version.Print("prometheus-mailgun-exporter"))
	kingpin.HelpFlag.Short('h')
	kingpin.Parse()
	log.Info().Msgf("Starting Mailgun exporter %v", version.Info())
	log.Info().Msgf("Build context %v", version.BuildContext())

	exporter := NewExporter()
	prometheus.MustRegister(exporter)

	mux := http.NewServeMux()
	mux.Handle(*metricsPath, promhttp.Handler())
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`<html>
			<head><title>Mailgun Exporter</title></head>
            <body>
            <h1>Mailgun Exporter</h1>
            <p><a href='` + *metricsPath + `'>Metrics</a></p>
				<p><a href='/healthz'>Health</a></p>
            </body>
            </html>`))
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	server := &http.Server{
		Addr:              *listenAddress,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	serverErr := make(chan error, 1)
	go func() {
		log.Info().Msgf("Starting HTTP server on listen address %s and metric path %s", *listenAddress, *metricsPath)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
		close(serverErr)
	}()

	// Shut down on SIGINT/SIGTERM. On signal we first cancel the exporter's
	// root context so in-flight upstream scrapes abort within their call
	// deadlines, then drain the HTTP server with a bounded grace period.
	signalCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	select {
	case err, ok := <-serverErr:
		if ok && err != nil {
			log.Fatal().Err(err).Msgf("%v", err)
		}
		return
	case <-signalCtx.Done():
		log.Info().Msg("Shutdown signal received; stopping in-flight scrapes")

		exporter.Close()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Error().Err(err).Msg("HTTP server shutdown did not complete within the grace period")
		}
		log.Info().Msg("Mailgun exporter stopped")
	}
}
