package trauth

import (
	"crypto/x509"
	"fmt"
	"net"
	"regexp"
	"time"

	"github.com/gorilla/securecookie"
	"github.com/gorilla/sessions"
	htpasswd "github.com/tg123/go-htpasswd"
)

// Config the plugin configuration.
type Config struct {
	// Required Values
	Domain    string `yaml:"domain"`
	Users     string `yaml:"users"`
	UsersFile string `yaml:"usersfile"`

	// Logging options
	LogUnauthenticated bool `yaml:"logunauthenticated"`

	// The rules engine, used to bypass auth
	Rules []Rule `yaml:"rules"`

	// Values with internal defaults
	CookieName     string `yaml:"cookiename"`
	CookiePath     string `yaml:"cookiepath"`
	CookieSecure   bool   `yaml:"cookiesecure"`
	CookieHttpOnly bool   `yaml:"cookiehttponly"`
	CookieKey      string `yaml:"cookiekey"`
	Realm          string `yaml:"realm"`

	// Session lifetime controls.
	//
	// IdleTimeout is the maximum amount of time a session may stay unused.
	// Every accepted request slides the idle window, but never the absolute
	// deadline. AbsoluteTimeout is the hard maximum lifetime of a session
	// regardless of activity. Both accept Go duration strings (e.g. "15m",
	// "1h30m"). A value of "0" disables the respective limit.
	IdleTimeout     string `yaml:"idletimeout"`
	AbsoluteTimeout string `yaml:"absolutetimeout"`

	// AuthHeader is the name of the response header that carries the
	// decision marker so operators can distinguish a rule bypass from a
	// session based allow.
	AuthHeader string `yaml:"authheader"`

	// WatchInterval controls how often credential sources (UsersFile,
	// CAPath) are polled for runtime replacement. "0" disables polling;
	// reloads can still be triggered explicitly via Trauth.Reload.
	WatchInterval string `yaml:"watchinterval"`

	// DrainTimeout is the maximum time Shutdown waits for in-flight
	// requests to finish before giving up. The wait itself never panics.
	DrainTimeout string `yaml:"draintimeout"`

	// Cert authentication information
	CAPath   string `yaml:"capath"`
	CertPool *x509.CertPool

	// parsed duration values, populated by Validate
	idleTimeout     time.Duration
	absoluteTimeout time.Duration
	watchInterval   time.Duration
	drainTimeout    time.Duration

	htpasswd    *htpasswd.File
	cookieStore *sessions.CookieStore
}

// CreateConfig creates the default plugin configuration.
func CreateConfig() *Config {
	return &Config{
		CookieName:      `trauth`,
		CookiePath:      `/`,
		CookieSecure:    false,
		CookieHttpOnly:  false,
		Realm:           `Restricted`,
		IdleTimeout:     "1h",
		AbsoluteTimeout: "24h",
		AuthHeader:      defaultAuthHeader,
		WatchInterval:   "5s",
		DrainTimeout:    "5s",
	}
}

// parseDuration parses a configuration duration. An empty string yields the
// supplied default. The literal "0" disables the feature (zero duration).
func parseDuration(name, raw string, def time.Duration) (time.Duration, error) {
	if raw == "" {
		return def, nil
	}

	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("failed to parse %s duration %q: %w", name, raw, err)
	}

	if d < 0 {
		return 0, fmt.Errorf("%s duration must be zero or positive, got %q", name, raw)
	}

	return d, nil
}

// cookieMaxAge returns the Max-Age (in seconds) used for newly issued session
// cookies. It tracks the absolute deadline when one is configured, otherwise
// the idle window, otherwise a browser scoped session cookie.
func (c *Config) cookieMaxAge() int {
	if c.absoluteTimeout > 0 {
		return int(c.absoluteTimeout / time.Second)
	}

	if c.idleTimeout > 0 {
		return int(c.idleTimeout / time.Second)
	}

	return 0
}

// Validate parses configuration information.
//
// This function prepares the static parts of the configuration:
//  1. Session lifetime and operational durations
//  2. The session cookie store
//  3. Regular expressions / IP networks used by the rules engine
//
// Credential sources (htpasswd data, CA certificates) are loaded by
// buildState, which is also reused by hot reloads.
//
// For htpasswd, if Users is set a buffered reader is configured to parse
// that information. If UsersFile is set, a file read is configured.
//
// It is an error to set both.
func (c *Config) Validate() error {

	if c.Domain == "" {
		return fmt.Errorf("a cookie domain has not been configured")
	}

	// apply defaults for optional values
	if c.AuthHeader == "" {
		c.AuthHeader = defaultAuthHeader
	}

	var err error
	if c.idleTimeout, err = parseDuration("idletimeout", c.IdleTimeout, defaultIdleTimeout); err != nil {
		return err
	}

	if c.absoluteTimeout, err = parseDuration("absolutetimeout", c.AbsoluteTimeout, defaultAbsoluteTimeout); err != nil {
		return err
	}

	if c.watchInterval, err = parseDuration("watchinterval", c.WatchInterval, defaultWatchInterval); err != nil {
		return err
	}

	if c.drainTimeout, err = parseDuration("draintimeout", c.DrainTimeout, defaultDrainTimeout); err != nil {
		return err
	}

	// cookiestore setup
	if c.CookieKey == "" || len(c.CookieKey) != 32 {
		c.CookieKey = string(securecookie.GenerateRandomKey(32))
	}

	c.cookieStore = sessions.NewCookieStore([]byte(c.CookieKey))
	c.cookieStore.Options = &sessions.Options{
		Domain:   c.Domain,
		Path:     c.CookiePath,
		MaxAge:   c.cookieMaxAge(),
		HttpOnly: c.CookieHttpOnly,
		Secure:   c.CookieSecure,
	}

	// we enforce session expiry ourselves using the timestamps embedded in
	// the session value, so disable the codec's own age check.
	for _, codec := range c.cookieStore.Codecs {
		if sc, ok := codec.(*securecookie.SecureCookie); ok {
			sc.MaxAge(0)
		}
	}

	// process rules by compiling the provided regular expressions
	// and parsing Excluded IPNets
	for ridx, rule := range c.Rules {
		for sidx, exclude := range rule.Excludes {
			if exclude.IPNet != "" {
				_, subnet, err := net.ParseCIDR(exclude.IPNet)
				if err != nil {
					return fmt.Errorf("failed to parse source ip range '%s' for domain %s with error %s",
						exclude.IPNet, rule.Domain, err)
				}

				c.Rules[ridx].Excludes[sidx].ipNet = subnet
			}

			if exclude.Path != "" {
				rex, err := regexp.Compile(exclude.Path)
				if err != nil {
					return fmt.Errorf("failed to compile rule regex '%s' for domain %s", exclude.Path, rule.Domain)
				}

				// assign the compiled regex to the struct
				c.Rules[ridx].Excludes[sidx].regexPath = rex
			}
		}
	}

	// htpasswd setup
	if c.Users != "" && c.UsersFile != "" {
		return fmt.Errorf("both users and usersfile are set for '%s'", c.Domain)
	}

	return nil
}
