package tfaps

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
)

// Production Plex endpoints. They are defaults for PlexClient; tests and
// out-of-process verification can point BaseURL at an httptest mock via the
// --plex-base-url / PLEX_BASE_URL configuration.
const (
	defaultPlexAPIBase  = "https://plex.tv"
	defaultPlexLoginURL = "https://app.plex.tv/auth/#!"

	pinPath       = "/api/v2/pins"
	userPath      = "/users/account"
	resourcesPath = "/api/resources"
)

// HTTP timeouts / body bounds for outbound Plex calls. The client timeout is a
// backstop; request contexts are also cancelled during graceful shutdown so
// in-flight callbacks fail fast instead of stranding the shutdown.
const (
	plexHTTPTimeout  = 10 * time.Second
	plexMaxBodyBytes = 1 << 20 // 1 MiB, far above any Plex XML response
)

type AccessTier int64

const (
	NoAccess AccessTier = iota
	NormalUser
	HomeUser
	Owner
)

func (a AccessTier) String() string {
	switch a {
	case NoAccess:
		return "NoAccess"
	case NormalUser:
		return "NormalUser"
	case HomeUser:
		return "HomeUser"
	case Owner:
		return "Owner"
	}
	return "Unknown"
}

// Pin A pin response from Plex's auth system
type Pin struct {
	XMLName xml.Name `xml:"pin"`
	Id      string   `xml:"id,attr"`
	Code    string   `xml:"code,attr"`
	Token   string   `xml:"authToken,attr"`
}

// User A user record from Plex, deserialized from XML
type User struct {
	XMLName xml.Name `xml:"user"`
	Email   string   `xml:"email,attr"`
}

// Resources A collection of device resources associated with a User
type Resources struct {
	XMLName xml.Name `xml:"MediaContainer"`
	Devices []struct {
		ClientIdentifier string `xml:"clientIdentifier,attr"`
		Owned            string `xml:"owned,attr"`
		Home             string `xml:"home,attr"`
	} `xml:"Device"`
}

// PlexClient is the outbound adapter for the Plex API. A zero-value-ish client
// is created by NewPlexClient; BaseURL may be overridden by tests.
type PlexClient struct {
	// BaseURL is the Plex API root (pin/user/resources endpoints).
	BaseURL string
	// LoginURL is the browser-facing Plex auth page (with fragment).
	LoginURL string
	// HTTP is the outbound HTTP client; nil uses a bounded default.
	HTTP *http.Client
	// ClientIdentifier is sent in X-Plex-Client-Identifier.
	ClientIdentifier string
	// Product is sent in X-Plex-Product.
	Product string
	// ServerIdentifier is the Plex server the user must be a member of.
	ServerIdentifier string
}

// NewPlexClient builds a client rooted at apiBase (empty -> production default).
// Header/identity fields are filled lazily from the global config when left
// unset, so the legacy package-level helpers keep working in the real process.
func NewPlexClient(apiBase string) *PlexClient {
	if strings.TrimSpace(apiBase) == "" {
		apiBase = defaultPlexAPIBase
	}
	return &PlexClient{
		BaseURL:  strings.TrimRight(apiBase, "/"),
		LoginURL: defaultPlexLoginURL,
		HTTP:     &http.Client{Timeout: plexHTTPTimeout},
	}
}

// NewPlexClientForConfig builds a client fully wired to a Config.
func NewPlexClientForConfig(cfg *Config) *PlexClient {
	c := NewPlexClient(cfg.PlexBaseURL)
	c.Product = cfg.Product
	c.ClientIdentifier = cfg.ClientIdentifier
	c.ServerIdentifier = cfg.ServerIdentifier
	return c
}

// defaultPlex is used by the legacy package-level helper functions.
var defaultPlex = NewPlexClient(defaultPlexAPIBase)

func (c *PlexClient) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: plexHTTPTimeout}
}

func (c *PlexClient) addHeaders(req *http.Request) {
	product := c.Product
	clientID := c.ClientIdentifier
	if config != nil {
		if product == "" {
			product = config.Product
		}
		if clientID == "" {
			clientID = config.ClientIdentifier
		}
	}
	req.Header.Add("X-Plex-Product", product)
	req.Header.Add("X-Plex-Client-Identifier", clientID)
}

func addTokenHeader(req *http.Request, token string) {
	req.Header.Add("X-Plex-Token", token)
}

// do performs the request, checks the status code and decodes the XML body.
func (c *PlexClient) do(ctx context.Context, logger *logrus.Entry, req *http.Request, output interface{}) error {
	req = req.WithContext(ctx)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		if logger != nil {
			logger.WithField("error", err).Error("Error sending request to Plex")
		}
		return errors.New("failure while sending request to Plex")
	}
	defer resp.Body.Close()

	body := io.LimitReader(resp.Body, plexMaxBodyBytes)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(body, 4<<10))
		if logger != nil {
			logger.WithFields(logrus.Fields{
				"status": resp.StatusCode,
				"body":   Sanitize(string(b)),
			}).Error("Plex returned non-success status")
		}
		return fmt.Errorf("Plex API returned status %d", resp.StatusCode)
	}

	if err := xml.NewDecoder(body).Decode(output); err != nil {
		if logger != nil {
			logger.WithField("error", err).Error("Error unmarshalling Plex response")
		}
		return errors.New("failure unmarshalling Plex response")
	}
	return nil
}

// GetPin Retrieve a Pin (with Id and Code) from Plex
func (c *PlexClient) GetPin(ctx context.Context, logger *logrus.Entry) (Pin, error) {
	pinURL := c.BaseURL + pinPath

	q := url.Values{}
	q.Set("strong", "true")
	pinURL = pinURL + "?" + q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, pinURL, nil)
	if err != nil {
		return Pin{}, errors.New("unable to construct pin request")
	}
	c.addHeaders(req)
	var pinResp Pin
	if err := c.do(ctx, logger, req, &pinResp); err != nil {
		return Pin{}, err
	}
	if pinResp.Id == "" || pinResp.Code == "" {
		return Pin{}, errors.New("Plex pin response missing id or code")
	}
	return pinResp, nil
}

// GetLoginURL Construct a login URL for authenticating with Plex
func (c *PlexClient) GetLoginURL(redirectURI, code string) string {
	clientID := c.ClientIdentifier
	if clientID == "" && config != nil {
		clientID = config.ClientIdentifier
	}
	// Can't use url.Parse here, since Plex API wants a leading fragment for some reason
	q := url.Values{}
	q.Set("clientID", clientID)
	q.Set("code", code)
	q.Set("forwardUrl", redirectURI)
	loginBase := c.LoginURL
	if loginBase == "" {
		loginBase = defaultPlexLoginURL
	}
	return fmt.Sprintf("%s?%s", loginBase, q.Encode())
}

// GetToken Retrieve an authentication Token using a Pin. A pin that has not
// been approved yields an empty authToken attribute; that is treated as a
// failure so the callback never mints a session without a real token.
func (c *PlexClient) GetToken(ctx context.Context, logger *logrus.Entry, pinId string) (string, error) {
	pinURL := c.BaseURL + pinPath + "/" + url.PathEscape(pinId)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, pinURL, nil)
	if err != nil {
		return "", errors.New("unable to construct pin request")
	}
	c.addHeaders(req)
	var pin Pin
	if err := c.do(ctx, logger, req, &pin); err != nil {
		return "", err
	}
	if pin.Token == "" {
		return "", errors.New("pin has no authorized token yet")
	}
	return pin.Token, nil
}

// GetUser Retrieve an authenticated User
func (c *PlexClient) GetUser(ctx context.Context, logger *logrus.Entry, token string) (User, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+userPath, nil)
	if err != nil {
		return User{}, errors.New("unable to construct user request")
	}
	c.addHeaders(req)
	addTokenHeader(req, token)
	var user User
	if err := c.do(ctx, logger, req, &user); err != nil {
		return User{}, err
	}
	if user.Email == "" {
		return User{}, errors.New("Plex user response missing email")
	}
	return user, nil
}

// GetAccessTier Retrieve the access tier of this user on a configured server
func (c *PlexClient) GetAccessTier(ctx context.Context, logger *logrus.Entry, token string) (AccessTier, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+resourcesPath, nil)
	if err != nil {
		return NoAccess, errors.New("unable to construct resources request")
	}
	c.addHeaders(req)
	addTokenHeader(req, token)
	var resources Resources
	if err := c.do(ctx, logger, req, &resources); err != nil {
		return NoAccess, err
	}

	serverID := c.ServerIdentifier
	if serverID == "" && config != nil {
		serverID = config.ServerIdentifier
	}
	for _, device := range resources.Devices {
		if device.ClientIdentifier == serverID {
			if device.Owned == "1" {
				return Owner, nil
			}
			if device.Home == "1" {
				return HomeUser, nil
			}
			return NormalUser, nil
		}
	}
	return NoAccess, nil
}

// Legacy package-level helpers retained for backward compatibility with
// existing callers/tests. They use the production-default client.

func doReq(logger *logrus.Entry, req *http.Request, output interface{}) error {
	return defaultPlex.do(context.Background(), logger, req, output)
}

// GetPin Retrieve a Pin (with Id and Code) from Plex
func GetPin(logger *logrus.Entry) (Pin, error) {
	return defaultPlex.GetPin(context.Background(), logger)
}

// GetLoginURL Construct a login URL for authenticating with Plex
func GetLoginURL(redirectURI, code string) string {
	return defaultPlex.GetLoginURL(redirectURI, code)
}

// GetToken Retrieve an authentication Token using a Pin
func GetToken(logger *logrus.Entry, pinId string) (string, error) {
	return defaultPlex.GetToken(context.Background(), logger, pinId)
}

// GetUser Retrieve an authenticated User
func GetUser(logger *logrus.Entry, token string) (User, error) {
	return defaultPlex.GetUser(context.Background(), logger, token)
}

// GetAccessTier Retrieve the access tier of this user on a configured server
func GetAccessTier(logger *logrus.Entry, token string) (AccessTier, error) {
	return defaultPlex.GetAccessTier(context.Background(), logger, token)
}
