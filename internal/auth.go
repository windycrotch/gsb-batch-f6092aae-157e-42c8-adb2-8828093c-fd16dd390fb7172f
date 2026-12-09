package tfaps

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Request Validation

// ValidateCookie verifies that a cookie matches the expected format of:
// Cookie = hash(secret, cookie domain, email, expires)|expires|email
func ValidateCookie(r *http.Request, c *http.Cookie) (string, error) {
	return validateCookieWithConfig(config, r, c)
}

func validateCookieWithConfig(cfg *Config, r *http.Request, c *http.Cookie) (string, error) {
	parts := strings.Split(c.Value, "|")

	if len(parts) != 3 {
		return "", errors.New("Invalid cookie format")
	}

	mac, err := base64.URLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", errors.New("Unable to decode cookie mac")
	}

	expectedSignature := cookieSignatureWithConfig(cfg, r, parts[2], parts[1])
	expected, err := base64.URLEncoding.DecodeString(expectedSignature)
	if err != nil {
		return "", errors.New("Unable to generate mac")
	}

	// Valid token?
	if !hmac.Equal(mac, expected) {
		return "", errors.New("Invalid cookie mac")
	}

	expires, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return "", errors.New("Unable to parse cookie expiry")
	}

	// Has it expired?
	if time.Unix(expires, 0).Before(time.Now()) {
		return "", errors.New("Cookie has expired")
	}

	// Looks valid
	return parts[2], nil
}

// ValidateEmail checks if the given email address matches either a whitelisted
// email address, as defined by the "whitelist" config parameter. Or is part of
// a permitted domain, as defined by the "domains" config parameter
func ValidateEmail(email, ruleName string) bool {
	return validateEmailWithConfig(config, email, ruleName)
}

func validateEmailWithConfig(cfg *Config, email, ruleName string) bool {
	// Use global config by default
	whitelist := cfg.Whitelist
	domains := cfg.Domains

	if rule, ok := cfg.Rules[ruleName]; ok {
		// Override with rule config if found
		if len(rule.Whitelist) > 0 || len(rule.Domains) > 0 {
			whitelist = rule.Whitelist
			domains = rule.Domains
		}
	}

	// Do we have any validation to perform?
	if len(whitelist) == 0 && len(domains) == 0 {
		return true
	}

	// Email whitelist validation
	if len(whitelist) > 0 {
		if ValidateWhitelist(email, whitelist) {
			return true
		}

		// If we're not matching *either*, stop here
		if !cfg.MatchWhitelistOrDomain {
			return false
		}
	}

	// Domain validation
	if len(domains) > 0 && ValidateDomains(email, domains) {
		return true
	}

	return false
}

// ValidateWhitelist checks if the email is in whitelist
func ValidateWhitelist(email string, whitelist CommaSeparatedList) bool {
	for _, whitelist := range whitelist {
		if email == whitelist {
			return true
		}
	}
	return false
}

// ValidateDomains checks if the email matches a whitelisted domain
func ValidateDomains(email string, domains CommaSeparatedList) bool {
	parts := strings.Split(email, "@")
	if len(parts) < 2 {
		return false
	}
	for _, domain := range domains {
		if domain == parts[1] {
			return true
		}
	}
	return false
}

// Utility methods

// Get the redirect base
func redirectBase(r *http.Request) string {
	return fmt.Sprintf("%s://%s", r.Header.Get("X-Forwarded-Proto"), r.Host)
}

// Return url
func returnUrl(r *http.Request) string {
	return fmt.Sprintf("%s%s", redirectBase(r), r.URL.Path)
}

// Get oauth redirect uri
func redirectUri(r *http.Request) string {
	return redirectUriWithConfig(config, r)
}

func redirectUriWithConfig(cfg *Config, r *http.Request) string {
	if use, _ := useAuthDomainWithConfig(cfg, r); use {
		p := r.Header.Get("X-Forwarded-Proto")
		return fmt.Sprintf("%s://%s%s", p, cfg.AuthHost, cfg.Path)
	}

	return fmt.Sprintf("%s%s", redirectBase(r), cfg.Path)
}

// Should we use auth host + what it is
func useAuthDomain(r *http.Request) (bool, string) {
	return useAuthDomainWithConfig(config, r)
}

func useAuthDomainWithConfig(cfg *Config, r *http.Request) (bool, string) {
	if cfg.AuthHost == "" {
		return false, ""
	}

	// Does the request match a given cookie domain?
	reqMatch, reqHost := matchCookieDomainsWithConfig(cfg, r.Host)

	// Do any of the auth hosts match a cookie domain?
	authMatch, authHost := matchCookieDomainsWithConfig(cfg, cfg.AuthHost)

	// We need both to match the same domain
	return reqMatch && authMatch && reqHost == authHost, reqHost
}

// Cookie methods

// MakeCookie creates an auth cookie
func MakeCookie(r *http.Request, email string) *http.Cookie {
	return makeCookieWithConfig(config, r, email)
}

func makeCookieWithConfig(cfg *Config, r *http.Request, email string) *http.Cookie {
	expires := cookieExpiryWithConfig(cfg)
	mac := cookieSignatureWithConfig(cfg, r, email, fmt.Sprintf("%d", expires.Unix()))
	value := fmt.Sprintf("%s|%d|%s", mac, expires.Unix(), email)

	return &http.Cookie{
		Name:     cfg.CookieName,
		Value:    value,
		Path:     "/",
		Domain:   cookieDomainWithConfig(cfg, r),
		HttpOnly: true,
		Secure:   !cfg.InsecureCookie,
		Expires:  expires,
	}
}

// ClearCookie clears the auth cookie
func ClearCookie(r *http.Request) *http.Cookie {
	return clearCookieWithConfig(config, r)
}

func clearCookieWithConfig(cfg *Config, r *http.Request) *http.Cookie {
	return &http.Cookie{
		Name:     cfg.CookieName,
		Value:    "",
		Path:     "/",
		Domain:   cookieDomainWithConfig(cfg, r),
		HttpOnly: true,
		Secure:   !cfg.InsecureCookie,
		Expires:  time.Now().Local().Add(time.Hour * -1),
	}
}

// Browser correlation cookie.
//
// A stable random id per browser lets the gateway group the several login
// flows that concurrent tabs initiate and apply the single-session-per-browser
// ownership rule. It is not a credential and carries no user identity; the
// signed auth cookie plus server-side session registry remain the trust root.
func browserCookieName(cfg *Config) string {
	return cfg.CookieName + "_bid"
}

func makeBrowserCookieWithConfig(cfg *Config, r *http.Request, id string) *http.Cookie {
	return &http.Cookie{
		Name:     browserCookieName(cfg),
		Value:    id,
		Path:     "/",
		Domain:   cookieDomainWithConfig(cfg, r),
		HttpOnly: true,
		Secure:   !cfg.InsecureCookie,
		Expires:  time.Now().Local().Add(30 * 24 * time.Hour),
	}
}

func clearBrowserCookieWithConfig(cfg *Config, r *http.Request) *http.Cookie {
	c := clearCookieWithConfig(cfg, r)
	c.Name = browserCookieName(cfg)
	return c
}

// browserIDFromRequest returns the browser correlation id carried by the
// request, or "" when the browser has no such cookie.
func browserIDFromRequest(cfg *Config, r *http.Request) string {
	if c, err := r.Cookie(browserCookieName(cfg)); err == nil {
		return c.Value
	}
	return ""
}

// MakeCSRFCookie makes a csrf cookie (used during login only)
//
// Note, CSRF cookies live shorter than auth cookies, a fixed 1h.
// That's because some CSRF cookies may belong to auth flows that don't complete
// and thus may not get cleared by ClearCookie.
func MakeCSRFCookie(r *http.Request, pinId string, redirectUri string) *http.Cookie {
	return makeCSRFCookieWithConfig(config, r, pinId, redirectUri)
}

func makeCSRFCookieWithConfig(cfg *Config, r *http.Request, pinId string, redirectURI string) *http.Cookie {
	return &http.Cookie{
		Name:     cfg.CSRFCookieName,
		Value:    fmt.Sprintf("%s:%s", pinId, redirectURI),
		Path:     "/",
		Domain:   csrfCookieDomainWithConfig(cfg, r),
		HttpOnly: true,
		Secure:   !cfg.InsecureCookie,
		Expires:  time.Now().Local().Add(time.Hour * 1),
	}
}

// ClearCSRFCookie makes an expired csrf cookie to clear csrf cookie
func ClearCSRFCookie(r *http.Request, c *http.Cookie) *http.Cookie {
	return clearCSRFCookieWithConfig(config, r, c)
}

func clearCSRFCookieWithConfig(cfg *Config, r *http.Request, c *http.Cookie) *http.Cookie {
	return &http.Cookie{
		Name:     c.Name,
		Value:    "",
		Path:     "/",
		Domain:   csrfCookieDomainWithConfig(cfg, r),
		HttpOnly: true,
		Secure:   !cfg.InsecureCookie,
		Expires:  time.Now().Local().Add(time.Hour * -1),
	}
}

// FindCSRFCookie extracts the CSRF cookie from the request based on state.
func FindCSRFCookie(r *http.Request) (c *http.Cookie, err error) {
	// Check for CSRF cookie
	return r.Cookie(config.CSRFCookieName)
}

// ValidateCSRFCookie validates the csrf cookie against state
func ValidateCSRFCookie(c *http.Cookie) (valid bool, pinId string, redirect string, err error) {
	split := strings.Index(c.Value, ":")
	if split == -1 {
		return false, "", "", errors.New("invalid CSRF cookie value")
	}

	// Valid, return provider and redirect
	return true, c.Value[:split], c.Value[split+1:], nil
}

// Cookie domain
func cookieDomain(r *http.Request) string {
	return cookieDomainWithConfig(config, r)
}

func cookieDomainWithConfig(cfg *Config, r *http.Request) string {
	// Check if any of the given cookie domains matches
	_, domain := matchCookieDomainsWithConfig(cfg, r.Host)
	return domain
}

// Cookie domain
func csrfCookieDomain(r *http.Request) string {
	return csrfCookieDomainWithConfig(config, r)
}

func csrfCookieDomainWithConfig(cfg *Config, r *http.Request) string {
	var host string
	if use, domain := useAuthDomainWithConfig(cfg, r); use {
		host = domain
	} else {
		host = r.Host
	}

	// Remove port
	p := strings.Split(host, ":")
	return p[0]
}

// Return matching cookie domain if exists
func matchCookieDomains(domain string) (bool, string) {
	return matchCookieDomainsWithConfig(config, domain)
}

func matchCookieDomainsWithConfig(cfg *Config, domain string) (bool, string) {
	// Remove port
	p := strings.Split(domain, ":")

	for _, d := range cfg.CookieDomains {
		if d.Match(p[0]) {
			return true, d.Domain
		}
	}

	return false, p[0]
}

// Create cookie hmac
func cookieSignature(r *http.Request, email, expires string) string {
	return cookieSignatureWithConfig(config, r, email, expires)
}

func cookieSignatureWithConfig(cfg *Config, r *http.Request, email, expires string) string {
	hash := hmac.New(sha256.New, cfg.Secret)
	hash.Write([]byte(cookieDomainWithConfig(cfg, r)))
	hash.Write([]byte(email))
	hash.Write([]byte(expires))
	return base64.URLEncoding.EncodeToString(hash.Sum(nil))
}

// Get cookie expiry
func cookieExpiry() time.Time {
	return cookieExpiryWithConfig(config)
}

func cookieExpiryWithConfig(cfg *Config) time.Time {
	return time.Now().Local().Add(cfg.Lifetime)
}

// CookieDomain holds cookie domain info
type CookieDomain struct {
	Domain       string
	DomainLen    int
	SubDomain    string
	SubDomainLen int
}

// NewCookieDomain creates a new CookieDomain from the given domain string
func NewCookieDomain(domain string) *CookieDomain {
	return &CookieDomain{
		Domain:       domain,
		DomainLen:    len(domain),
		SubDomain:    fmt.Sprintf(".%s", domain),
		SubDomainLen: len(domain) + 1,
	}
}

// Match checks if the given host matches this CookieDomain
func (c *CookieDomain) Match(host string) bool {
	// Exact domain match?
	if host == c.Domain {
		return true
	}

	// Subdomain match?
	if len(host) >= c.SubDomainLen && host[len(host)-c.SubDomainLen:] == c.SubDomain {
		return true
	}

	return false
}

// UnmarshalFlag converts a string to a CookieDomain
func (c *CookieDomain) UnmarshalFlag(value string) error {
	*c = *NewCookieDomain(value)
	return nil
}

// MarshalFlag converts a CookieDomain to a string
func (c *CookieDomain) MarshalFlag() (string, error) {
	return c.Domain, nil
}

// CookieDomains provides legacy sypport for comma separated list of cookie domains
type CookieDomains []CookieDomain

// UnmarshalFlag converts a comma separated list of cookie domains to an array
// of CookieDomain
func (c *CookieDomains) UnmarshalFlag(value string) error {
	if len(value) > 0 {
		for _, d := range strings.Split(value, ",") {
			cookieDomain := NewCookieDomain(d)
			*c = append(*c, *cookieDomain)
		}
	}
	return nil
}

// MarshalFlag converts an array of CookieDomain to a comma separated list
func (c *CookieDomains) MarshalFlag() (string, error) {
	var domains []string
	for _, d := range *c {
		domains = append(domains, d.Domain)
	}
	return strings.Join(domains, ","), nil
}
