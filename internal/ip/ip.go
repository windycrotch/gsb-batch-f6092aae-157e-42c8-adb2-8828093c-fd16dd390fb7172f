package ip

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"time"
)

func GetPublicIP4Address() (string, error) {
	return GetPublicIP4AddressContext(context.Background())
}

func GetPublicIP6Address() (string, error) {
	return GetPublicIP6AddressContext(context.Background())
}

func GetPublicIP4AddressContext(ctx context.Context) (string, error) {
	return getPublicAddress(ctx, true)
}

func GetPublicIP6AddressContext(ctx context.Context) (string, error) {
	return getPublicAddress(ctx, false)
}

func getPublicAddress(ctx context.Context, ip4 bool) (string, error) {
	var proto string
	if ip4 {
		proto = "tcp4"
	} else {
		proto = "tcp6"
	}

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, proto, addr)
			},
		},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.cloudflare.com/cdn-cgi/trace", nil)
	if err != nil {
		return "", err
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}

	return extractIPAddress(string(body))
}

func extractIPAddress(response string) (string, error) {
	// Regular expression to match the IP address
	ipRegex := regexp.MustCompile(`\bip=(.*)\b`)

	// Find the first match in the response
	match := ipRegex.FindStringSubmatch(response)
	if len(match) > 1 {
		return match[1], nil
	}

	return "", fmt.Errorf("could not extract ip address from content: %s", response)
}
