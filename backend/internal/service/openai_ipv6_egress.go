package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// resolveOpenAIAccountProxyURL fails closed for an explicitly assigned proxy.
// Database/cache misses must never silently change the account's public IP.
func resolveOpenAIAccountProxyURL(ctx context.Context, account *Account, repo ProxyRepository) (string, error) {
	if account == nil || account.ProxyID == nil {
		return "", nil
	}
	p := account.Proxy
	if p == nil || p.ID != *account.ProxyID {
		if repo == nil {
			return "", fmt.Errorf("account %d proxy %d is unavailable", account.ID, *account.ProxyID)
		}
		var err error
		p, err = repo.GetByID(ctx, *account.ProxyID)
		if err != nil || p == nil {
			return "", fmt.Errorf("account %d proxy %d could not be loaded", account.ID, *account.ProxyID)
		}
	}
	if p.Host == "" || p.Port <= 0 || (p.Status != "" && p.Status != StatusActive) || p.IsExpired(time.Now()) {
		return "", fmt.Errorf("account %d assigned proxy is not usable", account.ID)
	}
	return p.URL(), nil
}

type openAIIPv6Lease struct {
	ID       string `json:"id"`
	Address  string `json:"address"`
	Username string `json:"username"`
	Password string `json:"password"`
}

// New accounts reserve a ready lease before becoming schedulable. Configuration
// is opt-in, and only affects OpenAI OAuth accounts with no explicit proxy.
func provisionOpenAIIPv6Proxy(ctx context.Context, repo ProxyRepository) (*Proxy, error) {
	endpoint := strings.TrimSpace(os.Getenv("OPENAI_IPV6_EGRESS_CONTROL_URL"))
	if endpoint == "" {
		return nil, nil
	}
	if repo == nil {
		return nil, fmt.Errorf("IPv6 egress proxy repository unavailable")
	}
	controlURL, err := url.Parse(endpoint)
	if err != nil || (controlURL.Scheme != "http" && controlURL.Scheme != "https") || controlURL.Host == "" || controlURL.User != nil {
		return nil, fmt.Errorf("invalid IPv6 egress control URL")
	}
	proxyHost, proxyPort, err := net.SplitHostPort(os.Getenv("OPENAI_IPV6_EGRESS_PROXY_ADDRESS"))
	if err != nil {
		return nil, fmt.Errorf("invalid IPv6 egress proxy address")
	}
	port, err := strconv.Atoi(proxyPort)
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid IPv6 egress proxy port")
	}
	secret, err := os.ReadFile(os.Getenv("OPENAI_IPV6_EGRESS_CONTROL_TOKEN_FILE")) // #nosec G703 -- Credential path is deployment-owned environment configuration, not request input.
	if err != nil || len(bytes.TrimSpace(secret)) < 32 {
		return nil, fmt.Errorf("IPv6 egress control credential unavailable")
	}
	id := make([]byte, 16)
	if _, err = rand.Read(id); err != nil {
		return nil, err
	}
	body, _ := json.Marshal(map[string]string{"id": "oauth-" + hex.EncodeToString(id)})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(endpoint, "/")+"/v1/leases", bytes.NewReader(body)) // #nosec G704 -- Endpoint is deployment-owned, parsed above, and cannot be selected by request input.
	if err != nil {
		return nil, fmt.Errorf("IPv6 egress request failed")
	}
	request.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(secret)))
	request.Header.Set("Content-Type", "application/json")
	// Do not use environment proxies or follow redirects with a control secret.
	transport := &http.Transport{DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext, DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(request) // #nosec G704 -- Uses the validated deployment endpoint with redirects and environment proxies disabled.
	if err != nil {
		return nil, fmt.Errorf("IPv6 egress service unavailable")
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("IPv6 egress reservation failed (HTTP %d)", response.StatusCode)
	}
	var l openAIIPv6Lease
	if err = json.NewDecoder(io.LimitReader(response.Body, 8192)).Decode(&l); err != nil || net.ParseIP(l.Address) == nil || !strings.HasPrefix(l.Username, "v6-") || len(l.Password) < 32 {
		return nil, fmt.Errorf("invalid IPv6 egress lease response")
	}
	p := &Proxy{Name: "IPv6 · " + l.Address, Protocol: "http", Host: proxyHost, Port: port, Username: l.Username, Password: l.Password, Status: StatusActive, FallbackMode: FallbackModeNone}
	if err = repo.Create(ctx, p); err != nil {
		return nil, fmt.Errorf("persist IPv6 account proxy: %w", err)
	}
	return p, nil
}

func (s *adminServiceImpl) prepareOpenAIIPv6Account(ctx context.Context, account *Account) error {
	return PrepareOpenAIIPv6Account(ctx, s.proxyRepo, account)
}

// PrepareOpenAIIPv6Account is shared by all account creation/import paths.
func PrepareOpenAIIPv6Account(ctx context.Context, repo ProxyRepository, account *Account) error {
	if account == nil {
		return ErrAccountNilInput
	}
	_, carriesReservation := account.Credentials["egress_proxy_id"]
	if os.Getenv("OPENAI_IPV6_EGRESS_CONTROL_URL") == "" && !carriesReservation {
		return nil
	}

	if account.Platform != PlatformOpenAI || account.Type != AccountTypeOAuth || account.IsCredentialShadow() {
		return nil
	}
	// The authorization-code exchange reserved this proxy before the account
	// existed. The UI carries its ID into account creation, never a secret.
	if account.ProxyID == nil {
		if value, ok := account.Credentials["egress_proxy_id"]; ok {
			n, err := strconv.ParseInt(fmt.Sprint(value), 10, 64)
			if err != nil || n <= 0 {
				return fmt.Errorf("invalid OAuth egress proxy id")
			}
			account.ProxyID = &n
		}
	}
	delete(account.Credentials, "egress_proxy_id")
	if account.ProxyID != nil {
		_, err := resolveOpenAIAccountProxyURL(ctx, account, repo)
		return err
	}
	p, err := provisionOpenAIIPv6Proxy(ctx, repo)
	if err != nil {
		return err
	}
	if p != nil {
		account.ProxyID = &p.ID
		account.Proxy = p
	}
	return nil
}
