package service

import "net/http"

func (s *OpenAIGatewayService) SetPluginManager(manager *PluginManager) {
	s.pluginManager = manager
}

// doOpenAIUpstream 只在 OpenAI OAuth 能力绑定已启用时把真实请求交给插件。
// 插件返回标准 http.Response，响应解析、错误映射、SSE 和计费仍由现有核心链处理。
func (s *OpenAIGatewayService) doOpenAIUpstream(request *http.Request, proxyURL string, account *Account) (resp *http.Response, err error) {
	attempt, _ := request.Context().Value(groupSmartWSAttemptKey{}).(*groupSmartWSAttempt)
	defer func() { attempt.publishRoute(account.ID, resp) }()
	// Compact/model fallback loops may retry inside Forward. Once a WS message
	// has been dispatched, even an internal retry must not generate it twice.
	if attempt != nil && attempt.sent.Load() {
		if attempt.httpFallbackPending.CompareAndSwap(true, false) {
			return s.doGroupSmartWSHTTPFallback(request, account, attempt)
		}
		return nil, finishGroupSmartWSAttempt(attempt, errSmartWSAlreadyDispatched)
	}
	if account.Platform == PlatformOpenAI && account.Type == AccountTypeOAuth && account.ProxyID != nil {
		resolved, err := resolveOpenAIAccountProxyURL(request.Context(), account, nil)
		if err != nil {
			return nil, err
		}
		proxyURL = resolved
	}

	attempt.recordRoute("http", "direct")
	if response, handled, err := s.tryGroupSmartWS(request, proxyURL, account); handled {
		return response, err
	}

	if s.pluginManager != nil {
		response, handled, err := s.pluginManager.RoundTripOpenAIOAuth(request.Context(), request, proxyURL, account)
		if handled {
			attempt.recordRoute("", "plugin")
			return response, err
		}
	}
	// Compress only what goes over the wire, after every step that reads or
	// rewrites the body (including plugins) has run.
	if err := applyCodexRequestCompression(request, account); err != nil {
		return nil, err
	}
	return s.httpUpstream.Do(request, proxyURL, account.ID, account.Concurrency)
}

// doOpenAIAccountTestUpstream 让 OpenAI OAuth 账号测试与真实转发使用同一插件路径。
// API Key 和未命中插件的账号保持各自原有的 HTTPUpstream 行为。
func (s *AccountTestService) doOpenAIAccountTestUpstream(
	request *http.Request,
	proxyURL string,
	account *Account,
	useTLSFallback bool,
) (*http.Response, error) {
	if account.Platform == PlatformOpenAI && account.Type == AccountTypeOAuth && account.ProxyID != nil {
		resolved, err := resolveOpenAIAccountProxyURL(request.Context(), account, nil)
		if err != nil {
			return nil, err
		}
		proxyURL = resolved
	}
	if s.pluginManager != nil {
		response, handled, err := s.pluginManager.RoundTripOpenAIOAuth(request.Context(), request, proxyURL, account)
		if handled {
			return response, err
		}
	}
	if useTLSFallback {
		return s.httpUpstream.DoWithTLS(
			request,
			proxyURL,
			account.ID,
			account.Concurrency,
			s.tlsFPProfileService.ResolveTLSProfile(account),
		)
	}
	return s.httpUpstream.Do(request, proxyURL, account.ID, account.Concurrency)
}
