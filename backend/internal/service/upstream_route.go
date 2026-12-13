package service

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

const upstreamRouteKey = "sub2api.upstream_route"

// UpstreamRoute is a by-value snapshot. An error recorded before a retry
// must keep the original route, even if the next attempt uses another one.
type UpstreamRoute struct {
	Transport, Detail string
	AccountID         int64
	RetryAfterMS      int64
}

func RequestUpstreamRoute(c *gin.Context) UpstreamRoute {
	if c == nil {
		return UpstreamRoute{}
	}
	v, _ := c.Get(upstreamRouteKey)
	route, _ := v.(UpstreamRoute)
	return route
}

func (a *groupSmartWSAttempt) publishRoute(accountID int64, response *http.Response) {
	if a == nil || a.ginContext == nil {
		return
	}
	publishUpstreamRoute(a.ginContext, UpstreamRoute{Transport: a.transport, Detail: a.detail, AccountID: accountID}, response)
}

func recordHTTPRoute(c *gin.Context, accountID int64, response *http.Response) {
	publishUpstreamRoute(c, UpstreamRoute{Transport: "http", Detail: "direct", AccountID: accountID}, response)
}

func publishUpstreamRoute(c *gin.Context, route UpstreamRoute, response *http.Response) {
	if c == nil {
		return
	}
	if response != nil && response.StatusCode == http.StatusTooManyRequests {
		if delay, ok := parseUpstreamRetryAfterDelay(response.Header, nil); ok && delay > 0 {
			route.RetryAfterMS = delay.Milliseconds()
		}
	}
	c.Set(upstreamRouteKey, route)
}

func (a *groupSmartWSAttempt) nativeWS(accountID int64) {
	a.recordRoute("ws", "native")
	a.publishRoute(accountID, nil)
}
