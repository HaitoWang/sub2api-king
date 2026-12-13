package admin

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

func (h *SettingHandler) GetSmartWSCapacity(c *gin.Context) {
	policy, err := h.settingService.GetSmartWSCapacity(c.Request.Context())
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	h.writeSmartWSCapacity(c, policy)
}

func (h *SettingHandler) UpdateSmartWSCapacity(c *gin.Context) {
	var in struct {
		PerAccount int    `json:"max_conns_per_account"`
		Total      int    `json:"max_conns_total"`
		Revision   *int64 `json:"revision"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 1024))
	dec.DisallowUnknownFields()
	if dec.Decode(&in) != nil || dec.Decode(&struct{}{}) != io.EOF || in.Revision == nil {
		response.BadRequest(c, "请提供单账号上限、进程上限和配置版本")
		return
	}
	updated, err := h.settingService.UpdateSmartWSCapacity(c.Request.Context(), service.SmartWSCapacity{PerAccount: in.PerAccount, Total: in.Total, Revision: *in.Revision})
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	h.writeSmartWSCapacity(c, updated)
}

func (h *SettingHandler) writeSmartWSCapacity(c *gin.Context, policy service.SmartWSCapacity) {
	stats := service.GroupSmartWSRuntimeStats()
	runtime := gin.H{}
	for _, k := range []string{"account_count", "account_capacity", "capacity_limit", "capacity", "connections", "active", "idle", "connecting", "prewarm_ready", "prewarm_tls_ready"} {
		runtime[k] = stats[k]
	}
	runtime["prewarm_target"] = h.settingService.SmartWSPrewarmTarget()
	response.Success(c, gin.H{"limits": policy, "defaults": h.settingService.SmartWSCapacityDefaults(), "runtime": runtime})
}
