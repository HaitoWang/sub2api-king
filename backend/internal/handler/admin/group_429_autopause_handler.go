package admin

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// GetGroup429AutoPause is registered inside the existing administrator-only group.
func (h *SettingHandler) GetGroup429AutoPause(c *gin.Context) {
	id, ok := groupSmartWSID(c)
	if !ok {
		return
	}
	policy, err := h.settingService.GetGroup429AutoPause(c.Request.Context(), id)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, policy)
}

func (h *SettingHandler) UpdateGroup429AutoPause(c *gin.Context) {
	id, ok := groupSmartWSID(c)
	if !ok {
		return
	}
	var input struct {
		Enabled          *bool  `json:"enabled"`
		Revision         *int64 `json:"revision"`
		WindowSeconds    *int   `json:"window_seconds"`
		FailureThreshold *int   `json:"failure_threshold"`
		QuotaThreshold   *int   `json:"quota_threshold"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		response.BadRequest(c, "请填写完整的429停调设置")
		return
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF || input.Enabled == nil || input.Revision == nil || *input.Revision < 0 || input.WindowSeconds == nil || input.FailureThreshold == nil || input.QuotaThreshold == nil {
		response.BadRequest(c, "429停调设置格式无效，请重新加载后保存")
		return
	}
	policy, err := h.settingService.UpdateGroup429AutoPause(c.Request.Context(), id, service.Group429AutoPausePolicy{Enabled: *input.Enabled, Revision: *input.Revision, WindowSeconds: *input.WindowSeconds, FailureThreshold: *input.FailureThreshold, QuotaThreshold: *input.QuotaThreshold})
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, policy)
}
