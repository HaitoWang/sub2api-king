package admin

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// GetGroupDegradeCheck returns the group's generic fast degradation policy and live runtime status.
func (h *SettingHandler) GetGroupDegradeCheck(c *gin.Context) {
	id, ok := groupSmartWSID(c)
	if !ok {
		return
	}
	policy, err := h.settingService.GetGroupDegradeCheck(c.Request.Context(), id)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	var status service.GroupDegradeCheckRuntimeStatus
	if h.groupDegradeCheckService != nil {
		status = h.groupDegradeCheckService.GetGroupStatus(id, policy)
	}
	response.Success(c, service.GroupDegradeCheckState{
		Policy:            policy,
		Status:            status,
		InterceptionStats: h.groupDegradeCheckService.GetInterceptionStats(c.Request.Context(), id),
	})
}

// UpdateGroupDegradeCheck saves the group's generic fast degradation detection settings via revision CAS.
func (h *SettingHandler) UpdateGroupDegradeCheck(c *gin.Context) {
	id, ok := groupSmartWSID(c)
	if !ok {
		return
	}
	var input struct {
		Enabled         *bool  `json:"enabled"`
		IntervalMinutes *int   `json:"interval_minutes"`
		AutoPause       *bool  `json:"auto_pause"`
		Revision        *int64 `json:"revision"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		response.BadRequest(c, "请填写完整的降智检测设置")
		return
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF || input.Enabled == nil || input.IntervalMinutes == nil || input.AutoPause == nil || input.Revision == nil || *input.Revision < 0 {
		response.BadRequest(c, "降智检测设置格式无效，请重新加载后保存")
		return
	}
	policy, err := h.settingService.UpdateGroupDegradeCheck(c.Request.Context(), id, service.GroupDegradeCheckPolicy{
		Enabled:         *input.Enabled,
		IntervalMinutes: *input.IntervalMinutes,
		AutoPause:       *input.AutoPause,
		Revision:        *input.Revision,
	})
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	var status service.GroupDegradeCheckRuntimeStatus
	if h.groupDegradeCheckService != nil {
		h.groupDegradeCheckService.OnPolicyUpdated(id, policy)
		status = h.groupDegradeCheckService.GetGroupStatus(id, policy)
	}
	response.Success(c, service.GroupDegradeCheckState{
		Policy:            policy,
		Status:            status,
		InterceptionStats: h.groupDegradeCheckService.GetInterceptionStats(c.Request.Context(), id),
	})
}

// RunGroupDegradeCheck triggers an immediate generic (non-BPS) fast degradation detection pass on the group.
func (h *SettingHandler) RunGroupDegradeCheck(c *gin.Context) {
	id, ok := groupSmartWSID(c)
	if !ok {
		return
	}
	if h.groupDegradeCheckService == nil {
		response.ErrorFrom(c, service.ErrGroupDegradeCheckUnavailable)
		return
	}
	var input struct {
		IncludePaused bool `json:"include_paused"`
	}
	if c.Request.Body != nil && c.Request.ContentLength != 0 {
		decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 512))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil && err != io.EOF {
			response.BadRequest(c, "检测参数格式无效")
			return
		}
		if err := decoder.Decode(&struct{}{}); err != io.EOF {
			response.BadRequest(c, "检测参数格式无效")
			return
		}
	}
	summary, err := h.groupDegradeCheckService.RunGroupCheck(c.Request.Context(), id, "manual", input.IncludePaused)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	policy, _ := h.settingService.GetGroupDegradeCheck(c.Request.Context(), id)
	status := h.groupDegradeCheckService.GetGroupStatus(id, policy)
	response.Success(c, gin.H{
		"summary":            summary,
		"policy":             policy,
		"status":             status,
		"interception_stats": h.groupDegradeCheckService.GetInterceptionStats(c.Request.Context(), id),
	})
}
