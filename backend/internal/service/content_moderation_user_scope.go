package service

import "context"

// An empty scope preserves the historical all-users behavior. A configured
// scope applies to local audit and cyber-session enforcement across protocols.
func (cfg *ContentModerationConfig) includesUser(userID int64) bool {
	if cfg == nil || len(cfg.UserIDs) == 0 {
		return true
	}
	for _, id := range cfg.UserIDs {
		if id == userID {
			return true
		}
	}
	return false
}

// AuditsUser checks only the user dimension; existing group/model filters are
// still applied by the audit engine. Unknown configuration keeps the user in
// scope; Check records the outage and allows the request if audit is unavailable.
func (s *ContentModerationService) AuditsUser(ctx context.Context, userID int64) bool {
	if s == nil || s.settingRepo == nil {
		return true
	}
	snapshot, err := s.loadRuntimeSnapshot(ctx)
	if err != nil || snapshot == nil {
		return true
	}
	return snapshot.config.includesUser(userID)
}
