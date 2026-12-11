package repository

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// One member per downstream request, shared across groups/instances. Redis time
// avoids clock skew. Retries update the last failure time, never add a member.
var group429WindowScript = redis.NewScript(`
 local t=redis.call('TIME')
 local now=t[1]*1000+math.floor(t[2]/1000)
 local window=tonumber(ARGV[2])*1000
 redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now-window)
 redis.call('ZADD',KEYS[1],now,ARGV[1])
 local n=redis.call('ZCARD',KEYS[1])
 if n>10000 then redis.call('ZREMRANGEBYRANK',KEYS[1],0,n-10001) end
 redis.call('EXPIRE',KEYS[1],tonumber(ARGV[2])+60)
 return n
`)

func (c *tempUnschedCache) RecordGroup429(ctx context.Context, accountID int64, epoch, scope, requestID string, window int) (int64, error) {
	hash := sha256.Sum256([]byte(scope + "/" + epoch))
	key := fmt.Sprintf("group429:{%d}:%x", accountID, hash[:12])
	return group429WindowScript.Run(ctx, c.rdb, []string{key}, requestID, window).Int64()
}

// A brief distributed lease bounds quota refresh / persistence work during a storm.
func (c *tempUnschedCache) ClaimGroup429Check(ctx context.Context, accountID int64) (bool, error) {
	return c.rdb.SetNX(ctx, fmt.Sprintf("group429:{%d}:check", accountID), "1", 2*time.Second).Result()
}
