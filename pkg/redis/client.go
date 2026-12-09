package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ilyakaznacheev/cleanenv"
	"github.com/redis/go-redis/v9"
)

const (
	// Keep the individual Redis operations short so that an unreachable
	// server fails fast instead of blocking a scrape for seconds.
	redisDialTimeout  = 300 * time.Millisecond
	redisReadTimeout  = 1 * time.Second
	redisWriteTimeout = 1 * time.Second
	redisPoolTimeout  = 500 * time.Millisecond
	redisMaxRetries   = 1

	// Number of HGETALL commands sent per pipeline round trip.
	hgetAllBatchSize = 500

	// Number of keys requested per SCAN round trip.
	scanBatchSize = 100
)

var databaseNames = []string{"APPL_DB", "COUNTERS_DB", "CONFIG_DB", "STATE_DB"}

type Client struct {
	databases map[string]*redis.Client
	config    RedisConfig
}

func RedisDbId(name string) (int, bool) {
	switch name {
	case "APPL_DB":
		return 0, true
	case "COUNTERS_DB":
		return 2, true
	case "CONFIG_DB":
		return 4, true
	case "STATE_DB":
		return 6, true
	}

	return 0, false
}

type RedisConfig struct {
	Address  string `env:"REDIS_ADDRESS" env-default:"localhost:6379"`
	Password string `env:"REDIS_PASSWORD" env-default:""`
	Network  string `env:"REDIS_NETWORK" env-default:"tcp"`
}

// NewClient builds a client with one go-redis connection pool per SONiC
// database. All pools are created up front (they connect lazily), which keeps
// the returned Client free of lazy map mutations and therefore safe for
// concurrent use by multiple collectors.
func NewClient() (Client, error) {
	var cfg RedisConfig

	if err := cleanenv.ReadEnv(&cfg); err != nil {
		return Client{}, errors.New("failed to read redis config")
	}

	c := Client{
		config:    cfg,
		databases: make(map[string]*redis.Client, len(databaseNames)),
	}

	for _, name := range databaseNames {
		dbId, ok := RedisDbId(name)
		if !ok {
			return Client{}, fmt.Errorf("database %s is not defined", name)
		}

		c.databases[name] = redis.NewClient(&redis.Options{
			Network:               cfg.Network,
			Addr:                  cfg.Address,
			Password:              cfg.Password,
			DB:                    dbId,
			DialTimeout:           redisDialTimeout,
			ReadTimeout:           redisReadTimeout,
			WriteTimeout:          redisWriteTimeout,
			PoolTimeout:           redisPoolTimeout,
			MaxRetries:            redisMaxRetries,
			MinRetryBackoff:       5 * time.Millisecond,
			MaxRetryBackoff:       20 * time.Millisecond,
			ContextTimeoutEnabled: true,
		})
	}

	return c, nil
}

func (c Client) selectClient(dbName string) (*redis.Client, error) {
	client, ok := c.databases[dbName]
	if !ok {
		return nil, errors.New("database not defined")
	}

	return client, nil
}

// HgetAllFromDb issues a single HGETALL on key in a selected database.
func (c Client) HgetAllFromDb(ctx context.Context, dbName, key string) (map[string]string, error) {
	client, err := c.selectClient(dbName)
	if err != nil {
		return nil, err
	}

	data, err := client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, err
	}

	return data, nil
}

// HgetAllManyFromDb reads every requested key in a selected database using
// pipelined HGETALL batches, so a scrape costs a handful of round trips instead
// of one round trip per key. The returned map is keyed by the requested key.
func (c Client) HgetAllManyFromDb(ctx context.Context, dbName string, keys []string) (map[string]map[string]string, error) {
	client, err := c.selectClient(dbName)
	if err != nil {
		return nil, err
	}

	result := make(map[string]map[string]string, len(keys))

	for start := 0; start < len(keys); start += hgetAllBatchSize {
		end := start + hgetAllBatchSize
		if end > len(keys) {
			end = len(keys)
		}

		batch := keys[start:end]
		pipe := client.Pipeline()
		commands := make([]*redis.MapStringStringCmd, len(batch))
		for i, key := range batch {
			commands[i] = pipe.HGetAll(ctx, key)
		}

		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}

		for i, key := range batch {
			result[key] = commands[i].Val()
		}
	}

	return result, nil
}

func (c Client) HsetToDb(ctx context.Context, dbName, key string, data map[string]string) error {
	client, err := c.selectClient(dbName)
	if err != nil {
		return err
	}

	return client.HSet(ctx, key, data).Err()
}

// ScanKeysFromDb returns all keys matching pattern using incremental SCAN
// instead of the blocking KEYS command, so a large keyspace cannot stall Redis.
func (c Client) ScanKeysFromDb(ctx context.Context, dbName, pattern string) ([]string, error) {
	client, err := c.selectClient(dbName)
	if err != nil {
		return nil, err
	}

	var keys []string

	iter := client.Scan(ctx, 0, pattern, scanBatchSize).Iterator()
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}

	if err := iter.Err(); err != nil {
		return nil, err
	}

	return keys, nil
}

func (c Client) Close() {
	for name, client := range c.databases {
		client.Close()
		delete(c.databases, name)
	}
}
