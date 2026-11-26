package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

type Config struct {
	MaxParallelJobs int `json:"max_parallel_jobs"`
	WorkersPerJob   int `json:"workers_per_job"`
	MaxQueuedJobs   int `json:"max_queued_jobs"`
}

func Load(path string) (Config, error) {
	var cfg Config
	file, err := os.Open(path)
	if err != nil {
		return cfg, fmt.Errorf("open config: %w", err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("decode config: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return cfg, errors.New("config must contain exactly one JSON object")
	}
	if cfg.MaxParallelJobs <= 0 || cfg.WorkersPerJob <= 0 || cfg.MaxQueuedJobs <= 0 {
		return cfg, errors.New("config: all params must be positive")
	}
	return cfg, nil
}
