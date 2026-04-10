package config

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// Config is the chathouse daemon configuration.
type Config struct {
	Nick          string   `json:"nick"`
	DataDir       string   `json:"data_dir"`
	TCPPort       int      `json:"tcp_port"`
	UDPPort       int      `json:"udp_port"`
	EnableBLE     bool     `json:"enable_ble"`
	Bootstrap     []string `json:"bootstrap"`
	Channels      []string `json:"channels"`
	Feeds         bool     `json:"feeds"`
	FeedPeriodSec int      `json:"feed_period_sec"`
	Ephemeral     bool     `json:"ephemeral"`
}

// Default returns sane defaults.
func Default() Config {
	home, _ := os.UserHomeDir()
	return Config{
		Nick:          "anon",
		DataDir:       filepath.Join(home, ".chathouse"),
		TCPPort:       7337,
		UDPPort:       7338,
		EnableBLE:     false,
		Bootstrap:     []string{},
		Channels:      []string{"#general"},
		Feeds:         false,
		FeedPeriodSec: 900,
		Ephemeral:     false,
	}
}

// Load reads config from path, falling back to defaults if missing.
func Load(path string) (Config, error) {
	c := Default()
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return c, nil
		}
		return c, err
	}
	if err := json.Unmarshal(b, &c); err != nil {
		return c, err
	}
	return c, nil
}

// Save writes config to disk.
func Save(path string, c Config) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}
