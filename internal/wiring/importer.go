package wiring

import (
	"fmt"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/apply/basyx"
	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	kafkasource "github.com/soofi-project/aas-stream-adapter/internal/source/kafka"
	natssource "github.com/soofi-project/aas-stream-adapter/internal/source/nats"
)

// NewInSource constructs the broker IN consumer selected by the configuration
// — the importer's counterpart of NewSource, consuming IDTAEventPayload
// messages from the broker instead of watching a database.
func NewInSource(cfg config.BrokerSourceConfig, logger *slog.Logger) (mirror.SourceAdapter, error) {
	switch cfg.Type {
	case config.SinkKafka:
		return kafkasource.New(kafkasource.Config{
			URL:    cfg.URL,
			Topic:  cfg.Topic,
			Logger: logger,
		})
	case config.SinkNATS:
		return natssource.New(natssource.Config{
			URL:     cfg.URL,
			Subject: cfg.Topic,
			Logger:  logger,
		})
	default:
		return nil, fmt.Errorf("unknown IN source backend %q", cfg.Type)
	}
}

// NewApplier constructs the BaSyx apply client (the importer's Publisher)
// for the target AAS environment at targetURL. Transport tuning
// (APPLY_BASYX_TIMEOUT, APPLY_BASYX_MAX_ATTEMPTS, APPLY_BASYX_SUPPRESS_NOOP)
// is loaded from the environment by the apply package itself — same pattern
// as the sinks' own tuning.
func NewApplier(targetURL string, logger *slog.Logger) (mirror.Publisher, error) {
	timeout, err := basyx.LoadTimeout()
	if err != nil {
		return nil, err
	}
	maxAttempts, err := basyx.LoadMaxAttempts()
	if err != nil {
		return nil, err
	}
	suppress, err := basyx.LoadSuppressNoop()
	if err != nil {
		return nil, err
	}
	return basyx.New(basyx.Config{
		BaseURL:             targetURL,
		Timeout:             timeout,
		MaxAttempts:         maxAttempts,
		DisableSuppressNoop: !suppress,
		Logger:              logger,
	})
}
