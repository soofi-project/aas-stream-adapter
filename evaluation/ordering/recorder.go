package ordering

import (
	"context"
	"fmt"
)

// Recorder collects the raw messages of one topic in the order the broker
// delivered them. That order is the arm's claim about commit order, and
// comparing it against Truth is the measurement.
//
// One interface over both transports because the two arms of a run must be
// recorded the same way: any asymmetry in how the sequences are collected
// would show up as a defect that neither publisher committed.
type Recorder interface {
	// Start begins recording. It must return only once the recorder is
	// positioned at the live end of the topic, so that a message published
	// afterwards cannot be missed.
	Start(ctx context.Context) error
	// Messages returns what has arrived so far, in arrival order, each stamped
	// with the instant this process received it.
	Messages() []RecordedMessage
	// Err reports the first failure, if any.
	Err() error
	// Close releases the connection.
	Close() error
	// Topic names the topic being recorded, for reporting.
	Topic() string
}

// NewRecorder builds the recorder for cfg's transport.
func NewRecorder(cfg Config, topic string) (Recorder, error) {
	switch cfg.Transport {
	case TransportKafka:
		return newKafkaRecorder(cfg.KafkaBrokers, topic), nil
	case TransportMQTT:
		return newMQTTRecorder(cfg.MQTTURL, topic), nil
	case TransportNATS:
		return newNATSRecorder(cfg.NATSURL, topic), nil
	default:
		return nil, fmt.Errorf("ordering: no recorder for transport %q", cfg.Transport)
	}
}
