package writepath

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// Pre-image collection where MongoDB stores before-images for change streams
// (see docs/knowledge/findings/mongodb/differentielle-events-preimage.md).
const (
	preimageDB   = "config"
	preimageColl = "system.preimages"

	probeTimeout = 30 * time.Second
)

// mongoProbe reads the pre-image collection stats before and after the sweep.
type mongoProbe struct {
	uri          string
	retentionSec int64
	arm          string
	client       *mongo.Client
	before       mongoSample
}

// mongoSample is one reading of the pre-image collection.
type mongoSample struct {
	count     int64
	sizeBytes int64
	// sizeKnown is false when the collection is absent (collMod never ran), so
	// size is structurally zero rather than an unmeasured unknown.
	sizeKnown bool
}

// Before connects, verifies reachability, and reads the baseline sample.
func (m *mongoProbe) Before(ctx context.Context) error {
	c, err := mongo.Connect(options.Client().ApplyURI(m.uri))
	if err != nil {
		return fmt.Errorf("mongo connect: %w", err)
	}
	m.client = c
	pingCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	if err := c.Ping(pingCtx, readpref.Primary()); err != nil {
		_ = c.Disconnect(ctx)
		return fmt.Errorf("mongo ping %s: %w", redactDSN(m.uri), err)
	}
	s, err := readPreimageSample(ctx, c)
	if err != nil {
		_ = c.Disconnect(ctx)
		return err
	}
	m.before = s
	return nil
}

// After reads the post-sweep sample and builds the report.
func (m *mongoProbe) After(ctx context.Context, writeOps int, sweep time.Duration) (*Amplification, error) {
	s, err := readPreimageSample(ctx, m.client)
	if err != nil {
		return nil, err
	}
	return &Amplification{
		Backend:  "mongodb",
		Arm:      m.arm,
		WriteOps: writeOps,
		SweepSec: sweep.Seconds(),
		Mongo:    ptr(mongoReport(m.before, s, writeOps, sweep, m.retentionSec)),
	}, nil
}

func (m *mongoProbe) Close(ctx context.Context) error {
	if m.client == nil {
		return nil
	}
	return m.client.Disconnect(ctx)
}

// readPreimageSample runs collStats on config.system.preimages. A missing
// collection (ok:0 / NamespaceNotFound) is the legitimate C0/C1 state — no
// adapter ran collMod, so there is nothing to measure — and reads as a zero
// sample, not an error. Any other failure is returned.
func readPreimageSample(ctx context.Context, c *mongo.Client) (mongoSample, error) {
	statsCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	var doc struct {
		OK    float64 `bson:"ok"`
		Count int64   `bson:"count"`
		Size  int64   `bson:"size"`
	}
	res := c.Database(preimageDB).RunCommand(statsCtx, bson.D{{Key: "collStats", Value: preimageColl}})
	if err := res.Decode(&doc); err != nil {
		// NamespaceNotFound (collection absent) is expected for non-C2b arms.
		if isMongoNamespaceNotFound(err) {
			return mongoSample{}, nil
		}
		return mongoSample{}, fmt.Errorf("mongo collStats %s.%s: %w", preimageDB, preimageColl, err)
	}
	if doc.OK != 1 {
		// Command declined (ok:0) — missing namespace. Not an error here.
		return mongoSample{}, nil
	}
	return mongoSample{count: doc.Count, sizeBytes: doc.Size, sizeKnown: true}, nil
}

// isMongoNamespaceNotFound reports whether err is the driver's command error
// for a missing namespace. collStats on a non-existent collection surfaces this
// way on some driver/server combinations; on others it returns an ok:0 doc
// handled above. Both paths are covered.
func isMongoNamespaceNotFound(err error) bool {
	var ce mongo.CommandError
	if errors.As(err, &ce) {
		return ce.Name == "NamespaceNotFound"
	}
	return false
}

func ptr[T any](v T) *T { return &v }
