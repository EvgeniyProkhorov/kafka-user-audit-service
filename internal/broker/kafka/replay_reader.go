package kafka

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"kafka-user-audit-service-practice/internal/domain"

	kafkago "github.com/segmentio/kafka-go"
)

// ReplayReader умеет перечитывать audit-события из Kafka topic.
type ReplayReader struct {
	brokers     []string
	topic       string
	partitions  int
	maxMessages int
}

// NewReplayReader создаёт Kafka replay reader.
func NewReplayReader(brokers []string, topic string, partitions int, maxMessages int) *ReplayReader {
	return &ReplayReader{
		brokers:     brokers,
		topic:       topic,
		partitions:  partitions,
		maxMessages: maxMessages,
	}
}

// ReadEvents перечитывает Kafka topic и возвращает audit-события за период [from, to).
func (r *ReplayReader) ReadEvents(ctx context.Context, from time.Time, to time.Time) ([]domain.AuditEvent, error) {
	events := make([]domain.AuditEvent, 0)

	// totalRead нужен как safety guard, чтобы maxMessages ограничивал весь replay,
	// а не каждую partition отдельно.
	totalRead := 0

	for partition := 0; partition < r.partitions; partition++ {
		partitionEvents, readCount, err := r.readPartitionEvents(ctx, partition, from, to, r.maxMessages-totalRead)
		if err != nil {
			return nil, fmt.Errorf("read replay partition %d: %w", partition, err)
		}

		events = append(events, partitionEvents...)
		totalRead += readCount

		if totalRead >= r.maxMessages {
			break
		}
	}

	return events, nil
}

// readPartitionEvents читает одну Kafka partition с начала и возвращает события, попавшие в период [from, to).
func (r *ReplayReader) readPartitionEvents(
	ctx context.Context,
	partition int,
	from time.Time,
	to time.Time,
	limit int,
) ([]domain.AuditEvent, int, error) {
	if limit <= 0 {
		return nil, 0, nil
	}

	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:   r.brokers,
		Topic:     r.topic,
		Partition: partition,

		StartOffset: kafkago.FirstOffset,

		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer reader.Close()

	events := make([]domain.AuditEvent, 0)
	readCount := 0

	for readCount < limit {
		fetchCtx, cancel := context.WithTimeout(ctx, 2*time.Second)

		msg, err := reader.FetchMessage(fetchCtx)

		cancel()

		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				break
			}

			if errors.Is(err, context.Canceled) {
				return nil, readCount, ctx.Err()
			}

			return nil, readCount, fmt.Errorf("fetch partition message: %w", err)
		}

		log.Printf(
			"replay message fetched: partition=%d offset=%d key=%s",
			msg.Partition,
			msg.Offset,
			string(msg.Key),
		)

		readCount++

		event, err := decodeUserActionMessage(msg)
		if err != nil {
			return nil, readCount, fmt.Errorf(
				"decode replay message partition=%d offset=%d: %w",
				msg.Partition,
				msg.Offset,
				err,
			)
		}

		log.Printf(
			"replay event decoded: event_id=%s action=%s timestamp=%s",
			event.EventID,
			event.Action,
			event.Timestamp.Format(time.RFC3339Nano),
		)

		if event.Timestamp.Before(from) || !event.Timestamp.Before(to) {
			continue
		}

		events = append(events, event)
	}

	log.Printf(
		"replay partition finished: partition=%d read=%d matched=%d",
		partition,
		readCount,
		len(events),
	)

	return events, readCount, nil
}
