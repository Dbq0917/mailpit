package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/leporo/sqlf"
)

// Delivery kinds. A message can have one relay and one forward delivery.
const (
	DeliveryRelay   = "relay"
	DeliveryForward = "forward"
)

// Delivery is an outbound copy registered with a stored message. IdempotencyKey
// is unique for all time, while MessageID is the local database ID used to load
// the stored message when the delivery runs.
type Delivery struct {
	IdempotencyKey string
	MessageID      string
	Kind           string
	Sender         string
	Recipients     []string
}

// PendingDelivery is a delivery which still has to be sent.
type PendingDelivery struct {
	Delivery
	Attempts    int
	NextAttempt time.Time
}

func enqueueDelivery(tx *sql.Tx, delivery Delivery) error {
	recipients, err := json.Marshal(delivery.Recipients)
	if err != nil {
		return fmt.Errorf("encoding delivery recipients: %w", err)
	}

	// A duplicate key means this exact message has already been queued, or was
	// already delivered. Keeping delivered keys is what makes retries idempotent.
	_, err = tx.Exec(
		`INSERT OR IGNORE INTO `+tenant("delivery_queue")+`
			(IdempotencyKey, MessageID, Kind, Sender, Recipients, Created)
			VALUES (?, ?, ?, ?, ?, ?)`,
		delivery.IdempotencyKey,
		delivery.MessageID,
		delivery.Kind,
		delivery.Sender,
		string(recipients),
		time.Now().UnixMilli(),
	)
	if err != nil {
		return fmt.Errorf("queueing delivery: %w", err)
	}

	return nil
}

// PendingDeliveries returns deliveries which are due, oldest first.
func PendingDeliveries(now time.Time, limit int) ([]PendingDelivery, error) {
	if limit < 1 {
		return nil, nil
	}

	q := sqlf.From(tenant("delivery_queue")).
		Select("IdempotencyKey, MessageID, Kind, Sender, Recipients, Attempts, NextAttempt").
		Where("Delivered = ?", 0).
		Where("NextAttempt <= ?", now.UnixMilli()).
		OrderBy("Created").
		Limit(limit)

	deliveries := []PendingDelivery{}
	err := q.QueryAndClose(context.Background(), db, func(row *sql.Rows) {
		var (
			delivery     PendingDelivery
			recipients   string
			nextAttempt  float64
			deliveryKind string
		)

		if err := row.Scan(
			&delivery.IdempotencyKey,
			&delivery.MessageID,
			&deliveryKind,
			&delivery.Sender,
			&recipients,
			&delivery.Attempts,
			&nextAttempt,
		); err != nil {
			return
		}

		delivery.Kind = deliveryKind
		delivery.NextAttempt = time.UnixMilli(int64(nextAttempt))
		if err := json.Unmarshal([]byte(recipients), &delivery.Recipients); err != nil {
			delivery.Recipients = nil
		}
		deliveries = append(deliveries, delivery)
	})
	if err != nil {
		return nil, err
	}

	return deliveries, nil
}

// CompleteDelivery marks a delivery as delivered. The row is retained so its
// idempotency key still suppresses a later retry with the same Message-ID.
func CompleteDelivery(key string) error {
	_, err := db.Exec(
		`UPDATE `+tenant("delivery_queue")+`
			SET Delivered = 1, NextAttempt = 0, LastError = ''
			WHERE IdempotencyKey = ?`,
		key,
	)
	if err != nil {
		return err
	}

	dbLastAction.touch()

	return nil
}

// RetryDelivery schedules a failed delivery for a later attempt.
func RetryDelivery(key string, next time.Time, attempts int, lastErr string) error {
	_, err := db.Exec(
		`UPDATE `+tenant("delivery_queue")+`
			SET Attempts = ?, NextAttempt = ?, LastError = ?
			WHERE IdempotencyKey = ?`,
		attempts,
		next.UnixMilli(),
		lastErr,
		key,
	)
	if err != nil {
		return err
	}

	dbLastAction.touch()

	return nil
}
