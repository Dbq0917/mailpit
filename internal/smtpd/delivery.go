package smtpd

import (
	"strings"
	"sync"
	"time"

	"github.com/axllent/mailpit/config"
	"github.com/axllent/mailpit/internal/logger"
	"github.com/axllent/mailpit/internal/storage"
)

var (
	deliveryWorkerOnce sync.Once
	deliveryWake       = make(chan struct{}, 1)

	// These are variables so tests can shorten the delay.
	deliveryPollInterval = time.Minute
	deliveryRetryMin     = time.Second
	deliveryRetryMax     = 15 * time.Minute
)

// startDeliveryWorker starts the single worker which sends queued relays and
// forwards. It is also called when the SMTP server starts, so deliveries left
// pending by an earlier process are resumed.
func startDeliveryWorker() {
	deliveryWorkerOnce.Do(func() {
		go runDeliveryWorker()
	})
}

func wakeDeliveryWorker() {
	startDeliveryWorker()

	select {
	case deliveryWake <- struct{}{}:
	default:
	}
}

func runDeliveryWorker() {
	for {
		next := processDeliveryQueue()

		wait := deliveryPollInterval
		if !next.IsZero() {
			if until := time.Until(next); until < wait {
				wait = until
			}
		}
		if wait < 0 {
			wait = 0
		}

		timer := time.NewTimer(wait)
		select {
		case <-deliveryWake:
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
		}
	}
}

// processDeliveryQueue sends every delivery which is due and returns the time
// the earliest retry is due, or the zero time when nothing is waiting.
func processDeliveryQueue() time.Time {
	var earliest time.Time

	for {
		deliveries, err := storage.PendingDeliveries(time.Now(), 1)
		if err != nil {
			logger.Log().Errorf("[delivery] error reading queue: %s", err.Error())
			return time.Now().Add(deliveryPollInterval)
		}
		if len(deliveries) == 0 {
			return earliest
		}

		delivery := deliveries[0]
		err = deliverQueued(delivery.Delivery)
		if err == nil {
			if err := storage.CompleteDelivery(delivery.IdempotencyKey); err != nil {
				logger.Log().Errorf("[delivery] error completing %s: %s", delivery.IdempotencyKey, err.Error())
			}
			continue
		}

		attempts := delivery.Attempts + 1
		next := time.Now().Add(deliveryBackoff(attempts))
		if earliest.IsZero() || next.Before(earliest) {
			earliest = next
		}

		logger.Log().Warnf(
			"[delivery] %s attempt %d failed, retrying in %s: %s",
			delivery.IdempotencyKey,
			attempts,
			time.Until(next).Round(time.Second),
			err.Error(),
		)

		if err := storage.RetryDelivery(delivery.IdempotencyKey, next, attempts, err.Error()); err != nil {
			logger.Log().Errorf("[delivery] error rescheduling %s: %s", delivery.IdempotencyKey, err.Error())
			return next
		}
	}
}

func deliverQueued(delivery storage.Delivery) error {
	msg, err := storage.GetMessageRaw(delivery.MessageID)
	if err != nil {
		// The message has been deleted locally, so there is nothing left to send.
		if strings.Contains(err.Error(), "message not found") {
			logger.Log().Warnf("[delivery] dropping %s: the stored message no longer exists", delivery.IdempotencyKey)
			return storage.CompleteDelivery(delivery.IdempotencyKey)
		}

		return err
	}

	switch delivery.Kind {
	case storage.DeliveryRelay:
		return autoRelayDeliver(delivery.Sender, delivery.Recipients, msg)
	case storage.DeliveryForward:
		return forwardTo(delivery.Sender, delivery.Recipients, msg)
	default:
		logger.Log().Errorf("[delivery] dropping %s: unknown delivery kind %q", delivery.IdempotencyKey, delivery.Kind)
		return storage.CompleteDelivery(delivery.IdempotencyKey)
	}
}

func autoRelayDeliver(from string, to []string, msg []byte) error {
	if err := Relay(from, to, msg); err != nil {
		return err
	}

	logger.Log().Debugf(
		"[relay] sent message to %s from %s via %s:%d",
		strings.Join(to, ", "), from, config.SMTPRelayConfig.Host, config.SMTPRelayConfig.Port,
	)

	return nil
}

func deliveryBackoff(attempts int) time.Duration {
	delay := deliveryRetryMin
	for i := 1; i < attempts && delay < deliveryRetryMax; i++ {
		delay *= 2
	}

	if delay > deliveryRetryMax {
		return deliveryRetryMax
	}

	return delay
}
