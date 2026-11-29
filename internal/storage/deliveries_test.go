package storage

import (
	"testing"
	"time"
)

// The idempotency key is registered once, even when the same message is stored
// twice after a client retry. The local copies are both kept, but there is only
// one outbound delivery.
func TestDeliveryIdempotencyKeyIsUnique(t *testing.T) {
	setup("")
	defer Close()

	delivery := Delivery{
		IdempotencyKey: "relay:retried-message@example.test",
		Kind:           DeliveryRelay,
		Sender:         "a@b.test",
		Recipients:     []string{"c@d.test"},
	}

	first, err := StoreWithDeliveries(&testTextEmail, nil, []Delivery{delivery})
	if err != nil {
		t.Fatal(err)
	}

	second, err := StoreWithDeliveries(&testTextEmail, nil, []Delivery{delivery})
	if err != nil {
		t.Fatal(err)
	}

	if first == second {
		t.Fatal("the test did not store two separate local messages")
	}
	if CountTotal() != 2 {
		t.Errorf("stored %d messages, want 2", CountTotal())
	}

	pending, err := PendingDeliveries(time.Now().Add(time.Second), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("queued %d deliveries, want 1", len(pending))
	}
	if pending[0].IdempotencyKey != delivery.IdempotencyKey {
		t.Errorf("queued %q, want %q", pending[0].IdempotencyKey, delivery.IdempotencyKey)
	}
}
