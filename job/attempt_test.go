package job

import (
	"context"
	"testing"
)

func TestAttemptContextAndDeliveryAttempt(t *testing.T) {
	t.Parallel()

	if _, ok := AttemptFromContext(context.Background()); ok {
		t.Fatal("background context carries an attempt")
	}
	want := Attempt{Delivery: 2, Handler: 3}
	if got, ok := AttemptFromContext(ContextWithAttempt(context.Background(), want)); !ok || got != want {
		t.Fatalf("attempt = %+v, %v", got, ok)
	}
	message := &Message{}
	if message.DeliveryAttempt() != 0 {
		t.Fatal("new message has a delivery attempt")
	}
	message.SetDeliveryAttempt(5)
	if message.DeliveryAttempt() != 5 {
		t.Fatalf("delivery attempt = %d", message.DeliveryAttempt())
	}
	message.SetDeliveryAttempt(-1)
	if message.DeliveryAttempt() != 0 {
		t.Fatalf("negative delivery attempt kept: %d", message.DeliveryAttempt())
	}
}
