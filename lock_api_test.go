package queue

import (
	"reflect"
	"testing"
)

// TestQueueAndRingDoNotExposeTheirLock guards against embedding a mutex in
// the exported types again: the promoted Lock and Unlock methods would let a
// caller take the lock the queue's own workers depend on and deadlock it.
func TestQueueAndRingDoNotExposeTheirLock(t *testing.T) {
	t.Parallel()

	for _, value := range []any{&Queue{}, &Ring{}} {
		typ := reflect.TypeOf(value)
		for _, name := range []string{"Lock", "Unlock", "TryLock", "RLock", "RUnlock"} {
			if _, found := typ.MethodByName(name); found {
				t.Errorf("%s exposes %s", typ, name)
			}
		}
		if _, found := typ.Elem().FieldByName("Mutex"); found {
			t.Errorf("%s exposes an embedded Mutex field", typ)
		}
	}
}
