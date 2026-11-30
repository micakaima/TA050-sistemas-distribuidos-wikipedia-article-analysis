package client

import (
	"testing"
	"time"
)

func TestBackoffDelayGrowsExponentiallyUpToTheCap(t *testing.T) {
	base, maxDelay := time.Second, 5*time.Second
	ceilings := []time.Duration{1, 2, 4, 5, 5, 5}
	for i, ceiling := range ceilings {
		ceiling *= time.Second
		for range 200 {
			d := backoffDelay(base, maxDelay, i+1)
			if d < ceiling/2 || d > ceiling {
				t.Fatalf("retry %d: delay %v outside [%v, %v]", i+1, d, ceiling/2, ceiling)
			}
		}
	}
}

func TestBackoffDelayWithoutBaseDoesNotWait(t *testing.T) {
	if d := backoffDelay(0, time.Second, 3); d != 0 {
		t.Errorf("expected no delay, got %v", d)
	}
}

func TestBackoffDelayCapBelowBaseUsesBase(t *testing.T) {
	if d := backoffDelay(2*time.Second, time.Second, 4); d < time.Second || d > 2*time.Second {
		t.Errorf("expected the base as ceiling, got %v", d)
	}
}

func TestWaitIsInterruptedByStop(t *testing.T) {
	c, _ := NewClient(ClientConfig{})
	go c.stop()
	start := time.Now()
	if c.wait(time.Minute) {
		t.Error("wait must report the interruption")
	}
	if time.Since(start) > time.Second {
		t.Error("wait was not interrupted")
	}
}
