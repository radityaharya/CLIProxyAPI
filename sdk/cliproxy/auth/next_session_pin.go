package auth

import (
	"strings"
	"sync"
	"time"
)

// NextSessionPin steers new sessions of one provider to a chosen credential for a
// while. Sessions that are already bound keep their credential (session affinity
// wraps the selector), and the pin is ignored whenever its credential is not
// eligible, so it can never route into a floor, cooldown or disabled account.
type NextSessionPin struct {
	Provider  string    `json:"provider"`
	AuthID    string    `json:"auth_id"`
	ExpiresAt time.Time `json:"expires_at"`
}

var nextSessionPins sync.Map // canonical provider -> NextSessionPin

// DefaultNextSessionPinTTL bounds a pin so a forgotten one stops overriding pacing.
const DefaultNextSessionPinTTL = 2 * time.Hour

// SetNextSessionPin pins new sessions of provider to authID until ttl elapses.
func SetNextSessionPin(provider, authID string, ttl time.Duration) NextSessionPin {
	if ttl <= 0 {
		ttl = DefaultNextSessionPinTTL
	}
	pin := NextSessionPin{
		Provider:  canonicalSchedulingProvider(provider),
		AuthID:    strings.TrimSpace(authID),
		ExpiresAt: time.Now().UTC().Add(ttl),
	}
	nextSessionPins.Store(pin.Provider, pin)
	return pin
}

// ClearNextSessionPin removes the pin for provider.
func ClearNextSessionPin(provider string) {
	nextSessionPins.Delete(canonicalSchedulingProvider(provider))
}

// NextSessionPins lists unexpired pins and drops expired ones.
func NextSessionPins(now time.Time) []NextSessionPin {
	out := []NextSessionPin{}
	nextSessionPins.Range(func(key, value any) bool {
		pin := value.(NextSessionPin)
		if !pin.ExpiresAt.After(now) {
			nextSessionPins.Delete(key)
			return true
		}
		out = append(out, pin)
		return true
	})
	return out
}

// pinnedAuthFor returns the pinned credential when it is among the eligible ones.
func pinnedAuthFor(provider string, eligible []*Auth, now time.Time) *Auth {
	value, ok := nextSessionPins.Load(canonicalSchedulingProvider(provider))
	if !ok {
		return nil
	}
	pin := value.(NextSessionPin)
	if !pin.ExpiresAt.After(now) {
		nextSessionPins.Delete(pin.Provider)
		return nil
	}
	for _, a := range eligible {
		if a != nil && a.ID == pin.AuthID {
			return a
		}
	}
	return nil
}
