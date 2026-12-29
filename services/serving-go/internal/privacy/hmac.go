package privacy

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// Guard provides deterministic HMAC-SHA256 pseudonymization compatible with the
// Python Control Plane (psd_<24-hex-chars>) so cross-domain joins work without
// persisting raw user identifiers.
type Guard struct {
	secret []byte
}

func NewGuard(secret string) *Guard {
	return &Guard{secret: []byte(secret)}
}

func (g *Guard) Pseudonymize(rawValue, namespace string) string {
	if namespace == "" {
		namespace = "global"
	}
	mac := hmac.New(sha256.New, g.secret)
	mac.Write([]byte(fmt.Sprintf("%s:%s", namespace, rawValue)))
	digest := hex.EncodeToString(mac.Sum(nil))
	return "psd_" + digest[:24]
}
