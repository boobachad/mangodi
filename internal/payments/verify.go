package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/boobachad/mangodi/internal/domain"
)

const maxWebhookSkewSeconds = 300

type parsedSignature struct {
	timestamp int64
	hasTS     bool
	v1Sigs    []string
}

// verifySignature checks X-Signature (t=<unix>,v1=<hex>) and the replay window before JSON parsing.
func verifySignature(secret, header string, rawBody []byte, now time.Time) error {
	if secret == "" || strings.TrimSpace(header) == "" {
		return domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeUnauthorized, "missing webhook signature or secret")
	}

	parsed, err := parseSignatureHeader(header)
	if err != nil {
		return err
	}

	nowUnix := now.Unix()
	if parsed.timestamp < nowUnix-maxWebhookSkewSeconds || parsed.timestamp > nowUnix+maxWebhookSkewSeconds {
		return domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeWebhookTimestampExpired, "webhook timestamp outside allowed replay window")
	}

	expected := computeHMAC(secret, parsed.timestamp, rawBody)
	for _, hexSig := range parsed.v1Sigs {
		decoded, decErr := hex.DecodeString(hexSig)
		if decErr != nil {
			continue
		}
		if hmac.Equal(decoded, expected) {
			return nil
		}
	}
	return domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeUnauthorized, "invalid webhook signature")
}

func parseSignatureHeader(header string) (parsedSignature, error) {
	var out parsedSignature
	for part := range strings.SplitSeq(header, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		k, v, ok := strings.Cut(trimmed, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		switch k {
		case "t":
			ts, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return parsedSignature{}, domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeUnauthorized, "invalid webhook timestamp")
			}
			out.timestamp = ts
			out.hasTS = true
		case "v1":
			if v != "" {
				out.v1Sigs = append(out.v1Sigs, v)
			}
		}
	}
	if !out.hasTS || len(out.v1Sigs) == 0 {
		return parsedSignature{}, domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeUnauthorized, "malformed webhook signature header")
	}
	return out, nil
}

func computeHMAC(secret string, ts int64, rawBody []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = fmt.Fprintf(mac, "%d.", ts)
	_, _ = mac.Write(rawBody)
	return mac.Sum(nil)
}
