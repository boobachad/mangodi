package support_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/support"
)

func TestVerifyAnswerDetectsAffirmativeContradictionAfterNegation(t *testing.T) {
	snap := support.OrderSnapshot{
		OrderID:       uuid.New(),
		Status:        domain.OrderStatusReady,
		PaymentStatus: domain.PaymentStatusPaid,
		DelayReason:   domain.DelayReasonOfferPending,
		ETASeconds:    600,
	}

	err := support.VerifyAnswer(
		"Your order is not already delivered. Update: it is already delivered.",
		snap, "", "",
	)
	require.Error(t, err, "affirmative contradiction after negated first occurrence must be rejected")
}
