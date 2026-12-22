package auth_test

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
)

func TestIssueAndVerifyToken(t *testing.T) {
	t.Parallel()

	svc, err := auth.NewService("super_secret_key_at_least_32_bytes!!")
	require.NoError(t, err)

	actorID := uuid.New()
	token, err := svc.IssueToken(actorID, domain.RoleRider, time.Hour)
	require.NoError(t, err)

	claims, err := svc.VerifyToken(token)
	require.NoError(t, err)
	assert.Equal(t, actorID, claims.ActorID)
	assert.Equal(t, domain.RoleRider, claims.Role)

	require.NoError(t, auth.RequireRole(claims, domain.RoleRider, domain.RoleAdmin))
	err = auth.RequireRole(claims, domain.RoleCustomer)
	require.ErrorIs(t, err, domain.ErrCodeForbidden)
}

func TestVerifyTokenRejectsWrongSecretMissingAndIncompleteClaims(t *testing.T) {
	t.Parallel()

	const secret = "secret_one_at_least_32_bytes_long!!"
	svc1, err := auth.NewService(secret)
	require.NoError(t, err)
	svc2, err := auth.NewService("secret_two_at_least_32_bytes_long!!")
	require.NoError(t, err)

	tok, err := svc1.IssueToken(uuid.New(), domain.RoleCustomer, time.Hour)
	require.NoError(t, err)

	_, err = svc2.VerifyToken(tok)
	require.ErrorIs(t, err, domain.ErrCodeUnauthorized)

	_, err = svc1.VerifyToken("")
	require.ErrorIs(t, err, domain.ErrCodeUnauthorized)

	noExp, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":  uuid.NewString(),
		"role": string(domain.RoleCustomer),
		"iat":  time.Now().Unix(),
	}).SignedString([]byte(secret))
	require.NoError(t, err)
	_, err = svc1.VerifyToken(noExp)
	require.ErrorIs(t, err, domain.ErrCodeUnauthorized)

	noIat, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":  uuid.NewString(),
		"role": string(domain.RoleCustomer),
		"exp":  time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(secret))
	require.NoError(t, err)
	_, err = svc1.VerifyToken(noIat)
	require.ErrorIs(t, err, domain.ErrCodeUnauthorized)

	skewActorID := uuid.New()
	skewOK, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":  skewActorID.String(),
		"role": string(domain.RoleCustomer),
		"iat":  time.Now().Add(2 * time.Second).Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(secret))
	require.NoError(t, err)
	gotClaims, err := svc1.VerifyToken(skewOK)
	require.NoError(t, err)
	assert.Equal(t, skewActorID, gotClaims.ActorID)

	skewBad, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":  uuid.NewString(),
		"role": string(domain.RoleCustomer),
		"iat":  time.Now().Add(30 * time.Second).Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(secret))
	require.NoError(t, err)
	_, err = svc1.VerifyToken(skewBad)
	require.ErrorIs(t, err, domain.ErrCodeUnauthorized)
}
