package auth

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/boobachad/mangodi/internal/domain"
)

const (
	defaultTokenTTL    = 24 * time.Hour
	jwtClockSkewLeeway = 5 * time.Second
	minJWTSecretBytes  = 32
)

type ctxKeyClaims struct{}

type Claims struct {
	ActorID uuid.UUID
	Role    domain.Role
}

type jwtClaims struct {
	jwt.RegisteredClaims

	Role domain.Role `json:"role"`
}

type Service struct {
	secret []byte
}

func NewService(secret string) (*Service, error) {
	if len(secret) < minJWTSecretBytes {
		return nil, fmt.Errorf("jwt secret must be at least %d bytes", minJWTSecretBytes)
	}
	return &Service{secret: []byte(secret)}, nil
}

// IssueToken signs an HS256 JWT; non-positive ttl defaults to 24h.
func (s *Service) IssueToken(actorID uuid.UUID, role domain.Role, ttl time.Duration) (string, error) {
	if !role.Valid() {
		return "", domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid role")
	}
	if ttl <= 0 {
		ttl = defaultTokenTTL
	}
	now := time.Now().UTC()
	claims := jwtClaims{
		Role:      role,
		Subject:   actorID.String(),
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
	}

	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := tok.SignedString(s.secret)
	if err != nil {
		return "", fmt.Errorf("sign jwt: %w", err)
	}
	return signed, nil
}

// VerifyToken requires HS256 and valid sub, role, iat, and exp claims.
func (s *Service) VerifyToken(tokenStr string) (Claims, error) {
	if tokenStr == "" {
		return Claims{}, domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeUnauthorized, "missing authentication token")
	}
	parsed := &jwtClaims{}
	tok, err := jwt.ParseWithClaims(
		tokenStr,
		parsed,
		func(t *jwt.Token) (any, error) {
			if t.Method.Alg() != jwt.SigningMethodHS256.Alg() {
				return nil, fmt.Errorf("unexpected signing method: %s", t.Method.Alg())
			}
			return s.secret, nil
		},
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(jwtClockSkewLeeway),
	)
	if err != nil || !tok.Valid {
		return Claims{}, domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeUnauthorized, "invalid or expired token")
	}
	if parsed.IssuedAt == nil {
		return Claims{}, domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeUnauthorized, "missing token iat")
	}
	actorID, err := uuid.Parse(parsed.Subject)
	if err != nil {
		return Claims{}, domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeUnauthorized, "invalid token subject")
	}
	if !parsed.Role.Valid() {
		return Claims{}, domain.NewAppError(http.StatusUnauthorized, domain.ErrCodeUnauthorized, "invalid token role")
	}
	return Claims{
		ActorID: actorID,
		Role:    parsed.Role,
	}, nil
}

func WithClaims(ctx context.Context, claims Claims) context.Context {
	return context.WithValue(ctx, ctxKeyClaims{}, claims)
}

func ClaimsFromContext(ctx context.Context) (Claims, bool) {
	c, ok := ctx.Value(ctxKeyClaims{}).(Claims)
	return c, ok
}

func RequireRole(claims Claims, allowed ...domain.Role) error {
	if slices.Contains(allowed, claims.Role) {
		return nil
	}
	return domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "insufficient role permissions")
}
