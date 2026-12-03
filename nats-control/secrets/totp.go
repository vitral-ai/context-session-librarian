package secrets

import (
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base32"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// TOTPParams are the RFC 6238 parameters of one seed.
type TOTPParams struct {
	Digits    int
	Period    int
	Algorithm string // SHA1, SHA256 or SHA512
}

var defaultTOTP = TOTPParams{Digits: 6, Period: 30, Algorithm: "SHA1"}

var errBadSeed = errors.New("totp seed is not valid base32 or otpauth URI")

// parseTOTP reads a vault value that is either a base32 seed or an
// otpauth://totp/ URI. Tag parameters apply first; URI parameters win.
// Errors never include the value.
func parseTOTP(value string, tags TOTPParams) ([]byte, TOTPParams, error) {
	params := defaultTOTP
	if tags.Digits != 0 {
		params.Digits = tags.Digits
	}
	if tags.Period != 0 {
		params.Period = tags.Period
	}
	if tags.Algorithm != "" {
		params.Algorithm = tags.Algorithm
	}
	seed := strings.TrimSpace(value)
	if strings.HasPrefix(strings.ToLower(seed), "otpauth://") {
		uri, err := url.Parse(seed)
		if err != nil || !strings.EqualFold(uri.Host, "totp") {
			return nil, params, errBadSeed
		}
		query := uri.Query()
		seed = query.Get("secret")
		if raw := query.Get("digits"); raw != "" {
			if params.Digits, err = strconv.Atoi(raw); err != nil {
				return nil, params, errBadSeed
			}
		}
		if raw := query.Get("period"); raw != "" {
			if params.Period, err = strconv.Atoi(raw); err != nil {
				return nil, params, errBadSeed
			}
		}
		if raw := query.Get("algorithm"); raw != "" {
			params.Algorithm = raw
		}
	}
	params.Algorithm = strings.ToUpper(params.Algorithm)
	if params.Digits < 6 || params.Digits > 10 || params.Period < 1 || params.Period > 300 || hashFor(params.Algorithm) == nil {
		return nil, params, errors.New("unsupported totp parameters")
	}
	seed = strings.ToUpper(strings.NewReplacer(" ", "", "-", "").Replace(seed))
	key, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(strings.TrimRight(seed, "="))
	if err != nil || len(key) == 0 {
		return nil, params, errBadSeed
	}
	return key, params, nil
}

func hashFor(algorithm string) func() hash.Hash {
	switch algorithm {
	case "SHA1":
		return sha1.New
	case "SHA256":
		return sha256.New
	case "SHA512":
		return sha512.New
	}
	return nil
}

// totpCode computes the RFC 6238 code at t and when it stops being current.
func totpCode(key []byte, params TOTPParams, t time.Time) (string, time.Time) {
	counter := uint64(t.Unix()) / uint64(params.Period)
	var message [8]byte
	binary.BigEndian.PutUint64(message[:], counter)
	mac := hmac.New(hashFor(params.Algorithm), key)
	mac.Write(message[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	binaryCode := binary.BigEndian.Uint32(sum[offset:offset+4]) & 0x7fffffff
	modulus := uint64(1)
	for range params.Digits {
		modulus *= 10
	}
	code := fmt.Sprintf("%0*d", params.Digits, uint64(binaryCode)%modulus)
	expires := time.Unix(int64((counter+1)*uint64(params.Period)), 0).UTC()
	return code, expires
}
