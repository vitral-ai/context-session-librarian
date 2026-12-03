package secrets

import (
	"encoding/base32"
	"strings"
	"testing"
	"time"
)

// RFC 6238 appendix B test vectors (8 digits).
func TestTOTPRFC6238Vectors(t *testing.T) {
	seeds := map[string]string{
		"SHA1":   "12345678901234567890",
		"SHA256": "12345678901234567890123456789012",
		"SHA512": "1234567890123456789012345678901234567890123456789012345678901234",
	}
	vectors := []struct {
		unix int64
		want map[string]string
	}{
		{59, map[string]string{"SHA1": "94287082", "SHA256": "46119246", "SHA512": "90693936"}},
		{1111111109, map[string]string{"SHA1": "07081804", "SHA256": "68084774", "SHA512": "25091201"}},
		{1111111111, map[string]string{"SHA1": "14050471", "SHA256": "67062674", "SHA512": "99943326"}},
		{1234567890, map[string]string{"SHA1": "89005924", "SHA256": "91819424", "SHA512": "93441116"}},
		{2000000000, map[string]string{"SHA1": "69279037", "SHA256": "90698825", "SHA512": "38618901"}},
		{20000000000, map[string]string{"SHA1": "65353130", "SHA256": "77737706", "SHA512": "47863826"}},
	}
	for algorithm, seed := range seeds {
		encoded := base32.StdEncoding.EncodeToString([]byte(seed))
		key, params, err := parseTOTP(encoded, TOTPParams{Digits: 8, Algorithm: algorithm})
		if err != nil {
			t.Fatal(err)
		}
		for _, vector := range vectors {
			got, _ := totpCode(key, params, time.Unix(vector.unix, 0))
			if got != vector.want[algorithm] {
				t.Fatalf("%s at %d: got %s want %s", algorithm, vector.unix, got, vector.want[algorithm])
			}
		}
	}
}

func TestTOTPDefaultsExpiryAndURI(t *testing.T) {
	seed := base32.StdEncoding.EncodeToString([]byte("12345678901234567890"))
	key, params, err := parseTOTP(strings.ToLower(strings.TrimRight(seed, "=")), TOTPParams{})
	if err != nil || params != defaultTOTP {
		t.Fatalf("defaults: %+v %v", params, err)
	}
	code, expires := totpCode(key, params, time.Unix(59, 0))
	if code != "287082" || !expires.Equal(time.Unix(60, 0)) {
		t.Fatalf("6-digit code %s expires %s", code, expires)
	}
	// URI parameters win over tags.
	uri := "otpauth://totp/Vitral:fake?secret=" + seed + "&digits=8&period=30&algorithm=SHA256"
	_, params, err = parseTOTP(uri, TOTPParams{Digits: 6, Algorithm: "SHA1", Period: 60})
	if err != nil || params.Digits != 8 || params.Algorithm != "SHA256" || params.Period != 30 {
		t.Fatalf("uri params: %+v %v", params, err)
	}
	// Tags apply when the URI omits a parameter.
	_, params, err = parseTOTP("otpauth://totp/x?secret="+seed, TOTPParams{Period: 60})
	if err != nil || params.Period != 60 {
		t.Fatalf("tag period: %+v %v", params, err)
	}
}

func TestTOTPRejectsBadSeedsWithoutEchoingThem(t *testing.T) {
	for _, value := range []string{"", "not!base32@canary-value", "otpauth://hotp/x?secret=GEZDGNBV", "otpauth://totp/x?secret=GEZDGNBV&digits=4"} {
		_, _, err := parseTOTP(value, TOTPParams{})
		if err == nil {
			t.Fatalf("accepted %q", value)
		}
		if value != "" && strings.Contains(err.Error(), value) {
			t.Fatal("error echoes the value")
		}
	}
}
