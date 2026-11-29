//go:build !linux

package control

import "time"

var processLeaseEpoch, processLeaseOrigin = randomID(), time.Now()

func runtimeLeaseStamp() (leaseStamp, error) {
	return leaseStamp{Epoch: processLeaseEpoch, Elapsed: time.Since(processLeaseOrigin)}, nil
}
