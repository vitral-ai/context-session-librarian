package control

import (
	"errors"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

func runtimeLeaseStamp() (leaseStamp, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return leaseStamp{}, err
	}
	id := strings.TrimSpace(string(boot))
	if !messageID.MatchString(id) {
		return leaseStamp{}, errors.New("invalid kernel boot ID")
	}
	var elapsed unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &elapsed); err != nil {
		return leaseStamp{}, err
	}
	return leaseStamp{Epoch: id, Elapsed: time.Duration(elapsed.Nano())}, nil
}
