package app

import (
	"fmt"
	"hash/fnv"

	"github.com/benmz/challenge-notifications/service/internal/api"
	"github.com/benmz/challenge-notifications/service/internal/store"
)

// provisioner returns the stand-in Devices given to a Recipient who has none,
// so load tests that never call /devices still have something to deliver to.
//
//   - one:    exactly one Device, comparable with the example stub's baseline.
//   - random: one to three Devices, closer to the real grading run. The count
//     comes from a hash of the user id, so a user always gets the same Devices,
//     across Events and restarts, and runs are repeatable.
//   - off:    none; the Event is accepted with no Deliveries.
func provisioner(mode AutoProvision) api.Provisioner {
	switch mode {
	case AutoProvisionOne:
		return func(user string) []store.Device {
			return []store.Device{{Token: "auto_" + user, UserID: user, Platform: "ios"}}
		}
	case AutoProvisionRandom:
		return func(user string) []store.Device {
			h := fnv.New32a()
			h.Write([]byte(user))
			n := 1 + int(h.Sum32()%3)
			devices := make([]store.Device, n)
			for i := range devices {
				devices[i] = store.Device{Token: fmt.Sprintf("auto_%s_%d", user, i+1), UserID: user, Platform: "ios"}
			}
			return devices
		}
	default:
		return nil
	}
}
