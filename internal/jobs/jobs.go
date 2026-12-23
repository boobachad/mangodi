package jobs

import (
	"github.com/google/uuid"
	"github.com/riverqueue/river"
)

// UniqueOpts{ByArgs: true} has no ByPeriod, so retries must increment Attempt.
type DispatchOrderArgs struct {
	OrderID uuid.UUID `json:"order_id"`
	Attempt int       `json:"attempt"`
}

func (DispatchOrderArgs) Kind() string {
	return "dispatch_order"
}

func (DispatchOrderArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{
		MaxAttempts: 10,
		UniqueOpts: river.UniqueOpts{
			ByArgs: true,
		},
	}
}

type DispatchFreedSlotArgs struct {
	RiderID        uuid.UUID `json:"rider_id"`
	TriggerOrderID uuid.UUID `json:"trigger_order_id"`
}

func (DispatchFreedSlotArgs) Kind() string {
	return "dispatch_freed_slot"
}

func (DispatchFreedSlotArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{
		MaxAttempts: 5,
		UniqueOpts: river.UniqueOpts{
			ByArgs: true,
		},
	}
}
