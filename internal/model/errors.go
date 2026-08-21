package model

import "errors"

var (
	ErrUnknownTopic     = errors.New("eventbus: unknown topic")
	ErrUnknownPartition = errors.New("eventbus: unknown partition")
	ErrClosedPartition  = errors.New("eventbus: partition is closed")
	ErrNoAssignment     = errors.New("eventbus: no partition assignment")
	ErrDuplicateSeq     = errors.New("eventbus: duplicate producer sequence")
)
