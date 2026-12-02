package leaderelection

type EventType int

const (
	ElectionRequestEv EventType = iota
	LeaderChangedEv
	WaitCoordinatorEv
)

type Event struct {
	eventType         EventType
	prevLeader        int32
	expectedNewLeader int32
}

type BullyConfig struct {
	Id                        int
	NodePrefix                string
	NodeAmount                int
	ElectionPort              string
	ConnectionAttempts        int
	ConnectionAttemptsDelayMs int
	ElectionTimeoutSec        int
	CoordinatorTimeoutSec     int
	InitialWaitSec            int
}

type Hooks struct {
	NewLeaderRole   func(b *BullyManager) Role
	NewFollowerRole func(b *BullyManager, leaderID int32) Role
}

type Role interface {
	Start()
	Stop()
}
