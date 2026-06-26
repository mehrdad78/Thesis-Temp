package committee

import (
	"blockEmulator/params"
	"blockEmulator/supervisor/signal"
	"testing"
	"time"
)

type drainTestCoordinator struct {
	emptyEpoch int
	empty      bool
	pending    []params.AEROMigration
}

func (c *drainTestCoordinator) ResetEmptyEpochSignal() {}

func (c *drainTestCoordinator) WaitForEmptyEpoch(time.Duration) (int, bool) {
	return c.emptyEpoch, c.empty
}

func (c *drainTestCoordinator) TakePendingMigrations() []params.AEROMigration {
	pending := c.pending
	c.pending = nil
	return pending
}

func (c *drainTestCoordinator) RestorePendingMigrations(migrations []params.AEROMigration) {
	c.pending = append(c.pending, migrations...)
}

func (c *drainTestCoordinator) RunDir() string {
	return ""
}

func (c *drainTestCoordinator) SetAEROPhase(string) {}

func TestWaitForAERODrainUsesConsecutiveEmptyBlockSignal(t *testing.T) {
	stopSignal := signal.NewStopSignal(1)
	stopSignal.StopGap_Inc()
	module := &RelayCommitteeModule{
		Ss:              stopSignal,
		AeroCoordinator: &drainTestCoordinator{},
	}

	epoch, drained := module.waitForAERODrain(3, false)
	if !drained {
		t.Fatal("expected consecutive empty blocks to establish a drain boundary")
	}
	if epoch != 0 {
		t.Fatalf("epoch = %d, want 0 for stop-signal boundary", epoch)
	}
}

func TestWaitForAERODrainStillAcceptsFullEmptyEpoch(t *testing.T) {
	module := &RelayCommitteeModule{
		Ss: signal.NewStopSignal(1),
		AeroCoordinator: &drainTestCoordinator{
			emptyEpoch: 17,
			empty:      true,
		},
	}

	epoch, drained := module.waitForAERODrain(4, true)
	if !drained {
		t.Fatal("expected full empty epoch to establish a drain boundary")
	}
	if epoch != 17 {
		t.Fatalf("epoch = %d, want 17", epoch)
	}
}
