// Package demo seeds demo wallets and runs the dashboard's concurrency
// simulation.
package demo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
)

// Provider is the generic game provider used by the demo.
const Provider = "demo-provider"

// MaxSimulatedBets caps one simulation run.
const MaxSimulatedBets = 500

// ErrSimulationInProgress is returned while another simulation runs. Runs
// are serialised so each one's expected balance is not skewed by another
// run's bets, and so the public demo cannot be used to stack up load.
var ErrSimulationInProgress = errors.New("another simulation is in progress")

var running sync.Mutex

// SeedWallets are the demo wallets and their starting balances.
var SeedWallets = []ledger.SeedWallet{
	{PlayerID: "alice", Funds: 250_000},
	{PlayerID: "bob", Funds: 100_000},
	{PlayerID: "carol", Funds: 50_000},
	{PlayerID: "dave", Funds: 10_000},
}

// Seed creates and funds the demo wallets; safe to run on every start.
func Seed(ctx context.Context, svc *ledger.Service) error {
	return svc.Seed(ctx, SeedWallets)
}

// SimulationResult reports one simulation run.
type SimulationResult struct {
	PlayerID     string `json:"player_id"`
	Bets         int    `json:"bets"`
	Stake        int64  `json:"stake"`
	Accepted     int    `json:"accepted"`
	Insufficient int    `json:"rejected_insufficient_funds"`
	Failed       int    `json:"failed"`
	StartBalance int64  `json:"start_balance"`
	EndBalance   int64  `json:"end_balance"`
	// RunDelta is what this run's own ledger entries did to the wallet;
	// ExpectedRunDelta is -accepted*stake.
	RunDelta         int64 `json:"run_delta"`
	ExpectedRunDelta int64 `json:"expected_run_delta"`
	// OtherTraffic is the part of the balance change made by anything else
	// on the wallet during the run (end - start - run_delta).
	OtherTraffic   int64              `json:"other_traffic_delta"`
	BalanceMatches bool               `json:"balance_matches"`
	ElapsedMS      int64              `json:"elapsed_ms"`
	Ledger         ledger.CheckReport `json:"ledger"`
	// LedgerBeforeRun is true when Ledger is a cached report taken before
	// this run started, so it does not cover the run's own bets.
	LedgerBeforeRun bool `json:"ledger_before_run"`
}

// SimOptions adapt a simulation to a shared database.
type SimOptions struct {
	// Check produces the ledger report in the result; svc.Check if nil.
	// The public demo passes its cached check, so simulations cannot be
	// used to run full reconciliations back to back.
	Check func(context.Context) (ledger.CheckReport, error)
	// MaxInFlight caps how many bets hold a database connection at once,
	// so a run cannot take the whole pool from other visitors. All bets
	// still start together and contend for the one wallet. 0: no cap.
	MaxInFlight int
}

// Simulate fires bets concurrent bets of stake on one wallet. It then reads
// back the ledger entries of the bets it placed and checks that exactly the
// accepted bets moved exactly accepted*stake, and that the whole ledger is
// balanced. Reading its own entries keeps the result exact even when other
// traffic hits the same wallet during the run; that traffic is reported
// separately. Only one simulation runs at a time.
func Simulate(ctx context.Context, svc *ledger.Service, playerID string, bets int, stake int64, opts SimOptions) (SimulationResult, error) {
	if bets < 1 || bets > MaxSimulatedBets {
		return SimulationResult{}, &ledger.Error{Code: ledger.CodeInvalidRequest,
			Message: fmt.Sprintf("bets must be an integer between 1 and %d", MaxSimulatedBets)}
	}
	if stake < 1 || stake > ledger.MaxAmount {
		return SimulationResult{}, &ledger.Error{Code: ledger.CodeInvalidRequest,
			Message: fmt.Sprintf("stake must be an integer number of minor units between 1 and %d", ledger.MaxAmount)}
	}
	if !running.TryLock() {
		return SimulationResult{}, ErrSimulationInProgress
	}
	defer running.Unlock()
	start, err := svc.Wallet(ctx, playerID)
	if err != nil {
		return SimulationResult{}, err
	}
	runID, err := randomID()
	if err != nil {
		return SimulationResult{}, err
	}

	res := SimulationResult{PlayerID: playerID, Bets: bets, Stake: stake, StartBalance: start.Balance}
	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		release = make(chan struct{})
		lastErr error
		txIDs   []int64
		slots   chan struct{}
	)
	if opts.MaxInFlight > 0 {
		slots = make(chan struct{}, opts.MaxInFlight)
	}
	began := time.Now()
	for i := range bets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-release // release all bets at once for maximum contention
			if slots != nil {
				slots <- struct{}{}
				defer func() { <-slots }()
			}
			placed, err := svc.Execute(ctx, ledger.Request{
				Provider: Provider,
				TxID:     fmt.Sprintf("sim-%s-%d", runID, i),
				PlayerID: playerID,
				Kind:     ledger.KindBet,
				Amount:   stake,
				RoundID:  "sim-" + runID,
			})
			var le *ledger.Error
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				res.Accepted++
				txIDs = append(txIDs, placed.TransactionID)
			case errors.As(err, &le) && le.Code == ledger.CodeInsufficientFunds:
				res.Insufficient++
			default:
				res.Failed++
				lastErr = err
			}
		}()
	}
	close(release)
	wg.Wait()
	res.ElapsedMS = time.Since(began).Milliseconds()

	if res.Failed > 0 && res.Accepted == 0 && res.Insufficient == 0 {
		return SimulationResult{}, fmt.Errorf("all simulated bets failed: %w", lastErr)
	}
	end, err := svc.Wallet(ctx, playerID)
	if err != nil {
		return SimulationResult{}, err
	}
	res.EndBalance = end.Balance
	count, delta, err := svc.RunMovements(ctx, playerID, txIDs)
	if err != nil {
		return SimulationResult{}, err
	}
	res.RunDelta = delta
	res.ExpectedRunDelta = -int64(res.Accepted) * stake
	res.OtherTraffic = res.EndBalance - res.StartBalance - res.RunDelta
	res.BalanceMatches = count == int64(res.Accepted) && res.RunDelta == res.ExpectedRunDelta
	check := opts.Check
	if check == nil {
		check = svc.Check
	}
	if res.Ledger, err = check(ctx); err != nil {
		return SimulationResult{}, err
	}
	res.LedgerBeforeRun = res.Ledger.CheckedAt.Before(began)
	return res, nil
}

func randomID() (string, error) {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("random id: %w", err)
	}
	return hex.EncodeToString(b), nil
}
