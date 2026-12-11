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

var seedWallets = []struct {
	playerID string
	funds    int64
}{
	{"alice", 250_000},
	{"bob", 100_000},
	{"carol", 50_000},
	{"dave", 10_000},
}

// Seed creates the demo wallets and funds them. Funding uses fixed tx ids,
// so running it on every start deposits only once.
func Seed(ctx context.Context, svc *ledger.Service) error {
	for _, sw := range seedWallets {
		_, err := svc.CreateWallet(ctx, sw.playerID)
		var le *ledger.Error
		exists := errors.As(err, &le) && le.Code == ledger.CodePlayerExists
		if err != nil && !exists {
			return fmt.Errorf("create wallet %s: %w", sw.playerID, err)
		}
		_, err = svc.Execute(ctx, ledger.Request{
			Provider: ledger.CashierScope,
			TxID:     "seed-" + sw.playerID,
			PlayerID: sw.playerID,
			Kind:     ledger.KindDeposit,
			Amount:   sw.funds,
		})
		if err != nil {
			return fmt.Errorf("fund wallet %s: %w", sw.playerID, err)
		}
	}
	return nil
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
}

// Simulate fires bets concurrent bets of stake on one wallet. It then reads
// back the ledger entries of the bets it placed and checks that exactly the
// accepted bets moved exactly accepted*stake, and that the whole ledger is
// balanced. Reading its own entries keeps the result exact even when other
// traffic hits the same wallet during the run; that traffic is reported
// separately. Only one simulation runs at a time.
func Simulate(ctx context.Context, svc *ledger.Service, playerID string, bets int, stake int64) (SimulationResult, error) {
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
	)
	began := time.Now()
	for i := range bets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-release // release all bets at once for maximum contention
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
	if res.Ledger, err = svc.Check(ctx); err != nil {
		return SimulationResult{}, err
	}
	return res, nil
}

func randomID() (string, error) {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("random id: %w", err)
	}
	return hex.EncodeToString(b), nil
}
