package storage

import (
	"context"
	"sync"
	"sync/atomic"
)

const maxColdReadWorkers = 16

type coldRangeBudgetKey struct{}

func parallelDo(ctx context.Context, workers, n int, fn func(context.Context, int) error) error {
	if n <= 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if n == 1 || workers <= 1 {
		for i := range n {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fn(ctx, i); err != nil {
				return err
			}
		}
		return nil
	}

	// Nested segment, granule and column workers share one budget. Acquire
	// slots only at GetRange so a parent never waits while holding a slot.
	if ctx.Value(coldRangeBudgetKey{}) == nil {
		ctx = context.WithValue(ctx, coldRangeBudgetKey{}, make(chan struct{}, maxColdReadWorkers))
	}
	workers = min(workers, n)
	gctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var next atomic.Int64
	var errOnce sync.Once
	var firstErr error
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if gctx.Err() != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= n {
					return
				}
				if err := fn(gctx, idx); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}
