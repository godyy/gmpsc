package gmpsc

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueueBasic(t *testing.T) {
	q := NewQueue[int](64, 0)
	var wg sync.WaitGroup
	prod := 256
	per := 1000
	var enqueued atomic.Int64
	errCh := make(chan error, 1)
	wg.Add(prod)
	for i := 0; i < prod; i++ {
		go func(id int) {
			defer wg.Done()
			for j := 0; j < per; j++ {
				ok, _ := q.Enqueue(id*per + j)
				if !ok {
					select {
					case errCh <- fmt.Errorf("enqueue failed: id=%d j=%d", id, j):
					default:
					}
					return
				}
				enqueued.Add(1)
			}
		}(i)
	}
	prodDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(prodDone)
	}()

	got := 0
	for {
		select {
		case err := <-errCh:
			t.Fatal(err)
		default:
		}

		_, ok := q.Dequeue()
		if ok {
			got++
			continue
		}

		select {
		case <-prodDone:
			if got == int(enqueued.Load()) {
				goto done
			}
		default:
		}

		time.Sleep(100 * time.Microsecond)
	}
done:
	if int64(got) != enqueued.Load() {
		t.Fatalf("got %d want %d", got, enqueued.Load())
	}
}

func TestQueueHighConcurrencyIntegrity(t *testing.T) {
	prod := runtime.GOMAXPROCS(0) * 100
	if prod < 1 {
		prod = 1
	}
	per := 5000
	totalInt := prod * per
	if totalInt < 0 {
		t.Skip("total too large for this platform")
	}
	total := uint64(totalInt)
	seen := make([]atomic.Uint32, totalInt)

	qn := runtime.GOMAXPROCS(0)
	if qn < 1 {
		qn = 1
	}
	qn *= 4
	if qn > 64 {
		qn = 64
	}
	if qn > prod {
		qn = prod
	}
	qs := make([]*Queue[uint64], qn)
	expected := make([]int, qn)
	for i := 0; i < qn; i++ {
		qs[i] = NewQueue[uint64](64, 0)
	}
	start := make(chan struct{})
	errCh := make(chan error, 1)

	var consumers sync.WaitGroup
	consumers.Add(qn)
	for qi := 0; qi < qn; qi++ {
		go func(qid int) {
			defer consumers.Done()
			<-start
			target := expected[qid]
			consumed := 0
			for consumed < target {
				v, ok := qs[qid].Dequeue()
				if !ok {
					runtime.Gosched()
					continue
				}
				if v >= total {
					select {
					case errCh <- fmt.Errorf("out of range value %d (total=%d)", v, total):
					default:
					}
					return
				}
				if !seen[int(v)].CompareAndSwap(0, 1) {
					select {
					case errCh <- fmt.Errorf("duplicate value %d", v):
					default:
					}
					return
				}
				consumed++
			}
		}(qi)
	}

	var wg sync.WaitGroup
	wg.Add(prod)
	for i := 0; i < prod; i++ {
		go func(id int) {
			defer wg.Done()
			<-start
			qid := id % qn
			base := uint64(id) * uint64(per)
			for j := 0; j < per; j++ {
				ok, _ := qs[qid].Enqueue(base + uint64(j))
				if ok {
					continue
				}
				select {
				case errCh <- fmt.Errorf("enqueue failed: id=%d j=%d", id, j):
				default:
				}
				return
			}
		}(i)
	}
	for i := 0; i < prod; i++ {
		expected[i%qn] += per
	}
	close(start)

	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		consumers.Wait()
		close(done)
	}()
	select {
	case err := <-errCh:
		t.Fatal(err)
	case <-deadline.C:
		var sz int64
		for _, q := range qs {
			sz += q.Size()
		}
		t.Fatalf("timeout: total=%d size_sum=%d", total, sz)
	case <-done:
	}
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
	for _, q := range qs {
		if q.Size() != 0 {
			t.Fatalf("size not zero: %d", q.Size())
		}
		_, ok := q.Dequeue()
		if ok {
			t.Fatal("unexpected extra item")
		}
	}
	for i := 0; i < totalInt; i++ {
		if seen[i].Load() != 1 {
			t.Fatalf("missing value %d", i)
		}
	}
}

func TestQueueDropNew(t *testing.T) {
	q := NewQueue[int](32, 128)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10000; i++ {
			_, _ = q.Enqueue(i)
		}
	}()
	consumed := 0
	timeout := time.After(2 * time.Second)
loop:
	for {
		select {
		case <-timeout:
			break loop
		default:
		}
		_, ok := q.Dequeue()
		if ok {
			consumed++
			continue
		}
		time.Sleep(100 * time.Microsecond)
		if consumed > 0 && q.Size() == 0 {
			break
		}
	}
	wg.Wait()
	if consumed == 0 {
		t.Fatal("no items consumed")
	}
}

func TestEnqueueReturnValues(t *testing.T) {
	q := NewQueue[int](4, 2)
	ok, wasEmpty := q.Enqueue(1)
	if !ok || !wasEmpty {
		t.Fatalf("unexpected %v %v", ok, wasEmpty)
	}
	ok, wasEmpty = q.Enqueue(2)
	if !ok || wasEmpty {
		t.Fatalf("unexpected %v %v", ok, wasEmpty)
	}
	ok, wasEmpty = q.Enqueue(3)
	if ok || wasEmpty {
		t.Fatalf("unexpected %v %v", ok, wasEmpty)
	}
	_, _ = q.Dequeue()
	ok, wasEmpty = q.Enqueue(4)
	if !ok || wasEmpty {
		t.Fatalf("unexpected %v %v", ok, wasEmpty)
	}
}

func TestOrderAndSegments(t *testing.T) {
	q := NewQueue[int](4, 0)
	for i := 0; i < 10; i++ {
		ok, _ := q.Enqueue(i)
		if !ok {
			t.Fatal("enqueue failed")
		}
	}
	for i := 0; i < 10; i++ {
		v, ok := q.Dequeue()
		if !ok || v != i {
			t.Fatalf("unexpected %v %v", v, ok)
		}
	}
	if q.Size() != 0 {
		t.Fatal("size not zero")
	}
}

func TestSizeAndCap(t *testing.T) {
	q := NewQueue[int](8, 5)
	if q.Cap() != 5 {
		t.Fatal("cap mismatch")
	}
	for i := 0; i < 5; i++ {
		ok, _ := q.Enqueue(i)
		if !ok {
			t.Fatal("enqueue failed")
		}
	}
	if q.Size() != 5 {
		t.Fatal("size mismatch")
	}
	_, _ = q.Dequeue()
	if q.Size() != 4 {
		t.Fatal("size mismatch")
	}
}

func BenchmarkQueueSPSCEnqDeq(b *testing.B) {
	for _, segSize := range []int{64, 256, 1024, 4096} {
		b.Run(fmt.Sprintf("seg=%d", segSize), func(b *testing.B) {
			b.ReportAllocs()
			q := NewQueue[int](segSize, 0)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ok, _ := q.Enqueue(i)
				if !ok {
					b.Fatal("enqueue failed")
				}
				_, ok = q.Dequeue()
				if !ok {
					b.Fatal("dequeue failed")
				}
			}
		})
	}
}

func BenchmarkQueueSPSCThroughput(b *testing.B) {
	for _, segSize := range []int{64, 256, 1024, 4096} {
		b.Run(fmt.Sprintf("seg=%d", segSize), func(b *testing.B) {
			b.ReportAllocs()
			q := NewQueue[int](segSize, 0)
			var done sync.WaitGroup
			done.Add(1)
			go func(n int) {
				defer done.Done()
				count := 0
				for count < n {
					_, ok := q.Dequeue()
					if ok {
						count++
					}
				}
			}(b.N)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ok, _ := q.Enqueue(i)
				if !ok {
					b.Fatal("enqueue failed")
				}
			}
			done.Wait()
		})
	}
}

func BenchmarkQueueMPSCThroughput(b *testing.B) {
	for _, segSize := range []int{64, 256, 1024, 4096} {
		b.Run(fmt.Sprintf("seg=%d", segSize), func(b *testing.B) {
			for _, workers := range []int{64, 128, 256, 512, 1024} {
				b.Run(fmt.Sprintf("p=%d", workers), func(b *testing.B) {
					b.ReportAllocs()
					q := NewQueue[int](segSize, 0)
					var produced atomic.Int64
					prodDone := make(chan struct{}, 1)
					var consumer sync.WaitGroup
					consumer.Add(1)
					go func() {
						defer consumer.Done()
						count := 0
						miss := 0
						for {
							_, ok := q.Dequeue()
							if ok {
								count++
								continue
							}
							select {
							case <-prodDone:
								if int64(count) >= produced.Load() {
									return
								}
							default:
							}
							miss++
							if miss%1023 == 0 {
								runtime.Gosched()
							}
						}
					}()
					var failed atomic.Bool
					var wg sync.WaitGroup
					wg.Add(workers)
					base := b.N / workers
					rem := b.N % workers
					b.ResetTimer()
					for i := 0; i < workers; i++ {
						n := base
						if i < rem {
							n++
						}
						go func(count int) {
							defer wg.Done()
							for j := 0; j < count; j++ {
								ok, _ := q.Enqueue(j)
								if !ok {
									failed.Store(true)
									b.Log("failed")
									return
								}
								produced.Add(1)
							}
						}(n)
					}
					wg.Wait()
					close(prodDone)
					consumer.Wait()
					if failed.Load() {
						b.Fatal("enqueue failed")
					}
				})
			}
		})
	}
}

func BenchmarkQueueDrop(b *testing.B) {
	for _, segSize := range []int{64, 256, 1024, 4096} {
		b.Run(fmt.Sprintf("seg=%d", segSize), func(b *testing.B) {
			for _, cap := range []int{1, 8, 64, 512} {
				b.Run(fmt.Sprintf("cap=%d", cap), func(b *testing.B) {
					b.ReportAllocs()
					q := NewQueue[int](segSize, cap)
					drops := 0
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						ok, _ := q.Enqueue(i)
						if !ok {
							drops++
						}
					}
					_ = drops
				})
			}
		})
	}
}

func BenchmarkQueueMPSCStressRecycle(b *testing.B) {
	baseWorkers := runtime.GOMAXPROCS(0)
	if baseWorkers < 1 {
		baseWorkers = 1
	}
	for _, segSize := range []int{8, 32, 64} {
		b.Run(fmt.Sprintf("seg=%d", segSize), func(b *testing.B) {
			for _, workers := range []int{baseWorkers, baseWorkers * 4} {
				b.Run(fmt.Sprintf("p=%d", workers), func(b *testing.B) {
					b.ReportAllocs()
					q := NewQueue[int](segSize, 0)
					target := int64(b.N)
					var next atomic.Int64
					var produced atomic.Int64
					var stop atomic.Bool
					var consumer sync.WaitGroup
					consumer.Add(1)
					go func() {
						defer consumer.Done()
						var consumed int64
						miss := 0
						for consumed < target {
							if stop.Load() {
								return
							}
							_, ok := q.Dequeue()
							if ok {
								consumed++
								continue
							}
							miss++
							if miss&0x3FF == 0 {
								runtime.Gosched()
							}
						}
					}()

					var wg sync.WaitGroup
					wg.Add(workers)
					b.ResetTimer()
					for w := 0; w < workers; w++ {
						go func() {
							defer wg.Done()
							for {
								if stop.Load() {
									return
								}
								i := next.Add(1) - 1
								if i >= target {
									return
								}
								if i&0x1FF == 0 {
									runtime.Gosched()
									runtime.Gosched()
								}
								ok, _ := q.Enqueue(int(i))
								if !ok {
									stop.Store(true)
									return
								}
								produced.Add(1)
							}
						}()
					}
					wg.Wait()
					if produced.Load() < target {
						stop.Store(true)
					}
					consumer.Wait()
					if stop.Load() {
						b.Fatal("enqueue failed")
					}
					if produced.Load() != target {
						b.Fatalf("produced=%d want=%d", produced.Load(), target)
					}
					if q.Size() != 0 {
						b.Fatalf("size=%d want=0", q.Size())
					}
				})
			}
		})
	}
}

func TestQueueClose(t *testing.T) {
	q := NewQueue[int](8, 0)

	for i := 0; i < 20; i++ {
		ok, _ := q.Enqueue(i)
		if !ok {
			t.Fatalf("expected true, got false on enqueue %d", i)
		}
	}

	if q.Size() != 20 {
		t.Fatalf("expected size 20, got %d", q.Size())
	}

	// Read a few items
	for i := 0; i < 5; i++ {
		v, ok := q.Dequeue()
		if !ok || v != i {
			t.Fatalf("expected %d, got %v, ok: %v", i, v, ok)
		}
	}

	q.Close()

	// Ensure Size is 0
	if q.Size() != 0 {
		t.Fatalf("expected size 0 after Close, got %d", q.Size())
	}

	// Ensure Enqueue fails
	ok, _ := q.Enqueue(99)
	if ok {
		t.Fatalf("expected false on Enqueue after Close")
	}

	// Ensure Dequeue fails
	_, ok = q.Dequeue()
	if ok {
		t.Fatalf("expected false on Dequeue after Close")
	}
}

func TestQueueCloseConcurrent(t *testing.T) {
	q := NewQueue[int](8, 0)

	var wg sync.WaitGroup
	prod := 10
	per := 1000

	// Start producers
	for i := 0; i < prod; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < per; j++ {
				q.Enqueue(id*per + j)
				// Small delay to increase chance of interleaving with Close
				if j%100 == 0 {
					runtime.Gosched()
				}
			}
		}(i)
	}

	// Start consumer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			_, ok := q.Dequeue()
			if !ok {
				if q.closed.Load() {
					break
				}
				runtime.Gosched()
			}
		}
	}()

	// Wait a bit, then close concurrently
	time.Sleep(5 * time.Millisecond)
	q.Close()

	wg.Wait()

	// Ensure Size is 0 after Close finishes
	if q.Size() != 0 {
		t.Fatalf("expected size 0 after concurrent Close, got %d", q.Size())
	}

	// Ensure activeOps is 0
	if q.activeOps.Load() != 0 {
		t.Fatalf("expected activeOps 0, got %d", q.activeOps.Load())
	}
}

func BenchmarkReadyWordContention(b *testing.B) {
	for _, workers := range []int{64, 256, 512, 1024} {
		b.Run(fmt.Sprintf("p=%d", workers), func(b *testing.B) {
			b.ReportAllocs()
			seg := newSegment[int](64)
			var wg sync.WaitGroup
			base := b.N / workers
			rem := b.N % workers
			start := make(chan struct{})
			wg.Add(workers)
			b.ResetTimer()
			for i := 0; i < workers; i++ {
				n := base
				if i < rem {
					n++
				}
				go func(id, count int) {
					defer wg.Done()
					<-start
					for j := 0; j < count; j++ {
						idx := uint64((id + j) & 63)
						seg.setReadyAt(idx)
						seg.clearReadyAt(idx)
					}
				}(i, n)
			}
			close(start)
			wg.Wait()
		})
	}
}

func BenchmarkQueueMPSCWithCap(b *testing.B) {
	for _, segSize := range []int{64, 256, 1024} {
		b.Run(fmt.Sprintf("seg=%d", segSize), func(b *testing.B) {
			for _, workers := range []int{runtime.GOMAXPROCS(0), runtime.GOMAXPROCS(0) * 4} {
				b.Run(fmt.Sprintf("p=%d", workers), func(b *testing.B) {
					for _, cap := range []int{256, 1024, 4096} {
						b.Run(fmt.Sprintf("cap=%d", cap), func(b *testing.B) {
							b.ReportAllocs()
							q := NewQueue[int](segSize, cap)
							var produced atomic.Int64
							done := make(chan struct{})
							var consumer sync.WaitGroup
							consumer.Add(1)
							go func() {
								defer consumer.Done()
								for {
									_, ok := q.Dequeue()
									if ok {
										continue
									}
									select {
									case <-done:
										return
									default:
										runtime.Gosched()
									}
								}
							}()
							var wg sync.WaitGroup
							wg.Add(workers)
							base := b.N / workers
							rem := b.N % workers
							b.ResetTimer()
							for i := 0; i < workers; i++ {
								n := base
								if i < rem {
									n++
								}
								go func(count int) {
									defer wg.Done()
									for j := 0; j < count; j++ {
										ok, _ := q.Enqueue(j)
										if ok {
											produced.Add(1)
										}
									}
								}(n)
							}
							wg.Wait()
							close(done)
							consumer.Wait()
							if produced.Load() == 0 {
								b.Fatal("no items enqueued")
							}
						})
					}
				})
			}
		})
	}
}

type capCounter struct {
	cap  int64
	size atomic.Int64
}

func (c *capCounter) acquireCAS() bool {
	for {
		old := c.size.Load()
		if old >= c.cap {
			return false
		}
		if c.size.CompareAndSwap(old, old+1) {
			return true
		}
	}
}

func (c *capCounter) acquireOptimistic() bool {
	n := c.size.Add(1)
	if n <= c.cap {
		return true
	}
	c.size.Add(-1)
	return false
}

func (c *capCounter) release() {
	c.size.Add(-1)
}

func BenchmarkCapPath(b *testing.B) {
	baseP := runtime.GOMAXPROCS(0)
	for _, workers := range []int{1, baseP, baseP * 4} {
		b.Run(fmt.Sprintf("p=%d", workers), func(b *testing.B) {
			for _, capVal := range []int64{64, 256, 1024, 4096} {
				b.Run(fmt.Sprintf("cap=%d/optimistic", capVal), func(b *testing.B) {
					b.ReportAllocs()
					var c capCounter
					c.cap = capVal
					var wg sync.WaitGroup
					wg.Add(workers)
					base := b.N / workers
					rem := b.N % workers
					b.ResetTimer()
					for i := 0; i < workers; i++ {
						n := base
						if i < rem {
							n++
						}
						go func(count int) {
							defer wg.Done()
							for j := 0; j < count; j++ {
								if c.acquireOptimistic() {
									c.release()
								}
							}
						}(n)
					}
					wg.Wait()
				})
				b.Run(fmt.Sprintf("cap=%d/cas", capVal), func(b *testing.B) {
					b.ReportAllocs()
					var c capCounter
					c.cap = capVal
					var wg sync.WaitGroup
					wg.Add(workers)
					base := b.N / workers
					rem := b.N % workers
					b.ResetTimer()
					for i := 0; i < workers; i++ {
						n := base
						if i < rem {
							n++
						}
						go func(count int) {
							defer wg.Done()
							for j := 0; j < count; j++ {
								if c.acquireCAS() {
									c.release()
								}
							}
						}(n)
					}
					wg.Wait()
				})
			}
		})
	}
}

func BenchmarkDequeueHotPath(b *testing.B) {
	for _, segSize := range []int{64, 256, 1024, 4096} {
		b.Run(fmt.Sprintf("seg=%d", segSize), func(b *testing.B) {
			b.ReportAllocs()
			q := NewQueue[int](segSize, 0)
			for i := 0; i < b.N; i++ {
				ok, _ := q.Enqueue(i)
				if !ok {
					b.Fatal("enqueue failed")
				}
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, ok := q.Dequeue()
				if !ok {
					b.Fatal("dequeue failed")
				}
			}
		})
	}
}
