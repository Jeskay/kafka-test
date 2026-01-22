package producer

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
)

type GeneratorPool struct {
	count int
}

func NewGeneratorPool(generatorCount int) *GeneratorPool {
	return &GeneratorPool{generatorCount}
}

func (gp *GeneratorPool) Run(msgCount uint32, out chan<- string) {
	var wg sync.WaitGroup
	var count atomic.Uint32
	for i := range gp.count {
		wg.Add(1)
		go func(genID int, limit uint32) {
			for count.Load() < limit {
				out <- fmt.Sprintf("generator-%d-message-%d", genID, rand.Intn(1000))
				count.Add(1)
			}
			wg.Done()
		}(i, msgCount)
	}
	wg.Wait()
}
