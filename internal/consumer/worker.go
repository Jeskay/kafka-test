package consumer

import (
	"log"
	"sync"
)

type LoggerPool struct {
	count int
}

func NewLoggerPool(loggerCount int) *LoggerPool{
	return &LoggerPool{loggerCount}
}

func (wp *LoggerPool) Run(messages <-chan string) {
	var wg sync.WaitGroup
	for i := range wp.count {
		wg.Add(1)
		go func(logId int) {
			for msg := range messages {
				log.Printf("Logger %d received: %s", logId, msg)
			}
			wg.Done()
		}(i)
	}
	wg.Wait()
}
