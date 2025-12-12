package producerconsumer

import (
	"fmt"
	"sync"
	"time"
)

var (
	layout = "2006-01-02 15:04:05.000"
)

func Hello() {
	fmt.Println("I am in Producer-Consumer")
}

type Task struct {
	ID   string
	Name string
}

func ProduceAndConsume() {
	numOfProducers := 6
	numOfConsumers := 3

	queue := make(chan Task, 10)

	var producerWG sync.WaitGroup

	for p := range numOfProducers {
		producerWG.Add(1)
		go producer(queue, fmt.Sprintf("Producer_%d", p), 3, &producerWG)
	}

	consumerDone := make([]chan bool, numOfConsumers)
	for c := range numOfConsumers {
		consumerDone[c] = make(chan bool)
		go consumer(queue, fmt.Sprintf("Consumer_%d", c), consumerDone[c])
	}

	producerWG.Wait()

	time.Sleep(3 * time.Second)

	for c := range numOfConsumers {
		consumerDone[c] <- true
	}

	fmt.Printf("All tasks processed. Queue size: %d\n", len(queue))
}

func producer(queue chan Task, producerID string, taskToGen int, wg *sync.WaitGroup) {
	defer func() {
		wg.Done()
		fmt.Printf("[%d] Producer: Status:Shutting Down, ProducerID:%s\n", time.Now().UnixNano(), producerID)
	}()

	for t := 0; t < taskToGen; t++ {
		task := Task{
			ID:   fmt.Sprintf("%s-%d", producerID, t),
			Name: fmt.Sprintf("Task from %s, index %d", producerID, t),
		}
		queuedBefore := len(queue)
		fmt.Printf(
			"[%d] [len=%d -> pending] Producer: Status:Preparing , ProducerID:%s, TaskID:%s\n",
			time.Now().UnixNano(), queuedBefore, producerID, task.ID,
		)
		queue <- task
		queuedAfter := len(queue)
		fmt.Printf(
			"[%d] [len=%d] Producer: Status:Produced , ProducerID:%s, TaskID:%s\n",
			time.Now().UnixNano(), queuedAfter, producerID, task.ID,
		)
	}
}

func consumer(queue chan Task, consumerID string, done chan bool) {
	for {
		select {
		case <-done:
			fmt.Printf("[%d] Consumer: Status:Shutting Down, ConsumerID:%s\n", time.Now().UnixNano(), consumerID)
			return
		case task := <-queue:
			start := time.Now().UnixNano()
			currLen := len(queue)
			fmt.Printf(
				"[%d] [len=%d] Consumer: Status:PickedUp   , ConsumerID:%s, TaskID:%s\n",
				start, currLen, consumerID, task.ID,
			)
			processTask(consumerID, task)
			end := time.Now().UnixNano()
			fmt.Printf(
				"[%d] [len=%d] Consumer: Status:Completed , ConsumerID:%s, TaskID:%s\n",
				end, len(queue), consumerID, task.ID,
			)
		}
	}
}

func processTask(consumerID string, task Task) {
	// Simulate processing time
}
