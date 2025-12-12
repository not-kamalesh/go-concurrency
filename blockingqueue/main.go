package main

import (
	"fmt"
	producerconsumer "go-concurrency/blockingqueue/producerconsumer"
)

func main() {
	producerconsumer.Hello()

	fmt.Println("Calling ProduceAndConsume")
	producerconsumer.ProduceAndConsume()
	fmt.Println("Completed ProduceAndConsume")
}
