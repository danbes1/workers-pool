package main

import (
	"fmt"
	"time"
)

type Job struct {
	id   int
	data string
}

type Result struct {
	jobId  int
	output string
}

func main() {
	dispatcher := NewDispatcher(2, 5, 10)
	dispatcher.Start()

	fmt.Println("\r\n --- внезапная волна 1 ---")
	for i := 0; i <= 15; i++ {
		dispatcher.AddJob(Job{id: i, data: fmt.Sprintf("Тяжёлая задача %d", i)})
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(3 * time.Second)
	fmt.Println("\r\n --- Имитация тишины ---")
	time.Sleep(2 * time.Second)

	fmt.Println("\r\n --- внезапная волна 2 ---")
	for i := 0; i <= 30; i++ {
		dispatcher.AddJob(Job{id: i, data: fmt.Sprintf("Тяжёлая задача %d", i)})
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(2 * time.Second)
	dispatcher.Stop()
}
