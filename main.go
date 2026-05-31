package main

import (
	"fmt"
	"sync"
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

func worker(id int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobs {
		fmt.Printf("Воркер %d взяд задачу %d\r\n", id, job.id)

		time.Sleep(500 * time.Millisecond)

		results <- Result{
			jobId:  job.id,
			output: fmt.Sprintf("Результат задачи %d обработано воркером %d\r\n", job.id, id),
		}
	}
	fmt.Printf("Воркер завершил работу\r\n")
}

func main() {

	const (
		jobsCount    = 20
		workersCount = 3
	)

	var wg sync.WaitGroup

	jobs := make(chan Job, jobsCount)
	results := make(chan Result, jobsCount)

	for w := 1; w <= workersCount; w++ {
		wg.Add(1)
		go worker(w, jobs, results, &wg)
	}

	for j := 1; j <= jobsCount; j++ {
		jobs <- Job{
			id:   j,
			data: fmt.Sprintf("Данные-%d", j),
		}
	}

	close(jobs)

	go func() {
		wg.Wait()
		close(results)
	}()

	for res := range results {
		fmt.Println("Получен:", res.output)
	}

}
