package main

import (
	"fmt"
	"sync"
	"time"
)

type Dispatcher struct {
	jobsChan            chan Job
	stopWorker          chan struct{}
	minWorkers          int
	maxWorkers          int
	currentWorkersCount int
	mu                  sync.Mutex
	wg                  sync.WaitGroup
}

func NewDispatcher(minW, maxW, queueSize int) *Dispatcher {
	return &Dispatcher{
		jobsChan:   make(chan Job, queueSize),
		stopWorker: make(chan struct{}),
		minWorkers: minW,
		maxWorkers: maxW,
	}
}

func (d *Dispatcher) Start() {
	d.mu.Lock()
	defer d.mu.Unlock()

	for i := 0; i < d.minWorkers; i++ {
		d.currentWorkersCount++
		d.wg.Add(1)
		go d.worker(d.currentWorkersCount)
	}
	fmt.Printf("Диспетчер запущен\r\n")

	go d.monitor()
}

func (d *Dispatcher) worker(id int) {
	defer d.wg.Done()

	fmt.Printf("[Воркер-%d] Начал свою смену\r\n", id)

	for {
		select {
		case job, ok := <-d.jobsChan:
			if !ok {
				fmt.Printf("[Воркер-%d] Завершаюсь. Задач нет.\r\n", id)
				return
			}
			fmt.Printf("[Воркер-%d] Взял задачу %d\r\n", id, job.id)
			time.Sleep(500 * time.Millisecond)
		case <-d.stopWorker:
			fmt.Printf("[Воркер-%d] Получил увольнение\r\n", id)
			return
		}

	}
}

func (d *Dispatcher) monitor() {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		d.mu.Lock()
		queueLen := len(d.jobsChan)
		queueCap := cap(d.jobsChan)
		fmt.Printf("Очередь: %d/%d\r\n", queueLen, queueCap)

		if queueLen > queueCap/2 && d.currentWorkersCount < d.maxWorkers {
			d.currentWorkersCount++
			d.wg.Add(1)
			go d.worker(d.currentWorkersCount)
			fmt.Printf("Поднялась нагрузка. Нанимаем воркера %d. Очередь: %d/%d\r\n", d.currentWorkersCount, queueLen, queueCap)
		}

		if queueLen == 0 && d.currentWorkersCount > d.minWorkers {
			fmt.Printf("Очередь пуста. Увольняем случайного свободного воркера. Всего воркеров: %d\r\n", d.currentWorkersCount)
			d.currentWorkersCount--
			d.stopWorker <- struct{}{}
		}
		d.mu.Unlock()
	}
}

func (d *Dispatcher) AddJob(job Job) {
	d.jobsChan <- job
}

func (d *Dispatcher) Stop() {
	fmt.Printf("\r\n[STOP] Инициирована остановка пула.\r\n")
	close(d.jobsChan)
	d.wg.Wait()
	fmt.Printf("\r\n[STOP] Пул чист, все воркеры остановлены.\r\n")

}
