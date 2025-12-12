package main

import (
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"
)

type Pizza struct {
	Type     string
	isEdible bool
	err      error
}

type PizzaOrder struct {
	Type string
	Cost float32
}

func producerFunc(pizzaOrderChannel <-chan PizzaOrder, pizzaChannel chan<- Pizza, wg *sync.WaitGroup) {
	for pizzaOrder := range pizzaOrderChannel {
		pizza := Pizza{Type: pizzaOrder.Type, isEdible: true, err: nil}
		log.Println("sending pizza", pizza.Type)
		pizzaChannel <- pizza
	}
	close(pizzaChannel)
	wg.Done()
}

func consumerFunc(pizzaOrderChannel chan PizzaOrder, pizzaChannel <-chan Pizza, wg *sync.WaitGroup) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for i := 0; i < 10; i++ {
		pizzaOrderChannel <- PizzaOrder{Type: "Pepperoni", Cost: 10.0}
	}
	time.Sleep(10 * time.Second)

	log.Print("ready to consume")
	for {
		select {
		case pizza := <-pizzaChannel:
			if !pizza.isEdible {
				fmt.Println("I can't eat this pizza. Ordering a replacement.")
				pizzaOrderChannel <- PizzaOrder{Type: pizza.Type, Cost: 0.0}
			}
			if rand.Int()%3 == 0 {
				fmt.Println("I am not happy with this perfectly good pizza. Ordering a replacement.")
				pizzaOrderChannel <- PizzaOrder{Type: pizza.Type, Cost: 0.0}
			}
			fmt.Println("I'm eating a", pizza.Type, "pizza.")
		case _, open := <-pizzaOrderChannel:
			if !open {
				fmt.Println("They closed. I'm going home")
				wg.Done()
				return
			}
		case <-ticker.C:
			if rand.Int()%2 == 0 {
				fmt.Println("I'm hungry. Ordering another pizza.")
				pizzaOrderChannel <- PizzaOrder{Type: "cheese", Cost: 9.0}
			}
		}
	}
}

func cashRegister(startingBalance float32, pizzaOrderChannel chan PizzaOrder) {
	balance := startingBalance
	for order := range pizzaOrderChannel {
		balance += order.Cost
		fmt.Println("The balance in the cash register is now ", balance)
		if balance > 2000 {
			fmt.Println("The cash register is full. Closing shop for the day")
			close(pizzaOrderChannel)
		}
	}
}

func main() {
	pizzaChannel := make(chan Pizza, 10)
	pizzaOrderChannel := make(chan PizzaOrder, 10)
	wg := sync.WaitGroup{}

	wg.Add(2)
	go producerFunc(pizzaOrderChannel, pizzaChannel, &wg)
	go consumerFunc(pizzaOrderChannel, pizzaChannel, &wg)
	go cashRegister(1900.0, pizzaOrderChannel)

	wg.Wait()
	fmt.Println("All done!")
}
