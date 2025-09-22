//go:build !linux

package main

import "fmt"

func main() {
	fmt.Println("g2rtest demo requires Linux; please build/run on a Linux environment")
}
