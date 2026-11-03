package main

import (
	"fmt"
)

func main() {
	result, err := normalizeDomain("192.168.0.1")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(result)

}
