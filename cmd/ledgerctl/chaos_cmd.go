package main

import (
	"fmt"
	"os"
)

func runChaosCommand(_ []string) int {
	fmt.Fprintln(os.Stderr, "chaos-bench: not implemented")
	return 1
}
