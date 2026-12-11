package main

import (
	"context"
	"log"
	"os"

	"github.com/huangchengsir/pipewright/internal/runneragent"
)

// pipewright-agent is started by the controller over SSH. stdout is reserved
// for protocol frames; diagnostics must go to stderr.
func main() {
	if err := runneragent.Run(context.Background(), os.Stdin, os.Stdout); err != nil {
		log.New(os.Stderr, "pipewright-agent: ", 0).Println(err)
		os.Exit(1)
	}
}
