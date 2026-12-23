// The quic-go packages the ios network extension links, the ones the sdk and
// connect import (the sdk's build/testdata/initbudget) and theirs, in a
// program that only runs their package inits.
// TestUrnetworkInitAllocationBudget builds it and reads its init trace.
package main

import (
	_ "github.com/urnetwork/quic-go/v2026"
	_ "github.com/urnetwork/quic-go/v2026/http3"
	_ "github.com/urnetwork/quic-go/v2026/qlog"
	_ "github.com/urnetwork/quic-go/v2026/qlogwriter"
)

func main() {}
