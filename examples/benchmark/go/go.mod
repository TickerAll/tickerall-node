module tickerall-node-benchmark

go 1.26.0

require (
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1
	google.golang.org/grpc v1.85.1
	tickerall-node-quickstart v0.0.0
)

require (
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// The generated client is the Go quickstart's, checked in under ../../go/gen.
replace tickerall-node-quickstart => ../../go
