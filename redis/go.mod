module github.com/luminyra/lock/redis

go 1.27

replace github.com/luminyra/lock => ../

require (
	github.com/luminyra/lock v0.0.0
	github.com/redis/go-redis/v9 v9.24.1
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)
