// A module of its own: tidwall/uhaha pulls in Raft, LevelDB, BoltDB, and WAL
// dependencies that the other upstream tests do not need.
module github.com/amikai/antlion/test/upstream/uhaha

go 1.27.5

replace github.com/amikai/antlion => ../../../

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/gomodule/redigo v1.9.3
	github.com/hashicorp/raft v1.8.0
	github.com/tidwall/uhaha v0.14.4
)

require (
	github.com/boltdb/bolt v1.3.1 // indirect
	github.com/fatih/color v1.19.0 // indirect
	github.com/golang/snappy v0.0.4 // indirect
	github.com/hashicorp/go-hclog v1.6.3 // indirect
	github.com/hashicorp/go-immutable-radix v1.3.1 // indirect
	github.com/hashicorp/go-metrics v0.7.0 // indirect
	github.com/hashicorp/go-msgpack/v2 v2.1.5 // indirect
	github.com/hashicorp/golang-lru v1.0.2 // indirect
	github.com/hashicorp/raft-boltdb/v2 v2.4.2 // indirect
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/mattn/go-colorable v0.1.15 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/syndtr/goleveldb v1.0.0 // indirect
	github.com/tidwall/btree v1.8.2 // indirect
	github.com/tidwall/gjson v1.22.2 // indirect
	github.com/tidwall/match v1.2.3 // indirect
	github.com/tidwall/pretty v1.4.0 // indirect
	github.com/tidwall/raft-leveldb v0.2.1 // indirect
	github.com/tidwall/redcon v1.6.5 // indirect
	github.com/tidwall/redlog/v2 v2.0.5 // indirect
	github.com/tidwall/rtime v0.2.0 // indirect
	github.com/tidwall/sjson v1.2.12 // indirect
	github.com/tidwall/tinylru v1.1.0 // indirect
	github.com/tidwall/wal v1.2.1 // indirect
	go.etcd.io/bbolt v1.4.1 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/term v0.0.0-20201113234701-d7a72108b828 // indirect
)
