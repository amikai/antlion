package pcapng_test

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/pcapng"
)

func ExampleNewWriter() {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	var capture bytes.Buffer
	pw := pcapng.NewWriter(&capture)
	remove := vnet.AddObserver(pw)
	defer remove()

	srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
	cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")
	if _, err := cli.WriteTo([]byte("hello"), srv.LocalAddr()); err != nil {
		panic(err)
	}
	if err := pw.Flush(); err != nil {
		panic(err)
	}

	shbMagic := binary.LittleEndian.Uint32(capture.Bytes()[:4])
	fmt.Printf("packets=%d shb=0x%08x\n", pw.Count(), shbMagic)
	// Output:
	// packets=2 shb=0x0a0d0d0a
}
