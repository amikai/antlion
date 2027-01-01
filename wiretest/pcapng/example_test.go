package pcapng_test

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/pcapng"
)

func Example() {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	var capture bytes.Buffer
	pw := pcapng.NewWriter(&capture)
	remove := vnet.AddObserver(pw)
	defer remove()

	ln := vnet.MustListen("tcp", "10.0.0.1:8080")
	cliHost := vnet.NewHost("10.0.0.2")
	cliConn, err := cliHost.Dial("tcp", "10.0.0.1:8080")
	if err != nil {
		panic(err)
	}
	srvConn, err := ln.Accept()
	if err != nil {
		panic(err)
	}
	_ = cliConn.Close()
	_ = srvConn.Close()

	if err := pw.Flush(); err != nil {
		panic(err)
	}
	shbMagic := binary.LittleEndian.Uint32(capture.Bytes()[:4])
	fmt.Printf("blocks>0=%v shb=0x%08x\n", pw.Count() > 0, shbMagic)
	// Output:
	// blocks>0=true shb=0x0a0d0d0a
}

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

func ExampleWithRawIP() {
	var capture bytes.Buffer
	pw := pcapng.NewWriter(&capture, pcapng.WithRawIP())

	// Complete IPv4 + UDP datagram (10.0.0.1:40000 -> 10.0.0.2:9000, payload "hello").
	rawIPv4 := []byte{
		0x45, 0x00, 0x00, 0x21, 0x00, 0x01, 0x00, 0x00, 0x40, 0x11,
		0x66, 0xc9, 10, 0, 0, 1, 10, 0, 0, 2,
		0x9c, 0x40, 0x23, 0x28, 0x00, 0x0d, 0xe8, 0x96,
		'h', 'e', 'l', 'l', 'o',
	}
	pw.OnEvent(wiretest.TraceEvent{
		Seq:  1,
		Kind: wiretest.TracePacketSent,
	}, rawIPv4)
	if err := pw.Flush(); err != nil {
		panic(err)
	}

	shbMagic := binary.LittleEndian.Uint32(capture.Bytes()[:4])
	fmt.Printf("packets=%d shb=0x%08x\n", pw.Count(), shbMagic)
	// Output:
	// packets=1 shb=0x0a0d0d0a
}
