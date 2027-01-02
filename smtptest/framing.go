package smtptest

import (
	"bufio"
	"errors"
	"io"
	"time"
)

const (
	maxCommandLine         = 512 // RFC 5321 §4.5.3.1.4, including CRLF
	sizeParamAllowance     = 26  // RFC 1870 §3
	authParamAllowance     = 500
	smtputf8ParamAllowance = 10    // RFC 6531 §3.4 (" SMTPUTF8")
	maxTextLine            = 1000  // RFC 5321 §4.5.3.1.6, including CRLF
	maxAuthLine            = 12288 // RFC 4954 §4 suggested limit
	defaultMaxSize         = 10 << 20
	maxRecipients          = 1000 // RFC 5321 §4.5.3.1.8 requires at least 100
	maxReadLine            = maxCommandLine + sizeParamAllowance + authParamAllowance + smtputf8ParamAllowance
	tlsQuitLinger          = time.Second
)

var (
	errLineTooLong = errors.New("smtptest: line too long")
	errBareNewline = errors.New("smtptest: bare CR or LF")
)

// consumed counts every byte read on every return path, including bytes
// discarded past limit and up through the byte that triggered a framing error.
func readLine(br *bufio.Reader, limit int) (line []byte, consumed int, err error) {
	prevCR := false
	for {
		if br.Buffered() == 0 {
			if _, err = br.Peek(1); err != nil {
				if errors.Is(err, io.EOF) && prevCR {
					return nil, consumed, errBareNewline
				}
				return nil, consumed, err
			}
		}
		chunk, peekErr := br.Peek(br.Buffered())
		if len(chunk) == 0 {
			if errors.Is(peekErr, io.EOF) && prevCR {
				return nil, consumed, errBareNewline
			}
			return nil, consumed, peekErr
		}
		for i, c := range chunk {
			if prevCR {
				n := i + 1
				consumed += n
				if c == '\n' {
					if consumed <= limit {
						line = append(line, chunk[:n]...)
					}
					_, _ = br.Discard(n)
					if consumed > limit {
						return nil, consumed, errLineTooLong
					}
					return line[:len(line)-2], consumed, nil
				}
				_, _ = br.Discard(n)
				return nil, consumed, errBareNewline
			}
			if c == '\n' {
				n := i + 1
				consumed += n
				_, _ = br.Discard(n)
				return nil, consumed, errBareNewline
			}
			prevCR = c == '\r'
		}
		n := len(chunk)
		consumed += n
		if consumed <= limit {
			line = append(line, chunk...)
		}
		_, _ = br.Discard(n)
	}
}
