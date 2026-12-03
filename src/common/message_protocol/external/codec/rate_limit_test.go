package messageprotocol

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func readCode(t *testing.T, buf *bytes.Buffer, expected ExternalMsgCode) {
	t.Helper()
	code, err := ReadMsgCode(buf)
	if err != nil || code != expected {
		t.Fatalf("codigo esperado %d, obtenido %d (err=%v)", expected, code, err)
	}
}

func TestRLHelloRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteRLHello(&buf, 3, 1_700_000_000_123); err != nil {
		t.Fatal(err)
	}
	readCode(t, &buf, RLHello)
	id, pause, err := ReadRLHello(&buf)
	if err != nil || id != 3 || pause != 1_700_000_000_123 {
		t.Fatalf("obtenido id=%d pause=%d err=%v", id, pause, err)
	}
}

func TestRLReportRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteRLReport(&buf, 1, 42, 30_000); err != nil {
		t.Fatal(err)
	}
	readCode(t, &buf, RLReport)
	id, reportID, retryAfter, err := ReadRLReport(&buf)
	if err != nil || id != 1 || reportID != 42 || retryAfter != 30_000 {
		t.Fatalf("obtenido id=%d report=%d retry=%d err=%v", id, reportID, retryAfter, err)
	}
}

func TestRLPauseRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	for _, ready := range []bool{true, false} {
		if err := WriteRLPause(&buf, 99, 7, ready); err != nil {
			t.Fatal(err)
		}
		readCode(t, &buf, RLPause)
		pause, acked, gotReady, err := ReadRLPause(&buf)
		if err != nil || pause != 99 || acked != 7 || gotReady != ready {
			t.Fatalf("obtenido pause=%d acked=%d ready=%v err=%v", pause, acked, gotReady, err)
		}
	}
}

func TestRLMessagesTruncated(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteRLPause(&buf, 99, 7, true); err != nil {
		t.Fatal(err)
	}
	full := buf.Bytes()
	for cut := 1; cut < len(full); cut++ {
		r := bytes.NewReader(full[1:cut]) // sin el codigo, truncado
		if _, _, _, err := ReadRLPause(r); !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
			t.Fatalf("corte en %d: se esperaba error de EOF, obtenido %v", cut, err)
		}
	}
}
