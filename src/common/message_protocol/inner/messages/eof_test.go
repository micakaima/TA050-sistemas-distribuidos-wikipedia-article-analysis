package messageprotocol

import "testing"

func TestEofMsgRoundtrip(t *testing.T) {
	data, err := (&EofMsg{DataCount: 1 << 40}).ToBytes()
	if err != nil {
		t.Fatal(err)
	}
	got, err := EofMsgFromBytes(data)
	if err != nil || got.DataCount != 1<<40 {
		t.Errorf("got %+v (err %v)", got, err)
	}
}
