package messageprotocol

import (
	utils "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

// EofMsg cierra el flujo de un cliente desde un emisor hacia un destino.
type EofMsg struct {
	// DataCount es la cantidad de mensajes de datos que el emisor envió a ese destino
	// para ese cliente. El receptor no cierra hasta haberlos procesado todos.
	DataCount uint64
}

func (eof *EofMsg) ToBytes() ([]byte, error) {
	return utils.SerializeUint64(eof.DataCount), nil
}

func EofMsgFromBytes(data []byte) (*EofMsg, error) {
	offset := 0
	count, err := utils.ReadUint64FromBytes(data, &offset)
	if err != nil {
		return nil, err
	}
	return &EofMsg{DataCount: count}, nil
}
