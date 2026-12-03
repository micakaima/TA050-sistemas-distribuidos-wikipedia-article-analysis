package messageprotocol

import (
	"io"

	safeio "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/safe_socket"
	utils "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

// Envía un mensaje Coordinator. Recibe el ID del nodo que se postula.
func WriteCoordinator(writer io.Writer, id uint32) error {
	result := []byte{byte(Coordinator)}
	result = append(result, utils.SerializeUint32(id)...)
	return safeio.SendAll(writer, result)
}

func ReadCoordinator(reader io.Reader) (uint32, error) {
	id, err := utils.ReadUint32(reader)
	if err != nil {
		return 0, err
	}
	return id, nil
}
