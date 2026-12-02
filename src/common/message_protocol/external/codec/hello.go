package messageprotocol

import (
	"io"

	safeio "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/safe_socket"
	utils "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

// Envía un mensaje Hello. Recibe el ID del emisor.
func WriteHello(writer io.Writer, id int) error {
	result := []byte{byte(Hello)}
	result = append(result, utils.SerializeUint32(uint32(id))...)
	return safeio.SendAll(writer, result)
}

// Lee un mensaje Hello.
func ReadHello(reader io.Reader) (int, error) {
	id, err := utils.ReadUint32(reader)
	if err != nil {
		return 0, err
	}
	return int(id), nil
}
