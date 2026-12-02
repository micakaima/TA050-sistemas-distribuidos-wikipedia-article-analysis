package messageprotocol

import (
	"io"

	safeio "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/safe_socket"
	utils "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

// Mensajes TCP entre los image_downloaders (replicas -> lider y lider -> replicas) para
// coordinar la pausa por rate limit de la API. Los instantes son Unix en milisegundos.

// Envia un RLHello (replica -> lider): handshake al conectarse. Lleva el ID de la replica
// y la pausa vigente que conoce (0 si no conoce ninguna).
func WriteRLHello(writer io.Writer, nodeID uint32, knownPauseUntilMs int64) error {
	result := []byte{byte(RLHello)}
	result = append(result, utils.SerializeUint32(nodeID)...)
	result = append(result, utils.SerializeInt64(knownPauseUntilMs)...)
	return safeio.SendAll(writer, result)
}

// Lee un RLHello (sin el codigo de mensaje).
func ReadRLHello(reader io.Reader) (nodeID uint32, knownPauseUntilMs int64, err error) {
	if nodeID, err = utils.ReadUint32(reader); err != nil {
		return 0, 0, err
	}
	if knownPauseUntilMs, err = utils.ReadInt64(reader); err != nil {
		return 0, 0, err
	}
	return nodeID, knownPauseUntilMs, nil
}

// Envia un RLReport (replica -> lider): la replica recibio un rate limit de la API con ese
// Retry-After. reportID es creciente por replica y el lider lo devuelve en el RLPause que
// responde, para que la replica sepa que la orden es posterior a su reporte.
func WriteRLReport(writer io.Writer, nodeID uint32, reportID uint64, retryAfterMs uint32) error {
	result := []byte{byte(RLReport)}
	result = append(result, utils.SerializeUint32(nodeID)...)
	result = append(result, utils.SerializeUint64(reportID)...)
	result = append(result, utils.SerializeUint32(retryAfterMs)...)
	return safeio.SendAll(writer, result)
}

// Lee un RLReport (sin el codigo de mensaje).
func ReadRLReport(reader io.Reader) (nodeID uint32, reportID uint64, retryAfterMs uint32, err error) {
	if nodeID, err = utils.ReadUint32(reader); err != nil {
		return 0, 0, 0, err
	}
	if reportID, err = utils.ReadUint64(reader); err != nil {
		return 0, 0, 0, err
	}
	if retryAfterMs, err = utils.ReadUint32(reader); err != nil {
		return 0, 0, 0, err
	}
	return nodeID, reportID, retryAfterMs, nil
}

// Envia un RLPause (lider -> replica): la pausa vigente. Se envia tras el handshake, al
// responder un reporte (con ackedReportID = ultimo reporte de esa replica ya procesado), al
// extenderse la pausa y de forma periodica como señal de que el lider esta vivo.
// ready indica que el lider ya termino de sincronizarse y las replicas pueden descargar
// respetando pauseUntilMs; mientras sea false (lider recien electo) las replicas no descargan.
func WriteRLPause(writer io.Writer, pauseUntilMs int64, ackedReportID uint64, ready bool) error {
	result := []byte{byte(RLPause)}
	result = append(result, utils.SerializeInt64(pauseUntilMs)...)
	result = append(result, utils.SerializeUint64(ackedReportID)...)
	result = append(result, utils.SerializeBool(ready)...)
	return safeio.SendAll(writer, result)
}

// Lee un RLPause (sin el codigo de mensaje).
func ReadRLPause(reader io.Reader) (pauseUntilMs int64, ackedReportID uint64, ready bool, err error) {
	if pauseUntilMs, err = utils.ReadInt64(reader); err != nil {
		return 0, 0, false, err
	}
	if ackedReportID, err = utils.ReadUint64(reader); err != nil {
		return 0, 0, false, err
	}
	readyByte, err := utils.ReadByte(reader)
	if err != nil {
		return 0, 0, false, err
	}
	return pauseUntilMs, ackedReportID, readyByte != 0, nil
}
