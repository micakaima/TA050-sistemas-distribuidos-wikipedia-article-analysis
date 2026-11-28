package messageprotocol

import (
	"errors"
	"net"
	"time"

	utils "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

const PACKET_UDP_LENGTH = 5 // mcode (1 byte) + senderID (4 bytes)

type PacketUDP struct {
	MsgCode  ExternalMsgCode
	SenderID uint32
}

func NewPacketUDP(senderID uint32, mcode ExternalMsgCode) PacketUDP {
	return PacketUDP{
		MsgCode:  mcode,
		SenderID: senderID,
	}
}

func (p *PacketUDP) ToBytes() []byte {
	result := []byte{byte(p.MsgCode)}
	result = append(result, utils.SerializeUint32(p.SenderID)...)
	return result
}

func PacketUDPFromBytes(data []byte) (PacketUDP, error) {
	offset := 0
	msgCode, err := utils.ReadByteFromBytes(data, &offset)
	if err != nil {
		return PacketUDP{}, err
	}
	senderId, err := utils.ReadUint32FromBytes(data, &offset)
	if err != nil {
		return PacketUDP{}, err
	}
	return PacketUDP{
		MsgCode:  ExternalMsgCode(msgCode),
		SenderID: senderId,
	}, nil
}

func SendPacketUDP(pkt PacketUDP, conn *net.UDPConn, targetAddr *net.UDPAddr) error {
	pktBytes := pkt.ToBytes()
	n, err := conn.WriteToUDP(pktBytes, targetAddr)
	if err != nil {
		return err
	}
	if n != len(pktBytes) {
		return errors.New("While sending UDP Packet")
	}
	return nil
}

func ReadUDPPacket(conn *net.UDPConn) (PacketUDP, *net.UDPAddr, error) {
	buf := make([]byte, PACKET_UDP_LENGTH)
	n, remoteAddr, err := conn.ReadFromUDP(buf)
	if err != nil {
		return PacketUDP{}, nil, err
	}
	buf = buf[:n]

	udpPacket, err := PacketUDPFromBytes(buf)
	if err != nil {
		return PacketUDP{}, nil, err
	}
	return udpPacket, remoteAddr, nil
}

func ReadUDPPacketWithDeadline(conn *net.UDPConn, timeout time.Duration) (PacketUDP, *net.UDPAddr, error) {
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return PacketUDP{}, nil, err
	}
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	return ReadUDPPacket(conn)
}
