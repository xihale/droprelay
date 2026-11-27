package main

import (
	"encoding/binary"
	"net"
	"sync"
	"syscall"
	"time"
)

const (
	pktinfoTTL          = 600 // 秒：超时清理久未通信的对端映射
	pktinfoSweepGap     = 60  // 秒：最小清理间隔
	pktinfoSoftCap      = 2048
	pktinfoHardCap      = 8192
	pktinfoRefreshAfter = 60 // 秒：同路径未变时不升写锁
)

type udpKey struct {
	ip   [4]byte
	port uint16
}

type dstEntry struct {
	ip    [4]byte
	ifidx int
	seen  int64
}

// pktinfoPC：通配 UDP 上按请求目的地址回包。内核默认按出接口选源，
// 多宿主上打到 A 地址的 STUN 会被 B 地址回，浏览器按对端过滤直接丢。
type pktinfoPC struct {
	*net.UDPConn
	mu        sync.RWMutex
	dst       map[udpKey]dstEntry
	lastSweep int64
	oobPool   sync.Pool
}

func newPktinfoPC(uc *net.UDPConn) *pktinfoPC {
	return &pktinfoPC{
		UDPConn: uc,
		dst:     make(map[udpKey]dstEntry),
		oobPool: sync.Pool{New: func() any { b := make([]byte, 128); return &b }},
	}
}

func udpKeyOf(ua *net.UDPAddr) (udpKey, bool) {
	if ua == nil {
		return udpKey{}, false
	}
	ip4 := ua.IP.To4()
	if ip4 == nil || ua.Port < 0 || ua.Port > 65535 {
		return udpKey{}, false
	}
	var k udpKey
	copy(k.ip[:], ip4)
	k.port = uint16(ua.Port)
	return k, true
}

func pktinfoControl(_, _ string, c syscall.RawConn) error {
	var soErr error
	c.Control(func(fd uintptr) {
		soErr = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IP, syscall.IP_PKTINFO, 1)
	})
	return soErr
}

func (c *pktinfoPC) record(ua *net.UDPAddr, ip [4]byte, ifidx int, now int64) {
	k, ok := udpKeyOf(ua)
	if !ok {
		return
	}
	c.mu.RLock()
	e, hit := c.dst[k]
	c.mu.RUnlock()
	if hit && e.ip == ip && e.ifidx == ifidx && now-e.seen < pktinfoRefreshAfter {
		return
	}

	c.mu.Lock()
	c.dst[k] = dstEntry{ip: ip, ifidx: ifidx, seen: now}
	if (len(c.dst) > pktinfoSoftCap && now-c.lastSweep >= pktinfoSweepGap) || len(c.dst) > pktinfoHardCap {
		c.sweepLocked(now)
	}
	c.mu.Unlock()
}

func (c *pktinfoPC) sweepLocked(now int64) {
	c.lastSweep = now
	for k, e := range c.dst {
		if now-e.seen > pktinfoTTL {
			delete(c.dst, k)
		}
	}
	if len(c.dst) > pktinfoHardCap {
		for k := range c.dst {
			delete(c.dst, k)
			if len(c.dst) <= pktinfoSoftCap {
				break
			}
		}
	}
}

func (c *pktinfoPC) ReadFrom(b []byte) (int, net.Addr, error) {
	oobPtr := c.oobPool.Get().(*[]byte)
	oob := *oobPtr
	n, oobn, _, addr, err := c.UDPConn.ReadMsgUDP(b, oob)
	if err == nil && addr != nil {
		if ip, ifidx, ok := pktinfoDst4(oob[:oobn]); ok {
			c.record(addr, ip, ifidx, time.Now().Unix())
		}
	}
	c.oobPool.Put(oobPtr)
	if err != nil {
		return n, addr, err
	}
	return n, addr, nil
}

func (c *pktinfoPC) WriteTo(b []byte, addr net.Addr) (int, error) {
	ua, ok := addr.(*net.UDPAddr)
	if !ok {
		return c.UDPConn.WriteTo(b, addr)
	}
	k, kok := udpKeyOf(ua)
	if !kok {
		return c.UDPConn.WriteTo(b, ua)
	}
	c.mu.RLock()
	info, hit := c.dst[k]
	c.mu.RUnlock()
	if !hit {
		return c.UDPConn.WriteTo(b, ua)
	}
	var oob [28]byte
	writePktinfoOut(&oob, info.ip, info.ifidx)
	n, _, err := c.UDPConn.WriteMsgUDP(b, oob[:], ua)
	return n, err
}

func pktinfoDst4(oob []byte) ([4]byte, int, bool) {
	var ip [4]byte
	cmsgs, err := syscall.ParseSocketControlMessage(oob)
	if err != nil {
		return ip, 0, false
	}
	for _, cm := range cmsgs {
		if cm.Header.Level == syscall.SOL_IP && cm.Header.Type == syscall.IP_PKTINFO && len(cm.Data) >= 12 {
			ifidx := int(binary.NativeEndian.Uint32(cm.Data[0:4]))
			copy(ip[:], cm.Data[4:8])
			return ip, ifidx, true
		}
	}
	return ip, 0, false
}

// pktinfoDst 从控制信息解出请求的目的地址与本机接口序号（linux in_pktinfo：
// ifindex 4 字节本机序 + spec_dst 4 字节 + addr 4 字节）
func pktinfoDst(oob []byte) (net.IP, int) {
	ip, ifidx, ok := pktinfoDst4(oob)
	if !ok {
		return nil, 0
	}
	return net.IP(ip[:]), ifidx
}

func writePktinfoOut(oob *[28]byte, dst [4]byte, ifidx int) {
	binary.NativeEndian.PutUint64(oob[0:8], 28)
	binary.NativeEndian.PutUint32(oob[8:12], syscall.SOL_IP)
	binary.NativeEndian.PutUint32(oob[12:16], syscall.IP_PKTINFO)
	binary.NativeEndian.PutUint32(oob[16:20], uint32(ifidx))
	copy(oob[20:24], dst[:])
}

// pktinfoOut 组 IP_PKTINFO 控制信息（cmsghdr 16 字节 + in_pktinfo 12 字节），
// 让内核以 dst 为源地址发包
func pktinfoOut(dst net.IP, ifidx int) []byte {
	var oob [28]byte
	var ip4 [4]byte
	if d := dst.To4(); d != nil {
		copy(ip4[:], d)
	}
	writePktinfoOut(&oob, ip4, ifidx)
	return oob[:]
}
