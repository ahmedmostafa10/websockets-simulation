import { useState, useRef } from "react";
import {
  Activity,
  Zap,
  Radio,
  Wifi,
  ArrowRight,
  ArrowLeft,
  Server,
  Monitor,
  Layers,
} from "lucide-react";

type MethodKey = "websocket" | "polling" | "longPolling" | "sse";

interface LogEntry {
  id: number;
  message: string;
  type: string;
  timestamp: string;
}

interface NetworkActivity {
  id: number;
  direction: "request" | "response";
  size: number;
  label: string;
  method: MethodKey;
  timestamp: number;
  packet?: { type: string; data: LayeredPacketData };
}

interface TcpLayer {
  sourcePort?: number;
  destPort?: number;
  seqNum?: number;
  ackNum?: number;
  flags?: string;
  windowSize?: number;
  headerSize?: number;
}

interface IpLayer {
  version?: number;
  sourceIP?: string;
  destIP?: string;
  protocol?: string;
  ttl?: number;
  headerSize?: number;
}

interface HttpLayer {
  method?: string;
  path?: string;
  version?: string;
  statusCode?: number;
  statusText?: string;
  headers?: Record<string, string>;
  body?: string;
  headerSize?: number | string;
}

interface WebSocketLayer {
  fin: number;
  rsv: string;
  opcode: string;
  mask: number;
  payloadLength: number;
  payload: string;
  frameHeader: string[];
  headerSize: number;
}

interface SseLayer {
  event: string;
  id: string;
  data: string;
  raw: string;
  size: number;
}

type PacketLayerMap = {
  tcp?: TcpLayer;
  ip?: IpLayer;
  http?: HttpLayer;
  websocket?: WebSocketLayer;
  sse?: SseLayer;
};

interface LayeredPacketData {
  totalSize: number;
  layers: PacketLayerMap;
}

interface CapturedPacket {
  id: number;
  type: string;
  direction: "request" | "response";
  method: MethodKey;
  data: LayeredPacketData;
  timestamp: string;
}

const RealtimeDemo = () => {
  const [activeMethod, setActiveMethod] = useState<MethodKey>("websocket");
  const [isRunning, setIsRunning] = useState(false);
  const [currentStep, setCurrentStep] = useState(0);
  const [connectionLog, setConnectionLog] = useState<LogEntry[]>([]);
  const [networkActivity, setNetworkActivity] = useState<NetworkActivity[]>([]);
  const [totalBytes, setTotalBytes] = useState<Record<MethodKey, number>>({
    websocket: 0,
    polling: 0,
    longPolling: 0,
    sse: 0,
  });
  const [packets, setPackets] = useState<CapturedPacket[]>([]);
  const [selectedPacket, setSelectedPacket] = useState<CapturedPacket | null>(
    null
  );

  const intervalRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const messageCountRef = useRef(0);
  const stepTimeoutRefs = useRef<ReturnType<typeof setTimeout>[]>([]);
  const pollCycleRef = useRef(0);
  const longPollingStateRef = useRef({
    pollNumber: 0,
    responseCount: 0,
    isTimeout: false,
    connectionClosed: false,
  });

  const methods = {
    websocket: {
      name: "WebSocket",
      icon: Zap,
      color: "bg-purple-500",
      handshake: {
        request: `GET /chat HTTP/1.1
Host: example.com
Upgrade: websocket
Connection: Upgrade
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==
Sec-WebSocket-Version: 13`,
        response: `HTTP/1.1 101 Switching Protocols
Upgrade: websocket
Connection: Upgrade
Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=`,
        requestSize: 180,
        responseSize: 129,
      },
      message: {
        frame: `Frame: [FIN=1, OPCODE=0x1 (text)]
Payload: {"type":"message","data":"Hello"}`,
        size: 45,
      },
      layered: {
        syn: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54321,
              destPort: 443,
              seqNum: 1000,
              ackNum: 0,
              flags: "SYN",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
          },
        },
        synAck: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54321,
              seqNum: 2000,
              ackNum: 1001,
              flags: "SYN, ACK",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
          },
        },
        ack: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54321,
              destPort: 443,
              seqNum: 1001,
              ackNum: 2001,
              flags: "ACK",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
          },
        },
        tlsClientHello: {
          totalSize: 512,
          layers: {
            tcp: {
              sourcePort: 54321,
              destPort: 443,
              seqNum: 1400,
              ackNum: 2001,
              flags: "PSH, ACK",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "ClientHello",
              headers: {
                SNI: "example.com",
                CipherSuites: "TLS_AES_128_GCM_SHA256, ...",
                ALPN: "http/1.1, h2",
              },
              body: "ClientHello + extensions (SNI, ALPN, key shares)",
              headerSize: 32,
            },
          },
        },
        tlsServerHello: {
          totalSize: 480,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54321,
              seqNum: 2001,
              ackNum: 1400,
              flags: "PSH, ACK",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "ServerHello",
              headers: {
                CipherSuite: "TLS_AES_128_GCM_SHA256",
                Certificate: "(chain)",
                ALPN: "http/1.1",
              },
              body: "ServerHello + certificate + Finished",
              headerSize: 32,
            },
          },
        },
        tlsServerFinished: {
          totalSize: 96,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54321,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "Finished (server)",
              headers: {
                ChangeCipherSpec: "1",
              },
              body: "Server Finished message (handshake complete)",
              headerSize: 36,
            },
          },
        },
        tlsClientFinished: {
          totalSize: 96,
          layers: {
            tcp: {
              sourcePort: 54321,
              destPort: 443,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "Finished (client)",
              headers: {
                ChangeCipherSpec: "1",
              },
              body: "Client Finished message (handshake complete)",
              headerSize: 36,
            },
          },
        },
        handshakeRequest: {
          totalSize: 220,
          layers: {
            tcp: {
              sourcePort: 54321,
              destPort: 443,
              seqNum: 1220,
              ackNum: 1349,
              flags: "PSH, ACK",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
            http: {
              method: "GET",
              path: "/chat",
              version: "HTTP/1.1",
              headers: {
                Host: "example.com",
                Upgrade: "websocket",
                Connection: "Upgrade",
                "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
                "Sec-WebSocket-Version": "13",
              },
              headerSize: 180,
            },
          },
        },
        handshakeResponse: {
          totalSize: 149,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54321,
              seqNum: 2001,
              ackNum: 1400,
              flags: "PSH, ACK",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
            http: {
              version: "HTTP/1.1",
              statusCode: 101,
              statusText: "Switching Protocols",
              headers: {
                Upgrade: "websocket",
                Connection: "Upgrade",
                "Sec-WebSocket-Accept": "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
              },
              headerSize: 109,
            },
          },
        },
        dataFrame: {
          totalSize: 74,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54321,
              seqNum: 2300,
              ackNum: 1400,
              flags: "PSH, ACK",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
            websocket: {
              fin: 1,
              rsv: "000",
              opcode: "0001 (Text)",
              mask: 0,
              payloadLength: 32,
              payload: '{"type":"message","data":"Hello"}',
              frameHeader: ["10000001", "00100000"],
              headerSize: 2,
            },
          },
        },
      },
      packets: [
        {
          title: "TCP SYN",
          description:
            "Client initiates the TLS/TCP socket to enable persistent frames on port 443.",
          bytes: 74,
          layer: "L2/L3/L4",
          direction: "client",
          sample: `Ethernet II, Src: 52:54:00:12:34:56
IP 10.0.0.5 → 203.0.113.10
TCP 51234 → 443 [SYN] Seq=0 Win=64240`,
        },
        {
          title: "TCP SYN-ACK",
          description:
            "Server acknowledges the session and advertises its receive window before TLS negotiation.",
          bytes: 74,
          layer: "L2/L3/L4",
          direction: "server",
          sample: `Ethernet II, Src: 00:25:90:ab:cd:ef
IP 203.0.113.10 → 10.0.0.5
TCP 443 → 51234 [SYN, ACK] Seq=0 Ack=1`,
        },
        {
          title: "HTTP Upgrade + Sec-WebSocket-Key",
          description:
            "Client sends HTTP headers requesting protocol upgrade and proving key ownership.",
          bytes: 180,
          layer: "L7 HTTP Upgrade",
          direction: "client",
          sample: `GET /chat HTTP/1.1
Host: example.com
Upgrade: websocket
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==`,
        },
        {
          title: "101 Switching Protocols",
          description:
            "Server confirms upgrade and returns the derived Sec-WebSocket-Accept signature.",
          bytes: 129,
          layer: "L7 HTTP Upgrade",
          direction: "server",
          sample: `HTTP/1.1 101 Switching Protocols
Connection: Upgrade
Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=`,
        },
        {
          title: "WebSocket Text Frame",
          description:
            "Masked payload becomes a compact 0x81 text frame with negligible overhead per message.",
          bytes: 45,
          layer: "L7 WebSocket Frame",
          direction: "server",
          sample: `0x81 0x2D 48 65 6C 6C 6F 21 ...
FIN=1 OPCODE=0x1 MASK=0 LEN=45`,
        },
      ],
      captures: [
        {
          id: "1",
          time: "0.000123",
          source: "10.0.0.5",
          destination: "203.0.113.10",
          protocol: "TCP",
          info: "51234 → 443 [SYN] Seq=0 Win=64240 Len=0 MSS=1460",
          size: 74,
          direction: "client",
          layerBreakdown: [
            {
              layer: "L2 Ethernet",
              bytes: 18,
              description: "MAC headers + FCS",
            },
            {
              layer: "L3 IPv4",
              bytes: 20,
              description: "IP header (no options)",
            },
            {
              layer: "L4 TCP",
              bytes: 20,
              description: "TCP header incl. SYN flags",
            },
            { layer: "Payload", bytes: 16, description: "Options (MSS, SACK)" },
          ],
        },
        {
          id: "2",
          time: "0.001921",
          source: "203.0.113.10",
          destination: "10.0.0.5",
          protocol: "WS",
          info: "Text FIN | Mask=0 | Payload=“Hello”",
          size: 45,
          direction: "server",
          layerBreakdown: [
            { layer: "L2 Ethernet", bytes: 18, description: "Frame header" },
            { layer: "L3 IPv4", bytes: 20, description: "IPv4 header" },
            { layer: "L4 TCP", bytes: 20, description: "TCP header" },
            {
              layer: "L7 WebSocket",
              bytes: 45,
              description: "Opcode 0x1 text frame payload",
            },
          ],
        },
      ],
      layerSummary: [
        {
          layer: "L2 Ethernet",
          bytes: 36,
          description: "Frame envelope + FCS",
        },
        {
          layer: "L3 IPv4",
          bytes: 40,
          description: "Routing + fragmentation control",
        },
        {
          layer: "L4 TCP",
          bytes: 60,
          description: "Handshake, ACK, flow control",
        },
        {
          layer: "L7 WebSocket",
          bytes: 225,
          description: "HTTP upgrade + framed payload",
        },
      ],
    },
    polling: {
      name: "HTTP Polling",
      icon: Radio,
      color: "bg-blue-500",
      request: `GET /api/messages?lastId=42 HTTP/1.1
Host: example.com
Accept: application/json
Cookie: session=xyz123
Connection: keep-alive`,
      response: `HTTP/1.1 200 OK
Content-Type: application/json
Content-Length: 45

{"messages": [], "hasNew": false}`,
      responseWithData: `HTTP/1.1 200 OK
Content-Type: application/json
Content-Length: 120

{"messages": [{"id": 1, "text": "New message"}, {"id": 2, "text": "Another update"}], "hasNew": true}`,
      requestSize: 145,
      responseSize: 112,
      emptyResponseSize: 85,
      layered: {
        syn: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54322,
              destPort: 443,
              flags: "SYN",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        synAck: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54322,
              flags: "SYN, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        ack: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54322,
              destPort: 443,
              flags: "ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        tlsClientHello: {
          totalSize: 256,
          layers: {
            tcp: {
              sourcePort: 54322,
              destPort: 443,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "ClientHello",
              headers: { SNI: "example.com", ALPN: "http/1.1" },
              body: "ClientHello for short-lived poll",
              headerSize: 36,
            },
          },
        },
        tlsServerHello: {
          totalSize: 240,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54322,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "ServerHello",
              headers: { CipherSuite: "TLS_AES_128_GCM_SHA256" },
              body: "ServerHello + certificate",
              headerSize: 32,
            },
          },
        },
        tlsServerFinished: {
          totalSize: 96,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54322,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "Finished (server)",
              headers: { ChangeCipherSpec: "1" },
              body: "Server Finished",
              headerSize: 36,
            },
          },
        },
        tlsClientFinished: {
          totalSize: 96,
          layers: {
            tcp: {
              sourcePort: 54322,
              destPort: 443,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "Finished (client)",
              headers: { ChangeCipherSpec: "1" },
              body: "Client Finished",
              headerSize: 36,
            },
          },
        },
        request: {
          totalSize: 225,
          layers: {
            tcp: {
              sourcePort: 54322,
              destPort: 443,
              seqNum: 2000,
              ackNum: 0,
              flags: "SYN",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
            http: {
              method: "GET",
              path: "/api/messages?lastId=42",
              version: "HTTP/1.1",
              headers: {
                Host: "example.com",
                Accept: "application/json",
                Cookie: "session=xyz123",
                Connection: "keep-alive",
                "User-Agent": "Mozilla/5.0",
              },
              headerSize: 185,
            },
          },
        },
        response: {
          totalSize: 177,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54322,
              seqNum: 3000,
              ackNum: 2225,
              flags: "PSH, ACK",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
            http: {
              version: "HTTP/1.1",
              statusCode: 200,
              statusText: "OK",
              headers: {
                "Content-Type": "application/json",
                "Content-Length": "45",
                Connection: "keep-alive",
              },
              body: '{"messages":[],"hasNew":false}',
              headerSize: 92,
            },
          },
        },
        responseWithData: {
          totalSize: 252,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54322,
              seqNum: 3000,
              ackNum: 2225,
              flags: "PSH, ACK",
              windowSize: 65535,
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              ttl: 64,
              headerSize: 20,
            },
            http: {
              version: "HTTP/1.1",
              statusCode: 200,
              statusText: "OK",
              headers: {
                "Content-Type": "application/json",
                "Content-Length": "120",
                Connection: "keep-alive",
              },
              body: '{"messages":[{"id":1,"text":"New message"},{"id":2,"text":"Another update"}],"hasNew":true}',
              headerSize: 92,
            },
          },
        },
        fin: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54322,
              destPort: 443,
              flags: "FIN, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        finAck: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54322,
              flags: "ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        finServer: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54322,
              flags: "FIN, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        finAckClient: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54322,
              destPort: 443,
              flags: "ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
      },
      packets: [
        {
          title: "TCP Handshake (per poll)",
          description:
            "Because each poll is short-lived, the 3-way handshake repeats frequently.",
          bytes: 180,
          layer: "L3/L4",
          direction: "client",
          sample: `SYN → SYN/ACK → ACK
Src Port: 53210  Dst: 443`,
        },
        {
          title: "HTTP GET poll",
          description:
            "Client transmits headers plus query string identifying last message ID.",
          bytes: 145,
          layer: "L7 HTTP",
          direction: "client",
          sample: `GET /api/messages?lastId=42 HTTP/1.1
Accept: application/json
Cookie: session=xyz123`,
        },
        {
          title: "HTTP 200 OK (empty)",
          description:
            "Most responses are empty JSON payloads, still incurring header cost.",
          bytes: 85,
          layer: "L7 HTTP",
          direction: "server",
          sample: `HTTP/1.1 200 OK
Content-Length: 2

[]`,
        },
        {
          title: "FIN / ACK teardown",
          description:
            "TCP connection closes after the response, forcing the next poll to start over.",
          bytes: 68,
          layer: "L4 TCP",
          direction: "client",
          sample: `TCP 53210 → 443 [FIN, ACK]
TCP 443 → 53210 [FIN, ACK]`,
        },
      ],
      captures: [
        {
          id: "1",
          time: "3.000201",
          source: "10.0.0.5",
          destination: "203.0.113.10",
          protocol: "HTTP",
          info: "GET /api/messages?lastId=42 HTTP/1.1",
          size: 145,
          direction: "client",
          layerBreakdown: [
            { layer: "L2 Ethernet", bytes: 18, description: "Frame header" },
            { layer: "L3 IPv4", bytes: 20, description: "IPv4 header" },
            { layer: "L4 TCP", bytes: 20, description: "TCP header" },
            {
              layer: "L7 HTTP",
              bytes: 145,
              description: "Headers + request line",
            },
          ],
        },
        {
          id: "2",
          time: "3.001103",
          source: "203.0.113.10",
          destination: "10.0.0.5",
          protocol: "HTTP",
          info: "200 OK (empty body)",
          size: 85,
          direction: "server",
          layerBreakdown: [
            { layer: "L2 Ethernet", bytes: 18, description: "Frame header" },
            { layer: "L3 IPv4", bytes: 20, description: "IPv4 header" },
            { layer: "L4 TCP", bytes: 20, description: "TCP header" },
            {
              layer: "L7 HTTP",
              bytes: 85,
              description: "Headers + empty JSON array",
            },
          ],
        },
      ],
      layerSummary: [
        { layer: "L2 Ethernet", bytes: 36, description: "Per-request framing" },
        {
          layer: "L3 IPv4",
          bytes: 40,
          description: "Stateless routing per poll",
        },
        {
          layer: "L4 TCP",
          bytes: 80,
          description: "Frequent handshakes + FIN",
        },
        {
          layer: "L7 HTTP",
          bytes: 230,
          description: "Headers dominate due to empty payloads",
        },
      ],
    },
    longPolling: {
      name: "Long Polling",
      icon: Activity,
      color: "bg-green-500",
      request: `GET /api/poll?timeout=30 HTTP/1.1
Host: example.com
Accept: application/json
Cookie: session=xyz123
Connection: keep-alive`,
      response: `HTTP/1.1 200 OK
Content-Type: application/json
Content-Length: 52

{"type":"message","data":"New update available"}`,
      requestSize: 145,
      responseSize: 128,
      holdTime: "~30s",
      layered: {
        syn: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54324,
              destPort: 443,
              flags: "SYN",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        synAck: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54324,
              flags: "SYN, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        ack: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54324,
              destPort: 443,
              flags: "ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        tlsClientHello: {
          totalSize: 256,
          layers: {
            tcp: {
              sourcePort: 54324,
              destPort: 443,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "ClientHello",
              headers: { SNI: "example.com" },
              body: "ClientHello for long-held socket",
              headerSize: 36,
            },
          },
        },
        tlsServerHello: {
          totalSize: 240,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54324,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "ServerHello",
              headers: { CipherSuite: "TLS_AES_128_GCM_SHA256" },
              body: "ServerHello + certificate",
              headerSize: 32,
            },
          },
        },
        tlsServerFinished: {
          totalSize: 96,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54324,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "Finished (server)",
              headers: { ChangeCipherSpec: "1" },
              body: "Server Finished",
              headerSize: 36,
            },
          },
        },
        tlsClientFinished: {
          totalSize: 96,
          layers: {
            tcp: {
              sourcePort: 54324,
              destPort: 443,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "Finished (client)",
              headers: { ChangeCipherSpec: "1" },
              body: "Client Finished",
              headerSize: 36,
            },
          },
        },
        request: {
          totalSize: 225,
          layers: {
            tcp: {
              sourcePort: 54324,
              destPort: 443,
              seqNum: 3200,
              ackNum: 0,
              flags: "SYN",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              method: "GET",
              path: "/api/poll?timeout=30",
              version: "HTTP/1.1",
              headers: {
                Host: "example.com",
                Accept: "application/json",
                Cookie: "session=xyz123",
                Connection: "keep-alive",
              },
              headerSize: 185,
            },
          },
        },
        response: {
          totalSize: 228,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54324,
              seqNum: 4200,
              ackNum: 3300,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "HTTP/1.1",
              statusCode: 200,
              statusText: "OK",
              headers: {
                "Content-Type": "application/json",
                "Content-Length": "52",
              },
              body: '{"type":"message","data":"New update available"}',
              headerSize: 136,
            },
          },
        },
      },
      packets: [
        {
          title: "HTTP GET long poll",
          description:
            "Client issues a blocking request with a long timeout parameter.",
          bytes: 145,
          layer: "L7 HTTP",
          direction: "client",
          sample: `GET /api/poll?timeout=30 HTTP/1.1
Connection: keep-alive
Cookie: session=xyz123`,
        },
        {
          title: "Server hold (ACK + window updates)",
          description:
            "Server keeps the TCP stream open, periodically ACKing keep-alive probes.",
          bytes: 54,
          layer: "L4 TCP",
          direction: "server",
          sample: `TCP 443 → 53321 [ACK]
No payload, updates window=501`,
        },
        {
          title: "HTTP 200 with payload",
          description:
            "When data arrives, the server responds once with the JSON body.",
          bytes: 128,
          layer: "L7 HTTP",
          direction: "server",
          sample: `HTTP/1.1 200 OK
Content-Length: 52

{"type":"message","data":"New update available"}`,
        },
        {
          title: "Immediate re-connect",
          description:
            "Client completes ACK/FIN, then submits another long poll to maintain coverage.",
          bytes: 210,
          layer: "L3/L4 + L7",
          direction: "client",
          sample: `ACK → FIN → SYN
GET /api/poll?timeout=30 ...`,
        },
      ],
      captures: [
        {
          id: "1",
          time: "6.000045",
          source: "10.0.0.5",
          destination: "203.0.113.10",
          protocol: "HTTP",
          info: "GET /api/poll?timeout=30",
          size: 145,
          direction: "client",
          layerBreakdown: [
            { layer: "L2 Ethernet", bytes: 18, description: "Frame header" },
            { layer: "L3 IPv4", bytes: 20, description: "IPv4 header" },
            { layer: "L4 TCP", bytes: 20, description: "TCP header" },
            {
              layer: "L7 HTTP",
              bytes: 145,
              description: "Blocking request headers",
            },
          ],
        },
        {
          id: "2",
          time: "36.241998",
          source: "203.0.113.10",
          destination: "10.0.0.5",
          protocol: "HTTP",
          info: '200 OK {"type":"message"...}',
          size: 128,
          direction: "server",
          layerBreakdown: [
            { layer: "L2 Ethernet", bytes: 18, description: "Frame header" },
            { layer: "L3 IPv4", bytes: 20, description: "IPv4 header" },
            { layer: "L4 TCP", bytes: 20, description: "TCP header" },
            {
              layer: "L7 HTTP",
              bytes: 128,
              description: "JSON payload arrives after hold",
            },
          ],
        },
      ],
      layerSummary: [
        {
          layer: "L2 Ethernet",
          bytes: 36,
          description: "Minimal due to persistent socket",
        },
        {
          layer: "L3 IPv4",
          bytes: 40,
          description: "Steady keep-alive traffic",
        },
        {
          layer: "L4 TCP",
          bytes: 65,
          description: "ACK + window updates during hold",
        },
        {
          layer: "L7 HTTP",
          bytes: 256,
          description: "One request + one response with payload",
        },
      ],
    },
    sse: {
      name: "Server-Sent Events",
      icon: Wifi,
      color: "bg-orange-500",
      request: `GET /events HTTP/1.1
Host: example.com
Accept: text/event-stream
Cache-Control: no-cache
Connection: keep-alive`,
      event: `event: message
id: 123
data: {"type":"update","value":42}

`,
      requestSize: 135,
      eventSize: 58,
      layered: {
        syn: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54323,
              destPort: 443,
              flags: "SYN",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        synAck: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54323,
              flags: "SYN, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        ack: {
          totalSize: 54,
          layers: {
            tcp: {
              sourcePort: 54323,
              destPort: 443,
              flags: "ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
          },
        },
        tlsClientHello: {
          totalSize: 256,
          layers: {
            tcp: {
              sourcePort: 54323,
              destPort: 443,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "ClientHello",
              headers: { SNI: "example.com" },
              body: "ClientHello for streaming",
              headerSize: 36,
            },
          },
        },
        tlsServerHello: {
          totalSize: 240,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54323,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "ServerHello",
              headers: { CipherSuite: "TLS_AES_128_GCM_SHA256" },
              body: "ServerHello + certificate",
              headerSize: 32,
            },
          },
        },
        tlsServerFinished: {
          totalSize: 96,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54323,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "Finished (server)",
              headers: { ChangeCipherSpec: "1" },
              body: "Server Finished",
              headerSize: 36,
            },
          },
        },
        tlsClientFinished: {
          totalSize: 96,
          layers: {
            tcp: {
              sourcePort: 54323,
              destPort: 443,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "TLS 1.3",
              statusText: "Finished (client)",
              headers: { ChangeCipherSpec: "1" },
              body: "Client Finished",
              headerSize: 36,
            },
          },
        },
        connect: {
          totalSize: 175,
          layers: {
            tcp: {
              sourcePort: 54323,
              destPort: 443,
              seqNum: 4000,
              ackNum: 0,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "192.168.1.100",
              destIP: "93.184.216.34",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              method: "GET",
              path: "/events",
              version: "HTTP/1.1",
              headers: {
                Accept: "text/event-stream",
                "Cache-Control": "no-cache",
              },
              headerSize: 135,
            },
          },
        },
        streamOpen: {
          totalSize: 140,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54323,
              seqNum: 5000,
              ackNum: 4100,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            http: {
              version: "HTTP/1.1",
              statusCode: 200,
              statusText: "OK",
              headers: {
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
              },
              headerSize: 100,
            },
          },
        },
        event: {
          totalSize: 98,
          layers: {
            tcp: {
              sourcePort: 443,
              destPort: 54323,
              seqNum: 5200,
              ackNum: 4300,
              flags: "PSH, ACK",
              headerSize: 20,
            },
            ip: {
              version: 4,
              sourceIP: "93.184.216.34",
              destIP: "192.168.1.100",
              protocol: "TCP",
              headerSize: 20,
            },
            sse: {
              event: "message",
              id: "123",
              data: '{"type":"update","value":42}',
              raw: 'event: message\nid: 123\ndata: {"type":"update","value":42}\n\n',
              size: 58,
            },
          },
        },
      },
      packets: [
        {
          title: "HTTP GET /events",
          description:
            "Client negotiates a streaming response using text/event-stream.",
          bytes: 135,
          layer: "L7 HTTP",
          direction: "client",
          sample: `GET /events HTTP/1.1
Accept: text/event-stream
Cache-Control: no-cache`,
        },
        {
          title: "HTTP 200 OK (stream)",
          description:
            "Server replies once, leaves the socket open, and disables buffering.",
          bytes: 90,
          layer: "L7 HTTP",
          direction: "server",
          sample: `HTTP/1.1 200 OK
Content-Type: text/event-stream
Transfer-Encoding: chunked`,
        },
        {
          title: "SSE event chunk",
          description:
            "Each event is a UTF-8 line-delimited frame with id/data fields.",
          bytes: 58,
          layer: "L7 SSE Frame",
          direction: "server",
          sample: `event: message
id: 123
data: {"type":"update","value":42}`,
        },
        {
          title: "Heartbeat comment",
          description:
            'Server can emit ":" comments to keep intermediaries from timing out the stream.',
          bytes: 16,
          layer: "L7 SSE Keepalive",
          direction: "server",
          sample: `: keep-alive

`,
        },
      ],
      captures: [
        {
          id: "1",
          time: "9.000512",
          source: "10.0.0.5",
          destination: "203.0.113.10",
          protocol: "HTTP",
          info: "GET /events HTTP/1.1",
          size: 135,
          direction: "client",
          layerBreakdown: [
            { layer: "L2 Ethernet", bytes: 18, description: "Frame header" },
            { layer: "L3 IPv4", bytes: 20, description: "IPv4 header" },
            { layer: "L4 TCP", bytes: 20, description: "TCP header" },
            {
              layer: "L7 HTTP",
              bytes: 135,
              description: "Streaming request headers",
            },
          ],
        },
        {
          id: "2",
          time: "10.205884",
          source: "203.0.113.10",
          destination: "10.0.0.5",
          protocol: "SSE",
          info: "event: message / id:123",
          size: 58,
          direction: "server",
          layerBreakdown: [
            { layer: "L2 Ethernet", bytes: 18, description: "Frame header" },
            { layer: "L3 IPv4", bytes: 20, description: "IPv4 header" },
            { layer: "L4 TCP", bytes: 20, description: "TCP header" },
            { layer: "L7 SSE", bytes: 58, description: "UTF-8 event payload" },
          ],
        },
      ],
      layerSummary: [
        { layer: "L2 Ethernet", bytes: 36, description: "Shared per frame" },
        {
          layer: "L3 IPv4",
          bytes: 40,
          description: "Stable due to persistent stream",
        },
        {
          layer: "L4 TCP",
          bytes: 50,
          description: "Few control frames after setup",
        },
        {
          layer: "L7 SSE",
          bytes: 193,
          description: "Request headers + streaming events",
        },
      ],
    },
  };

  const addLog = (message: string, type = "info") => {
    const log: LogEntry = {
      id: Date.now() + Math.random(),
      message,
      type,
      timestamp: new Date().toLocaleTimeString(),
    };
    setConnectionLog((prev) => [log, ...prev].slice(0, 15));
  };

  const activityQueueRef = useRef<NetworkActivity[]>([]);
  const isAnimatingRef = useRef(false);

  const processQueue = () => {
    if (isAnimatingRef.current) return;
    const next = activityQueueRef.current.shift();
    if (!next) return;
    isAnimatingRef.current = true;

    // Log when the activity actually starts animating (synchronized)
    addLog(
      `[${next.method}] ${next.direction === "request" ? "→" : "←"} ${
        next.label
      } (${next.size} bytes)`,
      next.direction === "request" ? "request" : "response"
    );

    setNetworkActivity((prev) => [...prev, next]);

    // Create synchronized packet capture when animation starts
    if (next.packet) {
      createPacket(
        next.packet.type,
        next.direction,
        next.method,
        next.packet.data
      );
    }

    setTotalBytes((prev) => ({
      ...prev,
      [next.method]: prev[next.method] + next.size,
    }));

    setTimeout(() => {
      setNetworkActivity((prev) => prev.filter((a) => a.id !== next.id));
      // Log when the activity completes (synchronized)
      addLog(
        `[${next.method}] ${next.label} delivered`,
        next.direction === "response" ? "success" : "info"
      );
      isAnimatingRef.current = false;
      processQueue();
    }, 2000);
  };

  const enqueueNetworkActivity = (
    direction: "request" | "response",
    size: number,
    label: string,
    method: MethodKey,
    packet?: { type: string; data: LayeredPacketData }
  ) => {
    const activity: NetworkActivity = {
      id: Date.now() + Math.random(),
      direction,
      size,
      label,
      method,
      timestamp: Date.now(),
      packet,
    };
    activityQueueRef.current.push(activity);
    processQueue();
  };

  const createPacket = (
    type: string,
    direction: "request" | "response",
    method: MethodKey,
    data: LayeredPacketData
  ) => {
    const packet: CapturedPacket = {
      id: Date.now() + Math.random(),
      type,
      direction,
      method,
      data,
      timestamp: new Date().toLocaleTimeString(),
    };
    setPackets((prev) => [packet, ...prev].slice(0, 20));
    setSelectedPacket((prev) => prev ?? packet);
    return packet;
  };

  // @ts-ignore - Reserved for future automatic simulation mode
  const _simulateWebSocket = () => {
    if (messageCountRef.current === 0) {
      addLog("Starting TCP 3-way handshake...", "handshake");
      enqueueNetworkActivity("request", 54, "TCP SYN", "websocket", {
        type: "TCP SYN",
        data: methods.websocket.layered.syn,
      });

      setTimeout(() => {
        enqueueNetworkActivity("response", 54, "TCP SYN-ACK", "websocket", {
          type: "TCP SYN-ACK",
          data: methods.websocket.layered.synAck,
        });
      }, 120);

      setTimeout(() => {
        enqueueNetworkActivity("request", 54, "TCP ACK", "websocket", {
          type: "TCP ACK",
          data: methods.websocket.layered.ack,
        });
        addLog("TCP session established", "success");
      }, 200);

      // TLS handshake
      setTimeout(() => {
        addLog("TLS ClientHello", "request");
        enqueueNetworkActivity(
          "request",
          methods.websocket.layered.tlsClientHello.totalSize,
          "TLS ClientHello",
          "websocket",
          {
            type: "TLS ClientHello",
            data: methods.websocket.layered.tlsClientHello,
          }
        );
      }, 320);

      setTimeout(() => {
        addLog("TLS ServerHello + Certificate", "success");
        enqueueNetworkActivity(
          "response",
          methods.websocket.layered.tlsServerHello.totalSize,
          "TLS ServerHello",
          "websocket",
          {
            type: "TLS ServerHello",
            data: methods.websocket.layered.tlsServerHello,
          }
        );
      }, 520);

      setTimeout(() => {
        addLog("TLS Finished (server)", "success");
        enqueueNetworkActivity(
          "response",
          methods.websocket.layered.tlsServerFinished.totalSize,
          "TLS Finished (server)",
          "websocket",
          {
            type: "TLS Finished (server)",
            data: methods.websocket.layered.tlsServerFinished,
          }
        );
      }, 600);

      setTimeout(() => {
        addLog("TLS Finished (client)", "request");
        enqueueNetworkActivity(
          "request",
          methods.websocket.layered.tlsClientFinished.totalSize,
          "TLS Finished (client)",
          "websocket",
          {
            type: "TLS Finished (client)",
            data: methods.websocket.layered.tlsClientFinished,
          }
        );
      }, 660);

      // HTTP Upgrade
      setTimeout(() => {
        addLog("HTTP Upgrade request (GET /chat)", "request");
        enqueueNetworkActivity(
          "request",
          methods.websocket.handshake.requestSize,
          "HTTP Upgrade",
          "websocket",
          {
            type: "WS Handshake Request",
            data: methods.websocket.layered.handshakeRequest,
          }
        );
      }, 700);

      setTimeout(() => {
        addLog("HTTP/1.1 101 Switching Protocols", "success");
        enqueueNetworkActivity(
          "response",
          methods.websocket.handshake.responseSize,
          "101 Switching Protocols",
          "websocket",
          {
            type: "WS Handshake Response",
            data: methods.websocket.layered.handshakeResponse,
          }
        );
        addLog("✓ WebSocket connection established (persistent)", "success");
      }, 880);
    }

    setTimeout(() => {
      messageCountRef.current++;
      const n = messageCountRef.current;

      enqueueNetworkActivity(
        "request",
        methods.websocket.message.size,
        `Frame ${n} (client)`,
        "websocket",
        {
          type: `WS Data Frame #${n} (client)`,
          data: methods.websocket.layered.dataFrame,
        }
      );
      addLog(
        `Sent data frame (${methods.websocket.message.size} bytes)`,
        "request"
      );

      setTimeout(() => {
        enqueueNetworkActivity(
          "response",
          methods.websocket.message.size,
          `Frame ${n} (server)`,
          "websocket",
          {
            type: `WS Data Frame #${n} (server)`,
            data: methods.websocket.layered.dataFrame,
          }
        );
        addLog(
          `Received data frame (${methods.websocket.message.size} bytes)`,
          "data"
        );
      }, 150);
    }, 1200);
  };

  // @ts-ignore - Reserved for future automatic simulation mode
  const _simulatePolling = () => {
    messageCountRef.current++;
    
    // Multiple complete polling cycles
    // Each cycle: TCP handshake → TLS → Request → Response → FIN sequence
    const pollCycles = [
      { hasData: false }, // Cycle 1: empty response
      { hasData: true },  // Cycle 2: full response
      { hasData: false }, // Cycle 3: empty response
    ];
    
    const CYCLE_DELAY = 2500; // Delay between cycles
    
    pollCycles.forEach((cycle, cycleIndex) => {
      const cycleNumber = cycleIndex + 1;
      const baseDelay = cycleIndex * CYCLE_DELAY;
      
      // TCP 3-way handshake
      setTimeout(() => {
        addLog(`[Cycle ${cycleNumber}] TCP handshake for poll`, "handshake");
        enqueueNetworkActivity(
          "request",
          methods.polling.layered.syn.totalSize,
          "TCP SYN",
          "polling",
          { type: "TCP SYN", data: methods.polling.layered.syn }
        );
      }, baseDelay);
      
      setTimeout(() => {
        enqueueNetworkActivity(
          "response",
          methods.polling.layered.synAck.totalSize,
          "TCP SYN-ACK",
          "polling",
          { type: "TCP SYN-ACK", data: methods.polling.layered.synAck }
        );
      }, baseDelay + 120);
      
      setTimeout(() => {
        enqueueNetworkActivity(
          "request",
          methods.polling.layered.ack.totalSize,
          "TCP ACK",
          "polling",
          { type: "TCP ACK", data: methods.polling.layered.ack }
        );
        addLog("TCP session established", "success");
      }, baseDelay + 200);
      
      // TLS handshake
      setTimeout(() => {
        addLog("TLS ClientHello (poll)", "request");
        enqueueNetworkActivity(
          "request",
          methods.polling.layered.tlsClientHello.totalSize,
          "TLS ClientHello",
          "polling",
          {
            type: "TLS ClientHello",
            data: methods.polling.layered.tlsClientHello,
          }
        );
      }, baseDelay + 320);
      
      setTimeout(() => {
        addLog("TLS ServerHello (poll)", "success");
        enqueueNetworkActivity(
          "response",
          methods.polling.layered.tlsServerHello.totalSize,
          "TLS ServerHello",
          "polling",
          {
            type: "TLS ServerHello",
            data: methods.polling.layered.tlsServerHello,
          }
        );
      }, baseDelay + 480);
      
      setTimeout(() => {
        addLog("TLS Finished (server)", "success");
        enqueueNetworkActivity(
          "response",
          methods.polling.layered.tlsServerFinished.totalSize,
          "TLS Finished (server)",
          "polling",
          {
            type: "TLS Finished (server)",
            data: methods.polling.layered.tlsServerFinished,
          }
        );
      }, baseDelay + 550);
      
      setTimeout(() => {
        addLog("TLS Finished (client)", "request");
        enqueueNetworkActivity(
          "request",
          methods.polling.layered.tlsClientFinished.totalSize,
          "TLS Finished (client)",
          "polling",
          {
            type: "TLS Finished (client)",
            data: methods.polling.layered.tlsClientFinished,
          }
        );
        addLog("TLS secure channel established", "success");
      }, baseDelay + 610);
      
      // HTTP Request
      setTimeout(() => {
        enqueueNetworkActivity(
          "request",
          methods.polling.requestSize,
          `Poll Request #${cycleNumber}`,
          "polling",
          { type: "HTTP GET Request", data: methods.polling.layered.request }
        );
        addLog(`Sending GET request #${cycleNumber}`, "request");
      }, baseDelay + 700);
      
      // HTTP Response
      setTimeout(() => {
        if (cycle.hasData) {
          enqueueNetworkActivity(
            "response",
            methods.polling.responseSize,
            `200 OK (with data) - Poll #${cycleNumber}`,
            "polling",
            {
              type: "HTTP 200 (with data)",
              data: methods.polling.layered.responseWithData,
            }
          );
          addLog(
            `✓ Received new data (${methods.polling.responseSize} bytes) - Poll #${cycleNumber}`,
            "data"
          );
        } else {
          enqueueNetworkActivity(
            "response",
            methods.polling.emptyResponseSize,
            `200 OK (empty) - Poll #${cycleNumber}`,
            "polling",
            { type: "HTTP 200 (empty)", data: methods.polling.layered.response }
          );
          addLog(
            `No new data (${methods.polling.emptyResponseSize} bytes wasted) - Poll #${cycleNumber}`,
            "empty"
          );
        }
      }, baseDelay + 900);
      
      // FIN sequence: FIN → ACK → FIN → ACK
      setTimeout(() => {
        addLog("Closing connection - FIN", "info");
        enqueueNetworkActivity(
          "request",
          methods.polling.layered.fin.totalSize,
          "TCP FIN",
          "polling",
          { type: "TCP FIN", data: methods.polling.layered.fin }
        );
      }, baseDelay + 1100);
      
      setTimeout(() => {
        enqueueNetworkActivity(
          "response",
          methods.polling.layered.finAck.totalSize,
          "TCP ACK",
          "polling",
          { type: "TCP ACK", data: methods.polling.layered.finAck }
        );
      }, baseDelay + 1200);
      
      setTimeout(() => {
        enqueueNetworkActivity(
          "response",
          methods.polling.layered.finServer.totalSize,
          "TCP FIN (server)",
          "polling",
          { type: "TCP FIN (server)", data: methods.polling.layered.finServer }
        );
      }, baseDelay + 1300);
      
      setTimeout(() => {
        enqueueNetworkActivity(
          "request",
          methods.polling.layered.finAckClient.totalSize,
          "TCP ACK",
          "polling",
          { type: "TCP ACK", data: methods.polling.layered.finAckClient }
        );
        addLog(`[Cycle ${cycleNumber}] Connection closed (FIN sequence complete)`, "info");
        if (cycleIndex < pollCycles.length - 1) {
          addLog(`Starting next polling cycle...`, "info");
        }
      }, baseDelay + 1400);
    });
  };

  // @ts-ignore - Reserved for future automatic simulation mode
  const _simulateLongPolling = () => {
    messageCountRef.current++;
    if (messageCountRef.current === 1) {
      // Setup once for long-poll: TCP + TLS
      addLog("TCP handshake (long poll)", "handshake");
      enqueueNetworkActivity(
        "request",
        methods.longPolling.layered.syn.totalSize,
        "TCP SYN",
        "longPolling",
        { type: "TCP SYN", data: methods.longPolling.layered.syn }
      );
      setTimeout(() => {
        enqueueNetworkActivity(
          "response",
          methods.longPolling.layered.synAck.totalSize,
          "TCP SYN-ACK",
          "longPolling",
          { type: "TCP SYN-ACK", data: methods.longPolling.layered.synAck }
        );
      }, 120);
      setTimeout(() => {
        enqueueNetworkActivity(
          "request",
          methods.longPolling.layered.ack.totalSize,
          "TCP ACK",
          "longPolling",
          { type: "TCP ACK", data: methods.longPolling.layered.ack }
        );
        addLog("TCP session established", "success");
      }, 200);
      setTimeout(() => {
        addLog("TLS ClientHello (long poll)", "request");
        enqueueNetworkActivity(
          "request",
          methods.longPolling.layered.tlsClientHello.totalSize,
          "TLS ClientHello",
          "longPolling",
          {
            type: "TLS ClientHello",
            data: methods.longPolling.layered.tlsClientHello,
          }
        );
      }, 320);
      setTimeout(() => {
        addLog("TLS ServerHello (long poll)", "success");
        enqueueNetworkActivity(
          "response",
          methods.longPolling.layered.tlsServerHello.totalSize,
          "TLS ServerHello",
          "longPolling",
          {
            type: "TLS ServerHello",
            data: methods.longPolling.layered.tlsServerHello,
          }
        );
      }, 480);
      setTimeout(() => {
        enqueueNetworkActivity(
          "response",
          methods.longPolling.layered.tlsServerFinished.totalSize,
          "TLS Finished (server)",
          "longPolling",
          {
            type: "TLS Finished (server)",
            data: methods.longPolling.layered.tlsServerFinished,
          }
        );
      }, 550);
      setTimeout(() => {
        enqueueNetworkActivity(
          "request",
          methods.longPolling.layered.tlsClientFinished.totalSize,
          "TLS Finished (client)",
          "longPolling",
          {
            type: "TLS Finished (client)",
            data: methods.longPolling.layered.tlsClientFinished,
          }
        );
        addLog("TLS secure channel established", "success");
      }, 610);
    }

    const state = longPollingStateRef.current;
    const pollDelay = messageCountRef.current === 1 ? 700 : 50;
    
    setTimeout(
      () => {
        state.pollNumber = messageCountRef.current;
        state.responseCount = 0;
        enqueueNetworkActivity(
          "request",
          methods.longPolling.requestSize,
          `Long Poll #${state.pollNumber}`,
          "longPolling",
          {
            type: `Long Poll Request #${state.pollNumber}`,
            data: methods.longPolling.layered.request,
          }
        );
        addLog(`Sending long-poll request #${state.pollNumber} (timeout: 30s)`, "request");
        addLog("Server holds connection open...", "waiting");
        
        // Multiple waiting states
        setTimeout(() => {
          addLog("⏳ Waiting... (5s elapsed)", "waiting");
        }, pollDelay + 500);
        setTimeout(() => {
          addLog("⏳ Waiting... (10s elapsed)", "waiting");
        }, pollDelay + 1000);
        setTimeout(() => {
          addLog("⏳ Waiting... (15s elapsed)", "waiting");
        }, pollDelay + 1500);
        
        // First response arrives
        setTimeout(() => {
          state.responseCount++;
          enqueueNetworkActivity(
            "response",
            methods.longPolling.responseSize,
            `Data arrived! (Response #${state.responseCount})`,
            "longPolling",
            {
              type: `Long Poll Response #${state.responseCount}`,
              data: methods.longPolling.layered.response,
            }
          );
          addLog(
            `✓ Server responds with data #${state.responseCount} (${methods.longPolling.responseSize} bytes)`,
            "data"
          );
          addLog("Connection still open, waiting for more data...", "waiting");
        }, pollDelay + 2000);
        
        // More waiting states
        setTimeout(() => {
          addLog("⏳ Waiting for more data... (25s elapsed)", "waiting");
        }, pollDelay + 2500);
        setTimeout(() => {
          addLog("⏳ Waiting for more data... (28s elapsed)", "waiting");
        }, pollDelay + 2800);
        
        // Second response arrives
        setTimeout(() => {
          state.responseCount++;
          enqueueNetworkActivity(
            "response",
            methods.longPolling.responseSize,
            `Data arrived! (Response #${state.responseCount})`,
            "longPolling",
            {
              type: `Long Poll Response #${state.responseCount}`,
              data: methods.longPolling.layered.response,
            }
          );
          addLog(
            `✓ Server responds with data #${state.responseCount} (${methods.longPolling.responseSize} bytes)`,
            "data"
          );
          addLog("Connection still open, waiting...", "waiting");
        }, pollDelay + 2900);
        
        // Approaching timeout
        setTimeout(() => {
          addLog("⏳ Approaching timeout... (29.9s elapsed)", "waiting");
        }, pollDelay + 2990);
        
        // Timeout occurs - connection closes
        setTimeout(() => {
          state.isTimeout = true;
          state.connectionClosed = true;
          addLog("⏰ Timeout reached (30s) - connection closed by server", "empty");
          addLog("Connection terminated, reconnecting...", "info");
          
          // Reconnection after timeout
          setTimeout(() => {
            state.connectionClosed = false;
            state.pollNumber++;
            addLog("Reconnecting after timeout...", "handshake");
            // TCP handshake for reconnection
            enqueueNetworkActivity(
              "request",
              methods.longPolling.layered.syn.totalSize,
              "TCP SYN",
              "longPolling",
              { type: "TCP SYN (reconnect)", data: methods.longPolling.layered.syn }
            );
            setTimeout(() => {
              enqueueNetworkActivity(
                "response",
                methods.longPolling.layered.synAck.totalSize,
                "TCP SYN-ACK",
                "longPolling",
                { type: "TCP SYN-ACK (reconnect)", data: methods.longPolling.layered.synAck }
              );
            }, 120);
            setTimeout(() => {
              enqueueNetworkActivity(
                "request",
                methods.longPolling.layered.ack.totalSize,
                "TCP ACK",
                "longPolling",
                { type: "TCP ACK (reconnect)", data: methods.longPolling.layered.ack }
              );
              addLog("TCP session re-established", "success");
            }, 200);
            setTimeout(() => {
              addLog("TLS ClientHello (reconnect)", "request");
              enqueueNetworkActivity(
                "request",
                methods.longPolling.layered.tlsClientHello.totalSize,
                "TLS ClientHello",
                "longPolling",
                {
                  type: "TLS ClientHello (reconnect)",
                  data: methods.longPolling.layered.tlsClientHello,
                }
              );
            }, 320);
            setTimeout(() => {
              addLog("TLS ServerHello (reconnect)", "success");
              enqueueNetworkActivity(
                "response",
                methods.longPolling.layered.tlsServerHello.totalSize,
                "TLS ServerHello",
                "longPolling",
                {
                  type: "TLS ServerHello (reconnect)",
                  data: methods.longPolling.layered.tlsServerHello,
                }
              );
            }, 480);
            setTimeout(() => {
              enqueueNetworkActivity(
                "response",
                methods.longPolling.layered.tlsServerFinished.totalSize,
                "TLS Finished (server)",
                "longPolling",
                {
                  type: "TLS Finished (server) (reconnect)",
                  data: methods.longPolling.layered.tlsServerFinished,
                }
              );
            }, 550);
            setTimeout(() => {
              enqueueNetworkActivity(
                "request",
                methods.longPolling.layered.tlsClientFinished.totalSize,
                "TLS Finished (client)",
                "longPolling",
                {
                  type: "TLS Finished (client) (reconnect)",
                  data: methods.longPolling.layered.tlsClientFinished,
                }
              );
              addLog("TLS secure channel re-established", "success");
              // New long poll request after reconnection
              setTimeout(() => {
                enqueueNetworkActivity(
                  "request",
                  methods.longPolling.requestSize,
                  `Long Poll #${state.pollNumber}`,
                  "longPolling",
                  {
                    type: `Long Poll Request #${state.pollNumber}`,
                    data: methods.longPolling.layered.request,
                  }
                );
                addLog(`Sending long-poll request #${state.pollNumber} (timeout: 30s)`, "request");
                addLog("Server holds connection open...", "waiting");
              }, 100);
            }, 610);
          }, 500);
        }, pollDelay + 3000);
      },
      pollDelay
    );
  };

  // @ts-ignore - Reserved for future automatic simulation mode
  const _simulateSSE = () => {
    if (messageCountRef.current === 0) {
      addLog("Opening SSE connection...", "handshake");
      // TCP + TLS setup
      enqueueNetworkActivity(
        "request",
        methods.sse.layered.syn.totalSize,
        "TCP SYN",
        "sse",
        { type: "TCP SYN", data: methods.sse.layered.syn }
      );
      setTimeout(() => {
        enqueueNetworkActivity(
          "response",
          methods.sse.layered.synAck.totalSize,
          "TCP SYN-ACK",
          "sse",
          { type: "TCP SYN-ACK", data: methods.sse.layered.synAck }
        );
      }, 120);
      setTimeout(() => {
        enqueueNetworkActivity(
          "request",
          methods.sse.layered.ack.totalSize,
          "TCP ACK",
          "sse",
          { type: "TCP ACK", data: methods.sse.layered.ack }
        );
      }, 200);
      setTimeout(() => {
        addLog("TLS ClientHello (sse)", "request");
        enqueueNetworkActivity(
          "request",
          methods.sse.layered.tlsClientHello.totalSize,
          "TLS ClientHello",
          "sse",
          { type: "TLS ClientHello", data: methods.sse.layered.tlsClientHello }
        );
      }, 320);
      setTimeout(() => {
        addLog("TLS ServerHello (sse)", "success");
        enqueueNetworkActivity(
          "response",
          methods.sse.layered.tlsServerHello.totalSize,
          "TLS ServerHello",
          "sse",
          { type: "TLS ServerHello", data: methods.sse.layered.tlsServerHello }
        );
      }, 480);
      setTimeout(() => {
        enqueueNetworkActivity(
          "response",
          methods.sse.layered.tlsServerFinished.totalSize,
          "TLS Finished (server)",
          "sse",
          {
            type: "TLS Finished (server)",
            data: methods.sse.layered.tlsServerFinished,
          }
        );
      }, 550);
      setTimeout(() => {
        enqueueNetworkActivity(
          "request",
          methods.sse.layered.tlsClientFinished.totalSize,
          "TLS Finished (client)",
          "sse",
          {
            type: "TLS Finished (client)",
            data: methods.sse.layered.tlsClientFinished,
          }
        );
      }, 610);

      setTimeout(() => {
        enqueueNetworkActivity(
          "request",
          methods.sse.requestSize,
          "SSE Connect",
          "sse",
          { type: "SSE Connect", data: methods.sse.layered.connect }
        );
      }, 700);

      setTimeout(() => {
        addLog("✓ SSE stream established (persistent)", "success");
        addLog("Server can now push events...", "info");
        enqueueNetworkActivity(
          "response",
          methods.sse.layered.streamOpen.totalSize,
          "SSE Stream Open",
          "sse",
          { type: "SSE Stream Open", data: methods.sse.layered.streamOpen }
        );
      }, 980);
    }

    setTimeout(() => {
      messageCountRef.current++;
      const n = messageCountRef.current;

      // Simulate a small client acknowledgment/control frame
      enqueueNetworkActivity("request", 40, `Client ACK ${n}`, "sse");
      addLog(`Client ACK for event ${n}`, "request");

      enqueueNetworkActivity(
        "response",
        methods.sse.eventSize,
        `Event ${n}`,
        "sse",
        { type: `SSE Event #${n}`, data: methods.sse.layered.event }
      );
      addLog(`Received SSE event (${methods.sse.eventSize} bytes)`, "data");
    }, 600);
  };

  // Step-by-step execution functions
  const executeNextStep = () => {
    if (!isRunning) {
      setIsRunning(true);
      setCurrentStep(0);
    }

    switch (activeMethod) {
      case "websocket":
        executeWebSocketStep(currentStep);
        break;
      case "polling":
        executePollingStep(currentStep);
        break;
      case "longPolling":
        executeLongPollingStep(currentStep);
        break;
      case "sse":
        executeSSEStep(currentStep);
        break;
    }
    setCurrentStep((prev) => prev + 1);
  };

  const executeWebSocketStep = (step: number) => {
    if (step === 0) {
      addLog("Starting TCP 3-way handshake...", "handshake");
      enqueueNetworkActivity("request", 54, "TCP SYN", "websocket", {
        type: "TCP SYN",
        data: methods.websocket.layered.syn,
      });
    } else if (step === 1) {
      enqueueNetworkActivity("response", 54, "TCP SYN-ACK", "websocket", {
        type: "TCP SYN-ACK",
        data: methods.websocket.layered.synAck,
      });
    } else if (step === 2) {
      enqueueNetworkActivity("request", 54, "TCP ACK", "websocket", {
        type: "TCP ACK",
        data: methods.websocket.layered.ack,
      });
      addLog("TCP session established", "success");
    } else if (step === 3) {
      addLog("TLS ClientHello", "request");
      enqueueNetworkActivity(
        "request",
        methods.websocket.layered.tlsClientHello.totalSize,
        "TLS ClientHello",
        "websocket",
        {
          type: "TLS ClientHello",
          data: methods.websocket.layered.tlsClientHello,
        }
      );
    } else if (step === 4) {
      addLog("TLS ServerHello + Certificate", "success");
      enqueueNetworkActivity(
        "response",
        methods.websocket.layered.tlsServerHello.totalSize,
        "TLS ServerHello",
        "websocket",
        {
          type: "TLS ServerHello",
          data: methods.websocket.layered.tlsServerHello,
        }
      );
    } else if (step === 5) {
      addLog("TLS Finished (server)", "success");
      enqueueNetworkActivity(
        "response",
        methods.websocket.layered.tlsServerFinished.totalSize,
        "TLS Finished (server)",
        "websocket",
        {
          type: "TLS Finished (server)",
          data: methods.websocket.layered.tlsServerFinished,
        }
      );
    } else if (step === 6) {
      addLog("TLS Finished (client)", "request");
      enqueueNetworkActivity(
        "request",
        methods.websocket.layered.tlsClientFinished.totalSize,
        "TLS Finished (client)",
        "websocket",
        {
          type: "TLS Finished (client)",
          data: methods.websocket.layered.tlsClientFinished,
        }
      );
    } else if (step === 7) {
      addLog("HTTP Upgrade request (GET /chat)", "request");
      enqueueNetworkActivity(
        "request",
        methods.websocket.handshake.requestSize,
        "HTTP Upgrade",
        "websocket",
        {
          type: "WS Handshake Request",
          data: methods.websocket.layered.handshakeRequest,
        }
      );
    } else if (step === 8) {
      addLog("HTTP/1.1 101 Switching Protocols", "success");
      enqueueNetworkActivity(
        "response",
        methods.websocket.handshake.responseSize,
        "101 Switching Protocols",
        "websocket",
        {
          type: "WS Handshake Response",
          data: methods.websocket.layered.handshakeResponse,
        }
      );
      addLog("✓ WebSocket connection established (persistent)", "success");
    } else {
      messageCountRef.current++;
      const n = messageCountRef.current;

      // Randomly decide if client sends (independent decision)
      const clientSends = Math.random() > 0.5;
      // Randomly decide if server sends (independent decision)
      const serverSends = Math.random() > 0.5;

      // Random delays between 50ms and 300ms
      const clientDelay = Math.random() * 250 + 50;
      const serverDelay = Math.random() * 250 + 50;

      // Client sends independently
      if (clientSends) {
        setTimeout(() => {
          enqueueNetworkActivity(
            "request",
            methods.websocket.message.size,
            `Frame ${n} (client)`,
            "websocket",
            {
              type: `WS Data Frame #${n} (client)`,
              data: methods.websocket.layered.dataFrame,
            }
          );
          addLog(
            `Sent data frame (${methods.websocket.message.size} bytes)`,
            "request"
          );
        }, clientDelay);
      }

      // Server sends independently
      if (serverSends) {
        setTimeout(() => {
          enqueueNetworkActivity(
            "response",
            methods.websocket.message.size,
            `Frame ${n} (server)`,
            "websocket",
            {
              type: `WS Data Frame #${n} (server)`,
              data: methods.websocket.layered.dataFrame,
            }
          );
          addLog(
            `Received data frame (${methods.websocket.message.size} bytes)`,
            "data"
          );
        }, serverDelay);
      }
    }
  };

  const executePollingStep = (step: number) => {
    // Each complete cycle = 13 steps:
    // 0-2: TCP 3-way handshake
    // 3-6: TLS handshake
    // 7: HTTP Request
    // 8: HTTP Response
    // 9-12: FIN sequence (FIN → ACK → FIN → ACK)
    const STEPS_PER_CYCLE = 13;
    const cycleIndex = Math.floor(step / STEPS_PER_CYCLE);
    const stepInCycle = step % STEPS_PER_CYCLE;
    const maxCycles = 3;
    
    if (cycleIndex >= maxCycles) {
      return; // All cycles completed
    }
    
    pollCycleRef.current = cycleIndex + 1;
    
    // TCP 3-way handshake
    if (stepInCycle === 0) {
      addLog(`[Cycle ${pollCycleRef.current}] TCP handshake for poll`, "handshake");
      enqueueNetworkActivity(
        "request",
        methods.polling.layered.syn.totalSize,
        "TCP SYN",
        "polling",
        { type: "TCP SYN", data: methods.polling.layered.syn }
      );
    } else if (stepInCycle === 1) {
      enqueueNetworkActivity(
        "response",
        methods.polling.layered.synAck.totalSize,
        "TCP SYN-ACK",
        "polling",
        { type: "TCP SYN-ACK", data: methods.polling.layered.synAck }
      );
    } else if (stepInCycle === 2) {
      enqueueNetworkActivity(
        "request",
        methods.polling.layered.ack.totalSize,
        "TCP ACK",
        "polling",
        { type: "TCP ACK", data: methods.polling.layered.ack }
      );
      addLog("TCP session established", "success");
    }
    // TLS handshake
    else if (stepInCycle === 3) {
      addLog("TLS ClientHello (poll)", "request");
      enqueueNetworkActivity(
        "request",
        methods.polling.layered.tlsClientHello.totalSize,
        "TLS ClientHello",
        "polling",
        {
          type: "TLS ClientHello",
          data: methods.polling.layered.tlsClientHello,
        }
      );
    } else if (stepInCycle === 4) {
      addLog("TLS ServerHello (poll)", "success");
      enqueueNetworkActivity(
        "response",
        methods.polling.layered.tlsServerHello.totalSize,
        "TLS ServerHello",
        "polling",
        {
          type: "TLS ServerHello",
          data: methods.polling.layered.tlsServerHello,
        }
      );
    } else if (stepInCycle === 5) {
      addLog("TLS Finished (server)", "success");
      enqueueNetworkActivity(
        "response",
        methods.polling.layered.tlsServerFinished.totalSize,
        "TLS Finished (server)",
        "polling",
        {
          type: "TLS Finished (server)",
          data: methods.polling.layered.tlsServerFinished,
        }
      );
    } else if (stepInCycle === 6) {
      addLog("TLS Finished (client)", "request");
      enqueueNetworkActivity(
        "request",
        methods.polling.layered.tlsClientFinished.totalSize,
        "TLS Finished (client)",
        "polling",
        {
          type: "TLS Finished (client)",
          data: methods.polling.layered.tlsClientFinished,
        }
      );
      addLog("TLS secure channel established", "success");
    }
    // HTTP Request
    else if (stepInCycle === 7) {
      enqueueNetworkActivity(
        "request",
        methods.polling.requestSize,
        `Poll Request #${pollCycleRef.current}`,
        "polling",
        { type: "HTTP GET Request", data: methods.polling.layered.request }
      );
      addLog(`Sending GET request #${pollCycleRef.current}`, "request");
    }
    // HTTP Response (varies: empty or full)
    else if (stepInCycle === 8) {
      // Cycle 1: empty, Cycle 2: full, Cycle 3: empty
      const hasData = cycleIndex === 1;
      
      if (hasData) {
        enqueueNetworkActivity(
          "response",
          methods.polling.responseSize,
          `200 OK (with data) - Poll #${pollCycleRef.current}`,
          "polling",
          {
            type: "HTTP 200 (with data)",
            data: methods.polling.layered.responseWithData,
          }
        );
        addLog(
          `✓ Received new data (${methods.polling.responseSize} bytes) - Poll #${pollCycleRef.current}`,
          "data"
        );
      } else {
        enqueueNetworkActivity(
          "response",
          methods.polling.emptyResponseSize,
          `200 OK (empty) - Poll #${pollCycleRef.current}`,
          "polling",
          { type: "HTTP 200 (empty)", data: methods.polling.layered.response }
        );
        addLog(
          `No new data (${methods.polling.emptyResponseSize} bytes wasted) - Poll #${pollCycleRef.current}`,
          "empty"
        );
      }
    }
    // FIN sequence: FIN → ACK → FIN → ACK
    else if (stepInCycle === 9) {
      addLog("Closing connection - FIN", "info");
      enqueueNetworkActivity(
        "request",
        methods.polling.layered.fin.totalSize,
        "TCP FIN",
        "polling",
        { type: "TCP FIN", data: methods.polling.layered.fin }
      );
    } else if (stepInCycle === 10) {
      enqueueNetworkActivity(
        "response",
        methods.polling.layered.finAck.totalSize,
        "TCP ACK",
        "polling",
        { type: "TCP ACK", data: methods.polling.layered.finAck }
      );
    } else if (stepInCycle === 11) {
      enqueueNetworkActivity(
        "response",
        methods.polling.layered.finServer.totalSize,
        "TCP FIN (server)",
        "polling",
        { type: "TCP FIN (server)", data: methods.polling.layered.finServer }
      );
    } else if (stepInCycle === 12) {
      enqueueNetworkActivity(
        "request",
        methods.polling.layered.finAckClient.totalSize,
        "TCP ACK",
        "polling",
        { type: "TCP ACK", data: methods.polling.layered.finAckClient }
      );
      addLog(`[Cycle ${pollCycleRef.current}] Connection closed`, "info");
      if (cycleIndex < maxCycles - 1) {
        addLog(`Starting next polling cycle...`, "info");
      }
    }
  };

  const executeLongPollingStep = (step: number) => {
    const state = longPollingStateRef.current;
    
    // Initial connection setup (steps 0-6) or reconnection (steps 21-27)
    const isReconnection = step >= 21 && step <= 27;
    const connectionStep = isReconnection ? step - 21 : step;
    
    if (connectionStep === 0) {
      if (isReconnection) {
        addLog("Reconnecting after timeout...", "handshake");
        state.connectionClosed = false;
        state.pollNumber++;
      } else {
        messageCountRef.current++;
        state.pollNumber = 1;
        state.responseCount = 0;
        state.isTimeout = false;
        state.connectionClosed = false;
        addLog("TCP handshake (long poll)", "handshake");
      }
      enqueueNetworkActivity(
        "request",
        methods.longPolling.layered.syn.totalSize,
        "TCP SYN",
        "longPolling",
        { type: "TCP SYN", data: methods.longPolling.layered.syn }
      );
    } else if (connectionStep === 1) {
      enqueueNetworkActivity(
        "response",
        methods.longPolling.layered.synAck.totalSize,
        "TCP SYN-ACK",
        "longPolling",
        { type: "TCP SYN-ACK", data: methods.longPolling.layered.synAck }
      );
    } else if (connectionStep === 2) {
      enqueueNetworkActivity(
        "request",
        methods.longPolling.layered.ack.totalSize,
        "TCP ACK",
        "longPolling",
        { type: "TCP ACK", data: methods.longPolling.layered.ack }
      );
      addLog("TCP session established", "success");
    } else if (connectionStep === 3) {
      addLog("TLS ClientHello (long poll)", "request");
      enqueueNetworkActivity(
        "request",
        methods.longPolling.layered.tlsClientHello.totalSize,
        "TLS ClientHello",
        "longPolling",
        {
          type: "TLS ClientHello",
          data: methods.longPolling.layered.tlsClientHello,
        }
      );
    } else if (connectionStep === 4) {
      addLog("TLS ServerHello (long poll)", "success");
      enqueueNetworkActivity(
        "response",
        methods.longPolling.layered.tlsServerHello.totalSize,
        "TLS ServerHello",
        "longPolling",
        {
          type: "TLS ServerHello",
          data: methods.longPolling.layered.tlsServerHello,
        }
      );
    } else if (connectionStep === 5) {
      enqueueNetworkActivity(
        "response",
        methods.longPolling.layered.tlsServerFinished.totalSize,
        "TLS Finished (server)",
        "longPolling",
        {
          type: "TLS Finished (server)",
          data: methods.longPolling.layered.tlsServerFinished,
        }
      );
    } else if (connectionStep === 6) {
      enqueueNetworkActivity(
        "request",
        methods.longPolling.layered.tlsClientFinished.totalSize,
        "TLS Finished (client)",
        "longPolling",
        {
          type: "TLS Finished (client)",
          data: methods.longPolling.layered.tlsClientFinished,
        }
      );
      addLog("TLS secure channel established", "success");
    } 
    // First long poll request
    else if (step === 7) {
      enqueueNetworkActivity(
        "request",
        methods.longPolling.requestSize,
        `Long Poll #${state.pollNumber}`,
        "longPolling",
        {
          type: `Long Poll Request #${state.pollNumber}`,
          data: methods.longPolling.layered.request,
        }
      );
      addLog(`Sending long-poll request #${state.pollNumber} (timeout: 30s)`, "request");
      addLog("Server holds connection open...", "waiting");
    }
    // Multiple waiting states (steps 8-11)
    else if (step === 8) {
      addLog("⏳ Waiting... (5s elapsed)", "waiting");
    } else if (step === 9) {
      addLog("⏳ Waiting... (10s elapsed)", "waiting");
    } else if (step === 10) {
      addLog("⏳ Waiting... (15s elapsed)", "waiting");
    } else if (step === 11) {
      addLog("⏳ Waiting... (20s elapsed)", "waiting");
    }
    // First response arrives
    else if (step === 12) {
      state.responseCount++;
      enqueueNetworkActivity(
        "response",
        methods.longPolling.responseSize,
        `Data arrived! (Response #${state.responseCount})`,
        "longPolling",
        {
          type: `Long Poll Response #${state.responseCount}`,
          data: methods.longPolling.layered.response,
        }
      );
      addLog(
        `✓ Server responds with data #${state.responseCount} (${methods.longPolling.responseSize} bytes)`,
        "data"
      );
      addLog("Connection still open, waiting for more data...", "waiting");
    }
    // More waiting states (steps 13-15)
    else if (step === 13) {
      addLog("⏳ Waiting for more data... (25s elapsed)", "waiting");
    } else if (step === 14) {
      addLog("⏳ Waiting for more data... (28s elapsed)", "waiting");
    } else if (step === 15) {
      addLog("⏳ Waiting for more data... (29s elapsed)", "waiting");
    }
    // Second response arrives
    else if (step === 16) {
      state.responseCount++;
      enqueueNetworkActivity(
        "response",
        methods.longPolling.responseSize,
        `Data arrived! (Response #${state.responseCount})`,
        "longPolling",
        {
          type: `Long Poll Response #${state.responseCount}`,
          data: methods.longPolling.layered.response,
        }
      );
      addLog(
        `✓ Server responds with data #${state.responseCount} (${methods.longPolling.responseSize} bytes)`,
        "data"
      );
      addLog("Connection still open, waiting...", "waiting");
    }
    // More waiting states before timeout (steps 17-19)
    else if (step === 17) {
      addLog("⏳ Waiting... (29.5s elapsed)", "waiting");
    } else if (step === 18) {
      addLog("⏳ Waiting... (29.8s elapsed)", "waiting");
    } else if (step === 19) {
      addLog("⏳ Approaching timeout... (29.9s elapsed)", "waiting");
    }
    // Timeout occurs - connection closes
    else if (step === 20) {
      state.isTimeout = true;
      state.connectionClosed = true;
      addLog("⏰ Timeout reached (30s) - connection closed by server", "empty");
      addLog("Connection terminated, need to reconnect", "info");
    }
    // Reconnection handshake (steps 21-27) - handled above
    // New long poll request after reconnection
    else if (step === 28) {
      enqueueNetworkActivity(
        "request",
        methods.longPolling.requestSize,
        `Long Poll #${state.pollNumber}`,
        "longPolling",
        {
          type: `Long Poll Request #${state.pollNumber}`,
          data: methods.longPolling.layered.request,
        }
      );
      addLog(`Sending long-poll request #${state.pollNumber} (timeout: 30s)`, "request");
      addLog("Server holds connection open...", "waiting");
    }
    // Waiting states after reconnection (steps 29-32)
    else if (step === 29) {
      addLog("⏳ Waiting... (5s elapsed)", "waiting");
    } else if (step === 30) {
      addLog("⏳ Waiting... (10s elapsed)", "waiting");
    } else if (step === 31) {
      addLog("⏳ Waiting... (15s elapsed)", "waiting");
    } else if (step === 32) {
      addLog("⏳ Waiting... (20s elapsed)", "waiting");
    }
    // Response after reconnection
    else if (step === 33) {
      state.responseCount++;
      enqueueNetworkActivity(
        "response",
        methods.longPolling.responseSize,
        `Data arrived! (Response #${state.responseCount})`,
        "longPolling",
        {
          type: `Long Poll Response #${state.responseCount}`,
          data: methods.longPolling.layered.response,
        }
      );
      addLog(
        `✓ Server responds with data #${state.responseCount} (${methods.longPolling.responseSize} bytes)`,
        "data"
      );
      addLog("Immediately reconnecting for next poll...", "info");
    }
  };

  const executeSSEStep = (step: number) => {
    if (step === 0) {
      addLog("Opening SSE connection...", "handshake");
      enqueueNetworkActivity(
        "request",
        methods.sse.layered.syn.totalSize,
        "TCP SYN",
        "sse",
        { type: "TCP SYN", data: methods.sse.layered.syn }
      );
    } else if (step === 1) {
      enqueueNetworkActivity(
        "response",
        methods.sse.layered.synAck.totalSize,
        "TCP SYN-ACK",
        "sse",
        { type: "TCP SYN-ACK", data: methods.sse.layered.synAck }
      );
    } else if (step === 2) {
      enqueueNetworkActivity(
        "request",
        methods.sse.layered.ack.totalSize,
        "TCP ACK",
        "sse",
        { type: "TCP ACK", data: methods.sse.layered.ack }
      );
    } else if (step === 3) {
      addLog("TLS ClientHello (sse)", "request");
      enqueueNetworkActivity(
        "request",
        methods.sse.layered.tlsClientHello.totalSize,
        "TLS ClientHello",
        "sse",
        { type: "TLS ClientHello", data: methods.sse.layered.tlsClientHello }
      );
    } else if (step === 4) {
      addLog("TLS ServerHello (sse)", "success");
      enqueueNetworkActivity(
        "response",
        methods.sse.layered.tlsServerHello.totalSize,
        "TLS ServerHello",
        "sse",
        { type: "TLS ServerHello", data: methods.sse.layered.tlsServerHello }
      );
    } else if (step === 5) {
      enqueueNetworkActivity(
        "response",
        methods.sse.layered.tlsServerFinished.totalSize,
        "TLS Finished (server)",
        "sse",
        {
          type: "TLS Finished (server)",
          data: methods.sse.layered.tlsServerFinished,
        }
      );
    } else if (step === 6) {
      enqueueNetworkActivity(
        "request",
        methods.sse.layered.tlsClientFinished.totalSize,
        "TLS Finished (client)",
        "sse",
        {
          type: "TLS Finished (client)",
          data: methods.sse.layered.tlsClientFinished,
        }
      );
    } else if (step === 7) {
      enqueueNetworkActivity(
        "request",
        methods.sse.requestSize,
        "SSE Connect",
        "sse",
        { type: "SSE Connect", data: methods.sse.layered.connect }
      );
    } else if (step === 8) {
      addLog("✓ SSE stream established (persistent)", "success");
      addLog("Server can now push events...", "info");
      enqueueNetworkActivity(
        "response",
        methods.sse.layered.streamOpen.totalSize,
        "SSE Stream Open",
        "sse",
        { type: "SSE Stream Open", data: methods.sse.layered.streamOpen }
      );
    } else {
      messageCountRef.current++;
      const n = messageCountRef.current;
      enqueueNetworkActivity("request", 40, `Client ACK ${n}`, "sse");
      addLog(`Client ACK for event ${n}`, "request");
      enqueueNetworkActivity(
        "response",
        methods.sse.eventSize,
        `Event ${n}`,
        "sse",
        { type: `SSE Event #${n}`, data: methods.sse.layered.event }
      );
      addLog(`Received SSE event (${methods.sse.eventSize} bytes)`, "data");
    }
  };

  const reset = () => {
    setConnectionLog([]);
    setNetworkActivity([]);
    setPackets([]);
    setSelectedPacket(null);
    messageCountRef.current = 0;
    setCurrentStep(0);
    setTotalBytes({
      websocket: 0,
      polling: 0,
      longPolling: 0,
      sse: 0,
    });
    // Reset long polling state
    longPollingStateRef.current = {
      pollNumber: 0,
      responseCount: 0,
      isTimeout: false,
      connectionClosed: false,
    };
    // stop interval immediately and clear queued animations
    if (intervalRef.current) {
      clearInterval(intervalRef.current);
      intervalRef.current = null;
    }
    stepTimeoutRefs.current.forEach((timeout) => clearTimeout(timeout));
    stepTimeoutRefs.current = [];
    activityQueueRef.current = [];
    isAnimatingRef.current = false;
    setIsRunning(false);
  };

  const currentMethod = methods[activeMethod as keyof typeof methods];

  const renderPacketLayers = (packet: CapturedPacket | null) => {
    if (!packet || !packet.data.layers) return null;
    const { layers, totalSize } = packet.data;
    return (
      <div className="space-y-4">
        <div className="text-center mb-4">
          <h3 className="text-xl font-bold">{packet.type}</h3>
          <div className="text-sm text-slate-400">{packet.timestamp}</div>
          <div className="text-lg font-mono text-yellow-400 mt-2">
            Total: {totalSize} bytes
          </div>
        </div>
        <div className="space-y-4">
          {layers.ip && (
            <div className="border-2 border-blue-500 rounded-lg p-4 bg-blue-500/10">
              <div className="flex items-center gap-2 mb-3">
                <Layers className="w-5 h-5 text-blue-400" />
                <h4 className="font-bold text-blue-400">
                  Network ({layers.ip.headerSize ?? 20} bytes)
                </h4>
              </div>
              <div className="grid grid-cols-2 gap-2 text-sm font-mono">
                <div>
                  Version:{" "}
                  <span className="text-blue-300">
                    IPv{layers.ip.version ?? 4}
                  </span>
                </div>
                <div>
                  Protocol:{" "}
                  <span className="text-blue-300">
                    {layers.ip.protocol ?? "TCP"}
                  </span>
                </div>
                <div className="col-span-2">
                  Source IP:{" "}
                  <span className="text-blue-300">{layers.ip.sourceIP}</span>
                </div>
                <div className="col-span-2">
                  Dest IP:{" "}
                  <span className="text-blue-300">{layers.ip.destIP}</span>
                </div>
                {layers.ip.ttl && (
                  <div>
                    TTL: <span className="text-blue-300">{layers.ip.ttl}</span>
                  </div>
                )}
              </div>
            </div>
          )}
          {layers.tcp && (
            <div className="border-2 border-green-500 rounded-lg p-4 bg-green-500/10">
              <div className="flex items-center gap-2 mb-3">
                <Layers className="w-5 h-5 text-green-400" />
                <h4 className="font-bold text-green-400">
                  Transport ({layers.tcp.headerSize ?? 20} bytes)
                </h4>
              </div>
              <div className="grid grid-cols-2 gap-2 text-sm font-mono">
                <div>
                  Source Port:{" "}
                  <span className="text-green-300">
                    {layers.tcp.sourcePort}
                  </span>
                </div>
                <div>
                  Dest Port:{" "}
                  <span className="text-green-300">{layers.tcp.destPort}</span>
                </div>
                {layers.tcp.seqNum !== undefined && (
                  <div>
                    Seq #:{" "}
                    <span className="text-green-300">{layers.tcp.seqNum}</span>
                  </div>
                )}
                {layers.tcp.ackNum !== undefined && (
                  <div>
                    Ack #:{" "}
                    <span className="text-green-300">{layers.tcp.ackNum}</span>
                  </div>
                )}
                <div className="col-span-2">
                  Flags:{" "}
                  <span className="text-green-300 font-bold">
                    {layers.tcp.flags}
                  </span>
                </div>
                {layers.tcp.windowSize && (
                  <div className="col-span-2">
                    Window Size:{" "}
                    <span className="text-green-300">
                      {layers.tcp.windowSize}
                    </span>
                  </div>
                )}
              </div>
            </div>
          )}
          {layers.http && (
            <div className="border-2 border-yellow-500 rounded-lg p-4 bg-yellow-500/10">
              <div className="flex items-center gap-2 mb-3">
                <Layers className="w-5 h-5 text-yellow-400" />
                <h4 className="font-bold text-yellow-400">
                  Application ({layers.http.headerSize ?? "~150"} bytes)
                </h4>
              </div>
              <div className="space-y-2 text-sm font-mono">
                {layers.http.method && (
                  <div className="text-yellow-300 font-bold">
                    {layers.http.method} {layers.http.path}{" "}
                    {layers.http.version}
                  </div>
                )}
                {layers.http.statusCode && (
                  <div className="text-yellow-300 font-bold">
                    {layers.http.version} {layers.http.statusCode}{" "}
                    {layers.http.statusText}
                  </div>
                )}
                {layers.http.headers && (
                  <div className="space-y-1">
                    {Object.entries(layers.http.headers).map(([key, value]) => (
                      <div key={key} className="text-yellow-200">
                        {key}: <span className="text-yellow-300">{value}</span>
                      </div>
                    ))}
                  </div>
                )}
                {layers.http.body && (
                  <div className="mt-2 pt-2 border-t border-yellow-500/50">
                    <div className="text-yellow-400 font-semibold mb-1">
                      Body:
                    </div>
                    <div className="text-yellow-300 bg-slate-900 p-2 rounded">
                      {layers.http.body}
                    </div>
                  </div>
                )}
              </div>
            </div>
          )}
          {layers.websocket && (
            <div className="border-2 border-purple-500 rounded-lg p-4 bg-purple-500/10">
              <div className="flex items-center gap-2 mb-3">
                <Layers className="w-5 h-5 text-purple-400" />
                <h4 className="font-bold text-purple-400">
                  WebSocket Frame ({layers.websocket.headerSize} bytes header +{" "}
                  {layers.websocket.payloadLength} bytes payload)
                </h4>
              </div>
              <div className="space-y-2 text-sm font-mono">
                <div className="grid grid-cols-2 gap-2">
                  <div>
                    FIN:{" "}
                    <span className="text-purple-300">
                      {layers.websocket.fin}
                    </span>
                  </div>
                  <div>
                    RSV:{" "}
                    <span className="text-purple-300">
                      {layers.websocket.rsv}
                    </span>
                  </div>
                  <div className="col-span-2">
                    Opcode:{" "}
                    <span className="text-purple-300">
                      {layers.websocket.opcode}
                    </span>
                  </div>
                  <div>
                    MASK:{" "}
                    <span className="text-purple-300">
                      {layers.websocket.mask}
                    </span>
                  </div>
                  <div>
                    Length:{" "}
                    <span className="text-purple-300">
                      {layers.websocket.payloadLength}
                    </span>
                  </div>
                </div>
                <div className="mt-2 pt-2 border-t border-purple-500/50">
                  <div className="text-purple-400 font-semibold mb-1">
                    Frame Header (binary):
                  </div>
                  <div className="space-y-1">
                    {layers.websocket.frameHeader.map((byte, idx) => (
                      <div
                        key={idx}
                        className="text-purple-300 bg-slate-900 p-2 rounded font-mono"
                      >
                        Byte {idx}: {byte}
                      </div>
                    ))}
                  </div>
                </div>
                <div className="mt-2 pt-2 border-t border-purple-500/50">
                  <div className="text-purple-400 font-semibold mb-1">
                    Payload:
                  </div>
                  <div className="text-purple-300 bg-slate-900 p-2 rounded">
                    {layers.websocket.payload}
                  </div>
                </div>
              </div>
            </div>
          )}
          {layers.sse && (
            <div className="border-2 border-orange-500 rounded-lg p-4 bg-orange-500/10">
              <div className="flex items-center gap-2 mb-3">
                <Layers className="w-5 h-5 text-orange-400" />
                <h4 className="font-bold text-orange-400">
                  SSE Event ({layers.sse.size} bytes)
                </h4>
              </div>
              <div className="space-y-2 text-sm font-mono">
                <div>
                  Event:{" "}
                  <span className="text-orange-300">{layers.sse.event}</span>
                </div>
                <div>
                  ID: <span className="text-orange-300">{layers.sse.id}</span>
                </div>
                <div>
                  Data:{" "}
                  <span className="text-orange-300">{layers.sse.data}</span>
                </div>
                <div className="mt-2 pt-2 border-t border-orange-500/50">
                  <div className="text-orange-400 font-semibold mb-1">
                    Raw Event Format:
                  </div>
                  <pre className="text-orange-300 bg-slate-900 p-2 rounded whitespace-pre-wrap">
                    {layers.sse.raw}
                  </pre>
                </div>
              </div>
            </div>
          )}
        </div>
      </div>
    );
  };

  return (
    <div className="min-h-screen bg-gradient-to-br from-slate-900 to-slate-800 text-white p-6">
      <div className="max-w-7xl mx-auto">
        <h1 className="text-4xl font-bold mb-2 text-center">
          Real-Time Communication: Technical Deep Dive
        </h1>
        <p className="text-slate-400 text-center mb-8">
          Visualizing connections, requests, and data flow
        </p>

        {/* Method Selector */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-4 mb-6">
          {Object.entries(methods).map(([key, method]) => {
            const MethodIcon = method.icon;
            return (
              <button
                key={key}
                onClick={() => {
                  setActiveMethod(key as MethodKey);
                  setCurrentStep(0);
                  reset();
                }}
                className={`p-4 rounded-lg transition-all ${
                  activeMethod === key
                    ? `${method.color} shadow-lg scale-105`
                    : "bg-slate-700 hover:bg-slate-600"
                }`}
              >
                <MethodIcon className="w-8 h-8 mx-auto mb-2" />
                <div className="font-semibold text-sm">{method.name}</div>
                <div className="text-xs mt-1 opacity-80">
                  {totalBytes[key as keyof typeof totalBytes] > 0
                    ? `${(
                        totalBytes[key as keyof typeof totalBytes] / 1024
                      ).toFixed(2)} KB`
                    : "0 KB"}
                </div>
              </button>
            );
          })}
        </div>

        {/* Controls */}
        <div className="flex gap-4 mb-6 justify-center">
          <button
            onClick={executeNextStep}
            className="px-8 py-3 rounded-lg font-semibold transition-all bg-green-500 hover:bg-green-600"
          >
            {currentStep === 0 ? "Start Simulation" : "Next"}
          </button>
          <button
            onClick={reset}
            className="px-8 py-3 rounded-lg font-semibold bg-slate-600 hover:bg-slate-500 transition-all"
          >
            Reset
          </button>
        </div>

        {/* Network Visualization */}
        <div className="bg-slate-800 rounded-lg p-6 mb-6">
          <h3 className="text-xl font-bold mb-4">Network Activity</h3>
          <div className="flex items-center justify-between relative min-h-32">
            {/* Client */}
            <div className="flex flex-col items-center z-10">
              <Monitor className="w-16 h-16 text-blue-400 mb-2" />
              <div className="text-sm font-semibold">Client</div>
            </div>

            {/* Animation Area */}
            <div className="flex-1 relative mx-8">
              {networkActivity.map((activity) => (
                <div
                  key={activity.id}
                  className={`absolute top-1/2 -translate-y-1/2 ${
                    activity.direction === "request" ? "left-0" : "right-0"
                  }`}
                  style={{
                    animation: `${
                      activity.direction === "request"
                        ? "slideRight"
                        : "slideLeft"
                    } 2s ease-in-out`,
                  }}
                >
                  <div
                    className={`${
                      methods[activity.method as keyof typeof methods].color
                    } px-3 py-2 rounded-lg shadow-lg text-xs font-mono whitespace-nowrap`}
                  >
                    {activity.direction === "request" ? (
                      <ArrowRight className="inline w-4 h-4 mr-1" />
                    ) : (
                      <ArrowLeft className="inline w-4 h-4 mr-1" />
                    )}
                    {activity.label}
                    <div className="text-[10px] opacity-80">
                      {activity.size} bytes
                    </div>
                  </div>
                </div>
              ))}
            </div>

            {/* Server */}
            <div className="flex flex-col items-center z-10">
              <Server className="w-16 h-16 text-green-400 mb-2" />
              <div className="text-sm font-semibold">Server</div>
            </div>
          </div>
        </div>

        <div className="grid md:grid-cols-2 gap-6 mb-6">
          {/* Connection Details */}
          <div className="bg-slate-800 rounded-lg p-6">
            <h3 className="text-xl font-bold mb-4">
              Connection Details: {currentMethod.name}
            </h3>

            {activeMethod === "websocket" && (
              <div className="space-y-4">
                <div>
                  <h4 className="text-sm font-semibold text-purple-400 mb-2">
                    Initial Handshake Request:
                  </h4>
                  <pre className="text-xs bg-slate-900 p-3 rounded overflow-x-auto text-green-400">
                    {methods.websocket.handshake.request}
                  </pre>
                  <div className="text-xs text-slate-400 mt-1">
                    Size: {methods.websocket.handshake.requestSize} bytes
                  </div>
                </div>
                <div>
                  <h4 className="text-sm font-semibold text-purple-400 mb-2">
                    Server Response:
                  </h4>
                  <pre className="text-xs bg-slate-900 p-3 rounded overflow-x-auto text-green-400">
                    {methods.websocket.handshake.response}
                  </pre>
                  <div className="text-xs text-slate-400 mt-1">
                    Size: {methods.websocket.handshake.responseSize} bytes
                  </div>
                </div>
                <div>
                  <h4 className="text-sm font-semibold text-purple-400 mb-2">
                    Message Frame:
                  </h4>
                  <pre className="text-xs bg-slate-900 p-3 rounded overflow-x-auto text-green-400">
                    {methods.websocket.message.frame}
                  </pre>
                  <div className="text-xs text-slate-400 mt-1">
                    Size: {methods.websocket.message.size} bytes per message
                  </div>
                </div>
              </div>
            )}

            {activeMethod === "polling" && (
              <div className="space-y-4">
                <div>
                  <h4 className="text-sm font-semibold text-blue-400 mb-2">
                    Each Poll Request:
                  </h4>
                  <pre className="text-xs bg-slate-900 p-3 rounded overflow-x-auto text-green-400">
                    {methods.polling.request}
                  </pre>
                  <div className="text-xs text-slate-400 mt-1">
                    Size: {methods.polling.requestSize} bytes (every 3 seconds)
                  </div>
                </div>
                <div>
                  <h4 className="text-sm font-semibold text-blue-400 mb-2">
                    Server Response:
                  </h4>
                  <pre className="text-xs bg-slate-900 p-3 rounded overflow-x-auto text-green-400">
                    {methods.polling.response}
                  </pre>
                  <div className="text-xs text-slate-400 mt-1">
                    Size: {methods.polling.responseSize} bytes (or{" "}
                    {methods.polling.emptyResponseSize} when empty)
                  </div>
                </div>
                <div className="bg-yellow-500/20 border border-yellow-500/50 rounded p-3">
                  <div className="text-sm text-yellow-200">
                    ⚠️ Most requests return empty! Bandwidth waste.
                  </div>
                </div>
              </div>
            )}

            {activeMethod === "longPolling" && (
              <div className="space-y-4">
                <div>
                  <h4 className="text-sm font-semibold text-green-400 mb-2">
                    Long Poll Request:
                  </h4>
                  <pre className="text-xs bg-slate-900 p-3 rounded overflow-x-auto text-green-400">
                    {methods.longPolling.request}
                  </pre>
                  <div className="text-xs text-slate-400 mt-1">
                    Size: {methods.longPolling.requestSize} bytes
                  </div>
                </div>
                <div>
                  <h4 className="text-sm font-semibold text-green-400 mb-2">
                    Server Response (after hold):
                  </h4>
                  <pre className="text-xs bg-slate-900 p-3 rounded overflow-x-auto text-green-400">
                    {methods.longPolling.response}
                  </pre>
                  <div className="text-xs text-slate-400 mt-1">
                    Size: {methods.longPolling.responseSize} bytes
                  </div>
                </div>
                <div className="bg-blue-500/20 border border-blue-500/50 rounded p-3">
                  <div className="text-sm text-blue-200">
                    ℹ️ Server holds connection for{" "}
                    {methods.longPolling.holdTime}, responds when data available
                  </div>
                </div>
              </div>
            )}

            {activeMethod === "sse" && (
              <div className="space-y-4">
                <div>
                  <h4 className="text-sm font-semibold text-orange-400 mb-2">
                    Initial SSE Request:
                  </h4>
                  <pre className="text-xs bg-slate-900 p-3 rounded overflow-x-auto text-green-400">
                    {methods.sse.request}
                  </pre>
                  <div className="text-xs text-slate-400 mt-1">
                    Size: {methods.sse.requestSize} bytes (one-time)
                  </div>
                </div>
                <div>
                  <h4 className="text-sm font-semibold text-orange-400 mb-2">
                    Server Event Stream:
                  </h4>
                  <pre className="text-xs bg-slate-900 p-3 rounded overflow-x-auto text-green-400">
                    {methods.sse.event}
                  </pre>
                  <div className="text-xs text-slate-400 mt-1">
                    Size: ~{methods.sse.eventSize} bytes per event
                  </div>
                </div>
                <div className="bg-blue-500/20 border border-blue-500/50 rounded p-3">
                  <div className="text-sm text-blue-200">
                    ℹ️ Connection stays open, server pushes events as they occur
                  </div>
                </div>
              </div>
            )}
          </div>

          {/* Connection Log */}
          <div className="bg-slate-800 rounded-lg p-6">
            <h3 className="text-xl font-bold mb-4">Connection Log</h3>
            <div className="space-y-2 max-h-96 overflow-y-auto font-mono text-xs">
              {connectionLog.length === 0 ? (
                <div className="text-slate-500 text-center py-8">
                  Click "Start Simulation" to see technical details
                </div>
              ) : (
                connectionLog.map((log) => (
                  <div
                    key={log.id}
                    className={`p-2 rounded ${
                      log.type === "handshake"
                        ? "bg-purple-500/20 text-purple-200"
                        : log.type === "success"
                        ? "bg-green-500/20 text-green-200"
                        : log.type === "request"
                        ? "bg-blue-500/20 text-blue-200"
                        : log.type === "data"
                        ? "bg-yellow-500/20 text-yellow-200"
                        : log.type === "empty"
                        ? "bg-red-500/20 text-red-200"
                        : log.type === "waiting"
                        ? "bg-orange-500/20 text-orange-200"
                        : "bg-slate-700 text-slate-300"
                    }`}
                  >
                    <div className="flex justify-between">
                      <span>{log.message}</span>
                      <span className="text-slate-400">{log.timestamp}</span>
                    </div>
                  </div>
                ))
              )}
            </div>
          </div>
        </div>

        {/* Bandwidth Comparison */}
        <div className="bg-slate-800 rounded-lg p-6">
          <h3 className="text-xl font-bold mb-4">Bandwidth Comparison</h3>
          <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
            {Object.entries(methods).map(([key, method]) => {
              const bytes = totalBytes[key as keyof typeof totalBytes];
              const kb = (bytes / 1024).toFixed(2);
              return (
                <div key={key} className="text-center">
                  <div
                    className={`${method.color} h-24 rounded-t-lg flex items-end justify-center pb-2`}
                    style={{ height: `${Math.max(96, bytes / 100)}px` }}
                  >
                    <span className="text-2xl font-bold">{kb}</span>
                  </div>
                  <div className="bg-slate-700 p-2 rounded-b-lg">
                    <div className="text-sm font-semibold">{method.name}</div>
                    <div className="text-xs text-slate-400">KB transferred</div>
                  </div>
                </div>
              );
            })}
          </div>
        </div>

        {/* Packet & Frame Breakdown */}
        {/* <div className="bg-slate-800 rounded-lg p-6 mt-6">
          <div className="flex flex-col md:flex-row md:items-center md:justify-between gap-2 mb-4">
            <h3 className="text-xl font-bold">Packet & Frame Breakdown</h3>
            <p className="text-sm text-slate-400">
              Layered view of what actually crosses the wire for{" "}
              {currentMethod.name}
            </p>
          </div>
          <div className="grid md:grid-cols-2 gap-4">
            {currentMethod.packets.map((stage) => (
              <div
                key={stage.title}
                className="bg-slate-900/70 border border-slate-700 rounded-lg p-4 shadow-inner"
              >
                <div className="flex items-center justify-between text-[11px] uppercase tracking-wide text-slate-400 mb-2">
                  <span
                    className={`px-2 py-0.5 rounded-full text-[10px] font-semibold ${
                      stage.direction === "client"
                        ? "bg-blue-500/20 text-blue-200"
                        : "bg-green-500/20 text-green-200"
                    }`}
                  >
                    {stage.direction === "client"
                      ? "Client → Server"
                      : "Server → Client"}
                  </span>
                  <span>{stage.layer}</span>
                  <span>{stage.bytes} bytes</span>
                </div>
                <div className="mb-3">
                  <div className="font-semibold">{stage.title}</div>
                  <p className="text-sm text-slate-400">{stage.description}</p>
                </div>
                <pre className="text-[11px] leading-relaxed bg-slate-950/70 p-3 rounded border border-slate-800 overflow-x-auto text-green-300 whitespace-pre-wrap">
                  {stage.sample}
                </pre>
              </div>
            ))}
          </div>
        </div>

        {/* Packet Capture Snapshot */}
        {/* <div className="bg-slate-800 rounded-lg p-6 mt-6">
          <div className="flex flex-col md:flex-row md:items-center md:justify-between gap-2 mb-4">
            <h3 className="text-xl font-bold">Packet Capture Snapshot</h3>
            <p className="text-sm text-slate-400">
              Representative frames captured while{" "}
              {currentMethod.name.toLowerCase()} is active
            </p>
          </div>
          <div className="overflow-x-auto border border-slate-700 rounded-lg mb-4">
            <table className="min-w-full text-sm">
              <thead className="bg-slate-900 text-slate-300 uppercase text-xs tracking-wide">
                <tr>
                  <th className="px-3 py-2 text-left">Time (s)</th>
                  <th className="px-3 py-2 text-left">Source → Destination</th>
                  <th className="px-3 py-2 text-left">Protocol</th>
                  <th className="px-3 py-2 text-left">Length</th>
                  <th className="px-3 py-2 text-left">Info</th>
                </tr>
              </thead>
              <tbody>
                {currentMethod.captures.map((entry) => (
                  <tr
                    key={entry.id}
                    className="odd:bg-slate-900/60 even:bg-slate-900/30 border-b border-slate-800"
                  >
                    <td className="px-3 py-2 font-mono text-xs">
                      {entry.time}
                    </td>
                    <td className="px-3 py-2">
                      <span
                        className={`px-2 py-0.5 text-[10px] rounded-full mr-2 ${
                          entry.direction === "client"
                            ? "bg-blue-500/20 text-blue-200"
                            : "bg-green-500/20 text-green-200"
                        }`}
                      >
                        {entry.direction === "client" ? "Tx" : "Rx"}
                      </span>
                      {entry.source} → {entry.destination}
                    </td>
                    <td className="px-3 py-2">{entry.protocol}</td>
                    <td className="px-3 py-2 font-mono text-xs">
                      {entry.size} B
                    </td>
                    <td className="px-3 py-2 text-slate-300">{entry.info}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="grid md:grid-cols-2 gap-4">
            {currentMethod.captures.map((entry) => (
              <div
                key={`${entry.id}-layers`}
                className="bg-slate-900/60 rounded-lg border border-slate-700 p-4"
              >
                <div className="text-sm font-semibold mb-3">
                  Layer breakdown for {entry.protocol} ({entry.size} bytes)
                </div>
                <div className="space-y-2">
                  {entry.layerBreakdown.map((slice) => (
                    <div key={slice.layer}>
                      <div className="flex justify-between text-xs text-slate-400">
                        <span>{slice.layer}</span>
                        <span>{slice.bytes} B</span>
                      </div>
                      <div className="h-2 bg-slate-800 rounded overflow-hidden">
                        <div
                          className="h-full bg-gradient-to-r from-sky-500 to-blue-500"
                          style={{
                            width: `${Math.min(
                              100,
                              (slice.bytes / entry.size) * 100
                            )}%`,
                          }}
                        />
                      </div>
                      <p className="text-xs text-slate-500 mt-1">
                        {slice.description}
                      </p>
                    </div>
                  ))}
                </div>
              </div>
            ))}
          </div>
        </div> */}

        {/* Layer Analysis */}
        {/* <div className="bg-slate-800 rounded-lg p-6 mt-6">
          <h3 className="text-xl font-bold mb-4">Layer Analysis</h3>
          <p className="text-sm text-slate-400 mb-6">
            Aggregate bytes per OSI layer for{" "}
            <span className="font-semibold text-white">
              {currentMethod.name}
            </span>
          </p>
          <div className="space-y-4">
            {layerSummaryWithPercent.map((slice) => (
              <div
                key={slice.layer}
                className="bg-slate-900/60 rounded-lg border border-slate-700 p-4"
              >
                <div className="flex justify-between text-sm mb-2">
                  <div>
                    <div className="font-semibold">{slice.layer}</div>
                    <div className="text-slate-400 text-xs">
                      {slice.description}
                    </div>
                  </div>
                  <div className="text-right">
                    <div className="font-mono text-sm">{slice.bytes} B</div>
                    <div className="text-xs text-slate-400">
                      {slice.percent}%
                    </div>
                  </div>
                </div>
                <div className="h-3 bg-slate-800 rounded overflow-hidden">
                  <div
                    className="h-full bg-gradient-to-r from-emerald-400 to-cyan-500"
                    style={{ width: `${slice.percent}%` }}
                  />
                </div>
              </div>
            ))}
          </div>
        </div> */}

        {/* Interactive Packet Capture & Layer Stack */}
        <div className="mt-8 bg-slate-900/40 rounded-2xl border border-slate-700 p-6">
          <div className="flex flex-col gap-2 mb-6 text-center">
            <h2 className="text-2xl font-bold">Packet Capture & Layer Stack</h2>
            <p className="text-slate-400 text-sm">
              Live capture-style feed with drill-down into TCP/IP, HTTP,
              WebSocket, and SSE layers
            </p>
          </div>
          <div className="grid lg:grid-cols-2 gap-6">
            <div className="bg-slate-900 rounded-xl p-5 border border-slate-700">
              <h3 className="text-lg font-semibold mb-4 flex items-center gap-2">
                <Activity className="w-5 h-5" />
                Packet Capture
              </h3>
              <div className="space-y-2 max-h-[520px] overflow-y-auto">
                {packets.length === 0 ? (
                  <div className="text-slate-500 text-center py-10">
                    Click "Start Simulation" to begin capturing packets
                  </div>
                ) : (
                  packets.map((packet) => (
                    <button
                      key={packet.id}
                      onClick={() => setSelectedPacket(packet)}
                      className={`w-full text-left p-3 rounded border transition-all ${
                        selectedPacket?.id === packet.id
                          ? "bg-slate-700 border-blue-400"
                          : "bg-slate-800 border-transparent hover:bg-slate-700/60"
                      }`}
                    >
                      <div className="flex items-center justify-between mb-1">
                        <div className="flex items-center gap-2">
                          {packet.direction === "request" ? (
                            <ArrowRight className="w-4 h-4 text-blue-400" />
                          ) : (
                            <ArrowLeft className="w-4 h-4 text-green-400" />
                          )}
                          <span className="font-semibold text-sm">
                            {packet.type}
                          </span>
                        </div>
                        <span className="text-xs text-slate-400">
                          {packet.timestamp}
                        </span>
                      </div>
                      <div className="flex justify-between text-xs text-slate-400">
                        <span>
                          {packet.direction === "request"
                            ? "Client → Server"
                            : "Server → Client"}
                        </span>
                        <span className="font-mono text-yellow-300">
                          {packet.data.totalSize} bytes
                        </span>
                      </div>
                    </button>
                  ))
                )}
              </div>
            </div>
            <div className="bg-slate-900 rounded-xl p-5 border border-slate-700">
              <h3 className="text-lg font-semibold mb-4 flex items-center gap-2">
                <Layers className="w-5 h-5" />
                Layer Analysis
              </h3>
              <div className="max-h-[520px] overflow-y-auto">
                {selectedPacket ? (
                  renderPacketLayers(selectedPacket)
                ) : (
                  <div className="text-slate-500 text-center py-16">
                    Select a packet to explore each OSI layer
                    <div className="mt-4 text-sm space-y-2">
                      <div className="flex items-center gap-2 justify-center">
                        <div className="w-4 h-4 bg-blue-500 rounded" />
                        <span>Network (IP)</span>
                      </div>
                      <div className="flex items-center gap-2 justify-center">
                        <div className="w-4 h-4 bg-green-500 rounded" />
                        <span>Transport (TCP)</span>
                      </div>
                      <div className="flex items-center gap-2 justify-center">
                        <div className="w-4 h-4 bg-yellow-500 rounded" />
                        <span>Application (HTTP)</span>
                      </div>
                      <div className="flex items-center gap-2 justify-center">
                        <div className="w-4 h-4 bg-purple-500 rounded" />
                        <span>Realtime Layer (WebSocket/SSE)</span>
                      </div>
                    </div>
                  </div>
                )}
              </div>
            </div>
          </div>
          <div className="mt-6 grid md:grid-cols-3 gap-4 text-sm">
            <div className="bg-purple-500/15 border border-purple-500/40 rounded-lg p-4">
              <h4 className="font-semibold text-purple-300 mb-2">
                WebSocket Efficiency
              </h4>
              <p className="text-slate-300">
                After the single HTTP upgrade, each frame adds just 2 bytes of
                header on top of TCP/IP.
              </p>
            </div>
            <div className="bg-blue-500/15 border border-blue-500/40 rounded-lg p-4">
              <h4 className="font-semibold text-blue-300 mb-2">
                Polling Overhead
              </h4>
              <p className="text-slate-300">
                Every poll repeats the TCP handshake and ~180 byte HTTP headers
                even when no data arrives.
              </p>
            </div>
            <div className="bg-orange-500/15 border border-orange-500/40 rounded-lg p-4">
              <h4 className="font-semibold text-orange-300 mb-2">
                SSE Simplicity
              </h4>
              <p className="text-slate-300">
                Text-based events stream over a persistent HTTP response, ideal
                for server-to-client pushes.
              </p>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
};

export default RealtimeDemo;
