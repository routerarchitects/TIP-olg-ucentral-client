# Technical Specification: uCentral Client Daemon

This document details the code layout, interface signatures, data structures, and protocol contracts for the Go-based uCentral Client daemon (`TIP-olg-ucentral-client`).

---

## 1. Project Directory Structure

The project follows standard Go layout guidelines:

```text
TIP-olg-ucentral-client/
├── go.mod
├── go.sum
├── HIGH_LEVEL_DESIGN.md
├── REQUIREMENTS.md
├── SPEC.md
├── TDD.md
├── README.md
├── cmd/
│   └── ucentral-client/
│       └── main.go                 # App entrypoint & configuration setup
└── pkg/
    ├── contracts/                  # Shared protocol definitions & structures
    │   ├── rpc.go                  # JSON-RPC 2.0 messages & error codes
    │   ├── envelopes.go            # NATS messages (Configure, Action, Result)
    │   └── enums.go                # Result states and connection enums
    ├── config/                     # Application configuration
    │   └── config.go               # Configuration structs (Cloud, NATS, Queues)
    ├── queues/                     # Priority queues, buffers, & scheduler
    │   ├── scheduler.go            # Priority Outbound WebSocket Scheduler
    │   ├── buffer.go               # Bounded Ring Buffer
    │   ├── coalescer.go            # State message coalescer (last-write-wins)
    │   ├── results.go              # High-priority bounded result buffer & NATS Dispatch Buffer
    │   └── hysteresis.go           # Backpressure control and utilization monitor
    ├── reqmgr/                     # Request Manager & Cache
    │   ├── manager.go              # Request lifecycle coordinator
    │   ├── transaction.go          # Transaction state machine
    │   ├── cache.go                # TTL-based transaction cache
    │   └── store.go                # Durable persistent operation store (e.g. SQLite/JSON)
    ├── websocket/                  # Cloud WebSocket connection loop
    │   ├── client.go               # WebSocket reader & writer
    │   └── handler.go              # JSON-RPC parser & dispatcher
    └── nats/                       # NATS connection & client wrapper
        ├── client.go               # NATS connection management & JetStream KV writes
        └── capabilities.go         # Capability discovery Unix socket & cache
```

---

## 2. Phase-by-Phase Technical Specifications

---

### Epic 1: Scaffold & Base Types

#### PR 1.1: Project Skeleton & Shared Contracts
*   **Target File:** `pkg/contracts/rpc.go`, `pkg/contracts/envelopes.go`, `pkg/contracts/enums.go`
*   **JSON-RPC Structures (`pkg/contracts/rpc.go`):**
    ```go
    package contracts

    import "encoding/json"

    // Standard JSON-RPC 2.0 Error Codes
    const (
    	ErrParse             = -32700
    	ErrInvalidRequest    = -32600
    	ErrMethodNotFound    = -32601
    	ErrInvalidParams     = -32602
    	ErrInternal          = -32603 // Maps to Internal / Busy
    )

    // Application Sub-codes (returned in JSON-RPC error.data.application_code)
    const (
    	ErrAppFailure          = 1
    	ErrTimeout             = 2
    	ErrServiceUnavailable  = 3
    	ErrValidationFailed    = 4
    	ErrRollbackSuccess     = 5
    	ErrRollbackFailed      = 6

    )

    type JSONRPCRequest struct {
    	JSONRPC string          `json:"jsonrpc"`
    	Method  string          `json:"method"`
    	Params  json.RawMessage `json:"params"`
    	ID      json.RawMessage `json:"id,omitempty"`
    }

    type JSONRPCResponse struct {
    	JSONRPC string          `json:"jsonrpc"`
    	Result  json.RawMessage `json:"result,omitempty"`
    	Error   *JSONRPCError   `json:"error,omitempty"`
    	ID      json.RawMessage `json:"id"`
    }

    type JSONRPCError struct {
    	Code    int             `json:"code"`
    	Message string          `json:"message"`
    	Data    json.RawMessage `json:"data,omitempty"`
    }

    // CloudCompressedConfigureRequest represents the outer wrapper for a compressed config.
    // Compression Contract:
    // * The decoded and zlib-decompressed bytes of Compress64 must be reparsed as a CloudConfigureRequest.
    // * compress_sz must match the exact decompressed byte count.
    // * Decompression must abort if the output exceeds 10MB.
    // * Invalid base64 or zlib data MUST return Invalid Params.
    type CloudCompressedConfigureRequest struct {
    	Compress64 string `json:"compress_64"`
    	CompressSz uint32 `json:"compress_sz"`
    }

    // CloudConfigureRequest represents the incoming configure params.
    // Schedule Contract:
    // * The OLG client currently supports only immediate configuration application.
    // * A missing or zero `when` value is accepted. A non-zero future `when` value MUST
    // * be rejected as unsupported rather than silently ignored. This is a deliberate OLG compatibility limitation.
    type CloudConfigureRequest struct {
        Serial     string          `json:"serial"`
        UUID       int64           `json:"uuid"`
        When       int64           `json:"when,omitempty"`
        Config     json.RawMessage `json:"config,omitempty"`
        Compress64 string          `json:"compress_64,omitempty"` // Base64+zlib compressed payload
        CompressSz uint32          `json:"compress_sz,omitempty"` // Original uncompressed size
    }

    type ConfigureRejectedParameter struct {
    	Parameter    json.RawMessage `json:"parameter"`
    	Reason       string          `json:"reason"`
    	Substitution json.RawMessage `json:"substitution,omitempty"`
    }

    type CloudConfigureResultStatus struct {
    	Error    int                          `json:"error"`
    	Text     string                       `json:"text"`
    	When     int64                        `json:"when,omitempty"`
    	Rejected []ConfigureRejectedParameter `json:"rejected,omitempty"`
    }

    // CloudConfigureResponse defines the success/status response expected by the gateway.
    // The Request Manager must translate the internal ResultEnvelope into this structure.
    type CloudConfigureResponse struct {
    	Serial string                     `json:"serial"`
    	UUID   int64                     `json:"uuid"`
    	Status CloudConfigureResultStatus `json:"status"`
    }

    // Reboot Schedule Contract:
    // * Only an absent or zero `when` is accepted. Any non-zero `when` value MUST
    // * be rejected as unsupported rather than silently ignored. This is a deliberate OLG compatibility limitation.
    type CloudRebootRequest struct {
    	Serial string `json:"serial"`
    	When   int64  `json:"when,omitempty"`
    }

    type CloudRebootStatus struct {
    	Error int    `json:"error"`
    	Text  string `json:"text"`
    	When  int64  `json:"when"`
    }

    type CloudRebootResponse struct {
    	Serial string            `json:"serial"`
    	Status CloudRebootStatus `json:"status"`
    }

    // Factory Contract:
    // * Only an absent or zero `when` is accepted. Any non-zero `when` value MUST
    // * be rejected as unsupported rather than silently ignored. This is a deliberate OLG compatibility limitation.
    // * keep_redirector must be provided in the JSON and must be exactly 0 or 1. Missing or invalid values MUST return Invalid Params.
    type CloudFactoryRequest struct {
    	Serial         string `json:"serial"`
    	KeepRedirector *int   `json:"keep_redirector"` // Pointer used to distinguish missing from 0
    	When           int64  `json:"when,omitempty"`
    }

    type CloudFactoryStatus struct {
    	Error int    `json:"error"`
    	Text  string `json:"text"`
    	When  int64  `json:"when"`
    }

    type CloudFactoryResponse struct {
    	Serial string             `json:"serial"`
    	Status CloudFactoryStatus `json:"status"`
    }

    // Diagnostic Command Structures:

    // CloudUpgradeRequest represents the incoming upgrade params.
    type CloudUpgradeRequest struct {
        Serial      string `json:"serial"`
        URI         string `json:"uri"`
        FWsignature string `json:"FWsignature,omitempty"`
        When        int64  `json:"when,omitempty"`
    }

    // CloudUpgradeStatus standard error meanings:
    // 0: Accepted/started
    // 1: Firmware invalid or rejected
    // 2: Required signature absent
    type CloudUpgradeStatus struct {
        Error int    `json:"error"`
        Text  string `json:"text"`
        When  int64  `json:"when"`
    }

    // CloudUpgradeResponse represents the immediate "started" response expected by OWGW.
    type CloudUpgradeResponse struct {
        Serial string             `json:"serial"`
        Status CloudUpgradeStatus `json:"status"`
    }

    // CloudUpgradeProgressNotification represents the full JSON-RPC notification payload (Optional OLG extension).
    // It must only be sent when the connected gateway explicitly advertises support for that extension.
    // The original JSON-RPC ID is included in the params so the Cloud can correlate it.
    type CloudUpgradeProgressNotification struct {
        JSONRPC string                                       `json:"jsonrpc"` // Must be "2.0"
        Method  string                                       `json:"method"`  // E.g. "upgrade_progress"
        Params  CloudUpgradeProgressNotificationParams       `json:"params"`
    }

    type CloudUpgradeProgressNotificationParams struct {
        Serial      string          `json:"serial"`
        ID          json.RawMessage `json:"id"` // Original Cloud JSON-RPC ID
        OperationID string          `json:"operation_id"`
        Stage       string          `json:"stage"`
        Status      string          `json:"status"`
        Message     string          `json:"message"`
    }

    type CloudTraceRequest struct {
    	Serial    string `json:"serial"`
    	When      int64  `json:"when,omitempty"`
    	Duration  *int   `json:"duration,omitempty"`
    	Packets   *int   `json:"packets,omitempty"`
    	Network   string `json:"network,omitempty"`
    	Interface string `json:"interface,omitempty"`
    	URI       string `json:"uri,omitempty"`
    }
    type CloudTraceStatus struct {
    	Error int    `json:"error"`
    	Text  string `json:"text"`
    	When  int64  `json:"when,omitempty"`
    }
    type CloudTraceResponse struct {
    	Serial string           `json:"serial"`
    	Status CloudTraceStatus `json:"status"`
    }

    type CloudPingRequest struct {
    	Serial string `json:"serial"`
    }
    type CloudPingResponse struct {
    	Serial        string `json:"serial"`
    	UUID          int64  `json:"uuid"`
    	DeviceUTCTime int64  `json:"deviceUTCTime"`
    }

    type CloudLedsRequest struct {
    	Serial   string `json:"serial"`
    	When     int64  `json:"when,omitempty"`
    	Duration *int   `json:"duration,omitempty"`
    	Pattern  string `json:"pattern"`
    }
    type CloudLedsStatus struct {
    	Error int    `json:"error"`
    	Text  string `json:"text"`
    }
    type CloudLedsResponse struct {
    	Serial string          `json:"serial"`
    	Status CloudLedsStatus `json:"status"`
    }

    // CloudTelemetryRequest stream configuration.
    // Validation rules:
    // - Interval: integer from 0 through 60 (0 stops the stream).
    // - Types: exactly 1 entry. The only supported type is "dhcp".
    type CloudTelemetryRequest struct {
    	Serial   string   `json:"serial"`
    	Interval *int     `json:"interval,omitempty"`
    	Types    []string `json:"types,omitempty"`
    }
    type CloudTelemetryStatus struct {
    	Error int    `json:"error"`
    	Text  string `json:"text"`
    }
    type CloudTelemetryResponse struct {
    	Serial string               `json:"serial"`
    	Status CloudTelemetryStatus `json:"status"`
    }

    type CloudTelemetryEvent struct {
    	JSONRPC string `json:"jsonrpc"`
    	Method  string `json:"method"`
    	Params  struct {
    		Serial string          `json:"serial"`
    		Data   json.RawMessage `json:"data"`
    	} `json:"params"`
    }

    type CloudRemoteAccessRequest struct {
    	Method  string `json:"method,omitempty"` // Must be validated as "rtty"
    	Serial  string `json:"serial"`
    	Token   string `json:"token"`
    	ID      string `json:"id"`
    	Server  string `json:"server"`
    	Port    int    `json:"port"`
    	User    string `json:"user,omitempty"`
    	Timeout *int   `json:"timeout,omitempty"`
    }
    type CloudRemoteAccessStatus struct {
    	Error int             `json:"error"`
    	Text  string          `json:"text"`
    	Meta  json.RawMessage `json:"meta,omitempty"`
    }
    type CloudRemoteAccessResponse struct {
    	Serial string                  `json:"serial"`
    	Status CloudRemoteAccessStatus `json:"status"`
    }

    // Certupdate Contract:
    // * Validate base64 syntax and calculate the decoded payload size using a bounded decoder.
    // * Reject decoded payloads exceeding 2 MB.
    // * The client must not unpack, inspect, persist, or log the certificate archive.
    type CloudCertupdateRequest struct {
    	Serial       string `json:"serial"`
    	Certificates string `json:"certificates"`
    }
    type CloudCertupdateStatus struct {
    	Error int    `json:"error"`
    	Txt   string `json:"txt"`
    }
    type CloudCertupdateResponse struct {
    	Serial string                `json:"serial"`
    	Status CloudCertupdateStatus `json:"status"`
    }

    type CloudReenrollRequest struct {
    	Serial string `json:"serial"`
    	When   int64  `json:"when,omitempty"`
    }
    type CloudReenrollStatus struct {
    	Error int    `json:"error"`
    	Txt   string `json:"txt"`
    }
    type CloudReenrollResponse struct {
    	Serial string              `json:"serial"`
    	Status CloudReenrollStatus `json:"status"`
    }

    type CloudScriptRequest struct {
    	Serial    string `json:"serial"`
    	Type      string `json:"type"`
    	Script    string `json:"script,omitempty"` // Must be strictly validated as base64
    	Timeout   *int   `json:"timeout,omitempty"`
    	URI       string `json:"uri,omitempty"`
    	Signature string `json:"signature,omitempty"`
    	When      int64  `json:"when,omitempty"`
    }
    type CloudScriptStatus struct {
    	Error    int    `json:"error"`
    	Result64 string `json:"result_64,omitempty"`
    	ResultSz *int   `json:"result_sz,omitempty"`
    	Result   string `json:"result,omitempty"`
    }
    type CloudScriptResponse struct {
    	Serial string            `json:"serial"`
    	Status CloudScriptStatus `json:"status"`
    }

    // State Message Contracts (OpenWiFi State Schema)
    type UnitMemory struct {
    	Total    uint64 `json:"total"`
    	Free     uint64 `json:"free"`
    	Cached   uint64 `json:"cached"`
    	Buffered uint64 `json:"buffered"`
    }

    type UnitState struct {
    	Load        []float64  `json:"load,omitempty"`
    	CPULoad     []int      `json:"cpu_load,omitempty"`
    	Memory      UnitMemory `json:"memory"`
    	Uptime      uint64     `json:"uptime"`
    	Localtime   uint64     `json:"localtime"`
    	Boottime    uint64     `json:"boottime,omitempty"`
    	Temperature []float64  `json:"temperature,omitempty"`
    }

    type InterfaceCounters struct {
    	Collisions  uint64 `json:"collisions"`
    	Multicast   uint64 `json:"multicast"`
    	RxBytes     uint64 `json:"rx_bytes"`
    	RxPackets   uint64 `json:"rx_packets"`
    	RxErrors    uint64 `json:"rx_errors"`
    	RxDropped   uint64 `json:"rx_dropped"`
    	TxBytes     uint64 `json:"tx_bytes"`
    	TxPackets   uint64 `json:"tx_packets"`
    	TxErrors    uint64 `json:"tx_errors"`
    	TxDropped   uint64 `json:"tx_dropped"`
    }

    type InterfaceIPv4 struct {
    	Addresses  []string `json:"addresses"`
    	DHCPServer string   `json:"dhcp_server,omitempty"`
    	Leasetime  uint64   `json:"leasetime,omitempty"`
    }

    // InterfaceClient models observed L3 network neighbors deduplicated by MAC.
    // Filtered to exclude FAILED/INCOMPLETE states from ip -j neigh.
    type InterfaceClient struct {
    	MAC           string   `json:"mac"`
    	IPv4Addresses []string `json:"ipv4_addresses,omitempty"`
    	IPv6Addresses []string `json:"ipv6_addresses,omitempty"`
    	Ports         []string `json:"ports,omitempty"`
    	LastSeen      *uint64  `json:"last_seen,omitempty"` // Elapsed seconds since last activity was observed; omitted if unmeasurable (never Unix epoch)
    }

    // InterfaceIPv6Address conforms to the OpenWiFi state schema (#/$defs/interface.ipv6-address)
    // representing an IPv6 address/prefix assigned to the interface and its remaining delegation lifetime.
    type InterfaceIPv6Address struct {
    	Address string  `json:"address"`
    	Valid   *uint64 `json:"valid,omitempty"` // Remaining delegation validity in seconds; omitted if permanent/unbounded
    }

    // InterfaceIPv6Lease conforms to the OpenWiFi state schema (#/$defs/interface.ipv6-lease)
    // representing an active DHCPv6/SLAAC lease served by this interface.
    type InterfaceIPv6Lease struct {
    	Addresses []string `json:"addresses"`
    	Hostname  string   `json:"hostname,omitempty"`
    }

    type InterfaceState struct {
    	Name          string                 `json:"name"`
    	Location      string                 `json:"location,omitempty"`
    	Uptime        uint64                 `json:"uptime,omitempty"`
    	IPv4          *InterfaceIPv4         `json:"ipv4,omitempty"`
    	IPv6Addresses []InterfaceIPv6Address `json:"ipv6_addresses,omitempty"`
    	IPv6Leases    []InterfaceIPv6Lease   `json:"ipv6_leases,omitempty"`
    	DNSServers    []string               `json:"dns_servers,omitempty"`
    	NTPServer     string                 `json:"ntp_server,omitempty"`
    	Counters      InterfaceCounters      `json:"counters"`
    	DeltaCounters InterfaceCounters      `json:"delta_counters"`
    	Clients       []InterfaceClient      `json:"clients,omitempty"`
    	SSIDs         json.RawMessage        `json:"ssids,omitempty"`
    	MeshPath      json.RawMessage        `json:"mesh-path,omitempty"`
    }

    type PortLinkState struct {
    	Carrier bool   `json:"carrier"`
    	Speed   int    `json:"speed,omitempty"`
    	Duplex  string `json:"duplex,omitempty"`
    }

    type LinkStateSection struct {
    	Upstream   map[string]PortLinkState `json:"upstream"`
    	Downstream map[string]PortLinkState `json:"downstream"`
    }

    // DeviceState models the inner OpenWiFi router telemetry payload (params.state).
    // Device identity (serial) and active configuration version (uuid) reside strictly in the outer
    // wrapper (CloudStateParams on WebSocket, agentcore.StateEnvelope on NATS) to prevent inner/outer identity
    // mismatches and spurious zero/empty values (uuid: 0, serial: "").
    // Used for schema-complete structured modeling, local validation, and test assertions.
    type DeviceState struct {
    	Version    int                `json:"version"`
    	Unit       UnitState          `json:"unit"`
    	Interfaces []InterfaceState   `json:"interfaces"`
    	Radios     []json.RawMessage  `json:"radios"` // Initialized to [] for routers without wireless
    	LinkState  *LinkStateSection  `json:"link-state,omitempty"`
    	LLDPPeers  json.RawMessage    `json:"lldp-peers,omitempty"`
    }

    // CloudStateParams wraps the telemetry payload for WebSocket transmission to the Cloud Gateway.
    // State is forwarded as json.RawMessage (lossless validated JSON forwarding) after validating
    // well-formed JSON and stripping any rogue inner serial/uuid fields. This ensures zero data loss
    // and full forward-compatibility, preserving all schema-supported properties (e.g. ipv6_addresses objects,
    // ipv6_leases, ntp_server, wireless SSIDs, and mesh paths) and future schema extensions.
    type CloudStateParams struct {
    	Serial      string          `json:"serial"`
    	UUID        uint64          `json:"uuid"`
    	State       json.RawMessage `json:"state"`
    	RequestUUID string          `json:"request_uuid,omitempty"`
    }

    type CloudStateNotification struct {
    	JSONRPC string           `json:"jsonrpc"`
    	Method  string           `json:"method"`
    	Params  CloudStateParams `json:"params"`
    }

    type CloudRequestCommandRequest struct {
    	Serial      string `json:"serial"`
    	When        int64  `json:"when,omitempty"`
    	Message     string `json:"message"`
    	RequestUUID string `json:"request_uuid"`
    }
    ```

*   **NATS Envelope Structures (`pkg/contracts/envelopes.go`):**
    ```go
    package contracts

    import "encoding/json"

    type ConfigureCommand struct {
        Version     string          `json:"version"`
        RPCID string          `json:"rpc_id"`
        Target      string          `json:"target"`
        UUID        string          `json:"uuid"`
        KVBucket    string          `json:"kv_bucket"`
        KVKey       string          `json:"kv_key"`
        Timestamp   string          `json:"timestamp"`
    }

    func (c *ConfigureCommand) Validate() error

    type ActionCommand struct {
    	Version     string          `json:"version"`
    	RPCID string          `json:"rpc_id"`
    	Target      string          `json:"target"`
    	CommandType string          `json:"command_type"`
    	Action      string          `json:"action"`
    	Payload     json.RawMessage `json:"payload"`
    	Timestamp   string          `json:"timestamp"`
    }

    // Validate enforces that all required fields are present.
    // The shared agentcore NATS envelopes do not carry operation_id.
    // Upgrade operation identity is maintained locally in OperationStore.
    // Generic downstream upgrade status is correlated with the single locally active upgrade record.
    func (c *ActionCommand) Validate() error


    // DeviceCapabilities represents the parsed result of a capabilities query.
    type DeviceCapabilities struct {
        Capabilities json.RawMessage `json:"capabilities"`
        Firmware     string          `json:"firmware"`
    }

    type DeviceStatus struct {
    	Version     string          `json:"version"`
    	RPCID string          `json:"rpc_id,omitempty"`
    	Target      string          `json:"target"`
    	Operation string          `json:"operation,omitempty"`
    	Active    bool            `json:"active,omitempty"`
    	Stage     string          `json:"stage,omitempty"`
    	Status    string          `json:"status"`
    	Message   string          `json:"message,omitempty"`
    	Timestamp   string          `json:"timestamp"`
    }

    type ResultEnvelope struct {
    	Version     string          `json:"version"`
    	RPCID string          `json:"rpc_id"`
    	Target      string          `json:"target"`
    	CommandType string          `json:"command_type"`
    	UUID        string          `json:"uuid,omitempty"` // Omitted for Action
    	Result      ResultType      `json:"result"`
    	Message     string          `json:"message,omitempty"` // Optional. If omitted, implies no additional context beyond the result state.
    	Payload     json.RawMessage `json:"payload,omitempty"` // Command-specific data (e.g. latency, result_64)
    	Timestamp   string          `json:"timestamp"`
    }

    func (r *ResultEnvelope) Validate() error

    // Note: State wire envelopes reuse agentcore.StateEnvelope directly as the canonical type
    // (with Timestamp time.Time). The client reuses agentcore.StateEnvelope directly and does not define
    // a competing local envelope structure.


    type CloudDeviceStatusQuery struct {
    	Version       string `json:"version"`
    	RPCID string `json:"rpc_id"`
    	Target        string `json:"target"`
    	CommandType   string `json:"command_type"`
    	Action        string `json:"action"`
    	Timestamp     string `json:"timestamp"`
    }
    ```

*   **Enums (`pkg/contracts/enums.go`):**
    ```go
    package contracts

        type ResultType string

    const (
    	ResultSuccess        ResultType = "success"
    	ResultRejected       ResultType = "rejected"
    	ResultFailed         ResultType = "failure"
    	ResultTimeout        ResultType = "timeout"
    	ResultRolledBack     ResultType = "rolled_back"
    	ResultRollbackFailed ResultType = "rollback_failed"
    	ResultStale          ResultType = "stale"
    	ResultBusy           ResultType = "busy"
    	ResultUnsupported    ResultType = "unsupported"
    )

    type ConnectionState string

    const (
    	StateConnecting      ConnectionState = "connecting"
    	StateOperational     ConnectionState = "operational"
    	StateCloudDegraded   ConnectionState = "cloud_degraded"
    	StateNATSDegraded    ConnectionState = "nats_degraded"
    )

    type LinkState string

    const (
    	LinkConnecting LinkState = "connecting"
    	LinkConnected  LinkState = "connected"
    )

    type ConnectionStatus struct {
    	Cloud       LinkState
    	NATS        LinkState
    }

    // DeriveConnectionState evaluates the pure derived status from the independent loops.
    // It returns an error if any invalid/unrecognized string enum values are provided,
    // or if an architecturally impossible state combination is provided.
    //
    // Truth Table:
    // | Cloud        | NATS         | Returns               |
    // |--------------|--------------|-----------------------|
    // | Connecting   | Connecting   | StateConnecting       |
    // | Connecting   | Connected    | StateCloudDegraded    |
    // | Connected    | Connecting   | StateNATSDegraded     |
    // | Connected    | Connected    | StateOperational      |
    func DeriveConnectionState(cloud LinkState, nats LinkState) (ConnectionState, error)

    // Note on Impossible States:
    // Cloud and NATS link states are evaluated together to produce a composite ConnectionState.
    ```

---

#### PR 1.3: Shared Configuration Types
*   **Target File:** `pkg/config/config.go`
*   **Structures:**
    ```go
    package config

    type Config struct {
        Serial                    string      `json:"serial"`
        Cloud                     CloudConfig `json:"cloud"`
        NATS                      NATSConfig  `json:"nats"`
        Queues                    QueueConfig `json:"queues"`
    }

    type CloudTLSConfig struct {
        CAFile         string `json:"ca_file"`
        ClientCertFile string `json:"client_cert_file"`
        ClientKeyFile  string `json:"client_key_file"`
        ServerName     string `json:"server_name,omitempty"`
    }

    type CloudConfig struct {
        URL                           string         `json:"url"`
        ConnectTimeoutSeconds         int            `json:"connect_timeout_seconds"`
        WriteTimeoutSeconds           int            `json:"write_timeout_seconds"`
        PingIntervalSeconds           int            `json:"ping_interval_seconds"`
        PongTimeoutSeconds            int            `json:"pong_timeout_seconds"`
        StableSessionThresholdSeconds int            `json:"stable_session_threshold_seconds"`
        CompressionThresholdBytes     int            `json:"compression_threshold_bytes"` // Defines compression threshold mapped to permessage-deflate behavior
        MaxFrameSizeBytes             int            `json:"max_frame_size_bytes"`        // Maximum allowed size of an incoming frame (default 11MB)
        MaxConsecutiveFrameErrors     int            `json:"max_consecutive_frame_errors"` // Default 20
        TLS                           CloudTLSConfig `json:"tls"`
    }

    type NATSConfig struct {
        Servers               []string `json:"servers"`
        CredentialsFile       string   `json:"credentials_file"`
        CAFile                string   `json:"ca_file"`
        ClientCertFile        string   `json:"client_cert_file,omitempty"`
        ClientKeyFile         string   `json:"client_key_file,omitempty"`
        AllowInsecureLocalDev bool     `json:"allow_insecure_local_dev,omitempty"`
    }

    type QueueConfig struct {
        WSWriterCapacity      int `json:"ws_writer_capacity"`
        EmergencyCapacity     int `json:"emergency_capacity"`
        NATSPublishCapacity   int `json:"nats_publish_capacity"`
        CommandResultCapacity int `json:"command_result_capacity"`
        TelemetryCapacity     int `json:"telemetry_capacity"`
    }

    type CacheTTLConfig struct {
        Configure    int
        LEDs         int
        Reboot       int
        RemoteAccess int
        Factory      int
        Upgrade      int
        Certupdate   int
        Reenroll     int
        Script       int
        Default      int
    }

    // LoadCacheTTLConfigFromEnv parses the OLG_CACHE_TTL_* environment variables (including 
    // OLG_CACHE_TTL_CERTUPDATE, OLG_CACHE_TTL_REENROLL, and OLG_CACHE_TTL_SCRIPT) as Go durations,
    // applies the documented defaults if unset, and rejects malformed or negative durations.
    func LoadCacheTTLConfigFromEnv() (CacheTTLConfig, error)
    
    // TTLForMethod returns the configured TTL in seconds for a specific JSON-RPC method.
    func (c CacheTTLConfig) TTLForMethod(method string) int
    ```

---

### Epic 2: Traffic Queues & Priority Scheduler

#### PR 2.1: Priority Outbound Scheduler
*   **Target File:** `pkg/queues/scheduler.go`
*   **API & Core Structures:**
    ```go
    package queues

    import (
    	"context"
    	"sync"
    )

    type Priority int

    const (
    	PriorityHighest Priority = 0 // JSON-RPC command responses
    	PriorityHigh    Priority = 1 // Audit logs, crashlogs, health snapshots
    	PriorityMedium  Priority = 2 // Coalesced states
    	PriorityLow     Priority = 3 // Telemetry events, standard logs
    )

    type OutboundMessage struct {
    	SessionID string
    	Priority  Priority

    	// Payload ownership transfers to the scheduler after a successful Push.
    	// The producer must not modify or reuse the backing array afterward.
    	// Ownership transfers again to the caller of Next when the message is dequeued.
    	Payload   []byte
    }

    // OutboundScheduler defines the priority outbound queue interface.
    // - Pushes append the message to the corresponding priority queue.
    // - ALL PUSHES ARE STRICTLY NON-BLOCKING. If any queue (Priority 0, 1, 2, or 3) reaches its maximum capacity, Push() must immediately return ErrQueueFull. 
    // - Note on Ownership: The scheduler itself does not implement LIFO overwriting or FIFO dropping policies. Those rate-limiting policies are exclusively owned and executed by the upstream StateCoalescer and TelemetryRingBuffer before data is ever pushed to the scheduler.
    // - For Priority 0, if Push() returns ErrQueueFull, the caller must preserve the terminal transaction state and cached response, treat the WebSocket writer path as unhealthy, trigger path recovery, and record an overflow metric.
    // - For Priority 1, if Push() returns ErrQueueFull, the caller must return immediately, increment audit_delivery_failure, and must not generate another audit message.
    // - For Priority 2, if Push() returns ErrQueueFull, the caller must do nothing; the state remains in the upstream StateCoalescer for the next flush.
    // - For Priority 3, if Push() returns ErrQueueFull, the caller must drop the payload and record a dropped_by_reason.scheduler_full metric.
    // - Next() blocks until a message is available or the context is canceled.
    //   Highest priority messages (0) are selected first, but to prevent starvation of lower priorities,
    //   a strict yield mechanism is enforced: after 10 consecutive Priority 0 messages are yielded, 
    //   the scheduler must yield at least one available message from the lower queues (1, 2, or 3) 
    //   using a round-robin scan to prevent same-priority starvation among the lower queues.
    // - Context cancellation unblocks and terminates the affected Next() call. It does not shut down the scheduler.
    type OutboundScheduler interface {
    	// Push transfers ownership only when it returns nil.
    	// On error, ownership remains with the caller.
    	Push(msg OutboundMessage) error
    	Next(ctx context.Context) (OutboundMessage, error)
    }

    type PriorityScheduler struct {
    	mu           sync.Mutex
    	cond         *sync.Cond
    	queues       [4][]OutboundMessage
    	capacity     int // maximum entries for Priority 1, 2, and 3
    	emergencyCap int // maximum entries for the Priority 0 emergency queue
    }

    func NewPriorityScheduler(capacity int, emergencyCap int) *PriorityScheduler {
    	s := &PriorityScheduler{
    		capacity:     capacity,
    		emergencyCap: emergencyCap,
    	}
    	s.cond = sync.NewCond(&s.mu)
    	return s
    }

    func (s *PriorityScheduler) Push(msg OutboundMessage) error
    func (s *PriorityScheduler) Next(ctx context.Context) (OutboundMessage, error)
    ```

#### PR 2.2: Buffers, Coalescer & Telemetry Ring Buffer
*   **Target File:** `pkg/queues/buffer.go`, `pkg/queues/coalescer.go`, `pkg/queues/results.go`, `pkg/queues/hysteresis.go`
*   **Core Structures:**
    ```go
    package queues

    import (
    	"context"
    	"sync"
    )

    // TelemetryRingBuffer represents a bounded FIFO queue for low-priority telemetry
    type TelemetryRingBuffer struct {
    	mu       sync.Mutex
    	buffer   [][]byte
    	capacity int
    	head     int
    	tail     int
    	size     int
    }

    func NewTelemetryRingBuffer(capacity int) *TelemetryRingBuffer
    func (b *TelemetryRingBuffer) Push(payload []byte) (dropped bool)
    func (b *TelemetryRingBuffer) Pop() ([]byte, bool)

    // StateCoalescer implements last-write-wins in-memory state storage with generation tracking
    type StateSnapshot struct {
    	Payload    []byte
    	Generation uint64
    }

    type StateCoalescer struct {
    	mu          sync.Mutex
    	latestState []byte
    	generation  uint64
    	hasState    bool
    }

    func NewStateCoalescer() *StateCoalescer
    func (c *StateCoalescer) Update(payload []byte)
    func (c *StateCoalescer) Peek() (StateSnapshot, bool)
    func (c *StateCoalescer) Commit(generation uint64) bool

    // NATSDispatchBuffer buffers commands headed for NATS. Rejects immediately when full.
    // - It provides fail-fast behavior for the Request Manager, which must peek at the connection state
    // before calling Push(), returning local_service_unavailable if NATS is connecting.
    type NATSDispatchBuffer struct {
    	ch chan []byte
    }

    func NewNATSDispatchBuffer(capacity int) *NATSDispatchBuffer
    func (d *NATSDispatchBuffer) Push(payload []byte) error
    func (d *NATSDispatchBuffer) Pop(ctx context.Context) ([]byte, error)

    // ErrQueueFull is returned when a push fails due to the non-blocking capacity limit.
    var ErrQueueFull = errors.New("queue is at maximum capacity")

    // CommandResultQueue acts as a bounded, high-priority ingress buffer for JSON-RPC 
    // command execution results arriving from the downstream NATS agents.
    type CommandResultQueue struct {
    	mu       sync.Mutex
    	items    [][]byte
    	capacity int
    }

    func NewCommandResultQueue(capacity int) *CommandResultQueue
    func (q *CommandResultQueue) Push(payload []byte) error
    func (q *CommandResultQueue) Pop() ([]byte, bool)
    func (q *CommandResultQueue) Utilization() float64

    // UtilizationProvider allows generic monitoring of queue saturation
    type UtilizationProvider interface {
        Utilization() float64
    }

    // HysteresisMonitor tracks backpressure state using high/low watermarks
    type HysteresisMonitor struct {
        mu           sync.Mutex
        provider     UtilizationProvider
        isThrottled  bool
        upperPercent float64
        lowerPercent float64
    }
    
    func NewHysteresisMonitor(provider UtilizationProvider, upper, lower float64) *HysteresisMonitor
    func (m *HysteresisMonitor) IsThrottled() bool
    ```

**Command Result Queue Lifecycle & Ownership Rules:**
*   **Ownership:** The queue is populated (`Push`) by the asynchronous NATS Subscriber goroutines. It is consumed (`Pop`) exclusively by a dedicated Request Manager processing loop. The Request Manager must correlate the NATS result, transition the transaction state, release any held locks, cache the final response, and then push the finalized JSON-RPC response payload into the Priority 0 Outbound Scheduler.
* **Overflow Policy (Exceptional Local Delivery Failure):** Before attempting to enqueue a command result, the NATS subscriber must decode the existing `ResultEnvelope` sufficiently to obtain its `rpc_id`, command type, and subject context. It then calls `CommandResultQueue.Push(payload)`.

If `Push()` returns `ErrQueueFull`, the subscriber must not silently discard the correlated result or wait for the transaction timeout. Using the already-extracted `rpc_id`, it must:
1. Record the `command_result_overflow` metric.
2. Log the correlation ID, command type, and NATS subject.
3. Pass the exact, original JSON response payload into the normal `RequestManager.Complete()` or `Fail()` methods to finalize the transaction according to the true device outcome.

The Request Manager MUST NOT rewrite the transaction state to Failed and MUST NOT cache a generated `-32603` failure. The exact original downstream response remains preserved in the `TransactionCache` under the original Cloud session key. It must not be automatically replayed to a newly connected Cloud session merely because that session reuses the same JSON-RPC ID. Cross-session recovery requires an explicit status query, `operation_id`, or another defined recovery mechanism.

If the result payload cannot be decoded or its `rpc_id` does not match an active transaction, it may be discarded only after logging and metric emission.
*   **Telemetry and Log Throttling (Activation & Release):** The Main loop uses the `HysteresisMonitor` to check `IsThrottled()` before processing telemetry or standard logs.
    *   **Activation:** If `CommandResultQueue.Utilization() >= 0.90` (90% capacity, e.g., 45/50 items), the monitor engages throttling, pausing all reads of both telemetry and standard logs from the `TelemetryRingBuffer` (which is shared by both streams).
    *   **Release:** Throttling remains engaged until `CommandResultQueue.Utilization() <= 0.50` (queue drops to 50% capacity), preventing rapid toggling, at which point telemetry and log forwarding resumes.

---

### Epic 3: Request Manager & Caching

#### PR 3.1: Transaction State Machine & Manager
*   **Target File:** `pkg/reqmgr/transaction.go`, `pkg/reqmgr/manager.go`
*   **Core Structures:**
    ```go
    package reqmgr

    import (
    	"context"
    	"encoding/json"
    	"sync"
    	"time"
    )

    // TransactionState represents the lifecycle phase of a request.
    // The Request Manager API must strictly enforce the following valid transitions:
    // 
    // | Current State         | Allowed Next States                |
    // |-----------------------|------------------------------------|
    // | TxCreated             | TxPreparingDispatch, TxFailed      |
    // | TxPreparingDispatch   | TxPendingPublish, TxFailed         |
    // | TxPendingPublish      | TxInFlight, TxFailed               |
    // | TxInFlight            | TxCompleted, TxFailed, TxTimedOut  |
    //
    // Any attempt to transition an unknown/missing transaction, or to perform an
    // illegal transition (e.g., TxCreated directly to TxCompleted, or calling
    // Fail() on a transaction that is already in a terminal state) must be 
    // rejected by the API returning an error, and logged as an internal assertion failure.
    type TransactionState int

    const (
    	TxCreated TransactionState = iota
    	TxPreparingDispatch
    	TxPendingPublish
    	TxInFlight
    	TxCompleted
    	TxFailed
    	TxTimedOut
    )

    type Transaction struct {
    	RPCID    string
    	CloudSessionID   string
    	CloudRPCID       json.RawMessage
    	RequestKey       string // sessionID:typedCanonicalID (e.g. "session-uuid:n:42")
    	RespondToCloud   bool
    	Method           string
    	State            TransactionState
    	CreatedAt        time.Time
    	TimeoutDuration  time.Duration
    	DispatchDeadline time.Time
    	DispatchTimer    *time.Timer
    	Cancel           context.CancelFunc
    }

    // DispatchItem represents a payload waiting in the internal dispatch buffer.
    // The consumer MUST verify that time.Now() is before the transaction's DispatchDeadline,
    // the transaction still exists, and the transaction is still in TxPendingPublish state
    // before calling NATS Publish.
    type DispatchItem struct {
    	RPCID string
    	Payload       []byte
    }

    type DefaultRequestManager struct {
    	mu                          sync.Mutex
    	dispatchTimeout             time.Duration           // Bounded deadline for TxPreparingDispatch and TxPendingPublish (from OLG_TIMEOUT_DISPATCH)
    	transactionsByRPCID map[string]*Transaction // Key: RPCID
    	activeCloudRequests         map[string]string       // Key: RequestKey, Value: RPCID
    	stateLock                   sync.Mutex              // Enforces serialized state-changing commands
    	activeStateTx               string                  // RPCID or OperationID holding the state lock
    	cache                       *TransactionCache
    	cacheTTLConfig              CacheTTLConfig
    	scheduler                   *PriorityScheduler
    	store                       OperationStore
    	pendingReplies              map[string][]byte       // Key: RPCID
    }

    // CanonicalRequestKey formats the session ID and raw JSON-RPC ID into a strongly-typed string (e.g., "session-uuid:n:42", or "session-uuid:<generated-uuid>" for notifications)
    // to strictly prevent collisions across numeric/string IDs, and different Cloud sessions. The method is intentionally stripped, meaning
    // duplicate IDs across different methods (e.g. configure id=42 and ping id=42) will be properly rejected. This key MUST be used by
    // activeCloudRequests, TransactionCache, duplicate-active detection, and completed-response replay.
    func CanonicalRequestKey(sessionID string, id json.RawMessage) (string, error)

    func NewRequestManager(dispatchTimeout time.Duration, cacheTTLConfig CacheTTLConfig, cache *TransactionCache, scheduler *PriorityScheduler, store OperationStore, maxConcurrentRequests int, sweeperTTL time.Duration, activeRecordLimit int) (*DefaultRequestManager, error)
    
    // CreateTransaction creates a new transaction.
    // The Request Manager must canonicalize the incoming Cloud JSON-RPC ID and enforce the following order:
    // 1. If a valid, unexpired entry exists in the TransactionCache, replay it and do NOT create a transaction.
    // 2. If the RequestKey matches an active transaction in Created, PreparingDispatch, PendingPublish, or InFlight, reject with JSON-RPC -32603 busy.
    // 3. If isStateChanging is true:
    //    a. If respondToCloud is false (JSON-RPC notification), reject the request immediately. State-changing commands MUST have an ID.
    //    b. Check if the stateLock is available. If it is already held by another active transaction or background operation, reject with JSON-RPC -32603 busy.
    // 4. Otherwise, atomically acquire/reserve the stateLock (if isStateChanging), create the new transaction, and enter Created.
    // The cache lookup, active-map lookup, state-lock reservation, correlation ID generation, and transaction creation
    // must be performed atomically under one Request Manager synchronization boundary. To avoid deadlocks, the lock ordering
    // must be: acquire `DefaultRequestManager.mu` first, then call `TransactionCache.Get` (which acquires the cache RWMutex).
    // If respondToCloud is false (e.g. for notifications), the implementation MUST NOT insert an empty/null Cloud ID into activeCloudRequests or TransactionCache.
    // CreateTransaction records the configured downstream timeout duration, sets DispatchDeadline
    // using the manager's configured dispatchTimeout, and initializes the DispatchTimer. The DispatchTimer callback MUST 
    // atomically verify the transaction identity and transition it to Failed if it expires before MarkInFlight is called.
    func (m *DefaultRequestManager) CreateTransaction(sessionID string, cloudRPCID json.RawMessage, respondToCloud bool, method string, timeout time.Duration, isStateChanging bool) (*Transaction, error)
    // MarkPreparingDispatch transitions the transaction from TxCreated to TxPreparingDispatch.
    func (m *DefaultRequestManager) MarkPreparingDispatch(rpcID string) error
    // MarkPendingPublish transitions the transaction from TxPreparingDispatch to TxPendingPublish.
    func (m *DefaultRequestManager) MarkPendingPublish(rpcID string) error
    // MarkInFlight is the final step of action dispatch. The dispatch sequence MUST be:
    // (1) Create/register transaction, (2) Install/register NATS reply inbox subscription,
    // (3) Prepare NATS command, (4) Publish to NATS successfully, (5) Call MarkInFlight.
    // MarkInFlight atomically transitions from TxPendingPublish to TxInFlight, stops/invalidates the DispatchTimer, 
    // and starts the downstream response timer.
    // Timeout is invalid in TxCreated, TxPreparingDispatch, and TxPendingPublish.
    // If a fast reply was buffered in pendingReplies during TxPendingPublish, MarkInFlight MUST immediately submit it to 
    // the terminal processing sequence after safely entering TxInFlight.
    func (m *DefaultRequestManager) MarkInFlight(rpcID string) error
    // AcknowledgeConfigure enables asynchronous configure submission.
    // Following successful submission via SubmitConfigure(), the uCentral client immediately returns
    // success to Cloud and continues downstream execution asynchronously:
    // (1) Acquires the Request Manager mutex.
    // (2) Caches ackResponse in TransactionCache using the method TTL for same-session duplicate replay.
    // (3) Enqueues ackResponse directly to PriorityScheduler with Priority 0.
    // (4) Sets RespondToCloud = false, records ConfigUUID, stops/invalidates DispatchTimer,
    //     starts the downstream response timer, and transitions the transaction to TxInFlight.
    // (5) The state-changing lock remains held to prevent overlapping state changes until downstream completes or times out.
    // Subsequent calls to Complete, Fail, or Timeout release the state lock and clean up without sending another Cloud response.
    func (m *DefaultRequestManager) AcknowledgeConfigure(rpcID string, configUUID string, ackResponse []byte) error
    // Terminal methods (Complete, Fail, Timeout) perform terminal processing as an atomic logical sequence:
    // (1) Acquire the Request Manager mutex. Evaluate transition legality. If already terminal, return ErrAlreadyTerminal (an expected race).
    // (1b) If the transaction is in TxPendingPublish, store the response in pendingReplies, return nil, and DO NOT proceed.
    // (2) Immediately mark the transaction state as terminal to win the race.
    // (3) Translate the downstream result and build the exact final Cloud response.
    // (4) If this is a successful completion (Complete), store the response in TransactionCache (only if RespondToCloud=true and RequestKey is valid), determining the correct TTL by calling `m.cacheTTLConfig.TTLForMethod(transaction.Method)`. Do not cache failures or timeouts.
    // (5) Remove active indexes (activeCloudRequests, transactionsByRPCID) and release the activeStateTx lock if held by this rpcID.
    // (6) Release the Request Manager mutex.
    // (7) Reserve/enqueue Priority-0 delivery of the cached response. If reservation fails, DO NOT alter the transaction state. The true device outcome must be preserved. Simply trigger path recovery.
    // These methods are concurrency-safe and may be invoked by the dedicated result-processing loop,
    // by a NATS subscriber, or by the timeout timer.
    func (m *DefaultRequestManager) Complete(rpcID string, response []byte) error
    // RespondAndRetain separates the synchronous JSON-RPC transaction from a persistent background operation (e.g. upgrade).
    // It MUST follow this sequence: (1) Lock mutex and validate the transaction is valid for retention (e.g. upgrade).
    // (2) Cancel the ordinary response timer and pre-transfer state-changing reservation ownership to a new OperationID.
    // (3) Unlock mutex and persist the OperationStore record (disk I/O) with a bounded context.
    // (4) Re-lock mutex. If persistence fails, roll back the lock transfer. If successful, remove the JSON-RPC transaction
    // from active maps and mark it completed via terminal transition.
    // Note: The `response` argument caching and enqueuing is deferred to Epic 3 (PR 3.2).
    func (m *DefaultRequestManager) RespondAndRetain(ctx context.Context, rpcID string, response []byte) (string, error)

    func (m *DefaultRequestManager) Fail(rpcID string, errResponse []byte) error
    func (m *DefaultRequestManager) Timeout(rpcID string) error

#### PR 3.2: Duplicate Attachment, Cache TTL & Persistence Implementation
*   **Target File:** `pkg/reqmgr/cache.go`, `pkg/reqmgr/store.go` (concrete implementation), `pkg/reqmgr/manager.go` (extensions)
*   **Concrete Persistence:**
    *   Implement a durable `DiskOperationStore` (or equivalent) in `store.go` that satisfies the `OperationStore` interface.
    *   This implementation must guarantee that active operations are durably flushed to disk to survive host reboots.
*   **Core Cache Structures:**
    ```go
    package reqmgr

    import (
    	"encoding/json"
    	"sync"
    )

    type CacheEntry struct {
    	Payload   []byte
    	ExpiresAt int64
    }

    type TransactionCache struct {
    	mu    sync.RWMutex
    	items map[string]CacheEntry
    }

    func NewTransactionCache() *TransactionCache
    func (c *TransactionCache) Set(canonicalCloudID string, payload []byte, ttl time.Duration)
    func (c *TransactionCache) Get(canonicalCloudID string) ([]byte, bool)

    type PersistentOperation struct {
    	OperationID string          `json:"operation_id"`
    	RPCID string          `json:"rpc_id"`
    	CloudRPCID    json.RawMessage `json:"cloud_rpc_id"`
    	Target      string          `json:"target"`
    	Action      string          `json:"action"`
    	Stage       string          `json:"stage"`
    	Status      string          `json:"status"`
    	Active      bool            `json:"active"`
    	CreatedAt   string          `json:"created_at"`
    	UpdatedAt   string          `json:"updated_at"`
    }

    // OperationStore tracks long-running active operations (like firmware upgrades).
    // Contract: Implementations must preserve active operation records across daemon process termination
    // and host reboot. An in-memory-only implementation does not satisfy this interface contract.
    //
    // Terminal Lifecycle:
    // When a terminal downstream status is received, the operation is immediately completed
    // in memory, the memory lock is released, and the OperationStore record is deleted.
    // GetActive() must return all active operations so the daemon can re-acquire
    // the memory lock upon startup and the background sweeper can locate and delete 
    // orphaned records if the daemon crashed before a deletion completed.
    type OperationStore interface {
    	Save(ctx context.Context, operation *PersistentOperation) error
    	Get(ctx context.Context, operationID string) (*PersistentOperation, error)
    	GetActive(ctx context.Context, limit int) ([]*PersistentOperation, error)
    	Delete(ctx context.Context, operationID string) error
    }
    ```

### Epic 4: Network & Transport Clients

#### PR 4.1: WebSocket Client & JSON-RPC Handler
*   **Target File:** `pkg/websocket/client.go`, `pkg/websocket/handler.go`
*   **Core WebSocket Signatures:**
    ```go
    package websocket

    import (
    	"context"
    	"sync"
    	gws "github.com/gorilla/websocket"
    	"github.com/routerarchitects/TIP-olg-ucentral-client/pkg/config"
    	"github.com/routerarchitects/TIP-olg-ucentral-client/pkg/contracts"
    	"github.com/routerarchitects/TIP-olg-ucentral-client/pkg/queues"
    )

    // CloudConnectParams defines the required fields for the connect JSON-RPC handshake.
    // The Capabilities map must, at minimum, include the exact keys `protocol_version`, 
    // `subject_schema`, and any optional extension flags (e.g. `extensions.upgrade_progress`).
    type CloudConnectParams struct {
    	Serial       string         `json:"serial"`
    	UUID         uint64         `json:"uuid"`
    	Firmware     string         `json:"firmware"`
    	Capabilities map[string]any `json:"capabilities"`
    }

    type ConnectMetadataProvider interface {
    	// ConnectParams must return the handshake payload. If downstream capabilities are 
    	// temporarily unavailable, it should return default downstream capability fields rather 
    	// than blocking the WebSocket reconnect loop, but it must always include protocol-owned 
    	// keys (e.g. protocol_version and subject_schema).
    	ConnectParams(ctx context.Context) (CloudConnectParams, error)
    }

    type CloudConnectResult struct {
    	Error int    `json:"error"`
    	Text  string `json:"text,omitempty"`
    }

    // WebSocket Connect Handshake Wire Protocol (Compliant with OWGW ucentralgw):
    // Method Name: "connect"
    // Timeout Source: config.CloudConfig.ConnectTimeoutSeconds (covers TCP dial + TLS + handshake)
    // 
    // Request Shape:
    // {
    //   "jsonrpc": "2.0",
    //   "method": "connect",
    //   "id": 1,
    //   "params": {
    //     "serial": "...",
    //     "uuid": 0,
    //     "firmware": "...",
    //     "capabilities": { ... }
    //   }
    // }
    //
    // Response Shape (Success):
    // {
    //   "jsonrpc": "2.0",
    //   "id": 1,
    //   "result": { "error": 0, "text": "Success" }
    // }
    //
    // Rules & State Transitions:
    // 1. Handshake ID is internally generated (e.g. 1) to block and await the specific reply from ucentralgw.
    // 2. Success (Accepted): Top-level "error" is absent AND "result.error" == 0.
    // 3. Fatal Rejection (Rejected): Top-level JSON-RPC "error.code" == -32600, OR "result.error" != 0.
    // 4. Timeout/Disconnect (Unknown): If deadline expires or socket drops.

    type InboundFrame struct {
    	SessionID string
    	Type      int
    	Payload   []byte
    }

    type FrameDisposition int

    const (
    	FrameAccepted FrameDisposition = iota
    	FrameRejectedKeepConnection
    	FrameFatalCloseConnection
    )

    type FrameHandler interface {
    	HandleFrame(ctx context.Context, frame InboundFrame) (FrameDisposition, error)
    }

    type WSClient struct {
    	mu            sync.Mutex
    	conn          *gws.Conn
    	generation    uint64
    	cancel        context.CancelFunc
    	config        config.CloudConfig
    	scheduler     queues.OutboundScheduler
    	metaProvider  ConnectMetadataProvider
    	onStateChange func(cloud contracts.LinkState)
    }

    func NewWSClient(cfg config.CloudConfig, scheduler queues.OutboundScheduler, metaProvider ConnectMetadataProvider, onStateChange func(contracts.LinkState)) *WSClient
    
    // ReconnectLoop continuously dials the WSS transport (with strict TLS chain and hostname validation) 
    // and negotiates the JSON-RPC connect handshake.
    // 
    // It enforces the following lifecycle:
    // 1. Dials WSS. Creates a unique session_id, generation, and errgroup (sessionCtx).
    // 2. Emits Connecting/Verifying. Calls performConnectHandshake().
    // 3. Starts startReaderLoop() and startWriterLoop() concurrently via errgroup.Go.
    // 4. Waits for errgroup.Wait(). The first error cancels sessionCtx, cleanly shutting down the sibling loop.
    // 5. Explicitly resets backoff if the session remains stable for a configured duration.
    // 6. Never allows overlapping reconnect sessions.
    func (c *WSClient) ReconnectLoop(ctx context.Context, handler FrameHandler)

    type HandshakeResult int

    const (
    	HandshakeAccepted HandshakeResult = iota
    	HandshakeRejectedKeepOpen
    	HandshakeRetryableFailure
    	HandshakeFatalClose
    )

    // performConnectHandshake transmits CloudConnectParams and validates the CloudConnectResult.
    // It owns the Verifying read path: while awaiting the connect response, it must read from the socket
    // and successfully process incoming Ping/Pong control frames and ping JSON-RPC requests, while 
    // immediately rejecting any non-ping JSON-RPC frames with -32603/application_code=3.
    // Returns HandshakeAccepted, HandshakeRejectedKeepOpen (for protocol/version rejections), 
    // or HandshakeRetryableFailure/HandshakeFatalClose for network/timeout errors.
    func (c *WSClient) performConnectHandshake(ctx context.Context, sessionID string) HandshakeResult
    
    // Close cleanly shuts down the active WebSocket connection.
    func (c *WSClient) Close() error
    
    // startReaderLoop MUST enforce memory safety and structured disposition:
    // 1. Enforce a hard maximum frame size at the transport layer (e.g. 11MB). This acts as a global safety net because the underlying WebSocket library (gorilla/websocket) buffers incoming network frames in memory; without this, a malicious uncompressible 1GB frame would OOM the device before decompression even starts.
    // 2. MUST use a bounded reader (post-decompression limit) when permessage-deflate is active to enforce operation-specific limits (e.g. 10MB configure, 1MB state) and prevent zip-bomb OOMs. Compressed frames must not bypass uncompressed limits.
    // 3. If the payload is within transport bounds, parse the complete JSON-RPC envelope.
    // 4. MUST enforce protocol state gating before dispatching to FrameHandler: If protocol state is Verifying or Rejected, discard all methods except ping, returning -32603/app_code=3 for rejected methods.
    // 5. Return an ID-correlated -32602 error ONLY if the outer envelope is valid but a nested operation payload (e.g. configure) exceeds its operation-specific limit.
    // 6. Handle Pong messages to extend the read deadline.
    func (c *WSClient) startReaderLoop(ctx context.Context, handler FrameHandler) error

    // startWriterLoop MUST enforce recovery, heartbeat, and cross-session isolation:
    // 1. Use configured ping interval and pong timeout. Writer loop exclusively sends Ping.
    // 2. Discard Priority-0 OutboundMessages whose SessionID does not match the active connection. Process Priority 1-3 messages regardless of SessionID.
    // 3. Treat write timeouts, heartbeat timeouts, socket closes, or Priority-0 overflows as fatal path failures.
    func (c *WSClient) startWriterLoop(ctx context.Context) error
    ```

#### PR 4.2: NATS Integration Client
*   **Target File:** `pkg/nats/client.go`
*   **Core NATS Signatures:**
    ```go
    package nats

    import (
    	"context"
    	"github.com/nats-io/nats.go"
    )

    type NATSClient struct {
    	conn *nats.Conn
    	js   nats.JetStreamContext
    	kv   nats.KeyValue
    }

    // NATSConfig defines the mandatory secure connection parameters for the NATS bus.
    type NATSConfig struct {
        Servers               []string // Normally uses tls://. nats:// is permitted ONLY for local plaintext development if AllowInsecureLocalDev is true.
        CredentialsFile       string   // Path to NATS credentials (NKEY/JWT). Required unless AllowInsecureLocalDev is true.
        CAFile                string   // Path to the trusted Root CA. Required unless AllowInsecureLocalDev is true (and loopback addresses are used).
        AllowInsecureLocalDev bool     // Explicitly permits insecure loopback features (nats://, missing creds, missing CA).
    }

    // NewNATSClient initializes a NATS connection.
    func NewNATSClient(agentName string, cfg config.NATSConfig, onStateChange func(contracts.LinkState)) (*NATSClient, error)

    func (n *NATSClient) SubmitConfigure(ctx context.Context, cmd *agentcore.ConfigureCommand) error
    func (n *NATSClient) ExecuteAction(ctx context.Context, cmd *agentcore.ActionCommand) error
    // Subscribes to results for a specific target. The registered handler will validate that incoming result envelopes precisely match this expected target.
    func (n *NATSClient) SubscribeResults(ctx context.Context, target string, handler func(env agentcore.ResultEnvelope)) error

    // Query Envelopes (Stubbed due to agentcore limitations)
    func (n *NATSClient) QueryDeviceStatus(ctx context.Context, query *contracts.CloudDeviceStatusQuery) (*agentcore.StatusEnvelope, error)

    // Subscriptions
    func (n *NATSClient) SubscribeTelemetry(ctx context.Context, handler func(msg *nats.Msg)) (*nats.Subscription, error)
    func (n *NATSClient) SubscribeLogs(ctx context.Context, handler func(msg *nats.Msg)) (*nats.Subscription, error)
    func (n *NATSClient) SubscribeHealth(ctx context.Context, handler func(msg *nats.Msg)) (*nats.Subscription, error)
    // SubscribeState registers a handler for periodic router state updates from the downstream agent exclusively on subject: state.<target>.
    // Delegates under the hood to agentcore.Client.RegisterStateHandler(target, handler).
    // Support for this dedicated state subject pattern in agentcore must be verified/implemented prior to activation.
    // Incoming payloads are validated as well-formed JSON and passed directly to StateCoalescer.Update().
    func (n *NATSClient) SubscribeState(ctx context.Context, target string, handler func(ctx context.Context, env agentcore.StateEnvelope) error) error
    // RequestState queries the downstream agent for live, on-demand operational state via request-reply on subject: state.get.<target>.
    // Returns a fresh StateEnvelope or an error if timeout/failure occurs.
    func (n *NATSClient) RequestState(ctx context.Context, target string) (agentcore.StateEnvelope, error)
    func (n *NATSClient) GetDesiredConfigMetadata(ctx context.Context) (uint64, string, error)


    ```

The uCentral client must not register a NATS responder for `status.get.<target>`. This subject is queried by the uCentral client and served by the downstream device/local agent.

#### PR 4.3: Dynamic Capabilities & Local Signal Sockets
*   **Target File:** `pkg/nats/capabilities.go`
    ```go
    package nats

    type CapabilityCache struct {
    	capabilities []byte
    	firmware     string
    }
    ```

---

### Epic 5: Main Entry Point & Assembly

#### PR 5.1: Main Loop & Configuration
*   **Target File:** `cmd/ucentral-client/main.go`
*   **Configuration Contract:**
    *   **Validation Rules & Defaults:**
        *   `serial`: Required, non-empty
        *   `cloud.url`: Required, valid `wss://` URL
        *   `cloud.connect_timeout_seconds`: Default 10; must be > 0
        *   `cloud.write_timeout_seconds`: Default 10; must be > 0
        *   `cloud.ping_interval_seconds`: Default 30; must be > 0
        *   `cloud.pong_timeout_seconds`: Default 60; must be > `cloud.ping_interval_seconds`
        *   `cloud.tls.ca_file`: Required and readable file path
        *   `cloud.tls.client_cert_file`: Required and readable file path
        *   `cloud.tls.client_key_file`: Required and readable file path
        *   `cloud.compression_threshold_bytes`: Default 2048; must be > 0
        *   `cloud.max_frame_size_bytes`: Default 11534336 (11MB); must be >= 0
        *   `cloud.max_consecutive_frame_errors`: Default 20; must be >= 0
        *   `cloud.stable_session_threshold_seconds`: Default 60; must be > 0
        *   `nats.servers`: At least one entry; must use `tls://` unless `allow_insecure_local_dev` is true.
        *   `nats.credentials_file`: Required and readable file path (unless `allow_insecure_local_dev` is true).
        *   `nats.ca_file`: Required and readable file path (unless `allow_insecure_local_dev` is true).
        *   `nats.allow_insecure_local_dev`: Optional boolean flag to explicitly permit unencrypted `nats://` and bypass credentials for local development.
        *   `queues.ws_writer_capacity`: Default 500; must be > 0
        *   `queues.emergency_capacity`: Default 100; must be > 0
        *   `queues.nats_publish_capacity`: Default 100; must be > 0
        *   `queues.command_result_capacity`: Default 50; must be > 0
        *   `queues.telemetry_capacity`: Default 500; must be > 0
    *   **Timeout Variables:** The following environment variables must be strictly parsed via `time.ParseDuration`. Missing values safely fall back to defaults, but malformed strings or non-positive durations (e.g. `<= 0`) are fatal validation errors:
        *   `OLG_TIMEOUT_DISPATCH`: Default `5s`
        *   `OLG_TIMEOUT_CONFIGURE`: Default `30s`
        *   `OLG_TIMEOUT_ACTION_DEFAULT`: Default `60s`
        *   `OLG_TIMEOUT_ACTION_EXTENDED`: Default `120s`
    *   **Startup Behavior:** Configuration parsing or validation failure is fatal. The daemon must log the specific invalid field, avoid starting any Cloud or NATS connection loops, and exit immediately with a non-zero status.

*   **Initialization & Signal Handling:**
    *   Loads and strictly validates JSON configuration.
    *   Loads `CacheTTLConfig` via `LoadCacheTTLConfigFromEnv()`. If an error is returned (malformed/zero/negative values), startup must fail immediately.
    *   Instantiates Queues, Request Manager, WebSocket client, NATS wrapper.
        * `NewPriorityScheduler(queues.ws_writer_capacity, queues.emergency_capacity)`
        * `NewTelemetryRingBuffer(queues.telemetry_capacity)`
        * `NewStateCoalescer()`
        * `NewRequestManager(dispatchTimeout, cacheTTLConfig, cache, scheduler, store)`
    *   Subscribes to downstream state via `nc.SubscribeState(ctx, cfg.NATS.Target, handler)`, validating `StateEnvelope` (verifying `Target == cfg.NATS.Target`), validating `Payload` as well-formed JSON, and streaming raw validated JSON into `StateCoalescer.Update()`.
    *   Dispatches state event-driven on NATS message arrival (frequency authoritatively governed by Cloud `metrics.statistics.interval`, strictly validated against `TIP-olg-ucentral-schema` integer `minimum: 60`, propagated downstream via JetStream KV `desired.<target>`. Configurations with `interval < 60` or `interval: 0` fail schema validation at ingress and are never written to JetStream KV; downstream uses the last successfully applied Cloud interval as source of truth and local 60s as startup/omission fallback; disablement of periodic telemetry is reserved as a future schema extension, while on-demand queries on `state.get.<target>` remain independent):
        * Peeks current state snapshot from `StateCoalescer`.
        * Wraps into JSON-RPC `method: "state"` notification (`CloudStateNotification`) using canonical outer identity:
          * `params.serial`: populated from `cfg.Cloud.Serial`.
          * `params.uuid`: converted from `StateEnvelope.UUID` string -> `uint64` (valid decimal integer -> parsed `uint64`; empty/`"0"` unapplied config -> `0`; invalid non-numeric -> `0` with warning log, never guessing from client memory).
          * `params.state`: forwarded verbatim via lossless validated JSON forwarding (`json.RawMessage`), preserving all schema-supported interface fields (specifically dual-stack `interfaces[].ipv4`, `interfaces[].ipv6_addresses` object array `[{"address":"...","valid":...}]`, `interfaces[].ipv6_leases`, `ntp_server`, and optional wireless structures; sanitized to ensure no top-level inner `serial` or `uuid` exists).
        * Pushes to `PriorityScheduler` at `queues.PriorityMedium` (Priority 2). If push returns `ErrQueueFull` or WebSocket is disconnected, the periodic state update is dropped as a natural result of backpressure/disconnection (best-effort delivery); the client does not buffer or replay stale snapshots across reconnections, waiting instead for the next fresh periodic snapshot.
    *   Dispatches cloud on-demand `"request"` commands (`message: "state"`) through `frameHandler`: invokes `agentcore.RequestState(ctx, cfg.NATS.Target)` with a single bounded request attempt under a 5-second deadline context (`OLG_TIMEOUT_DISPATCH`, zero retries; failing fast on timeout or `service_busy` without mutating the downstream agent's periodic delta baseline). Operates under the existing global Request Manager admission limit (default: 100) without mirroring VyOS's 5-worker execution limit, and preserves existing bounded Priority 0 (`queues.PriorityHighest`) queue and overflow semantics.
        * **Success Path:** Correlates `request_uuid`, converts `StateEnvelope.UUID` to `params.uuid`, and enqueues two sequential frames at Priority 0 (`queues.PriorityHighest`) with strict FIFO ordering:
          1. Frame 1 (Acknowledgment): `result.status: {"error": 0, "text": "Success"}` matching request `id`, which unblocks `RESTAPI_RPC::WaitForCommand()` and fulfills the synchronous REST request.
          2. Frame 2 (Asynchronous State Notification): `method: "state"` carrying `params.request_uuid`, which `AP_Process_state.cpp` intercepts to asynchronously populate `StorageService()->SetCommandResult(request_uuid, ...)`. Strict ordering guarantees Frame 1 is processed before Frame 2, preventing race conditions against Gateway command registration.
        * **Failure / Timeout / Service Busy Path:** Because Gateway `AP_WS_Connection::ProcessWSFrame()` only routes responses containing `result` and `id` to `RESTAPI_RPC::WaitForCommand()`, the client maps errors returned by `RequestState()` into a canonical JSON-RPC response with non-zero `result.status.error` at Priority 0 (`queues.PriorityHighest`):
          - Downstream Saturation: If `RequestState()` returns typed `*agentcore.StateGetError` with `Code == agentcore.CodeServiceBusy` (`"service_busy"`), client maps to `result.status: {"error": 2, "text": "service busy: maximum concurrent state requests reached"}`.
          - Collection Failure / Timeout / Transport: If `RequestState()` returns `collection_failed`, `collection_timeout`, `ErrMalformedStateGetReply`, `nats.ErrNoResponders`, or caller 5s deadline expiration, client maps to `result.status: {"error": 1, "text": "downstream state collection timed out or unavailable"}`.
          No subsequent state notification is emitted on any failure path. In the Cloud Gateway, `RESTAPI_RPC::WaitForCommand()` detects non-zero `result.status.error`, invokes `SetCommandStatus(Cmd, ..., Storage::CommandExecutionType::COMMAND_FAILED)`, and calls `StorageService()->AddCommand()`, directly persisting the command's terminal status (`failed`), error code, error text, and completion timestamp to the `CommandList` database table for `request_uuid`, while immediately returning HTTP 400 Bad Request to the synchronous REST caller. Because `request` commands execute with `RetryLater = false` and are not pre-inserted prior to `WaitForCommand()`, no database record ever remains in a `pending` state. Gateway correlates failures strictly by `id`; it does not implement payload inspection of `error.data.request_uuid`.
    *   Launches parallel reconnection threads.
    *   Listens for `SIGINT` / `SIGTERM` to perform graceful resource teardowns.

#### PR 5.2: Integration & Simulation Tests
*   **Target File:** `tests/integration_test.go`
*   **NATS Local Broker Setup:**
    *   Verifies end-to-end NATS JetStream KV write, configure triggers, and rollback notifications.
*   **End-to-End On-Demand State Tests (Gateway Contract Conformance & Ordering):**
    *   `TestComponent_OnDemandState_Positive_Ordering`: Simulates Cloud Gateway sending `{"jsonrpc":"2.0","id":101,"method":"request","params":{"message":"state","request_uuid":"req-101"}}`. Downstream NATS agent responds on `state.get.<target>`. Verifies strict transmission ordering: Frame 1 (`result.status: {"error": 0, "text": "Success"}` for `id: 101`) arrives FIRST, unblocking `RESTAPI_RPC::WaitForCommand()`, followed by Frame 2 (`method: "state"` with `request_uuid: "req-101"`) arriving SECOND, asynchronously completing `StorageService()->SetCommandResult`.
    *   `TestComponent_OnDemandState_Timeout_Ordering`: Downstream NATS agent is unresponsive on `state.get.<target>`. Verifies that client executes a single attempt with zero retries under the 5-second deadline context, returns a single JSON-RPC response containing `id: 102` and `result.status: {"error": 1, "text": "downstream state collection timed out or unavailable"}`, verifies zero subsequent `state` notifications are emitted, and verifies that `WaitForCommand()` resolves the failure immediately without hanging.
    *   `TestComponent_OnDemandState_ServiceBusy`: Simulates downstream VyOS worker capacity saturation returning `StateGetReply` with `error.code: "service_busy"`. Verifies `RequestState()` decodes typed `*agentcore.StateGetError` with `CodeServiceBusy`, which client translates to `id: 103` with `result.status: {"error": 2, "text": "service busy: maximum concurrent state requests reached"}` with zero state notifications, unblocking `WaitForCommand()` immediately.
    *   `TestComponent_OnDemandState_MalformedReply`: Simulates downstream agent returning malformed `StateGetReply` (empty or dual state+error). Verifies client decodes `ErrMalformedStateGetReply` and translates to `result.status: {"error": 1, "text": "downstream state collection timed out or unavailable"}` without unhandled panic.
*   **Neighbor Discovery & Client Telemetry Tests (`last_seen` Semantics):**
    *   `TestNeighbor_KnownAge`: Client telemetry with verified activity age serializes `last_seen` as elapsed seconds ($\ge 0$).
    *   `TestNeighbor_UnknownAge_Omitted`: Client telemetry where kernel ARP/NDP activity age cannot be measured omits `last_seen` (`omitempty`), asserting no epoch timestamp or fabricated age is emitted.
    *   `TestNeighbor_SchemaValidation_Omission`: Validates that serializing state notifications with client records omitting `last_seen` complies with OpenWiFi schema validator.
*   **Statistics Interval Schema Validation & Lifecycle Tests:**
    *   `TestConfigure_StatisticsInterval_ValidMinimum`: Validates Cloud configure payload containing `metrics.statistics.interval: 60`. Asserts schema validation passes and payload is written to JetStream KV `desired.<target>`.
    *   `TestConfigure_StatisticsInterval_RejectedZero`: Validates Cloud configure payload containing `metrics.statistics.interval: 0` (or `< 60`). Asserts `validator.Validate()` returns a schema validation error (enforcing integer `minimum: 60`), request is rejected with JSON-RPC error -32602, and invalid payload is never written to JetStream KV.
    *   `TestConfigure_StatisticsInterval_MissingOmitted`: Validates Cloud configure payload omitting `metrics.statistics.interval` or the entire `metrics.statistics` block. Asserts schema validation passes, payload is forwarded to JetStream KV, and downstream falls back to the local 60s default upon application.
    *   `TestConfigure_StatisticsInterval_RollbackPreservation`: Simulates a downstream configure failure and rollback notification. Verifies downstream preserves the last successfully applied configuration interval without reverting to an invalid or zero state.
    *   `TestConfigure_StatisticsInterval_OnDemandIndependence`: Asserts that `state.get.<target>` live queries execute and succeed independently regardless of periodic statistics interval settings or future disablement state.
*   **Applied Topology & Port Mapping Tests (`link-state` & `lldp-peers`):**
    *   `TestState_PortMapping_AppliedRoles`: Validates that state notifications attribute physical interfaces to `link-state.upstream` and `link-state.downstream` based on the applied configuration's resolved roles.
    *   `TestState_LLDP_PortAttribution`: Validates that LLDP neighbors are grouped under the local receiving physical interface under its assigned WAN/LAN role.
    *   `TestState_SchemaValidation_PortKeys`: Validates that all interface keys in `link-state` and `lldp-peers` match `^(eth|lan|wan)[0-9]*$`, and unmapped/logical interfaces (bridges, VLANs) are omitted from these sections.
    *   `TestState_WiredOnlyRouter`: Validates that purely wired router telemetry emits `radios: []` without schema validation error.
*   **Dual-Stack Interface Telemetry Tests (IPv4 & IPv6 Preservation):**
    *   `TestState_DualStack_IPv4_IPv6_Preservation`: Simulates downstream agent publishing dual-stack telemetry over NATS containing both `interfaces[].ipv4` (`addresses: ["192.168.1.1/24"]`, `dhcp_server`, `leases`) and `interfaces[].ipv6_addresses` as schema-compliant objects (`[{"address": "2001:db8::1/64", "valid": 3600}]`), plus `interfaces[].ipv6_leases` (`[{"addresses": ["2001:db8::100"], "hostname": "client-1"}]`). Verifies that uCentral Client state transformation preserves all IPv4 and IPv6 object structures verbatim across NATS-to-WebSocket conversion via lossless validated JSON forwarding without unmarshaling failures, schema violations, or silent field dropping.

---

## Health Reporting (`healthcheck`)

The uCentral client owns the periodic health reporting timer and queries downstream health via NATS request/reply (`health.get.<HealthTarget>`) to build and send the cloud `healthcheck` JSON-RPC notification (periodic reporting only; on-demand `healthcheck` is deferred to a separate requirement).

### Timer-Driven Request/Reply Architecture (`pkg/nats/client.go`, `pkg/config`, `cmd/ucentral-client`)
- **Reporting Timer & Interval:** `olg-ucentral-client` owns the periodic health reporting timer using `metrics.health.interval` (`60 <= interval <= 86400`, OLG-local default **`120s`**).
  - Reject out-of-range intervals (`<= 0`, non-integer, `< 60s`, or `> 86400s`) during configuration validation **before** committing to JetStream KV (include boundary tests for `59`, `60`, `86400`, `86401`, and large integers).
  - **Activate on KV Commit:** Update the health reporting interval **immediately after** the desired configuration is validated and successfully committed to the JetStream KV bucket—do **not** wait for downstream configuration application confirmation from VyOS or any other agent.
  - **Startup & KV Recovery:** Load the reporting interval from the desired configuration stored in JetStream KV (falling back to the `120s` OLG-local default if no configuration is available).
  - **Failure Isolation:** Retain the current interval if configuration validation or KV persistence fails; downstream configuration application failures shall **not** cause `olg-ucentral-client` to revert its reporting interval.
  - Reset the reporting timer using overflow-safe duration arithmetic only when the interval changes (a UUID change alone does **not** trigger immediate health reporting).
  - Continue using the **last known applied configuration UUID** (or `0` if unknown) for health notifications, independently of the desired configuration UUID.
- **Health Target:** Use an independent `cfg.NATS.HealthTarget` configuration field (default `"appliance"`, querying `health.get.appliance` served by `olg-host-ubuntu-natsagent`), keeping `cfg.NATS.Target` as `"vyos"` for config, status, and state operations. Standalone VyOS `health.get.vyos` responder support is deferred to a future phase (if `HealthTarget` is pointed at a target with no `health.get.<target>` responder, `RequestHealth` returns missing responder and emits the `health-provider` fallback report).
- **Request Execution:** On every reporting cycle when the WebSocket is available, request health via `agentcore.RequestHealth(ctx, cfg.NATS.HealthTarget)` with a bounded **`20s` timeout**.
- **Fallback Reports (Core NATS / Health Provider Failure):**
  - If Core NATS is unavailable, generate a fallback report with `sanity: 0` and payload:
    `{"network":{},"system":{"nats":{"status":"fail","reason":"nats_disconnected"}}}`
  - If Core NATS is connected but `RequestHealth` fails or times out, generate a fallback report with `sanity: 0` and payload:
    `{"network":{},"system":{"health-provider":{"status":"fail","reason":"<reason>"}}}`
    (distinguishing timeout, missing responder, or invalid response, e.g. `health_request_timeout`, `health_provider_unavailable`, `health_invalid_response`, `health_request_failed`).
  - Both fallback reports must use the **last known applied configuration UUID** (or `0` if no applied UUID is known); **never** use the desired configuration UUID.
  - The next successful reporting cycle automatically supersedes any previously reported failure.

### Cloud Contract (`pkg/contracts/health.go`)

```go
type CloudHealthParams struct {
    Serial string          `json:"serial"`
    UUID   uint64          `json:"uuid"`
    Sanity int             `json:"sanity"`
    Data   json.RawMessage `json:"data"`
}

type CloudHealthNotification struct {
    JSONRPC string            `json:"jsonrpc"`
    Method  string            `json:"method"`
    Params  CloudHealthParams `json:"params"`
}
```

- `BuildCloudHealthNotification(...)` validates the payload using `agentcore.ValidateHealthPayload` (rejecting empty, `null`, missing `network`/`system`, or malformed payloads rather than falling back to `{}`), enforces `0 <= Sanity <= 100`, converts applied `UUID` to `uint64` (`""` -> `0`; invalid numeric UUID -> reject), sets `Serial`, and strips internal NATS metadata from the wire payload.
- `Data` is mandatory and carries the validated OLG-defined `network` + `system` check results (`agentcore.HealthPayload`) verbatim (config `metrics.health` follows OpenWiFi `metrics.health.yml`, while `ra-wlan-cloud-ucentralgw` `AP_Process_healthcheck.cpp` requires `uuid`, `sanity`, and `data` without strict `data` schema validation).

### Loop, Queueing & Disconnect Semantics
- **No Subscription or Coalescer:** Remove periodic `SubscribeHealth` and `HealthCoalescer`.
- **Non-Overlapping Loop:** Run one cancellable, non-overlapping reporting loop. Skip missed reporting cycles (no backlog).
- **WebSocket Disconnects & Priority:** Do **not** buffer or retry health notifications across WebSocket disconnections; only run/enqueue to `PriorityHigh` (Priority 1) when the WebSocket is available. Record drops/failures under a dedicated health failure metric (not `audit_delivery_failure`).
