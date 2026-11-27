package nexus

import (
	"errors"
	"fmt"
	"maps"
	"mime"

	"github.com/nexus-rpc/sdk-go/nexus"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
)

type payloadSerializer struct{}

var errSerializer = errors.New("serializer error")

// Deserialize implements nexus.Serializer.
func (payloadSerializer) Deserialize(content *nexus.Content, v any) error {
	payloadRef, ok := v.(**commonpb.Payload)
	if !ok {
		return fmt.Errorf("%w: cannot deserialize into %v", errSerializer, v)
	}

	payload := &commonpb.Payload{}
	*payloadRef = payload
	payload.Metadata = make(map[string][]byte)
	payload.Data = content.Data

	h := maps.Clone(content.Header)
	// We assume that encoding is handled by the transport layer and the content is decoded.
	delete(h, "encoding")
	// Length can safely be ignored.
	delete(h, "length")

	if len(h) > 1 {
		setUnknownNexusContent(h, payload.Metadata)
		return nil
	}

	contentType := h.Get("type")
	if contentType == "" {
		if len(h) == 0 && len(content.Data) == 0 {
			payload.Metadata["encoding"] = []byte("binary/null")
		} else {
			setUnknownNexusContent(h, payload.Metadata)
		}
		return nil
	}

	mediaType, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		setUnknownNexusContent(h, payload.Metadata)
		return nil
	}

	switch mediaType {
	case "application/x-temporal-payload":
		err := payload.Unmarshal(content.Data)
		if err != nil {
			return serialization.NewDeserializationError(enumspb.ENCODING_TYPE_PROTO3, err)
		}
	case "application/json":
		if len(params) == 0 {
			payload.Metadata["encoding"] = []byte("json/plain")
		} else if len(params) == 2 && params["format"] == "protobuf" && params["message-type"] != "" {
			payload.Metadata["encoding"] = []byte("json/protobuf")
			payload.Metadata["messageType"] = []byte(params["message-type"])
		} else {
			setUnknownNexusContent(h, payload.Metadata)
		}
	case "application/x-protobuf":
		if len(params) == 1 && params["message-type"] != "" {
			payload.Metadata["encoding"] = []byte("binary/protobuf")
			payload.Metadata["messageType"] = []byte(params["message-type"])
		} else {
			setUnknownNexusContent(h, payload.Metadata)
		}
	case "application/octet-stream":
		if len(params) == 0 {
			payload.Metadata["encoding"] = []byte("binary/plain")
		} else {
			setUnknownNexusContent(h, payload.Metadata)
		}
	default:
		setUnknownNexusContent(h, payload.Metadata)
	}
	return nil
}

func setUnknownNexusContent(nexusHeader nexus.Header, payloadMetadata map[string][]byte) {
	for k, v := range nexusHeader {
		payloadMetadata[k] = []byte(v)
	}
	payloadMetadata["encoding"] = []byte("unknown/nexus-content")
}

// Serialize implements nexus.Serializer.
func (payloadSerializer) Serialize(v any) (*nexus.Content, error) {
	if v == nil {
		// Use same structure as the nil serializer from the Nexus Go SDK.
		return &nexus.Content{Header: nexus.Header{}}, nil
	}
	payload, ok := v.(*commonpb.Payload)
	if !ok {
		return nil, fmt.Errorf("%w: cannot serialize %v", errSerializer, v)
	}

	// Use the "nil" Nexus Content representation for nil Payloads.
	if payload == nil {
		// Use same structure as the nil serializer from the Nexus Go SDK.
		return &nexus.Content{Header: nexus.Header{}}, nil
	}

	kind := classifyPayload(payload)
	if kind == payloadSentWhole {
		return xTemporalPayload(payload)
	}
	return &nexus.Content{Header: payloadContentHeader(payload, kind), Data: payload.Data}, nil
}

// payloadKind is how a payload is sent: as raw content, with the payload data as the body and a header describing
// it, or whole, as an application/x-temporal-payload.
type payloadKind int

const (
	payloadSentWhole payloadKind = iota
	payloadUnknownContent
	payloadJSONProtobuf
	payloadBinaryProtobuf
	payloadJSON
	payloadNull
	payloadBinaryPlain
)

// classifyPayload decides how a payload is sent. It allocates nothing. Serialize and serializedPayloadLength share it,
// so the length of a body is known without building its header.
func classifyPayload(payload *commonpb.Payload) payloadKind {
	if len(payload.GetMetadata()) == 0 {
		return payloadSentWhole
	}
	hasMessageType := len(payload.Metadata["messageType"]) > 0
	switch string(payload.Metadata["encoding"]) {
	case "unknown/nexus-content":
		return payloadUnknownContent
	case "json/protobuf":
		if len(payload.Metadata) == 2 && hasMessageType {
			return payloadJSONProtobuf
		}
	case "binary/protobuf":
		if len(payload.Metadata) == 2 && hasMessageType {
			return payloadBinaryProtobuf
		}
	case "json/plain":
		if len(payload.Metadata) == 1 {
			return payloadJSON
		}
	case "binary/null":
		if len(payload.Metadata) == 1 {
			return payloadNull
		}
	case "binary/plain":
		if len(payload.Metadata) == 1 {
			return payloadBinaryPlain
		}
	default:
	}
	return payloadSentWhole
}

// payloadContentHeader builds the Nexus content header of a payload that is sent as raw content.
func payloadContentHeader(payload *commonpb.Payload, kind payloadKind) nexus.Header {
	header := nexus.Header{}
	messageType := string(payload.Metadata["messageType"])
	switch kind { // nolint:exhaustive // Nothing to add for the null content.
	case payloadUnknownContent:
		for k, v := range payload.Metadata {
			if k != "encoding" {
				header[k] = string(v)
			}
		}
	case payloadJSONProtobuf:
		header["type"] = fmt.Sprintf("application/json; format=protobuf; message-type=%q", messageType)
	case payloadBinaryProtobuf:
		header["type"] = fmt.Sprintf("application/x-protobuf; message-type=%q", messageType)
	case payloadJSON:
		header["type"] = "application/json"
	case payloadBinaryPlain:
		header["type"] = "application/octet-stream"
	default:
	}
	return header
}

// serializedPayloadLength is the length of the body Serialize produces for the payload, computed without building
// it or its header: the data itself for raw content, or the marshaled payload otherwise. Content headers are not
// counted.
func serializedPayloadLength(payload *commonpb.Payload) int {
	if classifyPayload(payload) == payloadSentWhole {
		return proto.Size(payload)
	}
	return len(payload.GetData())
}

func xTemporalPayload(payload *commonpb.Payload) (*nexus.Content, error) {
	data, err := payload.Marshal()
	if err != nil {
		return nil, fmt.Errorf("%w: payload marshal error: %w", errSerializer, err)
	}
	return &nexus.Content{
		Header: nexus.Header{"type": "application/x-temporal-payload"},
		Data:   data,
	}, nil
}

// EncodeSystemPayload will marshal the supplied value into a commonpb.Payload, flagged
// as a "system" payload. Meaning it is an envelope type that should bypass a decode
// step on the client.
func EncodeSystemPayload(value any) (*commonpb.Payload, error) {
	encodedPayload, err := sdk.PreferProtoDataConverter.ToPayload(value)
	if err != nil {
		return nil, err
	}

	if encoding := string(encodedPayload.Metadata["encoding"]); encoding != "binary/protobuf" {
		return nil, fmt.Errorf("system payload must be encoded as binary/protobuf but got %q", encoding)
	}
	if messageType := string(encodedPayload.Metadata["messageType"]); messageType == "" {
		return nil, errors.New("system payload is missing messageType metadata")
	}

	encodedPayload.Metadata[SystemPayloadMetadataKey] = []byte("true")
	return encodedPayload, nil
}

var PayloadSerializer nexus.Serializer = payloadSerializer{}
