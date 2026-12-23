package laravelnats

import (
	"encoding/json/v2"
	"fmt"
)

// Raw is a message body that is sent and received as it is, for a payload that
// isn't JSON, such as text or Protobuf. Use it as the whole message:
//
//	laravelnats.Publish(ctx, "sensors.7", laravelnats.Raw(frame))
//	laravelnats.Request[laravelnats.Raw](ctx, "device.7", laravelnats.Raw("ping"))
//	laravelnats.Subscribe("sensors.{id}", func(ctx context.Context, body laravelnats.Raw) error { ... })
//
// [Publish], [PublishDurable], [Request], [RequestMany], [Subscribe], [Reply]
// and [ReplyMany] take it wherever they take a JSON value. Only the type Raw
// itself does this: a *Raw, or a Raw inside another value, is JSON, like any
// []byte. Strict has no effect on it. An empty Raw from [ReplyMany] looks like
// the end marker to [UntilEmpty], so to send one, mark the end with a header
// and stop at it with [Sentinel].
type Raw []byte

func encodeBody(v any) ([]byte, error) {
	if raw, ok := v.(Raw); ok {
		return append([]byte{}, raw...), nil
	}

	return json.Marshal(v)
}

func decodeBody[T any](data []byte, strict bool) (T, error) {
	var v T
	if raw, ok := any(&v).(*Raw); ok {
		*raw = data
		return v, nil
	}
	if err := json.Unmarshal(data, &v, json.RejectUnknownMembers(strict)); err != nil {
		return v, fmt.Errorf("decode it into %T: %w", v, err)
	}

	return v, nil
}
