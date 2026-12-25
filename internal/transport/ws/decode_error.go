package ws

import (
	"encoding/json"
	"errors"
	"fmt"
)

// DescribeDecodeError says what was wrong with a payload a peer sent without
// quoting the payload. The decoder's own message for a number that does not
// fit its field repeats the number as sent, which can be as long as a frame,
// so a log line that printed the error would carry that much text of the
// peer's choosing. The description names the field and the type it should
// hold, both taken from this build's own structs, and nothing the peer
// chose. payloadName is what the payload should have been ("hello",
// "welcome", "gossip message").
func DescribeDecodeError(err error, payloadName string) string {
	var typeError *json.UnmarshalTypeError
	if errors.As(err, &typeError) && typeError.Field != "" {
		return fmt.Sprintf("field %s does not hold a value of type %s", typeError.Field, typeError.Type)
	}
	return fmt.Sprintf("the payload is not a %s object", payloadName)
}
