package proxy

import (
	"fmt"

	"github.com/jesthanpham/faultproxy/internal/pgwire"
)

// The same letter can mean different things in each direction ('C' is Close from a client but CommandComplete
// from the server), so there are two tables.
var clientNames = map[byte]string{
	'B': "Bind", 'C': "Close", 'D': "Describe", 'E': "Execute", 'F': "FunctionCall", 'H': "Flush", 'P': "Parse",
	'Q': "Query", 'S': "Sync", 'X': "Terminate", 'c': "CopyDone", 'd': "CopyData", 'f': "CopyFail", 'p': "login reply",
}

var serverNames = map[byte]string{
	'1': "ParseComplete", '2': "BindComplete", '3': "CloseComplete", 'A': "NotificationResponse", 'C': "CommandComplete",
	'D': "DataRow", 'E': "ErrorResponse", 'G': "CopyInResponse", 'H': "CopyOutResponse", 'I': "EmptyQueryResponse",
	'K': "BackendKeyData", 'N': "NoticeResponse", 'R': "Authentication", 'S': "ParameterStatus", 'T': "RowDescription",
	'V': "FunctionCallResponse", 'W': "CopyBothResponse", 'Z': "ReadyForQuery", 'c': "CopyDone", 'd': "CopyData",
	'n': "NoData", 's': "PortalSuspended", 't': "ParameterDescription", 'v': "NegotiateProtocolVersion",
}

// describe names a message for the log. It never prints content from the client, so no passwords and no data.
func describe(names map[byte]string, m pgwire.Message) string {
	name := names[m.Type]
	if name == "" {
		name = fmt.Sprintf("unknown message %q", m.Type)
	}
	if name == "CommandComplete" {
		name += " " + pgwire.CommandTag(m)
	}
	return name
}
