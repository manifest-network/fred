// Deliberately invalid. Only the custody owner may use the private
// transport. A workflow cannot obtain an import socket by importing it.
package foreignstream

import "github.com/manifest-network/fred/internal/backend/shared/internal/stream"

var _ = stream.ConfirmImport
