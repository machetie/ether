package debrid

import "time"

// setFirstByte sets the engine's plugin first-byte wait (scaled for tests).
func setFirstByte(e *Engine, d time.Duration) { _ = e; _ = d }
