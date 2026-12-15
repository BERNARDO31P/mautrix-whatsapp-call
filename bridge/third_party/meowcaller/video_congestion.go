package meowcaller

// videoCongestionRecovery is called under the video sender lock. Dropping a
// reference frame requires a fresh IDR. A dropped recovery IDR requests another
// one, while subsequent delta drops do not repeatedly notify the source.
func videoCongestionRecovery(required *bool, idr bool) bool {
	ask := !*required || idr
	*required = true
	return ask
}
