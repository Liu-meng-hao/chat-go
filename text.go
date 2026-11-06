package walkgo

func MAx[T comparable](a T, b T) T {
	if a == b {
		return a
	} else {
		return b
	}
}
