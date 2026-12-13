package json

import "unsafe"

func unsafeStringData(s string) *byte { return unsafe.StringData(s) }
