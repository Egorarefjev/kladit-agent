package inteldrm

import "regexp"

var identity = regexp.MustCompile(`^INTEL-PCI-[0-9a-f]{4}-[0-9a-f]{2}-[0-9a-f]{2}-[0-7]-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{2}$`)

func ValidIdentity(id string) bool { return identity.MatchString(id) }
