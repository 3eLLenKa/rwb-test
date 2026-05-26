package bloom

import "math"

type Filter struct {
	bits []uint64
	m    uint64
	k    uint
}

func New(n uint64, fpRate float64) *Filter {
	if n == 0 {
		n = 1
	}

	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}

	m := uint64(math.Ceil(-float64(n) * math.Log(fpRate) / (math.Ln2 * math.Ln2)))
	if m == 0 {
		m = 64
	}

	k := uint(math.Ceil((float64(m) / float64(n)) * math.Ln2))
	if k == 0 {
		k = 1
	}

	words := (m + 63) / 64

	return &Filter{bits: make([]uint64, words), m: m, k: k}
}

func (f *Filter) TestAndAdd(key string) (existed bool) {
	base := fnv64a(key)

	h1 := splitmix64(base)
	h2 := splitmix64(base + 0x9e3779b97f4a7c15)

	if h2 == 0 {
		h2 = 0x9e3779b97f4a7c15
	}

	existed = true
	for i := uint(0); i < f.k; i++ {
		pos := (h1 + uint64(i)*h2) % f.m
		idx := pos / 64
		mask := uint64(1) << (pos % 64)
		if f.bits[idx]&mask == 0 {
			existed = false
			f.bits[idx] |= mask
		}
	}

	return existed
}

func (f *Filter) Reset() {
	for i := range f.bits {
		f.bits[i] = 0
	}
}

func fnv64a(key string) uint64 {
	var h uint64 = 14695981039346656037

	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= 1099511628211
	}

	return h
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb

	return x ^ (x >> 31)
}
