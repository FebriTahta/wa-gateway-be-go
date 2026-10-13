package wa

import (
	"math/rand/v2"
	"testing"
)

func TestRenderTemplate(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	vars := map[string]string{"nama": "Rina", "kota": "", "nomor": "6281"}
	cases := map[string]string{
		"Halo {nama}!":                  "Halo Rina!",
		"Halo {NAMA}, dari {kota:luar}": "Halo Rina, dari luar",
		"Halo {panggilan:Kak} {nama}":   "Halo Kak Rina",
		"Hai {unknown}.":                "Hai .",
		"No: {nomor}":                   "No: 6281",
		"Kode {1-2} tetap":              "Kode {1-2} tetap",
		"Promo { nama }":                "Promo Rina",
	}
	for in, want := range cases {
		if got := RenderTemplate(in, vars, rng); got != want {
			t.Errorf("%q → %q, want %q", in, got, want)
		}
	}

	seen := map[string]bool{}
	for range 200 {
		seen[RenderTemplate("{Halo|Hai|Hei} {nama}", vars, rng)] = true
	}
	for _, w := range []string{"Halo Rina", "Hai Rina", "Hei Rina"} {
		if !seen[w] {
			t.Errorf("spintax never produced %q (got %v)", w, seen)
		}
	}
}
