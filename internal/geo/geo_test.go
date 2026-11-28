package geo

import (
	"math"
	"testing"
)

func TestHaversineKnownDistances(t *testing.T) {
	cases := []struct {
		a, b string
		km   float64
	}{
		{"Toronto", "Vancouver", 3358},
		{"Toronto", "Montreal", 504},
		{"Waterloo", "Kitchener", 3},
		{"New York", "Los Angeles", 3936},
	}
	for _, c := range cases {
		a, b := find(t, c.a), find(t, c.b)
		got := HaversineKm(a.Lat, a.Lon, b.Lat, b.Lon)
		if math.Abs(got-c.km) > math.Max(0.5, 0.02*c.km) {
			t.Errorf("%s to %s: got %.0f km, want about %.0f", c.a, c.b, got, c.km)
		}
	}
}

func TestHaversineSymmetricAndZero(t *testing.T) {
	if d := HaversineKm(10, 20, 10, 20); d != 0 {
		t.Fatalf("same point = %v", d)
	}
	if a, b := HaversineKm(1, 2, 30, 40), HaversineKm(30, 40, 1, 2); math.Abs(a-b) > 1e-9 {
		t.Fatalf("not symmetric: %v vs %v", a, b)
	}
	// Antipodes: half the Earth's circumference, and no NaN from rounding.
	if d := HaversineKm(0, 0, 0, 180); math.IsNaN(d) || math.Abs(d-20015) > 5 {
		t.Fatalf("antipode = %v", d)
	}
}

func TestLocalHour(t *testing.T) {
	cases := []struct {
		utc  int
		lon  float64
		want int
	}{
		{17, -80.5, 12}, // Waterloo noon
		{3, -123.1, 19}, // Vancouver evening, previous day
		{23, 139.7, 8},  // Tokyo next morning
		{0, 0, 0},
	}
	for _, c := range cases {
		if got := LocalHour(c.utc, c.lon); got != c.want {
			t.Errorf("LocalHour(%d, %v) = %d, want %d", c.utc, c.lon, got, c.want)
		}
	}
}

func find(t *testing.T, name string) City {
	for _, c := range Cities {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("no city %s", name)
	return City{}
}
