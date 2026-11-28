// Package geo holds the small amount of geography fraud detection needs:
// real city coordinates for the simulator and great-circle distance.
package geo

import "math"

// City is a place cardholders live and merchants trade.
type City struct {
	Name string
	Lat  float64
	Lon  float64
}

// Cities are real coordinates. Kitchener-Waterloo is first because that is
// where the simulated cardholders mostly live.
var Cities = []City{
	{"Waterloo", 43.4643, -80.5204},
	{"Kitchener", 43.4516, -80.4925},
	{"Toronto", 43.6532, -79.3832},
	{"Hamilton", 43.2557, -79.8711},
	{"London", 42.9849, -81.2453},
	{"Ottawa", 45.4215, -75.6972},
	{"Montreal", 45.5019, -73.5674},
	{"Quebec City", 46.8139, -71.2080},
	{"Halifax", 44.6488, -63.5752},
	{"Winnipeg", 49.8951, -97.1384},
	{"Calgary", 51.0447, -114.0719},
	{"Edmonton", 53.5461, -113.4938},
	{"Vancouver", 49.2827, -123.1207},
	{"Victoria", 48.4284, -123.3656},
	{"New York", 40.7128, -74.0060},
	{"Chicago", 41.8781, -87.6298},
	{"Miami", 25.7617, -80.1918},
	{"Los Angeles", 34.0522, -118.2437},
}

const earthRadiusKm = 6371.0088

// HaversineKm is the great-circle distance between two points.
func HaversineKm(lat1, lon1, lat2, lon2 float64) float64 {
	rad := math.Pi / 180
	dLat := (lat2 - lat1) * rad
	dLon := (lon2 - lon1) * rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * earthRadiusKm * math.Asin(math.Min(1, math.Sqrt(a)))
}

// LocalHour approximates local solar time from longitude (15 degrees per
// hour). It ignores time zones on purpose: the question is "is it 3am where
// this card is being used", and the sun answers that better than politics.
func LocalHour(utcHour int, lon float64) int {
	h := utcHour + int(math.Round(lon/15))
	return ((h % 24) + 24) % 24
}
