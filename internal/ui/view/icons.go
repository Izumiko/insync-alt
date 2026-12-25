package view

import (
	"bytes"
	_ "embed"
	"image"
	"image/color"
	"image/png"
	"math"
	"strings"
	"sync"
)

//go:embed assets/app_icon.png
var appIconPNG []byte

// AppIconPNG returns the 256x256 PNG application icon used for windows.
func AppIconPNG() []byte {
	return bytes.Clone(appIconPNG)
}

type iconCacheKey struct {
	state        string
	hasConflicts bool
}

var (
	iconCacheMu sync.Mutex
	iconCache   = make(map[iconCacheKey][]byte)
)

// StateIconPNG returns a cached 32x32 NRGBA PNG tray icon colored for state,
// with a top-right corner dot badge when pendingConflicts > 0.
func StateIconPNG(state string, pendingConflicts int) []byte {
	key := iconCacheKey{
		state:        strings.ToLower(strings.TrimSpace(state)),
		hasConflicts: pendingConflicts > 0,
	}

	iconCacheMu.Lock()
	if cached, ok := iconCache[key]; ok {
		out := bytes.Clone(cached)
		iconCacheMu.Unlock()
		return out
	}
	iconCacheMu.Unlock()

	rendered := renderStateIconPNG(key.state, key.hasConflicts)

	iconCacheMu.Lock()
	iconCache[key] = rendered
	out := bytes.Clone(rendered)
	iconCacheMu.Unlock()
	return out
}

func stateIconColor(state string) color.NRGBA {
	switch state {
	case "idle":
		return color.NRGBA{R: 34, G: 197, B: 94, A: 255}
	case "scanning":
		return color.NRGBA{R: 14, G: 165, B: 233, A: 255}
	case "syncing":
		return color.NRGBA{R: 37, G: 99, B: 235, A: 255}
	case "paused":
		return color.NRGBA{R: 245, G: 158, B: 11, A: 255}
	case "conflict":
		return color.NRGBA{R: 249, G: 115, B: 22, A: 255}
	case "degraded":
		return color.NRGBA{R: 239, G: 68, B: 68, A: 255}
	case "offline":
		return color.NRGBA{R: 100, G: 116, B: 139, A: 255}
	case "disconnected":
		return color.NRGBA{R: 148, G: 163, B: 184, A: 255}
	default:
		return color.NRGBA{R: 148, G: 163, B: 184, A: 255}
	}
}

func renderStateIconPNG(state string, hasConflicts bool) []byte {
	const size = 32
	img := image.NewNRGBA(image.Rect(0, 0, size, size))

	baseColor := stateIconColor(state)
	white := color.NRGBA{R: 255, G: 255, B: 255, A: 255}
	badgeColor := color.NRGBA{R: 220, G: 38, B: 38, A: 255}

	const cx, cy = 15.5, 16.0
	drawCircle(img, cx, cy, 12.5, baseColor)
	drawRing(img, cx, cy, 6.2, 8.2, white)
	drawCircle(img, cx, cy, 2.3, white)

	if hasConflicts {
		const bx, by = 24.5, 7.5
		drawCircle(img, bx, by, 6.4, white)
		drawCircle(img, bx, by, 4.6, badgeColor)
	}

	var buf bytes.Buffer
	_ = png.Encode(&buf, img)
	return buf.Bytes()
}

func drawCircle(img *image.NRGBA, cx, cy, radius float64, c color.NRGBA) {
	b := img.Bounds()
	for y := b.Min.Y; y < b.Max.Y; y++ {
		for x := b.Min.X; x < b.Max.X; x++ {
			dist := math.Hypot(float64(x)-cx, float64(y)-cy)
			alpha := clamp01(radius + 0.5 - dist)
			if alpha > 0 {
				blendPixel(img, x, y, c, alpha)
			}
		}
	}
}

func drawRing(img *image.NRGBA, cx, cy, innerR, outerR float64, c color.NRGBA) {
	b := img.Bounds()
	for y := b.Min.Y; y < b.Max.Y; y++ {
		for x := b.Min.X; x < b.Max.X; x++ {
			dist := math.Hypot(float64(x)-cx, float64(y)-cy)
			outer := clamp01(outerR + 0.5 - dist)
			inner := clamp01(dist - (innerR - 0.5))
			alpha := outer * inner
			if alpha > 0 {
				blendPixel(img, x, y, c, alpha)
			}
		}
	}
}

func blendPixel(img *image.NRGBA, x, y int, src color.NRGBA, coverage float64) {
	sa := (float64(src.A) / 255.0) * coverage
	if sa <= 0 {
		return
	}
	dst := img.NRGBAAt(x, y)
	da := float64(dst.A) / 255.0
	outA := sa + da*(1-sa)
	if outA <= 0 {
		return
	}
	r := (float64(src.R)*sa + float64(dst.R)*da*(1-sa)) / outA
	g := (float64(src.G)*sa + float64(dst.G)*da*(1-sa)) / outA
	b := (float64(src.B)*sa + float64(dst.B)*da*(1-sa)) / outA
	img.SetNRGBA(x, y, color.NRGBA{
		R: uint8(math.Round(r)),
		G: uint8(math.Round(g)),
		B: uint8(math.Round(b)),
		A: uint8(math.Round(outA * 255)),
	})
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
