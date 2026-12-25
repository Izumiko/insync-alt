//go:build ignore

package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"math"
	"os"
	"path/filepath"
	"slices"
)

var iconSizes = []int{16, 24, 32, 48, 64, 128, 256}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "gen_winres: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	pngFrames := make([][]byte, len(iconSizes))
	for i, sz := range iconSizes {
		img := renderAppIcon(sz)
		var buf bytes.Buffer
		enc := png.Encoder{CompressionLevel: png.BestCompression}
		if err := enc.Encode(&buf, img); err != nil {
			return fmt.Errorf("encode %dx%d PNG: %w", sz, sz, err)
		}
		pngFrames[i] = buf.Bytes()
	}

	appPNGPath := filepath.Join("internal", "ui", "view", "assets", "app_icon.png")
	if err := os.MkdirAll(filepath.Dir(appPNGPath), 0o755); err != nil {
		return fmt.Errorf("create assets dir: %w", err)
	}
	if err := os.WriteFile(appPNGPath, pngFrames[len(pngFrames)-1], 0o644); err != nil {
		return fmt.Errorf("write %s: %w", appPNGPath, err)
	}

	icoBytes := buildICO(iconSizes, pngFrames)
	icoPath := filepath.Join("cmd", "syncui", "icon.ico")
	if err := os.WriteFile(icoPath, icoBytes, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", icoPath, err)
	}

	for _, arch := range []string{"amd64", "arm64"} {
		syso, err := buildWinResSyso(arch, iconSizes, pngFrames)
		if err != nil {
			return fmt.Errorf("build syso (%s): %w", arch, err)
		}
		sysoPath := filepath.Join("cmd", "syncui", fmt.Sprintf("rsrc_windows_%s.syso", arch))
		if err := os.WriteFile(sysoPath, syso, 0o644); err != nil {
			return fmt.Errorf("write %s: %w", sysoPath, err)
		}
	}

	fmt.Printf("generated %s, %s, and Windows .syso resources (amd64, arm64)\n", appPNGPath, icoPath)
	return nil
}

type vec2 struct {
	x, y float64
}

type rgbaF struct {
	r, g, b, a float64
}

func mixRGBA(a, b rgbaF, t float64) rgbaF {
	t = clamp01(t)
	return rgbaF{
		r: a.r + (b.r-a.r)*t,
		g: a.g + (b.g-a.g)*t,
		b: a.b + (b.b-a.b)*t,
		a: a.a + (b.a-a.a)*t,
	}
}

func over(dst, src rgbaF) rgbaF {
	// Premultiplied alpha-over compositing where src.rgb are straight and src.a is coverage/alpha.
	sa := clamp01(src.a)
	if sa <= 0 {
		return dst
	}
	inv := 1.0 - sa
	return rgbaF{
		r: src.r*sa + dst.r*inv,
		g: src.g*sa + dst.g*inv,
		b: src.b*sa + dst.b*inv,
		a: sa + dst.a*inv,
	}
}

func renderAppIcon(size int) *image.NRGBA {
	img := image.NewNRGBA(image.Rect(0, 0, size, size))
	const sub = 4
	aa := 0.85 / float64(size)
	if size <= 24 {
		aa = 1.0 / float64(size)
	}

	for y := 0; y < size; y++ {
		for x := 0; x < size; x++ {
			var acc rgbaF
			for sy := 0; sy < sub; sy++ {
				v := (float64(y) + (float64(sy)+0.5)/float64(sub)) / float64(size)
				for sx := 0; sx < sub; sx++ {
					u := (float64(x) + (float64(sx)+0.5)/float64(sub)) / float64(size)
					s := sampleIcon(u, v, aa)
					acc.r += s.r
					acc.g += s.g
					acc.b += s.b
					acc.a += s.a
				}
			}
			const invN = 1.0 / float64(sub*sub)
			acc.r *= invN
			acc.g *= invN
			acc.b *= invN
			acc.a *= invN

			if acc.a <= 1e-6 {
				continue
			}
			img.SetNRGBA(x, y, color.NRGBA{
				R: toByte(acc.r / acc.a),
				G: toByte(acc.g / acc.a),
				B: toByte(acc.b / acc.a),
				A: toByte(acc.a),
			})
		}
	}
	return img
}

func sampleIcon(u, v, aa float64) rgbaF {
	// Outer rounded-square squircle bounds [0.055, 0.945].
	dBadge := sdRoundedBox(u-0.5, v-0.5, 0.445, 0.445, 0.205)
	badgeCov := smoothstep(aa, -aa, dBadge)
	if badgeCov <= 0 {
		return rgbaF{}
	}

	// Diagonal gradient: #1D4ED8 -> #2563EB -> #0EA5E9.
	cTopLeft := rgbaF{r: 29.0 / 255.0, g: 78.0 / 255.0, b: 216.0 / 255.0, a: 1}
	cMid := rgbaF{r: 37.0 / 255.0, g: 99.0 / 255.0, b: 235.0 / 255.0, a: 1}
	cBotRight := rgbaF{r: 14.0 / 255.0, g: 165.0 / 255.0, b: 233.0 / 255.0, a: 1}

	gradT := clamp01(0.55*u + 0.45*v)
	var bg rgbaF
	if gradT < 0.45 {
		bg = mixRGBA(cTopLeft, cMid, gradT/0.45)
	} else {
		bg = mixRGBA(cMid, cBotRight, (gradT-0.45)/0.55)
	}

	// Soft top-left specular glow.
	glowDist := math.Hypot(u-0.24, v-0.20)
	glow := math.Pow(clamp01(1.0-glowDist/0.62), 2.0) * 0.16
	bg = over(bg, rgbaF{r: 1, g: 1, b: 1, a: glow})

	// Subtle inner top-edge rim highlight.
	if dBadge > -0.022 {
		rim := smoothstep(-0.022, -0.004, dBadge) * (0.20 * (1.0 - 0.55*v))
		bg = over(bg, rgbaF{r: 1, g: 1, b: 1, a: rim})
	}

	// Soft cloud drop shadow.
	dShadow := sdCloud(u, v-0.022)
	shadowAlpha := smoothstep(0.048, -0.015, dShadow) * 0.22
	bg = over(bg, rgbaF{r: 12.0 / 255.0, g: 28.0 / 255.0, b: 74.0 / 255.0, a: shadowAlpha})

	// Crisp white cloud silhouette.
	dCloud := sdCloud(u, v)
	cloudCov := smoothstep(aa, -aa, dCloud)
	if cloudCov > 0 {
		cloudGrad := clamp01((v - 0.26) / 0.45)
		cloudCol := mixRGBA(
			rgbaF{r: 1, g: 1, b: 1, a: 1},
			rgbaF{r: 241.0 / 255.0, g: 246.0 / 255.0, b: 1, a: 1},
			cloudGrad*0.65,
		)
		cloudCol.a = cloudCov
		bg = over(bg, cloudCol)

		// Bidirectional sync loop emblem inside the cloud body.
		dSync := sdSyncArrows(u, v)
		syncCov := smoothstep(aa, -aa, dSync) * cloudCov
		if syncCov > 0 {
			syncT := clamp01(0.5*(u-0.34)/0.32 + 0.5*(v-0.38)/0.28)
			syncCol := mixRGBA(
				rgbaF{r: 29.0 / 255.0, g: 78.0 / 255.0, b: 216.0 / 255.0, a: 1},
				rgbaF{r: 2.0 / 255.0, g: 132.0 / 255.0, b: 199.0 / 255.0, a: 1},
				syncT,
			)
			syncCol.a = syncCov
			bg = over(bg, syncCol)
		}
	}

	// Apply badge squircle alpha mask cleanly.
	return rgbaF{
		r: bg.r * badgeCov,
		g: bg.g * badgeCov,
		b: bg.b * badgeCov,
		a: badgeCov,
	}
}

func sdCloud(u, v float64) float64 {
	// Symmetric-balanced 3-puff cloud + flat rounded bottom at y = 0.705.
	left := sdCircle(u, v, 0.330, 0.555, 0.150)
	top := sdCircle(u, v, 0.490, 0.445, 0.185)
	right := sdCircle(u, v, 0.680, 0.565, 0.140)
	base := sdCapsule(u, v, 0.330, 0.580, 0.680, 0.580, 0.125)
	return min(min(left, top), min(right, base))
}

func sdSyncArrows(u, v float64) float64 {
	const (
		cx = 0.500
		cy = 0.520
		r  = 0.106
		hw = 0.022
	)

	// Top clockwise arc: -155 deg to -35 deg, arrowhead tip around -16 deg.
	topArc := sdArc(u, v, cx, cy, r, hw, degToRad(-155), degToRad(-38))
	topHead := sdArrowHead(u, v, cx, cy, r, degToRad(-38), degToRad(-15), 0.044)

	// Bottom clockwise arc: +25 deg to +142 deg, arrowhead tip around +165 deg.
	botArc := sdArc(u, v, cx, cy, r, hw, degToRad(25), degToRad(142))
	botHead := sdArrowHead(u, v, cx, cy, r, degToRad(142), degToRad(165), 0.044)

	return min(min(topArc, topHead), min(botArc, botHead))
}

func sdArc(u, v, cx, cy, radius, halfWidth, a0, a1 float64) float64 {
	// Sample distance to circular arc from angle a0 to a1 (a1 > a0, clockwise in screen coords).
	dx, dy := u-cx, v-cy
	theta := math.Atan2(dy, dx)

	// Unwrap theta relative to arc midpoint.
	mid := 0.5 * (a0 + a1)
	halfSpan := 0.5 * (a1 - a0)
	delta := wrapAngle(theta - mid)
	if math.Abs(delta) <= halfSpan {
		return math.Abs(math.Hypot(dx, dy)-radius) - halfWidth
	}

	p0 := vec2{cx + radius*math.Cos(a0), cy + radius*math.Sin(a0)}
	p1 := vec2{cx + radius*math.Cos(a1), cy + radius*math.Sin(a1)}
	d0 := math.Hypot(u-p0.x, v-p0.y) - halfWidth
	d1 := math.Hypot(u-p1.x, v-p1.y) - halfWidth
	return min(d0, d1)
}

func sdArrowHead(u, v, cx, cy, radius, baseAngle, tipAngle, halfBase float64) float64 {
	// Triangle with base perpendicular to circle at baseAngle and apex at tipAngle on the circle.
	bx, by := cx+radius*math.Cos(baseAngle), cy+radius*math.Sin(baseAngle)
	nx, ny := math.Cos(baseAngle), math.Sin(baseAngle) // radial outward normal

	p1 := vec2{bx + nx*halfBase, by + ny*halfBase}
	p2 := vec2{bx - nx*halfBase, by - ny*halfBase}
	p3 := vec2{cx + radius*math.Cos(tipAngle), cy + radius*math.Sin(tipAngle)}

	return sdTriangle(vec2{u, v}, p1, p2, p3)
}

func sdTriangle(p, a, b, c vec2) float64 {
	e0 := vec2{b.x - a.x, b.y - a.y}
	e1 := vec2{c.x - b.x, c.y - b.y}
	e2 := vec2{a.x - c.x, a.y - c.y}
	v0 := vec2{p.x - a.x, p.y - a.y}
	v1 := vec2{p.x - b.x, p.y - b.y}
	v2 := vec2{p.x - c.x, p.y - c.y}

	pq0 := sub2(v0, mul2(e0, clamp01(dot2(v0, e0)/dot2(e0, e0))))
	pq1 := sub2(v1, mul2(e1, clamp01(dot2(v1, e1)/dot2(e1, e1))))
	pq2 := sub2(v2, mul2(e2, clamp01(dot2(v2, e2)/dot2(e2, e2))))

	s := sign(e0.x*e2.y - e0.y*e2.x)
	dx := min(min(dot2(pq0, pq0), dot2(pq1, pq1)), dot2(pq2, pq2))
	dy := min(min(s*(v0.x*e0.y-v0.y*e0.x), s*(v1.x*e1.y-v1.y*e1.x)), s*(v2.x*e2.y-v2.y*e2.x))
	return -math.Sqrt(dx) * sign(dy)
}

func sdRoundedBox(x, y, bx, by, r float64) float64 {
	qx := math.Abs(x) - bx + r
	qy := math.Abs(y) - by + r
	return math.Hypot(max(qx, 0), max(qy, 0)) + min(max(qx, qy), 0) - r
}

func sdCircle(u, v, cx, cy, r float64) float64 {
	return math.Hypot(u-cx, v-cy) - r
}

func sdCapsule(u, v, ax, ay, bx, by, r float64) float64 {
	pax, pay := u-ax, v-ay
	bax, bay := bx-ax, by-ay
	h := clamp01((pax*bax + pay*bay) / (bax*bax + bay*bay))
	return math.Hypot(pax-bax*h, pay-bay*h) - r
}

func sub2(a, b vec2) vec2      { return vec2{a.x - b.x, a.y - b.y} }
func mul2(a vec2, s float64) vec2 { return vec2{a.x * s, a.y * s} }
func dot2(a, b vec2) float64   { return a.x*b.x + a.y*b.y }
func degToRad(d float64) float64 { return d * math.Pi / 180.0 }

func wrapAngle(a float64) float64 {
	for a > math.Pi {
		a -= 2 * math.Pi
	}
	for a < -math.Pi {
		a += 2 * math.Pi
	}
	return a
}

func sign(x float64) float64 {
	if x < 0 {
		return -1
	}
	return 1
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

func smoothstep(edge0, edge1, x float64) float64 {
	t := clamp01((x - edge0) / (edge1 - edge0))
	return t * t * (3 - 2*t)
}

func toByte(v float64) uint8 {
	v = clamp01(v)
	return uint8(math.Round(v * 255.0))
}

func buildICO(sizes []int, pngFrames [][]byte) []byte {
	var out bytes.Buffer
	_ = binary.Write(&out, binary.LittleEndian, [3]uint16{0, 1, uint16(len(sizes))})
	offset := 6 + 16*len(sizes)
	for i, sz := range sizes {
		dim := byte(sz)
		if sz >= 256 {
			dim = 0
		}
		out.Write([]byte{dim, dim, 0, 0})
		_ = binary.Write(&out, binary.LittleEndian, [2]uint16{1, 32})
		_ = binary.Write(&out, binary.LittleEndian, [2]uint32{uint32(len(pngFrames[i])), uint32(offset)})
		offset += len(pngFrames[i])
	}
	for _, frame := range pngFrames {
		out.Write(frame)
	}
	return out.Bytes()
}

func buildWinResSyso(goarch string, sizes []int, pngFrames [][]byte) ([]byte, error) {
	arch, ok := map[string]struct{ machine, relocation uint16 }{
		"amd64": {0x8664, 0x0003}, // IMAGE_REL_AMD64_ADDR32NB
		"arm64": {0xAA64, 0x0002}, // IMAGE_REL_ARM64_ADDR32NB
	}[goarch]
	if !ok {
		return nil, fmt.Errorf("unsupported Windows arch %q", goarch)
	}

	const (
		rtIcon      uint16 = 3
		rtGroupIcon uint16 = 14
		rtManifest  uint16 = 24
		langENUS    uint16 = 0x0409
	)

	res := map[uint16]map[uint16][]byte{
		rtIcon:     make(map[uint16][]byte, len(pngFrames)),
		rtManifest: {1: []byte(windowsManifest())},
	}

	var group bytes.Buffer
	_ = binary.Write(&group, binary.LittleEndian, [3]uint16{0, 1, uint16(len(pngFrames))})
	for i, frame := range pngFrames {
		id := uint16(i + 1)
		res[rtIcon][id] = frame
		dim := byte(sizes[i])
		if sizes[i] >= 256 {
			dim = 0
		}
		group.Write([]byte{dim, dim, 0, 0})
		_ = binary.Write(&group, binary.LittleEndian, [2]uint16{1, 32})
		_ = binary.Write(&group, binary.LittleEndian, uint32(len(frame)))
		_ = binary.Write(&group, binary.LittleEndian, id)
	}
	res[rtGroupIcon] = map[uint16][]byte{1: group.Bytes()}

	types := sortedKeys(res)
	dirSize := func(n int) int { return 16 + 8*n }
	size := dirSize(len(types))
	count := 0
	for _, t := range types {
		size += dirSize(len(res[t])) + len(res[t])*dirSize(1)
		count += len(res[t])
	}
	entriesAt := size
	dataAt := entriesAt + 16*count

	raw := make([]byte, dataAt)
	le := binary.LittleEndian
	setDirCount := func(at, n int) {
		le.PutUint16(raw[at+14:], uint16(n))
	}

	var relocs []uint32
	var data bytes.Buffer
	setDirCount(0, len(types))
	next := dirSize(len(types))
	entry := entriesAt
	for i, t := range types {
		le.PutUint32(raw[16+8*i:], uint32(t))
		le.PutUint32(raw[16+8*i+4:], uint32(next)|0x80000000)

		ids := sortedKeys(res[t])
		idDir := next
		setDirCount(idDir, len(ids))
		next += dirSize(len(ids))

		for j, id := range ids {
			le.PutUint32(raw[idDir+16+8*j:], uint32(id))
			le.PutUint32(raw[idDir+16+8*j+4:], uint32(next)|0x80000000)
			setDirCount(next, 1)
			le.PutUint32(raw[next+16:], uint32(langENUS))
			le.PutUint32(raw[next+20:], uint32(entry))
			next += dirSize(1)

			for data.Len()%8 != 0 {
				data.WriteByte(0)
			}
			le.PutUint32(raw[entry:], uint32(dataAt+data.Len()))
			le.PutUint32(raw[entry+4:], uint32(len(res[t][id])))
			relocs = append(relocs, uint32(entry))
			entry += 16
			data.Write(res[t][id])
		}
	}

	raw = append(raw, data.Bytes()...)
	for len(raw)%4 != 0 {
		raw = append(raw, 0)
	}

	var out bytes.Buffer
	const headerSize, sectionHeaderSize = 20, 40
	rawAt := headerSize + sectionHeaderSize
	relocAt := rawAt + len(raw)
	symbolsAt := relocAt + 10*len(relocs)
	_ = binary.Write(&out, le, struct {
		Machine, Sections                   uint16
		Time, Symbols, SymbolCount          uint32
		OptionalHeaderSize, Characteristics uint16
	}{arch.machine, 1, 0, uint32(symbolsAt), 1, 0, 0})
	_ = binary.Write(&out, le, struct {
		Name                                        [8]byte
		VirtualSize, VirtualAddress, RawSize, RawAt uint32
		RelocAt, LineNumbersAt                      uint32
		Relocs, LineNumbers                         uint16
		Characteristics                             uint32
	}{[8]byte{'.', 'r', 's', 'r', 'c'}, 0, 0, uint32(len(raw)), uint32(rawAt), uint32(relocAt), 0, uint16(len(relocs)), 0, 0x40000040})
	out.Write(raw)
	for _, r := range relocs {
		_ = binary.Write(&out, le, r)
		_ = binary.Write(&out, le, uint32(0))
		_ = binary.Write(&out, le, arch.relocation)
	}
	out.Write([]byte{'.', 'r', 's', 'r', 'c', 0, 0, 0})
	_ = binary.Write(&out, le, uint32(0))
	_ = binary.Write(&out, le, uint16(1))
	_ = binary.Write(&out, le, uint16(0))
	out.Write([]byte{3, 0})
	_ = binary.Write(&out, le, uint32(4))
	return out.Bytes(), nil
}

func sortedKeys[V any](m map[uint16]V) []uint16 {
	keys := make([]uint16, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func windowsManifest() string {
	return `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<assembly xmlns="urn:schemas-microsoft-com:asm.v1" manifestVersion="1.0">
  <assemblyIdentity type="win32" name="insync-alt.syncui" version="1.0.0.0" processorArchitecture="*"/>
  <dependency>
    <dependentAssembly>
      <assemblyIdentity type="win32" name="Microsoft.Windows.Common-Controls" version="6.0.0.0" processorArchitecture="*" publicKeyToken="6595b64144ccf1df" language="*"/>
    </dependentAssembly>
  </dependency>
  <compatibility xmlns="urn:schemas-microsoft-com:compatibility.v1">
    <application>
      <supportedOS Id="{8e0f7a12-bfb3-4fe8-b9a5-48fd50a15a9a}"/>
    </application>
  </compatibility>
  <application xmlns="urn:schemas-microsoft-com:asm.v3">
    <windowsSettings>
      <dpiAware xmlns="http://schemas.microsoft.com/SMI/2005/WindowsSettings">true/pm</dpiAware>
      <dpiAwareness xmlns="http://schemas.microsoft.com/SMI/2016/WindowsSettings">PerMonitorV2</dpiAwareness>
      <activeCodePage xmlns="http://schemas.microsoft.com/SMI/2019/WindowsSettings">UTF-8</activeCodePage>
    </windowsSettings>
  </application>
</assembly>
`
}
