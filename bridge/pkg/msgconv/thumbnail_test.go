package msgconv

import (
	"image"
	"image/color"
	"testing"
)

func TestThumbnailDimensions(t *testing.T) {
	for _, tc := range []struct{ width, height, wantWidth, wantHeight int }{
		{50, 30, 50, 30},
		{100, 150, 48, 72},
		{150, 100, 72, 48},
		{100, 100, 72, 72},
		{1000, 10, 72, 24},
		{10, 1000, 24, 72},
	} {
		w, h := thumbnailDimensions(tc.width, tc.height)
		if w != tc.wantWidth || h != tc.wantHeight {
			t.Errorf("%dx%d: got %dx%d, want %dx%d", tc.width, tc.height, w, h, tc.wantWidth, tc.wantHeight)
		}
	}
}

func TestStickerPadding(t *testing.T) {
	for _, bounds := range []image.Rectangle{
		image.Rect(0, 0, 4, 4), image.Rect(3, 7, 9, 9), image.Rect(3, 7, 5, 13),
	} {
		src := image.NewRGBA(bounds)
		for y := bounds.Min.Y; y < bounds.Max.Y; y++ {
			for x := bounds.Min.X; x < bounds.Max.X; x++ {
				src.SetRGBA(x, y, color.RGBA{R: 255, A: 255})
			}
		}
		padded, size := padStickerImage(src)
		want := max(bounds.Dx(), bounds.Dy())
		if size != want || padded.Bounds().Dx() != want || padded.Bounds().Dy() != want {
			t.Fatalf("%v: incorrect square size %d, bounds %v", bounds, size, padded.Bounds())
		}
		for y := 0; y < size; y++ {
			for x := 0; x < size; x++ {
				inside := x >= (size-bounds.Dx())/2 && x < (size-bounds.Dx())/2+bounds.Dx() && y >= (size-bounds.Dy())/2 && y < (size-bounds.Dy())/2+bounds.Dy()
				_, _, _, a := padded.At(x+padded.Bounds().Min.X, y+padded.Bounds().Min.Y).RGBA()
				if (a != 0) != inside {
					t.Errorf("%v at %d,%d: unexpected alpha %d", bounds, x, y, a)
				}
			}
		}
	}
}
