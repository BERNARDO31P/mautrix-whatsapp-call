// mautrix-whatsapp - A Matrix-WhatsApp puppeting bridge.
// Copyright (C) 2024 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package msgconv

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ffmpeg"
	"golang.org/x/image/draw"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const thumbnailMaxSize = 72
const thumbnailMinSize = 24

func thumbnailDimensions(width, height int) (int, int) {
	if width <= thumbnailMaxSize && height <= thumbnailMaxSize {
		return width, height
	}
	if width >= height {
		height = int(float64(height) * thumbnailMaxSize / float64(width))
		width = thumbnailMaxSize
	} else {
		width = int(float64(width) * thumbnailMaxSize / float64(height))
		height = thumbnailMaxSize
	}
	return max(width, thumbnailMinSize), max(height, thumbnailMinSize)
}

func createThumbnailAndGetSize(source []byte, pngThumbnail bool) ([]byte, int, int, error) {
	src, _, err := image.Decode(bytes.NewReader(source))
	if err != nil {
		return nil, 0, 0, fmt.Errorf("failed to decode thumbnail: %w", err)
	}
	imageBounds := src.Bounds()
	width, height := thumbnailDimensions(imageBounds.Dx(), imageBounds.Dy())
	var img image.Image = src
	if width != imageBounds.Dx() || height != imageBounds.Dy() {
		dst := image.NewRGBA(image.Rect(0, 0, width, height))
		draw.NearestNeighbor.Scale(dst, dst.Rect, src, src.Bounds(), draw.Over, nil)
		img = dst
	}

	var buf bytes.Buffer
	if pngThumbnail {
		err = png.Encode(&buf, img)
	} else {
		err = jpeg.Encode(&buf, img, &jpeg.Options{Quality: jpeg.DefaultQuality})
	}
	if err != nil {
		return nil, width, height, fmt.Errorf("failed to re-encode thumbnail: %w", err)
	}
	return buf.Bytes(), width, height, nil
}

func createThumbnail(source []byte, png bool) ([]byte, error) {
	data, _, _, err := createThumbnailAndGetSize(source, png)
	return data, err
}

func createVideoThumbnail(ctx context.Context, data []byte, mime string) ([]byte, error) {
	frame, err := ffmpeg.ConvertBytes(ctx, data, ".jpg", []string{}, []string{"-frames:v", "1", "-vf", "scale='if(gt(iw,ih),min(960,iw),-2)':'if(gt(iw,ih),-2,min(960,ih))'", "-update", "1", "-f", "image2"}, mime)
	if err != nil {
		return nil, fmt.Errorf("failed to extract first frame: %w", err)
	}
	return createThumbnail(frame, false)
}

func (mc *MessageConverter) downloadThumbnail(ctx context.Context, original []byte, thumbnailURL id.ContentURIString, thumbnailFile *event.EncryptedFileInfo, png bool) ([]byte, error) {
	if len(thumbnailURL) == 0 && thumbnailFile == nil {
		// just fall back to making thumbnail of original
	} else if thumbnail, err := mc.Bridge.Bot.DownloadMedia(ctx, thumbnailURL, thumbnailFile); err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to download thumbnail in event, falling back to generating thumbnail from source")
	} else {
		if converted, err := createThumbnail(thumbnail, png); err == nil {
			return converted, nil
		} else {
			zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to convert thumbnail in event, falling back to generating thumbnail from source")
		}
	}
	return createThumbnail(original, png)
}
