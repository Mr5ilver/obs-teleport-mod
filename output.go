//
// obs-teleport. OBS Studio plugin.
// Copyright (C) 2021-2026 Florian Zwoch <fzwoch@gmail.com>
//
// This file is part of obs-teleport.
//
// obs-teleport is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 2 of the License, or
// (at your option) any later version.
//
// obs-teleport is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with obs-teleport. If not, see <http://www.gnu.org/licenses/>.
//

package main

//
// #include <obs-module.h>
//
import "C"
import (
	"bytes"
	"net"
	"runtime/cgo"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"
)

type teleportOutput struct {
	sync.Mutex
	sync.WaitGroup
	Announcer
	Sender
	pool         *Pool
	done         chan any
	output       *C.obs_output_t
	queue        []*Packet
	laggedFrames int
}

//export output_get_name
func output_get_name(type_data C.uintptr_t) *C.char {
	return frontend_str
}

//export output_create
func output_create(settings *C.obs_data_t, output *C.obs_output_t) C.uintptr_t {
	h := &teleportOutput{
		output: output,
		pool:   NewPool(10),
	}

	return C.uintptr_t(cgo.NewHandle(h))
}

//export output_destroy
func output_destroy(data C.uintptr_t) {
	cgo.Handle(data).Delete()
}

//export output_start
func output_start(data C.uintptr_t) C.bool {
	h := cgo.Handle(data).Value().(*teleportOutput)

	if !C.obs_output_can_begin_data_capture(h.output, 0) {
		return false
	}

	settings := C.obs_source_get_settings(dummy)
	resStr := C.GoString(C.obs_data_get_string(settings, resolution_str))
	C.obs_data_release(settings)

	video := C.obs_output_video(h.output)
	info := C.video_output_get_info(video)

	targetWidth := info.width
	targetHeight := info.height

	if resStr != "" {
		parts := strings.Split(resStr, "x")
		if len(parts) == 2 {
			w, errW := strconv.Atoi(parts[0])
			th, errH := strconv.Atoi(parts[1])
			if errW == nil && errH == nil && w > 0 && th > 0 {
				targetWidth = C.uint32_t(w)
				targetHeight = C.uint32_t(th)
			}
		}
	}

	scale_info := C.struct_video_scale_info{
		format:     C.VIDEO_FORMAT_I420,
		width:      targetWidth,
		height:     targetHeight,
		_range:     info._range,
		colorspace: info.colorspace,
	}

	switch info.format {
	case C.VIDEO_FORMAT_I420:
		if targetWidth != info.width || targetHeight != info.height {
			C.obs_output_set_video_conversion(h.output, &scale_info)
		}
	case C.VIDEO_FORMAT_I444:
		if targetWidth != info.width || targetHeight != info.height {
			C.obs_output_set_video_conversion(h.output, &scale_info)
		}
	case C.VIDEO_FORMAT_BGRA:
		if targetWidth != info.width || targetHeight != info.height {
			C.obs_output_set_video_conversion(h.output, &scale_info)
		}
	default:
		C.obs_output_set_video_conversion(h.output, &scale_info)
	}

	h.done = make(chan any)
	h.laggedFrames = 0

	h.Add(1)
	go h.outputLoop()

	return true
}

//export output_stop
func output_stop(data C.uintptr_t, ts C.uint64_t) {
	h := cgo.Handle(data).Value().(*teleportOutput)

	// hack: prevent deadlock, why called multiple times?
	if h.done == nil {
		return
	}

	h.done <- nil
	h.Wait()

	close(h.done)
	h.done = nil
}

//export output_raw_video
func output_raw_video(data C.uintptr_t, frame *C.struct_video_data) {
	h := cgo.Handle(data).Value().(*teleportOutput)

	if h.SenderGetNumConns() == 0 {
		C.obs_output_end_data_capture(h.output)
		blog(C.LOG_INFO, "output stopped")

		return
	}

	p := &Packet{
		Header: Header{
			Timestamp: uint64(frame.timestamp),
		},
		ImageBuffer: h.pool.Get().(*bytes.Buffer),
	}

	settings := C.obs_source_get_settings(dummy)
	p.Quality = int(C.obs_data_get_int(settings, quality_str))
	C.obs_data_release(settings)

	video := C.obs_output_video(h.output)
	info := C.video_output_get_info(video)

	format := info.format

	switch info.format {
	case C.VIDEO_FORMAT_I420:
	case C.VIDEO_FORMAT_I444:
	case C.VIDEO_FORMAT_BGRA:
	default:
		format = C.VIDEO_FORMAT_I420
	}

	p.ToImage(C.obs_output_get_width(h.output), C.obs_output_get_height(h.output), format, frame.data)
	if p.Image == nil {
		return
	}

	C.video_format_get_parameters(info.colorspace, info._range, (*C.float)(unsafe.Pointer(&p.ImageHeader.ColorMatrix[0])), (*C.float)(unsafe.Pointer(&p.ImageHeader.ColorRangeMin[0])), (*C.float)(unsafe.Pointer(&p.ImageHeader.ColorRangeMax[0])))

	h.Lock()
	h.queue = append(h.queue, p)

	queueSize := time.Duration(h.queue[len(h.queue)-1].Header.Timestamp - h.queue[0].Header.Timestamp)

	if queueSize > time.Second {
		blog(C.LOG_WARNING, "encoder queue exceeded: "+queueSize.String())
		h.laggedFrames++
	}
	h.Unlock()

	h.Add(1)
	go func(p *Packet) {
		defer h.Done()

		p.ToJPEG(h.pool)

		h.Lock()
		defer h.Unlock()

		p.DoneProcessing = true

		for len(h.queue) > 0 && h.queue[0].DoneProcessing {
			h.SenderSend(h.queue[0].Buffer)
			h.pool.Put(h.queue[0].ImageBuffer)

			h.queue[0] = nil
			h.queue = h.queue[1:]
		}
	}(p)
}

//export output_raw_audio
func output_raw_audio(data C.uintptr_t, frames *C.struct_audio_data) {
	h := cgo.Handle(data).Value().(*teleportOutput)

	if h.SenderGetNumConns() == 0 {
		return
	}

	audio := C.obs_output_audio(h.output)
	info := C.audio_output_get_info(audio)

	p := Packet{
		Header: Header{
			Timestamp: uint64(frames.timestamp),
		},
	}

	p.ToWAVE(info, frames.frames, frames.data)

	h.SenderSend(p.Buffer)
}

//export output_get_dropped_frames
func output_get_dropped_frames(data C.uintptr_t) C.int {
	h := cgo.Handle(data).Value().(*teleportOutput)

	h.Lock()
	defer h.Unlock()

	return C.int(h.laggedFrames)
}

func (h *teleportOutput) outputLoop() {
	defer h.Done()
	defer h.SenderClose()

	settings := C.obs_source_get_settings(dummy)
	name := C.GoString(C.obs_data_get_string(settings, identifier_str))
	listenPort := int(C.obs_data_get_int(settings, port_str))
	bindInterface := C.GoString(C.obs_data_get_string(settings, interface_str))
	C.obs_data_release(settings)

	listenAddr := ":" + strconv.Itoa(listenPort)
	if bindInterface != "" {
		listenAddr = bindInterface + ":" + strconv.Itoa(listenPort)
	}

	l, err := net.Listen("tcp", listenAddr)
	if err != nil {
		blog(C.LOG_ERROR, "unable binding to "+listenAddr)
		return
	}
	defer l.Close()

	h.Add(1)
	go func() {
		defer h.Done()

		for {
			c, err := l.Accept()
			if err != nil {
				break
			}

			h.SenderAdd(c)

			if !C.obs_output_active(h.output) {
				C.obs_output_begin_data_capture(h.output, 0)
				blog(C.LOG_INFO, "output started")
			}
		}
	}()

	_, p, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		panic(err)
	}

	port, _ := strconv.Atoi(p)

	h.StartAnnouncer(name, port, true)
	defer h.StopAnnouncer()

	<-h.done
}
